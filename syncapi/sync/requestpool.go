// Copyright 2024 New Vector Ltd.
// Copyright 2019, 2020 The Matrix.org Foundation C.I.C.
// Copyright 2017, 2018 New Vector Ltd
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sync

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/process"
	"codefloe.com/pat-s/zendrite/syncapi/internal"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/streams"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// RequestPool manages HTTP long-poll connections for /sync.
type RequestPool struct {
	ctx      context.Context
	db       storage.Database
	cfg      *config.SyncAPI
	userAPI  userapi.SyncUserAPI
	rsAPI    roomserverAPI.SyncRoomserverAPI
	lastseen *sync.Map
	presence *sync.Map
	streams  *streams.Streams
	Notifier *notifier.Notifier
	producer PresencePublisher
	consumer PresenceConsumer

	// toDeviceBarrier, if set, waits for pending send-to-device messages to be stored.
	toDeviceBarrier func()

	// v4 sliding sync per-connection state tracking
	// Key: "{user_id}|{device_id}|{conn_id}". Guarded by v4ConnectionsMu.
	v4Connections   map[string]*v4ConnectionGate
	v4ConnectionsMu sync.Mutex
	v4RequestSeq    atomic.Uint64
}

// SetSendToDeviceBarrier sets a function that waits for send-to-device messages
// already published to be stored, so a sync that follows a send sees them.
func (rp *RequestPool) SetSendToDeviceBarrier(f func()) {
	rp.toDeviceBarrier = f
}

type PresencePublisher interface {
	SendPresence(userID string, presence types.Presence, statusMsg *string) error
}

type PresenceConsumer interface {
	EmitPresence(ctx context.Context, userID string, presence types.Presence, statusMsg *string, ts spec.Timestamp, fromSync bool)
}

// NewRequestPool makes a new RequestPool.
func NewRequestPool(
	db storage.Database, cfg *config.SyncAPI,
	userAPI userapi.SyncUserAPI,
	rsAPI roomserverAPI.SyncRoomserverAPI,
	streams *streams.Streams, notifier *notifier.Notifier,
	producer PresencePublisher, consumer PresenceConsumer, enableMetrics bool,
) *RequestPool {
	return NewRequestPoolWithContext(context.Background(), db, cfg, userAPI, rsAPI, streams, notifier, producer, consumer, enableMetrics)
}

// NewRequestPoolWithContext binds sync maintenance to the application lifetime.
func NewRequestPoolWithContext(
	ctx context.Context,
	db storage.Database, cfg *config.SyncAPI,
	userAPI userapi.SyncUserAPI,
	rsAPI roomserverAPI.SyncRoomserverAPI,
	streams *streams.Streams, notifier *notifier.Notifier,
	producer PresencePublisher, consumer PresenceConsumer, enableMetrics bool,
) *RequestPool {
	if enableMetrics {
		prometheus.MustRegister(
			activeSyncRequests, waitingSyncRequests,
		)
	}
	rp := &RequestPool{
		ctx:      ctx,
		db:       db,
		cfg:      cfg,
		userAPI:  userAPI,
		rsAPI:    rsAPI,
		lastseen: &sync.Map{},
		presence: &sync.Map{},
		streams:  streams,
		Notifier: notifier,
		producer: producer,
		consumer: consumer,
	}
	process.Go(ctx, rp.cleanLastSeen)
	process.Go(ctx, func() { rp.cleanPresence(db, time.Minute*5) }) //nolint:mnd // Existing presence cleanup interval.
	return rp
}

func (rp *RequestPool) cleanLastSeen() {
	for {
		rp.lastseen.Range(func(key any, _ any) bool {
			rp.lastseen.Delete(key)
			return true
		})
		if !process.Sleep(rp.ctx, time.Minute) {
			return
		}
	}
}

func (rp *RequestPool) cleanPresence(db storage.Presence, cleanupTime time.Duration) {
	if !rp.cfg.Matrix.Presence.EnableOutbound {
		return
	}
	for {
		rp.presence.Range(func(key any, v any) bool {
			p, ok := v.(types.PresenceInternal)
			if !ok {
				return true
			}
			if time.Since(p.LastActiveTS.Time()) > cleanupTime {
				// p.Presence is what the client requested; ClientFields holds
				// the effective value that was stored.
				if p.ClientFields.Presence != types.PresenceUnavailable.String() {
					rp.updatePresence(db, types.PresenceUnavailable.String(), p.UserID)
				}
				if current, ok := rp.presence.Load(key); ok {
					if latest, ok := current.(types.PresenceInternal); ok && latest.Presence == p.Presence && latest.LastActiveTS == p.LastActiveTS {
						rp.presence.CompareAndDelete(key, current)
					}
				}
			}
			return true
		})
		lastPresence.prune(cleanupTime, rp.presence)
		if !process.Sleep(rp.ctx, cleanupTime) {
			return
		}
	}
}

// Set a unix timestamp of when it last saw the types.
// This way it can filter based on time.
type PresenceMap struct {
	mu    sync.Mutex
	seen  map[string]map[types.Presence]time.Time
	users map[string]*userPresenceOrder
}

// userPresenceOrder orders the publishing of one user's presence updates.
type userPresenceOrder struct {
	// publish is held while an update is read, published and emitted.
	publish sync.Mutex
	// latest numbers the newest update. It is guarded by PresenceMap.mu.
	latest   uint64
	inFlight int
}

func (p *PresenceMap) prune(cleanupTime time.Duration, presence *sync.Map) {
	p.mu.Lock()
	users := make(map[string]*userPresenceOrder, len(p.users))
	for userID, order := range p.users {
		users[userID] = order
	}
	p.mu.Unlock()
	now := time.Now()
	for userID, order := range users {
		if !order.publish.TryLock() {
			continue
		}
		p.mu.Lock()
		stale := p.users[userID] == order && order.inFlight == 0
		if stale {
			for _, seenAt := range p.seen[userID] {
				if now.Sub(seenAt) <= cleanupTime {
					stale = false
					break
				}
			}
		}
		if stale {
			if _, ok := presence.Load(userID); !ok {
				delete(p.users, userID)
				delete(p.seen, userID)
			}
		}
		p.mu.Unlock()
		order.publish.Unlock()
	}
}

var lastPresence PresenceMap

// how long before the online status expires
// should be long enough that any client will have another sync before expiring.
const presenceTimeout = time.Second * 10

// updatePresence sends presence updates to the SyncAPI and FederationAPI.
func (rp *RequestPool) updatePresence(db storage.Presence, presence string, userID string) {
	// allow checking back on presence to set offline if needed
	rp.updatePresenceInternal(db, presence, userID, true, false)
}

// updatePresenceExplicit applies a client-requested presence value without the
// multi-device priority rules used by ordinary sync traffic. Sliding sync's
// set_presence is an explicit instruction, so setting unavailable must not be
// ignored merely because another request recently marked the user online.
func (rp *RequestPool) updatePresenceExplicit(db storage.Presence, presence string, userID string) {
	rp.updatePresenceInternal(db, presence, userID, false, true)
}

func (rp *RequestPool) updatePresenceInternal(db storage.Presence, presence string, userID string, checkAgain, explicit bool) {
	if !rp.cfg.Matrix.Presence.EnableOutbound {
		return
	}

	if presence == "" {
		presence = types.PresenceOnline.String()
	}

	presenceID, ok := types.PresenceFromString(presence)
	if !ok { // this should almost never happen
		return
	}

	newPresence := types.PresenceInternal{
		Presence:     presenceID,
		UserID:       userID,
		LastActiveTS: spec.AsTimestamp(time.Now()),
	}

	now := time.Now()

	// Hold the global lock only for the in-memory presence bookkeeping. A database
	// read, NATS publish or consumer emit below can block when the server is
	// busy; keeping the mutex across them would stall every sync request on
	// the server before it could even enter its response loop.
	lastPresence.mu.Lock()
	// make sure that the map is defined correctly as needed
	if lastPresence.seen == nil {
		lastPresence.seen = make(map[string]map[types.Presence]time.Time)
	}
	if lastPresence.seen[userID] == nil {
		lastPresence.seen[userID] = make(map[types.Presence]time.Time)
	}

	// update time for each presence
	lastPresence.seen[userID][presenceID] = now

	// Default to unknown presence
	presenceToSet := types.PresenceUnknown
	checkOfflineAgain := false
	switch {
	case explicit:
		presenceToSet = presenceID
	case now.Sub(lastPresence.seen[userID][types.PresenceOnline]) < presenceTimeout:
		// online will always get priority
		presenceToSet = types.PresenceOnline
	case now.Sub(lastPresence.seen[userID][types.PresenceUnavailable]) < presenceTimeout:
		// idle gets secondary priority because your presence shouldnt be idle if you are on a different device
		// kinda copying discord presence
		presenceToSet = types.PresenceUnavailable
	case now.Sub(lastPresence.seen[userID][types.PresenceOffline]) < presenceTimeout:
		// only set offline status if there is no known online devices
		// clients may set offline to attempt to not alter the online status of the user
		presenceToSet = types.PresenceOffline
		checkOfflineAgain = checkAgain
	}
	if lastPresence.users == nil {
		lastPresence.users = make(map[string]*userPresenceOrder)
	}
	order := lastPresence.users[userID]
	if order == nil {
		order = &userPresenceOrder{}
		lastPresence.users[userID] = order
	}
	order.latest++
	order.inFlight++
	generation := order.latest
	lastPresence.mu.Unlock()

	if checkOfflineAgain {
		// after a timeout, check presence again to make sure it gets set as offline sooner or later
		process.Go(rp.ctx, func() {
			if !process.Sleep(rp.ctx, presenceTimeout) {
				return
			}
			rp.updatePresenceInternal(db, types.PresenceOffline.String(), userID, false, false)
		})
	}

	// A slow older update must not overwrite a newer one, so publish one update
	// per user at a time and drop any that were overtaken while waiting.
	order.publish.Lock()
	defer func() {
		order.publish.Unlock()
		lastPresence.mu.Lock()
		order.inFlight--
		lastPresence.mu.Unlock()
	}()
	lastPresence.mu.Lock()
	superseded := generation != order.latest
	lastPresence.mu.Unlock()
	if superseded {
		return
	}

	// ensure we also send the current status_msg to federated servers and not nil
	dbPresence, err := db.GetPresences(rp.ctx, []string{userID})
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return
	}
	if len(dbPresence) > 0 && dbPresence[0] != nil {
		newPresence.ClientFields = dbPresence[0].ClientFields
	}
	newPresence.ClientFields.Presence = presenceToSet.String()

	defer rp.presence.Store(userID, newPresence)
	// avoid spamming presence updates when syncing
	existingPresence, ok := rp.presence.LoadOrStore(userID, newPresence)
	if ok {
		p, ok := existingPresence.(types.PresenceInternal)
		if ok && p.ClientFields.Presence == newPresence.ClientFields.Presence {
			return
		}
	}
	// The in-memory cache only covers this Sync API process. In a multi-instance
	// deployment another process may already have written the same effective
	// state, so use the shared presence row to suppress redundant federation
	// refreshes as well.
	if err == nil && len(dbPresence) > 0 && dbPresence[0] != nil {
		old := dbPresence[0]
		statusUnchanged := equalPresenceStatus(old.ClientFields.StatusMsg, newPresence.ClientFields.StatusMsg)
		nowTS := spec.AsTimestamp(time.Now())
		if old.Presence == presenceToSet && statusUnchanged &&
			(nowTS <= old.LastActiveTS || nowTS-old.LastActiveTS <= spec.Timestamp(time.Minute.Milliseconds())) {
			return
		}
	}

	if err := rp.producer.SendPresence(userID, presenceToSet, newPresence.ClientFields.StatusMsg); err != nil {
		logrus.WithError(err).Error("Unable to publish presence message from sync")
		return
	}

	// now synchronously update our view of the world. It's critical we do this before calculating
	// the /sync response else we may not return presence: online immediately.
	rp.consumer.EmitPresence(
		rp.ctx, userID, presenceToSet, newPresence.ClientFields.StatusMsg,
		spec.AsTimestamp(time.Now()), true,
	)
}

func equalPresenceStatus(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func (rp *RequestPool) updateLastSeen(req *http.Request, device *userapi.Device) {
	if _, ok := rp.lastseen.LoadOrStore(device.UserID+device.ID, struct{}{}); ok {
		return
	}

	remoteAddr := req.RemoteAddr
	if rp.cfg.RealIPHeader != "" {
		if header := req.Header.Get(rp.cfg.RealIPHeader); header != "" {
			// TODO: Maybe this isn't great but it will satisfy both X-Real-IP
			// and X-Forwarded-For (which can be a list where the real client
			// address is the first listed address). Make more intelligent?
			addresses := strings.Split(header, ",")
			if ip := net.ParseIP(addresses[0]); ip != nil {
				remoteAddr = addresses[0]
			}
		}
	}

	lsreq := &userapi.PerformLastSeenUpdateRequest{
		UserID:     device.UserID,
		DeviceID:   device.ID,
		RemoteAddr: remoteAddr,
		UserAgent:  req.UserAgent(),
	}
	lsres := &userapi.PerformLastSeenUpdateResponse{}
	go rp.userAPI.PerformLastSeenUpdate(req.Context(), lsreq, lsres) //nolint:errcheck

	rp.lastseen.Store(device.UserID+device.ID, time.Now())
}

var activeSyncRequests = prometheus.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "zendrite",
		Subsystem: "syncapi",
		Name:      "active_sync_requests",
		Help:      "The number of sync requests that are active right now",
	},
)

var waitingSyncRequests = prometheus.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "zendrite",
		Subsystem: "syncapi",
		Name:      "waiting_sync_requests",
		Help:      "The number of sync requests that are waiting to be woken by a notifier",
	},
)

// OnIncomingSyncRequest is called when a client makes a /sync request. This function MUST be
// called in a dedicated goroutine for this request. This function will block the goroutine
// until a response is ready, or it times out.
func (rp *RequestPool) OnIncomingSyncRequest(req *http.Request, device *userapi.Device) util.JSONResponse {
	// Sampled before parsing a saved filter or any other work can block, so a
	// leave that lands while this request is held up is still reported by a
	// complete sync.
	arrivedAt := rp.Notifier.CurrentPosition().PDUPosition

	// Extract values from request
	syncReq, err := newSyncRequest(req, *device, rp.db)
	if err != nil {
		if errors.Is(err, types.ErrMalformedSyncToken) || errors.Is(err, errInvalidParam) {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam(err.Error()),
			}
		}
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.Unknown(err.Error()),
		}
	}
	if syncReq.UseStateAfter() {
		// MSC4222: rename the state section of every room, including those
		// only other streams added, once the response is complete.
		defer syncReq.Response.MoveStateToStateAfter(syncReq.StateAfter)
	}

	activeSyncRequests.Inc()
	defer activeSyncRequests.Dec()

	rp.updateLastSeen(req, device)
	rp.updatePresence(rp.db, req.FormValue("set_presence"), device.UserID)

	waitingSyncRequests.Inc()
	defer waitingSyncRequests.Dec()

	// Clean up old send-to-device messages from before this stream position.
	// This is needed to avoid sending the same message multiple times
	if err = rp.db.CleanSendToDeviceUpdates(syncReq.Context, syncReq.Device.UserID, syncReq.Device.ID, syncReq.Since.SendToDevicePosition); err != nil {
		syncReq.Log.WithError(err).Error("p.DB.CleanSendToDeviceUpdates failed")
	}

	// loop until we get some data
	for {
		startTime := time.Now()
		currentPos := rp.Notifier.CurrentPosition()

		// if the since token matches the current positions, wait via the notifier
		if !rp.shouldReturnImmediately(syncReq, currentPos) {
			timer := time.NewTimer(syncReq.Timeout) // case of timeout=0 is handled above
			defer timer.Stop()

			userStreamListener := rp.Notifier.GetListener(*syncReq)
			defer userStreamListener.Close()

			giveup := func() util.JSONResponse {
				syncReq.Log.Debugln("Responding to sync since client gave up or timeout was reached")
				syncReq.Response.NextBatch = syncReq.Since
				// We should always try to include OTKs in sync responses, otherwise clients might upload keys
				// even if that's not required. See also:
				// https://github.com/matrix-org/synapse/blob/29f06704b8871a44926f7c99e73cf4a978fb8e81/synapse/rest/client/sync.py#L276-L281
				// Only try to get OTKs if the context isn't already done.
				if syncReq.Context.Err() == nil {
					err = internal.DeviceOTKCounts(syncReq.Context, rp.userAPI, syncReq.Device.UserID, syncReq.Device.ID, syncReq.Response)
					if err != nil && !errors.Is(err, context.Canceled) {
						syncReq.Log.WithError(err).Warn("failed to get OTK counts")
					}
				}
				return util.JSONResponse{
					Code: http.StatusOK,
					JSON: syncReq.Response,
				}
			}

			notify := userStreamListener.GetNotifyChannel(syncReq.Since)
			if !rp.shouldReturnImmediately(syncReq, currentPos) {
				select {
				case <-syncReq.Context.Done(): // Caller gave up
					return giveup()

				case <-timer.C: // Timeout reached
					return giveup()

				// A planned handover answers now, as if the timeout had been
				// reached, so the client's next sync reaches the successor
				// instead of being cut when this owner stops.
				case <-process.Quiescing(syncReq.Context):
					return giveup()

				case <-notify:
					currentPos.ApplyUpdates(userStreamListener.GetSyncPosition())
					syncReq.Log.WithField("currentPos", currentPos).Debugln("Responding to sync after wake-up")
				}
			}
		} else {
			syncReq.Log.WithField("currentPos", currentPos).Debugln("Responding to sync immediately")
		}

		// Each stream provider gets its own snapshot, so once the client goes
		// away every remaining provider would fail to acquire one in exactly
		// the same way. Remember that we have given up so that we report the
		// cancellation once rather than once per provider.
		gaveUp := false
		withTransaction := func(from types.StreamPosition, f func(snapshot storage.DatabaseTransaction) types.StreamPosition) types.StreamPosition {
			if gaveUp {
				return from
			}
			if ctxErr := syncReq.Context.Err(); ctxErr != nil {
				gaveUp = true
				syncReq.Log.WithError(ctxErr).Debugln("Abandoning sync request, the client went away")
				return from
			}
			var succeeded bool
			snapshot, err := rp.db.NewDatabaseSnapshot(req.Context())
			if err != nil {
				if sqlutil.ErrIsCanceled(err) {
					gaveUp = true
					syncReq.Log.WithError(err).Debugln("Abandoning sync request, the client went away")
					return from
				}
				syncReq.Log.WithError(err).Error("Failed to acquire database snapshot for sync request")
				return from
			}
			defer func() {
				succeeded = err == nil
				sqlutil.EndTransactionWithCheck(snapshot, &succeeded, &err)
			}()
			return f(snapshot)
		}

		if syncReq.Since.IsEmpty() {
			// Complete sync
			syncReq.ArrivedAtPDUPosition = arrivedAt
			// Wait for a just-joined partial-state room to reach the sync API before
			// any snapshot is open, as the wait takes snapshots of its own.
			if waiter, ok := rp.streams.DeviceListStreamProvider.(interface {
				WaitForPendingPartialJoins(context.Context, *types.SyncRequest)
			}); ok {
				waiter.WaitForPendingPartialJoins(syncReq.Context, syncReq)
			}
			rp.waitForJoinedRooms(syncReq.Context, syncReq.Device.UserID)
			syncReq.Response.NextBatch = types.StreamingToken{
				// Get the current DeviceListPosition first, as the currentPosition
				// might advance while processing other streams, resulting in flakey
				// tests.
				DeviceListPosition: withTransaction(
					syncReq.Since.DeviceListPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.DeviceListStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				PDUPosition: withTransaction(
					syncReq.Since.PDUPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.PDUStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				TypingPosition: withTransaction(
					syncReq.Since.TypingPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.TypingStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				ReceiptPosition: withTransaction(
					syncReq.Since.ReceiptPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.ReceiptStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				InvitePosition: withTransaction(
					syncReq.Since.InvitePosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.InviteStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				SendToDevicePosition: withTransaction(
					syncReq.Since.SendToDevicePosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.SendToDeviceStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				AccountDataPosition: withTransaction(
					syncReq.Since.AccountDataPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.AccountDataStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				NotificationDataPosition: withTransaction(
					syncReq.Since.NotificationDataPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.NotificationDataStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				PresencePosition: withTransaction(
					syncReq.Since.PresencePosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.PresenceStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
				// After the PDU stream, whose timelines it reads.
				StickyPosition: withTransaction(
					syncReq.Since.StickyPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.StickyEventsStreamProvider.CompleteSync(
							syncReq.Context, txn, syncReq,
						)
					},
				),
			}
		} else {
			// Incremental sync
			syncReq.Response.NextBatch = types.StreamingToken{
				PDUPosition: withTransaction(
					syncReq.Since.PDUPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.PDUStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.PDUPosition, rp.Notifier.CurrentPosition().PDUPosition,
						)
					},
				),
				TypingPosition: withTransaction(
					syncReq.Since.TypingPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.TypingStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.TypingPosition, rp.Notifier.CurrentPosition().TypingPosition,
						)
					},
				),
				ReceiptPosition: withTransaction(
					syncReq.Since.ReceiptPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.ReceiptStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.ReceiptPosition, rp.Notifier.CurrentPosition().ReceiptPosition,
						)
					},
				),
				InvitePosition: withTransaction(
					syncReq.Since.InvitePosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.InviteStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.InvitePosition, rp.Notifier.CurrentPosition().InvitePosition,
						)
					},
				),
				SendToDevicePosition: withTransaction(
					syncReq.Since.SendToDevicePosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.SendToDeviceStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.SendToDevicePosition, rp.Notifier.CurrentPosition().SendToDevicePosition,
						)
					},
				),
				AccountDataPosition: withTransaction(
					syncReq.Since.AccountDataPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.AccountDataStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.AccountDataPosition, rp.Notifier.CurrentPosition().AccountDataPosition,
						)
					},
				),
				NotificationDataPosition: withTransaction(
					syncReq.Since.NotificationDataPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.NotificationDataStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.NotificationDataPosition, rp.Notifier.CurrentPosition().NotificationDataPosition,
						)
					},
				),
				DeviceListPosition: withTransaction(
					syncReq.Since.DeviceListPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.DeviceListStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.DeviceListPosition, rp.Notifier.CurrentPosition().DeviceListPosition,
						)
					},
				),
				PresencePosition: withTransaction(
					syncReq.Since.PresencePosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.PresenceStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.PresencePosition, rp.Notifier.CurrentPosition().PresencePosition,
						)
					},
				),
				// After the PDU stream, whose timelines it reads.
				StickyPosition: withTransaction(
					syncReq.Since.StickyPosition,
					func(txn storage.DatabaseTransaction) types.StreamPosition {
						return rp.streams.StickyEventsStreamProvider.IncrementalSync(
							syncReq.Context, txn, syncReq,
							syncReq.Since.StickyPosition, rp.Notifier.CurrentPosition().StickyPosition,
						)
					},
				),
			}
			// it's possible for there to be no updates for this user even though since < current pos,
			// e.g busy servers with a quiet user. In this scenario, we don't want to return a no-op
			// response immediately, so let's try this again but pretend they bumped their since token.
			// If the incremental sync was processed very quickly then we expect the next loop to block
			// with a notifier, but if things are slow it's entirely possible that currentPos is no
			// longer the current position so we will hit this code path again. We need to do this and
			// not return a no-op response because:
			// - It's an inefficient use of bandwidth.
			// - Some sytests which test 'waking up' sync rely on some sync requests to block, which
			//   they weren't always doing, resulting in flakey tests.
			if !syncReq.Response.HasUpdates() && syncReq.Context.Err() == nil {
				// Carry on from what this pass covered, not from currentPos. A
				// stream that could not be read, e.g. because the database was
				// unavailable during a failover, reports the position it
				// started from; moving its token on to currentPos would tell
				// the client it has seen events it was never sent.
				covered := syncReq.Response.NextBatch
				stalled := covered == syncReq.Since
				syncReq.Since = covered
				// do not loop again if the ?timeout= is 0 as that means "return immediately"
				if syncReq.Timeout > 0 {
					// A pass that read nothing although there is something to
					// read failed; wait before asking the database again.
					if stalled && !waitBeforeRetry(syncReq.Context, min(failedPassRetryDelay, syncReq.Timeout-time.Since(startTime))) {
						return giveupAfterFailure(syncReq)
					}
					syncReq.Timeout -= time.Since(startTime)
					if syncReq.Timeout < 0 {
						syncReq.Timeout = 0
					}
					continue
				}
			}
		}

		joinRoomIDs := make([]string, 0, len(syncReq.Response.Rooms.Join))
		for roomID := range syncReq.Response.Rooms.Join {
			joinRoomIDs = append(joinRoomIDs, roomID)
		}
		if syncReq.Since.IsEmpty() || len(joinRoomIDs) > 0 {
			syncReq.Log.WithFields(logrus.Fields{
				"complete":      syncReq.Since.IsEmpty(),
				"next_batch":    syncReq.Response.NextBatch.String(),
				"join_room_ids": joinRoomIDs,
			}).Debug("Sync response joined rooms")
		}

		return util.JSONResponse{
			Code: http.StatusOK,
			JSON: syncReq.Response,
		}
	}
}

func (rp *RequestPool) OnIncomingKeyChangeRequest(req *http.Request, device *userapi.Device) util.JSONResponse {
	from := req.URL.Query().Get("from")
	to := req.URL.Query().Get("to")
	if from == "" || to == "" {
		return util.JSONResponse{
			Code: 400, //nolint:mnd
			JSON: spec.InvalidParam("missing ?from= or ?to="),
		}
	}
	fromToken, err := types.NewStreamTokenFromString(from)
	if err != nil {
		return util.JSONResponse{
			Code: 400, //nolint:mnd
			JSON: spec.InvalidParam("bad 'from' value"),
		}
	}
	toToken, err := types.NewStreamTokenFromString(to)
	if err != nil {
		return util.JSONResponse{
			Code: 400, //nolint:mnd
			JSON: spec.InvalidParam("bad 'to' value"),
		}
	}
	syncReq, err := newSyncRequest(req, *device, rp.db)
	if err != nil {
		util.GetLogger(req.Context()).WithError(err).Error("newSyncRequest failed")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	snapshot, err := rp.db.NewDatabaseSnapshot(req.Context())
	if err != nil {
		logrus.WithError(err).Error("Failed to acquire database snapshot for key change")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	var succeeded bool
	defer sqlutil.EndTransactionWithCheck(snapshot, &succeeded, &err)
	// Only the memberships in the range matter here. A request that does not lazy
	// load members is not told about a room whose state is still partial, which
	// would leave out the users who joined it.
	syncReq.Filter.Room.State.LazyLoadMembers = true
	rp.streams.PDUStreamProvider.IncrementalSync(req.Context(), snapshot, syncReq, fromToken.PDUPosition, toToken.PDUPosition)
	_, _, err = internal.DeviceListCatchup(
		req.Context(), snapshot, rp.userAPI, rp.rsAPI, syncReq.Device.UserID,
		syncReq.Response, fromToken.DeviceListPosition, toToken.DeviceListPosition,
	)
	if err != nil {
		util.GetLogger(req.Context()).WithError(err).Error("Failed to DeviceListCatchup info")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	succeeded = true
	return keyChangesResponse(syncReq.Response.DeviceLists.Changed, syncReq.Response.DeviceLists.Left)
}

// keyChangesResponse builds the /keys/changes response. Both lists are required
// by the spec, so an empty one is an empty array and not null.
func keyChangesResponse(changed, left []string) util.JSONResponse {
	if changed == nil {
		changed = []string{}
	}
	if left == nil {
		left = []string{}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: struct {
			Changed []string `json:"changed"`
			Left    []string `json:"left"`
		}{Changed: changed, Left: left},
	}
}

// shouldReturnImmediately returns whether the /sync request is an initial sync,
// or timeout=0, or full_state=true, in any of the cases the request should
// return immediately.
// FailedPassRetryDelay is how long a long-polling sync waits before trying a
// pass again that could not read anything, such as while the database fails
// over, instead of spinning on it for the rest of its timeout.
const failedPassRetryDelay = 250 * time.Millisecond

// waitBeforeRetry waits for d, or less if the client goes away first, in
// which case it reports false.
func waitBeforeRetry(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// giveupAfterFailure answers a sync whose client went away while it waited
// to retry a failed pass. The since token is unchanged, so nothing is skipped.
func giveupAfterFailure(syncReq *types.SyncRequest) util.JSONResponse {
	syncReq.Response.NextBatch = syncReq.Since
	return util.JSONResponse{Code: http.StatusOK, JSON: syncReq.Response}
}

func (rp *RequestPool) shouldReturnImmediately(syncReq *types.SyncRequest, currentPos types.StreamingToken) bool {
	if currentPos.IsAfter(syncReq.Since) || syncReq.Timeout == 0 || syncReq.WantFullState {
		return true
	}
	if rp.streams != nil && syncReq.Device != nil {
		if pending, ok := rp.streams.PresenceStreamProvider.(interface {
			HasPending(userID, deviceID string) bool
		}); ok && pending.HasPending(syncReq.Device.UserID, syncReq.Device.ID) {
			return true
		}
	}
	return false
}

// waitForJoinedRooms makes a best-effort wait, before a complete sync picks its
// token, for the sync API to catch up with each joined room's latest events and
// the user's current membership event, so the token covers events the client
// has already written. The shared wait context is limited to one second or the
// caller's earlier cancellation or deadline. Lookup failures do not reach callers.
func (rp *RequestPool) waitForJoinedRooms(ctx context.Context, deviceUserID string) {
	if rp.rsAPI == nil || deviceUserID == "" {
		return
	}
	userID, err := spec.NewUserID(deviceUserID, true)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	rooms, err := rp.rsAPI.QueryRoomsForUser(ctx, *userID, spec.Join)
	if err != nil || len(rooms) == 0 {
		return
	}

	// Collect the events the roomserver has: the forward extremities, plus the
	// membership event, which may be a newer join for a rejoin.
	var wanted []string
	memberTuple := []gomatrixserverlib.StateKeyTuple{{EventType: spec.MRoomMember, StateKey: deviceUserID}}
	for _, roomID := range rooms {
		if ctx.Err() != nil {
			return
		}
		var latestRes roomserverAPI.QueryLatestEventsAndStateResponse
		if err := rp.rsAPI.QueryLatestEventsAndState(ctx, &roomserverAPI.QueryLatestEventsAndStateRequest{
			RoomID:       roomID.String(),
			StateToFetch: memberTuple,
		}, &latestRes); err != nil {
			continue
		}
		wanted = append(wanted, latestRes.LatestEvents...)
		for _, ev := range latestRes.StateEvents {
			if ev != nil {
				wanted = append(wanted, ev.EventID())
			}
		}
	}
	if len(wanted) == 0 {
		return
	}

	// Check them on one snapshot, closed before waiting so the waits can take
	// their own, and only wait for those the sync API does not have yet.
	snapshot, err := rp.db.NewDatabaseSnapshot(ctx)
	if err != nil {
		return
	}
	var missing []string
	for _, eventID := range util.UniqueStrings(wanted) {
		if ctx.Err() != nil {
			break
		}
		// Any lookup error leaves presence uncertain, so wait for it too.
		if _, posErr := snapshot.EventPositionInTopology(ctx, eventID); posErr != nil {
			missing = append(missing, eventID)
		}
	}
	_ = snapshot.Rollback()

	for _, eventID := range missing {
		if ctx.Err() != nil {
			return
		}
		internal.WaitForMembershipInTopology(ctx, rp.db, eventID)
	}
}
