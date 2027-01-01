// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/gomatrix"
	"github.com/matrix-org/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	fedsenderapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/federationapi/statistics"
	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/process"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/userapi/api"
)

var deviceListUpdateCount = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "zendrite",
		Subsystem: "keyserver",
		Name:      "device_list_update",
		Help:      "Number of times we have attempted to update device lists from this server",
	},
	[]string{"server"},
)

const requestTimeout = time.Second * 30

const maxConcurrentStaleMarks = 4

var errDeviceListFetchSuperseded = errors.New("device list fetch was superseded by a newer update")

func init() { //nolint:gochecknoinits
	prometheus.MustRegister(
		deviceListUpdateCount,
	)
}

// DeviceListUpdater handles device list updates from remote servers.
//
// In the case where we have the prev_id for an update, the updater just stores the update (after acquiring a per-user lock).
// In the case where we do not have the prev_id for an update, the updater marks the user_id as stale and notifies
// a worker to get the latest device list for this user. Note: stream IDs are scoped per user so missing a prev_id
// for a (user, device) does not mean that DEVICE is outdated as the previous ID could be for a different device:
// we have to invalidate all devices for that user. Once the list has been fetched, the per-user lock is acquired and the
// updater stores the latest list along with the latest stream ID.
//
// On startup, the updater spins up N workers which are responsible for querying device keys from remote servers.
// Workers are scoped by homeserver domain, with one worker responsible for many domains, determined by hashing
// mod N the server name. Work is sent via a channel which just serves to "poke" the worker as the data is retrieved
// from the database (which allows us to batch requests to the same server). This has a number of desirable properties:
//   - We guarantee only 1 in-flight /keys/query request per server at any time as there is exactly 1 worker responsible
//     for that domain.
//   - We don't have unbounded growth in proportion to the number of servers (this is more important in a P2P world where
//     we have many many servers)
//   - We can adjust concurrency (at the cost of memory usage) by tuning N, to accommodate mobile devices vs servers.
//
// The downsides are that:
//   - Query requests can get queued behind other servers if they hash to the same worker, even if there are other free
//     workers elsewhere. Whilst suboptimal, provided we cap how long a single request can last (e.g using context timeouts)
//     we guarantee we will get around to it. Also, more users on a given server does not increase the number of requests
//     (as /keys/query allows multiple users to be specified) so being stuck behind matrix.org won't materially be any worse
//     than being stuck behind foo.bar
//
// In the event that the query fails, a lock is acquired and the server name along with the time to wait before retrying is
// set in a map. A restarter goroutine periodically probes this map and injects servers which are ready to be retried.
type DeviceListUpdater struct {
	process *process.ProcessContext
	// A map from user_id to a mutex. Used when we are missing prev IDs so we don't make more than 1
	// request to the remote server and race.
	// TODO: Put in an LRU cache to bound growth
	userIDToMutex map[string]*sync.Mutex
	mu            *sync.Mutex // protects UserIDToMutex
	// updateGeneration counts the updates and invalidations seen for each user. A
	// full device-list fetch may only replace keys and mark the list fresh if the
	// count is unchanged since it began. The map is shared by all users, so every
	// access goes through generationMu; the per-user mutex is what orders a bump
	// against the fetch's check-and-store for that one user.
	generationMu     sync.Mutex
	updateGeneration map[string]uint64

	// staleMarks limits how many lists are marked stale at the same time.
	staleMarks    chan struct{}
	manualMarksMu sync.Mutex
	manualMarks   map[string]*manualStaleMark

	db          DeviceListUpdaterDatabase
	api         DeviceListUpdaterAPI
	producer    KeyChangeProducer
	fedClient   fedsenderapi.KeyserverFederationAPI
	workerChans []chan spec.ServerName
	thisServer  spec.ServerName

	// When device lists are stale for a user, they get inserted into this map with a channel which `Update` will
	// block on or timeout via a select.
	userIDToChan     map[string]chan bool
	userIDToChanRefs map[string]int
	userIDToChanMu   *sync.Mutex
	// fetching holds the users whose device list is being fetched right now, so
	// that a refresh requested while a fetch is in flight joins that fetch instead
	// of asking the remote server a second time for the same answer.
	fetchingMu sync.Mutex
	fetching   map[string]struct{}
	rsAPI      rsapi.KeyserverRoomserverAPI

	isBlacklistedOrBackingOffFn func(s spec.ServerName) (*statistics.ServerStatistics, error)

	// Users whose device list updates arrived while a room had partial state (MSC3706).
	// Who shares a room with whom is unknown until the resync finishes, so these wait
	// for it instead of making a request to the user's server.
	pendingMu    sync.Mutex
	pendingUsers map[string]struct{}
	// Local users whose device lists changed while each room had partial state:
	// that room's servers were only partly known, so some may have missed it.
	pendingLocalLists      map[string]map[string]uint64
	pendingLocalGeneration uint64
}

type manualStaleMark struct {
	marked   chan struct{}
	notified chan struct{}
	err      error
}

// DeviceListUpdaterDatabase is the subset of functionality from storage.Database required for the updater.
// Useful for testing.
type DeviceListUpdaterDatabase interface {
	// StaleDeviceLists returns a list of user IDs ending with the domains provided who have stale device lists.
	// If no domains are given, all user IDs with stale device lists are returned.
	StaleDeviceLists(ctx context.Context, domains []spec.ServerName) ([]string, error)

	// FreshDeviceLists returns those of the users whose device list was fetched in full and has not been marked stale since.
	FreshDeviceLists(ctx context.Context, userIDs []string) ([]string, error)

	// MarkDeviceListStale sets the stale bit for this user to isStale.
	MarkDeviceListStale(ctx context.Context, userID string, isStale bool) error

	// StoreRemoteDeviceKeys persists the given keys. Keys with the same user ID and device ID will be replaced. An empty KeyJSON removes the key
	// for this (user, device). Does not modify the stream ID for keys. User IDs in `clearUserIDs` will have all their device keys deleted prior
	// to insertion - use this when you have a complete snapshot of a user's keys in order to track device deletions correctly.
	StoreRemoteDeviceKeys(ctx context.Context, keys []api.DeviceMessage, clearUserIDs []string) error

	// PrevIDsExists returns true if all prev IDs exist for this user.
	PrevIDsExists(ctx context.Context, userID string, prevIDs []int64) (bool, error)

	// DeviceKeysJSON populates the KeyJSON for the given keys. If any proided `keys` have a `KeyJSON` or `StreamID` already then it will be replaced.
	DeviceKeysJSON(ctx context.Context, keys []api.DeviceMessage) error

	// DeviceKeysForUser returns the device keys for the device IDs given. If the length of deviceIDs is 0, all devices are selected.
	DeviceKeysForUser(ctx context.Context, userID string, deviceIDs []string, includeEmpty bool) ([]api.DeviceMessage, error)

	DeleteStaleDeviceLists(ctx context.Context, userIDs []string) error
}

type DeviceListUpdaterAPI interface {
	PerformUploadDeviceKeys(ctx context.Context, req *api.PerformUploadDeviceKeysRequest, res *api.PerformUploadDeviceKeysResponse)
}

// KeyChangeProducer is the interface for producers.KeyChange useful for testing.
type KeyChangeProducer interface {
	ProduceKeyChanges(keys []api.DeviceMessage) error
}

var deviceListUpdaterBackpressure = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "zendrite",
		Subsystem: "keyserver",
		Name:      "worker_backpressure",
		Help:      "How many device list updater requests are queued",
	},
	[]string{"worker_id"},
)

var deviceListUpdaterServersRetrying = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "zendrite",
		Subsystem: "keyserver",
		Name:      "worker_servers_retrying",
		Help:      "How many servers are queued for retry",
	},
	[]string{"worker_id"},
)

// NewDeviceListUpdater creates a new updater which fetches fresh device lists when they go stale.
func NewDeviceListUpdater(
	process *process.ProcessContext, db DeviceListUpdaterDatabase,
	api DeviceListUpdaterAPI, producer KeyChangeProducer,
	fedClient fedsenderapi.KeyserverFederationAPI, numWorkers int,
	rsAPI rsapi.KeyserverRoomserverAPI,
	thisServer spec.ServerName,
	enableMetrics bool,
	isBlacklistedOrBackingOffFn func(s spec.ServerName) (*statistics.ServerStatistics, error),
) *DeviceListUpdater {
	if enableMetrics {
		prometheus.MustRegister(deviceListUpdaterBackpressure, deviceListUpdaterServersRetrying)
	}
	return &DeviceListUpdater{
		process:                     process,
		userIDToMutex:               make(map[string]*sync.Mutex),
		mu:                          &sync.Mutex{},
		updateGeneration:            make(map[string]uint64),
		pendingUsers:                make(map[string]struct{}),
		pendingLocalLists:           make(map[string]map[string]uint64),
		staleMarks:                  make(chan struct{}, maxConcurrentStaleMarks),
		db:                          db,
		api:                         api,
		producer:                    producer,
		fedClient:                   fedClient,
		thisServer:                  thisServer,
		workerChans:                 make([]chan spec.ServerName, numWorkers),
		userIDToChan:                make(map[string]chan bool),
		userIDToChanMu:              &sync.Mutex{},
		fetching:                    make(map[string]struct{}),
		rsAPI:                       rsAPI,
		isBlacklistedOrBackingOffFn: isBlacklistedOrBackingOffFn,
	}
}

// Start the device list updater, which will try to refresh any stale device lists.
func (u *DeviceListUpdater) Start() error {
	for i := 0; i < len(u.workerChans); i++ {
		// Allocate a small buffer per channel.
		// If the buffer limit is reached, backpressure will cause the processing of EDUs
		// to stop (in this transaction) until key requests can be made.
		ch := make(chan spec.ServerName, 10)
		u.workerChans[i] = ch
		u.process.Go(func() { u.worker(ch, i) })
	}

	staleLists, err := u.db.StaleDeviceLists(u.process.Context(), []spec.ServerName{})
	if err != nil {
		return err
	}

	newStaleLists := dedupeStaleLists(staleLists)
	offset, step := time.Second*10, time.Second //nolint:mnd
	if max := len(newStaleLists); max > 120 {   //nolint:mnd
		step = (time.Second * 120) / time.Duration(max) //nolint:mnd
	}
	process.Stagger(u.process.Context(), newStaleLists, offset, step, func(userID string) {
		u.process.Go(func() { u.notifyWorkers(u.process.Context(), userID) })
	})
	return nil
}

// CleanUp removes stale device entries for users we don't share a room with anymore.
func (u *DeviceListUpdater) CleanUp() error {
	staleUsers, err := u.db.StaleDeviceLists(u.process.Context(), []spec.ServerName{})
	if err != nil {
		return err
	}

	res := rsapi.QueryLeftUsersResponse{}
	if err = u.rsAPI.QueryLeftUsers(u.process.Context(), &rsapi.QueryLeftUsersRequest{StaleDeviceListUsers: staleUsers}, &res); err != nil {
		return err
	}

	if len(res.LeftUsers) == 0 {
		return nil
	}
	logrus.Debugf("Deleting %d stale device list entries", len(res.LeftUsers))
	return u.db.DeleteStaleDeviceLists(u.process.Context(), res.LeftUsers)
}

func (u *DeviceListUpdater) mutex(userID string) *sync.Mutex {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.userIDToMutex[userID] == nil {
		u.userIDToMutex[userID] = &sync.Mutex{}
	}
	return u.userIDToMutex[userID]
}

// bumpUpdateGenerationLocked invalidates any full device-list fetch that began
// before the current update. The caller must hold the user's mutex.
func (u *DeviceListUpdater) bumpUpdateGenerationLocked(userID string) {
	u.generationMu.Lock()
	defer u.generationMu.Unlock()
	if u.updateGeneration == nil {
		u.updateGeneration = make(map[string]uint64)
	}
	u.updateGeneration[userID]++
}

// ManualUpdate invalidates the device list for the given user and fetches the latest and tracks it.
// Blocks until the device list is synced, its server is found to be awaiting a retry, the timeout
// is reached or ctx is done. The list is marked stale and fetched even if ctx ends first, which
// is an error if the list was not marked by then.
func (u *DeviceListUpdater) ManualUpdate(ctx context.Context, serverName spec.ServerName, userID string) error {
	// A refresh request carries no newer device information, so it does not
	// supersede a fetch that is already in flight. Discarding that fetch would
	// start a second one (and, in QueryKeys, a direct /keys/query) for the same
	// answer. Callers which do know of a newer change use InvalidateAndUpdate.
	u.manualMarksMu.Lock()
	if u.manualMarks == nil {
		u.manualMarks = make(map[string]*manualStaleMark)
	}
	work := u.manualMarks[userID]
	started := false
	if work == nil {
		started = true
		work = &manualStaleMark{marked: make(chan struct{}), notified: make(chan struct{})}
		u.manualMarks[userID] = work
		if !u.process.Go(func() {
			work.err = u.markStale(u.process.Context(), userID, false) //nolint:contextcheck // persistence must outlive the caller
			close(work.marked)
			u.manualMarksMu.Lock()
			delete(u.manualMarks, userID)
			u.manualMarksMu.Unlock()
			defer close(work.notified)
			if work.err == nil {
				u.notifyWorkers(ctx, userID)
			}
		}) {
			delete(u.manualMarks, userID)
			u.manualMarksMu.Unlock()
			if err := u.process.Context().Err(); err != nil {
				return err
			}
			return errors.New("device list updater is shutting down")
		}
	}
	u.manualMarksMu.Unlock()
	select {
	case <-work.marked:
		if work.err != nil {
			return fmt.Errorf("failed to mark device list for %s as stale: %w", userID, work.err)
		}
	case <-ctx.Done():
		return fmt.Errorf("still marking device list for %s as stale: %w", userID, ctx.Err())
	}
	if started {
		<-work.notified
	} else {
		// Only the write is shared. The caller which started it may have run out
		// of time and not wait for the fetch, so wait for it here.
		u.notifyWorkers(ctx, userID)
	}
	return nil
}

// InvalidateAndUpdate is ManualUpdate for a caller which has learnt that the
// user's devices changed, such as by seeing an unknown device. A fetch already
// in flight may predate that change, so its result is discarded.
func (u *DeviceListUpdater) InvalidateAndUpdate(ctx context.Context, serverName spec.ServerName, userID string) error {
	// The wake-up must not be lost: nothing else is sure to fetch the change.
	return u.markStaleAndNotify(context.WithoutCancel(ctx), userID, true)
}

func (u *DeviceListUpdater) markStaleAndNotify(ctx context.Context, userID string, supersede bool) error {
	// ctx limits how long the caller waits, also for a place in a full queue, but not
	// whether the list is marked stale.
	marked, notified := make(chan error, 1), make(chan struct{})
	if !u.process.Go(func() {
		defer close(notified)
		err := u.markStale(u.process.Context(), userID, supersede) //nolint:contextcheck // must outlive the caller
		marked <- err
		if err == nil {
			u.notifyWorkers(ctx, userID)
		}
	}) {
		if err := u.process.Context().Err(); err != nil {
			return err
		}
		return errors.New("device list updater is shutting down")
	}
	select {
	case err := <-marked:
		if err != nil {
			return fmt.Errorf("failed to mark device list for %s as stale: %w", userID, err)
		}
	case <-ctx.Done():
		return fmt.Errorf("still marking device list for %s as stale: %w", userID, ctx.Err())
	}
	<-notified
	return nil
}

func (u *DeviceListUpdater) markStale(ctx context.Context, userID string, supersede bool) error {
	if supersede {
		// This alone keeps an older fetch from marking the list fresh, so the
		// mutex need not be held during the write.
		mu := u.mutex(userID)
		mu.Lock()
		u.bumpUpdateGenerationLocked(userID)
		mu.Unlock()
	}
	// Callers which gave up leave their writes behind. Do not let those take all
	// the database connections at once.
	select {
	case u.staleMarks <- struct{}{}:
		defer func() { <-u.staleMarks }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return u.db.MarkDeviceListStale(ctx, userID, true)
}

// Update blocks until the update has been stored in the database. It blocks primarily for satisfying sytest,
// which assumes when /send 200 OKs that the device lists have been updated.
func (u *DeviceListUpdater) Update(ctx context.Context, event gomatrixserverlib.DeviceListUpdateEvent) error {
	isDeviceListStale, err := u.update(ctx, event)
	if err != nil {
		return err
	}
	if isDeviceListStale {
		// poke workers to handle stale device lists
		notifyStart := time.Now()
		// The wake-up must not be lost: clients only hear of the change once the
		// list was fetched.
		u.notifyWorkers(context.WithoutCancel(ctx), event.UserID)
		util.GetLogger(ctx).WithFields(logrus.Fields{
			"user_id":   event.UserID,
			"device_id": event.DeviceID,
			"notify_ms": time.Since(notifyStart).Milliseconds(),
		}).Trace("DeviceListUpdater notified workers")
	}
	return nil
}

func (u *DeviceListUpdater) update(ctx context.Context, event gomatrixserverlib.DeviceListUpdateEvent) (bool, error) {
	receivedAt := time.Now()
	mutexLookupStart := time.Now()
	mu := u.mutex(event.UserID)
	mutexLookedUpAt := time.Now()
	mu.Lock()
	lockedAt := time.Now()
	defer mu.Unlock()
	u.bumpUpdateGenerationLocked(event.UserID)
	// check if we have the prev IDs
	exists, err := u.db.PrevIDsExists(ctx, event.UserID, event.PrevID)
	checkedAt := time.Now()
	if err != nil {
		return false, fmt.Errorf("failed to check prev IDs exist for %s (%s): %w", event.UserID, event.DeviceID, err)
	}
	// if this is the first time we're hearing about this user, sync the device list manually.
	if len(event.PrevID) == 0 {
		exists = false
	}
	logger := util.GetLogger(ctx).WithFields(logrus.Fields{
		"prev_ids_exist": exists,
		"user_id":        event.UserID,
		"device_id":      event.DeviceID,
		"stream_id":      event.StreamID,
		"prev_ids":       event.PrevID,
		"display_name":   event.DeviceDisplayName,
		"deleted":        event.Deleted,
		// Timings tell apart an update held up in Dendrite from one whose change
		// notification reached /sync before the update itself was applied.
		"mutex_lookup_ms": mutexLookedUpAt.Sub(mutexLookupStart).Milliseconds(),
		"lock_wait_ms":    lockedAt.Sub(mutexLookedUpAt).Milliseconds(),
		"prev_ids_ms":     checkedAt.Sub(lockedAt).Milliseconds(),
	})
	logger.Trace("DeviceListUpdater.Update")

	// While a room has partial state we cannot tell who shares a room with the
	// user, so do not ask their server for the device list: hold the update until
	// the resync finishes, as Synapse does.
	partialStateStart := time.Now()
	deferred := !exists && !event.Deleted && u.deferWhilePartialState(ctx, event.UserID)
	if deferred {
		logger.WithFields(logrus.Fields{
			"partial_state_ms": time.Since(partialStateStart).Milliseconds(),
			"total_ms":         time.Since(receivedAt).Milliseconds(),
		}).Trace("DeviceListUpdater held update while a room has partial state")
		return false, nil
	}

	// if we haven't missed anything update the database and notify users
	if exists || event.Deleted {
		k := event.Keys
		if event.Deleted {
			k = nil
		}
		keys := []api.DeviceMessage{
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID:    event.DeviceID,
					DisplayName: event.DeviceDisplayName,
					KeyJSON:     k,
					UserID:      event.UserID,
				},
				StreamID: event.StreamID,
			},
		}

		// DeviceKeysJSON will side-effect modify this, so it needs
		// to be a copy, not sharing any pointers with the above.
		deviceKeysCopy := *keys[0].DeviceKeys
		deviceKeysCopy.KeyJSON = nil
		existingKeys := []api.DeviceMessage{
			{
				Type:       keys[0].Type,
				DeviceKeys: &deviceKeysCopy,
				StreamID:   keys[0].StreamID,
			},
		}

		// fetch what keys we had already and only emit changes
		if err = u.db.DeviceKeysJSON(ctx, existingKeys); err != nil {
			// non-fatal, log and continue
			util.GetLogger(ctx).WithError(err).WithField("user_id", event.UserID).Errorf(
				"failed to query device keys json for calculating diffs",
			)
		}

		err = u.db.StoreRemoteDeviceKeys(ctx, keys, nil)
		if err != nil {
			return false, fmt.Errorf("failed to store remote device keys for %s (%s): %w", event.UserID, event.DeviceID, err)
		}

		emitStart := time.Now()
		if err = emitDeviceKeyChanges(u.producer, existingKeys, keys, false); err != nil {
			return false, fmt.Errorf("failed to produce device key changes for %s (%s): %w", event.UserID, event.DeviceID, err)
		}
		logger.WithFields(logrus.Fields{
			"emit_ms":  time.Since(emitStart).Milliseconds(),
			"total_ms": time.Since(receivedAt).Milliseconds(),
		}).Trace("DeviceListUpdater applied update and announced key change")
		return false, nil
	}

	markStaleStart := time.Now()
	err = u.db.MarkDeviceListStale(ctx, event.UserID, true)
	if err != nil {
		return false, fmt.Errorf("failed to mark device list for %s as stale: %w", event.UserID, err)
	}
	logger.WithFields(logrus.Fields{
		"mark_stale_ms": time.Since(markStaleStart).Milliseconds(),
		"total_ms":      time.Since(receivedAt).Milliseconds(),
	}).Trace("DeviceListUpdater marked device list stale")

	return true, nil
}

// deferWhilePartialState records the user's update as pending and returns true if
// any room has partial state. Failing to find out counts as no.
func (u *DeviceListUpdater) deferWhilePartialState(ctx context.Context, userID string) bool {
	if u.rsAPI == nil {
		return false
	}
	rooms, err := u.rsAPI.GetPartialStateRoomIDs(ctx)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Warn("Failed to check for rooms with partial state")
		return false
	}
	if len(rooms) == 0 {
		return false
	}
	// A user known to be in a fully stated room is handled as usual: no resync is
	// going to say anything more about them. Membership in a partial-state room
	// does not establish this, since the resync may still remove that user, unless
	// they joined after we did: their join reached us directly.
	if user, parseErr := spec.NewUserID(userID, true); parseErr == nil {
		if joined, roomsErr := u.rsAPI.QueryRoomsForUser(ctx, *user, spec.Join); roomsErr == nil {
			partial := make(map[string]struct{}, len(rooms))
			for _, roomID := range rooms {
				partial[roomID] = struct{}{}
			}
			for _, roomID := range joined {
				if _, isPartial := partial[roomID.String()]; !isPartial {
					return false
				}
				later, laterErr := u.rsAPI.QueryMembersJoinedAfterPartialJoin(ctx, roomID.String())
				if laterErr == nil && slices.Contains(later, userID) {
					return false
				}
			}
		}
	}
	u.pendingMu.Lock()
	defer u.pendingMu.Unlock()
	u.pendingUsers[userID] = struct{}{}
	return true
}

// ListenForUnPartialStatedRooms makes the updater act on the device list updates it
// held back once the members of a room are known.
func (u *DeviceListUpdater) ListenForUnPartialStatedRooms() {
	if u.rsAPI == nil {
		return
	}
	u.rsAPI.RegisterUnPartialStatedHook(u.onRoomUnPartialStated)
}

func (u *DeviceListUpdater) onRoomUnPartialStated(ctx context.Context, roomID string) {
	if err := u.HandleRoomUnPartialStated(ctx, roomID); err != nil {
		util.GetLogger(ctx).WithError(err).WithField("room_id", roomID).Error("Failed to handle held back device list updates")
	}
}

// HandleRoomUnPartialStated is called when a room finishes its partial state
// resync. For each user in it whose device list update was held back, it marks the
// device list stale, so that it is fetched when next needed, and announces a key
// change so that the local users who share the room are told the devices changed.
func (u *DeviceListUpdater) HandleRoomUnPartialStated(ctx context.Context, roomID string) error {
	if u.rsAPI == nil {
		return nil
	}

	var res rsapi.QueryMembershipsForRoomResponse
	if err := u.rsAPI.QueryMembershipsForRoom(ctx, &rsapi.QueryMembershipsForRoomRequest{
		RoomID: roomID, JoinedOnly: true,
	}, &res); err != nil {
		return fmt.Errorf("failed to query the members of %s: %w", roomID, err)
	}

	// The servers in the room were only partly known until now, so a device list
	// change of one of our users may have missed some of them. Announce the lists
	// again, to all the servers that are in the room now.
	if err := u.replayLocalDeviceLists(ctx, roomID, res.JoinEvents); err != nil {
		return err
	}

	// Device lists fetched while the members of the room were not all known were not
	// kept current by changes from the room, so they are fetched again when next needed.
	// Those who joined after we did, and are still joined, were followed from the start, so
	// only the others are fetched again. That includes those who were believed joined until
	// the resync, and if we cannot tell who is who, everyone.
	stillJoined := make(map[string]struct{}, len(res.JoinEvents))
	for _, ev := range res.JoinEvents {
		if ev.StateKey != nil {
			stillJoined[*ev.StateKey] = struct{}{}
		}
	}
	keep := map[string]struct{}{}
	candidates := make(map[string]struct{}, len(stillJoined))
	for userID := range stillJoined {
		candidates[userID] = struct{}{}
	}
	members, snapshotKnown := u.rsAPI.TakeMembersJoinedDuringPartialState(roomID)
	if snapshotKnown {
		for _, userID := range members.Joined {
			candidates[userID] = struct{}{}
		}
		interrupted := make(map[string]struct{}, len(members.Interrupted))
		for _, userID := range members.Interrupted {
			interrupted[userID] = struct{}{}
		}
		for _, userID := range members.Later {
			_, joined := stillJoined[userID]
			if _, gap := interrupted[userID]; joined && !gap {
				keep[userID] = struct{}{}
			}
		}
	}
	memberIDs := make([]string, 0, len(candidates))
	for userID := range candidates {
		if _, ok := keep[userID]; !ok {
			memberIDs = append(memberIDs, userID)
		}
	}
	fresh, err := u.db.FreshDeviceLists(ctx, memberIDs)
	logger := util.GetLogger(ctx)
	logger.WithFields(logrus.Fields{
		"room_id":     roomID,
		"snapshot":    snapshotKnown,
		"candidates":  len(memberIDs),
		"kept":        len(keep),
		"fetched":     len(fresh),
		"later":       len(members.Later),
		"joined":      len(members.Joined),
		"interrupted": len(members.Interrupted),
		"now_joined":  len(stillJoined),
	}).Info("Forgetting the device lists fetched while the room had partial state")
	logger.WithFields(logrus.Fields{
		"room_id":     roomID,
		"fresh":       fresh,
		"later":       members.Later,
		"joined":      members.Joined,
		"interrupted": members.Interrupted,
	}).Debug("Device lists fetched while the room had partial state")
	if err != nil {
		return fmt.Errorf("failed to find the device lists of %s that were fetched: %w", roomID, err)
	}
	// Forget that they were fetched, rather than marking them stale, which would make
	// the updater fetch all of them at once instead of when a client next asks.
	if len(fresh) > 0 {
		if err = u.db.DeleteStaleDeviceLists(ctx, fresh); err != nil {
			return fmt.Errorf("failed to forget the fetched device lists of %s: %w", roomID, err)
		}
	}

	var changed []string
	u.pendingMu.Lock()
	for _, ev := range res.JoinEvents {
		if ev.StateKey == nil {
			continue
		}
		if _, ok := u.pendingUsers[*ev.StateKey]; ok {
			changed = append(changed, *ev.StateKey)
			delete(u.pendingUsers, *ev.StateKey)
		}
	}
	u.pendingMu.Unlock()

	for _, userID := range changed {
		mu := u.mutex(userID)
		mu.Lock()
		u.bumpUpdateGenerationLocked(userID)
		err := u.db.MarkDeviceListStale(ctx, userID, true)
		mu.Unlock()
		if err != nil {
			return fmt.Errorf("failed to mark device list for %s as stale: %w", userID, err)
		}
		if err := u.producer.ProduceKeyChanges([]api.DeviceMessage{{
			Type:       api.TypeDeviceKeyUpdate,
			DeviceKeys: &api.DeviceKeys{UserID: userID},
		}}); err != nil {
			return fmt.Errorf("failed to announce the device list change of %s: %w", userID, err)
		}
	}
	return nil
}

// NoteLocalDeviceChange records that the device list of a local user changed, if
// that happened while a room had partial state, to announce it again once the
// servers of the room are all known.
func (u *DeviceListUpdater) NoteLocalDeviceChange(ctx context.Context, userID string) error {
	if u.rsAPI == nil {
		return nil
	}
	// Ask outside pendingMu: a slow or stalled roomserver lookup must not block
	// every other local device change and announcement.
	rooms, err := u.rsAPI.GetPartialStateRoomIDs(ctx)
	if err != nil {
		return fmt.Errorf("get partial state room IDs: %w", err)
	}
	if len(rooms) == 0 {
		return nil
	}
	u.pendingMu.Lock()
	defer u.pendingMu.Unlock()
	u.pendingLocalGeneration++
	generation := u.pendingLocalGeneration
	for _, roomID := range rooms {
		if u.pendingLocalLists[roomID] == nil {
			u.pendingLocalLists[roomID] = make(map[string]uint64)
		}
		u.pendingLocalLists[roomID][userID] = generation
	}
	return nil
}

// replayLocalDeviceLists announces the device lists of the local users among the
// given joins that changed while some room had partial state, so that the
// federation sender sends them to the servers of their rooms again.
func (u *DeviceListUpdater) replayLocalDeviceLists(ctx context.Context, roomID string, joins []synctypes.ClientEvent) error {
	users := make(map[string]uint64)
	u.pendingMu.Lock()
	pending := u.pendingLocalLists[roomID]
	pendingAtStart := make(map[string]uint64, len(pending))
	for userID, generation := range pending {
		pendingAtStart[userID] = generation
	}
	for _, ev := range joins {
		if ev.StateKey == nil {
			continue
		}
		if generation, ok := pending[*ev.StateKey]; ok {
			users[*ev.StateKey] = generation
		}
	}
	u.pendingMu.Unlock()

	for userID := range users {
		msgs, err := u.db.DeviceKeysForUser(ctx, userID, nil, true)
		if err != nil {
			return fmt.Errorf("failed to load the device lists of %s: %w", userID, err)
		}
		if len(msgs) > 0 {
			if err = u.producer.ProduceKeyChanges(msgs); err != nil {
				return fmt.Errorf("failed to announce the device lists of %s: %w", userID, err)
			}
		}
	}

	// This room is complete. Drop the changes we replayed, but keep any newer
	// change recorded while the replay was in progress. Users who were not members
	// need no replay for this room.
	u.pendingMu.Lock()
	for userID, generation := range pendingAtStart {
		if u.pendingLocalLists[roomID][userID] == generation {
			delete(u.pendingLocalLists[roomID], userID)
		}
	}
	if len(u.pendingLocalLists[roomID]) == 0 {
		delete(u.pendingLocalLists, roomID)
	}
	u.pendingMu.Unlock()
	return nil
}

// notifyWorkers wakes the worker for the user's server and waits until it has dealt
// with the user, for at most 10 seconds or until ctx is done.
func (u *DeviceListUpdater) notifyWorkers(ctx context.Context, userID string) {
	_, remoteServer, err := gomatrixserverlib.SplitID('@', userID)
	if err != nil {
		return
	}
	_, err = u.isBlacklistedOrBackingOffFn(remoteServer)
	var federationClientError *fedsenderapi.FederationClientError
	if errors.As(err, &federationClientError) {
		if federationClientError.Blacklisted {
			return
		}
	}

	hash := fnv.New32a()
	_, _ = hash.Write([]byte(remoteServer))
	index := int(int64(hash.Sum32()) % int64(len(u.workerChans)))

	ch := u.assignChannel(userID)
	logger := logrus.WithFields(logrus.Fields{
		"user_id": userID,
		"worker":  index,
	})
	// Since workerChans are buffered, we only increment here and let the worker
	// decrement it once it is done processing.
	backpressure := deviceListUpdaterBackpressure.With(prometheus.Labels{"worker_id": strconv.Itoa(index)})
	backpressure.Inc()
	enqueuedAt := time.Now()
	// Wake the worker even if the caller has no time left to wait for it.
	select {
	case u.workerChans[index] <- remoteServer:
	default:
		select {
		case u.workerChans[index] <- remoteServer:
		case <-ctx.Done():
			// The queue is full. Only ManualUpdate can give up here: its caller asks
			// the server directly instead, and the list stays marked stale, so the
			// next query tries again.
			backpressure.Dec()
			u.releaseChannel(userID, ch)
			return
		case <-u.process.Context().Done():
			u.clearChannel(userID)
			return
		}
	}
	logger.WithField("enqueue_ms", time.Since(enqueuedAt).Milliseconds()).Trace("Queued device list worker")
	waitStart := time.Now()
	select {
	case <-ch:
		logger.WithField("wait_ms", time.Since(waitStart).Milliseconds()).Trace("Device list worker finished")
	case <-ctx.Done():
		logger.WithField("wait_ms", time.Since(waitStart).Milliseconds()).Debug("Stopped waiting for device list worker")
	case <-u.process.Context().Done():
		return
	case <-time.After(10 * time.Second):
		// we don't return an error in this case as it's not a failure condition.
		// we mainly block for the benefit of sytest anyway
		logger.WithField("wait_ms", time.Since(waitStart).Milliseconds()).Debug("Timed out waiting for device list worker")
	}
}

func (u *DeviceListUpdater) assignChannel(userID string) chan bool {
	u.userIDToChanMu.Lock()
	defer u.userIDToChanMu.Unlock()
	if ch, ok := u.userIDToChan[userID]; ok {
		if u.userIDToChanRefs == nil {
			u.userIDToChanRefs = make(map[string]int)
		}
		u.userIDToChanRefs[userID]++
		return ch
	}
	ch := make(chan bool)
	u.userIDToChan[userID] = ch
	if u.userIDToChanRefs == nil {
		u.userIDToChanRefs = make(map[string]int)
	}
	u.userIDToChanRefs[userID] = 1
	return ch
}

// releaseChannel drops a caller that gave up before its server was queued.
// Other callers may share the registration, or a worker may already own it.
func (u *DeviceListUpdater) releaseChannel(userID string, ch chan bool) {
	u.userIDToChanMu.Lock()
	defer u.userIDToChanMu.Unlock()
	if current, ok := u.userIDToChan[userID]; !ok || current != ch {
		return
	}
	if u.userIDToChanRefs[userID] > 1 {
		u.userIDToChanRefs[userID]--
		return
	}
	close(ch)
	delete(u.userIDToChan, userID)
	delete(u.userIDToChanRefs, userID)
}

func (u *DeviceListUpdater) clearChannel(userID string) {
	u.userIDToChanMu.Lock()
	defer u.userIDToChanMu.Unlock()
	if ch, ok := u.userIDToChan[userID]; ok {
		close(ch)
		delete(u.userIDToChan, userID)
		delete(u.userIDToChanRefs, userID)
	}
}

// releaseServerWaiters unblocks everyone waiting for a device list of the server,
// because it will not be asked again until its retry is due. Their lists stay
// marked stale and are fetched then.
func (u *DeviceListUpdater) releaseServerWaiters(serverName spec.ServerName) {
	u.userIDToChanMu.Lock()
	defer u.userIDToChanMu.Unlock()
	for userID, ch := range u.userIDToChan {
		if _, domain, err := gomatrixserverlib.SplitID('@', userID); err == nil && domain == serverName {
			close(ch)
			delete(u.userIDToChan, userID)
			delete(u.userIDToChanRefs, userID)
		}
	}
}

func (u *DeviceListUpdater) worker(ch chan spec.ServerName, workerID int) {
	retries := make(map[spec.ServerName]time.Time)
	retriesMu := &sync.Mutex{}
	// restarter goroutine which will inject failed servers into ch when it is time
	u.process.Go(func() {
		var serversToRetry []spec.ServerName
		for {
			// nuke serversToRetry by re-slicing it to be "empty".
			// The capacity of the slice is unchanged, which ensures we can reuse the memory.
			serversToRetry = serversToRetry[:0]

			retriesMu.Lock()
			deviceListUpdaterServersRetrying.With(prometheus.Labels{"worker_id": strconv.Itoa(workerID)}).Set(float64(len(retries)))
			retriesMu.Unlock()
			if !process.Sleep(u.process.Context(), time.Second*2) { //nolint:mnd // Preserve the existing retry interval.
				return
			}

			// -2, so we have space for incoming device list updates over federation
			maxServers := (cap(ch) - len(ch)) - 2 //nolint:mnd
			if maxServers <= 0 {
				continue
			}

			retriesMu.Lock()
			now := time.Now()
			for srv, retryAt := range retries {
				if now.After(retryAt) {
					serversToRetry = append(serversToRetry, srv)
					if maxServers == len(serversToRetry) {
						break
					}
				}
			}

			for _, srv := range serversToRetry {
				delete(retries, srv)
			}
			retriesMu.Unlock()

			for _, srv := range serversToRetry {
				deviceListUpdaterBackpressure.With(prometheus.Labels{"worker_id": strconv.Itoa(workerID)}).Inc()
				select {
				case ch <- srv:
				case <-u.process.Context().Done():
					return
				}
			}
		}
	})
	for {
		var serverName spec.ServerName
		select {
		case serverName = <-ch:
		case <-u.process.Context().Done():
			return
		}
		retriesMu.Lock()
		_, exists := retries[serverName]
		retriesMu.Unlock()

		// If the serverName is coming from retries, maybe it was
		// blacklisted in the meantime.
		_, err := u.isBlacklistedOrBackingOffFn(serverName)
		var federationClientError *fedsenderapi.FederationClientError
		// unwrap errors and check for FederationClientError, if found, federationClientError will be not nil
		errors.As(err, &federationClientError)
		isBlacklisted := federationClientError != nil && federationClientError.Blacklisted

		// Don't retry a server that we're already waiting for or is blacklisted by now.
		if exists || isBlacklisted {
			u.releaseServerWaiters(serverName)
			deviceListUpdaterBackpressure.With(prometheus.Labels{"worker_id": strconv.Itoa(workerID)}).Dec()
			continue
		}
		waitTime, shouldRetry := u.processServer(serverName)
		if shouldRetry {
			retriesMu.Lock()
			if _, exists = retries[serverName]; !exists {
				retries[serverName] = time.Now().Add(waitTime)
			}
			retriesMu.Unlock()
			// One failure ends the round, so other users may not have been tried.
			u.releaseServerWaiters(serverName)
		}
		deviceListUpdaterBackpressure.With(prometheus.Labels{"worker_id": strconv.Itoa(workerID)}).Dec()
	}
}

func (u *DeviceListUpdater) processServer(serverName spec.ServerName) (time.Duration, bool) {
	ctx := u.process.Context()
	// If the process.Context is canceled, there is no need to go further.
	// This avoids spamming the logs when shutting down
	if errors.Is(ctx.Err(), context.Canceled) {
		return defaultWaitTime, false
	}

	logger := util.GetLogger(ctx).WithField("server_name", serverName)
	deviceListUpdateCount.WithLabelValues(string(serverName)).Inc()

	waitTime := defaultWaitTime // How long should we wait to try again?
	successCount := 0           // How many user requests failed?

	userIDs, err := u.db.StaleDeviceLists(ctx, []spec.ServerName{serverName})
	if err != nil {
		logger.WithError(err).Error("Failed to load stale device lists")
		return waitTime, true
	}

	for _, userID := range userIDs {
		userWait, err := u.processServerUser(ctx, serverName, userID)
		if err != nil {
			if errors.Is(err, errDeviceListFetchSuperseded) {
				// The newer update already left this user's list stale. Retry
				// promptly, but keep processing other users on this server.
				waitTime = 0
				continue
			}
			if userWait > waitTime {
				waitTime = userWait
			}
			break
		}
		successCount++
	}

	allUsersSucceeded := successCount == len(userIDs)
	if !allUsersSucceeded {
		logger.WithFields(logrus.Fields{
			"total":     len(userIDs),
			"succeeded": successCount,
			"failed":    len(userIDs) - successCount,
			"wait_time": waitTime,
		}).Debug("Failed to query device keys for some users")
	}
	return waitTime, !allUsersSucceeded
}

func (u *DeviceListUpdater) processServerUser(ctx context.Context, serverName spec.ServerName, userID string) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if !u.beginFetch(userID) {
		// Another fetch for this user is already in flight. It will store the
		// answer, mark the list fresh and clear the user's channel, so a second
		// request would only duplicate it.
		return defaultWaitTime, nil
	}

	// If we are processing more than one user per server, this unblocks further calls to Update
	// immediately instead of just after **all** users have been processed.
	defer u.clearChannel(userID)
	defer u.endFetch(userID)
	updateGeneration := u.currentUpdateGeneration(userID)

	logger := util.GetLogger(ctx).WithFields(logrus.Fields{
		"server_name": serverName,
		"user_id":     userID,
	})
	fetchStart := time.Now()
	res, err := u.fedClient.GetUserDevices(ctx, u.thisServer, serverName, userID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return time.Minute * 10, err //nolint:mnd
		}
		var unmarshalErr *json.UnmarshalTypeError
		var syntaxErr *json.SyntaxError
		var fedErr *fedsenderapi.FederationClientError
		var netErr net.Error
		var httpErr gomatrix.HTTPError
		switch {
		case errors.As(err, &unmarshalErr), errors.As(err, &syntaxErr):
			logger.WithError(err).Debugf("Device list update for %q contained invalid JSON", userID)
			return defaultWaitTime, nil
		case errors.As(err, &fedErr):
			if fedErr.RetryAfter > 0 {
				return fedErr.RetryAfter, err
			} else if fedErr.Blacklisted {
				return time.Hour * 8, err //nolint:mnd
			}
		case errors.As(err, &netErr):
			// Use the default waitTime, if it's a timeout.
			// It probably doesn't make sense to try further users.
			if !netErr.Timeout() {
				logger.WithError(netErr).Debug("GetUserDevices returned net.Error")
				return time.Minute * 10, err //nolint:mnd
			}
		case errors.As(err, &httpErr):
			// The remote server returned an error, give it some time to recover.
			// This is to avoid spamming remote servers, which may not be Matrix servers anymore.
			if httpErr.Code >= 300 { //nolint:mnd
				logger.WithError(httpErr).Debug("GetUserDevices returned gomatrix.HTTPError")
				return hourWaitTime, err
			}
		default:
			// Something else failed
			logger.WithError(err).Debugf("GetUserDevices returned unknown error type: %T", err)
			return time.Minute * 10, err //nolint:mnd
		}
	}
	if res.UserID != userID {
		logger.WithError(err).Debugf("User ID %q in device list update response doesn't match expected %q", res.UserID, userID)
		return defaultWaitTime, nil
	}
	logger.WithField("fetch_ms", time.Since(fetchStart).Milliseconds()).Trace("Fetched remote device list")
	userMu := u.mutex(userID)
	userMu.Lock()
	defer userMu.Unlock()
	if u.generation(userID) != updateGeneration {
		logger.Debug("Discarded device list fetch superseded by a newer update")
		return defaultWaitTime, errDeviceListFetchSuperseded
	}

	if res.MasterKey != nil || res.SelfSigningKey != nil {
		uploadReq := &api.PerformUploadDeviceKeysRequest{
			UserID: userID,
		}
		uploadRes := &api.PerformUploadDeviceKeysResponse{}
		if res.MasterKey != nil {
			if err = sanityCheckKey(*res.MasterKey, userID, fclient.CrossSigningKeyPurposeMaster); err == nil {
				uploadReq.MasterKey = *res.MasterKey
			}
		}
		if res.SelfSigningKey != nil {
			if err = sanityCheckKey(*res.SelfSigningKey, userID, fclient.CrossSigningKeyPurposeSelfSigning); err == nil {
				uploadReq.SelfSigningKey = *res.SelfSigningKey
			}
		}
		u.api.PerformUploadDeviceKeys(ctx, uploadReq, uploadRes)
		if uploadRes.Error != nil {
			return defaultWaitTime, fmt.Errorf("failed to store cross-signing keys for %s: %s", userID, uploadRes.Error.Err)
		}
	}
	err = u.updateDeviceList(&res) //nolint:contextcheck
	if err != nil {
		logger.WithError(err).Error("Fetched device list but failed to store/emit it")
		return defaultWaitTime, err
	}
	return defaultWaitTime, nil
}

// beginFetch records that this user's device list is being fetched and reports
// whether the caller is the fetch that owns it. It must be called once the fetch
// is finished.
func (u *DeviceListUpdater) beginFetch(userID string) bool {
	u.fetchingMu.Lock()
	defer u.fetchingMu.Unlock()
	if _, ok := u.fetching[userID]; ok {
		return false
	}
	u.fetching[userID] = struct{}{}
	return true
}

func (u *DeviceListUpdater) endFetch(userID string) {
	u.fetchingMu.Lock()
	delete(u.fetching, userID)
	u.fetchingMu.Unlock()
}

func (u *DeviceListUpdater) currentUpdateGeneration(userID string) uint64 {
	mu := u.mutex(userID)
	mu.Lock()
	defer mu.Unlock()
	return u.generation(userID)
}

// generation returns the user's update count. Callers also hold the user's
// mutex when the value must stay valid across a check-and-store.
func (u *DeviceListUpdater) generation(userID string) uint64 {
	u.generationMu.Lock()
	defer u.generationMu.Unlock()
	return u.updateGeneration[userID]
}

// updateDeviceList stores a fetched list. The caller must hold the user's mutex
// and verify the fetch generation before calling this method.
func (u *DeviceListUpdater) updateDeviceList(res *fclient.RespUserDevices) error {
	ctx := u.process.Context() // Persistence outlives individual requests, but not ownership.
	keys := make([]api.DeviceMessage, 0, len(res.Devices))
	for _, device := range res.Devices {
		keyJSON, err := json.Marshal(device.Keys)
		if err != nil {
			util.GetLogger(ctx).WithField("keys", device.Keys).Error("failed to marshal keys, skipping device")
			continue
		}
		keys = append(keys, api.DeviceMessage{
			Type:     api.TypeDeviceKeyUpdate,
			StreamID: res.StreamID,
			DeviceKeys: &api.DeviceKeys{
				DeviceID:    device.DeviceID,
				DisplayName: device.DisplayName,
				UserID:      res.UserID,
				KeyJSON:     keyJSON,
			},
		})
	}

	deviceCount := len(keys)
	if deviceCount == 0 {
		// The user has no devices left. Keep an empty row for each cached device,
		// as for a single deleted device, so that the deletions are announced
		// again if announcing them fails below. If nothing was cached, nothing
		// changed: announcing it would only repeat the user's join to clients.
		existing, loadErr := u.db.DeviceKeysForUser(ctx, res.UserID, nil, true)
		if loadErr != nil {
			return fmt.Errorf("failed to load previous device keys: %w", loadErr)
		}
		for _, device := range existing {
			if device.DeviceID == "" {
				continue
			}
			keys = append(keys, api.DeviceMessage{
				Type:       api.TypeDeviceKeyUpdate,
				StreamID:   res.StreamID,
				DeviceKeys: &api.DeviceKeys{UserID: res.UserID, DeviceID: device.DeviceID},
			})
		}
	}
	err := u.db.StoreRemoteDeviceKeys(ctx, keys, []string{res.UserID})
	if err != nil {
		return fmt.Errorf("failed to store remote device keys: %w", err)
	}
	// A full stale-list refresh is our recovery path after missing updates, so
	// shared users should be prompted to re-check this user's device list even
	// if the final snapshot happens to match what was already cached locally.
	err = u.producer.ProduceKeyChanges(keys)
	if err != nil {
		return fmt.Errorf("failed to emit key changes for fresh device list: %w", err)
	}
	err = u.db.MarkDeviceListStale(ctx, res.UserID, false)
	if err != nil {
		return fmt.Errorf("failed to mark device list as fresh: %w", err)
	}
	util.GetLogger(ctx).WithFields(logrus.Fields{
		"user_id":      res.UserID,
		"device_count": deviceCount,
		"stream_id":    res.StreamID,
	}).Trace("DeviceListUpdater announced fresh device list")
	return nil
}

// dedupeStaleLists de-duplicates the stateList entries using the domain.
// This is used on startup, processServer is getting all users anyway, so
// there is no need to send every user to the workers.
func dedupeStaleLists(staleLists []string) []string {
	seenDomains := make(map[spec.ServerName]struct{})
	newStaleLists := make([]string, 0, len(staleLists))
	for _, userID := range staleLists {
		_, domain, err := gomatrixserverlib.SplitID('@', userID)
		if err != nil {
			// non-fatal and should not block starting up
			continue
		}
		if _, ok := seenDomains[domain]; ok {
			continue
		}
		newStaleLists = append(newStaleLists, userID)
		seenDomains[domain] = struct{}{}
	}
	return newStaleLists
}
