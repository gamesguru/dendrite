// Copyright 2026 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/internal/reconciliation"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/process"
)

const (
	msc4521Prefix  = "/_matrix/federation/unstable/tk.nutra.msc0501/"
	msc4521Feature = "tk.nutra.msc4521.digest." + reconciliation.DigestType

	// The reconcileWorkers constant bounds how many rooms are reconciled at
	// once, and reconcileQueueSize how many may wait. A room which does not fit
	// is picked up by a later catch-up sweep.
	reconcileWorkers   = 4
	reconcileQueueSize = 1024
	// The reconcilePeersPerPass constant bounds the servers asked about one
	// room in one pass.
	reconcilePeersPerPass = 3
	// The reconcileDebounce constant lets a burst of room events settle into
	// one pass.
	reconcileDebounce = 500 * time.Millisecond
	// The reconcileMinInterval constant separates exchanges with one server
	// about one room, so storing the events of one exchange cannot start the
	// next at once.
	reconcileMinInterval    = time.Second
	reconcileRequestTimeout = 5 * time.Second
	reconcileTimeout        = 30 * time.Second
	// The reconcileImportReserve constant is the end of a pass which fetching
	// may not use, so events already fetched can still be imported.
	reconcileImportReserve = 10 * time.Second
	// The reconcileMaxRetryDelay constant caps the wait after a failed exchange.
	reconcileMaxRetryDelay = time.Minute

	// The maxReconcileFetches constant bounds the events fetched in one
	// exchange, and maxReconcileFetchFailures the failures after which the
	// peer's claim is distrusted and the next exchange is delayed.
	maxReconcileFetches       = 32
	maxReconcileFetchFailures = 3
	// The reconcileDistrust constant is how long a server which made an
	// unreliable claim about a room is left alone.
	reconcileDistrust = 30 * time.Second
	// The reconcileEventMemory constant is how long an event a server offered,
	// but which could not be used, is not asked of it again.
	reconcileEventMemory   = time.Hour
	reconcileSupportMemory = time.Hour

	// The first eight rounds split the whole hash space into at most
	// reconcileMaxBuckets buckets. Each later round halves the part covered, so
	// that a larger difference is repaired a slice at a time.
	reconcileDiffRounds = 14
	reconcileRootCap    = 32
	reconcileMaxBuckets = 128
	reconcileMaxDepth   = 32
)

// reconcileImporter is the part of the roomserver API which stores fetched
// events. It is requested by type assertion so test doubles that only implement
// FederationRoomserverAPI keep compiling.
type reconcileImporter interface {
	PerformAdminImportEvents(
		ctx context.Context, roomID string, pdus []json.RawMessage, origin spec.ServerName,
	) ([]roomserverAPI.AdminImportResult, error)
}

type reconcileDigest struct {
	Digest          string   `json:"digest"`
	DigestType      string   `json:"digest_type"`
	KnownEventCount uint64   `json:"known_event_count"`
	FrameID         string   `json:"frame_id"`
	FrameEventIDs   []string `json:"frame_event_ids"`
}

type reconcileDiff struct {
	MissingEventIDs []string `json:"missing_event_ids"`
	SketchStatus    string   `json:"sketch_status"`
}

type reconcileBucket struct {
	Depth    uint64 `json:"depth"`
	Prefix   string `json:"prefix"`
	Capacity uint64 `json:"capacity"`
}

type fetchedReconcileEvent struct {
	raw   json.RawMessage
	event gomatrixserverlib.PDU
}

type reconcileSupport struct {
	supported bool
	until     time.Time
}

// errReconcileDenied stops an exchange with a server which the room's ACLs no
// longer allow.
var errReconcileDenied = errors.New("server is blocked by the room's server ACLs")

// errReconcileUndecodable means that not even the narrowest room_diff round
// could be decoded.
var errReconcileUndecodable = errors.New("room_diff could not decode the difference")

// MSC4521Reconciler starts reconciliation exchanges towards the other servers
// in a room: shortly after local activity in it, and in a periodic catch-up
// sweep which finds what was missed while a server could not be reached.
type MSC4521Reconciler struct {
	processContext  *process.ProcessContext
	db              storage.Database
	rsAPI           roomserverAPI.FederationRoomserverAPI
	federation      fclient.FederationClient
	identity        fclient.SigningIdentity
	origin          spec.ServerName
	catchUpInterval time.Duration

	queue chan string

	mu sync.Mutex
	// queued holds the rooms waiting in the debounce delay or the queue.
	queued map[string]struct{}
	// notBefore maps a room and server to when they may next be asked.
	notBefore map[string]time.Time
	// unusable maps a room, server and event ID to when that server may be
	// asked for the event again.
	unusable map[string]time.Time
	support  map[spec.ServerName]reconcileSupport
}

// NewMSC4521Reconciler returns a reconciler. It does nothing until Start is
// called.
func NewMSC4521Reconciler(
	processContext *process.ProcessContext,
	cfg *config.Zendrite,
	db storage.Database,
	rsAPI roomserverAPI.FederationRoomserverAPI,
	federation fclient.FederationClient,
) *MSC4521Reconciler {
	interval := cfg.FederationAPI.MSC4521CatchUpInterval
	if interval <= 0 {
		interval = config.DefaultMSC4521CatchUpInterval
	}
	return &MSC4521Reconciler{
		processContext:  processContext,
		db:              db,
		rsAPI:           rsAPI,
		federation:      federation,
		identity:        cfg.Global.SigningIdentity,
		origin:          cfg.Global.ServerName,
		catchUpInterval: interval,
		queue:           make(chan string, reconcileQueueSize),
		queued:          make(map[string]struct{}),
		notBefore:       make(map[string]time.Time),
		unusable:        make(map[string]time.Time),
		support:         make(map[spec.ServerName]reconcileSupport),
	}
}

// ObserveRoom schedules a pass over a room with local activity. It does not
// block and is safe to call from a consumer goroutine.
func (r *MSC4521Reconciler) ObserveRoom(roomID string) {
	if r == nil || roomID == "" {
		return
	}
	if !r.markQueued(roomID) {
		return
	}
	time.AfterFunc(reconcileDebounce, func() { r.enqueue(roomID) })
}

// Start launches the workers and the catch-up sweep until the process shuts
// down.
func (r *MSC4521Reconciler) Start() {
	for range reconcileWorkers {
		r.processContext.Go(r.work)
	}
	r.processContext.Go(r.sweep)
}

func (r *MSC4521Reconciler) markQueued(roomID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.queued[roomID]; ok {
		return false
	}
	if len(r.queued) >= reconcileQueueSize {
		return false
	}
	r.queued[roomID] = struct{}{}
	return true
}

func (r *MSC4521Reconciler) unmarkQueued(roomID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.queued, roomID)
}

// enqueue hands a marked room to the workers, dropping it if they are too far
// behind.
func (r *MSC4521Reconciler) enqueue(roomID string) {
	select {
	case r.queue <- roomID:
	default:
		r.unmarkQueued(roomID)
	}
}

func (r *MSC4521Reconciler) work() {
	ctx := r.processContext.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case roomID := <-r.queue:
			// Unmarked before the pass, so activity during it schedules another.
			r.unmarkQueued(roomID)
			passCtx, cancel := context.WithTimeout(ctx, reconcileTimeout)
			r.reconcileRoom(passCtx, roomID)
			cancel()
		}
	}
}

func (r *MSC4521Reconciler) sweep() {
	ctx := r.processContext.Context()
	ticker := time.NewTicker(r.catchUpInterval)
	defer ticker.Stop()
	// cursor is the last room queued, so rooms which do not fit in the queue
	// are picked up by a later sweep.
	cursor := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		r.expireMemory()
		rooms, next, err := r.sweepPage(ctx, cursor, reconcileQueueSize)
		if err != nil {
			logrus.WithError(err).Debug("[MSC4521] Failed to enumerate rooms")
			continue
		}
		cursor = next
		for _, roomID := range rooms {
			if r.markQueued(roomID) {
				r.enqueue(roomID)
			}
		}
	}
}

// sweepPage returns up to limit rooms following cursor in room ID order,
// wrapping around to the start, and the cursor for the next sweep.
func (r *MSC4521Reconciler) sweepPage(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	rooms, err := r.db.GetRoomsWithJoinedHosts(ctx, cursor, limit)
	if err != nil {
		return nil, cursor, err
	}
	if len(rooms) < limit && cursor != "" {
		// A room returned twice is only queued once.
		wrapped, err := r.db.GetRoomsWithJoinedHosts(ctx, "", limit-len(rooms))
		if err != nil {
			return nil, cursor, err
		}
		rooms = append(rooms, wrapped...)
	}
	if len(rooms) == 0 {
		return nil, "", nil
	}
	return rooms, rooms[len(rooms)-1], nil
}

func (r *MSC4521Reconciler) expireMemory() {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, entries := range []map[string]time.Time{r.notBefore, r.unusable} {
		for key, until := range entries {
			if now.After(until) {
				delete(entries, key)
			}
		}
	}
	for serverName, support := range r.support {
		if now.After(support.until) {
			delete(r.support, serverName)
		}
	}
}

func (r *MSC4521Reconciler) reconcileRoom(ctx context.Context, roomID string) {
	importer, ok := r.rsAPI.(reconcileImporter)
	if !ok {
		return
	}
	hosts, err := r.db.GetJoinedHosts(ctx, roomID)
	if err != nil {
		logrus.WithError(err).WithField("room_id", roomID).Debug("[MSC4521] Failed to list joined servers")
		return
	}
	seen := map[spec.ServerName]struct{}{r.origin: {}}
	servers := make([]spec.ServerName, 0, len(hosts))
	for _, host := range hosts {
		if _, dup := seen[host.ServerName]; !dup {
			seen[host.ServerName] = struct{}{}
			servers = append(servers, host.ServerName)
		}
	}
	rand.Shuffle(len(servers), func(i, j int) { servers[i], servers[j] = servers[j], servers[i] })

	asked := 0
	for _, serverName := range servers {
		if asked == reconcilePeersPerPass || ctx.Err() != nil {
			return
		}
		key := reconcileKey(roomID, string(serverName))
		if !r.claim(key) {
			continue
		}
		asked++
		if err := r.exchange(ctx, importer, roomID, serverName); err != nil {
			wait := min(r.catchUpInterval, reconcileMaxRetryDelay)
			if errors.Is(err, errReconcileUndecodable) {
				// Asking again soon would repeat the same requests.
				wait = max(r.catchUpInterval, reconcileEventMemory)
			}
			r.delay(key, wait)
			logrus.WithError(err).WithFields(logrus.Fields{
				"room_id": roomID, "server_name": serverName,
			}).Debug("[MSC4521] Outbound exchange did not complete")
		}
	}
}

// claim reports whether a room and server may be asked about now, and if so
// holds off the next exchange. Two workers cannot claim the same pair within
// the longest an exchange may take.
func (r *MSC4521Reconciler) claim(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Now().Before(r.notBefore[key]) {
		return false
	}
	r.notBefore[key] = time.Now().Add(reconcileTimeout)
	return true
}

func (r *MSC4521Reconciler) delay(key string, wait time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notBefore[key] = time.Now().Add(max(wait, reconcileMinInterval))
}

func reconcileKey(roomID, other string) string { return roomID + "\x00" + other }

func unusableKey(roomID string, serverName spec.ServerName, eventID string) string {
	return reconcileKey(reconcileKey(roomID, string(serverName)), eventID)
}

func (r *MSC4521Reconciler) isUnusable(roomID string, serverName spec.ServerName, eventID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Now().Before(r.unusable[unusableKey(roomID, serverName, eventID)])
}

func (r *MSC4521Reconciler) markUnusable(roomID string, serverName spec.ServerName, eventID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unusable[unusableKey(roomID, serverName, eventID)] = time.Now().Add(reconcileEventMemory)
}

func (r *MSC4521Reconciler) checkAllowed(ctx context.Context, roomID string, destination spec.ServerName) error {
	if roomserverAPI.IsServerBannedFromRoom(ctx, r.rsAPI, roomID, destination) {
		return errReconcileDenied
	}
	return nil
}

// supports reports whether a server advertises this reconciliation profile.
func (r *MSC4521Reconciler) supports(ctx context.Context, roomID string, destination spec.ServerName) (bool, error) {
	r.mu.Lock()
	known, ok := r.support[destination]
	r.mu.Unlock()
	if ok && time.Now().Before(known.until) {
		return known.supported, nil
	}
	var response struct {
		UnstableFeatures map[string]bool `json:"unstable_features"`
	}
	err := r.signedRequest(ctx, roomID, http.MethodGet, destination, "/_matrix/federation/v1/version", nil, &response)
	if err != nil && !isNotFound(err) {
		return false, err
	}
	supported := response.UnstableFeatures[msc4521Feature]
	r.mu.Lock()
	defer r.mu.Unlock()
	r.support[destination] = reconcileSupport{supported: supported, until: time.Now().Add(reconcileSupportMemory)}
	return supported, nil
}

func (r *MSC4521Reconciler) roomState(
	ctx context.Context, roomID string, destination spec.ServerName,
) (*roomserverAPI.QueryRoomReconciliationStateResponse, error) {
	var state roomserverAPI.QueryRoomReconciliationStateResponse
	err := r.rsAPI.QueryRoomReconciliationState(ctx, &roomserverAPI.QueryRoomReconciliationStateRequest{
		RoomID: roomID, ServerName: destination,
	}, &state)
	return &state, err
}

// exchange runs one reconciliation with destination about roomID: it compares
// digests, decodes the difference and stores a bounded batch of what is
// missing here. Anything left over is for a later exchange.
func (r *MSC4521Reconciler) exchange(
	ctx context.Context, importer reconcileImporter, roomID string, destination spec.ServerName,
) error {
	key := reconcileKey(roomID, string(destination))
	supported, err := r.supports(ctx, roomID, destination)
	if err != nil {
		return err
	}
	if !supported {
		r.delay(key, r.catchUpInterval)
		return nil
	}

	var remote reconcileDigest
	path := msc4521Prefix + "room_digest/" + url.PathEscape(roomID) + "/strata"
	if err = r.signedRequest(ctx, roomID, http.MethodGet, destination, path, nil, &remote); err != nil {
		return err
	}
	if remote.DigestType != reconciliation.DigestType {
		r.delay(key, reconcileSupportMemory)
		return nil
	}

	// The peer's digest is scoped to the events visible to this server, so
	// compare it against the same destination-filtered local view.
	state, err := r.roomState(ctx, roomID, destination)
	if err != nil {
		return err
	}
	format, ok := reconciliation.EventIDFormat(state.RoomVersion)
	if !ok {
		r.delay(key, reconcileSupportMemory)
		return nil
	}
	snapshot, err := reconciliation.Snapshot(state.EventIDs, format)
	if err != nil {
		return err
	}
	if snapshot.Digest == remote.Digest && snapshot.Count == remote.KnownEventCount {
		r.delay(key, r.catchUpInterval)
		return nil
	}

	missing, err := r.difference(ctx, roomID, destination, state.EventIDs, format, snapshot, &remote)
	if err != nil {
		return err
	}
	wanted, truncated, err := r.wantedEvents(ctx, roomID, destination, missing)
	if err != nil {
		return err
	}
	fetched, failures, err := r.fetchEvents(ctx, roomID, destination, state.RoomVersion, wanted)
	if err != nil {
		return err
	}
	// Candidates left unasked when fetching ran out of time are for a later
	// exchange, like those beyond the fetch limit.
	truncated = truncated || len(fetched)+failures < len(wanted)
	accepted := false
	if len(fetched) > 0 {
		// Only import candidates whose prev/auth dependencies are already local
		// or included in this batch. This prevents an incomplete random sample
		// from causing the normal input path to issue unbudgeted federation
		// fetches for omitted candidates.
		full, stateErr := r.roomState(ctx, roomID, "")
		if stateErr != nil {
			return stateErr
		}
		pdus := dependencyClosedBatch(fetched, full.EventIDs)
		if len(pdus) == 0 {
			switch {
			case truncated && failures > 0:
				r.delay(key, reconcileDistrust)
			case truncated:
				r.delay(key, reconcileMinInterval)
			default:
				r.delay(key, r.catchUpInterval)
			}
			return nil
		}
		if err = r.checkAllowed(ctx, roomID, destination); err != nil {
			return err
		}
		// The import stores the batch in depth order, so events which depend on
		// each other need no further federation requests.
		results, importErr := importer.PerformAdminImportEvents(ctx, roomID, pdus, destination)
		if importErr != nil {
			return importErr
		}
		for _, result := range results {
			if result.Outcome == "accepted" {
				accepted = true
			} else if result.EventID != "" && ctx.Err() == nil {
				r.markUnusable(roomID, destination, result.EventID)
			}
		}
	}
	if failures >= maxReconcileFetchFailures || truncated && failures > 0 {
		r.delay(key, reconcileDistrust)
		return nil
	}
	if accepted {
		r.delay(key, reconcileMinInterval)
	} else {
		// No progress means another immediate pass would repeat the same
		// digest and event hints; the periodic sweep retries later.
		r.delay(key, r.catchUpInterval)
	}
	return nil
}

// difference returns the event IDs destination reports as missing from local,
// whose snapshot differs from remote. A difference too large to decode at once
// yields only those in part of the hash space.
func (r *MSC4521Reconciler) difference(
	ctx context.Context, roomID string, destination spec.ServerName,
	local []string, format string, snapshot *reconciliation.RoomSnapshot, remote *reconcileDigest,
) ([]string, error) {
	path := msc4521Prefix + "room_diff/" + url.PathEscape(roomID)
	requests := []reconciliation.BucketRequest{{Depth: 0, Prefix: 0, Capacity: reconcileRootCap}}
	for round := 0; round < reconcileDiffRounds && len(requests) > 0; round++ {
		sketches, sketchErr := reconciliation.BucketSketches(local, format, requests)
		if sketchErr != nil {
			return nil, sketchErr
		}
		wire := make([]reconcileBucket, len(requests))
		for i, request := range requests {
			wire[i] = reconcileBucket{
				Depth:    uint64(request.Depth),
				Prefix:   strconv.FormatUint(request.Prefix, 10),
				Capacity: uint64(request.Capacity),
			}
		}
		body := map[string]any{
			"mode":                    "sketch",
			"digest_type":             reconciliation.DigestType,
			"frame_id":                remote.FrameID,
			"frame_negotiation":       false,
			"frame_event_ids":         remote.FrameEventIDs,
			"local_digest":            snapshot.Digest,
			"local_known_event_count": snapshot.Count,
			"requests":                wire,
			"local_sketches":          sketches,
			"scope":                   "event_set",
		}
		var diff reconcileDiff
		if err := r.signedRequest(ctx, roomID, http.MethodPost, destination, path, body, &diff); err != nil {
			return nil, err
		}
		switch diff.SketchStatus {
		case "decoded":
			return diff.MissingEventIDs, nil
		case "capacity_exceeded":
			requests = splitReconcileBuckets(requests)
		default:
			return nil, fmt.Errorf("room_diff sketch status %q", diff.SketchStatus)
		}
	}
	return nil, errReconcileUndecodable
}

// wantedEvents picks which of the claimed events to fetch: those not stored, or
// stored only as rejected, and not recently found unusable, up to the limit of
// one exchange.
func (r *MSC4521Reconciler) wantedEvents(
	ctx context.Context, roomID string, destination spec.ServerName, claimed []string,
) (wanted []string, truncated bool, err error) {
	if len(claimed) == 0 {
		return nil, false, nil
	}
	var stored roomserverAPI.QueryEventsByIDResponse
	if err = r.rsAPI.QueryEventsByID(ctx, &roomserverAPI.QueryEventsByIDRequest{
		RoomID: roomID, EventIDs: claimed, ExcludeRejected: true,
	}, &stored); err != nil {
		return nil, false, err
	}
	skip := make(map[string]struct{}, len(stored.Events))
	for _, event := range stored.Events {
		skip[event.EventID()] = struct{}{}
	}
	wanted = make([]string, 0, len(claimed))
	for _, eventID := range claimed {
		if _, ok := skip[eventID]; ok || r.isUnusable(roomID, destination, eventID) {
			continue
		}
		skip[eventID] = struct{}{}
		wanted = append(wanted, eventID)
	}
	if len(wanted) <= maxReconcileFetches {
		return wanted, false, nil
	}
	// Sample an oversized claim, so a peer cannot hide invented IDs behind a
	// run of real ones.
	rand.Shuffle(len(wanted), func(i, j int) { wanted[i], wanted[j] = wanted[j], wanted[i] })
	return wanted[:maxReconcileFetches], true, nil
}

// fetchEvents downloads the bounded candidate set without storing it. It keeps
// successful candidates even when some advertised IDs cannot be fetched, and
// stops early to leave reconcileImportReserve of ctx's deadline for importing.
func (r *MSC4521Reconciler) fetchEvents(
	ctx context.Context, roomID string, destination spec.ServerName,
	roomVersion gomatrixserverlib.RoomVersion, eventIDs []string,
) (events []fetchedReconcileEvent, failures int, err error) {
	if len(eventIDs) == 0 {
		return nil, 0, nil
	}
	verImpl, err := gomatrixserverlib.GetRoomVersion(roomVersion)
	if err != nil {
		return nil, 0, err
	}
	fetchCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancelFetch context.CancelFunc
		fetchCtx, cancelFetch = context.WithDeadline(ctx, deadline.Add(-reconcileImportReserve))
		defer cancelFetch()
	}
	for _, eventID := range eventIDs {
		if ctx.Err() != nil {
			return nil, failures, ctx.Err()
		}
		if fetchCtx.Err() != nil {
			break
		}
		if err = r.checkAllowed(ctx, roomID, destination); err != nil {
			return nil, failures, err
		}
		requestCtx, cancel := context.WithTimeout(fetchCtx, reconcileRequestTimeout)
		txn, fetchErr := r.federation.GetEvent(requestCtx, r.origin, destination, eventID)
		cancel()
		if ctx.Err() != nil {
			return nil, failures, ctx.Err()
		}
		if fetchErr != nil && fetchCtx.Err() != nil {
			break
		}
		if fetchErr != nil {
			failures++
			// Only a refusal is remembered. A server which could not be reached,
			// or is busy, may serve the event later.
			if isRefusal(fetchErr) {
				r.markUnusable(roomID, destination, eventID)
			}
			continue
		}
		if len(txn.PDUs) == 0 {
			failures++
			r.markUnusable(roomID, destination, eventID)
			continue
		}
		event, parseErr := verImpl.NewEventFromUntrustedJSON(txn.PDUs[0])
		if parseErr != nil || event.EventID() != eventID || event.RoomID().String() != roomID {
			failures++
			r.markUnusable(roomID, destination, eventID)
			continue
		}
		events = append(events, fetchedReconcileEvent{raw: txn.PDUs[0], event: event})
	}
	return events, failures, nil
}

// dependencyClosedBatch returns events in ascending depth order and excludes
// any whose prev/auth events would need another federation fetch during import.
func dependencyClosedBatch(events []fetchedReconcileEvent, knownEventIDs []string) []json.RawMessage {
	available := make(map[string]struct{}, len(knownEventIDs)+len(events))
	for _, eventID := range knownEventIDs {
		available[eventID] = struct{}{}
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].event.Depth() < events[j].event.Depth() })
	pdus := make([]json.RawMessage, 0, len(events))
	for _, candidate := range events {
		dependenciesAvailable := true
		for _, eventID := range append(candidate.event.PrevEventIDs(), candidate.event.AuthEventIDs()...) {
			if _, ok := available[eventID]; !ok {
				dependenciesAvailable = false
				break
			}
		}
		if !dependenciesAvailable {
			continue
		}
		pdus = append(pdus, candidate.raw)
		available[candidate.event.EventID()] = struct{}{}
	}
	return pdus
}

// signedRequest sends one federation request about roomID, unless the room's
// ACLs deny the destination.
func (r *MSC4521Reconciler) signedRequest(
	ctx context.Context, roomID, method string, destination spec.ServerName,
	path string, body, result any,
) error {
	if err := r.checkAllowed(ctx, roomID, destination); err != nil {
		return err
	}
	request := fclient.NewFederationRequest(method, r.origin, destination, path)
	if body != nil {
		if err := request.SetContent(body); err != nil {
			return fmt.Errorf("set content: %w", err)
		}
	}
	if err := request.Sign(r.identity.ServerName, r.identity.KeyID, r.identity.PrivateKey); err != nil {
		return fmt.Errorf("sign: %w", err)
	}
	httpReq, err := request.HTTPRequest()
	if err != nil {
		return fmt.Errorf("http request: %w", err)
	}
	requestCtx, cancel := context.WithTimeout(ctx, reconcileRequestTimeout)
	defer cancel()
	return r.federation.DoRequestAndParseResponse(requestCtx, httpReq, result)
}

func isNotFound(err error) bool {
	var httpErr spec.HTTPError
	return errors.As(err, &httpErr) && httpErr.Code == http.StatusNotFound
}

// isRefusal reports whether a server answered with a client error which asking
// again would not change.
func isRefusal(err error) bool {
	var httpErr spec.HTTPError
	return errors.As(err, &httpErr) &&
		httpErr.Code >= http.StatusBadRequest && httpErr.Code < http.StatusInternalServerError &&
		httpErr.Code != http.StatusRequestTimeout && httpErr.Code != http.StatusTooManyRequests
}

func splitReconcileBuckets(requests []reconciliation.BucketRequest) []reconciliation.BucketRequest {
	// Only half this many can be split. Take a random run of them, so that
	// repeated exchanges do not always cover the same part of the hash space.
	if keep := reconcileMaxBuckets / 2; len(requests) > keep { //nolint:mnd // each bucket splits in two
		start := rand.Intn(len(requests) - keep + 1)
		requests = requests[start : start+keep]
	}
	next := make([]reconciliation.BucketRequest, 0, len(requests)*2)
	for _, request := range requests {
		if request.Depth >= reconcileMaxDepth {
			continue
		}
		next = append(next,
			reconciliation.BucketRequest{Depth: request.Depth + 1, Prefix: request.Prefix << 1, Capacity: request.Capacity},
			reconciliation.BucketRequest{Depth: request.Depth + 1, Prefix: request.Prefix<<1 | 1, Capacity: request.Capacity},
		)
	}
	sort.Slice(next, func(i, j int) bool {
		if next[i].Depth == next[j].Depth {
			return next[i].Prefix < next[j].Prefix
		}
		return next[i].Depth < next[j].Depth
	})
	return next
}
