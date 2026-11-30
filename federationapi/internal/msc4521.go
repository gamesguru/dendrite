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
	"strings"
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
	msc4521Prefix = "/_matrix/federation/unstable/tk.nutra.msc0501/"

	reconcileInterval = time.Second
	reconcileTimeout  = 15 * time.Second
	reconcileRounds   = 8
	// The maxReconcileFetches constant bounds the events fetched in one
	// exchange. A peer that claims far more than this is sampled and then left
	// alone for a while, so fabricated IDs cannot turn every round into a fetch
	// storm.
	maxReconcileFetches = 40
	reconcileBackoff    = 30 * time.Second
	unsupportedBackoff  = time.Hour
	reconcileRootCap    = 32
	reconcileMaxBuckets = 128
	reconcileMaxDepth   = 32
)

// eventFetcher is the part of the roomserver API the outbound exchange needs to
// pull a claimed event. It is requested by type assertion so test doubles that
// only implement FederationRoomserverAPI keep compiling.
type eventFetcher interface {
	PerformAdminFetchEvent(ctx context.Context, roomID, eventID string, serverName spec.ServerName) (string, error)
}

type reconcileDigest struct {
	Digest          string   `json:"digest"`
	DigestType      string   `json:"digest_type"`
	KnownEventCount uint64   `json:"known_event_count"`
	FrameID         string   `json:"frame_id"`
	FrameEventIDs   []string `json:"frame_event_ids"`
}

type reconcileDiff struct {
	DigestType            string   `json:"digest_type"`
	MissingEventIDs       []string `json:"missing_event_ids"`
	RequesterOnlyShortIDs []string `json:"requester_only_short_ids"`
	FrameID               string   `json:"frame_id"`
	SketchStatus          string   `json:"sketch_status"`
	Truncated             bool     `json:"truncated"`
}

type reconcileBucket struct {
	Depth    uint64 `json:"depth"`
	Prefix   string `json:"prefix"`
	Capacity uint64 `json:"capacity"`
}

// MSC4521Reconciler starts reconciliation exchanges towards the other servers
// in rooms it has seen. One run per room is in flight at a time, and an
// exchange towards a peer stops after a bounded number of fetches so a hostile
// claim cannot monopolise the server.
type MSC4521Reconciler struct {
	ctx        context.Context
	db         storage.Database
	rsAPI      roomserverAPI.FederationRoomserverAPI
	federation fclient.FederationClient
	identity   fclient.SigningIdentity
	origin     spec.ServerName

	rooms       sync.Map // roomID -> struct{}
	inFlight    sync.Map // roomID -> struct{}
	rejected    sync.Map // roomID\x00eventID -> struct{}
	backoff     sync.Map // roomID\x00serverName -> time.Time
	unsupported sync.Map // serverName -> time.Time

	trigger chan struct{}
}

// NewMSC4521Reconciler returns a worker that reconciles rooms passed to
// ObserveRoom. It does nothing until Start is called.
func NewMSC4521Reconciler(
	processContext *process.ProcessContext,
	cfg *config.Zendrite,
	db storage.Database,
	rsAPI roomserverAPI.FederationRoomserverAPI,
	federation fclient.FederationClient,
) *MSC4521Reconciler {
	return &MSC4521Reconciler{
		ctx:        processContext.Context(),
		db:         db,
		rsAPI:      rsAPI,
		federation: federation,
		identity:   cfg.Global.SigningIdentity,
		origin:     cfg.Global.ServerName,
		trigger:    make(chan struct{}, 1),
	}
}

// ObserveRoom records a room seen in the output event stream and wakes the
// worker. It is safe to call from the federation consumer goroutine.
func (r *MSC4521Reconciler) ObserveRoom(roomID string) {
	if r == nil || roomID == "" {
		return
	}
	r.rooms.Store(roomID, struct{}{})
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

// Start launches the worker until the process context ends.
func (r *MSC4521Reconciler) Start() {
	process.Go(r.ctx, r.run)
}

func (r *MSC4521Reconciler) run() {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		case <-r.trigger:
		}
		r.reconcileAll()
	}
}

func (r *MSC4521Reconciler) reconcileAll() {
	rooms, err := r.db.GetRoomsWithJoinedHosts(r.ctx)
	if err != nil {
		logrus.WithError(err).Debug("[MSC4521] Failed to enumerate rooms")
		return
	}
	activeRooms := make(map[string]struct{}, len(rooms))
	for _, roomID := range rooms {
		activeRooms[roomID] = struct{}{}
		r.rooms.Store(roomID, struct{}{})
	}
	r.rooms.Range(func(key, _ any) bool {
		roomID, ok := key.(string)
		if ok {
			if _, active := activeRooms[roomID]; !active {
				r.rooms.Delete(roomID)
			}
		}
		return true
	})
	r.rooms.Range(func(key, _ any) bool {
		roomID, ok := key.(string)
		if !ok {
			return true
		}
		if _, busy := r.inFlight.LoadOrStore(roomID, struct{}{}); busy {
			return true
		}
		started := process.Go(r.ctx, func() {
			defer r.inFlight.Delete(roomID)
			ctx, cancel := context.WithTimeout(r.ctx, reconcileTimeout)
			defer cancel()
			r.reconcileRoom(ctx, roomID)
		})
		if !started {
			r.inFlight.Delete(roomID)
		}
		return true
	})
}

func (r *MSC4521Reconciler) reconcileRoom(ctx context.Context, roomID string) {
	fetcher, ok := r.rsAPI.(eventFetcher)
	if !ok {
		return
	}
	servers, err := r.joinedServers(ctx, roomID)
	if err != nil {
		logrus.WithError(err).WithField("room_id", roomID).Debug("[MSC4521] Failed to list joined servers")
		return
	}
	for _, serverName := range servers {
		if roomserverAPI.IsServerBannedFromRoom(ctx, r.rsAPI, roomID, serverName) {
			continue
		}
		if r.inBackoff(roomID, serverName) {
			continue
		}
		if until, ok := r.unsupported.Load(serverName); ok {
			unsupportedUntil, valid := until.(time.Time)
			if valid && time.Now().Before(unsupportedUntil) {
				continue
			}
		}
		var state roomserverAPI.QueryRoomReconciliationStateResponse
		if err := r.rsAPI.QueryRoomReconciliationState(ctx, &roomserverAPI.QueryRoomReconciliationStateRequest{
			RoomID: roomID, ServerName: serverName,
		}, &state); err != nil {
			continue
		}
		format, ok := reconciliation.EventIDFormat(state.RoomVersion)
		if !ok {
			continue
		}
		if err := r.exchange(ctx, fetcher, roomID, format, state, serverName); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"room_id": roomID, "server_name": serverName,
			}).Debug("[MSC4521] Outbound exchange did not complete")
		}
	}
}

// joinedServers returns the remote servers with a joined member in roomID.
func (r *MSC4521Reconciler) joinedServers(ctx context.Context, roomID string) ([]spec.ServerName, error) {
	req := &roomserverAPI.QueryBulkStateContentRequest{
		RoomIDs:        []string{roomID},
		AllowWildcards: true,
		StateTuples: []gomatrixserverlib.StateKeyTuple{{
			EventType: spec.MRoomMember, StateKey: "*",
		}},
	}
	res := &roomserverAPI.QueryBulkStateContentResponse{}
	if err := r.rsAPI.QueryBulkStateContent(ctx, req, res); err != nil {
		return nil, err
	}
	seen := map[spec.ServerName]struct{}{}
	for tuple, content := range res.Rooms[roomID] {
		if tuple.EventType != spec.MRoomMember {
			continue
		}
		var membership struct {
			Membership string `json:"membership"`
		}
		if err := json.Unmarshal([]byte(content), &membership); err != nil || membership.Membership != "join" {
			continue
		}
		_, domain, ok := strings.Cut(tuple.StateKey, ":")
		if !ok || domain == "" {
			continue
		}
		serverName := spec.ServerName(domain)
		if serverName == r.origin {
			continue
		}
		seen[serverName] = struct{}{}
	}
	servers := make([]spec.ServerName, 0, len(seen))
	for serverName := range seen {
		servers = append(servers, serverName)
	}
	sort.Slice(servers, func(i, j int) bool { return servers[i] < servers[j] })
	return servers, nil
}

func (r *MSC4521Reconciler) exchange(
	ctx context.Context, fetcher eventFetcher, roomID, format string,
	state roomserverAPI.QueryRoomReconciliationStateResponse, destination spec.ServerName,
) error {
	remote, err := r.fetchDigest(ctx, destination, roomID)
	if err != nil {
		if isNotFound(err) {
			r.unsupported.Store(destination, time.Now().Add(unsupportedBackoff))
		}
		return err
	}
	if remote.DigestType != reconciliation.DigestType {
		r.unsupported.Store(destination, time.Now().Add(unsupportedBackoff))
		return nil
	}

	requests := []reconciliation.BucketRequest{{Depth: 0, Prefix: 0, Capacity: reconcileRootCap}}
	for round := 0; round < reconcileRounds; round++ {
		local, err := reconciliation.Snapshot(state.EventIDs, format)
		if err != nil {
			return err
		}
		if local.Digest == remote.Digest && local.Count == remote.KnownEventCount {
			r.clearBackoff(roomID, destination)
			return nil
		}
		if len(requests) == 0 {
			return nil
		}
		sketches, err := reconciliation.BucketSketches(state.EventIDs, format, requests)
		if err != nil {
			return err
		}
		diff, err := r.postDiff(ctx, destination, roomID, requests, sketches, local, remote)
		if err != nil {
			return err
		}
		if diff.SketchStatus == "capacity_exceeded" {
			requests = splitReconcileBuckets(requests)
			continue
		}
		if diff.SketchStatus != "decoded" {
			return nil
		}
		if len(diff.MissingEventIDs) == 0 {
			return nil
		}
		missing := diff.MissingEventIDs
		exhausted := false
		if len(missing) > maxReconcileFetches {
			// Shuffle before applying the cap so peers cannot arrange fake IDs
			// ahead of real events and prevent the sample from finding useful
			// events to fetch.
			rand.Shuffle(len(missing), func(i, j int) {
				missing[i], missing[j] = missing[j], missing[i]
			})
			missing = missing[:maxReconcileFetches]
			exhausted = true
		}
		pulled := 0
		for _, eventID := range missing {
			if r.wasRejected(roomID, eventID) {
				continue
			}
			outcome, fetchErr := fetcher.PerformAdminFetchEvent(ctx, roomID, eventID, destination)
			if fetchErr != nil {
				continue
			}
			if outcome == "accepted" {
				pulled++
			} else {
				r.rejected.Store(rejectionKey(roomID, eventID), struct{}{})
			}
		}
		if exhausted {
			// The peer claims more than one exchange may fetch. Do not turn
			// every tick into another batch: wait before trying this peer
			// again. A later exchange can continue where this one stopped.
			r.backoff.Store(backoffKey(roomID, destination), time.Now().Add(reconcileBackoff))
			return nil
		}
		if pulled == 0 {
			return nil
		}
		// Newly stored events advance the local set; refresh it before the
		// next round instead of reusing the pre-fetch snapshot.
		if err := r.rsAPI.QueryRoomReconciliationState(ctx, &roomserverAPI.QueryRoomReconciliationStateRequest{
			RoomID: roomID, ServerName: destination,
		}, &state); err != nil {
			return err
		}
		requests = []reconciliation.BucketRequest{{Depth: 0, Prefix: 0, Capacity: reconcileRootCap}}
	}
	r.clearBackoff(roomID, destination)
	return nil
}

func (r *MSC4521Reconciler) fetchDigest(ctx context.Context, destination spec.ServerName, roomID string) (*reconcileDigest, error) {
	path := msc4521Prefix + "room_digest/" + url.PathEscape(roomID) + "/strata"
	var response reconcileDigest
	err := r.signedRequest(ctx, http.MethodGet, destination, path, nil, &response)
	return &response, err
}

func (r *MSC4521Reconciler) postDiff(
	ctx context.Context, destination spec.ServerName, roomID string,
	requests []reconciliation.BucketRequest, sketches []string,
	local *reconciliation.RoomSnapshot, remote *reconcileDigest,
) (*reconcileDiff, error) {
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
		"local_digest":            local.Digest,
		"local_known_event_count": local.Count,
		"requests":                wire,
		"local_sketches":          sketches,
		"scope":                   "event_set",
	}
	path := msc4521Prefix + "room_diff/" + url.PathEscape(roomID)
	var response reconcileDiff
	err := r.signedRequest(ctx, http.MethodPost, destination, path, body, &response)
	return &response, err
}

func (r *MSC4521Reconciler) signedRequest(
	ctx context.Context, method string, destination spec.ServerName,
	path string, body, result any,
) error {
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
	return r.federation.DoRequestAndParseResponse(ctx, httpReq, result)
}

func (r *MSC4521Reconciler) wasRejected(roomID, eventID string) bool {
	_, ok := r.rejected.Load(rejectionKey(roomID, eventID))
	return ok
}

func (r *MSC4521Reconciler) inBackoff(roomID string, serverName spec.ServerName) bool {
	value, ok := r.backoff.Load(backoffKey(roomID, serverName))
	if !ok {
		return false
	}
	until, valid := value.(time.Time)
	return valid && time.Now().Before(until)
}

func (r *MSC4521Reconciler) clearBackoff(roomID string, serverName spec.ServerName) {
	r.backoff.Delete(backoffKey(roomID, serverName))
}

func rejectionKey(roomID, eventID string) string { return roomID + "\x00" + eventID }
func backoffKey(roomID string, serverName spec.ServerName) string {
	return roomID + "\x00" + string(serverName)
}

func isNotFound(err error) bool {
	var httpErr spec.HTTPError
	return errors.As(err, &httpErr) && httpErr.Code == http.StatusNotFound
}

func splitReconcileBuckets(requests []reconciliation.BucketRequest) []reconciliation.BucketRequest {
	next := make([]reconciliation.BucketRequest, 0, len(requests)*2)
	for _, request := range requests {
		if request.Depth >= reconcileMaxDepth || len(next)+2 > reconcileMaxBuckets {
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
