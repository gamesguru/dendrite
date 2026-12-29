// Copyright 2018-2024 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/internal"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/sync"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// maxBackfillReloads bounds how often one request reads a page again after a
// backfill. Each reread follows a backfill that stored events, so a chain of
// gaps makes progress; the bound only stops a marker that never clears.
const maxBackfillReloads = 4

// maxForwardBackfillRounds bounds how many federation batches one forward
// /messages request asks for while closing a gap ahead of its cursor. Forward
// pagination moves the token past everything it returns, so a gap left partly
// filled below those events could never be walked again: the fill has to close
// the gap before the page is served. A gap still open after the bound is
// reported as an error rather than a short page, so the client retries with the
// same cursor and the next request continues from the events already stored.
const maxForwardBackfillRounds = 10

// maxBackwardBackfillRounds bounds how many federation batches one backward
// /messages request fetches while closing a gap. A bounded batch can expose a
// new missing parent, so continue within the same request before returning a
// page whose cursor could pass that gap.
const maxBackwardBackfillRounds = 3

// adjacentExtremityDepth is how far above a backward cursor a gap may sit and
// still be the one the cursor has just reached. The end token is decremented
// from the last returned event.
const adjacentExtremityDepth = 2

// forwardBackfillBatch is the number of events requested per federation
// backfill while closing a forward gap. It is independent of the page limit,
// which can be as low as 10 and would need hundreds of round trips. It mirrors
// the roomserver's maxBackfillEvents.
const forwardBackfillBatch = 100

// forwardBackfillRetryAfterMS is the retry hint, in milliseconds, sent with a
// 429 while a forward history gap is still being fetched.
const forwardBackfillRetryAfterMS = 2000

// minBranchesForSelection is the fewest items for which choosing or cutting
// among them is meaningful: with fewer than two there is nothing to choose.
const minBranchesForSelection = 2

// errForwardBackfillIncomplete is returned when a forward page cannot close the
// gap ahead of its cursor within maxForwardBackfillRounds. The events fetched so
// far are stored, so retrying the same cursor makes progress.
var errForwardBackfillIncomplete = errors.New("forward backfill did not close the history gap within one request")

var errHistoryVisibilityUnavailable = errors.New("history visibility lookup failed")

// errBackwardBackfillIncomplete is returned when a backward gap remains open
// after maxBackwardBackfillRounds. The caller retries the same cursor after
// the fetched batches have been stored.
var errBackwardBackfillIncomplete = errors.New("backward backfill batch left an open history gap")

// errBackwardBackfillFetch marks federation fetch failures, which remain
// best-effort for non-empty pages. Storage and gap-check failures must
// propagate instead of being mistaken for a failed remote fetch.
var errBackwardBackfillFetch = errors.New("backward federation backfill failed")

// errBackfillRecentlyFailed marks a backfill that was not attempted because the
// same request definitively failed within terminalBackfillTTL.
var errBackfillRecentlyFailed = errors.New("backfill recently found no events on any server")

type messagesReq struct {
	ctx               context.Context
	db                storage.Database
	snapshot          storage.DatabaseTransaction
	rsAPI             api.SyncRoomserverAPI
	cfg               *config.SyncAPI
	roomID            string
	from              *types.TopologyToken
	fromStream        *types.StreamingToken
	fromTopologyToken bool
	// leaveBound marks a backward from token placed at the user's leave event.
	// It is a history bound, not a client cursor, so it must stay there when a
	// later event raises the topology around it.
	leaveBound               bool
	to                       *types.TopologyToken
	device                   *userapi.Device
	deviceUserID             spec.UserID
	wasToProvided            bool
	backwardOrdering         bool
	filter                   *synctypes.RoomEventFilter
	didBackfill              bool
	backfillHadEvents        bool
	backfillEnd              *types.TopologyToken
	backfilledRedactedEvents map[string]*rstypes.HeaderedEvent
	// reloads counts how many times the page was read again after a backfill.
	reloads int
	// forwardGapPositions caches the topology position of each gap extremity
	// for this request. Positions are stable while the request stores nothing,
	// but a late parent raises the stored position of its descendants, so
	// fillForwardGap drops this cache after a round that stored events.
	forwardGapPositions map[string]types.TopologyToken
	// forwardGapScan caches the open extremities ahead of a forward cursor.
	// The set only changes when events are stored, so fillForwardGap reuses it
	// while its rounds store nothing instead of re-reading every extremity and
	// every prev event each round.
	forwardGapScan *forwardGapScan
	// forwardBackfillRounds counts the federation batches fetched for this
	// request while closing a gap ahead of a forward cursor.
	forwardBackfillRounds int
	// topoDepths caches the topology position of events looked up during this
	// request, see topologyDepth.
	topoDepths map[string]int64
}

// topologyDepth returns the depth at which an event is stored in the room's
// topology. Cursors (from, to, end) and extremity positions are expressed in
// that space, which can differ from the depth written into the event: a
// server that restarted its counter, or a late parent, is stored above its
// parents, so comparing a cursor against the wire depth misjudges the event.
// It falls back to the wire depth when the event has no stored position.
func (r *messagesReq) topologyDepth(ctx context.Context, ev types.StreamEvent) (int64, error) {
	if depth, ok := r.topoDepths[ev.EventID()]; ok {
		return depth, nil
	}
	depth := ev.Depth()
	pos, err := r.snapshot.EventPositionInTopology(ctx, ev.EventID())
	switch {
	case err == nil:
		depth = int64(pos.Depth)
	case errors.Is(err, sql.ErrNoRows):
		// No stored position: the wire depth is the best there is.
	default:
		// Do not cache or guess: falling back would silently change how the
		// whole request compares cursors.
		return 0, fmt.Errorf("EventPositionInTopology(%s): %w", ev.EventID(), err)
	}
	if r.topoDepths == nil {
		r.topoDepths = make(map[string]int64)
	}
	r.topoDepths[ev.EventID()] = depth
	return depth, nil
}

// topologyDepths resolves a page of events in one topology query where the
// storage backend supports it. The fallback keeps small test snapshots and
// alternate implementations compatible.
func (r *messagesReq) topologyDepths(ctx context.Context, events []types.StreamEvent) (map[string]int64, error) {
	depths := make(map[string]int64, len(events))
	ids := make([]string, len(events))
	for i := range events {
		ids[i] = events[i].EventID()
	}
	if batch, ok := r.snapshot.(interface {
		EventPositionsInTopology(context.Context, []string) (map[string]types.TopologyToken, error)
	}); ok {
		positions, err := batch.EventPositionsInTopology(ctx, ids)
		if err != nil {
			return nil, err
		}
		if r.topoDepths == nil {
			r.topoDepths = make(map[string]int64, len(events))
		}
		for _, ev := range events {
			depth := ev.Depth()
			if pos, found := positions[ev.EventID()]; found {
				depth = int64(pos.Depth)
			}
			r.topoDepths[ev.EventID()] = depth
			depths[ev.EventID()] = depth
		}
		return depths, nil
	}
	for _, ev := range events {
		depth, err := r.topologyDepth(ctx, ev)
		if err != nil {
			return nil, err
		}
		depths[ev.EventID()] = depth
	}
	return depths, nil
}

func (r *messagesReq) topologyDepthsForEvents(ctx context.Context, events []*rstypes.HeaderedEvent) (map[string]int64, error) {
	streamEvents := make([]types.StreamEvent, len(events))
	for i, ev := range events {
		streamEvents[i] = types.StreamEvent{HeaderedEvent: ev}
	}
	return r.topologyDepths(ctx, streamEvents)
}

type messagesResp struct {
	Start       string                  `json:"start"`
	StartStream string                  `json:"start_stream,omitempty"` // NOTSPEC: used by Cerulean, so clients can hit /messages then immediately /sync with a latest sync token
	End         string                  `json:"end,omitempty"`
	Chunk       []synctypes.ClientEvent `json:"chunk"`
	State       []synctypes.ClientEvent `json:"state,omitempty"`
}

// OnIncomingMessagesRequest implements the /messages endpoint from the
// client-server API.
// See: https://matrix.org/docs/spec/client_server/latest.html#get-matrix-client-r0-rooms-roomid-messages
//
//nolint:gocyclo
func OnIncomingMessagesRequest(
	req *http.Request, db storage.Database, roomID string, device *userapi.Device,
	rsAPI api.SyncRoomserverAPI,
	cfg *config.SyncAPI,
	srp *sync.RequestPool,
	lazyLoadCache caching.LazyLoadCache,
) util.JSONResponse {
	var err error

	deviceUserID, err := spec.NewUserID(device.UserID, true)
	if err != nil {
		util.GetLogger(req.Context()).WithError(err).Error("device.UserID invalid")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}

	// check if the user has already forgotten about this room
	membershipResp, err := getMembershipForUser(req.Context(), roomID, device.UserID, rsAPI)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	if !membershipResp.RoomExists {
		return util.JSONResponse{
			Code: http.StatusForbidden,
			JSON: spec.Forbidden("room does not exist"),
		}
	}

	if membershipResp.IsRoomForgotten {
		return util.JSONResponse{
			Code: http.StatusForbidden,
			JSON: spec.Forbidden("user already forgot about this room"),
		}
	}

	// The roomserver reports a join before the sync API has stored it, so a
	// first page requested right after joining would look empty. Wait for it
	// before the request transaction below is opened, so no connection is held
	// while we poll.
	if req.URL.Query().Get("from") == "" && membershipResp.Membership == spec.Join {
		internal.WaitForMembershipInTopology(req.Context(), db, membershipResp.EventID)
	}

	// NewDatabaseTransaction is used here instead of NewDatabaseSnapshot as we
	// expect to be able to write to the database in response to a /messages
	// request that requires backfilling from the roomserver or federation.
	snapshot, err := db.NewDatabaseTransaction(req.Context())
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	var succeeded bool
	defer sqlutil.EndTransactionWithCheck(snapshot, &succeeded, &err)

	filter, err := parseRoomEventFilter(req)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.InvalidParam("unable to parse filter"),
		}
	}

	// Extract parameters from the request's URL.
	// Pagination tokens.
	var fromStream *types.StreamingToken
	fromTopologyToken := false
	fromQuery := req.URL.Query().Get("from")
	toQuery := req.URL.Query().Get("to")

	// Direction to return events from.
	dir := req.URL.Query().Get("dir")
	if dir != "b" && dir != "f" {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Bad or missing dir query parameter (should be either 'b' or 'f')"),
		}
	}
	// A boolean is easier to handle in this case, especially since dir is sure
	// to have one of the two accepted values (so dir == "f" <=> !backwardOrdering).
	backwardOrdering := (dir == "b")

	emptyFromSupplied := fromQuery == ""
	if emptyFromSupplied {
		// If "from" isn't provided, it defaults to either the earliest stream
		// position (if we're going forward) or to the latest one (if we're
		// going backward).

		var from types.TopologyToken
		if backwardOrdering {
			from = types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64}
		} else {
			// go 1 earlier than the first event so we correctly fetch the earliest event
			// this is because Database.GetEventsInTopologicalRange is exclusive of the lower-bound.
			from = types.TopologyToken{}
		}
		fromQuery = from.String()
	}

	from, err := types.NewTopologyTokenFromString(fromQuery)
	if err == nil {
		fromTopologyToken = !emptyFromSupplied
	} else {
		var streamToken types.StreamingToken
		if streamToken, err = types.NewStreamTokenFromString(fromQuery); err != nil {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("Invalid from parameter: " + err.Error()),
			}
		} else {
			fromStream = &streamToken
			from, err = snapshot.StreamToTopologicalPosition(req.Context(), roomID, streamToken.PDUPosition, backwardOrdering)
			if err != nil {
				logrus.WithError(err).Errorf("Failed to get topological position for streaming token %v", streamToken)
				return util.JSONResponse{
					Code: http.StatusInternalServerError,
					JSON: spec.InternalServerError{},
				}
			}
		}
	}

	// Pagination tokens. To is optional, and its default value depends on the
	// direction ("b" or "f").
	var to types.TopologyToken
	wasToProvided := true
	if len(toQuery) > 0 {
		to, err = types.NewTopologyTokenFromString(toQuery)
		if err != nil {
			var streamToken types.StreamingToken
			if streamToken, err = types.NewStreamTokenFromString(toQuery); err != nil {
				return util.JSONResponse{
					Code: http.StatusBadRequest,
					JSON: spec.InvalidParam("Invalid to parameter: " + err.Error()),
				}
			} else {
				to, err = snapshot.StreamToTopologicalPosition(req.Context(), roomID, streamToken.PDUPosition, !backwardOrdering)
				if err != nil {
					logrus.WithError(err).Errorf("Failed to get topological position for streaming token %v", streamToken)
					return util.JSONResponse{
						Code: http.StatusInternalServerError,
						JSON: spec.InternalServerError{},
					}
				}
			}
		}
	} else {
		// If "to" isn't provided, it defaults to either the earliest stream
		// position (if we're going backward) or to the latest one (if we're
		// going forward).
		to = types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64}
		if backwardOrdering {
			// go 1 earlier than the first event so we correctly fetch the earliest event
			// this is because Database.GetEventsInTopologicalRange is exclusive of the lower-bound.
			to = types.TopologyToken{}
		}
		wasToProvided = false
	}

	leaveBound := false
	// If the user already left the room, grep events from before that
	if membershipResp.Membership == spec.Leave {
		var token types.TopologyToken
		token, err = snapshot.EventPositionInTopology(req.Context(), membershipResp.EventID)
		if err != nil {
			return util.JSONResponse{
				Code: http.StatusInternalServerError,
			}
		}
		if backwardOrdering {
			// Bound the page by whichever is earlier: the client's cursor or
			// the user's leave event. A cursor beyond the leave must not expose
			// post-leave events, but an earlier cursor must not be widened to
			// the leave event, which would replay events the client has
			// already seen.
			var afterLeave bool
			if fromStream != nil {
				// retrieveEvents uses this stream position directly, so compare
				// it with the leave event's stream position as well as the
				// resolved topology token.
				afterLeave = fromStream.PDUPosition > token.PDUPosition
			} else {
				afterLeave = from.Depth > token.Depth ||
					(from.Depth == token.Depth && from.PDUPosition > token.PDUPosition)
			}
			if afterLeave {
				from = token
				// The client token is no longer the active bound. Leaving it
				// set would make retrieveEvents query by the stale stream
				// position.
				fromStream = nil
				fromTopologyToken = false
				leaveBound = true
			}
		}
	}

	mReq := messagesReq{
		ctx:               req.Context(),
		db:                db,
		snapshot:          snapshot,
		rsAPI:             rsAPI,
		cfg:               cfg,
		roomID:            roomID,
		from:              &from,
		fromStream:        fromStream,
		fromTopologyToken: fromTopologyToken,
		leaveBound:        leaveBound,
		to:                &to,
		wasToProvided:     wasToProvided,
		filter:            filter,
		backwardOrdering:  backwardOrdering,
		device:            device,
		deviceUserID:      *deviceUserID,
	}

	clientEvents, start, end, err := mReq.retrieveEvents(req.Context(), rsAPI)
	if errors.Is(err, errBackwardBackfillIncomplete) {
		util.GetLogger(req.Context()).WithError(err).Warn("mreq.retrieveEvents: backward history gap remains open")
		return util.JSONResponse{
			Code: http.StatusTooManyRequests,
			JSON: spec.LimitExceeded("History is still being fetched, retry shortly", forwardBackfillRetryAfterMS),
		}
	}
	if errors.Is(err, errForwardBackfillIncomplete) {
		// Progress is stored, so a retry continues where this request stopped.
		util.GetLogger(req.Context()).WithError(err).Warn("mreq.retrieveEvents: history gap not yet closed")
		return util.JSONResponse{
			Code: http.StatusTooManyRequests,
			JSON: spec.LimitExceeded("History is still being fetched, retry shortly", forwardBackfillRetryAfterMS),
		}
	}
	if errors.Is(err, errHistoryVisibilityUnavailable) {
		util.GetLogger(req.Context()).WithError(err).Warn("mreq.retrieveEvents: history visibility lookup failed")
		return util.JSONResponse{
			Code: http.StatusTooManyRequests,
			JSON: spec.LimitExceeded("History visibility is temporarily unavailable; retry shortly", forwardBackfillRetryAfterMS),
		}
	}
	if err != nil {
		// sql.ErrTxDone also results from a transaction being used after it was
		// closed, which is a server bug. Only treat it as a disconnect when the
		// request context really is done.
		if sqlutil.ErrIsCanceled(err) && req.Context().Err() != nil {
			// The client went away while backfill was running, which rolls the
			// request's read transaction back. The fetched events are stored in
			// their own transactions, so the retry continues from the same
			// cursor; this is not a server failure.
			util.GetLogger(req.Context()).WithError(err).Debug("mreq.retrieveEvents canceled")
			return util.JSONResponse{
				Code: http.StatusInternalServerError,
				JSON: spec.InternalServerError{},
			}
		}
		util.GetLogger(req.Context()).WithError(err).Error("mreq.retrieveEvents failed")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}

	// If start and end are equal we've reached the beginning of the room or are stuck.
	// A filtered-empty page (len==0 but valid end) must preserve its end token so the
	// client can continue paginating; retrieveEvents returns emptyToken for true end-of-history.
	if start == end {
		end = types.TopologyToken{}
	}

	util.GetLogger(req.Context()).WithFields(logrus.Fields{
		"request_from":   from.String(),
		"request_to":     to.String(),
		"limit":          filter.Limit,
		"backwards":      backwardOrdering,
		"response_start": start.String(),
		"response_end":   end.String(),
		"backfilled":     mReq.didBackfill,
	}).Info("Responding")

	res := messagesResp{
		Chunk: clientEvents,
		Start: start.String(),
		End:   end.String(),
	}
	if filter.LazyLoadMembers {
		membershipEvents, err := applyLazyLoadMembers(req.Context(), device, snapshot, roomID, clientEvents, lazyLoadCache)
		if err != nil {
			util.GetLogger(req.Context()).WithError(err).Error("failed to apply lazy loading")
			return util.JSONResponse{
				Code: http.StatusInternalServerError,
				JSON: spec.InternalServerError{},
			}
		}
		res.State = append(res.State, synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(membershipEvents), synctypes.FormatAll, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) { //nolint:contextcheck
			return rsAPI.QueryUserIDForSender(req.Context(), roomID, senderID)
		})...)
	}

	if fromStream != nil {
		res.StartStream = fromStream.String()
	}

	// Respond with the events.
	succeeded = true
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: res,
	}
}

// extremityBranchEvents returns page events older than extremityDepth which
// are ancestors of the given backwards-extremity event. Walking prev_events
// keeps a depth boundary scoped to the DAG branch that owns that extremity.
//
// A page which contains the extremity itself is left alone. The older events
// on it are newer than the gap unless the gap sits just below the extremity,
// and handleNonEmptyEventsSlice keeps any backfilled gap event that sorts at
// or above the page's end, so the cursor cannot pass one. Holding the page
// back instead truncates it at the extremity, and the empty-page backfill that
// follows moves the cursor past the events below, dropping them from the walk.
func (r *messagesReq) extremityBranchEvents(
	ctx context.Context, extremityID string, page []types.StreamEvent, extremityDepth int64,
) (map[string]struct{}, error) {
	for _, ev := range page {
		if ev.EventID() == extremityID {
			return nil, nil
		}
	}

	// Candidates are chosen in topology space, where extremityDepth lives. The
	// ancestor walk below reads stored events, so its stopping depth is the
	// candidates' lowest wire depth.
	candidates := make(map[string]struct{})
	minDepth := int64(math.MaxInt64)
	pageDepths, err := r.topologyDepths(ctx, page)
	if err != nil {
		return nil, err
	}
	for _, ev := range page {
		evDepth := pageDepths[ev.EventID()]
		if evDepth < extremityDepth {
			candidates[ev.EventID()] = struct{}{}
			if ev.Depth() < minDepth {
				minDepth = ev.Depth()
			}
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	ancestors := make(map[string]struct{})
	seen := make(map[string]struct{})
	queue := []string{extremityID}
	for len(queue) > 0 {
		batch := queue
		queue = nil
		unseen := batch[:0]
		for _, eventID := range batch {
			if _, ok := seen[eventID]; ok {
				continue
			}
			seen[eventID] = struct{}{}
			unseen = append(unseen, eventID)
		}
		if len(unseen) == 0 {
			continue
		}
		events, err := r.snapshot.Events(ctx, unseen)
		if err != nil {
			return nil, fmt.Errorf("load events for backwards extremity %s: %w", extremityID, err)
		}
		for _, ev := range events {
			if _, ok := candidates[ev.EventID()]; ok {
				ancestors[ev.EventID()] = struct{}{}
			}
			if ev.Depth() > minDepth {
				queue = append(queue, ev.PrevEventIDs()...)
			}
		}
	}
	return ancestors, nil
}

// openBackwardExtremities returns the extremities whose gap is still open: at
// least one prev event they were recorded with is absent from the database.
// Markers are only removed when a backfill covers them, so one can outlive its
// gap. All prev events are looked up in a single query. An extremity recorded
// with no prev events is kept.
func (r *messagesReq) openBackwardExtremities(
	ctx context.Context, backwardExtremities map[string][]string,
) (map[string]struct{}, error) {
	var all []string
	for _, prevIDs := range backwardExtremities {
		all = append(all, prevIDs...)
	}
	have := make(map[string]struct{}, len(all))
	if len(all) > 0 {
		stored, err := r.snapshot.Events(ctx, util.UniqueStrings(all))
		if err != nil {
			return nil, fmt.Errorf("load prev events of the backwards extremities: %w", err)
		}
		for _, ev := range stored {
			have[ev.EventID()] = struct{}{}
		}
	}
	open := make(map[string]struct{}, len(backwardExtremities))
	for extremityID, prevIDs := range backwardExtremities {
		if len(prevIDs) == 0 {
			open[extremityID] = struct{}{}
			continue
		}
		for _, id := range prevIDs {
			if _, ok := have[id]; !ok {
				open[extremityID] = struct{}{}
				break
			}
		}
	}
	return open, nil
}

func getMembershipForUser(ctx context.Context, roomID, userID string, rsAPI api.SyncRoomserverAPI) (resp api.QueryMembershipForUserResponse, err error) {
	fullUserID, err := spec.NewUserID(userID, true)
	if err != nil {
		return resp, err
	}
	req := api.QueryMembershipForUserRequest{
		RoomID: roomID,
		UserID: *fullUserID,
	}
	if err := rsAPI.QueryMembershipForUser(ctx, &req, &resp); err != nil {
		return api.QueryMembershipForUserResponse{}, err
	}

	return resp, nil
}

// retrieveEvents retrieves events from the local database for a request on
// /messages. If there's not enough events to retrieve, it asks another
// homeserver in the room for older events.
// Returns an error if there was an issue talking to the database or with the
// remote homeserver.
func (r *messagesReq) retrieveEvents(ctx context.Context, rsAPI api.SyncRoomserverAPI) (
	clientEvents []synctypes.ClientEvent, start,
	end types.TopologyToken, err error,
) {
	emptyToken := types.TopologyToken{}
	if err = r.reanchorBackwardCursor(ctx); err != nil {
		return nil, *r.from, emptyToken, err
	}
	// Retrieve the events from the local database.
	// streamEvents has already been filtered by the client's sender/type filter (SelectEvents).
	// topologyStart/end come from the unfiltered topology range, so end remains valid for
	// pagination even when the filter removes all events from a page.
	var streamEvents []types.StreamEvent
	var topologyStart types.TopologyToken
	if r.fromStream != nil && r.backwardOrdering {
		// A stream token bounds the page by stream order alone, as in Synapse:
		// events persisted before it can be deeper in the DAG than the event at
		// the token, for instance after a network partition heals.
		streamEvents, topologyStart, end, err = r.snapshot.GetEventsBeforeStreamPosition(r.ctx, r.fromStream.PDUPosition, r.to, r.roomID, r.filter, true) //nolint:contextcheck
	} else {
		streamEvents, topologyStart, end, err = r.snapshot.GetEventsInTopologicalRange(r.ctx, r.from, r.to, r.roomID, r.filter, r.backwardOrdering) //nolint:contextcheck
	}
	if err != nil {
		err = fmt.Errorf("GetEventsInRange: %w", err)
		return []synctypes.ClientEvent{}, *r.from, emptyToken, err
	}
	// The topology query returns its bounds before sender/type filtering, so a
	// non-empty range can legitimately produce no stream events. Keep that
	// distinction: the caller must return the range cursor for a filtered-empty
	// page instead of treating it as the end of history.
	topologyHadEvents := topologyStart != emptyToken
	// A stream token is a position in stream order, not topology order. Events
	// can be persisted in a different order than their DAG depth (for example
	// room creation state events that arrive after the client's sync token), so
	// constrain the page by the token's stream position as well.
	streamEvents, end, err = r.filterByStreamToken(ctx, streamEvents, end)
	if err != nil {
		return []synctypes.ClientEvent{}, *r.from, emptyToken, err
	}
	// A forward page can only backfill the gap that sits immediately ahead of
	// its cursor. Forward pagination moves the token past every event it
	// returns, so a gap left partly filled below them would be skipped for good;
	// the fill therefore closes the gap before the page is served, and the page
	// is read again to include the new events. Backfill is skipped when the
	// client supplied a `to` bound. A forward page from a stream token is read
	// by topology, so it is backfilled too.
	if !r.backwardOrdering && !r.wasToProvided && (len(streamEvents) > 0 || topologyHadEvents) {
		// A sender/type filter can remove every stored event of a non-empty
		// range, including the event that marks a gap. With no visible event to
		// anchor the page end, fill the open gaps across the requested range so
		// the client walks forward instead of retrying the same hidden range.
		// A non-empty page is bounded by its raw end: later gaps belong to a
		// later request and must not delay or fail this one.
		firstPos := end
		if !topologyHadEvents {
			firstPos = types.TopologyToken{
				Depth:       types.StreamPosition(math.MaxInt64),
				PDUPosition: types.StreamPosition(math.MaxInt64),
			}
		} else if len(streamEvents) == 0 {
			firstPos = types.TopologyToken{
				Depth:       types.StreamPosition(math.MaxInt64),
				PDUPosition: types.StreamPosition(math.MaxInt64),
			}
			if r.to != nil {
				firstPos = *r.to
			}
		}
		filled, fErr := r.fillForwardGap(ctx, firstPos)
		if fErr != nil {
			return []synctypes.ClientEvent{}, *r.from, emptyToken, fErr
		}
		if filled {
			// The gap is closed; read the page again so the events just stored
			// are returned in order instead of being skipped over.
			// A late parent can lift positions that were cached while examining
			// the first read, so reload them with the page.
			r.topoDepths = nil
			return r.retrieveEvents(ctx, rsAPI)
		}
		// A gap can also sit inside the page. Serve only the events before it;
		// the next request then starts at the extremity and fills it above.
		streamEvents, end, err = r.truncateForwardPageAtGap(ctx, streamEvents, end)
		if err != nil {
			return []synctypes.ClientEvent{}, *r.from, emptyToken, err
		}
	}
	decrementEnd := r.backwardOrdering
	extremityFilteredEmpty := false
	// withheld holds the page set aside because its first event sits on an
	// extremity branch, so it can still be returned if backfill finds nothing.
	var withheld []types.StreamEvent
	if r.backwardOrdering && len(streamEvents) > 0 {
		if backwardExtremities, bErr := r.snapshot.BackwardExtremitiesForRoom(ctx, r.roomID); bErr == nil && len(backwardExtremities) > 0 {
			excluded := make(map[string]struct{})
			openExtremities, openErr := r.openBackwardExtremities(ctx, backwardExtremities)
			if openErr != nil {
				return nil, *r.from, emptyToken, openErr
			}
			for extremityID := range backwardExtremities {
				if _, open := openExtremities[extremityID]; !open {
					// Every prev event this marker was waiting for is stored now
					// (for instance fetched with /event), so no gap is left here.
					// Holding back the events below it would skip them.
					continue
				}
				tok, err := r.snapshot.EventPositionInTopology(ctx, extremityID)
				if err != nil {
					continue
				}
				extremityDepth := int64(tok.Depth)
				if int64(r.from.Depth) >= extremityDepth {
					branchEvents, branchErr := r.extremityBranchEvents(ctx, extremityID, streamEvents, extremityDepth)
					if branchErr != nil {
						return nil, *r.from, emptyToken, branchErr
					}
					for eventID := range branchEvents {
						excluded[eventID] = struct{}{}
					}
				}
			}
			if len(excluded) > 0 {
				// A topology token is a single linear cursor, so stop at the first
				// excluded event. Advancing farther would skip that event on the
				// next request, including when another branch has older events.
				filtered := streamEvents[:0]
				for _, ev := range streamEvents {
					if _, shouldExclude := excluded[ev.EventID()]; shouldExclude {
						if len(filtered) > 0 {
							end, err = r.snapshot.EventPositionInTopology(ctx, filtered[len(filtered)-1].EventID())
							if err != nil {
								return nil, *r.from, emptyToken, err
							}
						} else {
							// Keep the page so it can be returned if backfill has
							// nothing to fill the extremity with.
							withheld = append([]types.StreamEvent(nil), streamEvents...)
							// Leave this event at the cursor so a subsequent request can
							// retry it after the extremity has been backfilled.
							end, err = r.snapshot.EventPositionInTopology(ctx, ev.EventID())
							if err != nil {
								return nil, *r.from, emptyToken, err
							}
							decrementEnd = false
							extremityFilteredEmpty = true
						}
						break
					}
					filtered = append(filtered, ev)
				}
				streamEvents = filtered
			}
		}
	}
	if decrementEnd {
		// A forward token already sits at the last event returned, and the
		// forward range excludes the events up to its stream position.
		end.Decrement()
	}

	// topologyHadEvents distinguishes "no events in topology range" (true end of history
	// or backward extremity) from "events existed but the filter removed all of them".
	topologyHadEvents = topologyHadEvents && !extremityFilteredEmpty

	var events []*rstypes.HeaderedEvent
	util.GetLogger(r.ctx).WithFields(logrus.Fields{ //nolint:contextcheck
		"start":     r.from,
		"end":       r.to,
		"backwards": r.backwardOrdering,
	}).Infof("Fetched %d events locally", len(streamEvents))

	if len(streamEvents) == 0 && !topologyHadEvents {
		// The topology query itself found no events: we are at a backward extremity or the
		// beginning of the room. Check for backfill opportunities.
		if events, err = r.handleEmptyEventsSlice(); err != nil {
			return []synctypes.ClientEvent{}, *r.from, emptyToken, err
		}
		if extremityFilteredEmpty && r.backfillHadEvents && r.reloads < maxBackfillReloads {
			// The page was set aside because an extremity sat above older stored
			// events. This covers the case where the page lies entirely below the
			// extremity; a page that contains the extremity is left intact by
			// extremityBranchEvents instead. The backfill has filled the gap and
			// cleared the marker, so read the page again from the same cursor.
			// Returning only the
			// backfilled events would move the cursor below the stored events
			// that were set aside and skip them.
			r.reloads++
			// Backfill may have lifted stored positions; drop the cached ones.
			r.topoDepths = nil
			// The second read decides for itself whether it backfilled anything.
			r.backfillHadEvents = false
			r.backfillEnd = nil
			return r.retrieveEvents(ctx, rsAPI)
		}
		if extremityFilteredEmpty && len(events) == 0 && !r.backfillHadEvents && len(withheld) > 0 {
			// Backfill found nothing to fill the extremity, so the withheld events
			// are all there is: return them rather than ending pagination here.
			r.applyBackfilledRedactions(withheld)
			events = r.snapshot.StreamEventsToEvents(r.ctx, nil, withheld, r.rsAPI) //nolint:contextcheck
			// Order by stored topology position: a lifted event's wire depth
			// is lower than where it sits.
			if err = r.sortByTopology(events); err != nil {
				return []synctypes.ClientEvent{}, *r.from, emptyToken, err
			}
			topologyHadEvents = true
		}
	} else if len(streamEvents) > 0 {
		if events, err = r.handleNonEmptyEventsSlice(streamEvents); err != nil {
			return []synctypes.ClientEvent{}, *r.from, emptyToken, err
		}
	}
	// If topologyHadEvents && len(streamEvents) == 0: all events in this page were removed
	// by the sender/type filter. events stays empty. We return the topology end token below
	// so the client can paginate past this range and find matching events further back.

	// If we didn't get any event, we don't need to proceed any further.
	if len(events) == 0 {
		if r.backfillHadEvents && r.backfillEnd != nil {
			return []synctypes.ClientEvent{}, *r.from, *r.backfillEnd, nil
		}
		if !topologyHadEvents {
			// True end of history (or backfill returned nothing): signal client to stop.
			return []synctypes.ClientEvent{}, *r.from, emptyToken, nil
		}
		// Filtered-empty page: return the topology end token so the client continues.
		return []synctypes.ClientEvent{}, *r.from, end, nil
	}
	if len(r.filter.RelationTypes) > 0 || len(r.filter.NotRelationTypes) > 0 {
		events = filterHeaderedEvents(events, r.filter)
		if len(events) == 0 {
			if r.backfillHadEvents && r.backfillEnd != nil {
				return []synctypes.ClientEvent{}, *r.from, *r.backfillEnd, nil
			}
			return []synctypes.ClientEvent{}, *r.from, end, nil
		}
	}

	// Apply room history visibility filter
	startTime := time.Now()
	filteredEvents, err := internal.ApplyHistoryVisibilityFilter(r.ctx, r.snapshot, r.rsAPI, events, nil, r.deviceUserID, "messages") //nolint:contextcheck
	if err != nil {
		return []synctypes.ClientEvent{}, *r.from, emptyToken, fmt.Errorf("%w: %w", errHistoryVisibilityUnavailable, err)
	}
	logrus.WithFields(logrus.Fields{
		"duration":      time.Since(startTime),
		"room_id":       r.roomID,
		"events_before": len(events),
		"events_after":  len(filteredEvents),
	}).Debug("applied history visibility (messages)")

	// No events left after applying history visibility; return the topology end token
	// so the client can continue paginating (same logic as the sender/type filter case above).
	if len(filteredEvents) == 0 {
		return []synctypes.ClientEvent{}, *r.from, end, nil
	}

	// If we backfilled in the process of getting events, we need
	// to re-fetch the start/end positions
	if r.didBackfill {
		// Backfilled events can arrive after a late parent has lifted stored
		// topology positions, so wire depth no longer orders the page.
		if err = r.sortByTopology(filteredEvents); err != nil {
			return []synctypes.ClientEvent{}, *r.from, *r.to, err
		}
		end, err = r.getEnd(filteredEvents)
		if err != nil {
			return []synctypes.ClientEvent{}, *r.from, *r.to, err
		}
	}

	// Sort the events to ensure we send them in the right order.
	if r.backwardOrdering {
		if events[len(events)-1].Type() == spec.MRoomCreate {
			// NOTSPEC: We've hit the beginning of the room so there's really nowhere
			// else to go. This seems to fix Element iOS from looping on /messages endlessly.
			end = types.TopologyToken{}
		}

		// This reverses the array from old->new to new->old
		reversed := func(in []*rstypes.HeaderedEvent) []*rstypes.HeaderedEvent {
			out := make([]*rstypes.HeaderedEvent, len(in))
			for i := 0; i < len(in); i++ {
				out[i] = in[len(in)-i-1]
			}
			return out
		}
		filteredEvents = reversed(filteredEvents)
	}

	start = *r.from

	clientEvents = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(filteredEvents), synctypes.FormatAll, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
	})
	bundler, err := internal.NewRelationBundler(ctx, r.snapshot, rsAPI, r.deviceUserID)
	if err != nil {
		return []synctypes.ClientEvent{}, *r.from, *r.to, err
	}
	if err = bundler.Bundle(ctx, filteredEvents, clientEvents, synctypes.FormatAll); err != nil {
		return []synctypes.ClientEvent{}, *r.from, *r.to, err
	}
	return clientEvents, start, end, nil
}

// filterByStreamToken applies the stream-position part of a /messages cursor.
// If that removes a suffix from a forward topology page, keep the response
// cursor on the last event the client actually received. The topology query's
// original end may point past backfilled events removed by this filter.
func (r *messagesReq) filterByStreamToken(
	ctx context.Context, events []types.StreamEvent, end types.TopologyToken,
) ([]types.StreamEvent, types.TopologyToken, error) {
	if r.fromStream == nil {
		return events, end, nil
	}
	filtered := events[:0]
	droppedBackfilledSuffix := false
	for _, ev := range events {
		switch {
		case r.backwardOrdering:
			// Backfilled events are stored after the token was issued, so their
			// stream positions are above it, but they belong to older history.
			// GetEventsBeforeStreamPosition has already bounded them by depth, so
			// the bound lives in one place: a second, narrower depth check here
			// would drop history that the storage bound deliberately includes,
			// such as the parents of a join that were stored after it.
			if ev.StreamPosition <= r.fromStream.PDUPosition || ev.ExcludeFromSync {
				filtered = append(filtered, ev)
				droppedBackfilledSuffix = false
			}
		case ev.StreamPosition > r.fromStream.PDUPosition:
			filtered = append(filtered, ev)
			droppedBackfilledSuffix = false
		case ev.ExcludeFromSync:
			// This event was persisted as backfill and was not delivered by
			// sync, so the topology cursor must not advance beyond it.
			droppedBackfilledSuffix = true
		}
	}
	if !r.backwardOrdering && droppedBackfilledSuffix && len(filtered) > 0 {
		var err error
		end, err = r.snapshot.EventPositionInTopology(ctx, filtered[len(filtered)-1].EventID())
		if err != nil {
			return nil, end, err
		}
	}
	return filtered, end, nil
}

// sortByTopology orders events by their stored topology position, using the
// stream position to break ties. The wire depth of an event can be lower than
// its stored position after a late parent lifts it, so it is only a fallback
// for events without a stored position.
func (r *messagesReq) sortByTopology(events []*rstypes.HeaderedEvent) error {
	type eventPosition struct {
		depth, stream int64
		known         bool
	}
	positions := make(map[string]eventPosition, len(events))
	ids := make([]string, len(events))
	for i, ev := range events {
		ids[i] = ev.EventID()
	}
	var batchPositions map[string]types.TopologyToken
	if batch, ok := r.snapshot.(interface {
		EventPositionsInTopology(context.Context, []string) (map[string]types.TopologyToken, error)
	}); ok {
		var err error
		batchPositions, err = batch.EventPositionsInTopology(r.ctx, ids)
		if err != nil {
			return err
		}
	}
	for _, ev := range events {
		var pos eventPosition
		topology, found := batchPositions[ev.EventID()]
		var posErr error
		if batchPositions != nil {
			if !found {
				posErr = sql.ErrNoRows
			}
		} else {
			topology, posErr = r.snapshot.EventPositionInTopology(r.ctx, ev.EventID())
		}
		switch {
		case posErr == nil:
			pos = eventPosition{depth: int64(topology.Depth), stream: int64(topology.PDUPosition), known: true}
			if r.topoDepths == nil {
				r.topoDepths = make(map[string]int64)
			}
			r.topoDepths[ev.EventID()] = pos.depth
		case errors.Is(posErr, sql.ErrNoRows):
			pos.depth = ev.Depth()
		default:
			return fmt.Errorf("EventPositionInTopology(%s): %w", ev.EventID(), posErr)
		}
		positions[ev.EventID()] = pos
	}
	sort.SliceStable(events, func(i, j int) bool {
		left, right := positions[events[i].EventID()], positions[events[j].EventID()]
		if left.known && right.known {
			if left.depth == right.depth {
				return left.stream < right.stream
			}
			return left.depth < right.depth
		}
		return events[i].Depth() < events[j].Depth()
	})
	return nil
}

// reanchorBackwardCursor resolves the anchor of a backward /messages cursor
// again. Such a cursor is placed immediately before the event at
// PDUPosition+1. A late-parent repair can lift that event in the topology
// while keeping its stream position, and a stream position that falls in a gap
// can resolve to an older topological segment; both leave the depth in the
// token stale. A repair only ever raises a position, so the depth is only
// raised: a token that does not follow that convention (a forward token used
// backwards, for instance) resolves to some other event, and must not lower or
// sideline it. A cursor at stream position 0 has no preceding event whose depth
// could be stale: it deliberately sits before everything stored (the
// prev_batch of a room joined over federation, or an arbitrary old token), so
// it is kept.
//
// This applies to both topology tokens and stream tokens. A /sync prev_batch
// is a stream token at the oldest visible event's stream position minus one.
// When that position falls into a stream gap, StreamToTopologicalPosition
// anchors it at the nearest older event instead of the event just ahead,
// which can put the cursor below a live backward extremity and stop /messages
// from filling the gap.
func (r *messagesReq) reanchorBackwardCursor(ctx context.Context) error {
	if !r.backwardOrdering || r.leaveBound {
		// A bound set by the departed-member leave path is anchored at the
		// leave event itself. Re-anchoring it would move it past a later event
		// and hide the history before the leave.
		return nil
	}
	return reanchorBackwardTopologyToken(ctx, r.snapshot, r.roomID, r.from)
}

// reanchorBackwardTopologyToken applies the re-anchoring described on
// reanchorBackwardCursor to a backward cursor, in place.
func reanchorBackwardTopologyToken(ctx context.Context, snapshot any, roomID string, from *types.TopologyToken) error {
	if from.PDUPosition == 0 || from.PDUPosition >= types.StreamPosition(math.MaxInt64) {
		return nil
	}
	resolver, ok := snapshot.(interface {
		EventPositionByStreamPosition(context.Context, string, types.StreamPosition) (types.TopologyToken, error)
	})
	if !ok {
		return nil
	}
	anchor, err := resolver.EventPositionByStreamPosition(ctx, roomID, from.PDUPosition+1)
	switch {
	case err == nil:
		if anchor.Depth > from.Depth {
			from.Depth = anchor.Depth
		}
	case errors.Is(err, sql.ErrNoRows):
		// Some callers use topology tokens that are not tied to a stored
		// event. Keep their original position.
	default:
		return fmt.Errorf("resolve backward cursor anchor: %w", err)
	}
	return nil
}

func (r *messagesReq) getEnd(events []*rstypes.HeaderedEvent) (end types.TopologyToken, err error) {
	if r.backwardOrdering {
		if events[len(events)-1].Type() == spec.MRoomCreate {
			// NOTSPEC: We've hit the beginning of the room so there's really nowhere
			// else to go. This seems to fix Element iOS from looping on /messages endlessly.
			end = types.TopologyToken{}
		} else {
			end, err = r.snapshot.EventPositionInTopology(
				r.ctx, events[0].EventID(),
			)
			// A stream/topological position is a cursor located between two events.
			// While they are identified in the code by the event on their right (if
			// we consider a left to right chronological order), tokens need to refer
			// to them by the event on their left, therefore we need to decrement the
			// end position we send in the response if we're going backward.
			end.Decrement()
		}
	} else {
		end, err = r.snapshot.EventPositionInTopology(
			r.ctx, events[len(events)-1].EventID(),
		)
	}
	if err != nil {
		err = fmt.Errorf("EventPositionInTopology: for end event %s: %w", events[len(events)-1].EventID(), err)
		return
	}
	return
}

// reachableBackwardExtremities keeps the extremities whose gap can hold events
// older than the request. Backfilling from an extremity deeper than the
// requested position fills a different part of the history and returns events
// newer than the client asked from, which the client then places on the wrong
// side of its timeline. A cursor at depth 0 sits before every stored event, so
// every gap is older and none is dropped. An extremity whose position cannot be
// read is kept.
func (r *messagesReq) reachableBackwardExtremities(
	backwardExtremities map[string][]string,
) map[string][]string {
	reachable := backwardExtremities
	// Depth 0 is a cursor before every stored event (for instance a prev_batch
	// of a room joined over federation): all history is older than it.
	if r.backwardOrdering && r.from != nil && r.from.Depth != 0 {
		reachable = make(map[string][]string, len(backwardExtremities))
		for extremityID, prevs := range backwardExtremities {
			pos, err := r.snapshot.EventPositionInTopology(r.ctx, extremityID)
			if err != nil || r.extremityBeforeCursor(pos) {
				reachable[extremityID] = prevs
			}
		}
	}
	if !r.backwardOrdering {
		return reachable
	}
	return deepestExtremities(r.ctx, r.snapshot, reachable)
}

// extremityBeforeCursor reports whether an extremity's gap can hold events older
// than the backward cursor. A cursor at stream position 0 sits before every
// stored event and carries only the depth of the first one (the prev_batch of a
// room joined over federation). That first event is itself the extremity, with
// a stream position above 0, and its missing parents lie below the depth, so
// the extremity counts when its depth does not exceed the cursor's.
//
// A cursor resolved from a stream token (a /sync prev_batch) is anchored the
// same way when it precedes every stored event, but its stream position is the
// token's, not 0: a database whose first positions went to other data, such as
// account data, issues prev_batch s2 for a join stored at position 3. The
// extremity is then at the cursor's depth with a later stream position, so the
// same depth rule applies to any cursor that came from a stream token.
func (r *messagesReq) extremityBeforeCursor(pos types.TopologyToken) bool {
	if r.from == nil {
		return true
	}
	if r.from.PDUPosition == 0 || r.fromStream != nil {
		return pos.Depth <= r.from.Depth
	}
	// A backward token excludes the event it points at, so an extremity at the
	// cursor still has its missing parents on the next page. Treating it as
	// passed leaves the gap unfilled and ends pagination over a hole.
	return !topologyTokenLess(*r.from, pos)
}

// deepestExtremities keeps only the extremities at the greatest known depth.
// A room can hold many open gaps; walking backwards must fill the one nearest
// the cursor first. Backfilling from an older gap returns a block of old
// history and leaves the newer hole between it and the cursor, which the walk
// then never reaches. Extremities whose depth is unknown are kept only when no
// depth is known at all.
func deepestExtremities(
	ctx context.Context, snapshot storage.DatabaseTransaction, extremities map[string][]string,
) map[string][]string {
	if len(extremities) < minBranchesForSelection {
		return extremities
	}
	best := types.StreamPosition(0)
	depths := make(map[string]types.StreamPosition, len(extremities))
	for extremityID := range extremities {
		pos, err := snapshot.EventPositionInTopology(ctx, extremityID)
		if err != nil {
			continue
		}
		depths[extremityID] = pos.Depth
		if pos.Depth > best {
			best = pos.Depth
		}
	}
	if len(depths) == 0 {
		return extremities
	}
	deepest := make(map[string][]string)
	for extremityID, depth := range depths {
		if depth == best {
			deepest[extremityID] = extremities[extremityID]
		}
	}
	return deepest
}

// forwardGapScan is the set of open backward extremities ahead of a forward
// cursor, as of the last read from storage.
type forwardGapScan struct {
	candidates []forwardGapCandidate
	next       int
	// incomplete is set when a position lookup failed, so an extremity may be
	// missing from candidates. Such a scan is never cached.
	incomplete bool
}

type forwardGapCandidate struct {
	id    string
	prevs []string
	pos   types.TopologyToken
}

// forwardGapCandidates returns the open backward extremities for this request.
// Storing events is the only thing that changes the set, so it is read once and
// reused until the caller clears r.forwardGapScan after a round that stored
// events; a request whose rounds store nothing reads it exactly once.
func (r *messagesReq) forwardGapCandidates(ctx context.Context) (*forwardGapScan, error) {
	if r.forwardGapScan != nil {
		return r.forwardGapScan, nil
	}
	backwardExtremities, err := r.snapshot.BackwardExtremitiesForRoom(ctx, r.roomID)
	if err != nil || len(backwardExtremities) == 0 {
		return nil, err
	}
	open, err := r.openBackwardExtremities(ctx, backwardExtremities)
	if err != nil {
		return nil, err
	}
	scan := &forwardGapScan{candidates: make([]forwardGapCandidate, 0, len(open))}
	positionLookupFailed := false
	for extremityID := range open {
		pos, cached := r.forwardGapPositions[extremityID]
		if !cached {
			var posErr error
			pos, posErr = r.snapshot.EventPositionInTopology(ctx, extremityID)
			if posErr != nil {
				// Do not cache an incomplete scan. A later selection round can
				// retry this lookup while successful positions remain memoized.
				positionLookupFailed = true
				continue
			}
			if r.forwardGapPositions == nil {
				r.forwardGapPositions = make(map[string]types.TopologyToken)
			}
			r.forwardGapPositions[extremityID] = pos
		}
		scan.candidates = append(scan.candidates, forwardGapCandidate{
			id: extremityID, prevs: backwardExtremities[extremityID], pos: pos,
		})
	}
	sort.Slice(scan.candidates, func(i, j int) bool {
		if scan.candidates[i].pos == scan.candidates[j].pos {
			return scan.candidates[i].id < scan.candidates[j].id
		}
		return topologyTokenLess(scan.candidates[i].pos, scan.candidates[j].pos)
	})
	if positionLookupFailed {
		scan.incomplete = true
	} else {
		r.forwardGapScan = scan
	}
	return scan, nil
}

// forwardGapExtremity returns the open backward extremity that marks the gap
// immediately ahead of a forward cursor, together with its recorded prev
// events. A stored event whose prev event is missing always gets a backwards
// extremity marker when it is written, so the first event after a hole is the
// marker for that hole.
//
// Only extremities between the cursor and the page end are eligible. An
// extremity deeper in the room belongs to a gap the walk has not reached yet,
// and filling it here could make an unrelated later gap block this page.
// Extremities at or behind the cursor are history the walk already passed.
func (r *messagesReq) forwardGapExtremity(ctx context.Context, pageEndPosition types.TopologyToken) (string, []string, error) {
	return r.forwardGapExtremitySkipping(ctx, pageEndPosition, nil)
}

// forwardGapExtremitySkipping is forwardGapExtremity that ignores extremities
// whose key (see extremitiesKey) is in skip. It is used by fillForwardGap so a
// gap already tried in this request, and not closed, does not hide a newer gap
// behind it. The selector stays free of device and config state.
func (r *messagesReq) forwardGapExtremitySkipping(
	ctx context.Context, pageEndPosition types.TopologyToken, skip map[string]struct{},
) (string, []string, error) {
	scan, err := r.forwardGapCandidates(ctx)
	if err != nil || scan == nil {
		return "", nil, err
	}
	start := 0
	if skip != nil {
		start = scan.next
	}
	for i := start; i < len(scan.candidates); i++ {
		candidate := scan.candidates[i]
		if _, tried := skip[extremitiesKey(map[string][]string{candidate.id: candidate.prevs})]; tried {
			continue
		}
		if r.from != nil && !topologyTokenLess(*r.from, candidate.pos) {
			continue
		}
		if topologyTokenLess(pageEndPosition, candidate.pos) {
			continue
		}
		if skip != nil {
			scan.next = i + 1
		}
		return candidate.id, candidate.prevs, nil
	}
	if scan.incomplete {
		// An extremity whose position could not be read may be the gap ahead
		// of the cursor. Reporting "no gap" would let the page move past it, so
		// surface a retryable error instead.
		return "", nil, errForwardBackfillIncomplete
	}
	return "", nil, nil
}

func topologyTokenLess(left, right types.TopologyToken) bool {
	if left.Depth == right.Depth {
		return left.PDUPosition < right.PDUPosition
	}
	return left.Depth < right.Depth
}

// truncateForwardPageAtGap cuts a forward page before the first event, after
// the page's first, that is an open backward extremity (its prev events are
// missing, so a hole lies below it). The returned end token sits at the last
// event kept, so forward pagination resumes at the extremity. The first event
// is never cut, so every page makes progress.
func (r *messagesReq) truncateForwardPageAtGap(
	ctx context.Context, events []types.StreamEvent, end types.TopologyToken,
) ([]types.StreamEvent, types.TopologyToken, error) {
	if len(events) == 0 {
		return events, end, nil
	}
	backwardExtremities, err := r.snapshot.BackwardExtremitiesForRoom(ctx, r.roomID)
	if err != nil || len(backwardExtremities) == 0 {
		return events, end, err
	}
	open, err := r.openBackwardExtremities(ctx, backwardExtremities)
	if err != nil || len(open) == 0 {
		return events, end, err
	}
	previous, err := r.snapshot.EventPositionInTopology(ctx, events[0].EventID())
	if err != nil {
		return events, end, err
	}
	// Look each gap up once, not once per event.
	gaps := make([]types.TopologyToken, 0, len(open))
	for extremityID := range open {
		gap, gapErr := r.snapshot.EventPositionInTopology(ctx, extremityID)
		if gapErr != nil {
			continue
		}
		gaps = append(gaps, gap)
	}
	for i := 1; i < len(events); i++ {
		current, posErr := r.snapshot.EventPositionInTopology(ctx, events[i].EventID())
		if posErr != nil {
			return events, end, posErr
		}
		for _, gap := range gaps {
			// The gap may be absent from events because sender/type filters
			// removed its event. Stop before the first visible event whose
			// topology position crosses that gap.
			if topologyTokenLess(previous, gap) && !topologyTokenLess(current, gap) {
				return events[:i], previous, nil
			}
		}
		previous = current
	}
	for _, gap := range gaps {
		if topologyTokenLess(previous, gap) && !topologyTokenLess(end, gap) {
			// The marker itself was removed by the room filter, but the raw
			// topology range crossed it. Keep the cursor at the last visible
			// event so the next request can fill the gap before continuing.
			return events, previous, nil
		}
	}
	return events, end, nil
}

// fillForwardGap closes the history gap between a forward cursor and the first
// event the page would return, fetching from federation in batches. It reports
// whether it stored any event, so the caller knows to read the page again.
//
// Each batch stores up to forwardBackfillBatch events and moves the extremity
// marker down the chain towards the cursor. Filling stops once no open
// extremity is left ahead of the cursor, or when the remote servers have no
// more events (the page is then served from what is stored).
func (r *messagesReq) fillForwardGap(ctx context.Context, firstEventPosition types.TopologyToken) (bool, error) {
	filled := false
	stored := 0
	// Gaps already attempted in this request. The lowest gap is picked first,
	// so one the remote cannot close (a dangling parent, a terminal failure)
	// would otherwise be picked again and starve every newer gap behind it.
	tried := map[string]struct{}{}
	for r.forwardBackfillRounds < maxForwardBackfillRounds {
		extremityID, prevs, err := r.forwardGapExtremitySkipping(ctx, firstEventPosition, tried)
		if err != nil {
			return filled, err
		}
		if extremityID == "" {
			return filled, nil
		}
		tried[extremitiesKey(map[string][]string{extremityID: prevs})] = struct{}{}
		r.forwardBackfillRounds++
		pdus, bfErr := r.backfill(r.roomID, map[string][]string{extremityID: prevs}, forwardBackfillBatch)
		if bfErr != nil {
			if ctx.Err() != nil {
				return filled, bfErr
			}
			if isTerminalBackfillFailure(bfErr) {
				// No server has these events: the gap is as filled as it can
				// get and the rest of the history is genuinely unreachable.
				// A terminal answer comes from the fetch itself, before any
				// event is stored, so the cached scan is still accurate.
				util.GetLogger(ctx).WithError(bfErr).Debug("Forward backfill found no events on the attempted servers")
				if errors.Is(bfErr, errBackfillRecentlyFailed) {
					// Answered from memory, no federation round happened, so
					// it must not use up the budget for later extremities.
					r.forwardBackfillRounds--
				}
				continue
			}
			// A transient failure must not look like the end of history, and it
			// must not let the cursor move past the unfilled gap either.
			util.GetLogger(ctx).WithError(bfErr).Warn("Forward backfill failed; returning an error so the client can retry")
			return filled, bfErr
		}
		if len(pdus) == 0 {
			// Every server answered with no events for this gap. Remember the
			// answer so later requests move on to the next gap instead of asking
			// about the same unfillable one forever.
			defaultTerminalBackfillCache.recordFailure(terminalBackfillKey(
				r.cfg.Matrix.ServerName, r.device.UserDomain(), r.roomID,
				map[string][]string{extremityID: prevs},
			))
			continue
		}
		// Storing events moves or closes extremities, so the cached scan is
		// stale. A late parent also raises the stored topology position of its
		// descendants (see repairLateParentTopology), so cached positions can
		// no longer be trusted either.
		r.forwardGapScan = nil
		r.forwardGapPositions = nil
		filled = true
		stored += len(pdus)
		// The batch may contain events older than the missing parent without
		// containing the parent itself (a dangling prev_event that no server
		// has). The marker then does not move: the next round asks for the
		// same frontier and gets the same batch again. Detect that and stop,
		// otherwise every /messages request repeats the whole federation
		// round until the remote starts returning 429.
		if !r.forwardGapAdvanced(ctx, extremityID, prevs) {
			util.GetLogger(ctx).WithField("room_id", r.roomID).
				WithField("extremity", extremityID).
				WithField("missing_parents", prevs).
				Warn("Forward backfill made no progress; the gap's frontier is not reachable")
			// Remember it so later requests serve the stored history instead
			// of hitting the same servers again.
			defaultTerminalBackfillCache.recordFailure(terminalBackfillKey(
				r.cfg.Matrix.ServerName, r.device.UserDomain(), r.roomID,
				map[string][]string{extremityID: prevs},
			))
			// The batch was stored, so it stays reported as filled. Move on
			// to the next gap rather than ending the request on this one.
			continue
		}
	}

	// The last batch may have closed the gap exactly at the bound, so only
	// report failure when an open gap is still ahead of the cursor.
	extremityID, _, err := r.forwardGapExtremitySkipping(ctx, firstEventPosition, tried)
	if err != nil {
		return filled, err
	}
	if extremityID == "" {
		return filled, nil
	}
	// The gap is larger than maxForwardBackfillRounds batches. The events
	// fetched so far are stored, so the retry continues from the new marker
	// instead of starting over. Log the size so this is not mistaken for a
	// frontier that made no progress.
	util.GetLogger(ctx).WithField("room_id", r.roomID).
		WithField("rounds", r.forwardBackfillRounds).
		WithField("events_stored", stored).
		Warn("Forward backfill did not close the gap within one request")
	return filled, errForwardBackfillIncomplete
}

// forwardGapAdvanced reports whether a backfill round changed the gap it was
// asked to fill. If the selected extremity is still open with the same missing
// parents, none of them were stored and another round cannot make progress.
// The extremity is looked up by ID: the lowest open gap may be a different,
// already-tried one, which says nothing about the gap that was just fetched.
func (r *messagesReq) forwardGapAdvanced(
	ctx context.Context, extremityID string, prevs []string,
) bool {
	backwardExtremities, err := r.snapshot.BackwardExtremitiesForRoom(ctx, r.roomID)
	if err != nil {
		// Treat an unreadable extremity set as progress so the round loop's
		// own bound and error handling decide what happens next.
		return true
	}
	nextPrevs, ok := backwardExtremities[extremityID]
	if !ok {
		return true
	}
	open, err := r.openBackwardExtremities(ctx, map[string][]string{extremityID: nextPrevs})
	if err != nil {
		return true
	}
	if _, stillOpen := open[extremityID]; !stillOpen {
		return true
	}
	return extremitiesKey(map[string][]string{extremityID: prevs}) != extremitiesKey(map[string][]string{extremityID: nextPrevs})
}

// extremityAtCursor returns a synthetic backward extremity for the newest
// stored event near the backward cursor that names a parent the sync timeline
// does not have. It lets pagination fill a gap whose marker is missing instead
// of treating it as the beginning of the room.
func (r *messagesReq) extremityAtCursor() (map[string][]string, error) {
	if r.from == nil {
		return nil, nil
	}
	// The backward end token is decremented to sit before the last event on the
	// previous page, and a late parent can lift that event above the token's
	// depth. So look at a small window on each side of the cursor.
	const cursorWindow = 200
	filter := &synctypes.RoomEventFilter{Limit: cursorWindow}
	end := types.TopologyToken{Depth: types.StreamPosition(math.MaxInt64), PDUPosition: types.StreamPosition(math.MaxInt64)}
	above, _, _, err := r.snapshot.GetEventsInTopologicalRange(r.ctx, r.from, &end, r.roomID, filter, false)
	if err != nil {
		return nil, fmt.Errorf("read events above the cursor: %w", err)
	}
	below, _, _, err := r.snapshot.GetEventsInTopologicalRange(r.ctx, r.from, &types.TopologyToken{}, r.roomID, filter, true)
	if err != nil {
		return nil, fmt.Errorf("read events below the cursor: %w", err)
	}
	// Each window is nearest-first, so interleave them by distance from the
	// cursor instead of exhausting one side before looking at the other.
	events := make([]types.StreamEvent, 0, len(above)+len(below))
	for i := 0; i < len(above) || i < len(below); i++ {
		if i < len(above) {
			events = append(events, above[i])
		}
		if i < len(below) {
			events = append(events, below[i])
		}
	}
	var parentIDs []string
	for _, ev := range events {
		parentIDs = append(parentIDs, ev.PrevEventIDs()...)
	}
	if len(parentIDs) == 0 {
		return nil, nil
	}
	stored, err := r.snapshot.Events(r.ctx, util.UniqueStrings(parentIDs))
	if err != nil {
		return nil, fmt.Errorf("read parents of events at the cursor: %w", err)
	}
	have := make(map[string]struct{}, len(stored))
	for _, storedEvent := range stored {
		have[storedEvent.EventID()] = struct{}{}
	}
	for _, ev := range events {
		for _, prevID := range ev.PrevEventIDs() {
			if _, ok := have[prevID]; !ok {
				return map[string][]string{ev.EventID(): ev.PrevEventIDs()}, nil
			}
		}
	}
	return nil, nil
}

// handleEmptyEventsSlice handles the case where the initial request to the
// database returned an empty slice of events. It does so by checking whether
// the set is empty because we've reached a backward extremity, and if that is
// the case, by retrieving as much events as requested by backfilling from
// another homeserver.
// Returns an error if there was an issue talking with the database or a
// transient failure prevented the backfill. A definitive "no server has these
// events" answer is not an error: it is the end of the history this server can
// reach and is returned as an empty page.
func (r *messagesReq) handleEmptyEventsSlice() (
	events []*rstypes.HeaderedEvent, err error,
) {
	backwardExtremities, err := r.snapshot.BackwardExtremitiesForRoom(r.ctx, r.roomID)
	if err == nil && len(backwardExtremities) == 0 && r.backwardOrdering && r.from != nil {
		// The cursor may sit exactly on an event whose parent was never stored
		// even though its backward-extremity row is absent (for example after a
		// cleanup raced the write). Look at the event at the cursor and keep the
		// gap open rather than reporting the start of the room over it.
		backwardExtremities, err = r.extremityAtCursor()
		if err != nil {
			return nil, err
		}
	}
	// Set when the only gap to fill is the one the cursor has just passed.
	justAbove := false
	if err == nil {
		recorded := backwardExtremities
		backwardExtremities = r.reachableBackwardExtremities(recorded)
		if len(backwardExtremities) == 0 {
			// The history must not end over a gap the cursor has just paged
			// past without the remote being asked for it again.
			backwardExtremities, err = r.extremitiesJustAbove(recorded)
			if err != nil {
				return nil, err
			}
			justAbove = len(backwardExtremities) > 0
		}
	}

	util.GetLogger(r.ctx).WithFields(logrus.Fields{
		"room_id":     r.roomID,
		"extremities": backwardExtremities,
		"from":        r.from,
		"backwards":   r.backwardOrdering,
	}).Debug("handleEmptyEventsSlice: backward extremities")
	// Check if we have backward extremities for this room.
	switch {
	case len(backwardExtremities) > 0:
		// If so, retrieve as much events as needed through backfilling.
		var incomplete bool
		events, incomplete, err = r.backfillBackwardUntilComplete(backwardExtremities, nil, r.filter.Limit)
		if err != nil {
			if r.ctx.Err() != nil {
				return
			}
			if isTerminalBackfillFailure(err) {
				// Every server answered that it has no earlier events, so the
				// client has reached the end of the history this server can
				// reach. There is nothing to retry.
				util.GetLogger(r.ctx).WithError(err).Debug("Backfill found no events on the attempted servers")
				return []*rstypes.HeaderedEvent{}, nil
			}
			if errors.Is(err, errBackwardBackfillFetch) && len(events) > 0 {
				// A later round failed after an earlier round supplied events.
				// Return that progress and leave the frontier open for a retry.
				util.GetLogger(r.ctx).WithError(err).Warn("Backfill stopped after partial progress; returning fetched history")
				err = nil
			} else {
				// A transient failure must not look like the end of history: the
				// client would stop paginating and never retry the extremity.
				util.GetLogger(r.ctx).WithError(err).Warn("Backfill failed; returning an error so the client can retry")
				return nil, err
			}
		}
		if incomplete {
			if len(events) == 0 {
				return nil, errBackwardBackfillIncomplete
			}
			// A partial batch is useful history. Return it and leave the gap
			// open so the next page can retry from its cursor; do not hide the
			// events already fetched behind a 429 response.
			util.GetLogger(r.ctx).WithField("room_id", r.roomID).
				Warn("Backfill left a gap; returning the events fetched so far")
		}
		if justAbove && len(events) == 0 {
			// Later requests end here without asking every server again.
			defaultTerminalBackfillCache.recordFailure(terminalBackfillKey(
				r.cfg.Matrix.ServerName, r.device.UserDomain(), r.roomID, backwardExtremities,
			))
		}
		r.didBackfill = true
		r.backfillHadEvents = len(events) > 0
		if r.backfillHadEvents {
			backfillEnd, positionErr := r.getEnd(events)
			if positionErr != nil {
				return nil, positionErr
			}
			r.backfillEnd = &backfillEnd
		}
		// Backfilled events come from federation and are not pre-filtered by the
		// database query; apply the client's sender/type filter here.
		events = filterHeaderedEvents(events, r.filter)
		// Successive backfill rounds can return the same event, for example when
		// a concurrent import stores part of an earlier batch.
		events = dedupeEvents(events)
	default:
		// No reachable marker or missing parent can make progress. Treat this
		// empty window as the end of the history this server can currently
		// provide, rather than retrying an unchanged cursor indefinitely.
		events = []*rstypes.HeaderedEvent{}
	}

	return
}

// extremitiesJustAbove returns the open backward extremities directly above a
// backward cursor. A backward token sits below the last event it returned, so a
// gap under that event is no longer reachable by position, although nothing
// older can be served without filling it. The end of history is reported only
// after the remote has been asked for it and had nothing. Gaps further above
// belong to history the walk already covered.
func (r *messagesReq) extremitiesJustAbove(recorded map[string][]string) (map[string][]string, error) {
	if !r.backwardOrdering || r.wasToProvided || r.from == nil || r.from.Depth == 0 {
		return nil, nil
	}
	var positions map[string]types.TopologyToken
	if batch, ok := r.snapshot.(interface {
		EventPositionsInTopology(context.Context, []string) (map[string]types.TopologyToken, error)
	}); ok {
		ids := make([]string, 0, len(recorded))
		for extremityID := range recorded {
			ids = append(ids, extremityID)
		}
		var err error
		if positions, err = batch.EventPositionsInTopology(r.ctx, ids); err != nil {
			return nil, fmt.Errorf("positions of backward extremities: %w", err)
		}
	}
	near := make(map[string][]string)
	for extremityID, prevs := range recorded {
		pos, found := positions[extremityID]
		if positions == nil {
			var err error
			pos, err = r.snapshot.EventPositionInTopology(r.ctx, extremityID)
			switch {
			case err == nil:
				found = true
			case !errors.Is(err, sql.ErrNoRows):
				// The gap cannot be ruled out, so let the client retry.
				return nil, fmt.Errorf("position of backward extremity %s: %w", extremityID, err)
			}
		}
		// A marker for an event with no position is not part of this history.
		if found && pos.Depth >= r.from.Depth && pos.Depth-r.from.Depth <= adjacentExtremityDepth {
			near[extremityID] = prevs
		}
	}
	if len(near) == 0 {
		return nil, nil
	}
	open, err := r.openBackwardExtremities(r.ctx, near)
	if err != nil {
		return nil, err
	}
	for extremityID := range near {
		if _, ok := open[extremityID]; !ok {
			delete(near, extremityID)
		}
	}
	return near, nil
}

// isTerminalBackfillFailure reports whether attempted backfill servers
// definitively lacked the requested events, rather than a transient failure.
func isTerminalBackfillFailure(err error) bool {
	var unavailable *api.BackfillUnavailableError
	return errors.As(err, &unavailable) && !unavailable.Retryable
}

// handleNonEmptyEventsSlice handles the case where the initial request to the
// database returned a non-empty slice of events. It does so by checking whether
// events are missing from the expected result, and retrieve missing events
// through backfilling if needed.
// Returns an error if there was an issue while backfilling.
func (r *messagesReq) handleNonEmptyEventsSlice(streamEvents []types.StreamEvent) (
	events []*rstypes.HeaderedEvent, err error,
) {
	// Check if we have enough events.
	isSetLargeEnough := len(streamEvents) >= r.filter.Limit
	if !isSetLargeEnough {
		// it might be fine we don't have up to 'limit' events, let's find out
		if r.backwardOrdering {
			if r.wasToProvided {
				// The condition in the SQL query is a strict "greater than" so
				// we need to check against to-1.
				streamPos := streamEvents[len(streamEvents)-1].StreamPosition
				isSetLargeEnough = (r.to.PDUPosition-1 == streamPos)
			}
		} else {
			streamPos := streamEvents[0].StreamPosition
			isSetLargeEnough = (r.from.PDUPosition-1 == streamPos)
		}
	}

	// Check if the slice contains a backward extremity.
	backwardExtremities, err := r.snapshot.BackwardExtremitiesForRoom(r.ctx, r.roomID)
	if err != nil {
		return
	}
	backwardExtremities = r.reachableBackwardExtremities(backwardExtremities)

	// A full page can still end at a backward extremity: backfill stores at most
	// maxBackfillEvents per request, so the oldest events of a long gap may not
	// have been fetched yet. Fetch them now so the next page does not skip them.
	// Events backfilled at or above this page's oldest event are newer than the
	// token it returns, so a later page would start below them and never return
	// them; keep those on this page.
	var backfilledAbovePageEnd []*rstypes.HeaderedEvent
	if len(backwardExtremities) > 0 && isSetLargeEnough && r.backwardOrdering {
		for i := range streamEvents {
			if _, ok := backwardExtremities[streamEvents[i].EventID()]; !ok {
				continue
			}
			pdus, incomplete, bfErr := r.backfillBackwardUntilComplete(backwardExtremities, streamEvents, r.filter.Limit)
			if bfErr != nil {
				if r.ctx.Err() != nil {
					return nil, bfErr
				}
				if !errors.Is(bfErr, errBackwardBackfillFetch) {
					return nil, bfErr
				}
				util.GetLogger(r.ctx).WithError(bfErr).Warn("Backfill at backward extremity failed")
			}
			if incomplete {
				util.GetLogger(r.ctx).WithField("room_id", r.roomID).
					Warn("Backfill at page boundary left a gap; returning available events")
			}
			// Backfilled events come from federation and are not pre-filtered
			// by the database query, so apply the client's filter here too.
			pdus = filterHeaderedEvents(pdus, r.filter)
			pagePositions, posErr := r.topologyDepths(r.ctx, streamEvents)
			if posErr != nil {
				return nil, posErr
			}
			pageEndDepth := int64(math.MaxInt64)
			for _, ev := range streamEvents {
				if depth := pagePositions[ev.EventID()]; depth < pageEndDepth {
					pageEndDepth = depth
				}
			}
			onPage := make(map[string]struct{}, len(streamEvents))
			for _, ev := range streamEvents {
				onPage[ev.EventID()] = struct{}{}
			}
			// The page can exceed the limit by the gap events kept here. A
			// client tolerates a long page, and dropping them would skip them.
			backfilledPositions, posErr := r.topologyDepthsForEvents(r.ctx, pdus)
			if posErr != nil {
				return nil, posErr
			}
			for _, ev := range pdus {
				if backfilledPositions[ev.EventID()] < pageEndDepth {
					continue
				}
				if _, duplicate := onPage[ev.EventID()]; duplicate {
					continue
				}
				onPage[ev.EventID()] = struct{}{}
				backfilledAbovePageEnd = append(backfilledAbovePageEnd, ev)
			}
			if len(backfilledAbovePageEnd) > 0 {
				r.didBackfill = true
			}
			break
		}
	}

	// Backfill is needed if we've reached a backward extremity and need more
	// events. It's only needed if the direction is backward.
	if len(backwardExtremities) > 0 && !isSetLargeEnough && r.backwardOrdering {
		var pdus []*rstypes.HeaderedEvent
		// Only ask the remote server for enough events to reach the limit.
		var incomplete bool
		pdus, incomplete, err = r.backfillBackwardUntilComplete(backwardExtremities, streamEvents, r.filter.Limit-len(streamEvents))
		switch {
		case err != nil && r.ctx.Err() != nil:
			return
		case err != nil:
			if !errors.Is(err, errBackwardBackfillFetch) {
				return nil, err
			}
			// Backfill is best effort: fall back to the events we have locally.
			util.GetLogger(r.ctx).WithError(err).Warn("Backfill failed, returning only local events")
		case incomplete && len(pdus) == 0:
			// Backfill is best effort. Keep the local page and leave the
			// extremity open so a later request can retry the gap.
			util.GetLogger(r.ctx).WithField("room_id", r.roomID).
				Warn("Backfill made no progress, returning only local events")
		default:
			if incomplete {
				util.GetLogger(r.ctx).WithField("room_id", r.roomID).
					Warn("Backfill left a gap; returning the events fetched so far")
			}
			r.didBackfill = true
			if len(pdus) > 0 {
				if err = r.sortByTopology(pdus); err != nil {
					return nil, err
				}
				r.backfillHadEvents = true
				backfillEnd, positionErr := r.getEnd(pdus)
				if positionErr != nil {
					return nil, positionErr
				}
				r.backfillEnd = &backfillEnd
			}
			// Backfilled events come from federation and are not pre-filtered by the
			// database query; apply the client's sender/type filter here.
			pdus = filterHeaderedEvents(pdus, r.filter)
			// Append the PDUs to the list to send back to the client.
			events = append(events, pdus...)
		}
	}

	// Append the events ve previously retrieved locally.
	r.applyBackfilledRedactions(streamEvents)
	localEvents := r.snapshot.StreamEventsToEvents(r.ctx, nil, streamEvents, r.rsAPI)
	if r.backwardOrdering && len(events) > 0 {
		// Backfill returns only the newest events of the gap. Local events older than
		// those sit below the gap (e.g. from an earlier stay in the room); returning
		// them would put the end token past the gap and skip the stored events in
		// between, so leave them for a later page.
		backfilledPositions, posErr := r.topologyDepthsForEvents(r.ctx, events)
		if posErr != nil {
			return nil, posErr
		}
		oldest := backfilledPositions[events[0].EventID()]
		localPositions, posErr := r.topologyDepthsForEvents(r.ctx, localEvents)
		if posErr != nil {
			return nil, posErr
		}
		kept := localEvents[:0]
		for _, ev := range localEvents {
			if localPositions[ev.EventID()] >= oldest {
				kept = append(kept, ev)
			}
		}
		localEvents = kept
	}
	events = append(events, localEvents...)
	events = append(events, backfilledAbovePageEnd...)
	if err = r.sortByTopology(events); err != nil {
		return nil, err
	}
	// A backfill batch can overlap events already stored locally, either because
	// the remote returned them again or because a concurrent import stored them
	// while this page was being assembled. Send each event only once.
	events = dedupeEvents(events)

	return
}

// backfillBackwardUntilComplete follows newly exposed backward extremities
// within one request, so a bounded federation batch does not leave the cursor
// below an unresolved gap, unless the gap cannot be filled: a round that does
// not move the frontier ends the attempt and is not reported as incomplete. It
// returns incomplete when the round limit is reached, or a later batch cannot be fetched after an earlier one exposed a
// missing parent.
func (r *messagesReq) backfillBackwardUntilComplete(
	backwardExtremities map[string][]string, page []types.StreamEvent, limit int,
) (events []*rstypes.HeaderedEvent, incomplete bool, err error) {
	prevKey := extremitiesKey(backwardExtremities)
	// A later round can redact an event an earlier round returned, so apply
	// the collected redactions to everything accumulated before returning.
	defer func() { r.applyBackfilledRedactionsToHeadered(events) }()
	for round := 0; round < maxBackwardBackfillRounds; round++ {
		batch, backfillErr := r.backfill(r.roomID, backwardExtremities, limit)
		if backfillErr != nil {
			if incomplete && isTerminalBackfillFailure(backfillErr) {
				return events, false, nil
			}
			if errors.Is(backfillErr, errBackwardBackfillFetch) && incomplete {
				// Events fetched in an earlier round are already stored, but the
				// gap remains open. Keep the cursor in place for a retry.
				return events, true, nil
			}
			return nil, false, backfillErr
		}
		if len(batch) == 0 {
			return events, incomplete, nil
		}
		events = append(events, batch...)
		incomplete, err = r.backfillBatchHasMissingParents(page, events)
		if err != nil || !incomplete {
			return events, false, err
		}
		if round == maxBackwardBackfillRounds-1 {
			return events, true, nil
		}
		backwardExtremities, err = r.snapshot.BackwardExtremitiesForRoom(r.ctx, r.roomID)
		if err != nil {
			return nil, false, err
		}
		backwardExtremities = r.reachableBackwardExtremities(backwardExtremities)
		if len(backwardExtremities) == 0 {
			// The missing parent is not represented by a reachable marker. We
			// cannot safely move the page cursor past it.
			return events, true, nil
		}
		if key := extremitiesKey(backwardExtremities); key == prevKey {
			// The frontier did not move, for example because the missing events
			// fail authorization. Repeating the round would only refetch the
			// same batch, so an empty page must be allowed to end instead of
			// answering 429 forever. The extremity remains, so a later request
			// that reaches the gap tries to fill it again.
			util.GetLogger(r.ctx).WithField("room_id", r.roomID).
				Warn("backfillBackwardUntilComplete: no progress, returning history with a gap")
			return events, false, nil
		} else {
			prevKey = key
		}
	}
	return events, incomplete, nil
}

// extremitiesKey returns a stable identity for a backward extremity map.
func extremitiesKey(m map[string][]string) string {
	var parts []string
	for id, prevs := range m {
		p := append([]string(nil), prevs...)
		sort.Strings(p)
		parts = append(parts, id+":"+strings.Join(p, ","))
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

// backfillBatchHasMissingParents detects whether the fetched history still
// ends at an unresolved parent. Returning a lower local page would move the
// cursor below that gap.
func (r *messagesReq) backfillBatchHasMissingParents(
	page []types.StreamEvent, backfilled []*rstypes.HeaderedEvent,
) (bool, error) {
	known := make(map[string]struct{}, len(page)+len(backfilled))
	var parentIDs []string
	for _, event := range page {
		known[event.EventID()] = struct{}{}
	}
	for _, event := range backfilled {
		known[event.EventID()] = struct{}{}
		parentIDs = append(parentIDs, event.PrevEventIDs()...)
	}
	var missing []string
	for _, parentID := range util.UniqueStrings(parentIDs) {
		if _, ok := known[parentID]; !ok {
			missing = append(missing, parentID)
		}
	}
	if len(missing) == 0 {
		return false, nil
	}
	stored, err := r.snapshot.Events(r.ctx, missing)
	if err != nil {
		return false, fmt.Errorf("check parents of backfilled page: %w", err)
	}
	if len(stored) >= len(missing) {
		return false, nil
	}
	// A parent that is not stored yet only strands stored events when some lie
	// below the batch: the next page would continue there and skip the gap. With
	// nothing stored below, the next page finds no local events and backfills
	// onward from the new extremity, so the page is complete.
	return r.hasStoredEventsBelow(backfilled)
}

// hasStoredEventsBelow reports whether the room has a stored event positioned
// strictly below every one of the given events in the topology, ignoring the
// events themselves. Events at the oldest depth that arrived earlier count as
// below it.
func (r *messagesReq) hasStoredEventsBelow(events []*rstypes.HeaderedEvent) (bool, error) {
	ids := make([]string, 0, len(events))
	inBatch := make(map[string]struct{}, len(events))
	for _, ev := range events {
		ids = append(ids, ev.EventID())
		inBatch[ev.EventID()] = struct{}{}
	}
	var oldest types.TopologyToken
	found := false
	if batch, ok := r.snapshot.(interface {
		EventPositionsInTopology(context.Context, []string) (map[string]types.TopologyToken, error)
	}); ok {
		positions, err := batch.EventPositionsInTopology(r.ctx, ids)
		if err != nil {
			return false, fmt.Errorf("get topology positions for backfilled events: %w", err)
		}
		for _, ev := range events {
			position, exists := positions[ev.EventID()]
			if !exists {
				// Backfilled events are often not in the local topology table.
				// Their wire depth still bounds how far below the batch stored
				// history can be considered. Its arrival order is unknown, so use
				// the maximum PDU position to keep same-depth history in range.
				position = types.TopologyToken{Depth: types.StreamPosition(ev.Depth()), PDUPosition: types.StreamPosition(math.MaxInt64)}
			}
			if !found || topologyTokenLess(position, oldest) {
				oldest = position
				found = true
			}
		}
	} else {
		depths, err := r.topologyDepthsForEvents(r.ctx, events)
		if err != nil {
			return false, err
		}
		oldestDepth := int64(math.MaxInt64)
		for _, ev := range events {
			if depth, exists := depths[ev.EventID()]; exists && depth < oldestDepth {
				oldestDepth = depth
			}
		}
		if oldestDepth != int64(math.MaxInt64) {
			// Without per-event positions, keep every event at this depth in range.
			oldest = types.TopologyToken{Depth: types.StreamPosition(oldestDepth), PDUPosition: types.StreamPosition(math.MaxInt64)}
			found = true
		}
	}
	if !found {
		// No position is known for the batch, so it cannot be shown to end
		// above stored history.
		return true, nil
	}
	// Start just below the oldest fetched event's full topology position.
	// Earlier events at the same depth remain in range; the batch event does not.
	oldest.Decrement()
	below, _, _, err := r.snapshot.GetEventsInTopologicalRange(
		r.ctx, &oldest, &types.TopologyToken{},
		r.roomID, &synctypes.RoomEventFilter{Limit: len(events) + 1}, true,
	)
	if err != nil {
		return false, fmt.Errorf("check stored history below backfilled batch: %w", err)
	}
	for _, ev := range below {
		if _, ok := inBatch[ev.EventID()]; !ok {
			return true, nil
		}
	}
	return false, nil
}

type eventsByDepth []*rstypes.HeaderedEvent

func (e eventsByDepth) Len() int {
	return len(e)
}

func (e eventsByDepth) Swap(i, j int) {
	e[i], e[j] = e[j], e[i]
}

func (e eventsByDepth) Less(i, j int) bool {
	return e[i].Depth() < e[j].Depth()
}

// matchesGlob reports whether name matches the glob pattern, where * matches
// any sequence of characters. This implements Matrix filter wildcards per the
// client-server API spec. Event types contain no '/' so path.Match's path
// separator does not interfere with the match.
func matchesGlob(pattern, name string) bool {
	ok, _ := path.Match(pattern, name)
	return ok
}

// dedupeEvents removes repeated event IDs, keeping the first occurrence. A
// page can receive the same event from a local read and a backfill batch, which
// must not make the client see it twice.
func dedupeEvents(events []*rstypes.HeaderedEvent) []*rstypes.HeaderedEvent {
	if len(events) == 0 {
		return events
	}
	seen := make(map[string]struct{}, len(events))
	deduped := events[:0]
	for _, event := range events {
		eventID := event.EventID()
		if _, duplicate := seen[eventID]; duplicate {
			continue
		}
		seen[eventID] = struct{}{}
		deduped = append(deduped, event)
	}
	return deduped
}

// filterHeaderedEvents filters events by the sender and type constraints in
// filter, mirroring the SQL filtering applied to locally stored events.
// Used to apply client-specified filters to backfilled events from federation,
// which bypass the database query.
func filterHeaderedEvents(events []*rstypes.HeaderedEvent, filter *synctypes.RoomEventFilter) []*rstypes.HeaderedEvent {
	if filter == nil {
		return events
	}
	if filter.Senders == nil && filter.NotSenders == nil && filter.Types == nil && filter.NotTypes == nil && len(filter.RelationTypes) == 0 && len(filter.NotRelationTypes) == 0 {
		return events
	}
	filtered := make([]*rstypes.HeaderedEvent, 0, len(events))
	for _, ev := range events {
		if len(filter.RelationTypes) > 0 || len(filter.NotRelationTypes) > 0 {
			var content struct {
				RelatesTo struct {
					RelType string `json:"rel_type"`
				} `json:"m.relates_to"`
			}
			err := json.Unmarshal(ev.Content(), &content)
			if err != nil && len(filter.RelationTypes) > 0 {
				continue
			}
			relationType := content.RelatesTo.RelType
			if len(filter.RelationTypes) > 0 {
				matched := false
				for _, allowed := range filter.RelationTypes {
					if relationType == allowed {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			}
			excluded := false
			for _, excludedType := range filter.NotRelationTypes {
				if relationType == excludedType {
					excluded = true
					break
				}
			}
			if excluded {
				continue
			}
		}
		sender := ev.UserID.String()

		if filter.Senders != nil {
			found := false
			for _, s := range *filter.Senders {
				if s == sender {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}

		if filter.NotSenders != nil {
			excluded := false
			for _, s := range *filter.NotSenders {
				if s == sender {
					excluded = true
					break
				}
			}
			if excluded {
				continue
			}
		}

		eventType := ev.Type()

		if filter.Types != nil {
			matched := false
			for _, pattern := range *filter.Types {
				if matchesGlob(pattern, eventType) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		if filter.NotTypes != nil {
			excluded := false
			for _, pattern := range *filter.NotTypes {
				if matchesGlob(pattern, eventType) {
					excluded = true
					break
				}
			}
			if excluded {
				continue
			}
		}

		filtered = append(filtered, ev)
	}
	return filtered
}

// backfill performs a backfill request over the federation on another
// homeserver in the room.
// See: https://matrix.org/docs/spec/server_server/latest#get-matrix-federation-v1-backfill-roomid
// It also stores the PDUs retrieved from the remote homeserver's response to
// the database.
// Returns with an empty string if the remote homeserver didn't return with any
// event, or if there is no remote homeserver to contact.
// Returns an error if there was an issue with retrieving the list of servers in
// the room or sending the request.
func (r *messagesReq) backfill(roomID string, backwardsExtremities map[string][]string, limit int) ([]*rstypes.HeaderedEvent, error) {
	if r.backfilledRedactedEvents == nil {
		r.backfilledRedactedEvents = make(map[string]*rstypes.HeaderedEvent)
	}
	return backfillEvents(r.ctx, r.rsAPI, r.db, r.cfg.Matrix.ServerName, r.device.UserDomain(), roomID, backwardsExtremities, limit, r.backfilledRedactedEvents)
}

func (r *messagesReq) applyBackfilledRedactions(events []types.StreamEvent) {
	for i := range events {
		if redacted, ok := r.backfilledRedactedEvents[events[i].EventID()]; ok {
			// Keep metadata from the stored event: the backfilled copy only
			// carries a PDU and must not discard visibility or local fields.
			cp := *events[i].HeaderedEvent
			cp.PDU = redacted.PDU
			events[i].HeaderedEvent = &cp
		}
	}
}

// applyBackfilledRedactionsToHeadered swaps in the redacted PDU for backfilled
// events that a backfill redacted, keeping each event's other fields. Events
// are replaced by copies because they may be shared.
func (r *messagesReq) applyBackfilledRedactionsToHeadered(events []*rstypes.HeaderedEvent) {
	for i, ev := range events {
		if ev == nil {
			continue
		}
		if redacted, ok := r.backfilledRedactedEvents[ev.EventID()]; ok {
			cp := *ev
			cp.PDU = redacted.PDU
			events[i] = &cp
		}
	}
}

// backfillEvents asks the roomserver to backfill events over federation and
// stores them as backfilled events, which keeps them out of sync responses.
// It continues independently of ctx cancellation and deadlines. The result contains
// At most limit events are returned in ascending depth order after storing the full batch. The
// limit must be nonnegative. Backfill and event-write errors propagate; backward-extremity
// cleanup failures do not fail the request. Earlier writes may remain when a
// later write fails.
func backfillEvents(
	ctx context.Context, rsAPI api.SyncRoomserverAPI, db storage.Database,
	serverName, virtualHost spec.ServerName,
	roomID string, backwardsExtremities map[string][]string, limit int,
	redactedTargets map[string]*rstypes.HeaderedEvent,
) ([]*rstypes.HeaderedEvent, error) {
	// Finish the backfill even if the client goes away, so the events are stored.
	ctx = context.WithoutCancel(ctx)

	// Backward-extremity rows persist failed cleanup work: if a previous lookup
	// or purge failed, retry it on the next /messages backfill attempt.
	var pendingPrevIDs []string
	for _, prevIDs := range backwardsExtremities {
		pendingPrevIDs = append(pendingPrevIDs, prevIDs...)
	}
	retryBackwardExtremityCleanup(ctx, db, roomID, pendingPrevIDs)

	// A request that every server already answered "no such events" a moment
	// ago would only repeat the whole federation round, so answer from memory.
	cacheKey := terminalBackfillKey(serverName, virtualHost, roomID, backwardsExtremities)
	if defaultTerminalBackfillCache.recentlyFailed(cacheKey) {
		return nil, fmt.Errorf("%w: %w", errBackwardBackfillFetch, &api.BackfillUnavailableError{Err: errBackfillRecentlyFailed})
	}

	var res api.PerformBackfillResponse
	err := rsAPI.PerformBackfill(ctx, &api.PerformBackfillRequest{
		RoomID:               roomID,
		BackwardsExtremities: backwardsExtremities,
		Limit:                limit,
		ServerName:           serverName,
		VirtualHost:          virtualHost,
	}, &res)
	if err != nil {
		wrapped := fmt.Errorf("PerformBackfill failed: %w", err)
		if isTerminalBackfillFailure(wrapped) {
			defaultTerminalBackfillCache.recordFailure(cacheKey)
		}
		return nil, fmt.Errorf("%w: %w", errBackwardBackfillFetch, wrapped)
	}
	if len(res.Events) > 0 {
		defaultTerminalBackfillCache.forget(cacheKey)
	}
	if len(res.ExcludedEvents) > 0 {
		// The events were stored but deliberately left out of the response.
		// Clear their markers so the next page does not request the same
		// unauthorized event forever. This is best-effort: a marker left behind
		// is requested, excluded and purged again by a later backfill.
		// retryBackwardExtremityCleanup cannot do it, as sync never stores these.
		if err = db.PurgeBackwardExtremitiesForEvents(ctx, roomID, res.ExcludedEvents); err != nil {
			util.GetLogger(ctx).WithError(err).Warn("Failed to purge backward extremities of excluded backfill events")
		}
	}
	util.GetLogger(ctx).WithField("new_events", len(res.Events)).Info("Storing new events from backfill")

	// TODO: we should only be inserting events into the database from the roomserver's JetStream output stream.
	// Currently, this can race with live events for the room and cause problems. It's also just a bit unclear
	// when you have multiple entry points to write events.

	// we have to order these by depth, starting with the lowest because otherwise the topology tokens
	// will skip over events that have the same depth but different stream positions due to the query which is:
	//  - anything less than the depth OR
	//  - anything with the same depth and a lower stream position.
	sort.Sort(eventsByDepth(res.Events))

	// Store the events in the database, while marking them as unfit to show
	// up in responses to sync requests.
	if res.HistoryVisibility == "" {
		res.HistoryVisibility = gomatrixserverlib.HistoryVisibilityShared
	}
	events := res.Events
	for i := range events {
		if events[i].Redacted() {
			if err = db.UpdateEventJSON(ctx, events[i].EventID(), events[i]); err != nil {
				return nil, err
			}
		}
		// The roomserver reports the visibility in force before each event.
		// Fall back to the batch value when it could not be determined.
		if events[i].Visibility == "" {
			events[i].Visibility = res.HistoryVisibility
		}
		// Best effort, as for events from the roomserver output stream.
		internal.SetHistoricalPrevState(ctx, rsAPI, events[i])
		_, err = db.WriteEvent(
			ctx,
			events[i],
			[]*rstypes.HeaderedEvent{},
			[]string{},
			[]string{},
			nil, true,
			events[i].Visibility,
		)
		if err != nil {
			return nil, err
		}
	}
	// A backfilled redaction can target an event already present in the sync
	// timeline but absent from this response batch. Persist that redacted copy
	// and remove relation rows just as the live redaction output path does.
	for eventID, redacted := range res.RedactedEvents {
		if redacted == nil {
			continue
		}
		if err = db.UpdateEventJSON(ctx, eventID, redacted); err != nil {
			return nil, err
		}
		if err = db.RedactRelations(ctx, roomID, eventID); err != nil {
			return nil, err
		}
		if redactedTargets != nil {
			redactedTargets[eventID] = redacted
		}
	}

	// WriteEvent adds a backward extremity for every prev event it could not
	// find, but it cannot remove extremities belonging to other events which
	// cited those prev events as missing. Now that the whole batch is stored,
	// those extremities are stale: the /messages branch filter would hide the
	// events we just backfilled. Drop markers for every prev event we now know.
	prevEventIDs := make(map[string]struct{})
	for _, ev := range events {
		for _, prevID := range ev.PrevEventIDs() {
			prevEventIDs[prevID] = struct{}{}
		}
	}
	if len(prevEventIDs) > 0 {
		ids := make([]string, 0, len(prevEventIDs))
		for eventID := range prevEventIDs {
			ids = append(ids, eventID)
		}
		retryBackwardExtremityCleanup(ctx, db, roomID, ids)
	}

	// we may have got more than the requested limit so resize now
	if len(events) > limit {
		// last `limit` events
		events = events[len(events)-limit:]
	}

	return events, nil
}

// retryBackwardExtremityCleanup removes markers for candidate events that are
// now stored, in an independent write transaction. Empty candidates do nothing. Lookup or purge
// failures are not returned; the markers themselves persist failed work for a
// later backfill.
func retryBackwardExtremityCleanup(ctx context.Context, db storage.Database, roomID string, candidateIDs []string) {
	if len(candidateIDs) == 0 {
		return
	}
	candidateIDs = util.UniqueStrings(candidateIDs)
	// Read on a fresh view so events just written by the backfill are visible.
	stored, err := db.Events(ctx, candidateIDs)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Warn("Failed to look up events for backward-extremity cleanup")
		return
	}
	storedIDs := make([]string, 0, len(stored))
	for _, ev := range stored {
		storedIDs = append(storedIDs, ev.EventID())
	}
	util.GetLogger(ctx).WithFields(logrus.Fields{
		"room_id":    roomID,
		"candidates": candidateIDs,
		"stored":     storedIDs,
	}).Debug("retryBackwardExtremityCleanup")
	if len(storedIDs) == 0 {
		return
	}
	err = db.PurgeBackwardExtremitiesForEvents(ctx, roomID, storedIDs)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Warn("Failed to purge stale backward extremities")
	}
}
