package streams

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/internal"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// The max number of per-room goroutines to have running.
// Too high and this will consume lots of CPU, too low and complete
// sync responses will take longer to process.
const PDU_STREAM_WORKERS = 256

// The maximum number of tasks that can be queued in total before
// backpressure will build up and the rests will start to block.
const PDU_STREAM_QUEUESIZE = PDU_STREAM_WORKERS * 8

type PDUStreamProvider struct {
	DefaultStreamProvider

	// userID+deviceID -> lazy loading cache
	lazyLoadCache caching.LazyLoadCache
	rsAPI         roomserverAPI.SyncRoomserverAPI
	notifier      *notifier.Notifier
}

func (p *PDUStreamProvider) Setup(
	ctx context.Context, snapshot storage.DatabaseTransaction,
) {
	p.DefaultStreamProvider.Setup(ctx, snapshot)

	p.latestMutex.Lock()
	defer p.latestMutex.Unlock()

	id, err := snapshot.MaxStreamPositionForPDUs(ctx)
	if err != nil {
		panic(err)
	}
	p.latest = id
}

//nolint:gocyclo
func (p *PDUStreamProvider) CompleteSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
) types.StreamPosition {
	from := types.StreamPosition(0)
	// Use the high-water mark visible to this database snapshot. The in-memory
	// provider advances after the consumer commits, so it can lag behind
	// committed events, or move ahead of this snapshot and put next_batch past
	// events this response could not read.
	to, err := snapshot.MaxStreamPositionForPDUs(ctx)
	if err != nil {
		req.Log.WithError(err).Error("snapshot.MaxStreamPositionForPDUs failed")
		return from
	}

	// Get the current sync position which we will base the sync response on.
	// For complete syncs, we want to start at the most recent events and work
	// backwards, so that we show the most recent events in the room.
	r := types.Range{
		From:      to,
		To:        0,
		Backwards: true,
	}

	// Extract room state and recent events for all rooms the user is joined to.
	joinedRoomIDs, err := snapshot.RoomIDsWithMembership(ctx, req.Device.UserID, spec.Join)
	if err != nil {
		req.Log.WithError(err).Error("p.DB.RoomIDsWithMembership failed")
		return from
	}

	stateFilter := req.Filter.Room.State
	eventFilter := req.Filter.Room.Timeline

	// MSC3706: Filter out partial state rooms for non-lazy syncs
	// Partial state rooms may have incomplete state which can cause issues for clients
	// expecting full room state. Lazy-load syncs can include partial state rooms.
	if !stateFilter.LazyLoadMembers {
		partialStateRoomIDs, partialErr := p.rsAPI.GetPartialStateRoomIDs(ctx)
		if partialErr != nil {
			req.Log.WithError(partialErr).Warn("Failed to get partial state rooms")
		} else if len(partialStateRoomIDs) > 0 {
			partialStateRooms := make(map[string]bool, len(partialStateRoomIDs))
			for _, roomID := range partialStateRoomIDs {
				partialStateRooms[roomID] = true
			}
			filteredRoomIDs := make([]string, 0, len(joinedRoomIDs))
			for _, roomID := range joinedRoomIDs {
				if !partialStateRooms[roomID] {
					filteredRoomIDs = append(filteredRoomIDs, roomID)
				} else {
					req.Log.WithField("room_id", roomID).Debug("Excluding partial state room from non-lazy sync")
				}
			}
			joinedRoomIDs = filteredRoomIDs
		}
	}

	if err = p.addIgnoredUsersToFilter(ctx, snapshot, req, &eventFilter); err != nil {
		req.Log.WithError(err).Error("unable to update event filter with ignored users")
	}
	bundler := p.newSyncBundler(snapshot, req)

	eventFormat := synctypes.FormatSync
	if req.Filter.EventFormat == synctypes.EventFormatFederation {
		eventFormat = synctypes.FormatSyncFederation
	}

	recentEvents, err := topologicalRecentEvents(ctx, snapshot, joinedRoomIDs, to, &eventFilter)
	if err != nil {
		if abandonsSync(err) {
			logAbandoned(req, err, "", "complete")
		} else {
			req.Log.WithError(err).Error("topologicalRecentEvents failed")
		}
		return from
	}
	// Build up a /sync response. Add joined rooms.
	for _, roomID := range joinedRoomIDs {
		// There is no point in building responses for the remaining rooms if
		// the client has already gone away.
		if ctxErr := req.Context.Err(); ctxErr != nil {
			req.Log.WithError(ctxErr).Debugln("Abandoning complete sync, the client went away")
			return from
		}
		events := recentEvents[roomID]
		// Invalidate the lazyLoadCache, otherwise we end up with missing displaynames/avatars
		// TODO: This might be inefficient, when joined to many and/or large rooms.
		joinedUsers := p.notifier.JoinedUsers(roomID)
		for _, sharedUser := range joinedUsers {
			p.lazyLoadCache.InvalidateLazyLoadedUser(req.Device, roomID, sharedUser)
		}

		// get the join response for each room
		jr, jerr := p.getJoinResponseForCompleteSync(
			ctx, snapshot, roomID, &stateFilter, req.WantFullState, req.UseStateAfter(), req.Device, false,
			events.Events, events.Limited, events.PrevBatchAnchor, eventFormat, to, bundler,
		)
		if jerr != nil {
			if req.Context.Err() != nil || abandonsSync(jerr) {
				logAbandoned(req, jerr, roomID, "complete")
				return from
			}
			req.Log.WithError(jerr).Error("p.getJoinResponseForCompleteSync failed")
			return from
		}
		req.Response.Rooms.Join[roomID] = jr
		req.Rooms[roomID] = spec.Join
	}

	// Rooms left or banned from after the request arrived are always reported:
	// the snapshot postdates the request, and next_batch moves past the leave,
	// so no later sync would report it.
	leftAfter := req.ArrivedAtPDUPosition
	if req.Filter.Room.IncludeLeave {
		leftAfter = 0
	}
	if req.Filter.Room.IncludeLeave || to > leftAfter {
		if err = p.addLeftRoomsToCompleteSync(ctx, snapshot, req, to, leftAfter, &eventFilter, &stateFilter, bundler); err != nil {
			if req.Context.Err() != nil || abandonsSync(err) {
				logAbandoned(req, err, "", "complete")
				return from
			}
			// Do not report to as covered: a leave the scan missed would
			// never be reported by a later sync.
			req.Log.WithError(err).Error("p.addLeftRoomsToCompleteSync failed")
			return from
		}
	}

	// Add peeked rooms.
	peeks, err := snapshot.PeeksInRange(ctx, req.Device.UserID, req.Device.ID, r)
	if err != nil {
		req.Log.WithError(err).Error("p.DB.PeeksInRange failed")
		return from
	}
	if len(peeks) > 0 {
		peekRooms := make([]string, 0, len(peeks))
		for _, peek := range peeks {
			if !peek.Deleted {
				peekRooms = append(peekRooms, peek.RoomID)
			}
		}

		recentEvents, err = topologicalRecentEvents(ctx, snapshot, peekRooms, to, &eventFilter)
		if err != nil {
			if abandonsSync(err) {
				logAbandoned(req, err, "", "complete")
			} else {
				req.Log.WithError(err).Error("topologicalRecentEvents failed")
			}
			return from
		}

		for _, roomID := range peekRooms {
			var jr *types.JoinResponse
			events := recentEvents[roomID]
			jr, err = p.getJoinResponseForCompleteSync(
				ctx, snapshot, roomID, &stateFilter, req.WantFullState, req.UseStateAfter(), req.Device, true,
				events.Events, events.Limited, events.PrevBatchAnchor, eventFormat, to, bundler,
			)
			if err != nil {
				if req.Context.Err() != nil || abandonsSync(err) {
					logAbandoned(req, err, roomID, "complete")
					return from
				}
				req.Log.WithError(err).Error("p.getJoinResponseForCompleteSync failed")
				return from
			}
			req.Response.Rooms.Peek[roomID] = jr
		}
	}

	return to
}

// addLeftRoomsToCompleteSync adds the rooms the user has left or been banned
// from to the leave section of a complete sync, as asked for by the
// include_leave filter. Each carries the timeline and state up to the leave.
func (p *PDUStreamProvider) addLeftRoomsToCompleteSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
	to types.StreamPosition,
	leftAfter types.StreamPosition,
	eventFilter *synctypes.RoomEventFilter,
	stateFilter *synctypes.StateFilter,
	bundler *syncBundler,
) error {
	memberTypes := []string{spec.MRoomMember}
	leaveFilter := &synctypes.StateFilter{Types: &memberTypes}
	deltas, joinedRoomIDs, err := snapshot.GetStateDeltas(
		ctx, req.Device, types.Range{From: leftAfter, To: to}, req.Device.UserID, leaveFilter, p.rsAPI,
	)
	if err != nil {
		return fmt.Errorf("snapshot.GetStateDeltas: %w", err)
	}
	joined := make(map[string]struct{}, len(joinedRoomIDs)+len(req.Rooms))
	for _, roomID := range joinedRoomIDs {
		joined[roomID] = struct{}{}
	}
	// A range that starts after the request arrived does not see every join.
	for roomID, membership := range req.Rooms {
		if membership == spec.Join {
			joined[roomID] = struct{}{}
		}
	}
	userID, err := spec.NewUserID(req.Device.UserID, true)
	if err != nil {
		return fmt.Errorf("spec.NewUserID: %w", err)
	}

	for _, delta := range deltas {
		if delta.Membership != spec.Leave && delta.Membership != spec.Ban {
			continue
		}
		if _, ok := joined[delta.RoomID]; ok {
			continue
		}
		if delta.MembershipPos <= leftAfter {
			continue
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		// A room the user chose to forget no longer shows up.
		var membership roomserverAPI.QueryMembershipForUserResponse
		if err = p.rsAPI.QueryMembershipForUser(ctx, &roomserverAPI.QueryMembershipForUserRequest{
			RoomID: delta.RoomID,
			UserID: *userID,
		}, &membership); err != nil {
			return fmt.Errorf("rsAPI.QueryMembershipForUser(%s): %w", delta.RoomID, err)
		}
		if membership.IsRoomForgotten {
			continue
		}
		// Look back from the leave, as for a room that was newly joined.
		r := types.Range{From: delta.MembershipPos, To: 0, Backwards: true}
		recent, recentErr := snapshot.RecentEvents(ctx, []string{delta.RoomID}, r, eventFilter, true, true)
		if recentErr != nil && !errors.Is(recentErr, sql.ErrNoRows) {
			return fmt.Errorf("snapshot.RecentEvents: %w", recentErr)
		}
		// The delta holds what changed in the whole room up to now.
		delta.StateEvents, err = snapshot.RoomStateDelta(
			ctx, req.Device, delta.RoomID, types.Range{From: 0, To: delta.MembershipPos}, stateFilter, p.rsAPI,
		)
		if err != nil {
			return fmt.Errorf("snapshot.RoomStateDelta: %w", err)
		}
		if _, err = p.addRoomDeltaToResponse(ctx, snapshot, req.Device, r, delta, eventFilter, stateFilter, req, recent, bundler); err != nil {
			return fmt.Errorf("addRoomDeltaToResponse(%s): %w", delta.RoomID, err)
		}
	}
	return nil
}

//nolint:gocyclo
func (p *PDUStreamProvider) IncrementalSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
	from, to types.StreamPosition,
) (newPos types.StreamPosition) {
	// The sync consumer commits an event before advancing the notifier. A sync
	// request can therefore open a snapshot that sees a PDU the notifier has
	// not announced yet. Read through the snapshot's committed high-water mark
	// so this response and its token include the same events.
	//
	// That token can then be ahead of the notifier on the next request, as
	// backfill stores events without announcing them. Reading up to the
	// high-water mark again keeps the token from moving backwards. If even that
	// is behind the token, the position was lost, for example in a failover, and
	// the sync goes back to the notifier's position.
	if committed, err := snapshot.MaxStreamPositionForPDUs(ctx); err != nil {
		req.Log.WithError(err).Error("snapshot.MaxStreamPositionForPDUs failed")
		return from
	} else if committed > to && committed >= from {
		to = committed
	}

	r := types.Range{
		From:      from,
		To:        to,
		Backwards: from > to,
	}

	var err error
	var stateDeltas []types.StateDelta
	var syncJoinedRooms []string

	stateFilter := req.Filter.Room.State
	eventFilter := req.Filter.Room.Timeline

	if req.WantFullState {
		if stateDeltas, syncJoinedRooms, err = snapshot.GetStateDeltasForFullStateSync(ctx, req.Device, r, req.Device.UserID, &stateFilter, p.rsAPI); err != nil {
			req.Log.WithError(err).Error("p.DB.GetStateDeltasForFullStateSync failed")
			return from
		}
	} else {
		if stateDeltas, syncJoinedRooms, err = snapshot.GetStateDeltas(ctx, req.Device, r, req.Device.UserID, &stateFilter, p.rsAPI); err != nil {
			req.Log.WithError(err).Error("p.DB.GetStateDeltas failed")
			return from
		}
	}

	// MSC3706: a client that does not lazy load members was not sent a room while it
	// had partial state. Once the resync finishes, send it as a newly joined room.
	if !stateFilter.LazyLoadMembers && !r.Backwards {
		if stateDeltas, syncJoinedRooms, err = p.addUnPartialStatedRooms(ctx, snapshot, req, r, &stateFilter, stateDeltas, syncJoinedRooms); err != nil {
			// Stay at from: a position past the marker would tell the client it has
			// seen a room it was never sent.
			logAbandoned(req, err, "", "incremental")
			return from
		}
	}

	// MSC3706: Filter out partial state rooms for non-lazy syncs
	if !stateFilter.LazyLoadMembers && len(stateDeltas) > 0 {
		partialStateRoomIDs, partialErr := p.rsAPI.GetPartialStateRoomIDs(ctx)
		if partialErr != nil {
			req.Log.WithError(partialErr).Warn("Failed to get partial state rooms")
		} else if len(partialStateRoomIDs) > 0 {
			partialStateRooms := make(map[string]bool, len(partialStateRoomIDs))
			for _, roomID := range partialStateRoomIDs {
				partialStateRooms[roomID] = true
			}
			filteredDeltas := make([]types.StateDelta, 0, len(stateDeltas))
			filteredJoinedRooms := make([]string, 0, len(syncJoinedRooms))
			for _, delta := range stateDeltas {
				// A leave or ban only needs the user's own membership, not the full
				// state, so deliver it. The server that removed the user may refuse
				// to serve the state, which would leave the resync, and the client's
				// only notice of the removal, outstanding indefinitely.
				leaving := delta.Membership == spec.Leave || delta.Membership == spec.Ban
				if !partialStateRooms[delta.RoomID] || leaving {
					filteredDeltas = append(filteredDeltas, delta)
				} else {
					req.Log.WithField("room_id", delta.RoomID).Debug("Excluding partial state room from non-lazy incremental sync")
				}
			}
			for _, roomID := range syncJoinedRooms {
				if !partialStateRooms[roomID] {
					filteredJoinedRooms = append(filteredJoinedRooms, roomID)
				}
			}
			stateDeltas = filteredDeltas
			syncJoinedRooms = filteredJoinedRooms
		}
	}

	for _, roomID := range syncJoinedRooms {
		req.Rooms[roomID] = spec.Join
	}

	if len(stateDeltas) == 0 {
		return to
	}

	if err = p.addIgnoredUsersToFilter(ctx, snapshot, req, &eventFilter); err != nil {
		req.Log.WithError(err).Error("unable to update event filter with ignored users")
	}
	bundler := p.newSyncBundler(snapshot, req)

	dbEvents, err := p.getRecentEvents(ctx, stateDeltas, r, eventFilter, snapshot)
	if err != nil {
		req.Log.WithError(err).Error("unable to get recent events")
		return r.From
	}

	newPos = from
	for _, delta := range stateDeltas {
		// There is no point in building deltas for the remaining rooms if the
		// client has already gone away.
		if ctxErr := req.Context.Err(); ctxErr != nil {
			req.Log.WithError(ctxErr).Debugln("Abandoning incremental sync, the client went away")
			return newPos
		}
		newRange := r
		// If this room was joined in this sync, try to fetch
		// as much timeline events as allowed by the filter.
		if delta.NewlyJoined {
			// Reverse the range, so we get the most recent first.
			// This will be limited by the eventFilter.
			newRange = types.Range{
				From:      r.To,
				To:        0,
				Backwards: true,
			}
		}
		var pos types.StreamPosition
		if pos, err = p.addRoomDeltaToResponse(ctx, snapshot, req.Device, newRange, delta, &eventFilter, &stateFilter, req, dbEvents, bundler); err != nil {
			if req.Context.Err() != nil || abandonsSync(err) {
				// Stay at from: a position past this room's events would
				// tell the client it has seen events it was never sent.
				logAbandoned(req, err, delta.RoomID, "incremental")
				return from
			}
			req.Log.WithError(err).WithField("room_id", delta.RoomID).Error("d.addRoomDeltaToResponse failed")
			continue
		}
		// Reset the position, as it is only for the special case of newly joined rooms
		if delta.NewlyJoined {
			pos = newRange.From
			if req.NewlyJoinedRooms != nil {
				req.NewlyJoinedRooms[delta.RoomID] = struct{}{}
			}
		}
		switch {
		case r.Backwards && pos < newPos:
			fallthrough
		case !r.Backwards && pos > newPos:
			newPos = pos
		}
	}

	return newPos
}

// addUnPartialStatedRooms adds a delta with the whole current state for each room
// whose partial state resync finished in the range, replacing any delta the range
// already holds for it, unless the user has left or been banned since. The resync changes no state of its own, so a client whose
// token is already past its join would otherwise never be sent the room.
func (p *PDUStreamProvider) addUnPartialStatedRooms(
	ctx context.Context, snapshot storage.DatabaseTransaction, req *types.SyncRequest, r types.Range,
	stateFilter *synctypes.StateFilter, stateDeltas []types.StateDelta, syncJoinedRooms []string,
) ([]types.StateDelta, []string, error) {
	roomIDs, err := snapshot.UnPartialStatedRoomsInRange(ctx, req.Device.UserID, r)
	if err != nil {
		if abandonsSync(err) {
			return stateDeltas, syncJoinedRooms, fmt.Errorf("snapshot.UnPartialStatedRoomsInRange: %w", err)
		}
		req.Log.WithError(err).Warn("Failed to get un-partial-stated rooms")
		return stateDeltas, syncJoinedRooms, nil
	}

	// A partial-state rejoin can finish before the join event reaches sync. The
	// sync between the two advances its token past the marker, so the marker is no
	// longer in the next range even though the room was never sent. Recover such a
	// marker when this range contains the join. A marker without a join in this
	// range is left alone, so the room is not sent again on every later sync.
	joinedInRange := make(map[string]bool)
	for _, delta := range stateDeltas {
		if delta.Membership == spec.Join && delta.NewlyJoined {
			joinedInRange[delta.RoomID] = true
		}
	}
	haveMarker := make(map[string]bool, len(roomIDs))
	for _, roomID := range roomIDs {
		haveMarker[roomID] = true
	}
	recover := false
	for roomID := range joinedInRange {
		if !haveMarker[roomID] {
			recover = true
			break
		}
	}
	if recover {
		earlier, earlierErr := snapshot.UnPartialStatedRoomsInRange(ctx, req.Device.UserID, types.Range{From: 0, To: r.From})
		if earlierErr != nil {
			if abandonsSync(earlierErr) {
				return stateDeltas, syncJoinedRooms, fmt.Errorf("snapshot.UnPartialStatedRoomsInRange: %w", earlierErr)
			}
			req.Log.WithError(earlierErr).Warn("Failed to get un-partial-stated rooms before the sync token")
		} else {
			for _, roomID := range earlier {
				if joinedInRange[roomID] && !haveMarker[roomID] {
					roomIDs = append(roomIDs, roomID)
					haveMarker[roomID] = true
				}
			}
		}
	}
	if len(roomIDs) == 0 {
		return stateDeltas, syncJoinedRooms, nil
	}
	// Only rooms the user is still joined to are sent in full; a leave or ban
	// delta stays as it is, so the client is not shown state from after its access ended.
	left := make(map[string]bool)
	for _, delta := range stateDeltas {
		if delta.Membership != spec.Join {
			left[delta.RoomID] = true
		}
	}
	joinedIDs := make([]string, 0, len(roomIDs))
	for _, roomID := range roomIDs {
		if left[roomID] {
			continue
		}
		// Use the current membership, not the one at the end of the range: the
		// marker can precede the join event, so the range may still end in leave
		// even though the user has since joined.
		membership, _, memErr := snapshot.SelectMembershipForUser(ctx, roomID, req.Device.UserID, math.MaxInt64)
		if memErr != nil {
			if abandonsSync(memErr) {
				return stateDeltas, syncJoinedRooms, fmt.Errorf("snapshot.SelectMembershipForUser: %w", memErr)
			}
			continue
		}
		if membership == spec.Join {
			joinedIDs = append(joinedIDs, roomID)
		}
	}
	if len(joinedIDs) == 0 {
		return stateDeltas, syncJoinedRooms, nil
	}
	fullDeltas, err := snapshot.FullStateDeltas(ctx, req.Device, joinedIDs, stateFilter, p.rsAPI)
	if err != nil {
		if abandonsSync(err) {
			return stateDeltas, syncJoinedRooms, fmt.Errorf("snapshot.FullStateDeltas: %w", err)
		}
		req.Log.WithError(err).Warn("Failed to get the state of un-partial-stated rooms")
		return stateDeltas, syncJoinedRooms, nil
	}

	replaced := make(map[string]bool, len(fullDeltas))
	for _, delta := range fullDeltas {
		replaced[delta.RoomID] = true
	}
	merged := make([]types.StateDelta, 0, len(stateDeltas)+len(fullDeltas))
	for _, delta := range stateDeltas {
		if !replaced[delta.RoomID] {
			merged = append(merged, delta)
		}
	}
	merged = append(merged, fullDeltas...)

	joined := make(map[string]bool, len(syncJoinedRooms))
	for _, roomID := range syncJoinedRooms {
		joined[roomID] = true
	}
	for roomID := range replaced {
		if !joined[roomID] {
			syncJoinedRooms = append(syncJoinedRooms, roomID)
		}
	}
	return merged, syncJoinedRooms, nil
}

func (p *PDUStreamProvider) getRecentEvents(ctx context.Context, stateDeltas []types.StateDelta, r types.Range, eventFilter synctypes.RoomEventFilter, snapshot storage.DatabaseTransaction) (map[string]types.RecentEvents, error) {
	var roomIDs []string
	var newlyJoinedRoomIDs []string
	var leftDeltas []types.StateDelta
	for _, delta := range stateDeltas {
		switch {
		case delta.NewlyJoined:
			newlyJoinedRoomIDs = append(newlyJoinedRoomIDs, delta.RoomID)
		case leftWithinRange(delta, r):
			leftDeltas = append(leftDeltas, delta)
		default:
			roomIDs = append(roomIDs, delta.RoomID)
		}
	}
	dbEvents := make(map[string]types.RecentEvents)
	// A user who left a room must not see what happened in it afterwards, so
	// its timeline ends at the leave rather than at the end of the range.
	for _, delta := range leftDeltas {
		events, err := snapshot.RecentEvents(
			ctx, []string{delta.RoomID},
			types.Range{From: r.From, To: delta.MembershipPos},
			&eventFilter, true, true,
		)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		for k, v := range events {
			dbEvents[k] = v
		}
	}
	if len(roomIDs) > 0 {
		events, err := snapshot.RecentEvents(
			ctx, roomIDs, r,
			&eventFilter, true, true,
		)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		for k, v := range events {
			dbEvents[k] = v
		}
	}
	if len(newlyJoinedRoomIDs) > 0 {
		// For rooms that were joined in this sync, try to fetch
		// as much timeline events as allowed by the filter.

		filter := eventFilter
		// If we're going backwards, grep at least X events, this is mostly to satisfy Sytest
		if eventFilter.Limit < recentEventBackwardsLimit {
			filter.Limit = recentEventBackwardsLimit // TODO: Figure out a better way
			diff := r.From - r.To
			if diff > 0 && diff < recentEventBackwardsLimit {
				filter.Limit = int(diff)
			}
		}

		events, err := snapshot.RecentEvents(
			ctx, newlyJoinedRoomIDs, types.Range{
				From:      r.To,
				To:        0,
				Backwards: true,
			},
			&filter, true, true,
		)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		for k, v := range events {
			dbEvents[k] = v
		}
	}

	return dbEvents, nil
}

// leftWithinRange reports whether delta is for a room the user left or was
// banned from partway through the forwards range r, so that the range holds
// events from after the user's membership ended.
func leftWithinRange(delta types.StateDelta, r types.Range) bool {
	return !r.Backwards &&
		(delta.Membership == spec.Leave || delta.Membership == spec.Ban) &&
		delta.MembershipPos > r.From && delta.MembershipPos < r.To
}

// Limit the recent events to X when going backwards.
const recentEventBackwardsLimit = 100

//nolint:gocyclo
func (p *PDUStreamProvider) addRoomDeltaToResponse(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	device *userapi.Device,
	r types.Range,
	delta types.StateDelta,
	eventFilter *synctypes.RoomEventFilter,
	stateFilter *synctypes.StateFilter,
	req *types.SyncRequest,
	dbEvents map[string]types.RecentEvents,
	bundler *syncBundler,
) (types.StreamPosition, error) {
	var err error
	recentStreamEvents := dbEvents[delta.RoomID].Events
	limited := dbEvents[delta.RoomID].Limited
	checkUnPartialStated := func() (bool, error) {
		unPartialStatedRooms, unPartialErr := snapshot.UnPartialStatedRoomsInRange(ctx, device.UserID, r)
		if unPartialErr != nil {
			if abandonsSync(unPartialErr) {
				return false, fmt.Errorf("snapshot.UnPartialStatedRoomsInRange: %w", unPartialErr)
			}
			logrus.WithError(unPartialErr).WithField("room_id", delta.RoomID).Warn("failed to get un-partial-stated rooms")
			return false, nil
		}
		for _, roomID := range unPartialStatedRooms {
			if roomID == delta.RoomID {
				logrus.WithFields(logrus.Fields{
					"room_id": delta.RoomID,
					"user_id": device.UserID,
				}).Debug("Room became un-partial-stated, forcing summary update")
				return true, nil
			}
		}
		return false, nil
	}

	// Incremental timelines are in the order events arrived, which the storage
	// layer returns as ascending stream position. Rooms shown as a historical
	// section (a complete sync or a newly joined room) are ordered by the room
	// DAG instead, as /messages is: an event received late but deep
	// in the past belongs in history, not at the end of the timeline.
	var recentEvents []*rstypes.HeaderedEvent
	if r.Backwards {
		recEvents := gomatrixserverlib.ReverseTopologicalOrdering(
			gomatrixserverlib.ToPDUs(snapshot.StreamEventsToEvents(ctx, device, recentStreamEvents, p.rsAPI)),
			gomatrixserverlib.TopologicalOrderByPrevEvents,
		)
		recentEvents = make([]*rstypes.HeaderedEvent, 0, len(recEvents))
		for i := range recEvents {
			he, ok := recEvents[i].(*rstypes.HeaderedEvent)
			if !ok {
				continue
			}
			recentEvents = append(recentEvents, he)
		}
	} else {
		recentEvents = snapshot.StreamEventsToEvents(ctx, device, recentStreamEvents, p.rsAPI)
	}

	// A resync can finish without adding timeline events. The completion marker
	// still needs to produce a joined-room response so clients learn the room is
	// fully stated and receive its updated summary.
	unPartialStated := false
	if len(recentEvents) == 0 && len(delta.StateEvents) == 0 {
		unPartialStated, err = checkUnPartialStated()
		if err != nil {
			return r.From, err
		}
		if !unPartialStated {
			return r.To, nil
		}
	}

	// A room's state can hold tens of thousands of events, so building its
	// delta takes a while. Stop between the expensive steps once the client
	// has gone away rather than finishing a response nobody will read.
	if err = ctx.Err(); err != nil {
		return r.From, err
	}

	// Work out what the highest stream position is for all of the events in this
	// room that were returned.
	latestPosition := r.To
	if r.Backwards {
		latestPosition = r.From
	}
	updateLatestPosition := func(mostRecentEventID string) {
		var pos types.StreamPosition
		if _, pos, err = snapshot.PositionInTopology(ctx, mostRecentEventID); err == nil {
			switch {
			case r.Backwards && pos < latestPosition:
				fallthrough
			case !r.Backwards && pos > latestPosition:
				latestPosition = pos
			}
		}
	}

	// The state of a room the user left is the state at their leave (also what
	// MSC4222 calls the state after the timeline), without the changes the
	// rest of the range holds.
	if (delta.Membership == spec.Leave || delta.Membership == spec.Ban) &&
		delta.MembershipPos > r.Low() && delta.MembershipPos < r.High() {
		delta.StateEvents, err = snapshot.RoomStateDelta(
			ctx, device, delta.RoomID, types.Range{From: r.Low(), To: delta.MembershipPos}, stateFilter, p.rsAPI,
		)
		if err != nil {
			return r.From, fmt.Errorf("snapshot.RoomStateDelta: %w", err)
		}
	}

	if stateFilter.LazyLoadMembers {
		// A client using state_after (MSC4222) does not apply the memberships
		// in the timeline, so keep every membership change of the delta, as
		// for a gappy sync.
		delta.StateEvents, err = p.lazyLoadMembers(
			ctx, snapshot, delta.RoomID, true, limited || req.UseStateAfter(), stateFilter,
			device, recentEvents, delta.StateEvents,
			req.Since.PDUPosition, latestPosition,
		)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return r.From, fmt.Errorf("p.lazyLoadMembers: %w", err)
		}
	}

	hasMembershipChange := unPartialStated
	for _, recentEvent := range recentStreamEvents {
		if recentEvent.Type() == spec.MRoomMember && recentEvent.StateKey() != nil {
			if membership, _ := recentEvent.Membership(); membership == spec.Join {
				req.MembershipChanges[*recentEvent.StateKey()] = struct{}{}
			}
			hasMembershipChange = true
		}
	}
	// A membership can reach the state block without appearing in the timeline,
	// for example with lazy loading or when the state block carries a full
	// snapshot. Refresh the summary for those too, but keep this separate from
	// timeline-activity tracking above.
	hasStateMembershipChange := false
	for _, stateEvent := range delta.StateEvents {
		if stateEvent.Type() == spec.MRoomMember && stateEvent.StateKey() != nil {
			hasStateMembershipChange = true
			break
		}
	}

	// MSC3706: Check if this room became un-partial-stated (completed partial state resync)
	// in the sync range. If so, we need to send the room summary with updated member counts.
	// This is similar to Synapse's forced_newly_joined_room_ids mechanism.
	if !hasMembershipChange {
		unPartialStated, checkErr := checkUnPartialStated()
		if checkErr != nil {
			return r.From, checkErr
		}
		if unPartialStated {
			hasMembershipChange = true
		}
	}

	if err = ctx.Err(); err != nil {
		return r.From, err
	}

	// Applies the history visibility rules
	var gapEnd *rstypes.HeaderedEvent
	events, err := internal.ApplyTimelineHistoryVisibilityFilter(ctx, snapshot, p.rsAPI, delta.RoomID, device.UserID, recentEvents, internal.SyncEndpoint)
	if err != nil {
		// Any failure other than the membership lookup's own cap leaves the
		// timeline incomplete: events whose membership could not be resolved
		// are omitted, so advancing would never deliver them. Stay at the old
		// position and let the next sync retry.
		if ctx.Err() != nil || !errors.Is(err, internal.ErrMembershipLookupTimeout) {
			return r.From, fmt.Errorf("internal.ApplyTimelineHistoryVisibilityFilter: %w", err)
		}
		// The membership cap's DeadlineExceeded is our own bound, not the
		// client leaving and not a database failover. Holding the position
		// would wedge a client behind a saturated pool, so advance, but make
		// the withheld events a recoverable gap. Deliver only the events after
		// the last withheld one and mark the timeline limited; prev_batch then
		// reaches the last withheld event (and everything older), so /messages
		// can fetch the gap and the events before it.
		logrus.WithError(err).WithField("room_id", delta.RoomID).Error("unable to apply history visibility filter")
		visibleIDs := make(map[string]struct{}, len(events))
		for _, ev := range events {
			visibleIDs[ev.EventID()] = struct{}{}
		}
		lastWithheld := -1
		for i, ev := range recentEvents {
			if _, ok := visibleIDs[ev.EventID()]; !ok {
				lastWithheld = i
			}
		}
		if lastWithheld >= 0 {
			gapEnd = recentEvents[lastWithheld]
			tail := make(map[string]struct{}, len(recentEvents)-lastWithheld)
			for _, ev := range recentEvents[lastWithheld+1:] {
				tail[ev.EventID()] = struct{}{}
			}
			kept := make([]*rstypes.HeaderedEvent, 0, len(tail))
			for _, ev := range events {
				if _, ok := tail[ev.EventID()]; ok {
					kept = append(kept, ev)
				}
			}
			events = kept
			limited = true
		}
	}

	bwExtrems, bwErr := snapshot.BackwardExtremitiesForRoom(ctx, delta.RoomID)
	if bwErr != nil {
		logrus.WithError(bwErr).WithField("room_id", delta.RoomID).Warn("failed to query backward extremities")
	} else if len(bwExtrems) > 0 {
		gapIdx := -1
		for i := len(events) - 1; i >= 0; i-- {
			if _, ok := bwExtrems[events[i].EventID()]; ok {
				gapIdx = i
				break
			}
		}
		if gapIdx >= 0 {
			events = events[gapIdx:]
			limited = true
		}
	}

	if r.Backwards && len(events) > eventFilter.Limit {
		// We're going backwards and the events are ordered chronologically, so take the last `limit` events
		events = events[len(events)-eventFilter.Limit:]
		limited = true
	}

	prevBatch, err := snapshot.GetBackwardTopologyPos(ctx, events)
	if err != nil {
		return r.From, fmt.Errorf("p.DB.GetBackwardTopologyPos: %w", err)
	}
	if gapEnd != nil && len(events) == 0 {
		// Nothing survived the visibility filter after the gap. A normal
		// prev_batch decrements before the oldest delivered event, but there is
		// none; point it at the last withheld event itself so a backward page
		// includes that event rather than starting just after it.
		prevBatch, err = snapshot.EventPositionInTopology(ctx, gapEnd.EventID())
		if err != nil {
			return r.From, fmt.Errorf("p.DB.EventPositionInTopology: %w", err)
		}
	}
	if err = ctx.Err(); err != nil {
		return r.From, err
	}

	eventFormat := synctypes.FormatSync
	if req.Filter.EventFormat == synctypes.EventFormatFederation {
		eventFormat = synctypes.FormatSyncFederation
	}

	// Now that we've filtered the timeline, work out which state events are still
	// left. Anything that appears in the filtered timeline will be removed from the
	// "state" section and kept in "timeline". The state after the timeline
	// (MSC4222) keeps them, as the client does not apply state from the timeline.
	stateEvents := delta.StateEvents
	if !req.UseStateAfter() {
		stateEvents = removeDuplicates(stateEvents, events)
	}
	sEvents := gomatrixserverlib.HeaderedReverseTopologicalOrdering(
		gomatrixserverlib.ToPDUs(stateEvents),
		// sorting by auth events is not stable unless we know the create and historical PL events,
		// which we don't for deltas like this.
		gomatrixserverlib.TopologicalOrderByPrevEvents,
	)
	delta.StateEvents = make([]*rstypes.HeaderedEvent, len(sEvents))
	var skipped int
	for i := range sEvents {
		ev := sEvents[i]
		he, ok := ev.(*rstypes.HeaderedEvent)
		if !ok {
			skipped++
			continue
		}
		delta.StateEvents[i-skipped] = he
	}
	delta.StateEvents = delta.StateEvents[:len(sEvents)-skipped]

	if len(delta.StateEvents) > 0 {
		if last := delta.StateEvents[len(delta.StateEvents)-1]; last != nil {
			updateLatestPosition(last.EventID())
		}
	}
	if len(events) > 0 {
		if last := events[len(events)-1]; last != nil {
			updateLatestPosition(last.EventID())
		}
	}
	// GetStateDeltas includes every currently joined room so membership is
	// correct even when no membership event is in this range. An unchanged
	// joined room still belongs in the response only when a stream produced
	// room data; the other stream providers can add that later if needed.
	if len(events) == 0 && gapEnd == nil && len(delta.StateEvents) == 0 && !hasMembershipChange &&
		!delta.NewlyJoined && !req.WantFullState {
		return latestPosition, nil
	}

	switch delta.Membership {
	case spec.Join:
		jr := types.NewJoinResponse()
		if hasMembershipChange || hasStateMembershipChange {
			jr.Summary, err = snapshot.GetRoomSummary(ctx, delta.RoomID, device.UserID)
			if err != nil {
				if abandonsSync(err) {
					return r.From, fmt.Errorf("snapshot.GetRoomSummary: %w", err)
				}
				logrus.WithError(err).WithField("room_id", delta.RoomID).Warn("failed to get room summary")
			}
		}
		jr.Timeline.PrevBatch = types.PrevBatchToken(prevBatch)
		jr.Timeline.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(events), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
		})
		jr.Timeline.Limited = limited || delta.NewlyJoined
		if err = bundler.bundle(ctx, jr.Timeline, events, eventFormat, r.High()); err != nil {
			return r.From, err
		}
		jr.State.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(delta.StateEvents), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
		})

		req.Response.Rooms.Join[delta.RoomID] = jr

	case spec.Peek:
		jr := types.NewJoinResponse()
		jr.Timeline.PrevBatch = types.PrevBatchToken(prevBatch)
		// TODO: Apply history visibility on peeked rooms
		jr.Timeline.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(recentEvents), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
		})
		jr.Timeline.Limited = limited
		if err = bundler.bundle(ctx, jr.Timeline, recentEvents, eventFormat, r.High()); err != nil {
			return r.From, err
		}
		jr.State.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(delta.StateEvents), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
		})

		// MSC4115: For peeked rooms, user is not joined (membership is "leave")
		if err := synctypes.AnnotateEventsWithMembership(jr.Timeline.Events, "leave", true); err != nil {
			logrus.WithError(err).Warn("Failed to annotate peek timeline events with membership")
		}
		if err := synctypes.AnnotateEventsWithMembership(jr.State.Events, "leave", true); err != nil {
			logrus.WithError(err).Warn("Failed to annotate peek state events with membership")
		}

		req.Response.Rooms.Peek[delta.RoomID] = jr

	case spec.Leave:
		fallthrough // transitions to leave are the same as ban

	case spec.Ban:
		lr := types.NewLeaveResponse()
		lr.Timeline.PrevBatch = types.PrevBatchToken(prevBatch)
		lr.Timeline.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(events), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
		})
		lr.Timeline.Limited = limited
		if err = bundler.bundle(ctx, lr.Timeline, events, eventFormat, r.High()); err != nil {
			return r.From, err
		}
		lr.State.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(delta.StateEvents), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
		})

		req.Response.Rooms.Leave[delta.RoomID] = lr
	}

	return latestPosition, nil
}

// syncBundler adds bundled aggregations to the limited timelines of one sync
// response. Its bundler is built on first use and then shared by all rooms.
type syncBundler struct {
	snapshot storage.DatabaseTransaction
	rsAPI    roomserverAPI.SyncRoomserverAPI
	req      *types.SyncRequest
	bundler  *internal.RelationBundler
}

func (p *PDUStreamProvider) newSyncBundler(snapshot storage.DatabaseTransaction, req *types.SyncRequest) *syncBundler {
	return &syncBundler{snapshot: snapshot, rsAPI: p.rsAPI, req: req}
}

// bundle adds bundled aggregations to a limited timeline, as the spec
// requires. An unlimited timeline already carries every child the client has
// not seen, so the client aggregates those itself, and the timeline is only
// stripped of aggregations that arrived with the events. Children after upTo
// are left for the client to aggregate from a later response.
//
// Bundles are an optimisation for the client, so any failure other than one
// that abandons the sync serves the timeline without them rather than
// dropping the room from the response.
func (s *syncBundler) bundle(
	ctx context.Context, timeline *types.Timeline, events []*rstypes.HeaderedEvent, format synctypes.ClientEventFormat, upTo types.StreamPosition,
) error {
	if !timeline.Limited {
		return internal.StripRelations(timeline.Events)
	}
	err := s.init(ctx)
	if err == nil {
		err = s.bundler.UpTo(upTo).Bundle(ctx, events, timeline.Events, format)
	}
	if err == nil {
		return nil
	}
	if ctx.Err() != nil || abandonsSync(err) {
		return fmt.Errorf("bundling relations: %w", err)
	}
	logrus.WithError(err).WithField("user_id", s.req.Device.UserID).Warn("Failed to bundle relations, serving the timeline without them")
	return internal.StripRelations(timeline.Events)
}

func (s *syncBundler) init(ctx context.Context) error {
	if s.bundler != nil {
		return nil
	}
	userID, err := spec.NewUserID(s.req.Device.UserID, true)
	if err != nil {
		return err
	}
	watermark, err := s.snapshot.MaxStreamPositionForRelations(ctx)
	if err != nil {
		return err
	}
	// The ignored users were loaded into the request along with the timeline filter.
	s.bundler = internal.NewRelationBundlerAt(s.snapshot, s.rsAPI, *userID, &s.req.IgnoredUsers, watermark)
	return nil
}

// topologicalRecentEvents returns the most recent events of each room up to the
// stream position to, chosen and ordered by their position in the room DAG.
// As in Synapse, a complete sync shows a historical section of the timeline,
// as /messages would, rather than the events in the order they arrived: after
// a fork, an event received late but deep in the past belongs in the state,
// not at the end of the timeline. Incremental syncs keep stream order.
//
//nolint:gocyclo
func topologicalRecentEvents(
	ctx context.Context, snapshot storage.DatabaseTransaction, roomIDs []string,
	to types.StreamPosition, eventFilter *synctypes.RoomEventFilter,
) (map[string]types.RecentEvents, error) {
	const maxBatches = 3
	batchFilter := *eventFilter
	batchFilter.Limit = max(eventFilter.Limit*3, 10) //nolint:mnd

	result := make(map[string]types.RecentEvents, len(roomIDs))
	for _, roomID := range roomIDs {
		// Each batch walks back through the DAG and keeps the events that match
		// the filter, newest first, until one more than the limit is found.
		var picked []types.StreamEvent
		exhausted := false
		var cursor types.TopologyToken
		for batch := 0; batch < maxBatches && len(picked) <= eventFilter.Limit; batch++ {
			var matched []types.StreamEvent
			var end types.TopologyToken
			var err error
			if batch == 0 {
				// Backfilled events are excluded from sync, so leave them out
				// before the batch limit rather than after it.
				matched, _, end, err = snapshot.GetEventsBeforeStreamPosition(ctx, to, &types.TopologyToken{}, roomID, &batchFilter, false)
			} else {
				from := cursor
				matched, _, end, err = snapshot.GetEventsInTopologicalRange(ctx, &from, &types.TopologyToken{}, roomID, &batchFilter, true)
			}
			if err != nil {
				return nil, err
			}
			for _, ev := range matched {
				if ev.StreamPosition <= to && !ev.ExcludeFromSync {
					picked = append(picked, ev)
				}
			}
			if end == (types.TopologyToken{}) {
				exhausted = true
				break
			}
			cursor = end
			cursor.Decrement()
		}

		res := types.RecentEvents{}
		if len(picked) > eventFilter.Limit {
			res.Limited = true
			picked = picked[:eventFilter.Limit]
		} else if !exhausted {
			res.Limited = true
		}
		slices.Reverse(picked)
		// A create at the head of the window with excluded (backfilled)
		// events inside the selected topology range is not the start of the
		// room's delivered history.
		// Keeping it would anchor prev_batch at the create, leaving the
		// backfilled events unreachable. Leave the create to state and let
		// backward pagination deliver it at the end of the history.
		if len(picked) > 0 && picked[0].Type() == spec.MRoomCreate && picked[0].StateKeyEquals("") {
			createDepth, createStream, err := snapshot.PositionInTopology(ctx, picked[0].EventID())
			if err != nil {
				return nil, err
			}
			through := types.TopologyToken{Depth: types.StreamPosition(math.MaxInt64), PDUPosition: types.StreamPosition(math.MaxInt64)}
			if len(picked) > 1 {
				through.Depth, through.PDUPosition, err = snapshot.PositionInTopology(ctx, picked[len(picked)-1].EventID())
				if err != nil {
					return nil, err
				}
			}
			createPosition := types.TopologyToken{Depth: createDepth, PDUPosition: createStream}
			lastExcluded, hasExcludedAfterCreate, err := snapshot.LastExcludedEventAfterTopologyPosition(ctx, roomID, createPosition, through)
			if err != nil {
				return nil, err
			}
			if hasExcludedAfterCreate {
				// Leave the create and delivered events up to the hidden gap
				// to state/backward pagination. Otherwise the cursor after the
				// gap would make /messages replay events already in this window.
				selected := picked
				var afterGap []types.StreamEvent
				for _, ev := range selected[1:] {
					// prev_batch is an inclusive stream cursor placed at the
					// hidden event, so backward pagination returns everything at
					// or before that stream position. Retain only events beyond
					// it. Do not also require a later topology position: when
					// stream and topology order differ, an event on an earlier
					// topology branch but persisted after the gap would then be
					// dropped from the timeline and never reachable by
					// pagination.
					if ev.StreamPosition > lastExcluded.PDUPosition {
						afterGap = append(afterGap, ev)
					}
				}
				picked = afterGap
				res.Limited = true
				anchor := lastExcluded
				res.PrevBatchAnchor = &anchor
			}
		}
		res.Events = picked
		result[roomID] = res
	}
	return result, nil
}

func (p *PDUStreamProvider) getJoinResponseForCompleteSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	roomID string,
	stateFilter *synctypes.StateFilter,
	wantFullState, stateAfter bool,
	device *userapi.Device,
	isPeek bool,
	recentStreamEvents []types.StreamEvent,
	limited bool,
	prevBatchAnchor *types.TopologyToken,
	eventFormat synctypes.ClientEventFormat,
	sentAt types.StreamPosition,
	bundler *syncBundler,
) (jr *types.JoinResponse, err error) {
	jr = types.NewJoinResponse()
	// TODO: When filters are added, we may need to call this multiple times to get enough events.
	//       See: https://github.com/matrix-org/synapse/blob/v0.19.3/synapse/handlers/sync.py#L316

	// Work our way through the timeline events and pick out the event IDs
	// of any state events that appear in the timeline. We'll specifically
	// exclude them at the next step, so that we don't get duplicate state
	// events in both `recentStreamEvents` and `stateEvents`. The state after
	// the timeline (MSC4222) is the current state, timeline events included,
	// as the client does not apply state from the timeline.
	var excludingEventIDs []string
	if !wantFullState && !stateAfter {
		excludingEventIDs = make([]string, 0, len(recentStreamEvents))
		for _, event := range recentStreamEvents {
			if event.StateKey() != nil {
				excludingEventIDs = append(excludingEventIDs, event.EventID())
			}
		}
	}

	stateEvents, err := snapshot.CurrentState(ctx, roomID, stateFilter, excludingEventIDs)
	if err != nil {
		return jr, err
	}
	// As for incremental syncs, stop between the expensive steps of a large
	// room once the client has gone away.
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	jr.Summary, err = snapshot.GetRoomSummary(ctx, roomID, device.UserID)
	if err != nil {
		logrus.WithError(err).Warn("failed to get room summary")
	}

	// We don't include a device here as we don't need to send down
	// transaction IDs for complete syncs, but we do it anyway because Sytest demands it for:
	// "Can sync a room with a message with a transaction id" - which does a complete sync to check.
	recentEvents := snapshot.StreamEventsToEvents(ctx, device, recentStreamEvents, p.rsAPI)

	events := recentEvents
	// Only apply history visibility checks if the response is for joined rooms
	if !isPeek {
		events, err = internal.ApplyTimelineHistoryVisibilityFilter(ctx, snapshot, p.rsAPI, roomID, device.UserID, recentEvents, internal.SyncEndpoint)
		if err != nil {
			if ctx.Err() != nil || abandonsSync(err) {
				return nil, fmt.Errorf("internal.ApplyTimelineHistoryVisibilityFilter: %w", err)
			}
			if !errors.Is(err, internal.ErrMembershipLookupTimeout) {
				return nil, fmt.Errorf("internal.ApplyTimelineHistoryVisibilityFilter: %w", err)
			}
			// Keep the visible tail and expose the omitted events through a limited
			// timeline. The stream position can then advance without losing the
			// events whose visibility lookup timed out.
			visibleIDs := make(map[string]struct{}, len(events))
			for _, ev := range events {
				visibleIDs[ev.EventID()] = struct{}{}
			}
			lastWithheld := -1
			for i, ev := range recentEvents {
				if _, ok := visibleIDs[ev.EventID()]; !ok {
					lastWithheld = i
				}
			}
			if lastWithheld >= 0 {
				gapEvent := recentEvents[lastWithheld]
				anchor, anchorErr := snapshot.EventPositionInTopology(ctx, gapEvent.EventID())
				if anchorErr != nil {
					return nil, fmt.Errorf("snapshot.EventPositionInTopology for withheld event: %w", anchorErr)
				}
				prevBatchAnchor = &anchor
				visibleTail := make(map[string]struct{}, len(recentEvents)-lastWithheld-1)
				for _, ev := range recentEvents[lastWithheld+1:] {
					visibleTail[ev.EventID()] = struct{}{}
				}
				kept := make([]*rstypes.HeaderedEvent, 0, len(visibleTail))
				for _, ev := range events {
					if _, ok := visibleTail[ev.EventID()]; ok {
						kept = append(kept, ev)
					}
				}
				// State events removed from the timeline still need to be sent
				// in the state block. Hidden events remain excluded by using the
				// visibility-filtered set as the source of truth.
				keptIDs := make(map[string]struct{}, len(kept))
				for _, ev := range kept {
					keptIDs[ev.EventID()] = struct{}{}
				}
				if !stateAfter {
					currentState, stateErr := snapshot.CurrentState(ctx, roomID, stateFilter, nil)
					if stateErr != nil {
						return nil, stateErr
					}
					stateIDs := make(map[string]struct{}, len(stateEvents))
					for _, ev := range stateEvents {
						stateIDs[ev.EventID()] = struct{}{}
					}
					for _, ev := range currentState {
						if _, visible := visibleIDs[ev.EventID()]; !visible {
							continue
						}
						if _, inTimeline := keptIDs[ev.EventID()]; inTimeline {
							continue
						}
						if _, exists := stateIDs[ev.EventID()]; exists {
							continue
						}
						stateIDs[ev.EventID()] = struct{}{}
						stateEvents = append(stateEvents, ev)
					}
				}
				events = kept
				limited = true
			}
			err = nil
		}
	}
	if !stateAfter {
		stateEvents = removeDuplicates(stateEvents, events)
	}
	if stateFilter.LazyLoadMembers {
		if err != nil {
			return nil, err
		}
		stateEvents, err = p.lazyLoadMembers(
			ctx, snapshot, roomID,
			false, limited, stateFilter,
			device, recentEvents, stateEvents,
			0, sentAt,
		)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}

	if err = ctx.Err(); err != nil {
		return nil, err
	}

	// Retrieve the backward topology position, i.e. the position of the
	// oldest event in the room's topology.
	var prevBatch *types.TopologyToken
	if prevBatchAnchor != nil {
		anchor := *prevBatchAnchor
		prevBatch = &anchor
	} else if len(events) > 0 {
		var backwardTopologyPos, backwardStreamPos types.StreamPosition
		event := events[0]
		// If this is the beginning of the room, we can't go back further. Return
		// the position of the last event instead, as Synapse does with /sync
		// next_batch, so /members?at treats the response as complete.
		if event.Type() == spec.MRoomCreate && event.StateKeyEquals("") {
			event = events[len(events)-1]
		}
		backwardTopologyPos, backwardStreamPos, err = snapshot.PositionInTopology(ctx, event.EventID())
		if err != nil {
			return jr, err
		}
		prevBatch = &types.TopologyToken{
			Depth:       backwardTopologyPos,
			PDUPosition: backwardStreamPos,
		}
	}
	if prevBatch != nil {
		if prevBatchAnchor == nil {
			prevBatch.Decrement()
		}
	}

	if prevBatch != nil {
		jr.Timeline.PrevBatch = types.PrevBatchToken(*prevBatch)
	}
	jr.Timeline.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(events), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
	})
	jr.Timeline.Limited = limited
	if err = bundler.bundle(ctx, jr.Timeline, events, eventFormat, sentAt); err != nil {
		return jr, err
	}
	jr.State.Events = synctypes.ToClientEvents(gomatrixserverlib.ToPDUs(stateEvents), eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return p.rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
	})

	// MSC4115: the history visibility filter annotates timeline events with
	// the user's membership at each event. Peeked timelines skip the filter;
	// the peeking user is not a member.
	if isPeek {
		if err := synctypes.AnnotateEventsWithMembership(jr.Timeline.Events, spec.Leave, true); err != nil {
			logrus.WithError(err).Warn("Failed to annotate peek timeline events with membership")
		}
	}

	return jr, nil
}

// lazyLoadMembers keeps only the memberships the client needs for the given
// timeline. The since argument is the PDU position the client synced from,
// and sentAt the position this response covers. A membership counts as
// already sent only once the client has synced from the response that
// carried it, because a client that never received a response retries from
// its previous token.
func (p *PDUStreamProvider) lazyLoadMembers(
	ctx context.Context, snapshot storage.DatabaseTransaction, roomID string,
	incremental, limited bool, stateFilter *synctypes.StateFilter,
	device *userapi.Device,
	timelineEvents, stateEvents []*rstypes.HeaderedEvent,
	since, sentAt types.StreamPosition,
) ([]*rstypes.HeaderedEvent, error) {
	if len(timelineEvents) == 0 {
		return stateEvents, nil
	}
	validRoomID, err := spec.NewRoomID(roomID)
	if err != nil {
		return nil, err
	}
	// Work out which memberships to include
	timelineUsers := make(map[string]struct{})
	if !incremental {
		timelineUsers[device.UserID] = struct{}{}
	}
	// Add all users the client doesn't know about yet to a list
	for _, event := range timelineEvents {
		// Membership was not sent yet, or not in a response the client received
		if member, ok := p.lazyLoadCache.IsLazyLoadedUserCached(device, roomID, string(event.SenderID())); !ok || types.StreamPosition(member.SentAt) > since {
			timelineUsers[string(event.SenderID())] = struct{}{}
		}
	}
	// Preallocate with the same amount, even if it will end up with fewer values
	newStateEvents := make([]*rstypes.HeaderedEvent, 0, len(stateEvents))
	// Remove existing membership events we don't care about, e.g. users not in the timeline.events
	for _, event := range stateEvents {
		if event.Type() == spec.MRoomMember && event.StateKey() != nil {
			// If this is a gapped incremental sync, we still want this membership
			isGappedIncremental := limited && incremental
			// We want this users membership event, keep it in the list
			userID := ""
			stateKeyUserID, queryErr := p.rsAPI.QueryUserIDForSender(ctx, *validRoomID, spec.SenderID(*event.StateKey()))
			if queryErr == nil && stateKeyUserID != nil {
				userID = stateKeyUserID.String()
			}
			if _, ok := timelineUsers[userID]; ok || isGappedIncremental || userID == device.UserID {
				newStateEvents = append(newStateEvents, event)
				if !stateFilter.IncludeRedundantMembers {
					p.lazyLoadCache.StoreLazyLoadedUser(device, roomID, userID, caching.LazyLoadedMember{EventID: event.EventID(), SentAt: int64(sentAt)})
				}
				delete(timelineUsers, userID)
			}
		} else {
			newStateEvents = append(newStateEvents, event)
		}
	}
	wantUsers := make([]string, 0, len(timelineUsers))
	for userID := range timelineUsers {
		wantUsers = append(wantUsers, userID)
	}
	// Query missing membership events
	filter := synctypes.DefaultStateFilter()
	filter.Senders = &wantUsers
	filter.Types = &[]string{spec.MRoomMember}
	memberships, err := snapshot.GetStateEventsForRoom(ctx, roomID, &filter)
	if err != nil {
		return stateEvents, err
	}
	// A room whose state is still partial has no membership for most of its remote
	// senders. The events they sent cite their membership as an auth event, which
	// is what Synapse falls back on.
	memberships = append(memberships, p.membershipsFromAuthEvents(ctx, validRoomID, wantUsers, memberships, timelineEvents)...)
	// cache the membership events
	for _, membership := range memberships {
		p.lazyLoadCache.StoreLazyLoadedUser(device, roomID, *membership.StateKey(), caching.LazyLoadedMember{EventID: membership.EventID(), SentAt: int64(sentAt)})
	}
	stateEvents = make([]*rstypes.HeaderedEvent, 0, len(newStateEvents)+len(memberships))
	stateEvents = append(stateEvents, newStateEvents...)
	stateEvents = append(stateEvents, memberships...)
	return stateEvents, nil
}

// membershipsFromAuthEvents returns the membership of each wanted user that is not
// among found, taken from the auth events of the timeline events they sent.
func (p *PDUStreamProvider) membershipsFromAuthEvents(
	ctx context.Context, roomID *spec.RoomID, wantUsers []string,
	found, timelineEvents []*rstypes.HeaderedEvent,
) []*rstypes.HeaderedEvent {
	missing := make(map[string]struct{}, len(wantUsers))
	for _, userID := range wantUsers {
		missing[userID] = struct{}{}
	}
	for _, membership := range found {
		delete(missing, *membership.StateKey())
	}
	if len(missing) == 0 {
		return nil
	}
	var authIDs []string
	for _, event := range timelineEvents {
		if _, ok := missing[string(event.SenderID())]; ok {
			authIDs = append(authIDs, event.AuthEventIDs()...)
		}
	}
	if len(authIDs) == 0 {
		return nil
	}
	var res roomserverAPI.QueryEventsByIDResponse
	if err := p.rsAPI.QueryEventsByID(ctx, &roomserverAPI.QueryEventsByIDRequest{
		RoomID: roomID.String(), EventIDs: authIDs, ExcludeRejected: true,
	}, &res); err != nil {
		logrus.WithError(err).Warn("Failed to look up the memberships cited by timeline events")
		return nil
	}
	var out []*rstypes.HeaderedEvent
	for _, event := range res.Events {
		if event.Type() != spec.MRoomMember || event.StateKey() == nil {
			continue
		}
		if _, ok := missing[*event.StateKey()]; !ok {
			continue
		}
		delete(missing, *event.StateKey())
		out = append(out, event)
	}
	return out
}

// addIgnoredUsersToFilter adds ignored users to the eventfilter and
// the syncreq itself for further use in streams.
func (p *PDUStreamProvider) addIgnoredUsersToFilter(ctx context.Context, snapshot storage.DatabaseTransaction, req *types.SyncRequest, eventFilter *synctypes.RoomEventFilter) error {
	ignores, err := snapshot.IgnoresForUser(ctx, req.Device.UserID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	req.IgnoredUsers = *ignores
	userList := make([]string, 0, len(ignores.List))
	for userID := range ignores.List {
		userList = append(userList, userID)
	}
	if len(userList) > 0 {
		eventFilter.NotSenders = &userList
	}
	return nil
}

func removeDuplicates[T gomatrixserverlib.PDU](stateEvents, recentEvents []T) []T {
	for _, recentEv := range recentEvents {
		if recentEv.StateKey() == nil {
			continue // not a state event
		}
		// TODO: This is a linear scan over all the current state events in this room. This will
		//       be slow for big rooms. We should instead sort the state events by event ID  (ORDER BY)
		//       then do a binary search to find matching events, similar to what roomserver does.
		for j := 0; j < len(stateEvents); j++ {
			if stateEvents[j].EventID() == recentEv.EventID() {
				// overwrite the element to remove with the last element then pop the last element.
				// This is orders of magnitude faster than re-slicing, but doesn't preserve ordering
				// (we don't care about the order of stateEvents)
				stateEvents[j] = stateEvents[len(stateEvents)-1]
				stateEvents = stateEvents[:len(stateEvents)-1]
				break // there shouldn't be multiple events with the same event ID
			}
		}
	}
	return stateEvents
}

// abandonsSync reports whether err must abandon the sync without advancing
// the client's position: the client went away, or the database dropped its
// connection, as it does during a PostgreSQL failover. Carrying on would
// leave the room's events out of a response whose position covers them, and
// the client would never receive them.
func abandonsSync(err error) bool {
	return sqlutil.ErrIsCanceled(err) || sqlutil.IsTransient(err)
}

// logAbandoned records why a sync was abandoned: routinely because the client
// went away, or, worth a warning, because the database was unavailable.
func logAbandoned(req *types.SyncRequest, err error, roomID, kind string) {
	logger := req.Log.WithError(err).WithField("room_id", roomID)
	if req.Context.Err() != nil || sqlutil.ErrIsCanceled(err) {
		logger.Debugf("Abandoning %s sync, the client went away", kind)
		return
	}
	logger.Warnf("Abandoning %s sync, the database is unavailable", kind)
}
