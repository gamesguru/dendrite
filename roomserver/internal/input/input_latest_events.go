// Copyright 2024 New Vector Ltd.
// Copyright 2019, 2020 The Matrix.org Foundation C.I.C.
// Copyright 2018 New Vector Ltd
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input

import (
	"context"
	"errors"
	"fmt"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/getsentry/sentry-go"
	"github.com/matrix-org/util"
	"github.com/nats-io/nats.go"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/state"
	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
	"codefloe.com/pat-s/zendrite/roomserver/types"
)

var errPublishedState = errors.New("downloaded state output may already have been published")

// InstallDownloadedState fills missing state keys under the room updater.
// The notification is an output-only carrier. Storing it as a new event would
// make the next client event depend on a predecessor that peers cannot auth.
func (r *Inputer) InstallDownloadedState(
	ctx context.Context, roomInfo *types.RoomInfo, notification *types.HeaderedEvent, responses []api.DownloadedState,
) (err error) {
	producer := r.OutputProducer
	stream, err := producer.JetStream.StreamInfo(producer.Topic, nats.Context(ctx))
	if err != nil {
		return fmt.Errorf("read repair output limits: %w", err)
	}
	limit := r.NATSClient.MaxPayload()
	if stream.Config.MaxMsgSize > 0 {
		limit = min(limit, int64(stream.Config.MaxMsgSize))
	}

	// SetLatestEvents updates its RoomInfo immediately. Keep that update
	// private until the transaction has actually committed.
	info := &types.RoomInfo{RoomNID: roomInfo.RoomNID, RoomVersion: roomInfo.RoomVersion}
	info.SetStateSnapshotNID(roomInfo.StateSnapshotNID())
	updater, err := r.DB.GetRoomUpdater(ctx, info)
	if err != nil {
		return err
	}
	var publishing, succeeded bool
	defer func() {
		sqlutil.EndTransactionWithCheck(updater, &succeeded, &err)
		if succeeded && err == nil {
			roomInfo.SetStateSnapshotNID(info.StateSnapshotNID())
			roomInfo.SetIsStub(false)
		} else if publishing && err != nil {
			err = errors.Join(errPublishedState, err)
		}
	}()
	err = updater.WithRepairTransaction(func(tx *shared.RoomUpdater) error {
		return r.applyDownloadedState(ctx, tx, info, notification, responses, limit, &publishing)
	})
	succeeded = err == nil
	return err
}

func (r *Inputer) applyDownloadedState(
	ctx context.Context,
	updater *shared.RoomUpdater,
	roomInfo *types.RoomInfo,
	notification *types.HeaderedEvent,
	responses []api.DownloadedState,
	limit int64,
	publishing *bool,
) error {
	// Read, merge and install the downloaded state under the same room
	// updater ordering, so a newer committed value is never replaced and no
	// second database connection is needed while the updater holds one.
	// Keep the order of the queried extremities when combining their state.
	byAnchor := make(map[string][]types.StateEntry, len(responses))
	var downloaded []types.StateEntry
	for _, response := range responses {
		if len(response.EventIDs) == 0 {
			continue
		}
		entries, loadErr := updater.StateEntriesForEventIDs(ctx, response.EventIDs, true)
		if loadErr != nil {
			return fmt.Errorf("load downloaded state at %s: %w", response.Anchor, loadErr)
		}
		byAnchor[response.Anchor] = entries
		downloaded = append(downloaded, missingStateEntries(downloaded, entries)...)
	}

	latest := updater.LatestEvents()
	if len(latest) == 0 {
		return fmt.Errorf("room %s has no latest events", notification.RoomID())
	}
	resolver := state.NewStateResolution(updater, roomInfo, r.Queryer)
	current, err := resolver.LoadStateAtSnapshot(ctx, updater.CurrentStateSnapshotNID())
	if err != nil {
		return err
	}
	missing := missingStateEntries(current, downloaded)
	if len(missing) > 0 {
		current = types.DeduplicateStateEntries(append(current, missing...))
	}
	// Membership changes are staged in the transaction to obtain the exact
	// invite outputs. A rejected batch rolls them all back.
	updates, _, err := r.updateMemberships(ctx, updater, nil, current)
	if err != nil {
		return err
	}
	// Send the full state even when this download filled no keys: a
	// downstream component may have lost its copy of the room.
	u := latestEventsUpdater{
		ctx: ctx, updater: updater, latest: latest, added: current,
		event: notification.PDU, lastEventIDSent: updater.LastEventIDSent(),
		rewritesState: true, sendAsServer: api.DoNotSendToOtherServers,
		historyVisibility: gomatrixserverlib.HistoryVisibilityJoined,
	}
	output, err := u.makeOutputNewRoomEvent()
	if err != nil {
		return err
	}
	messages, err := r.OutputProducer.PrepareRepair(notification.RoomID().String(), append(updates, *output), limit)
	if err != nil {
		return err
	}

	// Repair the before-state of the current extremities. Events may have been
	// added while the state was fetched, so an extremity no longer needs to be
	// the exact anchor we asked about: it can descend from one. Keep each
	// branch tied to its own response so sibling state is not grafted onto it.
	anchorDepth := make(map[string]int64, len(byAnchor))
	if len(byAnchor) > 0 {
		anchorIDs := make([]string, 0, len(byAnchor))
		for anchor := range byAnchor {
			anchorIDs = append(anchorIDs, anchor)
		}
		anchorEvents, loadErr := updater.EventsFromIDs(ctx, roomInfo, anchorIDs)
		if loadErr != nil {
			return fmt.Errorf("load downloaded state anchors: %w", loadErr)
		}
		for _, event := range anchorEvents {
			if _, ok := byAnchor[event.EventID()]; ok {
				anchorDepth[event.EventID()] = event.Depth()
			}
		}
	}
	var minAnchorDepth int64
	haveAnchorDepth := false
	for _, depth := range anchorDepth {
		if !haveAnchorDepth || depth < minAnchorDepth {
			minAnchorDepth, haveAnchorDepth = depth, true
		}
	}
	for _, extremity := range latest {
		if !haveAnchorDepth {
			break
		}
		reachable, walkErr := downloadedStateAnchors(
			ctx, updater, roomInfo, extremity.EventID, anchorDepth, minAnchorDepth,
		)
		if walkErr != nil {
			return walkErr
		}
		var entries []types.StateEntry
		for _, response := range responses {
			if _, ok := reachable[response.Anchor]; !ok {
				continue
			}
			entries = append(entries, missingStateEntries(entries, byAnchor[response.Anchor])...)
		}
		if len(entries) == 0 {
			continue
		}
		branch := []types.StateAtEventAndReference{extremity}
		if _, _, err = repairExtremityState(ctx, updater, &resolver, roomInfo.RoomNID, branch, entries); err != nil {
			return err
		}
	}
	snapshot := updater.CurrentStateSnapshotNID()
	if len(missing) > 0 {
		snapshot, err = updater.AddState(ctx, roomInfo.RoomNID, current)
		if err != nil {
			return err
		}
	}
	last, err := updater.StateAtEventIDs(ctx, []string{updater.LastEventIDSent()})
	if err != nil {
		return err
	}
	if len(last) != 1 {
		return fmt.Errorf("missing last sent event in room %s", notification.RoomID())
	}
	if err = updater.SetLatestEvents(roomInfo.RoomNID, latest, last[0].EventNID, snapshot); err != nil {
		return err
	}
	for i, msg := range messages {
		*publishing = true
		if _, err = r.OutputProducer.JetStream.PublishMsg(msg); err != nil {
			// JetStream 10054 is a definite message-size rejection. Only a
			// rejection of the first message rules out partial publication.
			var apiErr *nats.APIError
			if errors.Is(err, nats.ErrMaxPayload) || (errors.As(err, &apiErr) && apiErr.ErrorCode == 10054) {
				*publishing = i > 0
				return errors.Join(nats.ErrMaxPayload, err)
			}
			return err
		}
	}
	return nil
}

// downloadedStateAnchors returns the downloaded state anchors among the
// ancestors of eventID. It stops at anchors and below the shallowest anchor,
// since no event there can descend from one.
func downloadedStateAnchors(
	ctx context.Context,
	updater *shared.RoomUpdater,
	roomInfo *types.RoomInfo,
	eventID string,
	anchors map[string]int64,
	minAnchorDepth int64,
) (map[string]struct{}, error) {
	seen := map[string]struct{}{eventID: {}}
	queue := []string{eventID}
	found := make(map[string]struct{})
	for len(queue) > 0 {
		events, err := updater.EventsFromIDs(ctx, roomInfo, queue)
		if err != nil {
			return nil, fmt.Errorf("updater.EventsFromIDs: %w", err)
		}
		queue = nil
		for _, event := range events {
			if _, ok := anchors[event.EventID()]; ok {
				found[event.EventID()] = struct{}{}
				continue
			}
			if event.Depth() <= minAnchorDepth {
				continue
			}
			for _, prevID := range event.PrevEventIDs() {
				if _, ok := anchors[prevID]; ok {
					found[prevID] = struct{}{}
					continue
				}
				if _, ok := seen[prevID]; ok {
					continue
				}
				seen[prevID] = struct{}{}
				queue = append(queue, prevID)
			}
		}
	}
	return found, nil
}

// updateLatestEvents updates the list of latest events for this room in the database and writes the
// event to the output log.
// The latest events are the events that aren't referenced by another event in the database:
//
//	Time goes down the page. 1 is the m.room.create event (root).
//	        1                 After storing 1 the latest events are {1}
//	        |                 After storing 2 the latest events are {2}
//	        2                 After storing 3 the latest events are {3}
//	       / \                After storing 4 the latest events are {3,4}
//	      3   4               After storing 5 the latest events are {5,4}
//	      |   |               After storing 6 the latest events are {5,6}
//	      5   6 <--- latest   After storing 7 the latest events are {6,7}
//	      |
//	      7 <----- latest
//
// Can only be called once at a time.
func (r *Inputer) updateLatestEvents(
	ctx context.Context,
	roomInfo *types.RoomInfo,
	stateAtEvent types.StateAtEvent,
	event gomatrixserverlib.PDU,
	sendAsServer string,
	transactionID *api.TransactionID,
	rewritesState bool,
	historyVisibility gomatrixserverlib.HistoryVisibility,
) (localLeftJoin bool, err error) {
	trace, ctx := internal.StartRegion(ctx, "updateLatestEvents")
	defer trace.EndRegion()

	var succeeded bool
	updater, err := r.DB.GetRoomUpdater(ctx, roomInfo)
	if err != nil {
		return false, fmt.Errorf("r.DB.GetRoomUpdater: %w", err)
	}

	defer sqlutil.EndTransactionWithCheck(updater, &succeeded, &err)

	u := latestEventsUpdater{
		ctx:               ctx,
		api:               r,
		updater:           updater,
		roomInfo:          roomInfo,
		stateAtEvent:      stateAtEvent,
		event:             event,
		sendAsServer:      sendAsServer,
		transactionID:     transactionID,
		rewritesState:     rewritesState,
		historyVisibility: historyVisibility,
	}

	if err = u.doUpdateLatestEvents(); err != nil { //nolint:contextcheck
		return false, fmt.Errorf("u.doUpdateLatestEvents: %w", err)
	}

	succeeded = true
	return u.localLeftJoin, nil
}

// latestEventsUpdater tracks the state used to update the latest events in the
// room. It mostly just ferries state between the various function calls.
// The state could be passed using function arguments, but it becomes impractical
// when there are so many variables to pass around.
type latestEventsUpdater struct {
	ctx           context.Context
	api           *Inputer
	updater       *shared.RoomUpdater
	roomInfo      *types.RoomInfo
	stateAtEvent  types.StateAtEvent
	event         gomatrixserverlib.PDU
	transactionID *api.TransactionID
	rewritesState bool
	// Which server to send this event as.
	sendAsServer string
	// The eventID of the event that was processed before this one.
	lastEventIDSent string
	// The latest events in the room after processing this event.
	oldLatest types.StateAtEventAndReferences
	latest    types.StateAtEventAndReferences
	// The state entries removed from and added to the current state of the
	// room as a result of processing this event. They are sorted lists.
	removed []types.StateEntry
	added   []types.StateEntry
	// The state entries that are removed and added to recover the state before
	// the event being processed. They are sorted lists.
	stateBeforeEventRemoves []types.StateEntry
	stateBeforeEventAdds    []types.StateEntry
	// The snapshots of current state before and after processing this event
	oldStateNID types.StateSnapshotNID
	newStateNID types.StateSnapshotNID
	// The history visibility of the event itself (from the state before the event).
	historyVisibility gomatrixserverlib.HistoryVisibility
	// localLeftJoin is set true when updateMemberships detects at least one
	// local user transitioning out of join. The auto-purge schedule is fired
	// by updateLatestEvents's caller AFTER the deferred commit completes.
	localLeftJoin bool
}

func (u *latestEventsUpdater) doUpdateLatestEvents() error {
	u.lastEventIDSent = u.updater.LastEventIDSent()

	// If we are doing a regular event update then we will get the
	// previous latest events to use as a part of the calculation. If
	// we are overwriting the latest events because we have a complete
	// state snapshot from somewhere else, e.g. a federated room join,
	// then start with an empty set - none of the forward extremities
	// that we knew about before matter anymore.
	u.oldLatest = types.StateAtEventAndReferences{}
	if !u.rewritesState {
		u.oldStateNID = u.updater.CurrentStateSnapshotNID()
		u.oldLatest = u.updater.LatestEvents()
	}

	// If the event has already been written to the output log then we
	// don't need to do anything, as we've handled it already.
	if hasBeenSent, err := u.updater.HasEventBeenSent(u.stateAtEvent.EventNID); err != nil {
		return fmt.Errorf("u.updater.HasEventBeenSent: %w", err)
	} else if hasBeenSent {
		return nil
	}

	// Work out what the latest events are. This will include the new
	// event if it is not already referenced.
	extremitiesChanged, err := u.calculateLatest(
		u.oldLatest, u.event,
		types.StateAtEventAndReference{
			EventID:      u.event.EventID(),
			StateAtEvent: u.stateAtEvent,
		},
	)
	if err != nil {
		return fmt.Errorf("u.calculateLatest: %w", err)
	}

	// Now that we know what the latest events are, it's time to get the
	// latest state.
	var updates []api.OutputEvent
	if extremitiesChanged || u.rewritesState {
		if err = u.latestState(); err != nil {
			return fmt.Errorf("u.latestState: %w", err)
		}

		// If we need to generate any output events then here's where we do it.
		// TODO: Move this!
		var localLeft bool
		if updates, localLeft, err = u.api.updateMemberships(u.ctx, u.updater, u.removed, u.added); err != nil {
			return fmt.Errorf("u.api.updateMemberships: %w", err)
		}
		if localLeft {
			u.localLeftJoin = true
		}
	} else {
		u.newStateNID = u.oldStateNID
	}

	if err = u.updater.SetLatestEvents(u.roomInfo.RoomNID, u.latest, u.stateAtEvent.EventNID, u.newStateNID); err != nil {
		return fmt.Errorf("u.updater.SetLatestEvents: %w", err)
	}

	update, err := u.makeOutputNewRoomEvent()
	if err != nil {
		return fmt.Errorf("u.makeOutputNewRoomEvent: %w", err)
	}
	updates = append(updates, *update)

	// Send the event to the output logs.
	// We do this inside the database transaction to ensure that we only mark an event as sent if we sent it.
	// (n.b. this means that it's possible that the same event will be sent twice if the transaction fails but
	//  the write to the output log succeeds)
	// TODO: This assumes that writing the event to the output log is synchronous. It should be possible to
	// send the event asynchronously but we would need to ensure that 1) the events are written to the log in
	// the correct order, 2) that pending writes are resent across restarts. In order to avoid writing all the
	// necessary bookkeeping we'll keep the event sending synchronous for now.
	if err = u.api.OutputProducer.ProduceRoomEvents(u.event.RoomID().String(), updates); err != nil {
		return fmt.Errorf("u.api.WriteOutputEvents: %w", err)
	}

	if err = u.updater.MarkEventAsSent(u.stateAtEvent.EventNID); err != nil {
		return fmt.Errorf("u.updater.MarkEventAsSent: %w", err)
	}

	return nil
}

// reconcileStateEpoch decides which part of an out-of-order state delta to
// apply when the MSC3706 partial-state-resync epoch guard fires.
//
// The guard protects authoritative membership fetched by a partial-state resync
// from being collaterally dropped by an event whose base state predates the
// resync. But when that event is itself a state event authoring one of the
// changes in the delta — e.g. a remote kick carrying its own m.room.member
// transition — that change is a legitimate progression and must still be
// applied, otherwise the membership row stays frozen at join (issue #181).
//
// It returns the subset of removed/added entries that should still be applied:
// only the triggering event's own (type, state-key) tuple. Everything else is
// suppressed, so resync-authoritative state for unrelated keys is preserved.
// When both returned slices are empty the whole delta is suppressed, matching
// the original guard behavior (genuine out-of-order events that do not author
// any of the dropped state).
func reconcileStateEpoch(ownKey types.StateKeyTuple, eventIsStateEvent bool, removed, added []types.StateEntry) (keepRemoved, keepAdded []types.StateEntry) {
	if !eventIsStateEvent {
		return nil, nil
	}
	for _, e := range removed {
		if e.StateKeyTuple == ownKey {
			keepRemoved = append(keepRemoved, e)
		}
	}
	for _, e := range added {
		if e.StateKeyTuple == ownKey {
			keepAdded = append(keepAdded, e)
		}
	}
	return keepRemoved, keepAdded
}

// applyOwnKeyChange stores a state snapshot that is the current snapshot with
// the triggering event's own state-key change applied, as decided by
// reconcileStateEpoch. When there is nothing to apply the current snapshot is
// returned unchanged.
func (u *latestEventsUpdater) applyOwnKeyChange(
	ctx context.Context, roomState *state.StateResolution, removed, added []types.StateEntry,
) (types.StateSnapshotNID, error) {
	if len(removed) == 0 && len(added) == 0 {
		return u.oldStateNID, nil
	}

	// HAMT deltas replace entries by key, so when every removed key is replaced
	// by an added entry the change can be stored as one delta.
	replaced := make(map[types.StateKeyTuple]struct{}, len(added))
	for _, e := range added {
		replaced[e.StateKeyTuple] = struct{}{}
	}
	appendOnly := true
	for _, e := range removed {
		if _, ok := replaced[e.StateKeyTuple]; !ok {
			appendOnly = false
			break
		}
	}
	// AddStateDelta may filter its changed entries in place, so hand it a copy.
	delta := append([]types.StateEntry(nil), added...)

	if appendOnly {
		stateNID, err := u.updater.AddStateDelta(ctx, u.roomInfo.RoomNID, u.oldStateNID, delta)
		if err == nil {
			return stateNID, nil
		}
		if !errors.Is(err, types.ErrNoStateHAMT) {
			return 0, fmt.Errorf("u.updater.AddStateDelta: %w", err)
		}
		// The previous snapshot predates HAMT storage, so fall back to
		// rebuilding the full state below.
	}

	// A delta cannot drop a key outright, so rebuild the full resulting state.
	current, err := roomState.LoadStateAtSnapshot(ctx, u.oldStateNID)
	if err != nil {
		return 0, fmt.Errorf("roomState.LoadStateAtSnapshot: %w", err)
	}
	drop := make(map[types.StateKeyTuple]struct{}, len(removed))
	for _, e := range removed {
		drop[e.StateKeyTuple] = struct{}{}
	}
	full := make([]types.StateEntry, 0, len(current)+len(delta))
	for _, e := range current {
		if _, ok := drop[e.StateKeyTuple]; !ok {
			full = append(full, e)
		}
	}
	full = append(full, delta...)
	return u.updater.AddState(ctx, u.roomInfo.RoomNID, types.DeduplicateStateEntries(full))
}

// removesCollateralMembers reports whether the removed state delta drops a
// membership event for a state key other than ownKey (the triggering event's
// own state-key tuple). After a partial-state resync a single event never
// legitimately evicts other users from the current state, so a collateral
// member removal reliably signals that an out-of-order event is regressing
// resync-authoritative membership, which the content-addressed snapshot-NID
// heuristic can miss (issue #247).
func removesCollateralMembers(ownKey types.StateKeyTuple, removed []types.StateEntry) bool {
	for _, e := range removed {
		if e.EventTypeNID == types.MRoomMemberNID && e.StateKeyTuple != ownKey {
			return true
		}
	}
	return false
}

func (u *latestEventsUpdater) latestState() error {
	trace, ctx := internal.StartRegion(u.ctx, "processEventWithMissingState")
	defer trace.EndRegion()

	var err error
	roomState := state.NewStateResolution(u.updater, u.roomInfo, u.api.Queryer)

	// Work out if the state at the extremities has actually changed
	// or not. If they haven't then we won't bother doing all of the
	// hard work.
	if !u.stateAtEvent.IsStateEvent() {
		stateChanged := false
		oldStateNIDs := make([]types.StateSnapshotNID, 0, len(u.oldLatest))
		newStateNIDs := make([]types.StateSnapshotNID, 0, len(u.latest))
		for _, old := range u.oldLatest {
			oldStateNIDs = append(oldStateNIDs, old.BeforeStateSnapshotNID)
		}
		for _, new := range u.latest {
			newStateNIDs = append(newStateNIDs, new.BeforeStateSnapshotNID)
		}
		oldStateNIDs = state.UniqueStateSnapshotNIDs(oldStateNIDs)
		newStateNIDs = state.UniqueStateSnapshotNIDs(newStateNIDs)
		if len(oldStateNIDs) != len(newStateNIDs) {
			stateChanged = true
		} else {
			for i := range oldStateNIDs {
				if oldStateNIDs[i] != newStateNIDs[i] {
					stateChanged = true
					break
				}
			}
		}
		if !stateChanged {
			u.newStateNID = u.oldStateNID
			return nil
		}
	}

	// Get a list of the current latest events. This may or may not
	// include the new event from the input path, depending on whether
	// it is a forward extremity or not.
	latestStateAtEvents := make([]types.StateAtEvent, len(u.latest))
	for i := range u.latest {
		latestStateAtEvents[i] = u.latest[i].StateAtEvent
	}

	// Takes the NIDs of the latest events and creates a state snapshot
	// of the state after the events. The snapshot state will be resolved
	// using the correct state resolution algorithm for the room.
	u.newStateNID, err = roomState.CalculateAndStoreStateAfterEvents(
		ctx, latestStateAtEvents,
	)
	if err != nil {
		return fmt.Errorf("roomState.CalculateAndStoreStateAfterEvents: %w", err)
	}

	// Include information about what changed in the state transition. If the
	// event rewrites the state (i.e. is a federated join) then we will simply
	// include the entire state snapshot as added events, as the "RewritesState"
	// flag in the output event signals downstream components to purge their
	// room state first. If it doesn't rewrite the state then we will work out
	// what the difference is between the state snapshots and send that. In all
	// cases where a state event is being replaced, the old state event will
	// appear in "removed" and the replacement will appear in "added".
	if u.rewritesState {
		u.removed = []types.StateEntry{}
		u.added, err = roomState.LoadStateAtSnapshot(ctx, u.newStateNID)
		if err != nil {
			return fmt.Errorf("roomState.LoadStateAtSnapshot: %w", err)
		}
	} else {
		u.removed, u.added, err = roomState.DifferenceBetweeenStateSnapshots(
			ctx, u.oldStateNID, u.newStateNID,
		)
		if err != nil {
			return fmt.Errorf("roomState.DifferenceBetweenStateSnapshots: %w", err)
		}

		// MSC3706 State Epoch Protection: After a partial state resync completes,
		// prevent out-of-order events from causing state regressions.
		// If this event references state from before the resync completed,
		// it could cause us to lose the authoritative state we fetched.
		resyncStateNID, resyncErr := u.updater.SelectResyncStateNID(u.roomInfo.RoomNID)
		if resyncErr == nil && resyncStateNID > 0 && len(u.removed) > len(u.added) {
			// Room has completed a partial state resync and this event's delta
			// removes more state than it adds. Two independent signals mark it as
			// a regression of resync-authoritative state:
			//
			//   - byNID: the event's base state predates the resync snapshot. This
			//     is a heuristic — state snapshot NIDs are content-addressed
			//     (deduplicated by hash), so an out-of-order event whose base state
			//     dedups to a pre-resync snapshot gets a NID below resyncStateNID.
			//     But an out-of-order event whose base state is a *new* block
			//     combination gets a fresh NID above resyncStateNID and slips past
			//     this check (issue #247).
			//   - collateralMembers: the delta would drop m.room.member events for
			//     users *other* than the one this event is about. After a resync a
			//     single event never legitimately evicts other users from the
			//     current state, so this reliably catches the regressions the NID
			//     heuristic misses, regardless of snapshot NID ordering.
			byNID := u.stateAtEvent.BeforeStateSnapshotNID > 0 && u.stateAtEvent.BeforeStateSnapshotNID < resyncStateNID
			collateralMembers := removesCollateralMembers(u.stateAtEvent.StateKeyTuple, u.removed)
			if byNID || collateralMembers {
				// Applying the full delta would collaterally drop membership the
				// resync authoritatively fetched. Keep the resync state instead -
				// but if this event is itself a state event authoring one of the
				// dropped keys (e.g. a remote kick carrying its own m.room.member
				// transition), still apply that own-key change, otherwise the
				// membership row stays frozen at join (#181).
				keepRemoved, keepAdded := reconcileStateEpoch(
					u.stateAtEvent.StateKeyTuple, u.stateAtEvent.IsStateEvent(), u.removed, u.added,
				)

				// Count membership events being removed for logging
				memberRemoved := 0
				for _, entry := range u.removed {
					if entry.EventTypeNID == types.MRoomMemberNID {
						memberRemoved++
					}
				}

				logrus.WithFields(logrus.Fields{
					"event_id":               u.event.EventID(),
					"room_id":                u.event.RoomID().String(),
					"event_before_state_nid": u.stateAtEvent.BeforeStateSnapshotNID,
					"resync_state_nid":       resyncStateNID,
					"old_state_nid":          u.oldStateNID,
					"new_state_nid":          u.newStateNID,
					"would_remove":           len(u.removed),
					"would_add":              len(u.added),
					"would_remove_members":   memberRemoved,
					"applied_own_remove":     len(keepRemoved),
					"applied_own_add":        len(keepAdded),
					"trigger_by_nid":         byNID,
					"trigger_collateral":     collateralMembers,
					"trace":                  "msc3706_state_epoch",
				}).Warn("Suppressing state regression from out-of-order event after partial state resync")

				// Keep the current (resync-authoritative) state snapshot, but
				// still apply the triggering event's own state-key change so
				// its membership row is not left frozen. The change must land
				// in the stored snapshot as well as the output delta: soft-fail
				// auth checks read the snapshot, so a join reported downstream
				// but missing here leaves the sender "not in room" (#535).
				u.newStateNID, err = u.applyOwnKeyChange(ctx, &roomState, keepRemoved, keepAdded)
				if err != nil {
					return fmt.Errorf("u.applyOwnKeyChange: %w", err)
				}
				u.removed = keepRemoved
				u.added = keepAdded
				return nil
			}
		}
	}

	if removed := len(u.removed) - len(u.added); !u.rewritesState && removed > 0 {
		logrus.WithFields(logrus.Fields{
			"event_id":      u.event.EventID(),
			"room_id":       u.event.RoomID().String(),
			"old_state_nid": u.oldStateNID,
			"new_state_nid": u.newStateNID,
			"old_latest":    u.oldLatest.EventIDs(),
			"new_latest":    u.latest.EventIDs(),
		}).Warnf("State reset detected (removing %d events)", removed)
		sentry.WithScope(func(scope *sentry.Scope) {
			scope.SetLevel("warning")
			scope.SetTag("room_id", u.event.RoomID().String())
			scope.SetContext("State reset", map[string]any{
				"Event ID":      u.event.EventID(),
				"Old state NID": fmt.Sprintf("%d", u.oldStateNID),
				"New state NID": fmt.Sprintf("%d", u.newStateNID),
				"Old latest":    u.oldLatest.EventIDs(),
				"New latest":    u.latest.EventIDs(),
				"State removed": removed,
			})
			sentry.CaptureMessage("State reset detected")
		})
	}

	// Also work out the state before the event removes and the event
	// adds.
	u.stateBeforeEventRemoves, u.stateBeforeEventAdds, err = roomState.DifferenceBetweeenStateSnapshots(
		ctx, u.newStateNID, u.stateAtEvent.BeforeStateSnapshotNID,
	)
	if err != nil {
		return fmt.Errorf("roomState.DifferenceBetweeenStateSnapshots: %w", err)
	}

	return nil
}

// calculateLatest works out the new set of forward extremities. Returns
// true if the new event is included in those extremites, false otherwise.
func (u *latestEventsUpdater) calculateLatest(
	oldLatest []types.StateAtEventAndReference,
	newEvent gomatrixserverlib.PDU,
	newStateAndRef types.StateAtEventAndReference,
) (bool, error) {
	trace, _ := internal.StartRegion(u.ctx, "calculateLatest")
	defer trace.EndRegion()

	// First of all, get a list of all of the events in our current
	// set of forward extremities.
	existingRefs := make(map[string]*types.StateAtEventAndReference)
	for i, old := range oldLatest {
		existingRefs[old.EventID] = &oldLatest[i]
	}

	// If the "new" event is already a forward extremity then stop, as
	// nothing changes.
	if _, ok := existingRefs[newEvent.EventID()]; ok {
		u.latest = oldLatest
		return false, nil
	}

	// If the "new" event is already referenced by an existing event
	// then do nothing - it's not a candidate to be a new extremity if
	// it has been referenced.
	if referenced, err := u.updater.IsReferenced(newEvent.EventID()); err != nil {
		return false, fmt.Errorf("u.updater.IsReferenced(new): %w", err)
	} else if referenced {
		u.latest = oldLatest
		return false, nil
	}

	// Then let's see if any of the existing forward extremities now
	// have entries in the previous events table. If they do then we
	// will no longer include them as forward extremities.
	for k, l := range existingRefs {
		referenced, err := u.updater.IsReferenced(l.EventID)
		if err != nil {
			return false, fmt.Errorf("u.updater.IsReferenced: %w", err)
		} else if referenced {
			delete(existingRefs, k)
		}
	}

	// Start off with our new unreferenced event. We're reusing the backing
	// array here rather than allocating a new one.
	u.latest = append(u.latest[:0], newStateAndRef)

	// If our new event references any of the existing forward extremities
	// then they are no longer forward extremities, so remove them.
	for _, prevEventID := range newEvent.PrevEventIDs() {
		delete(existingRefs, prevEventID)
	}

	// Then re-add any old extremities that are still valid after all.
	for _, old := range existingRefs {
		u.latest = append(u.latest, *old)
	}

	return true, nil
}

func (u *latestEventsUpdater) makeOutputNewRoomEvent() (*api.OutputEvent, error) {
	latestEventIDs := make([]string, len(u.latest))
	for i := range u.latest {
		latestEventIDs[i] = u.latest[i].EventID
	}

	ore := api.OutputNewRoomEvent{
		Event:             &types.HeaderedEvent{PDU: u.event},
		RewritesState:     u.rewritesState,
		LastSentEventID:   u.lastEventIDSent,
		LatestEventIDs:    latestEventIDs,
		TransactionID:     u.transactionID,
		SendAsServer:      u.sendAsServer,
		HistoryVisibility: u.historyVisibility,
	}

	eventIDMap, err := u.stateEventMap()
	if err != nil {
		return nil, err
	}
	for _, entry := range u.added {
		ore.AddsStateEventIDs = append(ore.AddsStateEventIDs, eventIDMap[entry.EventNID])
	}
	for _, entry := range u.removed {
		ore.RemovesStateEventIDs = append(ore.RemovesStateEventIDs, eventIDMap[entry.EventNID])
	}
	for _, entry := range u.stateBeforeEventRemoves {
		ore.StateBeforeRemovesEventIDs = append(ore.StateBeforeRemovesEventIDs, eventIDMap[entry.EventNID])
	}
	for _, entry := range u.stateBeforeEventAdds {
		ore.StateBeforeAddsEventIDs = append(ore.StateBeforeAddsEventIDs, eventIDMap[entry.EventNID])
	}

	return &api.OutputEvent{
		Type:         api.OutputTypeNewRoomEvent,
		NewRoomEvent: &ore,
	}, nil
}

// retrieve an event nid -> event ID map for all events that need updating.
func (u *latestEventsUpdater) stateEventMap() (map[types.EventNID]string, error) {
	cap := len(u.added) + len(u.removed) + len(u.stateBeforeEventRemoves) + len(u.stateBeforeEventAdds)
	stateEventNIDs := make(types.EventNIDs, 0, cap)
	allStateEntries := make([]types.StateEntry, 0, cap)
	allStateEntries = append(allStateEntries, u.added...)
	allStateEntries = append(allStateEntries, u.removed...)
	allStateEntries = append(allStateEntries, u.stateBeforeEventRemoves...)
	allStateEntries = append(allStateEntries, u.stateBeforeEventAdds...)
	for _, entry := range allStateEntries {
		stateEventNIDs = append(stateEventNIDs, entry.EventNID)
	}
	stateEventNIDs = stateEventNIDs[:util.SortAndUnique(stateEventNIDs)]
	return u.updater.EventIDs(u.ctx, stateEventNIDs)
}
