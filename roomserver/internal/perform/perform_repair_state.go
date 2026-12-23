// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package perform

import (
	"context"
	"fmt"
	"sort"

	"github.com/gamesguru/gomatrixserverlib"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/acls"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/state"
	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
	"codefloe.com/pat-s/zendrite/roomserver/types"
)

// PerformAdminRepairState repairs a room whose state was resolved wrongly,
// using only events this server already holds: no remote server is asked and
// nothing is sent to the room.
//
// The state before each latest event is re-resolved together with the state
// after fromEventID, an event from before the damage. State resolution picks
// the winner for every key the two disagree on, so a value newer than
// fromEventID survives. The latest events are repaired as well as the current
// state, or the next event would be resolved from the damaged state again.
func (r *Admin) PerformAdminRepairState(
	ctx context.Context,
	roomID, fromEventID string,
	dryRun bool,
) (result *api.RepairStateResult, err error) {
	roomInfo, err := r.DB.RoomInfo(ctx, roomID)
	if err != nil {
		return nil, fmt.Errorf("r.DB.RoomInfo: %w", err)
	}
	if roomInfo == nil || roomInfo.IsStub() {
		return nil, eventutil.ErrRoomNoExists{}
	}
	partial, err := r.DB.IsRoomPartialState(ctx, roomInfo.RoomNID)
	if err != nil {
		return nil, fmt.Errorf("r.DB.IsRoomPartialState: %w", err)
	}
	if partial {
		return nil, fmt.Errorf("room %s still has partial state", roomID)
	}
	from, err := r.DB.EventsFromIDs(ctx, roomInfo, []string{fromEventID})
	if err != nil {
		return nil, fmt.Errorf("r.DB.EventsFromIDs: %w", err)
	}
	if len(from) != 1 || from[0].RoomID().String() != roomID {
		return nil, fmt.Errorf("event %s is not stored for room %s", fromEventID, roomID)
	}

	// The updater locks the room's latest events until the repair is committed.
	// An event already being processed may still carry state calculated before
	// the repair, so run a dry run afterwards. A dry run never updates the
	// event or current-state snapshot pointers.
	updater, err := r.DB.GetRoomUpdater(ctx, roomInfo)
	if err != nil {
		return nil, fmt.Errorf("r.DB.GetRoomUpdater: %w", err)
	}
	var succeeded bool
	defer sqlutil.EndTransactionWithCheck(updater, &succeeded, &err)
	roomState := state.NewStateResolution(updater, roomInfo, r.Queryer)

	fromStates, err := updater.StateAtEventIDs(ctx, []string{fromEventID})
	if err != nil {
		return nil, fmt.Errorf("updater.StateAtEventIDs (from): %w", err)
	}
	if len(fromStates) != 1 || fromStates[0].BeforeStateSnapshotNID == 0 {
		return nil, fmt.Errorf("no stored state at event %s", fromEventID)
	}
	good, err := roomState.LoadCombinedStateAfterEvents(ctx, fromStates)
	if err != nil {
		return nil, fmt.Errorf("roomState.LoadCombinedStateAfterEvents: %w", err)
	}

	latest := updater.LatestEvents()
	if len(latest) == 0 {
		return nil, fmt.Errorf("room %s has no latest events", roomID)
	}
	latestIDs := make([]string, len(latest))
	for i := range latest {
		latestIDs[i] = latest[i].EventID
	}
	latestStates, err := updater.StateAtEventIDs(ctx, latestIDs)
	if err != nil {
		return nil, fmt.Errorf("updater.StateAtEventIDs (latest): %w", err)
	}
	if len(latestStates) != len(latestIDs) {
		return nil, fmt.Errorf("state is unknown for some latest events of room %s", roomID)
	}
	for i := range latestStates {
		if latestStates[i].BeforeStateSnapshotNID == 0 {
			return nil, fmt.Errorf("state is unknown for some latest events of room %s", roomID)
		}
		var before, resolved []types.StateEntry
		before, err = roomState.LoadStateAtSnapshot(ctx, latestStates[i].BeforeStateSnapshotNID)
		if err != nil {
			return nil, fmt.Errorf("roomState.LoadStateAtSnapshot: %w", err)
		}
		resolved, err = roomState.ResolveStateEntries(ctx, roomInfo.RoomVersion, before, good)
		if err != nil {
			return nil, fmt.Errorf("roomState.ResolveStateEntries: %w", err)
		}
		latestStates[i].BeforeStateSnapshotNID, err = updater.AddState(ctx, roomInfo.RoomNID, resolved)
		if err != nil {
			return nil, fmt.Errorf("updater.AddState: %w", err)
		}
	}

	oldStateNID := updater.CurrentStateSnapshotNID()
	newStateNID, err := roomState.CalculateAndStoreStateAfterEvents(ctx, latestStates)
	if err != nil {
		return nil, fmt.Errorf("roomState.CalculateAndStoreStateAfterEvents: %w", err)
	}
	oldState, err := roomState.LoadStateAtSnapshot(ctx, oldStateNID)
	if err != nil {
		return nil, fmt.Errorf("roomState.LoadStateAtSnapshot (old): %w", err)
	}
	newState, err := roomState.LoadStateAtSnapshot(ctx, newStateNID)
	if err != nil {
		return nil, fmt.Errorf("roomState.LoadStateAtSnapshot (new): %w", err)
	}
	removed, added := diffStateEntries(oldState, newState)

	result, adds, removes, err := r.describeRepair(ctx, roomInfo, updater, removed, added)
	if err != nil {
		return nil, err
	}
	result.DryRun = dryRun
	if dryRun {
		return result, nil
	}
	// Persist the repaired latest-event snapshots even if the aggregate state
	// is unchanged. Delay these writes until after the dry run check because
	// SQLite's updater does not have a transaction to roll them back.
	for _, latestState := range latestStates {
		if err = updater.SetState(ctx, latestState.EventNID, latestState.BeforeStateSnapshotNID); err != nil {
			return nil, fmt.Errorf("updater.SetState: %w", err)
		}
	}
	if len(result.Changes) == 0 {
		succeeded = true
		return result, nil
	}

	if err = updater.SetCurrentStateSnapshotNID(newStateNID); err != nil {
		return nil, fmt.Errorf("updater.SetCurrentStateSnapshotNID: %w", err)
	}
	if err = r.repairMemberships(ctx, roomID, roomInfo, updater, removed, added); err != nil {
		return nil, err
	}
	aclEvent, err := r.announceRepair(ctx, roomID, roomInfo, updater, latest, newState, adds, removes)
	if err != nil {
		return nil, err
	}

	succeeded = true
	if aclEvent != nil && r.Inputer.ACLs != nil {
		r.Inputer.ACLs.OnServerACLUpdate(tables.StrippedEvent{
			RoomID:       roomID,
			EventType:    acls.MRoomServerACL,
			ContentValue: string(aclEvent.Content()),
		})
	}
	return result, nil
}

// describeRepair names the keys that differ between the old and new state, and
// returns the event IDs that enter and leave the current state.
func (r *Admin) describeRepair(
	ctx context.Context,
	roomInfo *types.RoomInfo,
	updater *shared.RoomUpdater,
	removed, added []types.StateEntry,
) (result *api.RepairStateResult, adds, removes []string, err error) {
	result = &api.RepairStateResult{Changes: []api.RepairStateChange{}}
	changes := pairUpStateEntries(removed, added)
	var nids []types.EventNID
	for _, change := range changes {
		for _, nid := range []types.EventNID{change.removedEventNID, change.addedEventNID} {
			if nid != 0 {
				nids = append(nids, nid)
			}
		}
	}
	if len(nids) == 0 {
		return result, nil, nil, nil
	}
	events, err := updater.Events(ctx, roomInfo.RoomVersion, nids)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("updater.Events: %w", err)
	}
	byNID := make(map[types.EventNID]gomatrixserverlib.PDU, len(events))
	for _, event := range events {
		byNID[event.EventNID] = event.PDU
	}
	for _, change := range changes {
		var out api.RepairStateChange
		for _, nid := range []types.EventNID{change.removedEventNID, change.addedEventNID} {
			if nid == 0 {
				continue
			}
			event, ok := byNID[nid]
			if !ok || event.StateKey() == nil {
				return nil, nil, nil, fmt.Errorf("missing state event for event NID %d", nid)
			}
			out.Type, out.StateKey = event.Type(), *event.StateKey()
			if nid == change.removedEventNID {
				out.Old = event.EventID()
				removes = append(removes, out.Old)
			} else {
				out.New = event.EventID()
				adds = append(adds, out.New)
			}
		}
		result.Changes = append(result.Changes, out)
	}
	sort.Slice(result.Changes, func(i, j int) bool {
		a, b := result.Changes[i], result.Changes[j]
		if a.Type != b.Type {
			return a.Type < b.Type
		}
		return a.StateKey < b.StateKey
	})
	return result, adds, removes, nil
}

// announceRepair tells the other components how the current state changed. It
// is not announced as a new event, which would notify users and appservices of
// an old message again, and nothing is sent to other servers. It returns the new
// server ACL event, if the repair brought one.
func (r *Admin) announceRepair(
	ctx context.Context,
	roomID string,
	roomInfo *types.RoomInfo,
	updater *shared.RoomUpdater,
	latest []types.StateAtEventAndReference,
	newState []types.StateEntry,
	adds, removes []string,
) (aclEvent gomatrixserverlib.PDU, err error) {
	newest := latest[0]
	for i := range latest {
		if latest[i].EventNID > newest.EventNID {
			newest = latest[i]
		}
	}
	events, err := updater.EventsFromIDs(ctx, roomInfo, adds)
	if err != nil {
		return nil, fmt.Errorf("updater.EventsFromIDs: %w", err)
	}
	for _, event := range events {
		if event.Type() == acls.MRoomServerACL && event.StateKeyEquals("") {
			aclEvent = event.PDU
		}
	}

	visibility := gomatrixserverlib.HistoryVisibilityShared
	// The new current state may not yet be visible outside the updater's
	// transaction. Read its history visibility directly from the repaired state.
	for _, entry := range newState {
		if entry.EventTypeNID != types.MRoomHistoryVisibilityNID || entry.EventStateKeyNID != types.EmptyStateKeyNID {
			continue
		}
		visEvents, loadErr := updater.Events(ctx, roomInfo.RoomVersion, []types.EventNID{entry.EventNID})
		if loadErr != nil {
			return nil, fmt.Errorf("updater.Events (history visibility): %w", loadErr)
		}
		if len(visEvents) != 1 {
			return nil, fmt.Errorf("missing history visibility event for event NID %d", entry.EventNID)
		}
		if v, visErr := visEvents[0].HistoryVisibility(); visErr == nil {
			visibility = v
		}
		break
	}

	err = r.Inputer.OutputProducer.ProduceRoomEvents(roomID, []api.OutputEvent{{
		Type: api.OutputTypeRepairedState,
		RepairedState: &api.OutputRepairedState{
			RoomID:               roomID,
			LatestEventID:        newest.EventID,
			AddsStateEventIDs:    adds,
			RemovesStateEventIDs: removes,
			HistoryVisibility:    visibility,
		},
	}})
	if err != nil {
		return nil, fmt.Errorf("r.Inputer.OutputProducer.ProduceRoomEvents: %w", err)
	}
	return aclEvent, nil
}
