// Copyright 2025 Jackmaninov
// Copyright 2025 Patrick Schratz
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/internal/helpers"
	"codefloe.com/pat-s/zendrite/roomserver/state"
	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
	"codefloe.com/pat-s/zendrite/roomserver/types"
)

// UpdateStateAfterResync updates the current state and memberships after a partial state resync.
// This is called after state events have been stored as outliers via SendStateAsOutliers.
// It creates a new state snapshot from the stored events, calculates the state delta,
// updates the membership table, and notifies downstream components (syncapi).
//
// StateEventIDs are the event IDs of the state events that were fetched during resync.
// AnchorStateIDs, if any, are the state before the join that started the partial
// state; the events received since then get their stored state recomputed from it.
//
// Returns localLeftJoin=true if at least one local user transitioned out of join
// during this resync. The caller should invoke scheduleAutoPurgeIfEmpty after
// the transaction has committed (i.e. after this function returns successfully).
//
//nolint:gocyclo
func (r *Inputer) UpdateStateAfterResync(ctx context.Context, roomID string, stateEventIDs, anchorStateIDs, expectedLatestEventIDs []string) (localLeftJoin bool, roomInfo *types.RoomInfo, err error) {
	logger := logrus.WithFields(logrus.Fields{
		"room_id":           roomID,
		"state_event_count": len(stateEventIDs),
		"trace":             "partial_state_resync",
	})
	logger.Info("Updating current state after partial state resync")

	// Get room info — assign into named return so the caller can use it.
	roomInfo, err = r.DB.RoomInfo(ctx, roomID)
	if err != nil {
		return false, nil, fmt.Errorf("r.DB.RoomInfo: %w", err)
	}
	if roomInfo == nil {
		return false, nil, fmt.Errorf("room %s not found", roomID)
	}

	// Non-rejected state entries form the snapshot we actually apply.
	var stateEntries []types.StateEntry
	stateEntries, err = r.DB.StateEntriesForEventIDs(ctx, stateEventIDs, true)
	if err != nil {
		return false, nil, fmt.Errorf("r.DB.StateEntriesForEventIDs: %w", err)
	}

	// Present entries (rejected included) measure completeness. The resync fetch
	// step guarantees every advertised state event is stored, so a shortfall
	// here means events are genuinely absent from the DB (a truncated fetch
	// worth retrying, issue #247) rather than merely rejected.
	var presentEntries []types.StateEntry
	presentEntries, err = r.DB.StateEntriesForEventIDs(ctx, stateEventIDs, false)
	if err != nil {
		return false, nil, fmt.Errorf("r.DB.StateEntriesForEventIDs (present): %w", err)
	}

	// Debug: Count EventTypeNIDs in loaded state entries
	loadedEventTypeNIDCounts := make(map[types.EventTypeNID]int)
	loadedMemberCount := 0
	for _, entry := range stateEntries {
		loadedEventTypeNIDCounts[entry.EventTypeNID]++
		if entry.EventTypeNID == types.MRoomMemberNID {
			loadedMemberCount++
		}
	}

	logger.WithFields(logrus.Fields{
		"state_entries":          len(stateEntries),
		"loaded_member_events":   loadedMemberCount,
		"loaded_type_nid_counts": loadedEventTypeNIDCounts,
	}).Debug("Loaded state entries from event IDs with EventTypeNID breakdown")

	// A resync must materialize every state event that /state_ids advertised
	// before we replace the room's current state with it. If any requested ID is
	// absent from the DB entirely (a fetch/store failure), the new snapshot (and
	// every count derived from it, such as joined members) would be truncated.
	// Committing that is exactly what leaves the member count stuck low and
	// clears the partial-state flag so it never self-corrects (issue #247).
	// Refuse to proceed: returning an error keeps the room in partial state and
	// lets the federation resync worker retry (against another server, with
	// backoff) instead of persisting a corrupt snapshot.
	//
	// Completeness is measured against *present* entries, not the non-rejected
	// snapshot: an event that is stored but rejected (an unverifiable signature)
	// is materialized as far as it ever will be, so it must not keep us looping.
	if distinctRequested, incomplete := resyncStateIncomplete(stateEventIDs, len(presentEntries)); incomplete {
		logger.WithFields(logrus.Fields{
			"requested_state_events": distinctRequested,
			"present_state_events":   len(presentEntries),
			"loaded_state_events":    len(stateEntries),
			"loaded_member_events":   loadedMemberCount,
		}).Error("Resync is missing state events entirely; refusing to apply truncated state")
		return false, roomInfo, fmt.Errorf(
			"resync state incomplete: %d of %d requested state events absent from the database",
			distinctRequested-len(presentEntries), distinctRequested,
		)
	}

	// Any requested events that are present but rejected cannot enter a
	// non-rejected snapshot. Step 2 of the resync already re-fetched them to
	// retry verification; those still rejected have a signature we cannot verify
	// (e.g. a signing key we cannot fetch) and are applied best-effort by
	// excluding them rather than looping on them forever.
	if rejectedExcluded := len(presentEntries) - len(stateEntries); rejectedExcluded > 0 {
		logger.WithField("rejected_state_events_excluded", rejectedExcluded).
			Warn("Applying resync state without locally-rejected state events; their signatures could not be verified")
	}

	if len(stateEntries) == 0 {
		// Nothing was requested (uniqueRequested is also empty); genuine no-op.
		logger.Warn("No state entries found for resync, skipping state update")
		return false, roomInfo, nil
	}

	// Deduplicate state entries (in case of duplicates)
	stateEntries = types.DeduplicateStateEntries(stateEntries)

	// Get the room updater (for transaction and locking)
	var succeeded bool
	var updater *shared.RoomUpdater
	updater, err = r.DB.GetRoomUpdater(ctx, roomInfo)
	if err != nil {
		return false, nil, fmt.Errorf("r.DB.GetRoomUpdater: %w", err)
	}
	defer sqlutil.EndTransactionWithCheck(updater, &succeeded, &err)

	// Get current state snapshot NID
	oldStateNID := updater.CurrentStateSnapshotNID()
	if !sameEventIDs(expectedLatestEventIDs, latestEventIDsFromUpdater(updater.LatestEvents())) {
		return false, roomInfo, api.ErrResyncFrontierChanged
	}

	logger.WithField("old_state_nid", oldStateNID).Debug("Got old state snapshot NID")

	// MSC3706 Fix: Preserve local member events from the old state.
	// The remote server's /state response doesn't include our local user's join event,
	// so we need to merge it into the new state snapshot. Without this, the local user's
	// join would be lost when we replace the state, breaking membership table updates.
	roomState := state.NewStateResolution(updater, roomInfo, r.Queryer)
	var newlyRejected []string
	var newlyAccepted []*acceptedWindowEvent
	recomputed := false
	recomputeIncomplete := false
	if len(anchorStateIDs) > 0 {
		var skipped []string
		recomputed, skipped, newlyRejected, newlyAccepted, err = r.recomputeStateSinceJoin(ctx, updater, &roomState, roomInfo, anchorStateIDs)
		if err != nil {
			return false, nil, err
		}
		if len(skipped) > 0 {
			// An event whose ancestor we cannot obtain never gets a recomputed state, so
			// the latest states are incomplete. Retrying cannot help; use the fetched
			// state for the snapshot instead.
			logger.WithField("skipped_events", skipped).
				Warn("Could not recompute the state of every event received during the partial state; using the fetched state")
			recomputed = false
		}
		recomputeIncomplete = !recomputed
	}
	var oldStateEntries []types.StateEntry
	oldStateEntries, err = roomState.LoadStateAtSnapshot(ctx, oldStateNID)
	if err != nil {
		return false, nil, fmt.Errorf("roomState.LoadStateAtSnapshot: %w", err)
	}

	// The remote /state response reflects the room *before* our join, so for our
	// own (local) users it can only carry a stale membership (e.g. our pre-join
	// invite). Resolve which overlapping old-state member events target local
	// users; those must override the remote state rather than be regressed by it.
	overlapping := overlappingOldMembers(stateEntries, oldStateEntries)
	localOldMemberNIDs := make(map[types.EventNID]bool)
	if len(overlapping) > 0 {
		nids := make([]types.EventNID, len(overlapping))
		for i := range overlapping {
			nids[i] = overlapping[i].EventNID
		}
		var events []types.Event
		events, err = r.DB.Events(ctx, roomInfo.RoomVersion, nids)
		if err != nil {
			return false, nil, fmt.Errorf("r.DB.Events: %w", err)
		}
		for i := range overlapping {
			if ev, ok := helpers.EventMap(events).Lookup(overlapping[i].EventNID); ok && r.isLocalTarget(ctx, ev) {
				localOldMemberNIDs[overlapping[i].EventNID] = true
			}
		}
	}

	var keptLocalMembers int
	stateEntries, keptLocalMembers = reconcileResyncMembers(stateEntries, oldStateEntries, localOldMemberNIDs)
	if keptLocalMembers > 0 {
		logger.WithField("preserved_local_members", keptLocalMembers).
			Info("Preserved local member events in new state snapshot")
	}

	// Deduplicate again after adding local member events
	stateEntries = types.DeduplicateStateEntries(stateEntries)

	// Create a new state snapshot from the merged state entries
	var newStateNID types.StateSnapshotNID
	computedFromLatest := false
	if recomputed {
		// recomputeStateSinceJoin gave every latest event the state it would have
		// with the full room state, so resolving across all forward extremities
		// gives the room's current state without losing a branch.
		latestStates, stateErr := updater.StateAtEventIDs(ctx, expectedLatestEventIDs)
		if stateErr != nil {
			return false, nil, fmt.Errorf("updater.StateAtEventIDs: %w", stateErr)
		}
		if len(latestStates) == len(expectedLatestEventIDs) && !hasUnknownState(latestStates) {
			for i := range latestStates {
				logger.WithFields(logrus.Fields{
					"event_nid":        latestStates[i].EventNID,
					"before_state_nid": latestStates[i].BeforeStateSnapshotNID,
					"state_key_nid":    latestStates[i].EventStateKeyNID,
					"rejected":         latestStates[i].IsRejected,
				}).Info("Latest event state used to build the snapshot after partial state resync")
			}
			newStateNID, err = r.flatStateAfterEvents(ctx, updater, &roomState, roomInfo, latestStates)
			if err != nil {
				return false, nil, fmt.Errorf("roomState.CalculateAndStoreStateAfterEvents: %w", err)
			}
			computedFromLatest = true
		} else {
			unknown := make([]string, 0, len(expectedLatestEventIDs))
			for i, state := range latestStates {
				if i < len(expectedLatestEventIDs) && state.BeforeStateSnapshotNID == 0 {
					unknown = append(unknown, expectedLatestEventIDs[i])
				}
			}
			if len(latestStates) < len(expectedLatestEventIDs) {
				unknown = append(unknown, expectedLatestEventIDs[len(latestStates):]...)
			}
			logger.WithFields(logrus.Fields{
				"latest_events":   expectedLatestEventIDs,
				"unknown_states":  unknown,
				"computed_length": len(latestStates),
			}).Error("Not every latest event has a known state after recomputing; falling back to the fetched state")
		}
	}
	if !computedFromLatest {
		newStateNID, err = updater.AddState(ctx, roomInfo.RoomNID, stateEntries)
		if err != nil {
			return false, nil, fmt.Errorf("updater.AddState: %w", err)
		}
	}

	logger.WithFields(logrus.Fields{
		"computed_from_latest":  computedFromLatest,
		"recomputed_since_join": recomputed,
		"new_state_nid":         newStateNID,
		"latest_event_count":    len(expectedLatestEventIDs),
	}).Info("Created new state snapshot for partial state resync")
	r.logResyncStateMemberships(ctx, logger, &roomState, roomInfo, newStateNID)

	// Calculate the state delta between old and new snapshots
	// Note: roomState was already created above for LoadStateAtSnapshot
	var removed, added []types.StateEntry
	removed, added, err = roomState.DifferenceBetweeenStateSnapshots(ctx, oldStateNID, newStateNID)
	if err != nil {
		return false, nil, fmt.Errorf("roomState.DifferenceBetweeenStateSnapshots: %w", err)
	}

	// Debug: Count EventTypeNIDs in added slice
	eventTypeNIDCounts := make(map[types.EventTypeNID]int)
	memberCount := 0
	for _, entry := range added {
		eventTypeNIDCounts[entry.EventTypeNID]++
		if entry.EventTypeNID == types.MRoomMemberNID {
			memberCount++
		}
	}

	logger.WithFields(logrus.Fields{
		"removed":               len(removed),
		"added":                 len(added),
		"added_member_events":   memberCount,
		"event_type_nid_counts": eventTypeNIDCounts,
		"MRoomMemberNID":        types.MRoomMemberNID,
	}).Debug("Calculated state delta with EventTypeNID breakdown")

	// MSC3706 Fix: Ensure all membership events in the new state have corresponding
	// membership rows, not just those in the state delta. This handles the case where
	// a membership event (e.g., the local user's join) was stored during partial state
	// join but the membership table was never updated because the event was treated
	// as an outlier.
	//
	// We need to process ALL membership events from the fetched state, not just
	// those that differ from the old state snapshot.
	addedMemberKeys := make(map[types.EventStateKeyNID]bool)
	for _, entry := range added {
		if entry.EventTypeNID == types.MRoomMemberNID {
			addedMemberKeys[entry.EventStateKeyNID] = true
		}
	}

	// Add membership events from stateEntries that aren't already in added
	// When the snapshot was computed from the latest events, the fetched state is the
	// state at the join, so a member who left since would be reset to their old join.
	repairEntries := stateEntries
	if computedFromLatest {
		repairEntries, err = roomState.LoadStateAtSnapshot(ctx, newStateNID)
		if err != nil {
			return false, nil, fmt.Errorf("roomState.LoadStateAtSnapshot (new state): %w", err)
		}
	}
	membershipEntriesAdded := 0
	for _, entry := range repairEntries {
		if entry.EventTypeNID == types.MRoomMemberNID && !addedMemberKeys[entry.EventStateKeyNID] {
			added = append(added, entry)
			addedMemberKeys[entry.EventStateKeyNID] = true
			membershipEntriesAdded++
		}
	}

	if membershipEntriesAdded > 0 {
		logger.WithField("membership_entries_added", membershipEntriesAdded).
			Info("Added membership events from full state to ensure membership rows exist")
	}

	// Update memberships based on the state delta plus any missing membership events
	var outputEvents []api.OutputEvent
	if len(removed) > 0 || len(added) > 0 {
		// Count membership changes that will be processed
		memberChanges := 0
		for _, entry := range added {
			if entry.EventTypeNID == types.MRoomMemberNID {
				memberChanges++
			}
		}
		for _, entry := range removed {
			if entry.EventTypeNID == types.MRoomMemberNID {
				memberChanges++
			}
		}
		logger.WithField("member_changes_to_process", memberChanges).Debug("About to update memberships")

		var resyncLeft bool
		outputEvents, resyncLeft, err = r.UpdateMemberships(ctx, updater, removed, added)
		if err != nil {
			return false, nil, fmt.Errorf("r.UpdateMemberships: %w", err)
		}
		if resyncLeft {
			localLeftJoin = true
		}
		logger.WithFields(logrus.Fields{
			"output_events":  len(outputEvents),
			"member_changes": memberChanges,
		}).Debug("Updated memberships (output_events are for retired invites only)")
	}

	// Update the current state snapshot in the room
	// We need to use SetLatestEvents, but we want to keep the latest events unchanged
	// Just update the state snapshot NID
	latestEvents := updater.LatestEvents()
	if len(latestEvents) == 0 {
		// This shouldn't happen for a room with events, but handle gracefully
		logger.Warn("No latest events found for room, skipping state snapshot update")
		succeeded = true
		return localLeftJoin, roomInfo, nil
	}

	// Get the last event NID that was sent
	lastEventNID := latestEvents[0].EventNID
	for _, latest := range latestEvents {
		if latest.EventNID > lastEventNID {
			lastEventNID = latest.EventNID
		}
	}

	// Update the latest events with the new state snapshot
	if err = updater.SetLatestEvents(roomInfo.RoomNID, latestEvents, lastEventNID, newStateNID); err != nil {
		return false, nil, fmt.Errorf("updater.SetLatestEvents: %w", err)
	}

	// The resync only replaces the room's current state. The latest events still
	// carry the partial state they were stored with, and every later event's
	// state is calculated from them, so fill in what they are missing.
	// Otherwise each recalculation drops resync-only members again.
	// When the snapshot was computed from the latest events, recomputeStateSinceJoin
	// already gave each of them its state with the full room state, and the fetched
	// state would only bring back what that recomputation replaced or rejected.
	var repairSkipped int
	if !computedFromLatest {
		// The updater's latest events still carry the state NIDs they had when it
		// was opened; recomputeStateSinceJoin may have stored new ones since.
		var current []types.StateAtEventAndReference
		current, err = refreshLatestEventStates(ctx, updater, latestEvents)
		if err != nil {
			return false, nil, err
		}
		var repaired int
		repaired, repairSkipped, err = repairExtremityState(ctx, updater, &roomState, roomInfo.RoomNID, current, stateEntries)
		if err != nil {
			return false, nil, fmt.Errorf("repairExtremityState: %w", err)
		}
		if repaired > 0 {
			logger.WithField("repaired_extremities", repaired).Info("Filled in partial state at forward extremities")
		}
	}

	// MSC3706 State Epoch Fix: Record the state snapshot NID after resync completes.
	// This marks the current state as the "authoritative" state from the partial state resync.
	// When processing events later, we use this to detect and suppress state regressions
	// caused by out-of-order events that reference older positions in the DAG.
	if err = updater.UpdateResyncStateNID(roomInfo.RoomNID, newStateNID); err != nil {
		return false, nil, fmt.Errorf("updater.UpdateResyncStateNID: %w", err)
	}
	// The migration trigger flags the room when resync_state_nid changes.
	// Clearing here is intentional and must stay after UpdateResyncStateNID,
	// in the same transaction, or the room stays flagged forever.
	if repairSkipped == 0 && !recomputeIncomplete {
		if err = updater.ClearResyncRepairPending(roomInfo.RoomNID); err != nil {
			return false, nil, fmt.Errorf("updater.ClearResyncRepairPending: %w", err)
		}
	}

	logger.WithField("resync_state_nid", newStateNID).Debug("Recorded resync state NID to prevent state regressions")

	// Events that the full state showed to be rejected have to leave the views downstream
	if len(newlyRejected) > 0 {
		outputEvents = append(outputEvents, api.OutputEvent{
			Type:           api.OutputTypeRejectedEvents,
			RejectedEvents: &api.OutputRejectedEvents{RoomID: roomID, EventIDs: newlyRejected},
		})
	}

	// Events that were only rejected because the partial state was incomplete
	// are now accepted. The sync API may have dropped their backward marker
	// while the roomserver held them as rejected, so send them downstream to be
	// stored: writing one removes the markers that cite it and restores the
	// history behind the gap. Each carries the history visibility from before
	// it, so events are not exposed under a wider rule than applied then.
	for _, accepted := range newlyAccepted {
		outputEvents = append(outputEvents, api.OutputEvent{
			Type: api.OutputTypeOldRoomEvent,
			OldRoomEvent: &api.OutputOldRoomEvent{
				Event:             accepted.event,
				HistoryVisibility: accepted.historyVisibility,
			},
		})
	}

	// Emit output events to notify downstream components about membership changes
	if len(outputEvents) > 0 {
		if err = r.OutputProducer.ProduceRoomEvents(roomID, outputEvents); err != nil {
			return false, nil, fmt.Errorf("r.OutputProducer.ProduceRoomEvents: %w", err)
		}
		logger.WithField("output_events", len(outputEvents)).Debug("Produced output events for membership changes")
	}

	succeeded = true

	logger.WithFields(logrus.Fields{
		"old_state_nid": oldStateNID,
		"new_state_nid": newStateNID,
		"removed":       len(removed),
		"added":         len(added),
	}).Info("Successfully updated current state after partial state resync")

	return localLeftJoin, roomInfo, nil
}

// logResyncStateMemberships reports the membership events in the new current
// state for local users. Together with the membership-row log in UpdateMemberships
// it tells a wrong state snapshot apart from a wrong membership table update.
func (r *Inputer) logResyncStateMemberships(
	ctx context.Context,
	logger *logrus.Entry,
	roomState *state.StateResolution,
	roomInfo *types.RoomInfo,
	stateNID types.StateSnapshotNID,
) {
	if !logger.Logger.IsLevelEnabled(logrus.DebugLevel) {
		return
	}
	entries, err := roomState.LoadStateAtSnapshot(ctx, stateNID)
	if err != nil {
		logger.WithError(err).Warn("Could not load the new state snapshot to log its memberships")
		return
	}
	var members []types.StateEntry
	var eventNIDs []types.EventNID
	var stateKeyNIDs []types.EventStateKeyNID
	for _, entry := range entries {
		if entry.EventTypeNID != types.MRoomMemberNID {
			continue
		}
		members = append(members, entry)
		eventNIDs = append(eventNIDs, entry.EventNID)
		stateKeyNIDs = append(stateKeyNIDs, entry.EventStateKeyNID)
	}
	if len(members) == 0 {
		return
	}
	stateKeys, err := r.DB.EventStateKeys(ctx, stateKeyNIDs)
	if err != nil {
		logger.WithError(err).Warn("Could not resolve state keys in the new state snapshot")
		return
	}
	events, err := r.DB.Events(ctx, roomInfo.RoomVersion, eventNIDs)
	if err != nil {
		logger.WithError(err).Warn("Could not load the membership events in the new state snapshot")
		return
	}
	eventMap := helpers.EventMap(events)
	for _, entry := range members {
		ev, ok := eventMap.Lookup(entry.EventNID)
		if !ok {
			continue
		}
		membership, membershipErr := ev.Membership()
		if membershipErr != nil {
			continue
		}
		logger.WithFields(logrus.Fields{
			"user":       stateKeys[entry.EventStateKeyNID],
			"event_id":   ev.EventID(),
			"event_nid":  entry.EventNID,
			"membership": membership,
		}).Debug("Membership in the state snapshot after partial state resync")
	}
}

func latestEventIDsFromUpdater(latest []types.StateAtEventAndReference) []string {
	ids := make([]string, len(latest))
	for i := range latest {
		ids[i] = latest[i].EventID
	}
	return ids
}

func sameEventIDs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, id := range a {
		seen[id]++
	}
	for _, id := range b {
		if seen[id] == 0 {
			return false
		}
		seen[id]--
	}
	return true
}

// resyncStateIncomplete reports whether the state entries loaded for a resync
// fail to cover every distinct requested state event ID. The loaded argument is
// the number of entries StateEntriesForEventIDs returned for requestedIDs;
// because that query returns at most one row per (present, non-rejected) event
// ID, a loaded count below the number of *distinct* requested IDs means some
// events were missing from the DB or rejected. The requestedIDs slice is
// deduplicated first so that a repeated ID in the /state_ids response cannot be
// mistaken for a shortfall. It also returns the distinct requested count for
// logging. See issue #247.
func resyncStateIncomplete(requestedIDs []string, loaded int) (distinctRequested int, incomplete bool) {
	seen := make(map[string]struct{}, len(requestedIDs))
	for _, id := range requestedIDs {
		seen[id] = struct{}{}
	}
	return len(seen), loaded < len(seen)
}

// overlappingOldMembers returns the member events from oldState whose state key
// is also present as a *different* member event in remoteState. These are the
// candidates whose target locality must be resolved before deciding whether the
// remote /state's (older) version may replace ours.
func overlappingOldMembers(remoteState, oldState []types.StateEntry) []types.StateEntry {
	remoteMembers := make(map[types.StateKeyTuple]types.EventNID)
	for _, e := range remoteState {
		if e.EventTypeNID == types.MRoomMemberNID {
			remoteMembers[e.StateKeyTuple] = e.EventNID
		}
	}
	var out []types.StateEntry
	for _, e := range oldState {
		if e.EventTypeNID != types.MRoomMemberNID {
			continue
		}
		if nid, ok := remoteMembers[e.StateKeyTuple]; ok && nid != e.EventNID {
			out = append(out, e)
		}
	}
	return out
}

// How often RepairResyncedRooms tries a room, and how long it waits between tries.
const (
	resyncRepairAttempts   = 3
	resyncRepairRetryDelay = 100 * time.Millisecond
)

// RepairResyncedRooms repairs the forward extremity state of rooms that
// completed a partial state resync before UpdateStateAfterResync repaired it
// itself. The guard against state regressions kept their current state
// correct, so it is what the extremities are filled in from. Each room is
// repaired once; a failure leaves it flagged for the next start.
func (r *Inputer) RepairResyncedRooms(ctx context.Context) error {
	roomNIDs, err := r.DB.ResyncRepairPendingRooms(ctx)
	if err != nil {
		return fmt.Errorf("list rooms awaiting resync repair: %w", err)
	}
	if len(roomNIDs) == 0 {
		return nil
	}
	repairedRooms := 0
	for _, roomNID := range roomNIDs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var repaired int
		var rerr error
		for attempt := 0; attempt < resyncRepairAttempts; attempt++ {
			repaired, rerr = r.repairResyncedRoom(ctx, roomNID)
			if rerr == nil {
				break
			}
			if attempt < resyncRepairAttempts-1 {
				time.Sleep(resyncRepairRetryDelay)
			}
		}
		if rerr != nil {
			// Leave the marker set so the next start tries again, but do not
			// let one room stop the whole server from starting.
			logrus.WithError(rerr).WithField("room_nid", roomNID).Warn("Failed to repair forward extremities of resynced room; leaving it flagged")
			continue
		}
		if repaired > 0 {
			repairedRooms++
		}
	}
	logrus.WithFields(logrus.Fields{
		"rooms":          len(roomNIDs),
		"repaired_rooms": repairedRooms,
	}).Info("Repaired forward extremities of previously resynced rooms")
	return nil
}

// repairResyncedRoom fills in the state before the room's forward extremities
// from its current state and clears its repair flag, returning how many
// extremities it changed.
func (r *Inputer) repairResyncedRoom(ctx context.Context, roomNID types.RoomNID) (repaired int, err error) {
	roomInfo, err := r.DB.RoomInfoByNID(ctx, roomNID)
	if err != nil {
		return 0, fmt.Errorf("r.DB.RoomInfoByNID: %w", err)
	}
	if roomInfo == nil || roomInfo.IsStub() {
		return 0, nil
	}
	// A room back in partial state has a resync of its own coming, which
	// repairs the extremities from complete state; its current state is
	// partial now, so it must not be used.
	partial, err := r.DB.IsRoomPartialState(ctx, roomNID)
	if err != nil {
		return 0, fmt.Errorf("r.DB.IsRoomPartialState: %w", err)
	}

	var succeeded bool
	updater, err := r.DB.GetRoomUpdater(ctx, roomInfo)
	if err != nil {
		return 0, fmt.Errorf("r.DB.GetRoomUpdater: %w", err)
	}
	defer sqlutil.EndTransactionWithCheck(updater, &succeeded, &err)

	if partial {
		// A new resync will repair this room from its fetched state. Leave the
		// marker set until that resync commits.
		succeeded = true
		return 0, nil
	}
	roomState := state.NewStateResolution(updater, roomInfo, r.Queryer)
	resyncStateNID, err := updater.SelectResyncStateNID(roomNID)
	if err != nil {
		return 0, fmt.Errorf("updater.SelectResyncStateNID: %w", err)
	}
	var resyncState []types.StateEntry
	resyncState, err = roomState.LoadStateAtSnapshot(ctx, resyncStateNID)
	if err != nil {
		return 0, fmt.Errorf("roomState.LoadStateAtSnapshot (resync state): %w", err)
	}
	var skipped int
	repaired, skipped, err = repairExtremityState(ctx, updater, &roomState, roomNID, updater.LatestEvents(), resyncState)
	if err != nil {
		return 0, fmt.Errorf("repairExtremityState: %w", err)
	}
	if skipped > 0 {
		// An extremity with no before-state snapshot cannot be repaired from
		// the resync state without inventing state for an unknown branch.
		logrus.WithFields(logrus.Fields{
			"room_nid": roomNID,
			"skipped":  skipped,
		}).Warn("Leaving resynced room flagged: extremities with unknown prior state")
		succeeded = true
		return repaired, nil
	}
	if err = updater.ClearResyncRepairPending(roomNID); err != nil {
		return 0, fmt.Errorf("updater.ClearResyncRepairPending: %w", err)
	}
	succeeded = true
	return repaired, nil
}

// refreshLatestEventStates returns latest with each event's before-state NID
// read again from the events table, within the updater's transaction.
func refreshLatestEventStates(
	ctx context.Context, updater *shared.RoomUpdater, latest []types.StateAtEventAndReference,
) ([]types.StateAtEventAndReference, error) {
	ids := latestEventIDsFromUpdater(latest)
	states, err := updater.StateAtEventIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("updater.StateAtEventIDs: %w", err)
	}
	byNID := make(map[types.EventNID]types.StateSnapshotNID, len(states))
	for i := range states {
		byNID[states[i].EventNID] = states[i].BeforeStateSnapshotNID
	}
	out := slices.Clone(latest)
	for i := range out {
		if nid, ok := byNID[out[i].EventNID]; ok {
			out[i].BeforeStateSnapshotNID = nid
		}
	}
	return out, nil
}

// repairExtremityState fills in the state stored before each forward extremity
// with the resync state entries for keys it lacks, and returns how many
// extremities it changed. Keys the extremity already has are kept, since they
// can be newer than the resync state.
func repairExtremityState(
	ctx context.Context, updater *shared.RoomUpdater, roomState *state.StateResolution,
	roomNID types.RoomNID, latestEvents []types.StateAtEventAndReference, resyncState []types.StateEntry,
) (repaired, skipped int, err error) {
	// A shared source snapshot cannot establish which missing tuples were in
	// each unrelated branch's past. Do not write them into multiple concurrent
	// extremities, where federation /state would serve them as history.
	if len(latestEvents) > 1 {
		logrus.WithField("room_nid", roomNID).Info("Skipping state repair of multiple forward extremities from one shared resync snapshot")
		return 0, 0, nil
	}
	for _, latest := range latestEvents {
		if latest.BeforeStateSnapshotNID == 0 {
			// We do not know this extremity's prior state, so copying the
			// resync state into it would invent a branch state.
			skipped++
			continue
		}
		have, lerr := roomState.LoadStateAtSnapshot(ctx, latest.BeforeStateSnapshotNID)
		if lerr != nil {
			return repaired, skipped, fmt.Errorf("roomState.LoadStateAtSnapshot: %w", lerr)
		}
		missing := missingStateEntries(have, resyncState)
		if latest.IsStateEvent() {
			// A source snapshot may contain the extremity's post-event value.
			// Never add that value to its before-state.
			missing = withoutStateTuple(missing, latest.StateKeyTuple)
		}
		if len(missing) == 0 {
			continue
		}
		stateNID, err := updater.AddStateDelta(ctx, roomNID, latest.BeforeStateSnapshotNID, missing)
		if errors.Is(err, types.ErrNoStateHAMT) {
			full := append(append([]types.StateEntry(nil), have...), missing...)
			stateNID, err = updater.AddState(ctx, roomNID, types.DeduplicateStateEntries(full))
		}
		if err != nil {
			return repaired, skipped, fmt.Errorf("updater.AddState: %w", err)
		}
		if err = updater.SetState(ctx, latest.EventNID, stateNID); err != nil {
			return repaired, skipped, fmt.Errorf("updater.SetState: %w", err)
		}
		repaired++
	}
	return repaired, skipped, nil
}

func withoutStateTuple(entries []types.StateEntry, excluded types.StateKeyTuple) []types.StateEntry {
	out := entries[:0]
	for _, entry := range entries {
		if entry.StateKeyTuple != excluded {
			out = append(out, entry)
		}
	}
	return out
}

// missingStateEntries returns the entries of resyncState whose state keys do
// not appear in have.
func missingStateEntries(have, resyncState []types.StateEntry) []types.StateEntry {
	keys := make(map[types.StateKeyTuple]struct{}, len(have))
	for _, e := range have {
		keys[e.StateKeyTuple] = struct{}{}
	}
	var missing []types.StateEntry
	for _, e := range resyncState {
		if _, ok := keys[e.StateKeyTuple]; !ok {
			missing = append(missing, e)
		}
	}
	return missing
}

// reconcileResyncMembers merges membership state for a partial-state resync.
// RemoteState is the state fetched from the remote server (which reflects the
// room *before* our join); oldState is our current state. It returns remoteState
// adjusted so that:
//   - member events present in oldState but absent from remoteState are kept, and
//   - member events present in both but differing are taken from oldState when the
//     old event's NID is in localOldMemberNIDs (a local user, whose membership the
//     remote /state must not be allowed to regress, e.g. join -> stale invite).
//
// The second return value is the number of member events taken from oldState.
func reconcileResyncMembers(
	remoteState, oldState []types.StateEntry,
	localOldMemberNIDs map[types.EventNID]bool,
) ([]types.StateEntry, int) {
	memberPos := make(map[types.StateKeyTuple]int)
	for i, e := range remoteState {
		if e.EventTypeNID == types.MRoomMemberNID {
			memberPos[e.StateKeyTuple] = i
		}
	}

	kept := 0
	for _, e := range oldState {
		if e.EventTypeNID != types.MRoomMemberNID {
			continue
		}
		pos, ok := memberPos[e.StateKeyTuple]
		if !ok {
			// Absent from the remote state - keep ours.
			remoteState = append(remoteState, e)
			memberPos[e.StateKeyTuple] = len(remoteState) - 1
			kept++
			continue
		}
		if remoteState[pos].EventNID != e.EventNID && localOldMemberNIDs[e.EventNID] {
			remoteState[pos] = e
			kept++
		}
	}
	return remoteState, kept
}
