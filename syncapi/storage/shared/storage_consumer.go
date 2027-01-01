// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"codefloe.com/pat-s/zendrite/internal/depth"
	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// Database is a temporary struct until we have made syncserver.go the same for both pq/sqlite
// For now this contains the shared functions.
type Database struct {
	DB                      *sql.DB
	Writer                  sqlutil.Writer
	Invites                 tables.Invites
	Peeks                   tables.Peeks
	AccountData             tables.AccountData
	OutputEvents            tables.Events
	Topology                tables.Topology
	CurrentRoomState        tables.CurrentRoomState
	BackwardExtremities     tables.BackwardsExtremities
	SendToDevice            tables.SendToDevice
	Filter                  tables.Filter
	Receipts                tables.Receipts
	Memberships             tables.Memberships
	NotificationData        tables.NotificationData
	Ignores                 tables.Ignores
	Presence                tables.Presence
	Relations               tables.Relations
	SlidingSync             tables.SlidingSync
	SlidingSyncRoomMetadata tables.SlidingSyncRoomMetadata
	UnPartialStatedRooms    tables.UnPartialStatedRooms
	StickyEvents            tables.StickyEvents
}

func (d *Database) NewDatabaseSnapshot(ctx context.Context) (*DatabaseTransaction, error) {
	txn, err := d.DB.BeginTx(ctx, &sql.TxOptions{
		// Set the isolation level so that we see a snapshot of the database.
		// In PostgreSQL repeatable read transactions will see a snapshot taken
		// at the first query, and since the transaction is read-only it can't
		// run into any serialization errors.
		// https://www.postgresql.org/docs/9.5/static/transaction-iso.html#XACT-REPEATABLE-READ
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return nil, err
	}
	return &DatabaseTransaction{
		Database: d,
		ctx:      ctx,
		txn:      txn,
	}, nil
}

// NewDatabaseReader returns a handle which reads without a transaction: each
// query borrows a pool connection only while it runs. Use it where reads are
// mixed with calls which need a connection of their own, such as roomserver
// queries. Holding a snapshot across those deadlocks the pool once every
// connection is held by such a caller. The reads do not share a snapshot.
func (d *Database) NewDatabaseReader(ctx context.Context) *DatabaseTransaction {
	return &DatabaseTransaction{Database: d, ctx: ctx}
}

func (d *Database) NewDatabaseTransaction(ctx context.Context) (*DatabaseTransaction, error) {
	txn, err := d.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &DatabaseTransaction{
		Database: d,
		ctx:      ctx,
		txn:      txn,
	}, nil
}

func (d *Database) HasStateDelta(ctx context.Context, eventID string) (bool, error) {
	return d.OutputEvents.HasStateDelta(ctx, eventID)
}

func (d *Database) Events(ctx context.Context, eventIDs []string) ([]*rstypes.HeaderedEvent, error) {
	streamEvents, err := d.OutputEvents.SelectEvents(ctx, nil, eventIDs, nil, false)
	if err != nil {
		return nil, err
	}

	// We don't include a device here as we only include transaction IDs in
	// incremental syncs.
	return d.StreamEventsToEvents(ctx, nil, streamEvents, nil), nil
}

// EventsWithDevice looks up events and annotates the device's transaction ID
// on events the device sent, as required by GET /rooms/{roomId}/event/{eventId}.
func (d *Database) EventsWithDevice(
	ctx context.Context, device *userapi.Device, eventIDs []string, rsAPI api.SyncRoomserverAPI,
) ([]*rstypes.HeaderedEvent, error) {
	streamEvents, err := d.OutputEvents.SelectEvents(ctx, nil, eventIDs, nil, false)
	if err != nil {
		return nil, err
	}
	return d.StreamEventsToEvents(ctx, device, streamEvents, rsAPI), nil
}

func (d *Database) StreamEventsToEvents(ctx context.Context, device *userapi.Device, in []types.StreamEvent, rsAPI api.SyncRoomserverAPI) []*rstypes.HeaderedEvent {
	out := make([]*rstypes.HeaderedEvent, len(in))
	for i := 0; i < len(in); i++ {
		out[i] = in[i].HeaderedEvent
		if device != nil && in[i].TransactionID != nil {
			userID, err := spec.NewUserID(device.UserID, true)
			if err != nil {
				logrus.WithFields(logrus.Fields{
					"event_id": out[i].EventID(),
				}).WithError(err).Warnf("Failed to add transaction ID to event")
				continue
			}
			deviceSenderID, err := rsAPI.QuerySenderIDForUser(ctx, in[i].RoomID(), *userID)
			if err != nil || deviceSenderID == nil {
				logrus.WithFields(logrus.Fields{
					"event_id": out[i].EventID(),
				}).WithError(err).Warnf("Failed to add transaction ID to event")
				continue
			}
			if *deviceSenderID != in[i].SenderID() {
				continue
			}
			// Delayed events (MSC4140) carry their delay ID, under its stable
			// and unstable keys, which every device of the sender may see,
			// instead of a transaction ID.
			fields := []string{"transaction_id"}
			if in[i].TransactionID.SessionID == api.DelayedEventSessionID {
				fields = []string{"delay_id", `org\.matrix\.msc4140\.delay_id`} // sjson paths
			} else if device.SessionID != in[i].TransactionID.SessionID {
				continue
			}
			for _, field := range fields {
				if err = out[i].SetUnsignedField(field, in[i].TransactionID.TransactionID); err != nil {
					logrus.WithFields(logrus.Fields{
						"event_id": out[i].EventID(),
					}).WithError(err).Warnf("Failed to add transaction ID to event")
				}
			}
		}
	}
	return out
}

// AddInviteEvent stores a new invite event for a user.
// If the invite was successfully stored this returns the stream ID it was stored at.
// Returns an error if there was a problem communicating with the database.
func (d *Database) AddInviteEvent(
	ctx context.Context, inviteEvent *rstypes.HeaderedEvent,
) (sp types.StreamPosition, active bool, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sp, active, err = d.Invites.InsertInviteEvent(ctx, txn, inviteEvent)
		return err
	})
	return
}

// RetireInviteEvent removes an old invite event from the database.
// Returns an error if there was a problem communicating with the database.
func (d *Database) RetireInviteEvent(
	ctx context.Context, inviteEventID, roomID string,
) (sp types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sp, err = d.Invites.DeleteInviteEvent(ctx, txn, inviteEventID, roomID)
		return err
	})
	return
}

// AddPeek tracks the fact that a user has started peeking.
// If the peek was successfully stored this returns the stream ID it was stored at.
// Returns an error if there was a problem communicating with the database.
func (d *Database) AddPeek(
	ctx context.Context, roomID, userID, deviceID string,
) (sp types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sp, err = d.Peeks.InsertPeek(ctx, txn, roomID, userID, deviceID)
		return err
	})
	return
}

// DeletePeek tracks the fact that a user has stopped peeking from the specified
// device. If the peeks was successfully deleted this returns the stream ID it was
// stored at. Returns an error if there was a problem communicating with the database.
func (d *Database) DeletePeek(
	ctx context.Context, roomID, userID, deviceID string,
) (sp types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sp, err = d.Peeks.DeletePeek(ctx, txn, roomID, userID, deviceID)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		sp = 0
		err = nil
	}
	return
}

// DeletePeeks tracks the fact that a user has stopped peeking from all devices
// If the peeks was successfully deleted this returns the stream ID it was stored at.
// Returns an error if there was a problem communicating with the database.
func (d *Database) DeletePeeks(
	ctx context.Context, roomID, userID string,
) (sp types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sp, err = d.Peeks.DeletePeeks(ctx, txn, roomID, userID)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		sp = 0
		err = nil
	}
	return
}

// UpsertAccountData keeps track of new or updated account data, by saving the type
// of the new/updated data, and the user ID and room ID the data is related to (empty)
// room ID means the data isn't specific to any room)
// If no data with the given type, user ID and room ID exists in the database,
// creates a new row, else update the existing one
// Returns an error if there was an issue with the upsert.
func (d *Database) UpsertAccountData(
	ctx context.Context, userID, roomID, dataType string,
) (sp types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sp, err = d.AccountData.InsertAccountData(ctx, txn, userID, roomID, dataType)
		return err
	})
	return
}

// handleBackwardExtremities adds this event as a backwards extremity if and only if we do not have all of
// the events listed in the event's 'prev_events'. This function also updates the backwards extremities table
// to account for the fact that the given event is no longer a backwards extremity, but may be marked as such.
// This function should always be called within a sqlutil.Writer for safety in SQLite.
func (d *Database) handleBackwardExtremities(ctx context.Context, txn *sql.Tx, ev *rstypes.HeaderedEvent) error {
	if err := d.BackwardExtremities.DeleteBackwardExtremity(ctx, txn, ev.RoomID().String(), ev.EventID()); err != nil {
		return err
	}

	// Check if we have all of the event's previous events. If an event is
	// missing, add it to the room's backward extremities.
	prevEvents, err := d.OutputEvents.SelectEvents(ctx, txn, ev.PrevEventIDs(), nil, false)
	if err != nil {
		return err
	}
	var found bool
	for _, eID := range ev.PrevEventIDs() {
		found = false
		for _, prevEv := range prevEvents {
			if eID == prevEv.EventID() {
				found = true
			}
		}

		// If the event is missing, consider it a backward extremity.
		if !found {
			if err = d.BackwardExtremities.InsertsBackwardExtremity(ctx, txn, ev.RoomID().String(), ev.EventID(), eID); err != nil {
				return err
			}
		}
	}

	return nil
}

// repairLateParentTopology raises the stored descendants of ev when ev arrived
// after them. InsertEventInTopology already lifted ev above its own stored
// parents, which can put ev above children that were placed before that lift.
// The backward-extremity table identifies those children cheaply; the room's
// topology is read only when they exist so descendants below their parents are
// included in the repair traversal.
func (d *Database) repairLateParentTopology(
	ctx context.Context, txn *sql.Tx, ev *rstypes.HeaderedEvent,
) error {
	roomID := ev.RoomID().String()
	children, err := d.BackwardExtremities.SelectEventsReferencingPrevEvent(ctx, txn, roomID, ev.EventID())
	if err != nil {
		return err
	}
	if len(children) == 0 {
		return nil
	}

	stored, err := d.Topology.SelectRoomEventTopology(ctx, txn, roomID, 0)
	if err != nil {
		return err
	}
	positions := make(map[string]types.StreamPosition, len(stored))
	events := make(map[string]*rstypes.HeaderedEvent, len(stored))
	childEdges := make(map[string][]string, len(stored))
	for _, entry := range stored {
		eventID := entry.Event.EventID()
		positions[eventID] = entry.Position
		events[eventID] = entry.Event
		for _, prevEventID := range entry.Event.PrevEventIDs() {
			childEdges[prevEventID] = append(childEdges[prevEventID], eventID)
		}
	}

	// Find the complete descendant set. The marker only identifies direct
	// children; their descendants have no missing-edge marker of their own.
	affected := make(map[string]struct{})
	queue := append([]string(nil), children...)
	for len(queue) > 0 {
		eventID := queue[0]
		queue = queue[1:]
		if _, seen := affected[eventID]; seen {
			continue
		}
		if _, exists := events[eventID]; !exists {
			continue
		}
		if eventID == ev.EventID() {
			return fmt.Errorf("late-parent topology contains a cycle through %s", eventID)
		}
		affected[eventID] = struct{}{}
		queue = append(queue, childEdges[eventID]...)
	}

	// Process descendants in parent-first order. A child may already have a
	// higher position than the late parent while one of its own descendants is
	// lower, so every reachable node must be visited even when it doesn't move.
	indegree := make(map[string]int, len(affected))
	for eventID := range affected {
		for _, prevEventID := range events[eventID].PrevEventIDs() {
			if _, isAffected := affected[prevEventID]; isAffected {
				indegree[eventID]++
			}
		}
	}
	ready := make([]string, 0, len(affected))
	for eventID := range affected {
		if indegree[eventID] == 0 {
			ready = append(ready, eventID)
		}
	}
	processed := 0
	for len(ready) > 0 {
		eventID := ready[0]
		ready = ready[1:]
		processed++
		event := events[eventID]
		currentPosition := positions[eventID]
		nextPosition := currentPosition
		if wireDepth := types.StreamPosition(depth.Clamp(event.Depth())); wireDepth > nextPosition {
			nextPosition = wireDepth
		}
		for _, prevEventID := range event.PrevEventIDs() {
			parentPosition, exists := positions[prevEventID]
			if !exists {
				continue
			}
			if parentPosition == types.StreamPosition(1<<63-1) {
				return fmt.Errorf("topological position overflow after parent %s", prevEventID)
			}
			if afterParent := parentPosition + 1; afterParent > nextPosition {
				nextPosition = afterParent
			}
		}
		if nextPosition > currentPosition {
			err = d.Topology.UpdateEventPosition(ctx, txn, eventID, nextPosition)
			if err != nil {
				return err
			}
			// The membership table copies the topological position of the
			// event that last changed a membership, so move it too.
			if event.Type() == spec.MRoomMember {
				if err = d.Memberships.UpdateMembershipTopologicalPos(ctx, txn, event.RoomID().String(), eventID, nextPosition); err != nil {
					return err
				}
			}
			positions[eventID] = nextPosition
		}
		for _, childID := range childEdges[eventID] {
			if _, isAffected := affected[childID]; !isAffected {
				continue
			}
			indegree[childID]--
			if indegree[childID] == 0 {
				ready = append(ready, childID)
			}
		}
	}
	if processed != len(affected) {
		return fmt.Errorf("late-parent topology contains a cycle in %d descendants", len(affected)-processed)
	}
	return nil
}

func (d *Database) PurgeBackwardExtremitiesForEvent(ctx context.Context, roomID, prevEventID string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.BackwardExtremities.DeleteBackwardExtremity(ctx, txn, roomID, prevEventID)
	})
}

func (d *Database) PurgeBackwardExtremitiesForEvents(ctx context.Context, roomID string, prevEventIDs []string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		for _, prevEventID := range prevEventIDs {
			if err := d.BackwardExtremities.DeleteBackwardExtremity(ctx, txn, roomID, prevEventID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (d *Database) WriteEvent(
	ctx context.Context,
	ev *rstypes.HeaderedEvent,
	addStateEvents []*rstypes.HeaderedEvent,
	addStateEventIDs, removeStateEventIDs []string,
	transactionID *api.TransactionID, excludeFromSync bool,
	historyVisibility gomatrixserverlib.HistoryVisibility, purgePrevEventIDs ...string,
) (pduPosition types.StreamPosition, returnErr error) {
	return d.writeEvent(ctx, ev, addStateEvents, addStateEventIDs, removeStateEventIDs, transactionID,
		excludeFromSync, historyVisibility, nil, purgePrevEventIDs...)
}

func (d *Database) WriteOldEvent(
	ctx context.Context,
	ev *rstypes.HeaderedEvent,
	historyVisibility gomatrixserverlib.HistoryVisibility,
	classifier tables.EventSyncClassifier,
	purgePrevEventIDs ...string,
) (types.StreamPosition, error) {
	return d.writeEvent(ctx, ev, nil, nil, nil, nil, false, historyVisibility, classifier, purgePrevEventIDs...)
}

// WriteEventWithRewrite applies a state-rewriting room event and evaluates
// its delta against the room's current state under the same room-serialized
// transaction, so a newer state event cannot commit between the comparison
// and the write.
func (d *Database) WriteEventWithRewrite(
	ctx context.Context,
	msg *api.OutputNewRoomEvent,
	addStateEvents []*rstypes.HeaderedEvent,
	excludeFromSync bool,
	purgePrevEventIDs ...string,
) (pduPosition types.StreamPosition, returnErr error) {
	ev := msg.Event
	roomID := ev.RoomID().String()
	returnErr = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		var err error
		if err = d.Topology.LockRoomTopology(ctx, txn, roomID); err != nil {
			return fmt.Errorf("d.Topology.LockRoomTopology: %w", err)
		}
		if msg.RewritesState {
			applied, err := d.OutputEvents.HasStateDeltaTx(ctx, txn, ev.EventID())
			if err != nil {
				return fmt.Errorf("d.OutputEvents.HasStateDeltaTx: %w", err)
			}
			current, err := d.CurrentRoomState.SelectRoomStateEventIDs(ctx, txn, roomID)
			if err != nil {
				return fmt.Errorf("d.CurrentRoomState.SelectRoomStateEventIDs: %w", err)
			}
			applyStateRewrite(msg, applied, current)
			if msg.RewritesState {
				// A full rewrite with no state to diff against (for example a
				// federated join) replaces the stored state.
				if err = d.CurrentRoomState.DeleteRoomStateForRoom(ctx, txn, roomID); err != nil {
					return fmt.Errorf("d.CurrentRoomState.DeleteRoomStateForRoom: %w", err)
				}
			}
		}
		wanted := make(map[string]bool, len(msg.AddsStateEventIDs))
		for _, eventID := range msg.AddsStateEventIDs {
			wanted[eventID] = true
		}
		filteredStateEvents := make([]*rstypes.HeaderedEvent, 0, len(msg.AddsStateEventIDs))
		for _, event := range addStateEvents {
			if wanted[event.EventID()] {
				filteredStateEvents = append(filteredStateEvents, event)
				delete(wanted, event.EventID())
			}
		}
		if len(wanted) > 0 {
			return fmt.Errorf("%w: %d missing for %s", types.ErrStateEventsNotLoaded, len(wanted), ev.EventID())
		}
		err = d.writeEventTx(ctx, txn, ev, filteredStateEvents,
			msg.AddsStateEventIDs, msg.RemovesStateEventIDs, msg.TransactionID,
			excludeFromSync, msg.HistoryVisibility, nil, &pduPosition, purgePrevEventIDs...)
		return err
	})
	return pduPosition, returnErr
}

func applyStateRewrite(msg *api.OutputNewRoomEvent, applied bool, current []string) {
	if applied {
		msg.AddsStateEventIDs = nil
		msg.RemovesStateEventIDs = nil
		msg.RewritesState = false
		return
	}
	if len(current) == 0 {
		// Nothing to compare with, as on a federated join: keep the rewrite.
		return
	}
	have := make(map[string]bool, len(current))
	for _, eventID := range current {
		have[eventID] = true
	}
	next := make(map[string]bool, len(msg.AddsStateEventIDs))
	adds := make([]string, 0)
	for _, eventID := range msg.AddsStateEventIDs {
		next[eventID] = true
		if !have[eventID] {
			adds = append(adds, eventID)
		}
	}
	removes := make([]string, 0)
	for _, eventID := range current {
		if !next[eventID] {
			removes = append(removes, eventID)
		}
	}
	logrus.WithFields(logrus.Fields{
		"room_id":    msg.Event.RoomID().String(),
		"event_id":   msg.Event.EventID(),
		"rewrites":   len(msg.AddsStateEventIDs),
		"adds_state": len(adds),
		"removes":    len(removes),
	}).Debug("Writing a state rewrite as the difference from the current sync API state")
	msg.AddsStateEventIDs = adds
	msg.RemovesStateEventIDs = removes
	// Record an empty rewrite too. A later delivery must not turn it into
	// a nonempty delta after the room has moved on.
	if len(adds) == 0 && len(removes) == 0 {
		msg.RemovesStateEventIDs = nil
	}
	msg.RewritesState = false
}

func (d *Database) writeEvent(
	ctx context.Context,
	ev *rstypes.HeaderedEvent,
	addStateEvents []*rstypes.HeaderedEvent,
	addStateEventIDs, removeStateEventIDs []string,
	transactionID *api.TransactionID,
	excludeFromSync bool,
	historyVisibility gomatrixserverlib.HistoryVisibility,
	classifier tables.EventSyncClassifier,
	purgePrevEventIDs ...string,
) (pduPosition types.StreamPosition, returnErr error) {
	returnErr = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		var err error
		if err = d.Topology.LockRoomTopology(ctx, txn, ev.RoomID().String()); err != nil {
			return fmt.Errorf("d.Topology.LockRoomTopology: %w", err)
		}
		err = d.writeEventTx(ctx, txn, ev, addStateEvents, addStateEventIDs, removeStateEventIDs,
			transactionID, excludeFromSync, historyVisibility, classifier, &pduPosition, purgePrevEventIDs...)
		return err
	})
	return pduPosition, returnErr
}

func (d *Database) writeEventTx(
	ctx context.Context,
	txn *sql.Tx,
	ev *rstypes.HeaderedEvent,
	addStateEvents []*rstypes.HeaderedEvent,
	addStateEventIDs, removeStateEventIDs []string,
	transactionID *api.TransactionID,
	excludeFromSync bool,
	historyVisibility gomatrixserverlib.HistoryVisibility,
	classifier tables.EventSyncClassifier,
	pduPosition *types.StreamPosition,
	purgePrevEventIDs ...string,
) error {
	{
		var err error
		if classifier != nil {
			state := &DatabaseTransaction{Database: d, ctx: ctx, txn: txn}
			if excludeFromSync, err = classifier(ctx, state); err != nil {
				return fmt.Errorf("%w: %s: %w", tables.ErrEventSyncClassification, ev.EventID(), err)
			}
		}
		ev.Visibility = historyVisibility
		// A backfilled event can receive its first state delta after clients
		// have synced past its original position. Keep only one topology row
		// when the output table assigns it a new stream position.
		var previous types.StreamPosition
		if addStateEventIDs != nil || len(removeStateEventIDs) > 0 {
			_, previous, err = d.Topology.SelectPositionInTopology(ctx, txn, ev.EventID())
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		pos, written, err := d.OutputEvents.InsertEvent(
			ctx, txn, ev, addStateEventIDs, removeStateEventIDs, transactionID, excludeFromSync, historyVisibility,
		)
		if err != nil {
			return fmt.Errorf("d.OutputEvents.InsertEvent: %w", err)
		}
		*pduPosition = pos
		if previous != 0 && previous != pos {
			if err = d.Topology.DeleteEventFromTopology(ctx, txn, ev.EventID()); err != nil {
				return err
			}
		}
		var topoPosition types.StreamPosition
		if topoPosition, err = d.Topology.InsertEventInTopology(ctx, txn, ev, pos); err != nil {
			return fmt.Errorf("d.Topology.InsertEventInTopology: %w", err)
		}
		// A parent can arrive after its children. InsertEventInTopology lifts
		// the parent above any stored ancestor, but the children were placed
		// before that lift. Their backward-extremity rows still name them here,
		// before handleBackwardExtremities deletes those rows below.
		if err = d.repairLateParentTopology(ctx, txn, ev); err != nil {
			return fmt.Errorf("d.repairLateParentTopology: %w", err)
		}

		if err = d.handleBackwardExtremities(ctx, txn, ev); err != nil {
			return fmt.Errorf("d.handleBackwardExtremities: %w", err)
		}
		// Remove the gaps that can never be backfilled in the same transaction
		// that records them. A sync snapshot may see this event as soon as it
		// commits, and a marker left until after the commit would make it drop
		// the earlier events of the same response.
		// Derive previous events already present in the sync timeline from this
		// transaction. The consumer's roomserver checks can be stale by the time
		// a retry runs, and a concurrent backfill may have stored the event.
		storedPrevEvents, err := d.OutputEvents.SelectEvents(ctx, txn, ev.PrevEventIDs(), nil, false)
		if err != nil {
			return fmt.Errorf("d.OutputEvents.SelectEvents: %w", err)
		}
		purgePrevIDs := make(map[string]struct{}, len(purgePrevEventIDs)+len(storedPrevEvents))
		for _, prevEventID := range purgePrevEventIDs {
			purgePrevIDs[prevEventID] = struct{}{}
		}
		for _, prevEvent := range storedPrevEvents {
			purgePrevIDs[prevEvent.EventID()] = struct{}{}
		}
		for prevEventID := range purgePrevIDs {
			if err = d.BackwardExtremities.DeleteBackwardExtremity(ctx, txn, ev.RoomID().String(), prevEventID); err != nil {
				return fmt.Errorf("d.BackwardExtremities.DeleteBackwardExtremity: %w", err)
			}
		}

		// A sync request reads every committed event, including one the
		// consumer has not finished processing. Store the relation with the
		// event, so that /relations has it as soon as /sync returns the event.
		if err = d.insertRelation(ctx, txn, ev); err != nil {
			return fmt.Errorf("%w: %w", types.ErrStoreRelation, err)
		}

		if len(addStateEvents) == 0 && len(removeStateEventIDs) == 0 {
			// Nothing to do, the event may have just been a message event.
			return nil
		}
		if !written {
			// The event already had its state delta applied when it was first
			// written. Reapplying this delivery would overwrite later changes
			// such as a membership event that arrived after it.
			return nil
		}
		for i := range addStateEvents {
			addStateEvents[i].Visibility = historyVisibility
		}
		return d.updateRoomState(ctx, txn, removeStateEventIDs, addStateEvents, *pduPosition, topoPosition)
	}
}

func (d *Database) UpdateUnredactedEventJSON(ctx context.Context, eventID string, expectedJSON []byte, event *rstypes.HeaderedEvent) (written bool, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		written, err = d.OutputEvents.UpdateUnredactedEventJSON(ctx, txn, eventID, expectedJSON, event)
		return err
	})
	if err != nil {
		// The row is only written if the transaction commits, so a failed
		// commit must not report the write as having happened.
		return false, err
	}
	return written, nil
}

func (d *Database) UpdateEventJSON(ctx context.Context, eventID string, event *rstypes.HeaderedEvent) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.OutputEvents.UpdateEventJSON(ctx, txn, eventID, event)
	})
}

// ReplaceEventJSON copies verified event fields into the existing sync API
// rows while retaining the unsigned metadata local to each row. Current state
// is updated only if the event is still current when this transaction runs.
func (d *Database) ReplaceEventJSON(ctx context.Context, eventID string, fetched *rstypes.HeaderedEvent, dryRun bool) (outputStatus, stateStatus, outputHash, stateHash string, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		outputRows, err := d.OutputEvents.SelectEvents(ctx, txn, []string{eventID}, nil, false)
		if err != nil {
			return err
		}
		if len(outputRows) > 0 {
			local := outputRows[0].HeaderedEvent
			if gjson.GetBytes(local.Unsigned(), "redacted_because").Exists() {
				outputStatus = "redacted"
			} else {
				merged, err := mergeFetchedEventWithLocalUnsigned(fetched, local)
				if err != nil {
					return fmt.Errorf("merge output event unsigned: %w", err)
				}
				outputHash, err = headeredEventHash(merged)
				if err != nil {
					return err
				}
				outputStatus = "would_update_output"
				if !dryRun {
					expected, err := json.Marshal(local)
					if err != nil {
						return err
					}
					written, err := d.OutputEvents.UpdateUnredactedEventJSON(ctx, txn, eventID, expected, merged)
					if err != nil {
						return err
					}
					if !written {
						check, checkErr := d.OutputEvents.SelectEvents(ctx, txn, []string{eventID}, nil, false)
						if checkErr != nil {
							return checkErr
						}
						switch {
						case len(check) == 0:
							outputStatus = "not_present"
						case gjson.GetBytes(check[0].Unsigned(), "redacted_because").Exists():
							outputStatus = "redacted"
						default:
							outputStatus = "write_skipped"
						}
					} else {
						stored, err := d.OutputEvents.SelectEvents(ctx, txn, []string{eventID}, nil, false)
						if err != nil {
							return fmt.Errorf("read back output event %s: %w", eventID, err)
						}
						if len(stored) != 1 {
							return fmt.Errorf("output event %s failed read-back verification", eventID)
						}
						if err := verifyRefetchedContent(eventID, stored[0].HeaderedEvent, fetched); err != nil {
							return err
						}
						if err := d.insertRelation(ctx, txn, merged); err != nil {
							return fmt.Errorf("index restored event relation %s: %w", eventID, err)
						}
						outputStatus = "updated_output"
					}
				}
			}
		} else {
			outputStatus = "not_present"
		}

		stateRows, err := d.CurrentRoomState.SelectEventsWithEventIDs(ctx, txn, []string{eventID})
		if err != nil {
			return err
		}
		if len(stateRows) > 0 && stateRows[0].EventID() == eventID {
			local := stateRows[0].HeaderedEvent
			if gjson.GetBytes(local.Unsigned(), "redacted_because").Exists() {
				stateStatus = "redacted"
				return nil
			}
			merged, err := mergeFetchedEventWithLocalUnsigned(fetched, local)
			if err != nil {
				return fmt.Errorf("merge current-state event unsigned: %w", err)
			}
			stateHash, err = headeredEventHash(merged)
			if err != nil {
				return err
			}
			stateStatus = "would_update_state"
			if !dryRun {
				expected, err := json.Marshal(local)
				if err != nil {
					return err
				}
				updated, err := d.CurrentRoomState.UpdateUnredactedEventJSON(ctx, txn, eventID, expected, merged)
				if err != nil {
					return err
				}
				if !updated {
					check, checkErr := d.CurrentRoomState.SelectEventsWithEventIDs(ctx, txn, []string{eventID})
					if checkErr != nil {
						return checkErr
					}
					switch {
					case len(check) == 0 || check[0].EventID() != eventID:
						stateStatus = "not_present"
					case gjson.GetBytes(check[0].Unsigned(), "redacted_because").Exists():
						stateStatus = "redacted"
					default:
						stateStatus = "write_skipped"
					}
					return nil
				}
				stored, err := d.CurrentRoomState.SelectEventsWithEventIDs(ctx, txn, []string{eventID})
				if err != nil {
					return fmt.Errorf("read back current-state event %s: %w", eventID, err)
				}
				if len(stored) != 1 {
					return fmt.Errorf("current-state event %s failed read-back verification", eventID)
				}
				if err := verifyRefetchedContent(eventID, stored[0].HeaderedEvent, fetched); err != nil {
					return err
				}
				stateStatus = "updated_state"
			}
		} else {
			stateStatus = "not_present"
		}
		return nil
	})
	if err != nil {
		return "error", "error", "", "", err
	}
	return outputStatus, stateStatus, outputHash, stateHash, nil
}

func headeredEventHash(event *rstypes.HeaderedEvent) (string, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:]), nil
}

func verifyRefetchedContent(eventID string, stored, fetched *rstypes.HeaderedEvent) error {
	roomVersion, err := gomatrixserverlib.GetRoomVersion(fetched.Version())
	if err != nil {
		return err
	}
	parsed, err := roomVersion.NewEventFromUntrustedJSON(stored.JSON())
	if err != nil {
		return fmt.Errorf("reparse stored event %s: %w", eventID, err)
	}
	if parsed.Redacted() || !bytes.Equal(parsed.Content(), fetched.Content()) {
		return fmt.Errorf("event %s failed read-back content-hash verification", eventID)
	}
	return nil
}

func mergeFetchedEventWithLocalUnsigned(fetched, local *rstypes.HeaderedEvent) (*rstypes.HeaderedEvent, error) {
	data := fetched.JSON()
	for _, key := range []string{"unsigned", "signatures"} {
		var localValue gjson.Result
		if key == "unsigned" {
			localValue = gjson.ParseBytes(local.Unsigned())
		} else {
			localValue = gjson.GetBytes(local.JSON(), key)
		}
		var err error
		if localValue.Exists() {
			data, err = sjson.SetRawBytes(data, key, []byte(localValue.Raw))
		} else if key == "unsigned" {
			data, err = sjson.DeleteBytes(data, key)
		}
		if err != nil {
			return nil, err
		}
	}
	version, err := gomatrixserverlib.GetRoomVersion(fetched.Version())
	if err != nil {
		return nil, err
	}
	// The source copy has already passed untrusted parsing and its hash check.
	// Trusted parsing here is needed to retain the row-local unsigned section,
	// which untrusted parsing deliberately strips.
	pdu, err := version.NewEventFromTrustedJSON(data, false)
	if err != nil {
		return nil, err
	}
	if (fetched.Version() == gomatrixserverlib.RoomVersionV1 || fetched.Version() == gomatrixserverlib.RoomVersionV2) &&
		!gjson.GetBytes(data, "signatures").IsObject() {
		return nil, fmt.Errorf("room version %s requires event signatures", fetched.Version())
	}
	if !bytes.Equal(pdu.Content(), fetched.Content()) {
		return nil, fmt.Errorf("merged event content changed")
	}
	return &rstypes.HeaderedEvent{PDU: pdu, Visibility: local.Visibility}, nil
}

// This function should always be called within a sqlutil.Writer for safety in SQLite.
func (d *Database) updateRoomState(
	ctx context.Context, txn *sql.Tx,
	removedEventIDs []string,
	addedEvents []*rstypes.HeaderedEvent,
	pduPosition types.StreamPosition,
	topoPosition types.StreamPosition,
) error {
	// remove first, then add, as we do not ever delete state, but do replace state which is a remove followed by an add.
	if err := d.CurrentRoomState.DeleteRoomStateByEventIDs(ctx, txn, removedEventIDs); err != nil {
		return fmt.Errorf("d.CurrentRoomState.DeleteRoomStateByEventIDs: %w", err)
	}

	upserts, members, err := stateUpserts(addedEvents)
	if err != nil {
		return err
	}
	if err = d.Memberships.UpsertMemberships(ctx, txn, members, pduPosition, topoPosition); err != nil {
		return fmt.Errorf("d.Memberships.UpsertMemberships: %w", err)
	}
	if err = d.CurrentRoomState.UpsertRoomStates(ctx, txn, upserts, pduPosition); err != nil {
		return fmt.Errorf("d.CurrentRoomState.UpsertRoomStates: %w", err)
	}
	return nil
}

// stateUpserts turns the state events among events into current state rows,
// and separately returns the m.room.member events, which also update the
// memberships table. Non-state events are skipped.
func stateUpserts(events []*rstypes.HeaderedEvent) ([]tables.StateUpsert, []*rstypes.HeaderedEvent, error) {
	upserts := make([]tables.StateUpsert, 0, len(events))
	var members []*rstypes.HeaderedEvent
	for _, event := range events {
		if event.StateKey() == nil {
			// ignore non state events
			continue
		}
		var membership *string
		if event.Type() == "m.room.member" {
			value, err := event.Membership()
			if err != nil {
				return nil, nil, fmt.Errorf("event.Membership: %w", err)
			}
			membership = &value
			members = append(members, event)
		}
		upserts = append(upserts, tables.StateUpsert{Event: event, Membership: membership})
	}
	return upserts, members, nil
}

func (d *Database) GetFilter(
	ctx context.Context, target *synctypes.Filter, localpart string, filterID string,
) error {
	return d.Filter.SelectFilter(ctx, nil, target, localpart, filterID)
}

func (d *Database) PutFilter(
	ctx context.Context, localpart string, filter *synctypes.Filter,
) (string, error) {
	var filterID string
	// InsertFilter looks the filter up before inserting it, so SQLite can
	// report SQLITE_BUSY when another writer holds the lock. Retry the whole
	// transaction.
	err := sqlutil.RetrySQLiteBusy(ctx, sqlutil.SQLiteLockRetryPolicy, func() error {
		return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) (insertErr error) {
			filterID, insertErr = d.Filter.InsertFilter(ctx, txn, filter, localpart)
			return insertErr
		})
	})
	return filterID, err
}

func (d *Database) RedactEvent(ctx context.Context, redactedEventID string, redactedBecause *rstypes.HeaderedEvent, querier api.QuerySenderIDAPI) error {
	redactedEvents, err := d.Events(ctx, []string{redactedEventID})
	if err != nil {
		return err
	}
	if len(redactedEvents) == 0 {
		logrus.WithField("event_id", redactedEventID).WithField("redaction_event", redactedBecause.EventID()).Warnf("missing redacted event for redaction")
		return nil
	}
	eventToRedact := redactedEvents[0].PDU
	redactionEvent := redactedBecause.PDU
	if err = eventutil.RedactEvent(ctx, redactionEvent, eventToRedact, querier); err != nil {
		return err
	}

	// Redaction clears the event ID from the PDU. Keep the original ID for
	// both the row lookup and the serialized event header.
	newEvent := &rstypes.HeaderedEvent{PDU: eventToRedact}
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		if err = d.OutputEvents.UpdateEventJSON(ctx, txn, redactedEventID, newEvent); err != nil {
			return err
		}
		// Redaction strips the sticky key, so the event stops being sticky.
		return d.StickyEvents.DeleteStickyEvent(ctx, txn, redactedEventID)
	})
	return err
}

// InsertStickyEvent adds an MSC4354 sticky event to the sticky events stream
// and returns its position, which an event already in the stream keeps. It
// first removes the events that have expired by now.
func (d *Database) InsertStickyEvent(
	ctx context.Context, roomID, eventID, sender string, expiresAt, now spec.Timestamp,
) (pos types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		if err = d.StickyEvents.DeleteExpiredStickyEvents(ctx, txn, now); err != nil {
			return fmt.Errorf("d.StickyEvents.DeleteExpiredStickyEvents: %w", err)
		}
		pos, err = d.StickyEvents.InsertStickyEvent(ctx, txn, roomID, eventID, sender, expiresAt)
		return err
	})
	return pos, err
}

// fetchStateEvents converts the set of event IDs into a set of events. It will fetch any which are missing from the database.
// Returns a map of room ID to list of events.
func (d *Database) fetchStateEvents(
	ctx context.Context, txn *sql.Tx,
	roomIDToEventIDSet map[string]map[string]bool,
	eventIDToEvent map[string]types.StreamEvent, rsAPI stateEventQuerier,
) (map[string][]types.StreamEvent, error) {
	stateBetween := make(map[string][]types.StreamEvent)
	missingEvents := make(map[string][]string)
	for roomID, ids := range roomIDToEventIDSet {
		events := stateBetween[roomID]
		for id, need := range ids {
			if !need {
				continue // deleted state
			}
			e, ok := eventIDToEvent[id]
			if ok {
				events = append(events, e)
			} else {
				m := missingEvents[roomID]
				m = append(m, id)
				missingEvents[roomID] = m
			}
		}
		stateBetween[roomID] = events
	}

	if len(missingEvents) > 0 {
		// This happens when add_state_ids has an event ID which is not in the provided range.
		// We need to explicitly fetch them.
		evs, err := d.fetchMissingStateEvents(ctx, txn, missingEvents, rsAPI)
		if err != nil {
			return nil, err
		}
		// Append the resolved events; unavailable events are reported by the fetcher.
		for _, ev := range evs {
			roomID := ev.RoomID().String()
			stateBetween[roomID] = append(stateBetween[roomID], ev)
		}
	}
	return stateBetween, nil
}

// fetchMissingStateEvents converts the given event IDs, keyed by the room they
// belong to, into events. Resolve older state from roomserver if it is no longer
// present in either sync table, and report any remaining gaps by room.
func (d *Database) fetchMissingStateEvents(
	ctx context.Context, txn *sql.Tx, roomIDToEventIDs map[string][]string, rsAPI stateEventQuerier,
) ([]types.StreamEvent, error) {
	total := 0
	for _, roomEventIDs := range roomIDToEventIDs {
		total += len(roomEventIDs)
	}
	eventIDs := make([]string, 0, total)
	eventIDToRoomID := make(map[string]string, total)
	for roomID, roomEventIDs := range roomIDToEventIDs {
		for _, eventID := range roomEventIDs {
			eventIDs = append(eventIDs, eventID)
			eventIDToRoomID[eventID] = roomID
		}
	}

	// Fetch from the events table first so we pick up the stream ID for the
	// event.
	events, err := d.OutputEvents.SelectEvents(ctx, txn, eventIDs, nil, false)
	if err != nil {
		return nil, err
	}

	have := map[string]bool{}
	for _, event := range events {
		have[event.EventID()] = true
	}
	var missing []string
	for _, eventID := range eventIDs {
		if !have[eventID] {
			missing = append(missing, eventID)
		}
	}
	if len(missing) == 0 {
		return events, nil
	}

	// If they are missing from the events table then they should be state
	// events that we received from outside the main event stream.
	// These should be in the room state table.
	stateEvents, err := d.CurrentRoomState.SelectEventsWithEventIDs(ctx, txn, missing)
	if err != nil {
		return nil, err
	}
	for _, event := range stateEvents {
		have[event.EventID()] = true
	}
	historicalIDs := make(map[string][]string)
	for _, eventID := range missing {
		if !have[eventID] {
			roomID := eventIDToRoomID[eventID]
			historicalIDs[roomID] = append(historicalIDs[roomID], eventID)
		}
	}
	historical, err := fetchHistoricalStateEvents(ctx, rsAPI, historicalIDs)
	if err != nil {
		return nil, err
	}
	stateEvents = append(stateEvents, historical...)
	for _, event := range historical {
		have[event.EventID()] = true
	}
	unresolvedPerRoom := map[string]int{}
	for _, eventID := range missing {
		if !have[eventID] {
			unresolvedPerRoom[eventIDToRoomID[eventID]]++
		}
	}
	if len(unresolvedPerRoom) > 0 {
		// Preserve partial responses for events absent even from roomserver.
		util.GetLogger(ctx).WithFields(logrus.Fields{
			"got":                len(stateEvents),
			"wanted":             len(missing),
			"unresolved_by_room": unresolvedPerRoom,
		}).Warn("Failed to map all event IDs to events")
	}

	events = append(events, stateEvents...)
	return events, nil
}

func (d *Database) StoreNewSendForDeviceMessage(
	ctx context.Context, userID, deviceID string, event gomatrixserverlib.SendToDeviceEvent,
) (newPos types.StreamPosition, err error) {
	j, err := json.Marshal(event)
	if err != nil {
		return 0, err
	}
	// Delegate the database write task to the SendToDeviceWriter. It'll guarantee
	// that we don't lock the table for writes in more than one place.
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		newPos, err = d.SendToDevice.InsertSendToDeviceMessage(
			ctx, txn, userID, deviceID, string(j),
		)
		return err
	})
	if err != nil {
		return 0, err
	}
	return newPos, nil
}

func (d *Database) CleanSendToDeviceUpdates(
	ctx context.Context,
	userID, deviceID string, before types.StreamPosition,
) (err error) {
	if err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.SendToDevice.DeleteSendToDeviceMessages(ctx, txn, userID, deviceID, before)
	}); err != nil {
		logrus.WithError(err).Errorf("Failed to clean up old send-to-device messages for user %q device %q", userID, deviceID)
		return err
	}
	return nil
}

// getMembershipFromEvent returns the value of content.membership iff the event is a state event
// with type 'm.room.member' and state_key of userID. Otherwise, an empty string is returned.
func getMembershipFromEvent(ctx context.Context, ev gomatrixserverlib.PDU, userID string, rsAPI api.SyncRoomserverAPI) (string, string) {
	if ev.StateKey() == nil || *ev.StateKey() == "" {
		return "", ""
	}
	fullUser, err := spec.NewUserID(userID, true)
	if err != nil {
		return "", ""
	}
	senderID, err := rsAPI.QuerySenderIDForUser(ctx, ev.RoomID(), *fullUser)
	if err != nil || senderID == nil {
		return "", ""
	}

	if ev.Type() != "m.room.member" || !ev.StateKeyEquals(string(*senderID)) {
		return "", ""
	}
	membership, err := ev.Membership()
	if err != nil {
		return "", ""
	}
	prevMembership := gjson.GetBytes(ev.Unsigned(), "prev_content.membership").Str
	return membership, prevMembership
}

// StoreReceipt stores user receipts.
func (d *Database) StoreReceipt(ctx context.Context, roomId, receiptType, userId, eventId, threadID string, timestamp spec.Timestamp) (pos types.StreamPosition, changed bool, err error) {
	// The lookup reads before the upsert writes. SQLite can report SQLITE_BUSY
	// when another writer holds the lock and the read transaction cannot be
	// upgraded, so retry the whole transaction, including the lookup.
	err = sqlutil.RetrySQLiteBusy(ctx, sqlutil.SQLiteLockRetryPolicy, func() error {
		pos = 0
		changed = false
		return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
			movesBackwards, checkErr := d.receiptMovesBackwards(ctx, txn, roomId, receiptType, userId, eventId, threadID)
			if checkErr != nil {
				return checkErr
			}
			if movesBackwards {
				// Keep the later receipt. A false changed result tells the consumer
				// not to advance or notify at an unrelated stream position.
				return nil
			}
			var upsertErr error
			pos, upsertErr = d.Receipts.UpsertReceipt(ctx, txn, roomId, receiptType, userId, eventId, threadID, timestamp)
			changed = upsertErr == nil
			return upsertErr
		})
	})
	if err != nil {
		return 0, false, err
	}
	return pos, changed, nil
}

// receiptMovesBackwards reports whether storing a receipt at eventID would move
// the user's existing receipt of that type and thread to an earlier event.
// Receipts for events not (yet) known to the sync API are never held back.
func (d *Database) receiptMovesBackwards(ctx context.Context, txn *sql.Tx, roomID, receiptType, userID, eventID, threadID string) (bool, error) {
	if receiptType != "m.read" && receiptType != "m.read.private" {
		return false, nil
	}
	current, err := d.Receipts.SelectUserReceiptEventID(ctx, txn, roomID, receiptType, userID, threadID)
	if err != nil {
		return false, err
	}
	if current == "" || current == eventID {
		return false, nil
	}
	currentDepth, currentPos, err := d.Topology.SelectPositionInTopology(ctx, txn, current)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	newDepth, newPos, err := d.Topology.SelectPositionInTopology(ctx, txn, eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return newDepth < currentDepth || (newDepth == currentDepth && newPos < currentPos), nil
}

func (d *Database) UpsertRoomUnreadNotificationCounts(ctx context.Context, userID string, data *eventutil.NotificationData) (pos types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		pos, err = d.NotificationData.UpsertRoomUnreadCounts(ctx, txn, userID, data)
		return err
	})
	return
}

func (d *Database) SelectContextEvent(ctx context.Context, roomID, eventID string) (int, rstypes.HeaderedEvent, error) {
	return d.OutputEvents.SelectContextEvent(ctx, nil, roomID, eventID)
}

func (d *Database) SelectContextBeforeEvent(ctx context.Context, id int, roomID string, filter *synctypes.RoomEventFilter) ([]*rstypes.HeaderedEvent, error) {
	return d.OutputEvents.SelectContextBeforeEvent(ctx, nil, id, roomID, filter)
}

func (d *Database) SelectContextAfterEvent(ctx context.Context, id int, roomID string, filter *synctypes.RoomEventFilter) (int, []*rstypes.HeaderedEvent, error) {
	return d.OutputEvents.SelectContextAfterEvent(ctx, nil, id, roomID, filter)
}

func (d *Database) IgnoresForUser(ctx context.Context, userID string) (*types.IgnoredUsers, error) {
	return d.Ignores.SelectIgnores(ctx, nil, userID)
}

func (d *Database) UpdateIgnoresForUser(ctx context.Context, userID string, ignores *types.IgnoredUsers) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.Ignores.UpsertIgnores(ctx, txn, userID, ignores)
	})
}

func (d *Database) UpdatePresence(ctx context.Context, userID string, presence types.Presence, statusMsg *string, lastActiveTS spec.Timestamp, fromSync bool) (types.StreamPosition, error) {
	var pos types.StreamPosition
	var err error
	_ = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		pos, err = d.Presence.UpsertPresence(ctx, txn, userID, statusMsg, presence, lastActiveTS, fromSync)
		return nil
	})
	return pos, err
}

func (d *Database) GetPresences(ctx context.Context, userIDs []string) ([]*types.PresenceInternal, error) {
	return d.Presence.GetPresenceForUsers(ctx, nil, userIDs)
}

func (d *Database) SelectMembershipForUser(ctx context.Context, roomID, userID string, pos int64) (membership string, topologicalPos int64, err error) {
	return d.Memberships.SelectMembershipForUser(ctx, nil, roomID, userID, pos)
}

// SelectMembershipForUserAtStreamPosition returns the latest retained membership
// and its event ID at or before streamPos in sync stream order. No matching row
// returns "leave" without an error; other database errors propagate.
func (d *Database) SelectMembershipForUserAtStreamPosition(ctx context.Context, roomID, userID string, streamPos int64) (membership, eventID string, err error) {
	return d.Memberships.SelectMembershipForUserAtStreamPosition(ctx, nil, roomID, userID, streamPos)
}

func (d *Database) SelectRoomEventsAfterID(ctx context.Context, roomID string, afterID types.StreamPosition, limit int) ([]types.StreamEvent, error) {
	return d.OutputEvents.SelectRoomEventsAfterID(ctx, nil, roomID, afterID, limit)
}

func (d *Database) ReIndex(ctx context.Context, limit, afterID int64) (map[int64]rstypes.HeaderedEvent, error) {
	return d.OutputEvents.ReIndex(ctx, nil, limit, afterID, []string{
		spec.MRoomName,
		spec.MRoomTopic,
		"m.room.message",
	})
}

func (d *Database) UpdateRelations(ctx context.Context, event *rstypes.HeaderedEvent) error {
	if relationOf(event) == nil {
		return nil
	}
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.insertRelation(ctx, txn, event)
	})
}

// relationOf returns the relation that event declares, or nil if it declares
// none that is stored. Redactions are not stored as relations.
func relationOf(event *rstypes.HeaderedEvent) *gomatrixserverlib.RelatesTo {
	// No need to unmarshal if the event is a redaction
	if event.Type() == spec.MRoomRedaction {
		return nil
	}
	var content gomatrixserverlib.RelationContent
	if err := json.Unmarshal(event.Content(), &content); err != nil {
		logrus.WithError(err).Error("unable to unmarshal relation content")
		return nil
	}
	if content.Relations == nil || content.Relations.EventID == "" || content.Relations.RelationType == "" {
		return nil
	}
	return content.Relations
}

// insertRelation stores the relation that event declares, if any.
func (d *Database) insertRelation(ctx context.Context, txn *sql.Tx, event *rstypes.HeaderedEvent) error {
	relation := relationOf(event)
	if relation == nil {
		return nil
	}
	return d.Relations.InsertRelation(
		ctx, txn, event.RoomID().String(), relation.EventID,
		event.EventID(), event.Type(), relation.RelationType,
	)
}

func (d *Database) RedactRelations(ctx context.Context, roomID, redactedEventID string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.Relations.DeleteRelation(ctx, txn, roomID, redactedEventID)
	})
}

func (d *Database) SelectMemberships(
	ctx context.Context,
	roomID string, pos types.TopologyToken,
	membership, notMembership *string,
) (eventIDs []string, err error) {
	return d.Memberships.SelectMemberships(ctx, nil, roomID, pos, membership, notMembership)
}

// Sliding Sync methods implementation.

// ===== Phase 10: New Sliding Sync Methods with Delta Tracking =====.

func (d *Database) GetOrCreateConnection(ctx context.Context, userID, deviceID, connID string) (connectionKey int64, err error) {
	// Look up the connection outside a transaction so inserting a missing row
	// doesn't need to upgrade a SQLite read transaction to a write transaction.
	conn, err := d.SlidingSync.SelectConnectionByIDs(ctx, nil, userID, deviceID, connID)
	if err != nil {
		return 0, err
	}
	if conn != nil {
		return conn.ConnectionKey, nil
	}

	// If another request creates the same connection after the lookup, the
	// unique constraint resolves the race. A write-first transaction can wait
	// for SQLite's busy timeout without hitting the read-to-write upgrade case.
	err = sqlutil.RetrySQLiteBusy(ctx, sqlutil.SQLiteLockRetryPolicy, func() error {
		return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
			var insertErr error
			connectionKey, insertErr = d.SlidingSync.InsertConnection(ctx, txn, userID, deviceID, connID, time.Now().UnixMilli())
			return insertErr
		})
	})
	if sqlutil.IsUniqueConstraintViolationErr(err) {
		insertErr := err
		conn, err = d.SlidingSync.SelectConnectionByIDs(ctx, nil, userID, deviceID, connID)
		if err != nil {
			return 0, err
		}
		if conn != nil {
			return conn.ConnectionKey, nil
		}
		return 0, insertErr
	}
	if err != nil {
		return 0, err
	}
	return connectionKey, nil
}

func (d *Database) CreateConnectionPosition(ctx context.Context, connectionKey int64) (connectionPosition int64, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		createdTS := time.Now().UnixMilli()
		var insertErr error
		connectionPosition, insertErr = d.SlidingSync.InsertConnectionPosition(ctx, txn, connectionKey, createdTS)
		return insertErr
	})
	return connectionPosition, err
}

func (d *Database) MarkConnectionPositionComplete(ctx context.Context, connectionKey, connectionPosition int64) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.SlidingSync.MarkConnectionPositionComplete(ctx, txn, connectionKey, connectionPosition)
	})
}

func (d *Database) ValidateConnectionPosition(ctx context.Context, connectionPosition int64, expectedConnectionKey int64) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		pos, err := d.SlidingSync.SelectConnectionPosition(ctx, txn, connectionPosition)
		if err != nil {
			return err
		}
		if pos == nil {
			return fmt.Errorf("connection position %d not found", connectionPosition)
		}
		if pos.ConnectionKey != expectedConnectionKey {
			return fmt.Errorf("connection position %d belongs to connection %d, expected %d", connectionPosition, pos.ConnectionKey, expectedConnectionKey)
		}
		return nil
	})
}

func (d *Database) GetConnectionStreams(ctx context.Context, connectionKey int64) (map[string]map[string]*types.SlidingSyncStreamState, error) {
	var streams map[string]map[string]*types.SlidingSyncStreamState
	err := d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		//lint:ignore SA1019 This deliberately returns the latest position across all streams.
		tableStreams, err := d.SlidingSync.SelectAllLatestConnectionStreams(ctx, txn, connectionKey) //nolint:staticcheck // SA1019: intentional use of deprecated function
		if err != nil {
			return err
		}

		// Convert from table types to interface types
		streams = make(map[string]map[string]*types.SlidingSyncStreamState)
		for roomID, roomStreams := range tableStreams {
			streams[roomID] = make(map[string]*types.SlidingSyncStreamState)
			for stream, streamData := range roomStreams {
				streams[roomID][stream] = &types.SlidingSyncStreamState{
					ConnectionPosition: streamData.ConnectionPosition,
					RoomID:             streamData.RoomID,
					Stream:             streamData.Stream,
					RoomStatus:         streamData.RoomStatus,
					LastToken:          streamData.LastToken,
				}
			}
		}
		return nil
	})
	return streams, err
}

// GetConnectionStreamsByPosition retrieves connection streams for a specific position
// This is used for incremental syncs to get the state as it was at that exact position,
// avoiding old state from previous sessions bleeding in (unlike GetConnectionStreams which
// returns "latest across all positions").
func (d *Database) GetConnectionStreamsByPosition(ctx context.Context, connectionPosition int64) (map[string]map[string]*types.SlidingSyncStreamState, error) {
	var streams map[string]map[string]*types.SlidingSyncStreamState
	err := d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		tableStreams, err := d.SlidingSync.SelectConnectionStreamsByPosition(ctx, txn, connectionPosition)
		if err != nil {
			return err
		}

		// Convert from table types to interface types
		streams = make(map[string]map[string]*types.SlidingSyncStreamState)
		for roomID, roomStreams := range tableStreams {
			streams[roomID] = make(map[string]*types.SlidingSyncStreamState)
			for stream, streamData := range roomStreams {
				streams[roomID][stream] = &types.SlidingSyncStreamState{
					ConnectionPosition: streamData.ConnectionPosition,
					RoomID:             streamData.RoomID,
					Stream:             streamData.Stream,
					RoomStatus:         streamData.RoomStatus,
					LastToken:          streamData.LastToken,
				}
			}
		}
		return nil
	})
	return streams, err
}

// DeleteOtherConnectionPositions removes positions and list windows for a
// connection older than keepPosition, and newer positions that never completed.
// Newer completed positions are kept. The cleanup runs in one transaction,
// and database errors propagate.
func (d *Database) DeleteOtherConnectionPositions(ctx context.Context, connectionKey int64, keepPosition int64) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		if err := d.SlidingSync.DeleteOtherConnectionPositions(ctx, txn, connectionKey, keepPosition); err != nil {
			return err
		}
		return d.SlidingSync.DeleteOtherConnectionListWindows(ctx, txn, connectionKey, keepPosition)
	})
}

// DeleteConnectionReceipts removes all delivered receipt state for a connection.
// This should be called on fresh sync (no pos token) to ensure receipts are re-delivered.
func (d *Database) DeleteConnectionReceipts(ctx context.Context, connectionKey int64) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.Receipts.DeleteConnectionReceipts(ctx, txn, connectionKey)
	})
}

// DeleteConnectionReceiptsForRoom removes delivered receipt state for a specific room.
// This should be called when timeline expansion occurs to ensure receipts are re-delivered.
func (d *Database) DeleteConnectionReceiptsForRoom(ctx context.Context, connectionKey int64, roomID string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.Receipts.DeleteConnectionReceiptsForRoom(ctx, txn, connectionKey, roomID)
	})
}

func (d *Database) UpdateConnectionStream(ctx context.Context, connectionPosition int64, roomID, stream, roomStatus, lastToken string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.SlidingSync.UpsertConnectionStream(ctx, txn, connectionPosition, roomID, stream, roomStatus, lastToken)
	})
}

func (d *Database) GetOrCreateRequiredStateID(ctx context.Context, connectionKey int64, requiredStateJSON string) (requiredStateID int64, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		// Try to find existing required_state by content (deduplication)
		existingID, exists, selectErr := d.SlidingSync.SelectRequiredStateByContent(ctx, txn, connectionKey, requiredStateJSON)
		if selectErr != nil {
			return selectErr
		}
		if exists {
			requiredStateID = existingID
			return nil
		}

		// Doesn't exist, create it
		var insertErr error
		requiredStateID, insertErr = d.SlidingSync.InsertRequiredState(ctx, txn, connectionKey, requiredStateJSON)
		return insertErr
	})
	return requiredStateID, err
}

func (d *Database) UpdateRoomConfig(ctx context.Context, connectionPosition int64, roomID string, timelineLimit int, requiredStateID int64) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.SlidingSync.UpsertRoomConfig(ctx, txn, connectionPosition, roomID, timelineLimit, requiredStateID)
	})
}

func (d *Database) GetLatestRoomConfig(ctx context.Context, connectionKey int64, roomID string) (*types.SlidingSyncRoomConfig, error) {
	var config *types.SlidingSyncRoomConfig
	err := d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		tableConfig, err := d.SlidingSync.SelectLatestRoomConfig(ctx, txn, connectionKey, roomID)
		if err != nil {
			return err
		}
		if tableConfig != nil {
			config = &types.SlidingSyncRoomConfig{
				ConnectionPosition: tableConfig.ConnectionPosition,
				RoomID:             tableConfig.RoomID,
				TimelineLimit:      tableConfig.TimelineLimit,
				RequiredStateID:    tableConfig.RequiredStateID,
			}
		}
		return nil
	})
	return config, err
}

// GetLatestRoomConfigsBatch retrieves the most recent room configs for multiple rooms on a connection
// This is a batch version of GetLatestRoomConfig to avoid N+1 queries.
func (d *Database) GetLatestRoomConfigsBatch(ctx context.Context, connectionKey int64, roomIDs []string) (map[string]*types.SlidingSyncRoomConfig, error) {
	var configs map[string]*types.SlidingSyncRoomConfig
	err := d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		tableConfigs, err := d.SlidingSync.SelectLatestRoomConfigsBatch(ctx, txn, connectionKey, roomIDs)
		if err != nil {
			return err
		}
		configs = make(map[string]*types.SlidingSyncRoomConfig, len(tableConfigs))
		for roomID, tableConfig := range tableConfigs {
			configs[roomID] = &types.SlidingSyncRoomConfig{
				ConnectionPosition: tableConfig.ConnectionPosition,
				RoomID:             tableConfig.RoomID,
				TimelineLimit:      tableConfig.TimelineLimit,
				RequiredStateID:    tableConfig.RequiredStateID,
			}
		}
		return nil
	})
	return configs, err
}

// GetRoomConfigsByPosition retrieves all room configs for a specific position
// Used to load previous room configs for copy-forward during sync.
func (d *Database) GetRoomConfigsByPosition(ctx context.Context, connectionPosition int64) (map[string]*types.SlidingSyncRoomConfig, error) {
	var configs map[string]*types.SlidingSyncRoomConfig
	err := d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		tableConfigs, err := d.SlidingSync.SelectRoomConfigsByPosition(ctx, txn, connectionPosition)
		if err != nil {
			return err
		}
		configs = make(map[string]*types.SlidingSyncRoomConfig)
		for roomID, tableConfig := range tableConfigs {
			configs[roomID] = &types.SlidingSyncRoomConfig{
				ConnectionPosition: tableConfig.ConnectionPosition,
				RoomID:             tableConfig.RoomID,
				TimelineLimit:      tableConfig.TimelineLimit,
				RequiredStateID:    tableConfig.RequiredStateID,
			}
		}
		return nil
	})
	return configs, err
}

func (d *Database) GetRequiredState(ctx context.Context, requiredStateID int64) (requiredStateJSON string, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		requiredStateJSON, err = d.SlidingSync.SelectRequiredState(ctx, txn, requiredStateID)
		return err
	})
	return requiredStateJSON, err
}

func (d *Database) GetConnectionList(ctx context.Context, connectionKey int64, listName string) (roomIDsJSON string, exists bool, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		var selectErr error
		roomIDsJSON, exists, selectErr = d.SlidingSync.SelectConnectionList(ctx, txn, connectionKey, listName)
		return selectErr
	})
	return roomIDsJSON, exists, err
}

func (d *Database) UpdateConnectionList(ctx context.Context, connectionKey int64, listName string, roomIDsJSON string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.SlidingSync.UpsertConnectionList(ctx, txn, connectionKey, listName, roomIDsJSON)
	})
}

// GetConnectionListWindow returns the stored room-ID JSON for a list at a
// connection position. A missing window returns "", false, nil. Database and
// transaction errors propagate; the JSON is not decoded.
func (d *Database) GetConnectionListWindow(ctx context.Context, connectionKey int64, listName string, connectionPosition int64) (roomIDsJSON string, exists bool, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		var selectErr error
		roomIDsJSON, exists, selectErr = d.SlidingSync.SelectConnectionListWindow(ctx, txn, connectionKey, listName, connectionPosition)
		return selectErr
	})
	return roomIDsJSON, exists, err
}

// UpdateConnectionListWindow stores or replaces a list window's ordered room-ID
// JSON at a connection position. It does not validate the JSON and returns
// database or transaction errors.
func (d *Database) UpdateConnectionListWindow(ctx context.Context, connectionKey int64, listName string, connectionPosition int64, roomIDsJSON string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.SlidingSync.UpsertConnectionListWindow(ctx, txn, connectionKey, listName, connectionPosition, roomIDsJSON)
	})
}

// GetSlidingSyncRoomMetadata returns the interface for room metadata operations.
func (d *Database) GetSlidingSyncRoomMetadata() tables.SlidingSyncRoomMetadata {
	return d.SlidingSyncRoomMetadata
}

// InsertUnPartialStatedRoom records that a room has completed its partial state resync (MSC3706).
func (d *Database) InsertUnPartialStatedRoom(ctx context.Context, roomID, userID string) (types.StreamPosition, error) {
	var pos types.StreamPosition
	var err error
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		pos, err = d.UnPartialStatedRooms.InsertUnPartialStatedRoom(ctx, txn, roomID, userID)
		return err
	})
	return pos, err
}

// PopulateRoomStateAfterResync populates the sync API's current_room_state table after a
// partial state resync completes (MSC3706). This is needed because state events stored as
// outliers don't go through the normal WriteEvent flow that populates this table.
func (d *Database) PopulateRoomStateAfterResync(
	ctx context.Context, stateEvents []*rstypes.HeaderedEvent, joinedUserIDs []string,
) (types.StreamPosition, error) {
	var pduPosition types.StreamPosition
	var err error

	if len(stateEvents) == 0 {
		return 0, nil
	}

	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		// Get the current max PDU position as reference for state tracking
		// We don't insert events into the timeline, just populate current state
		maxEventID, selectErr := d.OutputEvents.SelectMaxEventID(ctx, txn)
		if selectErr != nil {
			return fmt.Errorf("d.OutputEvents.SelectMaxEventID: %w", selectErr)
		}
		pduPosition = types.StreamPosition(maxEventID)

		// Populate current room state for each state event
		upserts, members, upsertErr := stateUpserts(stateEvents)
		if upsertErr != nil {
			return upsertErr
		}
		// Events first learned from this resync have no timeline position in
		// syncapi. Seed only those missing histories at the beginning of the
		// current local users' joined interval; later known membership changes
		// remain authoritative at their own positions.
		var joinPosition types.StreamPosition
		roomID := stateEvents[0].RoomID().String()
		for _, userID := range joinedUserIDs {
			pos, posErr := d.Memberships.LatestJoinStreamPosition(ctx, txn, roomID, userID)
			if errors.Is(posErr, sql.ErrNoRows) {
				continue
			}
			if posErr != nil {
				return fmt.Errorf("d.Memberships.LatestJoinStreamPosition: %w", posErr)
			}
			if joinPosition == 0 || pos < joinPosition {
				joinPosition = pos
			}
		}
		if joinPosition > 0 {
			if upsertErr = d.Memberships.InsertMissingResyncMembershipHistory(ctx, txn, members, joinPosition); upsertErr != nil {
				return fmt.Errorf("d.Memberships.InsertMissingResyncMembershipHistory: %w", upsertErr)
			}
		}
		// Also update the memberships table for sync API
		if upsertErr = d.Memberships.UpsertMemberships(ctx, txn, members, pduPosition, 0); upsertErr != nil {
			return fmt.Errorf("d.Memberships.UpsertMemberships: %w", upsertErr)
		}
		if upsertErr = d.CurrentRoomState.UpsertRoomStates(ctx, txn, upserts, pduPosition); upsertErr != nil {
			return fmt.Errorf("d.CurrentRoomState.UpsertRoomStates: %w", upsertErr)
		}

		return nil
	})

	return pduPosition, err
}
