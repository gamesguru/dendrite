// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package tables

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

type AccountData interface {
	InsertAccountData(ctx context.Context, txn *sql.Tx, userID, roomID, dataType string) (pos types.StreamPosition, err error)
	// SelectAccountDataInRange returns a map of room ID to a list of `dataType`.
	SelectAccountDataInRange(ctx context.Context, txn *sql.Tx, userID string, r types.Range, accountDataEventFilter *synctypes.EventFilter) (data map[string][]string, pos types.StreamPosition, err error)
	SelectMaxAccountDataID(ctx context.Context, txn *sql.Tx) (id int64, err error)
}

type Invites interface {
	InsertInviteEvent(ctx context.Context, txn *sql.Tx, inviteEvent *rstypes.HeaderedEvent) (streamPos types.StreamPosition, active bool, err error)
	DeleteInviteEvent(ctx context.Context, txn *sql.Tx, inviteEventID, roomID string) (types.StreamPosition, error)
	// SelectInviteEventsInRange returns a map of room ID to invite events. If multiple invite/retired invites exist in the given range, return the latest value
	// for the room.
	SelectInviteEventsInRange(ctx context.Context, txn *sql.Tx, targetUserID string, r types.Range) (invites map[string]*rstypes.HeaderedEvent, retired map[string]*rstypes.HeaderedEvent, maxID types.StreamPosition, err error)
	SelectMaxInviteID(ctx context.Context, txn *sql.Tx) (id int64, err error)
	// SelectRoomsWithInvitesInRange returns the rooms with an invite, or a retired invite, for the user in the range (r.From, r.To].
	// Used for incremental sync to filter rooms with invite changes
	SelectRoomsWithInvitesInRange(ctx context.Context, txn *sql.Tx, targetUserID string, roomIDs []string, r types.Range) ([]string, error)
	PurgeInvites(ctx context.Context, txn *sql.Tx, roomID string) error
}

type Peeks interface {
	InsertPeek(ctx context.Context, txn *sql.Tx, roomID, userID, deviceID string) (streamPos types.StreamPosition, err error)
	DeletePeek(ctx context.Context, txn *sql.Tx, roomID, userID, deviceID string) (streamPos types.StreamPosition, err error)
	DeletePeeks(ctx context.Context, txn *sql.Tx, roomID, userID string) (streamPos types.StreamPosition, err error)
	SelectPeeksInRange(ctxt context.Context, txn *sql.Tx, userID, deviceID string, r types.Range) (peeks []types.Peek, err error)
	SelectPeekingDevices(ctxt context.Context, txn *sql.Tx) (peekingDevices map[string][]types.PeekingDevice, err error)
	SelectMaxPeekID(ctx context.Context, txn *sql.Tx) (id int64, err error)
	PurgePeeks(ctx context.Context, txn *sql.Tx, roomID string) error
}

type Events interface {
	HasStateDelta(ctx context.Context, eventID string) (bool, error)
	HasStateDeltaTx(ctx context.Context, txn *sql.Tx, eventID string) (bool, error)
	SelectEventsByTimestamp(ctx context.Context, txn *sql.Tx, roomID string, timestamp int64, afterID types.StreamPosition, backwards bool, limit int) ([]types.StreamEvent, error)
	SelectStateInRange(ctx context.Context, txn *sql.Tx, r types.Range, stateFilter *synctypes.StateFilter, roomIDs []string) (map[string]map[string]bool, map[string]types.StreamEvent, error)
	SelectMaxEventID(ctx context.Context, txn *sql.Tx) (id int64, err error)
	// InsertEvent inserts an event into output_room_events and returns its
	// stream position. When the event already exists without an applied state
	// delta, a write carrying state replaces that delta and moves the event to
	// a new stream position. written reports whether the row was inserted or
	// moved; false means this call neither inserted nor moved the row, including
	// duplicate timeline-only writes and rows with an applied state delta.
	InsertEvent(
		ctx context.Context, txn *sql.Tx,
		event *rstypes.HeaderedEvent,
		addState, removeState []string,
		transactionID *api.TransactionID,
		excludeFromSync bool,
		historyVisibility gomatrixserverlib.HistoryVisibility,
	) (streamPos types.StreamPosition, written bool, err error)
	// SelectRecentEvents returns events between the two stream positions: exclusive of low and inclusive of high.
	// If onlySyncEvents has a value of true, only returns the events that aren't marked as to exclude from sync.
	// Returns up to `limit` events. Returns `limited=true` if there are more events in this range but we hit the `limit`.
	SelectRecentEvents(ctx context.Context, txn *sql.Tx, roomIDs []string, r types.Range, eventFilter *synctypes.RoomEventFilter, chronologicalOrder bool, onlySyncEvents bool) (map[string]types.RecentEvents, error)
	// SelectRoomsWithEventsSince returns a list of room IDs that have events with stream_position > since
	// Used for incremental sync to filter rooms that haven't changed
	SelectRoomsWithEventsSince(ctx context.Context, txn *sql.Tx, roomIDs []string, since types.StreamPosition) ([]string, error)
	SelectEvents(ctx context.Context, txn *sql.Tx, eventIDs []string, filter *synctypes.RoomEventFilter, preserveOrder bool) ([]types.StreamEvent, error)
	UpdateEventJSON(ctx context.Context, txn *sql.Tx, eventID string, event *rstypes.HeaderedEvent) error
	// UpdateUnredactedEventJSON writes only if the stored JSON still matches
	// expectedJSON and the stored event is not redacted. It reports whether a row was written.
	UpdateUnredactedEventJSON(ctx context.Context, txn *sql.Tx, eventID string, expectedJSON []byte, event *rstypes.HeaderedEvent) (bool, error)
	// SelectRoomEventsAfterID returns up to limit events of a room with an id greater than afterID, in id order.
	// Events excluded from sync are included. limit must be positive.
	SelectRoomEventsAfterID(ctx context.Context, txn *sql.Tx, roomID string, afterID types.StreamPosition, limit int) ([]types.StreamEvent, error)
	// DeleteEventsForRoom removes all event information for a room. This should only be done when removing the room entirely.
	DeleteEventsForRoom(ctx context.Context, txn *sql.Tx, roomID string) (err error)

	SelectContextEvent(ctx context.Context, txn *sql.Tx, roomID, eventID string) (int, rstypes.HeaderedEvent, error)
	SelectContextBeforeEvent(ctx context.Context, txn *sql.Tx, id int, roomID string, filter *synctypes.RoomEventFilter) ([]*rstypes.HeaderedEvent, error)
	SelectContextAfterEvent(ctx context.Context, txn *sql.Tx, id int, roomID string, filter *synctypes.RoomEventFilter) (int, []*rstypes.HeaderedEvent, error)

	PurgeEvents(ctx context.Context, txn *sql.Tx, roomID string) error
	// DeleteEvent removes a single event.
	DeleteEvent(ctx context.Context, txn *sql.Tx, eventID string) error
	ReIndex(ctx context.Context, txn *sql.Tx, limit, offset int64, types []string) (map[int64]rstypes.HeaderedEvent, error)
	// SelectMaxStreamPositionsForRooms returns the maximum stream position (latest event) for each room.
	// This is used by sliding sync to sort rooms by activity (bump_stamp).
	// Returns a map of room_id -> max stream position.
	SelectMaxStreamPositionsForRooms(ctx context.Context, txn *sql.Tx, roomIDs []string) (map[string]types.StreamPosition, error)
}

// EventStateReader provides state and topology reads for old-event classification.
type EventStateReader interface {
	GetStateEvent(ctx context.Context, roomID, evType, stateKey string) (*rstypes.HeaderedEvent, error)
	RoomLiveStartPosition(ctx context.Context, roomID string) (pos types.StreamPosition, ok bool, err error)
	ProspectiveEventPosition(ctx context.Context, event *rstypes.HeaderedEvent) (pos types.StreamPosition, err error)
}

// EventSyncClassifier decides whether an old event should be excluded from
// incremental sync using the state and topology view held by its write txn.
type EventSyncClassifier func(ctx context.Context, state EventStateReader) (exclude bool, err error)

// ErrEventSyncClassification marks a classification failure while writing an
// old event. The write is rolled back and the output message must be
// redelivered rather than stored with a guessed classification.
var ErrEventSyncClassification = errors.New("classify old event for sync")

// Topology keeps track of the depths and stream positions for all events.
// These positions are used as types.TopologyToken when backfilling events locally.
type Topology interface {
	// LockRoomTopology serializes writes that classify events against a room's
	// topology and then insert into it.
	LockRoomTopology(ctx context.Context, txn *sql.Tx, roomID string) error
	// ProspectiveEventPosition returns the topological position that
	// InsertEventInTopology would assign based on currently stored prev events.
	ProspectiveEventPosition(ctx context.Context, txn *sql.Tx, event *rstypes.HeaderedEvent) (types.StreamPosition, error)
	// InsertEventInTopology inserts the given event in the room's topology, based on the event's depth.
	// `pos` is the stream position of this event in the events table, and is used to order events which have the same depth.
	InsertEventInTopology(ctx context.Context, txn *sql.Tx, event *rstypes.HeaderedEvent, pos types.StreamPosition) (topoPos types.StreamPosition, err error)
	// UpdateEventPosition raises an existing event's topology position when a
	// previously missing parent arrives after it.
	UpdateEventPosition(ctx context.Context, txn *sql.Tx, eventID string, topoPos types.StreamPosition) error
	// SelectRoomEventTopology returns the stored DAG and current topology positions
	// at or above minTopologicalPos. It is used only when a late parent requires
	// descendant repair; lower positions cannot be descendants because stored
	// children are lifted when their parent arrives.
	SelectRoomEventTopology(ctx context.Context, txn *sql.Tx, roomID string, minTopologicalPos types.StreamPosition) ([]StoredEventTopology, error)
	// SelectEventIDsInRange selects the IDs and the topological position of events whose depths are within a given range in a given room's topological order.
	// Events with `minDepth` are *exclusive*, as is the event which has exactly `minDepth`,`maxStreamPos`. Returns the eventIDs and start/end topological tokens.
	// `maxStreamPos` is only used when events have the same depth as `maxDepth`, which results in events less than `maxStreamPos` being returned.
	// Returns an empty slice if no events match the given range.
	SelectEventIDsInRange(ctx context.Context, txn *sql.Tx, roomID string, minDepth, maxDepth, maxStreamPos types.StreamPosition, limit int, chronologicalOrder bool) (eventIDs []string, start, end types.TopologyToken, err error)
	// SelectEventIDsBeforeStreamPosition selects, newest first in topological order, the IDs and
	// topological positions of a room's events at or before a stream position and deeper than minDepth.
	// With `includeBackfilled`, events excluded from sync (backfilled history) persisted after the position
	// are also returned, but only strictly shallower than `maxBackfillDepth`: a backfilled event at the token's own depth was stored after it, so it is newer. Without it, such events are never returned.
	SelectEventIDsBeforeStreamPosition(ctx context.Context, txn *sql.Tx, roomID string, minDepth, maxStreamPos, maxBackfillDepth types.StreamPosition, limit int, includeBackfilled bool) (eventIDs []string, start, end types.TopologyToken, err error)
	// SelectLiveStartPosition returns the topological position of the first
	// delivered, non-create state event (not excluded from sync). ok is false when
	// the room has none. Older state events sit below this position.
	SelectLiveStartPosition(ctx context.Context, txn *sql.Tx, roomID string) (pos types.StreamPosition, ok bool, err error)
	// LastExcludedEventAfterTopologyPosition returns the newest event excluded
	// from sync after position and at or before through in the room's topology.
	LastExcludedEventAfterTopologyPosition(ctx context.Context, txn *sql.Tx, roomID string, position, through types.TopologyToken) (types.TopologyToken, bool, error)
	// SelectPositionInTopology returns the depth and stream position of a given event in the topology of the room it belongs to.
	SelectPositionInTopology(ctx context.Context, txn *sql.Tx, eventID string) (depth, spos types.StreamPosition, err error)
	// SelectPositionsInTopology returns the stored positions for the requested
	// events in one query. Events absent from topology are omitted.
	SelectPositionsInTopology(ctx context.Context, txn *sql.Tx, eventIDs []string) (map[string]types.TopologyToken, error)
	// SelectPositionByStreamPosition returns the current topology position for
	// an event in the room with this stable stream position. It returns
	// sql.ErrNoRows when no event in the room has that stream position.
	SelectPositionByStreamPosition(ctx context.Context, txn *sql.Tx, roomID string, streamPos types.StreamPosition) (depth, spos types.StreamPosition, err error)
	// SelectStreamToTopologicalPosition converts a stream position to a topological position by finding the nearest topological position in the room.
	SelectStreamToTopologicalPosition(ctx context.Context, txn *sql.Tx, roomID string, streamPos types.StreamPosition, forward bool) (topoPos types.StreamPosition, err error)
	// SelectFirstSyncedDepthAfterStreamPosition returns the topological position
	// of the first non-backfilled event persisted after streamPos. It returns
	// sql.ErrNoRows when no such event exists.
	SelectFirstSyncedDepthAfterStreamPosition(ctx context.Context, txn *sql.Tx, roomID string, streamPos types.StreamPosition) (topoPos types.StreamPosition, err error)
	PurgeEventsTopology(ctx context.Context, txn *sql.Tx, roomID string) error
	// DeleteEventFromTopology removes a single event.
	DeleteEventFromTopology(ctx context.Context, txn *sql.Tx, eventID string) error
}

type CurrentRoomState interface {
	SelectStateEvent(ctx context.Context, txn *sql.Tx, roomID, evType, stateKey string) (*rstypes.HeaderedEvent, error)
	// SelectStateEvents returns the current state events of a room for the
	// given type and state key pairs, keyed by the stored type and state key.
	// Pairs with no current state are absent from the result.
	SelectStateEvents(ctx context.Context, txn *sql.Tx, roomID string, keys []gomatrixserverlib.StateKeyTuple) (map[gomatrixserverlib.StateKeyTuple]*rstypes.HeaderedEvent, error)
	SelectEventsWithEventIDs(ctx context.Context, txn *sql.Tx, eventIDs []string) ([]types.StreamEvent, error)
	// UpdateUnredactedEventJSON also requires the row to match expectedJSON and
	// refuses to replace a genuine redaction.
	UpdateUnredactedEventJSON(ctx context.Context, txn *sql.Tx, eventID string, expectedJSON []byte, event *rstypes.HeaderedEvent) (bool, error)
	UpsertRoomState(ctx context.Context, txn *sql.Tx, event *rstypes.HeaderedEvent, membership *string, addedAt types.StreamPosition) error
	// UpsertRoomStates writes many state events in as few statements as the
	// backend allows. When two upserts share a type and state key, the later
	// one wins, as it would with repeated UpsertRoomState calls.
	UpsertRoomStates(ctx context.Context, txn *sql.Tx, upserts []StateUpsert, addedAt types.StreamPosition) error
	DeleteRoomStateByEventID(ctx context.Context, txn *sql.Tx, eventID string) error
	// DeleteRoomStateByEventIDs removes the current state rows for every given event ID.
	DeleteRoomStateByEventIDs(ctx context.Context, txn *sql.Tx, eventIDs []string) error
	DeleteRoomStateForRoom(ctx context.Context, txn *sql.Tx, roomID string) error
	// SelectRoomStateEventIDs returns the event IDs of a room's current state.
	SelectRoomStateEventIDs(ctx context.Context, txn *sql.Tx, roomID string) ([]string, error)
	// SelectCurrentState returns all the current state events for the given room.
	SelectCurrentState(ctx context.Context, txn *sql.Tx, roomID string, stateFilter *synctypes.StateFilter, excludeEventIDs []string) ([]*rstypes.HeaderedEvent, error)
	// SelectRoomIDsWithMembership returns the list of room IDs which have the given user in the given membership state.
	SelectRoomIDsWithMembership(ctx context.Context, txn *sql.Tx, userID string, membership string) ([]string, error)
	// SelectKickedRoomIDs returns rooms where the user was kicked (leave membership where sender != user).
	// This is used by sliding sync to include kicked rooms in the room list (per MSC4186/Synapse behavior).
	SelectKickedRoomIDs(ctx context.Context, txn *sql.Tx, userID string) ([]string, error)
	// SelectRoomIDsWithAnyMembership returns a map of all memberships for the given user.
	SelectRoomIDsWithAnyMembership(ctx context.Context, txn *sql.Tx, userID string) (map[string]string, error)
	// SelectJoinedUsers returns a map of room ID to a list of joined user IDs.
	SelectJoinedUsers(ctx context.Context, txn *sql.Tx) (map[string][]string, error)
	// SelectJoinedUsersInRoom returns a map of room ID to a list of joined user IDs for a given room.
	SelectJoinedUsersInRoom(ctx context.Context, txn *sql.Tx, roomIDs []string) (map[string][]string, error)
	// SelectSharedUsers returns a subset of otherUserIDs that share a room with userID.
	SelectSharedUsers(ctx context.Context, txn *sql.Tx, userID string, otherUserIDs []string) ([]string, error)

	SelectRoomHeroes(ctx context.Context, txn *sql.Tx, roomID, excludeUserID string, memberships []string) ([]string, error)
	SelectMembershipCount(ctx context.Context, txn *sql.Tx, roomID, membership string) (int, error)
}

// BackwardsExtremities keeps track of backwards extremities for a room.
// Backwards extremities are the earliest (DAG-wise) known events which we have
// the entire event JSON. These event IDs are used in federation requests to fetch
// even earlier events.
//
// We persist the previous event IDs as well, one per row, so when we do fetch even
// earlier events we can simply delete rows which referenced it. Consider the graph:
//
//	    A
//	    |   Event C has 1 prev_event ID: A.
//	B   C
//	|___|   Event D has 2 prev_event IDs: B and C.
//	  |
//	  D
//
// The earliest known event we have is D, so this table has 2 rows.
// A backfill request gives us C but not B. We delete rows where prev_event=C. This
// still means that D is a backwards extremity as we do not have event B. However, event
// C is *also* a backwards extremity at this point as we do not have event A. Later,
// when we fetch event B, we delete rows where prev_event=B. This then removes D as
// a backwards extremity because there are no more rows with event_id=B.
type BackwardsExtremities interface {
	// InsertsBackwardExtremity inserts a new backwards extremity.
	InsertsBackwardExtremity(ctx context.Context, txn *sql.Tx, roomID, eventID string, prevEventID string) (err error)
	// SelectBackwardExtremitiesForRoom retrieves all backwards extremities for the room, as a map of event_id to list of prev_event_ids.
	SelectBackwardExtremitiesForRoom(ctx context.Context, txn *sql.Tx, roomID string) (bwExtrems map[string][]string, err error)
	// DeleteBackwardExtremity removes a backwards extremity for a room, if one existed.
	DeleteBackwardExtremity(ctx context.Context, txn *sql.Tx, roomID, knownEventID string) (err error)
	// SelectEventsReferencingPrevEvent returns stored children that were waiting
	// for the given missing parent.
	SelectEventsReferencingPrevEvent(ctx context.Context, txn *sql.Tx, roomID, prevEventID string) ([]string, error)
	PurgeBackwardExtremities(ctx context.Context, txn *sql.Tx, roomID string) error
}

// StoredEventTopology contains the event edges and current local ordering for
// a room event.
type StoredEventTopology struct {
	Event    *rstypes.HeaderedEvent
	Position types.StreamPosition
}

// SendToDevice tracks send-to-device messages which are sent to individual
// clients. Each message gets inserted into this table at the point that we
// receive it from the EDU server.
//
// We're supposed to try and do our best to deliver send-to-device messages
// once, but the only way that we can really guarantee that they have been
// delivered is if the client successfully requests the next sync as given
// in the next_batch. Each time the device syncs, we will request all of the
// updates that either haven't been sent yet, along with all updates that we
// *have* sent but we haven't confirmed to have been received yet. If it's the
// first time we're sending a given update then we update the table to say
// what the "since" parameter was when we tried to send it.
//
// When the client syncs again, if their "since" parameter is *later* than
// the recorded one, we drop the entry from the DB as it's "sent". If the
// sync parameter isn't later then we will keep including the updates in the
// sync response, as the client is seemingly trying to repeat the same /sync.
type SendToDevice interface {
	InsertSendToDeviceMessage(ctx context.Context, txn *sql.Tx, userID, deviceID, content string) (pos types.StreamPosition, err error)
	SelectSendToDeviceMessages(ctx context.Context, txn *sql.Tx, userID, deviceID string, from, to types.StreamPosition) (lastPos types.StreamPosition, events []types.SendToDeviceEvent, err error)
	DeleteSendToDeviceMessages(ctx context.Context, txn *sql.Tx, userID, deviceID string, from types.StreamPosition) (err error)
	SelectMaxSendToDeviceMessageID(ctx context.Context, txn *sql.Tx) (id int64, err error)
}

type Filter interface {
	SelectFilter(ctx context.Context, txn *sql.Tx, target *synctypes.Filter, localpart string, filterID string) error
	InsertFilter(ctx context.Context, txn *sql.Tx, filter *synctypes.Filter, localpart string) (filterID string, err error)
}

type Receipts interface {
	UpsertReceipt(ctx context.Context, txn *sql.Tx, roomId, receiptType, userId, eventId, threadID string, timestamp spec.Timestamp) (pos types.StreamPosition, err error)
	// SelectUserReceiptEventID returns the event the user's receipt of the type and thread
	// in the room is at, or an empty string if they have none.
	SelectUserReceiptEventID(ctx context.Context, txn *sql.Tx, roomID, receiptType, userID, threadID string) (string, error)
	SelectRoomReceiptsAfter(ctx context.Context, txn *sql.Tx, roomIDs []string, streamPos types.StreamPosition) (types.StreamPosition, []types.OutputReceiptEvent, error)
	SelectMaxReceiptID(ctx context.Context, txn *sql.Tx) (id int64, err error)
	PurgeReceipts(ctx context.Context, txn *sql.Tx, roomID string) error
	// Per-connection receipt tracking for sliding sync (MSC4186)
	SelectLatestUserReceiptsForConnection(ctx context.Context, txn *sql.Tx, connectionKey int64, roomIDs []string, userID string) ([]types.OutputReceiptEvent, error)
	UpsertConnectionReceipt(ctx context.Context, txn *sql.Tx, connectionKey int64, roomID, receiptType, userID, eventID, threadID string, timestamp spec.Timestamp) error
	DeleteConnectionReceipts(ctx context.Context, txn *sql.Tx, connectionKey int64) error
	DeleteConnectionReceiptsForRoom(ctx context.Context, txn *sql.Tx, connectionKey int64, roomID string) error
}

// StateUpsert is one current state row written by CurrentRoomState.UpsertRoomStates.
type StateUpsert struct {
	Event *rstypes.HeaderedEvent
	// Membership is the content.membership of an m.room.member event, nil otherwise.
	Membership *string
}

type Memberships interface {
	UpsertMembership(ctx context.Context, txn *sql.Tx, event *rstypes.HeaderedEvent, streamPos, topologicalPos types.StreamPosition) error
	// UpsertMemberships records many m.room.member events in as few statements
	// as the backend allows, with the same last-wins semantics as repeated
	// UpsertMembership calls.
	UpsertMemberships(ctx context.Context, txn *sql.Tx, events []*rstypes.HeaderedEvent, streamPos, topologicalPos types.StreamPosition) error
	// LatestJoinStreamPosition returns the beginning of the user's current
	// uninterrupted joined interval, or sql.ErrNoRows when it is unknown.
	LatestJoinStreamPosition(ctx context.Context, txn *sql.Tx, roomID, userID string) (types.StreamPosition, error)
	// InsertMissingResyncMembershipHistory seeds state first learned during a
	// partial-state resync at streamPos, for which the caller passes the earliest
	// start of a current joined interval among the room's joined local users.
	// Existing event history is left untouched.
	InsertMissingResyncMembershipHistory(ctx context.Context, txn *sql.Tx, events []*rstypes.HeaderedEvent, streamPos types.StreamPosition) error
	SelectMembershipCount(ctx context.Context, txn *sql.Tx, roomID, membership string, pos types.StreamPosition) (count int, err error)
	SelectMembershipForUser(ctx context.Context, txn *sql.Tx, roomID, userID string, pos int64) (membership string, topologicalPos int64, err error)
	// SelectMembershipForUserAtStreamPosition returns the membership of the
	// user at or before the given stream position.
	SelectMembershipForUserAtStreamPosition(ctx context.Context, txn *sql.Tx, roomID, userID string, streamPos int64) (membership, eventID string, err error)
	PurgeMemberships(ctx context.Context, txn *sql.Tx, roomID string) error
	// UpdateMembershipTopologicalPos raises the stored topological position of
	// the membership rows last changed by the event, when the event is moved
	// in the room's topology. It never lowers a position.
	UpdateMembershipTopologicalPos(ctx context.Context, txn *sql.Tx, roomID, eventID string, topologicalPos types.StreamPosition) error
	SelectMemberships(
		ctx context.Context, txn *sql.Tx,
		roomID string, pos types.TopologyToken,
		membership, notMembership *string,
	) (eventIDs []string, err error)
}

type NotificationData interface {
	UpsertRoomUnreadCounts(ctx context.Context, txn *sql.Tx, userID string, data *eventutil.NotificationData) (types.StreamPosition, error)
	SelectUserUnreadCountsForRooms(ctx context.Context, txn *sql.Tx, userID string, roomIDs []string) (map[string]*eventutil.NotificationData, error)
	// SelectUserRoomIDsAfter returns the rooms with a notification row for the
	// user written at a stream position in the range (after, upTo]. A row can be
	// rewritten with identical counts.
	SelectUserRoomIDsAfter(ctx context.Context, txn *sql.Tx, userID string, after, upTo types.StreamPosition) ([]string, error)
	SelectMaxID(ctx context.Context, txn *sql.Tx) (int64, error)
	PurgeNotificationData(ctx context.Context, txn *sql.Tx, roomID string) error
}

type Ignores interface {
	SelectIgnores(ctx context.Context, txn *sql.Tx, userID string) (*types.IgnoredUsers, error)
	UpsertIgnores(ctx context.Context, txn *sql.Tx, userID string, ignores *types.IgnoredUsers) error
}

type Presence interface {
	UpsertPresence(ctx context.Context, txn *sql.Tx, userID string, statusMsg *string, presence types.Presence, lastActiveTS spec.Timestamp, fromSync bool) (pos types.StreamPosition, err error)
	GetPresenceForUsers(ctx context.Context, txn *sql.Tx, userIDs []string) (presence []*types.PresenceInternal, err error)
	GetMaxPresenceID(ctx context.Context, txn *sql.Tx) (pos types.StreamPosition, err error)
	GetActivePresence(ctx context.Context, txn *sql.Tx, since spec.Timestamp) (map[string]*types.PresenceInternal, error)
	GetActivePresenceForUser(ctx context.Context, txn *sql.Tx, since spec.Timestamp, userID string, partialServers []string) (map[string]*types.PresenceInternal, error)
	GetPresenceAfter(ctx context.Context, txn *sql.Tx, after types.StreamPosition, filter synctypes.EventFilter) (presences map[string]*types.PresenceInternal, err error)
}

type Relations interface {
	SelectThreadRelations(ctx context.Context, txn *sql.Tx, roomID string, watermark types.StreamPosition, before types.TopologyToken, limit int) ([]types.ThreadRelation, error)
	// SelectRelationTypesForEvents returns, for each of the given parent events, the set of
	// relTypes that have at least one child with a relation ID no greater than watermark.
	// Events without such children are absent from the result.
	// SelectRelationsInTopologicalRange returns a page of a parent's children, and with a
	// maxDepth above 1 their own children, in topology order. Backwards pages cover the
	// positions after to up to and including from, and forward pages the reverse.
	SelectRelationsInTopologicalRange(ctx context.Context, txn *sql.Tx, roomID, eventID, relType, eventType string, maxDepth int, from, to types.TopologyToken, backwards bool, limit int) ([]types.TopologicalRelation, error)
	SelectRelationTypesForEvents(ctx context.Context, txn *sql.Tx, roomID string, eventIDs, relTypes []string, watermark types.StreamPosition) (map[string]map[string]bool, error)
	// Inserts a relation which refers from the child event ID to the event ID in the given room.
	// If the relation already exists then this function will do nothing and return no error.
	InsertRelation(ctx context.Context, txn *sql.Tx, roomID, eventID, childEventID, childEventType, relType string) (err error)
	// Deletes a relation which already exists as the result of an event redaction. If the relation
	// does not exist then this function will do nothing and return no error.
	DeleteRelation(ctx context.Context, txn *sql.Tx, roomID, childEventID string) error
	// SelectRelationsInRange will return relations grouped by relation type within the given range.
	// The map is relType -> []entry. If a relType parameter is specified then the results will only
	// contain relations of that type, otherwise if "" is specified then all relations in the range
	// will be returned, inclusive of the "to" position but excluding the "from" position. The stream
	// position returned is the maximum position of the returned results.
	SelectRelationsInRange(ctx context.Context, txn *sql.Tx, roomID, eventID, relType, eventType string, r types.Range, limit int) (map[string][]types.RelationEntry, types.StreamPosition, error)
	// SelectMaxRelationID returns the maximum ID of all relations, used to determine what the boundaries
	// should be if there are no boundaries supplied (i.e. we want to work backwards but don't have a
	// "from" or want to work forwards and don't have a "to").
	SelectMaxRelationID(ctx context.Context, txn *sql.Tx) (id int64, err error)
}

// UnPartialStatedRooms tracks rooms that have completed their partial state resync (MSC3706).
// This is used by sync to identify rooms that should be treated as "newly joined" after
// their partial state resync completes.
type UnPartialStatedRooms interface {
	// InsertUnPartialStatedRoom records that a room has completed its partial state resync.
	InsertUnPartialStatedRoom(ctx context.Context, txn *sql.Tx, roomID, userID string) (pos types.StreamPosition, err error)
	// SelectUnPartialStatedRoomsInRange returns all rooms that completed partial state between the given positions
	// for a specific user. Returns room IDs that should be treated as "newly joined".
	SelectUnPartialStatedRoomsInRange(ctx context.Context, txn *sql.Tx, userID string, r types.Range) (roomIDs []string, pos types.StreamPosition, err error)
	// SelectMaxUnPartialStatedRoomID returns the maximum stream position ID.
	SelectMaxUnPartialStatedRoomID(ctx context.Context, txn *sql.Tx) (id int64, err error)
	// PurgeUnPartialStatedRooms deletes all un-partial-stated records for a room.
	PurgeUnPartialStatedRooms(ctx context.Context, txn *sql.Tx, roomID string) error
}

// StickyEvents tracks MSC4354 sticky events in their own stream, so that sync
// can deliver unexpired sticky events beyond the timeline. Rows outlive their
// expiry until they are cleaned up, so every read takes the current time.
type StickyEvents interface {
	// InsertStickyEvent adds an event to the sticky events stream and returns
	// its position. An event already in the stream keeps its position.
	InsertStickyEvent(ctx context.Context, txn *sql.Tx, roomID, eventID, sender string, expiresAt spec.Timestamp) (types.StreamPosition, error)
	// SelectStickyEventsInRooms returns the sticky events in the given rooms
	// that are unexpired at now, with positions after from and up to and
	// including to, in stream order. A limit of zero or less returns them all.
	SelectStickyEventsInRooms(ctx context.Context, txn *sql.Tx, roomIDs []string, from, to types.StreamPosition, now spec.Timestamp, limit int) ([]types.StickyEvent, error)
	// SelectStickyEventsByID returns those of the given events that are
	// unexpired sticky events at now.
	SelectStickyEventsByID(ctx context.Context, txn *sql.Tx, eventIDs []string, now spec.Timestamp) ([]types.StickyEvent, error)
	// SelectMaxStickyEventID returns the latest position handed out in the
	// sticky events stream, which deleting rows does not move back.
	SelectMaxStickyEventID(ctx context.Context, txn *sql.Tx) (int64, error)
	// DeleteStickyEvent removes an event from the stream, as when it is redacted.
	DeleteStickyEvent(ctx context.Context, txn *sql.Tx, eventID string) error
	// DeleteExpiredStickyEvents removes the events that have expired by now.
	DeleteExpiredStickyEvents(ctx context.Context, txn *sql.Tx, now spec.Timestamp) error
	// PurgeStickyEvents removes all sticky events of a room.
	PurgeStickyEvents(ctx context.Context, txn *sql.Tx, roomID string) error
}
