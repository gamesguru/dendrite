// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package storage

import (
	"context"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/storage/shared"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type DatabaseTransaction interface {
	// EventsByTimestamp returns candidates in timestamp order, including backfilled events.
	EventsByTimestamp(ctx context.Context, roomID string, timestamp int64, afterID types.StreamPosition, backwards bool, limit int) ([]types.StreamEvent, error)
	sqlutil.Transaction
	SharedUsers

	// MaxStreamPositionForPDUs includes completed partial-state markers, which
	// share the PDU stream position space.
	MaxStreamPositionForPDUs(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForReceipts(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForInvites(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForAccountData(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForSendToDeviceMessages(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForNotificationData(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForPresence(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForRelations(ctx context.Context) (types.StreamPosition, error)
	MaxStreamPositionForStickyEvents(ctx context.Context) (types.StreamPosition, error)
	// StickyEventsInRooms returns the MSC4354 sticky events in the given rooms
	// that are unexpired at now, with stream positions after from and up to
	// and including to, in stream order. A limit of zero or less returns them all.
	StickyEventsInRooms(ctx context.Context, roomIDs []string, from, to types.StreamPosition, now spec.Timestamp, limit int) ([]types.StickyEvent, error)
	// StickyEventsByID returns those of the given events that are unexpired
	// MSC4354 sticky events at now.
	StickyEventsByID(ctx context.Context, eventIDs []string, now spec.Timestamp) ([]types.StickyEvent, error)

	CurrentState(ctx context.Context, roomID string, stateFilterPart *synctypes.StateFilter, excludeEventIDs []string) ([]*rstypes.HeaderedEvent, error)
	GetStateDeltasForFullStateSync(ctx context.Context, device *userapi.Device, r types.Range, userID string, stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI) ([]types.StateDelta, []string, error)
	GetStateDeltas(ctx context.Context, device *userapi.Device, r types.Range, userID string, stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI) ([]types.StateDelta, []string, error)
	// FullStateDeltas returns, for each room, a delta with the room's whole current
	// state as if the user had just joined it. Rooms without current state are left out.
	FullStateDeltas(ctx context.Context, device *userapi.Device, roomIDs []string, stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI) ([]types.StateDelta, error)
	// RoomStateDelta returns the state events of one room added within the
	// range that are still part of its state at the end of the range.
	RoomStateDelta(ctx context.Context, device *userapi.Device, roomID string, r types.Range, stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI) ([]*rstypes.HeaderedEvent, error)
	RoomIDsWithMembership(ctx context.Context, userID string, membership string) ([]string, error)
	// KickedRoomIDs returns rooms where the user was kicked (leave membership where sender != user).
	// Per MSC4186/Synapse behavior, kicked rooms should be included in the sliding sync room list.
	KickedRoomIDs(ctx context.Context, userID string) ([]string, error)
	MembershipCount(ctx context.Context, roomID, membership string, pos types.StreamPosition) (int, error)
	GetRoomSummary(ctx context.Context, roomID, userID string) (summary *types.Summary, err error)
	RecentEvents(ctx context.Context, roomIDs []string, r types.Range, eventFilter *synctypes.RoomEventFilter, chronologicalOrder bool, onlySyncEvents bool) (map[string]types.RecentEvents, error)
	// RoomsWithEventsSince returns a list of room IDs that have events with stream_position > since
	// This is used for incremental sync to filter rooms that haven't changed
	RoomsWithEventsSince(ctx context.Context, roomIDs []string, since types.StreamPosition) ([]string, error)
	// MaxStreamPositionsForRooms returns the maximum stream position (latest event) for each room.
	// This is used by sliding sync to sort rooms by activity (bump_stamp).
	MaxStreamPositionsForRooms(ctx context.Context, roomIDs []string) (map[string]types.StreamPosition, error)
	GetBackwardTopologyPos(ctx context.Context, events []*rstypes.HeaderedEvent) (types.TopologyToken, error)
	PositionInTopology(ctx context.Context, eventID string) (pos types.StreamPosition, spos types.StreamPosition, err error)
	InviteEventsInRange(ctx context.Context, targetUserID string, r types.Range) (map[string]*rstypes.HeaderedEvent, map[string]*rstypes.HeaderedEvent, types.StreamPosition, error)
	// RoomsWithInvitesInRange returns the rooms with an invite, or a retired invite, for the user in the range (r.From, r.To].
	// Used for incremental sync to filter rooms with invite changes
	RoomsWithInvitesInRange(ctx context.Context, targetUserID string, roomIDs []string, r types.Range) ([]string, error)
	PeeksInRange(ctx context.Context, userID, deviceID string, r types.Range) (peeks []types.Peek, err error)
	RoomReceiptsAfter(ctx context.Context, roomIDs []string, streamPos types.StreamPosition) (types.StreamPosition, []types.OutputReceiptEvent, error)
	// Per-connection receipt tracking for sliding sync (MSC4186)
	SelectLatestUserReceiptsForConnection(ctx context.Context, connectionKey int64, roomIDs []string, userID string) ([]types.OutputReceiptEvent, error)
	UpsertConnectionReceipt(ctx context.Context, connectionKey int64, roomID, receiptType, userID, eventID, threadID string, timestamp spec.Timestamp) error
	DeleteConnectionReceipts(ctx context.Context, connectionKey int64) error
	DeleteConnectionReceiptsForRoom(ctx context.Context, connectionKey int64, roomID string) error
	// AllJoinedUsersInRooms returns a map of room ID to a list of all joined user IDs.
	AllJoinedUsersInRooms(ctx context.Context) (map[string][]string, error)
	// AllJoinedUsersInRoom returns a map of room ID to a list of all joined user IDs for a given room.
	AllJoinedUsersInRoom(ctx context.Context, roomIDs []string) (map[string][]string, error)
	// AllPeekingDevicesInRooms returns a map of room ID to a list of all peeking devices.
	AllPeekingDevicesInRooms(ctx context.Context) (map[string][]types.PeekingDevice, error)
	// Events lookups a list of event by their event ID.
	// Returns a list of events matching the requested IDs found in the database.
	// If an event is not found in the database then it will be omitted from the list.
	// Returns an error if there was a problem talking with the database.
	// Does not include any transaction IDs in the returned events.
	Events(ctx context.Context, eventIDs []string) ([]*rstypes.HeaderedEvent, error)
	// EventsWithDevice is like Events but annotates the requesting device's
	// transaction ID on events that device sent.
	EventsWithDevice(ctx context.Context, device *userapi.Device, eventIDs []string, rsAPI api.SyncRoomserverAPI) ([]*rstypes.HeaderedEvent, error)
	// GetStateEvent returns the Matrix state event of a given type for a given room with a given state key
	// If no event could be found, returns nil
	// If there was an issue during the retrieval, returns an error
	GetStateEvent(ctx context.Context, roomID, evType, stateKey string) (*rstypes.HeaderedEvent, error)
	// GetStateEvents is GetStateEvent for many type and state key pairs at
	// once, keyed by pair. Pairs with no current state are absent.
	GetStateEvents(ctx context.Context, roomID string, keys []gomatrixserverlib.StateKeyTuple) (map[gomatrixserverlib.StateKeyTuple]*rstypes.HeaderedEvent, error)
	// GetStateEventsForRoom fetches the state events for a given room.
	// Returns an empty slice if no state events could be found for this room.
	// Returns an error if there was an issue with the retrieval.
	GetStateEventsForRoom(ctx context.Context, roomID string, stateFilterPart *synctypes.StateFilter) (stateEvents []*rstypes.HeaderedEvent, err error)
	// GetAccountDataInRange returns all account data for a given user inserted or
	// updated between two given positions
	// Returns a map following the format data[roomID] = []dataTypes
	// If no data is retrieved, returns an empty map
	// If there was an issue with the retrieval, returns an error
	GetAccountDataInRange(ctx context.Context, userID string, r types.Range, accountDataFilterPart *synctypes.EventFilter) (map[string][]string, types.StreamPosition, error)
	// GetEventsInTopologicalRange retrieves all of the events on a given ordering using the given extremities and limit.
	// If backwardsOrdering is true, the most recent event must be first, else last.
	// Returns the filtered StreamEvents on success. Returns **unfiltered** StreamEvents and ErrNoEventsForFilter if
	// the provided filter removed all events, this can be used to still calculate the start/end position. (e.g for `/messages`)
	GetEventsInTopologicalRange(ctx context.Context, from, to *types.TopologyToken, roomID string, filter *synctypes.RoomEventFilter, backwardOrdering bool) (events []types.StreamEvent, start, end types.TopologyToken, err error)
	// GetEventsBeforeStreamPosition retrieves, newest first in topological order, the events at or
	// before a stream position, for backward pagination from a stream token. When includeBackfilled
	// is set, backfilled events excluded from sync are also returned, up to the token's position.
	GetEventsBeforeStreamPosition(ctx context.Context, maxStreamPos types.StreamPosition, to *types.TopologyToken, roomID string, filter *synctypes.RoomEventFilter, includeBackfilled bool) (events []types.StreamEvent, start, end types.TopologyToken, err error)
	// RoomLiveStartPosition returns the first delivered non-create state event's
	// topological position, and false when the room has no such event.
	RoomLiveStartPosition(ctx context.Context, roomID string) (types.StreamPosition, bool, error)
	// LastExcludedEventAfterTopologyPosition returns the newest event excluded
	// from sync after position and at or before through in the room's topology.
	LastExcludedEventAfterTopologyPosition(ctx context.Context, roomID string, position, through types.TopologyToken) (types.TopologyToken, bool, error)
	// ProspectiveEventPosition returns the topological position the event would
	// receive from the stored positions of its prev events.
	ProspectiveEventPosition(ctx context.Context, event *rstypes.HeaderedEvent) (types.StreamPosition, error)
	// EventPositionInTopology returns the depth and stream position of the given event.
	EventPositionInTopology(ctx context.Context, eventID string) (types.TopologyToken, error)
	// EventPositionByStreamPosition resolves an event's current topology
	// position from its stable stream position.
	EventPositionByStreamPosition(ctx context.Context, roomID string, streamPos types.StreamPosition) (types.TopologyToken, error)
	// BackwardExtremitiesForRoom returns a map of backwards extremity event ID to a list of its prev_events.
	BackwardExtremitiesForRoom(ctx context.Context, roomID string) (backwardExtremities map[string][]string, err error)
	// StreamEventsToEvents converts streamEvent to Event. If device is non-nil and
	// matches the streamevent.transactionID device then the transaction ID gets
	// added to the unsigned section of the output event.
	StreamEventsToEvents(ctx context.Context, device *userapi.Device, in []types.StreamEvent, rsAPI api.SyncRoomserverAPI) []*rstypes.HeaderedEvent
	// SendToDeviceUpdatesForSync returns a list of send-to-device updates. It returns the
	// relevant events within the given ranges for the supplied user ID and device ID.
	SendToDeviceUpdatesForSync(ctx context.Context, userID, deviceID string, from, to types.StreamPosition) (pos types.StreamPosition, events []types.SendToDeviceEvent, err error)
	// GetRoomReceipts gets all receipts for a given roomID
	GetRoomReceipts(ctx context.Context, roomIDs []string, streamPos types.StreamPosition) ([]types.OutputReceiptEvent, error)
	SelectContextEvent(ctx context.Context, roomID, eventID string) (int, rstypes.HeaderedEvent, error)
	SelectContextBeforeEvent(ctx context.Context, id int, roomID string, filter *synctypes.RoomEventFilter) ([]*rstypes.HeaderedEvent, error)
	SelectContextAfterEvent(ctx context.Context, id int, roomID string, filter *synctypes.RoomEventFilter) (int, []*rstypes.HeaderedEvent, error)
	StreamToTopologicalPosition(ctx context.Context, roomID string, streamPos types.StreamPosition, backwardOrdering bool) (types.TopologyToken, error)
	IgnoresForUser(ctx context.Context, userID string) (*types.IgnoredUsers, error)
	// SelectMembershipForUser returns the membership of the user before and including the given position. If no membership can be found
	// returns "leave", the topological position and no error. If an error occurs, other than sql.ErrNoRows, returns that and an empty
	// string as the membership.
	SelectMembershipForUser(ctx context.Context, roomID, userID string, pos int64) (membership string, topologicalPos int64, err error)
	// SelectMembershipForUserAtStreamPosition returns the membership of the
	// user at or before the given stream position.
	SelectMembershipForUserAtStreamPosition(ctx context.Context, roomID, userID string, streamPos int64) (membership, eventID string, err error)
	// getUserUnreadNotificationCountsForRooms returns the unread notifications for the given rooms
	GetUserUnreadNotificationCountsForRooms(ctx context.Context, userID string, roomIDs map[string]string) (map[string]*eventutil.NotificationData, error)
	// GetUserNotificationRoomsAfter returns the rooms with a notification
	// row for the user written at a stream position in the range (after, upTo].
	// A row can be rewritten with identical counts.
	GetUserNotificationRoomsAfter(ctx context.Context, userID string, after, upTo types.StreamPosition) ([]string, error)
	GetPresences(ctx context.Context, userID []string) ([]*types.PresenceInternal, error)
	// ActivePresenceForUser returns the presence of users active since the given time who share
	// a room with the user, or whose server is one of partialServers.
	ActivePresenceForUser(ctx context.Context, since spec.Timestamp, userID string, partialServers []string) (map[string]*types.PresenceInternal, error)
	PresenceAfter(ctx context.Context, after types.StreamPosition, filter synctypes.EventFilter) (map[string]*types.PresenceInternal, error)
	ThreadRelations(ctx context.Context, roomID string, watermark types.StreamPosition, before types.TopologyToken, limit int) ([]types.ThreadRelation, error)
	// RelationsInTopologicalRange returns a page of a parent's children, following relations
	// of relations up to maxDepth levels, in topology order.
	RelationsInTopologicalRange(ctx context.Context, roomID, eventID, relType, eventType string, maxDepth int, from, to types.TopologyToken, backwards bool, limit int) ([]types.TopologicalRelation, error)
	// RelationTypesFor reports which of relTypes have children for each parent event, up to the relation watermark.
	RelationTypesFor(ctx context.Context, roomID string, eventIDs, relTypes []string, watermark types.StreamPosition) (map[string]map[string]bool, error)
	RelationsFor(ctx context.Context, roomID, eventID, relType, eventType string, from, to types.StreamPosition, backwards bool, limit int) (events []types.StreamEvent, prevBatch, nextBatch string, err error)
	// UnPartialStatedRoomsInRange returns room IDs that became fully-stated (completed
	// partial state resync) for a user in the given range. MSC3706 faster joins.
	UnPartialStatedRoomsInRange(ctx context.Context, userID string, r types.Range) ([]string, error)
}

type Database interface {
	Presence
	Notifications
	SlidingSync

	NewDatabaseSnapshot(ctx context.Context) (*shared.DatabaseTransaction, error)
	// NewDatabaseReader reads without holding a connection between queries.
	NewDatabaseReader(ctx context.Context) *shared.DatabaseTransaction
	NewDatabaseTransaction(ctx context.Context) (*shared.DatabaseTransaction, error)

	// Events lookups a list of event by their event ID.
	// Returns a list of events matching the requested IDs found in the database.
	// If an event is not found in the database then it will be omitted from the list.
	// Returns an error if there was a problem talking with the database.
	// Does not include any transaction IDs in the returned events.
	Events(ctx context.Context, eventIDs []string) ([]*rstypes.HeaderedEvent, error)
	// EventsWithDevice is like Events but annotates the requesting device's
	// transaction ID on events that device sent.
	EventsWithDevice(ctx context.Context, device *userapi.Device, eventIDs []string, rsAPI api.SyncRoomserverAPI) ([]*rstypes.HeaderedEvent, error)
	// WriteEvent into the database. It is not safe to call this function from multiple goroutines, as it would create races
	// when generating the sync stream position for this event. Returns the sync stream position for the inserted event.
	// Returns an error if there was a problem inserting this event.
	WriteEvent(ctx context.Context, ev *rstypes.HeaderedEvent, addStateEvents []*rstypes.HeaderedEvent,
		addStateEventIDs []string, removeStateEventIDs []string, transactionID *api.TransactionID, excludeFromSync bool,
		historyVisibility gomatrixserverlib.HistoryVisibility, purgePrevEventIDs ...string,
	) (types.StreamPosition, error)
	// WriteEventWithRewrite writes an output room event whose state rewrite is
	// compared with the current state and applied under the same room-serialized
	// transaction. It writes nothing and returns types.ErrStateEventsNotLoaded if
	// addStateEvents lacks an event which the rewrite adds to the current state.
	WriteEventWithRewrite(ctx context.Context, msg *api.OutputNewRoomEvent,
		addStateEvents []*rstypes.HeaderedEvent, excludeFromSync bool,
		purgePrevEventIDs ...string,
	) (types.StreamPosition, error)
	// WriteOldEvent classifies an old event inside the transaction that stores
	// its stream and topology positions. The classifier runs again on retries.
	// Classification failures are wrapped with tables.ErrEventSyncClassification
	// and roll back the write. Like WriteEvent, it must be called serially.
	WriteOldEvent(ctx context.Context, ev *rstypes.HeaderedEvent, historyVisibility gomatrixserverlib.HistoryVisibility,
		classifier tables.EventSyncClassifier, purgePrevEventIDs ...string) (types.StreamPosition, error)
	// UpdateEventJSON replaces the serialized event for an event already in the
	// sync timeline, for example when backfill discovers its redaction later.
	UpdateEventJSON(ctx context.Context, eventID string, event *rstypes.HeaderedEvent) error
	// ReplaceEventJSON restores event content from a roomserver copy after the
	// caller has checked its content hash. The roomserver copy's signatures are
	// not necessarily verified; each sync row keeps its own unsigned metadata
	// and signatures. In dry-run mode it performs no writes and returns the
	// statuses and hashes that would be written. Statuses distinguish updated,
	// would-update, missing, redacted, and skipped rows.
	ReplaceEventJSON(ctx context.Context, eventID string, event *rstypes.HeaderedEvent, dryRun bool) (outputStatus, stateStatus, outputHash, stateHash string, err error)
	// UpdateUnredactedEventJSON writes only if the stored JSON still matches
	// expectedJSON and the stored event is not redacted.
	UpdateUnredactedEventJSON(ctx context.Context, eventID string, expectedJSON []byte, event *rstypes.HeaderedEvent) (bool, error)
	// SelectRoomEventsAfterID returns up to limit stored events of a room with a row id greater than
	// afterID, in row id order, including events excluded from sync. limit must be positive.
	SelectRoomEventsAfterID(ctx context.Context, roomID string, afterID types.StreamPosition, limit int) ([]types.StreamEvent, error)
	// PurgeBackwardExtremitiesForEvent deletes any backward extremities in the room that cite prevEventID as the missing event.
	PurgeBackwardExtremitiesForEvent(ctx context.Context, roomID, prevEventID string) error
	// PurgeBackwardExtremitiesForEvents is PurgeBackwardExtremitiesForEvent for many events in one transaction.
	PurgeBackwardExtremitiesForEvents(ctx context.Context, roomID string, prevEventIDs []string) error
	// InsertStickyEvent adds an MSC4354 sticky event to the sticky events
	// stream and returns its position, which an event already in the stream
	// keeps. It first removes the events that have expired by now.
	InsertStickyEvent(ctx context.Context, roomID, eventID, sender string, expiresAt, now spec.Timestamp) (types.StreamPosition, error)
	// PurgeRoomState completely purges room state from the sync API. This is done when
	// receiving an output event that completely resets the state.
	PurgeRoomState(ctx context.Context, roomID string) error
	// CurrentStateEventIDs returns the event IDs of a room's current state in
	// the sync API, which is empty if the sync API has no state for the room.
	CurrentStateEventIDs(ctx context.Context, roomID string) ([]string, error)
	// HasStateDelta distinguishes a committed rewrite from a timeline-only copy.
	HasStateDelta(ctx context.Context, eventID string) (bool, error)
	// PurgeRoom entirely eliminates a room from the sync API, timeline, state and all.
	PurgeRoom(ctx context.Context, roomID string) error
	// DeleteRejectedEvents drops events that the roomserver found to be rejected after it had accepted them.
	DeleteRejectedEvents(ctx context.Context, roomID string, eventIDs []string) error
	// UpsertAccountData keeps track of new or updated account data, by saving the type
	// of the new/updated data, and the user ID and room ID the data is related to (empty)
	// room ID means the data isn't specific to any room)
	// If no data with the given type, user ID and room ID exists in the database,
	// creates a new row, else update the existing one
	// Returns an error if there was an issue with the upsert
	UpsertAccountData(ctx context.Context, userID, roomID, dataType string) (types.StreamPosition, error)
	// AddInviteEvent stores an invite or knock event for a user. The bool is
	// false when this event ID has already been retired.
	// If the event was successfully stored this returns the stream ID it was stored at.
	// Returns an error if there was a problem communicating with the database.
	AddInviteEvent(ctx context.Context, inviteEvent *rstypes.HeaderedEvent) (types.StreamPosition, bool, error)
	// RetireInviteEvent removes an old invite event from the database. Returns the new position of the retired invite.
	// Returns an error if there was a problem communicating with the database.
	RetireInviteEvent(ctx context.Context, inviteEventID, roomID string) (types.StreamPosition, error)
	// AddPeek adds a new peek to our DB for a given room by a given user's device.
	// Returns an error if there was a problem communicating with the database.
	AddPeek(ctx context.Context, RoomID, UserID, DeviceID string) (types.StreamPosition, error)
	// DeletePeek removes an existing peek from the database for a given room by a user's device.
	// Returns an error if there was a problem communicating with the database.
	DeletePeek(ctx context.Context, roomID, userID, deviceID string) (sp types.StreamPosition, err error)
	// DeletePeek deletes all peeks for a given room by a given user
	// Returns an error if there was a problem communicating with the database.
	DeletePeeks(ctx context.Context, RoomID, UserID string) (types.StreamPosition, error)
	// StoreNewSendForDeviceMessage stores a new send-to-device event for a user's device.
	StoreNewSendForDeviceMessage(ctx context.Context, userID, deviceID string, event gomatrixserverlib.SendToDeviceEvent) (types.StreamPosition, error)
	// CleanSendToDeviceUpdates removes all send-to-device messages BEFORE the specified
	// from position, preventing the send-to-device table from growing indefinitely.
	CleanSendToDeviceUpdates(ctx context.Context, userID, deviceID string, before types.StreamPosition) (err error)
	// GetFilter looks up the filter associated with a given local user and filter ID
	// and populates the target filter. Otherwise returns an error if no such filter exists
	// or if there was an error talking to the database.
	GetFilter(ctx context.Context, target *synctypes.Filter, localpart string, filterID string) error
	// PutFilter puts the passed filter into the database.
	// Returns the filterID as a string. Otherwise returns an error if something
	// goes wrong.
	PutFilter(ctx context.Context, localpart string, filter *synctypes.Filter) (string, error)
	// RedactEvent wipes an event in the database and sets the unsigned.redacted_because key to the redaction event
	RedactEvent(ctx context.Context, redactedEventID string, redactedBecause *rstypes.HeaderedEvent, querier api.QuerySenderIDAPI) error
	// StoreReceipt stores new receipt events
	StoreReceipt(ctx context.Context, roomId, receiptType, userId, eventId, threadID string, timestamp spec.Timestamp) (pos types.StreamPosition, changed bool, err error)
	UpdateIgnoresForUser(ctx context.Context, userID string, ignores *types.IgnoredUsers) error
	ReIndex(ctx context.Context, limit, afterID int64) (map[int64]rstypes.HeaderedEvent, error)
	UpdateRelations(ctx context.Context, event *rstypes.HeaderedEvent) error
	RedactRelations(ctx context.Context, roomID, redactedEventID string) error
	SelectMemberships(
		ctx context.Context,
		roomID string, pos types.TopologyToken,
		membership, notMembership *string,
	) (eventIDs []string, err error)
	// InsertUnPartialStatedRoom records that a room has completed its partial state resync (MSC3706).
	InsertUnPartialStatedRoom(ctx context.Context, roomID, userID string) (types.StreamPosition, error)
	// PopulateRoomStateAfterResync populates the sync API's current_room_state table after a
	// partial state resync completes (MSC3706). This is needed because state events stored as
	// outliers don't go through the normal WriteEvent flow that populates this table.
	PopulateRoomStateAfterResync(ctx context.Context, stateEvents []*rstypes.HeaderedEvent, joinedUserIDs []string) (types.StreamPosition, error)
}

type Presence interface {
	GetPresences(ctx context.Context, userIDs []string) ([]*types.PresenceInternal, error)
	UpdatePresence(ctx context.Context, userID string, presence types.Presence, statusMsg *string, lastActiveTS spec.Timestamp, fromSync bool) (types.StreamPosition, error)
}

type SharedUsers interface {
	// SharedUsers returns a subset of otherUserIDs that share a room with userID.
	SharedUsers(ctx context.Context, userID string, otherUserIDs []string) ([]string, error)
}

type Notifications interface {
	// UpsertRoomUnreadNotificationCounts updates the notification statistics about a (user, room) key.
	UpsertRoomUnreadNotificationCounts(ctx context.Context, userID string, data *eventutil.NotificationData) (types.StreamPosition, error)
}

type SlidingSync interface {
	// ===== Room Metadata (Phase 12 optimization) =====
	// GetSlidingSyncRoomMetadata returns the interface for room metadata operations
	GetSlidingSyncRoomMetadata() tables.SlidingSyncRoomMetadata

	// ===== Connection Management =====
	// GetOrCreateConnection retrieves an existing connection or creates a new one
	// Returns connection_key (not connection_position!)
	GetOrCreateConnection(ctx context.Context, userID, deviceID, connID string) (connectionKey int64, err error)

	// ===== Position Management =====
	// CreateConnectionPosition creates a new position for a connection
	// Returns the connection_position that goes in the pos token
	CreateConnectionPosition(ctx context.Context, connectionKey int64) (connectionPosition int64, err error)
	// ValidateConnectionPosition checks if a position token is valid for a connection
	ValidateConnectionPosition(ctx context.Context, connectionPosition int64, expectedConnectionKey int64) error
	// MarkConnectionPositionComplete records that a position was fully written
	// and handed to the client.
	MarkConnectionPositionComplete(ctx context.Context, connectionKey, connectionPosition int64) error

	// ===== Stream Management (Delta Tracking) =====
	// GetConnectionStreams retrieves all stream states for a connection (latest across all positions).
	// Returns map[roomID]map[stream]*StreamState.
	//
	// Deprecated: Use GetConnectionStreamsByPosition for incremental syncs to avoid old state bleeding in.
	GetConnectionStreams(ctx context.Context, connectionKey int64) (map[string]map[string]*types.SlidingSyncStreamState, error)
	// GetConnectionStreamsByPosition retrieves stream states for a specific position
	// This is used for incremental syncs to get the state as it was at that exact position
	GetConnectionStreamsByPosition(ctx context.Context, connectionPosition int64) (map[string]map[string]*types.SlidingSyncStreamState, error)
	// UpdateConnectionStream stores stream state for a room at a position
	UpdateConnectionStream(ctx context.Context, connectionPosition int64, roomID, stream, roomStatus, lastToken string) error
	// DeleteOtherConnectionPositions removes positions older than the acknowledged
	// one, and newer positions that never completed.
	DeleteOtherConnectionPositions(ctx context.Context, connectionKey int64, keepPosition int64) error
	// DeleteConnectionReceipts removes all delivered receipt state for a connection
	// This should be called on fresh sync (no pos token) to ensure receipts are re-delivered
	DeleteConnectionReceipts(ctx context.Context, connectionKey int64) error
	// DeleteConnectionReceiptsForRoom removes delivered receipt state for a specific room
	// This should be called when timeline expansion occurs to ensure receipts are re-delivered
	DeleteConnectionReceiptsForRoom(ctx context.Context, connectionKey int64, roomID string) error

	// ===== Room Config Management =====
	// GetOrCreateRequiredStateID gets or creates a required_state ID for deduplication
	GetOrCreateRequiredStateID(ctx context.Context, connectionKey int64, requiredStateJSON string) (requiredStateID int64, err error)
	// UpdateRoomConfig stores the room config used at a position
	UpdateRoomConfig(ctx context.Context, connectionPosition int64, roomID string, timelineLimit int, requiredStateID int64) error
	// GetLatestRoomConfig retrieves the most recent room config for a room on a connection
	GetLatestRoomConfig(ctx context.Context, connectionKey int64, roomID string) (*types.SlidingSyncRoomConfig, error)
	// GetLatestRoomConfigsBatch retrieves the most recent room configs for multiple rooms on a connection
	// This is a batch version of GetLatestRoomConfig to avoid N+1 queries
	GetLatestRoomConfigsBatch(ctx context.Context, connectionKey int64, roomIDs []string) (map[string]*types.SlidingSyncRoomConfig, error)
	// GetRoomConfigsByPosition retrieves all room configs for a specific position
	// Used to load previous room configs for copy-forward during sync
	GetRoomConfigsByPosition(ctx context.Context, connectionPosition int64) (map[string]*types.SlidingSyncRoomConfig, error)
	// GetRequiredState retrieves the required_state JSON by ID
	GetRequiredState(ctx context.Context, requiredStateID int64) (requiredStateJSON string, err error)

	// ===== List Management =====
	// GetConnectionList retrieves the cached room IDs for a list (JSON array)
	GetConnectionList(ctx context.Context, connectionKey int64, listName string) (roomIDsJSON string, exists bool, err error)
	// UpdateConnectionList stores the current room IDs for a list (JSON array)
	UpdateConnectionList(ctx context.Context, connectionKey int64, listName string, roomIDsJSON string) error
	// GetConnectionListWindow retrieves the room IDs a list had at a connection position.
	GetConnectionListWindow(ctx context.Context, connectionKey int64, listName string, connectionPosition int64) (roomIDsJSON string, exists bool, err error)
	// UpdateConnectionListWindow stores the room IDs a list had at a connection position.
	UpdateConnectionListWindow(ctx context.Context, connectionKey int64, listName string, connectionPosition int64, roomIDsJSON string) error
}
