package shared

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type DatabaseTransaction struct {
	*Database
	ctx context.Context
	txn *sql.Tx
}

func (d *DatabaseTransaction) Commit() error {
	if d.txn == nil {
		return nil
	}
	return d.txn.Commit()
}

func (d *DatabaseTransaction) Rollback() error {
	if d.txn == nil {
		return nil
	}
	return d.txn.Rollback()
}

func (d *DatabaseTransaction) MaxStreamPositionForPDUs(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.OutputEvents.SelectMaxEventID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.OutputEvents.SelectMaxEventID: %w", err)
	}
	membershipID, err := d.Memberships.SelectMaxStreamPosition(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.Memberships.SelectMaxStreamPosition: %w", err)
	}
	if int64(membershipID) > id {
		id = int64(membershipID)
	}
	markerID, err := d.UnPartialStatedRooms.SelectMaxUnPartialStatedRoomID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.UnPartialStatedRooms.SelectMaxUnPartialStatedRoomID: %w", err)
	}
	if markerID > id {
		id = markerID
	}
	return types.StreamPosition(id), nil
}

func (d *DatabaseTransaction) MaxStreamPositionForReceipts(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.Receipts.SelectMaxReceiptID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.Receipts.SelectMaxReceiptID: %w", err)
	}
	return types.StreamPosition(id), nil
}

func (d *DatabaseTransaction) MaxStreamPositionForInvites(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.Invites.SelectMaxInviteID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.Invites.SelectMaxInviteID: %w", err)
	}
	return types.StreamPosition(id), nil
}

func (d *DatabaseTransaction) MaxStreamPositionForSendToDeviceMessages(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.SendToDevice.SelectMaxSendToDeviceMessageID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.SendToDevice.SelectMaxSendToDeviceMessageID: %w", err)
	}
	return types.StreamPosition(id), nil
}

func (d *DatabaseTransaction) MaxStreamPositionForAccountData(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.AccountData.SelectMaxAccountDataID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.Invites.SelectMaxAccountDataID: %w", err)
	}
	return types.StreamPosition(id), nil
}

func (d *DatabaseTransaction) MaxStreamPositionForNotificationData(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.NotificationData.SelectMaxID(ctx, d.txn)
	if err != nil {
		return 0, fmt.Errorf("d.NotificationData.SelectMaxID: %w", err)
	}
	return types.StreamPosition(id), nil
}

func (d *DatabaseTransaction) CurrentState(ctx context.Context, roomID string, stateFilterPart *synctypes.StateFilter, excludeEventIDs []string) ([]*rstypes.HeaderedEvent, error) {
	return d.CurrentRoomState.SelectCurrentState(ctx, d.txn, roomID, stateFilterPart, excludeEventIDs)
}

func (d *DatabaseTransaction) Events(ctx context.Context, eventIDs []string) ([]*rstypes.HeaderedEvent, error) {
	streamEvents, err := d.OutputEvents.SelectEvents(ctx, d.txn, eventIDs, nil, false)
	if err != nil {
		return nil, err
	}
	return d.StreamEventsToEvents(ctx, nil, streamEvents, nil), nil
}

func (d *DatabaseTransaction) RoomIDsWithMembership(ctx context.Context, userID string, membership string) ([]string, error) {
	return d.CurrentRoomState.SelectRoomIDsWithMembership(ctx, d.txn, userID, membership)
}

// KickedRoomIDs returns rooms where the user was kicked (leave membership where sender != user).
// Per MSC4186/Synapse behavior, kicked rooms should be included in the sliding sync room list.
func (d *DatabaseTransaction) KickedRoomIDs(ctx context.Context, userID string) ([]string, error) {
	return d.CurrentRoomState.SelectKickedRoomIDs(ctx, d.txn, userID)
}

func (d *DatabaseTransaction) MembershipCount(ctx context.Context, roomID, membership string, pos types.StreamPosition) (int, error) {
	return d.Memberships.SelectMembershipCount(ctx, d.txn, roomID, membership, pos)
}

func (d *DatabaseTransaction) SelectMembershipForUser(ctx context.Context, roomID, userID string, pos int64) (membership string, topologicalPos int64, err error) {
	return d.Memberships.SelectMembershipForUser(ctx, d.txn, roomID, userID, pos)
}

func (d *DatabaseTransaction) SelectMembershipForUserAtStreamPosition(ctx context.Context, roomID, userID string, streamPos int64) (membership, eventID string, err error) {
	return d.Memberships.SelectMembershipForUserAtStreamPosition(ctx, d.txn, roomID, userID, streamPos)
}

func (d *DatabaseTransaction) GetRoomSummary(ctx context.Context, roomID, userID string) (*types.Summary, error) {
	summary := &types.Summary{Heroes: []string{}}

	joinCount, err := d.CurrentRoomState.SelectMembershipCount(ctx, d.txn, roomID, spec.Join)
	if err != nil {
		return summary, err
	}
	inviteCount, err := d.CurrentRoomState.SelectMembershipCount(ctx, d.txn, roomID, spec.Invite)
	if err != nil {
		return summary, err
	}
	summary.InvitedMemberCount = &inviteCount
	summary.JoinedMemberCount = &joinCount

	// Get the room name and canonical alias, if any
	filter := synctypes.DefaultStateFilter()
	filterTypes := []string{spec.MRoomName, spec.MRoomCanonicalAlias}
	filterRooms := []string{roomID}

	filter.Types = &filterTypes
	filter.Rooms = &filterRooms
	evs, err := d.CurrentRoomState.SelectCurrentState(ctx, d.txn, roomID, &filter, nil)
	if err != nil {
		return summary, err
	}

	for _, ev := range evs {
		switch ev.Type() {
		case spec.MRoomName:
			if gjson.GetBytes(ev.Content(), "name").Str != "" {
				return summary, nil
			}
		case spec.MRoomCanonicalAlias:
			if gjson.GetBytes(ev.Content(), "alias").Str != "" {
				return summary, nil
			}
		}
	}

	// If there's no room name or canonical alias, get the room heroes, excluding the user
	heroes, err := d.CurrentRoomState.SelectRoomHeroes(ctx, d.txn, roomID, userID, []string{spec.Join, spec.Invite})
	if err != nil {
		return summary, err
	}

	// "When no joined or invited members are available, this should consist of the banned and left users"
	if len(heroes) == 0 {
		heroes, err = d.CurrentRoomState.SelectRoomHeroes(ctx, d.txn, roomID, userID, []string{spec.Leave, spec.Ban})
		if err != nil {
			return summary, err
		}
	}
	summary.Heroes = heroes

	return summary, nil
}

func (d *DatabaseTransaction) RecentEvents(ctx context.Context, roomIDs []string, r types.Range, eventFilter *synctypes.RoomEventFilter, chronologicalOrder bool, onlySyncEvents bool) (map[string]types.RecentEvents, error) {
	return d.OutputEvents.SelectRecentEvents(ctx, d.txn, roomIDs, r, eventFilter, chronologicalOrder, onlySyncEvents)
}

func (d *DatabaseTransaction) RoomsWithEventsSince(ctx context.Context, roomIDs []string, since types.StreamPosition) ([]string, error) {
	return d.OutputEvents.SelectRoomsWithEventsSince(ctx, d.txn, roomIDs, since)
}

func (d *DatabaseTransaction) MaxStreamPositionsForRooms(ctx context.Context, roomIDs []string) (map[string]types.StreamPosition, error) {
	return d.OutputEvents.SelectMaxStreamPositionsForRooms(ctx, d.txn, roomIDs)
}

func (d *DatabaseTransaction) PositionInTopology(ctx context.Context, eventID string) (pos types.StreamPosition, spos types.StreamPosition, err error) {
	return d.Topology.SelectPositionInTopology(ctx, d.txn, eventID)
}

func (d *DatabaseTransaction) InviteEventsInRange(ctx context.Context, targetUserID string, r types.Range) (map[string]*rstypes.HeaderedEvent, map[string]*rstypes.HeaderedEvent, types.StreamPosition, error) {
	return d.Invites.SelectInviteEventsInRange(ctx, d.txn, targetUserID, r)
}

func (d *DatabaseTransaction) RoomsWithInvitesInRange(ctx context.Context, targetUserID string, roomIDs []string, r types.Range) ([]string, error) {
	return d.Invites.SelectRoomsWithInvitesInRange(ctx, d.txn, targetUserID, roomIDs, r)
}

func (d *DatabaseTransaction) PeeksInRange(ctx context.Context, userID, deviceID string, r types.Range) (peeks []types.Peek, err error) {
	return d.Peeks.SelectPeeksInRange(ctx, d.txn, userID, deviceID, r)
}

func (d *DatabaseTransaction) RoomReceiptsAfter(ctx context.Context, roomIDs []string, streamPos types.StreamPosition) (types.StreamPosition, []types.OutputReceiptEvent, error) {
	return d.Receipts.SelectRoomReceiptsAfter(ctx, d.txn, roomIDs, streamPos)
}

// Per-connection receipt tracking for sliding sync (MSC4186).
func (d *DatabaseTransaction) SelectLatestUserReceiptsForConnection(ctx context.Context, connectionKey int64, roomIDs []string, userID string) ([]types.OutputReceiptEvent, error) {
	return d.Receipts.SelectLatestUserReceiptsForConnection(ctx, d.txn, connectionKey, roomIDs, userID)
}

func (d *DatabaseTransaction) UpsertConnectionReceipt(ctx context.Context, connectionKey int64, roomID, receiptType, userID, eventID, threadID string, timestamp spec.Timestamp) error {
	return d.Receipts.UpsertConnectionReceipt(ctx, d.txn, connectionKey, roomID, receiptType, userID, eventID, threadID, timestamp)
}

func (d *DatabaseTransaction) DeleteConnectionReceipts(ctx context.Context, connectionKey int64) error {
	return d.Receipts.DeleteConnectionReceipts(ctx, d.txn, connectionKey)
}

// EventsWithDevice looks up events and annotates the device's transaction ID
// on events the device sent, as required by GET /rooms/{roomId}/event/{eventId}.
func (d *DatabaseTransaction) EventsWithDevice(
	ctx context.Context, device *userapi.Device, eventIDs []string, rsAPI api.SyncRoomserverAPI,
) ([]*rstypes.HeaderedEvent, error) {
	streamEvents, err := d.OutputEvents.SelectEvents(ctx, d.txn, eventIDs, nil, false)
	if err != nil {
		return nil, err
	}
	return d.StreamEventsToEvents(ctx, device, streamEvents, rsAPI), nil
}

func (d *DatabaseTransaction) AllJoinedUsersInRooms(ctx context.Context) (map[string][]string, error) {
	return d.CurrentRoomState.SelectJoinedUsers(ctx, d.txn)
}

func (d *DatabaseTransaction) AllJoinedUsersInRoom(ctx context.Context, roomIDs []string) (map[string][]string, error) {
	return d.CurrentRoomState.SelectJoinedUsersInRoom(ctx, d.txn, roomIDs)
}

func (d *DatabaseTransaction) AllPeekingDevicesInRooms(ctx context.Context) (map[string][]types.PeekingDevice, error) {
	return d.Peeks.SelectPeekingDevices(ctx, d.txn)
}

func (d *DatabaseTransaction) SharedUsers(ctx context.Context, userID string, otherUserIDs []string) ([]string, error) {
	return d.CurrentRoomState.SelectSharedUsers(ctx, d.txn, userID, otherUserIDs)
}

func (d *DatabaseTransaction) GetStateEvent(
	ctx context.Context, roomID, evType, stateKey string,
) (*rstypes.HeaderedEvent, error) {
	return d.CurrentRoomState.SelectStateEvent(ctx, d.txn, roomID, evType, stateKey)
}

func (d *DatabaseTransaction) GetStateEvents(
	ctx context.Context, roomID string, keys []gomatrixserverlib.StateKeyTuple,
) (map[gomatrixserverlib.StateKeyTuple]*rstypes.HeaderedEvent, error) {
	return d.CurrentRoomState.SelectStateEvents(ctx, d.txn, roomID, keys)
}

func (d *DatabaseTransaction) GetStateEventsForRoom(
	ctx context.Context, roomID string, stateFilter *synctypes.StateFilter,
) (stateEvents []*rstypes.HeaderedEvent, err error) {
	stateEvents, err = d.CurrentRoomState.SelectCurrentState(ctx, d.txn, roomID, stateFilter, nil)
	return
}

// GetAccountDataInRange returns all account data for a given user inserted or
// updated between two given positions
// Returns a map following the format data[roomID] = []dataTypes
// If no data is retrieved, returns an empty map
// If there was an issue with the retrieval, returns an error.
func (d *DatabaseTransaction) GetAccountDataInRange(
	ctx context.Context, userID string, r types.Range,
	accountDataFilterPart *synctypes.EventFilter,
) (map[string][]string, types.StreamPosition, error) {
	return d.AccountData.SelectAccountDataInRange(ctx, d.txn, userID, r, accountDataFilterPart)
}

func (d *DatabaseTransaction) GetEventsInTopologicalRange(
	ctx context.Context,
	from, to *types.TopologyToken,
	roomID string,
	filter *synctypes.RoomEventFilter,
	backwardOrdering bool,
) (events []types.StreamEvent, start, end types.TopologyToken, err error) {
	var minDepth, maxDepth, streamPosAtFrom types.StreamPosition
	if backwardOrdering {
		// Backward ordering means the 'from' token has a higher depth than the 'to' token
		minDepth = to.Depth
		maxDepth = from.Depth
		// for cases where we have say 5 events with the same depth, the TopologyToken needs to
		// know which of the 5 the client has seen. This is done by using the PDU position.
		// Events with the same maxDepth but less than this PDU position will be returned.
		streamPosAtFrom = from.PDUPosition
	} else {
		// Forward ordering means the 'from' token has a lower depth than the 'to' token.
		minDepth = from.Depth
		maxDepth = to.Depth
		// Events which share the from token's depth but were persisted after it
		// are still ahead of the cursor, so forward pagination must return them.
		streamPosAtFrom = from.PDUPosition
	}

	// Select the event IDs from the defined range.
	var eIDs []string
	eIDs, start, end, err = d.Topology.SelectEventIDsInRange(
		ctx, d.txn, roomID, minDepth, maxDepth, streamPosAtFrom, filter.Limit, !backwardOrdering,
	)
	if err != nil {
		return
	}

	// Retrieve the events' contents using their IDs.
	events, err = d.OutputEvents.SelectEvents(ctx, d.txn, eIDs, filter, true)
	if err != nil {
		return
	}

	return
}

// GetEventsBeforeStreamPosition retrieves, newest first in topological order,
// the events at or before a stream position and deeper than the to token.
// With includeBackfilled, backfilled events (excluded from sync) persisted after
// the position are also returned, below the position's own topological depth;
// without it, backfilled events are never returned.
func (d *DatabaseTransaction) GetEventsBeforeStreamPosition(
	ctx context.Context,
	maxStreamPos types.StreamPosition,
	to *types.TopologyToken,
	roomID string,
	filter *synctypes.RoomEventFilter,
	includeBackfilled bool,
) (events []types.StreamEvent, start, end types.TopologyToken, err error) {
	var eIDs []string
	// Backfilled history is stored after the token was issued, but must not be
	// newer than the position the token refers to. Depth 0 means no stored event
	// sits at or below the token (a prev_batch from before any local event, such
	// as a room joined over federation): all backfilled history is older than it,
	// so it is not bounded.
	maxBackfillDepth := types.StreamPosition(math.MaxInt64)
	if includeBackfilled {
		pos, perr := d.StreamToTopologicalPosition(ctx, roomID, maxStreamPos, true)
		if perr != nil {
			return nil, types.TopologyToken{}, types.TopologyToken{}, perr
		}
		if pos.Depth > 0 {
			maxBackfillDepth = pos.Depth
			// A token is the position just before the first synced event of its
			// timeline, so history must stay reachable up to that event's depth.
			// The parents of a join stored before them (a late-arriving
			// backfill) sit deeper than any event persisted at or below the
			// token, so the depth found above alone would cut them off.
			first, ferr := d.Topology.SelectFirstSyncedDepthAfterStreamPosition(ctx, d.txn, roomID, maxStreamPos)
			switch {
			case ferr == nil:
				if first > maxBackfillDepth {
					maxBackfillDepth = first
				}
			case !errors.Is(ferr, sql.ErrNoRows):
				return nil, types.TopologyToken{}, types.TopologyToken{}, fmt.Errorf("d.Topology.SelectFirstSyncedDepthAfterStreamPosition: %w", ferr)
			}
		}
	}
	eIDs, start, end, err = d.Topology.SelectEventIDsBeforeStreamPosition(
		ctx, d.txn, roomID, to.Depth, maxStreamPos, maxBackfillDepth, filter.Limit, includeBackfilled,
	)
	if err != nil {
		return
	}
	events, err = d.OutputEvents.SelectEvents(ctx, d.txn, eIDs, filter, true)
	return
}

func (d *DatabaseTransaction) BackwardExtremitiesForRoom(
	ctx context.Context, roomID string,
) (backwardExtremities map[string][]string, err error) {
	return d.BackwardExtremities.SelectBackwardExtremitiesForRoom(ctx, d.txn, roomID)
}

func (d *DatabaseTransaction) RoomLiveStartPosition(
	ctx context.Context, roomID string,
) (types.StreamPosition, bool, error) {
	return d.Topology.SelectLiveStartPosition(ctx, d.txn, roomID)
}

// LastExcludedEventAfterTopologyPosition returns the newest event excluded
// from sync after position and at or before through in the room's topology.
func (d *DatabaseTransaction) LastExcludedEventAfterTopologyPosition(
	ctx context.Context, roomID string, position, through types.TopologyToken,
) (types.TopologyToken, bool, error) {
	return d.Topology.LastExcludedEventAfterTopologyPosition(ctx, d.txn, roomID, position, through)
}

func (d *DatabaseTransaction) ProspectiveEventPosition(
	ctx context.Context, event *rstypes.HeaderedEvent,
) (types.StreamPosition, error) {
	return d.Topology.ProspectiveEventPosition(ctx, d.txn, event)
}

func (d *DatabaseTransaction) EventPositionInTopology(
	ctx context.Context, eventID string,
) (types.TopologyToken, error) {
	depth, stream, err := d.Topology.SelectPositionInTopology(ctx, d.txn, eventID)
	if err != nil {
		return types.TopologyToken{}, err
	}
	return types.TopologyToken{Depth: depth, PDUPosition: stream}, nil
}

// EventPositionByStreamPosition resolves an event's current topology position
// from its stable room stream position. It lets /messages re-anchor a
// previously issued topology cursor after a late-parent repair moved events.
func (d *DatabaseTransaction) EventPositionByStreamPosition(
	ctx context.Context, roomID string, streamPos types.StreamPosition,
) (types.TopologyToken, error) {
	depth, stream, err := d.Topology.SelectPositionByStreamPosition(ctx, d.txn, roomID, streamPos)
	if err != nil {
		return types.TopologyToken{}, err
	}
	return types.TopologyToken{Depth: depth, PDUPosition: stream}, nil
}

// EventPositionsInTopology returns current positions for multiple events in a
// single query. IDs not stored in topology are omitted; callers must handle
// missing map entries.
func (d *DatabaseTransaction) EventPositionsInTopology(
	ctx context.Context, eventIDs []string,
) (map[string]types.TopologyToken, error) {
	return d.Topology.SelectPositionsInTopology(ctx, d.txn, eventIDs)
}

func (d *DatabaseTransaction) StreamToTopologicalPosition(
	ctx context.Context, roomID string, streamPos types.StreamPosition, backwardOrdering bool,
) (types.TopologyToken, error) {
	topoPos, err := d.Topology.SelectStreamToTopologicalPosition(ctx, d.txn, roomID, streamPos, backwardOrdering)
	switch {
	case errors.Is(err, sql.ErrNoRows) && backwardOrdering: // no events in range, going backward
		// The token precedes every stored event, for instance a prev_batch issued
		// at the first event of a room joined over federation. Anchor it at that
		// first event's depth: depth is not a clock (a remote server can restart
		// it), so an unbounded cursor would start at the deepest events and skip
		// the history that sits below the first event.
		depth, firstErr := d.Topology.SelectFirstSyncedDepthAfterStreamPosition(ctx, d.txn, roomID, streamPos)
		if firstErr != nil && !errors.Is(firstErr, sql.ErrNoRows) {
			return types.TopologyToken{}, fmt.Errorf("d.Topology.SelectFirstSyncedDepthAfterStreamPosition: %w", firstErr)
		}
		return types.TopologyToken{Depth: depth, PDUPosition: streamPos}, nil
	case errors.Is(err, sql.ErrNoRows) && !backwardOrdering: // no events in range, going forward
		return types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64}, nil
	case err != nil: // some other error happened
		return types.TopologyToken{}, fmt.Errorf("d.Topology.SelectStreamToTopologicalPosition: %w", err)
	default:
		return types.TopologyToken{Depth: topoPos, PDUPosition: streamPos}, nil
	}
}

// GetBackwardTopologyPos retrieves the backward topology position, i.e. the position of the
// oldest event in the room's topology.
func (d *DatabaseTransaction) GetBackwardTopologyPos(
	ctx context.Context,
	events []*rstypes.HeaderedEvent,
) (types.TopologyToken, error) {
	zeroToken := types.TopologyToken{}
	if len(events) == 0 {
		return zeroToken, nil
	}
	pos, spos, err := d.Topology.SelectPositionInTopology(ctx, d.txn, events[0].EventID())
	if err != nil {
		return zeroToken, err
	}
	tok := types.TopologyToken{Depth: pos, PDUPosition: spos}
	tok.Decrement()
	return tok, nil
}

// GetStateDeltas returns the state deltas between fromPos and toPos,
// exclusive of oldPos, inclusive of newPos, for the rooms in which
// the user has new membership events.
// A list of joined room IDs is also returned in case the caller needs it.
//
//nolint:gocyclo
func (d *DatabaseTransaction) GetStateDeltas(
	ctx context.Context, device *userapi.Device,
	r types.Range, userID string,
	stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI,
) (deltas []types.StateDelta, joinedRoomsIDs []string, err error) {
	// Implement membership change algorithm: https://github.com/matrix-org/synapse/blob/v0.19.3/synapse/handlers/sync.py#L821
	// - Get membership list changes for this user in this sync response
	// - For each room which has membership list changes:
	//     * Check if the room is 'newly joined' (insufficient to just check for a join event because we allow dupe joins TODO).
	//       If it is, then we need to send the full room state down (and 'limited' is always true).
	//     * Check if user is still CURRENTLY invited to the room. If so, add room to 'invited' block.
	//     * Check if the user is CURRENTLY (TODO) left/banned. If so, add room to 'archived' block.
	// - Get all CURRENTLY joined rooms, and add them to 'joined' block.

	// Look up all memberships for the user. We only care about rooms that a
	// user has ever interacted with — joined to, kicked/banned from, left.
	memberships, err := d.CurrentRoomState.SelectRoomIDsWithAnyMembership(ctx, d.txn, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	allRoomIDs := make([]string, 0, len(memberships))
	joinedRoomIDs := make([]string, 0, len(memberships))
	for roomID, membership := range memberships {
		allRoomIDs = append(allRoomIDs, roomID)
		if membership == spec.Join {
			joinedRoomIDs = append(joinedRoomIDs, roomID)
		}
	}

	// get all the state events ever (i.e. for all available rooms) between these two positions
	stateNeeded, eventMap, err := d.OutputEvents.SelectStateInRange(ctx, d.txn, r, nil, allRoomIDs)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	state, err := d.fetchStateEvents(ctx, d.txn, stateNeeded, eventMap, rsAPI)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	// get all the state events ever (i.e. for all available rooms) between these two positions
	stateFiltered := state
	// avoid hitting the database if the result would be the same as above
	if !isStatefilterEmpty(stateFilter) {
		var stateNeededFiltered map[string]map[string]bool
		var eventMapFiltered map[string]types.StreamEvent
		stateNeededFiltered, eventMapFiltered, err = d.OutputEvents.SelectStateInRange(ctx, d.txn, r, stateFilter, allRoomIDs)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, nil, nil
			}
			return nil, nil, err
		}
		stateFiltered, err = d.fetchStateEvents(ctx, d.txn, stateNeededFiltered, eventMapFiltered, rsAPI)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, nil, nil
			}
			return nil, nil, err
		}
	}

	// find out which rooms this user is peeking, if any.
	// We do this before joins so any peeks get overwritten
	peeks, err := d.Peeks.SelectPeeksInRange(ctx, d.txn, userID, device.ID, r)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, err
	}

	// add peek blocks
	for _, peek := range peeks {
		if peek.New {
			// send full room state down instead of a delta
			var s []types.StreamEvent
			s, err = d.currentStateStreamEventsForRoom(ctx, peek.RoomID, stateFilter)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					continue
				}
				return nil, nil, err
			}
			state[peek.RoomID] = s
		}
		if !peek.Deleted {
			deltas = append(deltas, types.StateDelta{
				Membership:  spec.Peek,
				StateEvents: d.StreamEventsToEvents(ctx, device, state[peek.RoomID], rsAPI),
				RoomID:      peek.RoomID,
			})
		}
	}

	// handle newly joined rooms and non-joined rooms
	newlyJoinedRooms := make(map[string]bool, len(state))
	for roomID, stateStreamEvents := range state {
		for _, ev := range stateStreamEvents {
			// Look for our membership in the state events and skip over any
			// membership events that are not related to us.
			membership, prevMembership := getMembershipFromEvent(ctx, ev.PDU, userID, rsAPI)
			if membership == "" {
				continue
			}

			if membership == spec.Join {
				// If our membership is now join but the previous membership wasn't
				// then this is a "join transition", so we'll insert this room.
				if prevMembership != membership {
					newlyJoinedRooms[roomID] = true
					// Get the full room state, as we'll send that down for a newly
					// joined room instead of a delta.
					var s []types.StreamEvent
					if s, err = d.currentStateStreamEventsForRoom(ctx, roomID, stateFilter); err != nil {
						if errors.Is(err, sql.ErrNoRows) {
							continue
						}
						return nil, nil, err
					}

					// Add the information for this room into the state so that
					// it will get added with all of the rest of the joined rooms.
					stateFiltered[roomID] = s
				}

				// We won't add joined rooms into the delta at this point as they
				// are added later on.
				continue
			}

			deltas = append(deltas, types.StateDelta{
				Membership:    membership,
				MembershipPos: ev.StreamPosition,
				StateEvents:   d.StreamEventsToEvents(ctx, device, stateFiltered[roomID], rsAPI),
				RoomID:        roomID,
			})
			break
		}
	}

	// A repair can make the user joined without an event in the range. Most
	// rooms have no membership change at all, so find those that do at once
	// instead of comparing the ends of the range room by room.
	membershipChanged := map[string]bool{}
	if len(joinedRoomIDs) > 0 && !r.Backwards && r.High() > r.Low() {
		changedRoomIDs, changedErr := d.Memberships.SelectRoomsWithMembershipChange(ctx, d.txn, userID, joinedRoomIDs, r.Low(), r.High())
		if changedErr != nil {
			return nil, nil, fmt.Errorf("d.Memberships.SelectRoomsWithMembershipChange: %w", changedErr)
		}
		for _, roomID := range changedRoomIDs {
			membershipChanged[roomID] = true
		}
	}

	// Finally, add in currently joined rooms, including those from the
	// join transitions above.
	for _, joinedRoomID := range joinedRoomIDs {
		if !newlyJoinedRooms[joinedRoomID] && membershipChanged[joinedRoomID] {
			previous, _, previousErr := d.SelectMembershipForUserAtStreamPosition(ctx, joinedRoomID, userID, int64(r.Low()))
			current, _, currentErr := d.SelectMembershipForUserAtStreamPosition(ctx, joinedRoomID, userID, int64(r.High()))
			rejoined := false
			if previousErr == nil && currentErr == nil && previous == spec.Join && current == spec.Join {
				// The user may have left and been joined again in between.
				since, sinceErr := d.Memberships.LatestJoinStreamPosition(ctx, d.txn, joinedRoomID, userID)
				if sinceErr != nil && !errors.Is(sinceErr, sql.ErrNoRows) {
					return nil, nil, fmt.Errorf("d.Memberships.LatestJoinStreamPosition: %w", sinceErr)
				}
				rejoined = sinceErr == nil && since > r.Low() && since <= r.High()
			}
			if previousErr == nil && currentErr == nil && (previous != spec.Join || rejoined) && current == spec.Join {
				fullState, stateErr := d.currentStateStreamEventsForRoom(ctx, joinedRoomID, stateFilter)
				if stateErr != nil {
					if errors.Is(stateErr, sql.ErrNoRows) {
						continue
					}
					return nil, nil, stateErr
				}
				stateFiltered[joinedRoomID] = fullState
				newlyJoinedRooms[joinedRoomID] = true
				// A membership from before the join, such as the leave, is outdated.
				deltas = slices.DeleteFunc(deltas, func(delta types.StateDelta) bool {
					return delta.RoomID == joinedRoomID && delta.Membership != spec.Peek
				})
			}
		}
		deltas = append(deltas, types.StateDelta{
			Membership:  spec.Join,
			StateEvents: d.StreamEventsToEvents(ctx, device, stateFiltered[joinedRoomID], rsAPI),
			RoomID:      joinedRoomID,
			NewlyJoined: newlyJoinedRooms[joinedRoomID],
		})
	}

	return deltas, joinedRoomIDs, nil
}

// RoomStateDelta returns the state changes of one room within the range: the
// state events added in it that are still part of the room state at its end.
// The state filter applies as for GetStateDeltas.
func (d *DatabaseTransaction) RoomStateDelta(
	ctx context.Context, device *userapi.Device, roomID string,
	r types.Range, stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI,
) ([]*rstypes.HeaderedEvent, error) {
	if isStatefilterEmpty(stateFilter) {
		stateFilter = nil
	}
	stateNeeded, eventMap, err := d.OutputEvents.SelectStateInRange(ctx, d.txn, r, stateFilter, []string{roomID})
	if err != nil {
		return nil, err
	}
	state, err := d.fetchStateEvents(ctx, d.txn, stateNeeded, eventMap, rsAPI)
	if err != nil {
		return nil, err
	}
	return d.StreamEventsToEvents(ctx, device, state[roomID], rsAPI), nil
}

// GetStateDeltasForFullStateSync is a variant of getStateDeltas used for /sync
// requests with full_state=true.
// Fetches full state for all joined rooms and uses selectStateInRange to get
// updates for other rooms.
func (d *DatabaseTransaction) GetStateDeltasForFullStateSync(
	ctx context.Context, device *userapi.Device,
	r types.Range, userID string,
	stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI,
) ([]types.StateDelta, []string, error) {
	// Look up all memberships for the user. We only care about rooms that a
	// user has ever interacted with — joined to, kicked/banned from, left.
	memberships, err := d.CurrentRoomState.SelectRoomIDsWithAnyMembership(ctx, d.txn, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	allRoomIDs := make([]string, 0, len(memberships))
	joinedRoomIDs := make([]string, 0, len(memberships))
	for roomID, membership := range memberships {
		allRoomIDs = append(allRoomIDs, roomID)
		if membership == spec.Join {
			joinedRoomIDs = append(joinedRoomIDs, roomID)
		}
	}

	// Use a reasonable initial capacity
	deltas := make(map[string]types.StateDelta)

	peeks, err := d.Peeks.SelectPeeksInRange(ctx, d.txn, userID, device.ID, r)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, err
	}

	// Add full states for all peeking rooms
	for _, peek := range peeks {
		if !peek.Deleted {
			s, stateErr := d.currentStateStreamEventsForRoom(ctx, peek.RoomID, stateFilter)
			if stateErr != nil {
				if errors.Is(stateErr, sql.ErrNoRows) {
					continue
				}
				return nil, nil, stateErr
			}
			deltas[peek.RoomID] = types.StateDelta{
				Membership:  spec.Peek,
				StateEvents: d.StreamEventsToEvents(ctx, device, s, rsAPI),
				RoomID:      peek.RoomID,
			}
		}
	}

	// Get all the state events ever between these two positions
	stateNeeded, eventMap, err := d.OutputEvents.SelectStateInRange(ctx, d.txn, r, stateFilter, allRoomIDs)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	state, err := d.fetchStateEvents(ctx, d.txn, stateNeeded, eventMap, rsAPI)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	for roomID, stateStreamEvents := range state {
		for _, ev := range stateStreamEvents {
			if membership, _ := getMembershipFromEvent(ctx, ev.PDU, userID, rsAPI); membership != "" {
				if membership != spec.Join { // We've already added full state for all joined rooms above.
					deltas[roomID] = types.StateDelta{
						Membership:    membership,
						MembershipPos: ev.StreamPosition,
						StateEvents:   d.StreamEventsToEvents(ctx, device, stateStreamEvents, rsAPI),
						RoomID:        roomID,
					}
				}

				break
			}
		}
	}

	// Add full states for all joined rooms
	for _, joinedRoomID := range joinedRoomIDs {
		s, stateErr := d.currentStateStreamEventsForRoom(ctx, joinedRoomID, stateFilter)
		if stateErr != nil {
			if errors.Is(stateErr, sql.ErrNoRows) {
				continue
			}
			return nil, nil, stateErr
		}
		deltas[joinedRoomID] = types.StateDelta{
			Membership:  spec.Join,
			StateEvents: d.StreamEventsToEvents(ctx, device, s, rsAPI),
			RoomID:      joinedRoomID,
		}
	}

	// Create a response array.
	result := make([]types.StateDelta, len(deltas))
	i := 0
	for _, delta := range deltas {
		result[i] = delta
		i++
	}

	return result, joinedRoomIDs, nil
}

func (d *DatabaseTransaction) currentStateStreamEventsForRoom(
	ctx context.Context, roomID string,
	stateFilter *synctypes.StateFilter,
) ([]types.StreamEvent, error) {
	allState, err := d.CurrentRoomState.SelectCurrentState(ctx, d.txn, roomID, stateFilter, nil)
	if err != nil {
		return nil, err
	}
	s := make([]types.StreamEvent, len(allState))
	for i := 0; i < len(s); i++ {
		s[i] = types.StreamEvent{HeaderedEvent: allState[i], StreamPosition: 0}
	}
	return s, nil
}

func (d *DatabaseTransaction) SendToDeviceUpdatesForSync(
	ctx context.Context,
	userID, deviceID string,
	from, to types.StreamPosition,
) (types.StreamPosition, []types.SendToDeviceEvent, error) {
	// First of all, get our send-to-device updates for this user.
	lastPos, events, err := d.SendToDevice.SelectSendToDeviceMessages(ctx, d.txn, userID, deviceID, from, to)
	if err != nil {
		return from, nil, fmt.Errorf("d.SendToDevice.SelectSendToDeviceMessages: %w", err)
	}
	// If there's nothing to do then stop here.
	if len(events) == 0 {
		return to, nil, nil
	}
	return lastPos, events, nil
}

func (d *DatabaseTransaction) GetRoomReceipts(ctx context.Context, roomIDs []string, streamPos types.StreamPosition) ([]types.OutputReceiptEvent, error) {
	_, receipts, err := d.Receipts.SelectRoomReceiptsAfter(ctx, d.txn, roomIDs, streamPos)
	return receipts, err
}

func (d *DatabaseTransaction) GetUserNotificationRoomsAfter(ctx context.Context, userID string, after, upTo types.StreamPosition) ([]string, error) {
	return d.NotificationData.SelectUserRoomIDsAfter(ctx, d.txn, userID, after, upTo)
}

func (d *DatabaseTransaction) GetUserUnreadNotificationCountsForRooms(ctx context.Context, userID string, rooms map[string]string) (map[string]*eventutil.NotificationData, error) {
	roomIDs := make([]string, 0, len(rooms))
	for roomID, membership := range rooms {
		if membership != spec.Join {
			continue
		}
		roomIDs = append(roomIDs, roomID)
	}
	return d.NotificationData.SelectUserUnreadCountsForRooms(ctx, d.txn, userID, roomIDs)
}

func (d *DatabaseTransaction) GetPresences(ctx context.Context, userIDs []string) ([]*types.PresenceInternal, error) {
	return d.Presence.GetPresenceForUsers(ctx, d.txn, userIDs)
}

func (d *DatabaseTransaction) PresenceAfter(ctx context.Context, after types.StreamPosition, filter synctypes.EventFilter) (map[string]*types.PresenceInternal, error) {
	return d.Presence.GetPresenceAfter(ctx, d.txn, after, filter)
}

func (d *DatabaseTransaction) MaxStreamPositionForPresence(ctx context.Context) (types.StreamPosition, error) {
	return d.Presence.GetMaxPresenceID(ctx, d.txn)
}

// DeleteRejectedEvents drops events that the roomserver found to be rejected after it
// had accepted them, from the timeline, the current state, the topology and the relations.
func (d *Database) DeleteRejectedEvents(ctx context.Context, roomID string, eventIDs []string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		if err := d.CurrentRoomState.DeleteRoomStateByEventIDs(ctx, txn, eventIDs); err != nil {
			return fmt.Errorf("d.CurrentRoomState.DeleteRoomStateByEventIDs: %w", err)
		}
		for _, eventID := range eventIDs {
			if err := d.Relations.DeleteRelation(ctx, txn, roomID, eventID); err != nil {
				return fmt.Errorf("d.Relations.DeleteRelation: %w", err)
			}
			if err := d.OutputEvents.DeleteEvent(ctx, txn, eventID); err != nil {
				return fmt.Errorf("d.OutputEvents.DeleteEvent: %w", err)
			}
			if err := d.Topology.DeleteEventFromTopology(ctx, txn, eventID); err != nil {
				return fmt.Errorf("d.Topology.DeleteEventFromTopology: %w", err)
			}
		}
		return nil
	})
}

func (d *Database) PurgeRoom(ctx context.Context, roomID string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		if err := d.BackwardExtremities.PurgeBackwardExtremities(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge backward extremities: %w", err)
		}
		if err := d.CurrentRoomState.DeleteRoomStateForRoom(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge current room state: %w", err)
		}
		if err := d.Invites.PurgeInvites(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge invites: %w", err)
		}
		if err := d.Memberships.PurgeMemberships(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge memberships: %w", err)
		}
		if err := d.NotificationData.PurgeNotificationData(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge notification data: %w", err)
		}
		if err := d.OutputEvents.PurgeEvents(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge events: %w", err)
		}
		if err := d.Topology.PurgeEventsTopology(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge events topology: %w", err)
		}
		if err := d.Peeks.PurgePeeks(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge peeks: %w", err)
		}
		if err := d.Receipts.PurgeReceipts(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge receipts: %w", err)
		}
		if err := d.StickyEvents.PurgeStickyEvents(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge sticky events: %w", err)
		}
		return nil
	})
}

func (d *Database) RepairRoomState(
	ctx context.Context, roomID, latestEventID string, stateEvents []*rstypes.HeaderedEvent,
) error {
	_, err := d.repairRoomState(ctx, roomID, latestEventID, stateEvents, false)
	return err
}

// RepairRoomStateWithJoins is RepairRoomState and also gives newly added join
// memberships a fresh PDU stream position, so incremental syncs can deliver the
// join transition even though a repair adds no room event.
func (d *Database) RepairRoomStateWithJoins(
	ctx context.Context, roomID, latestEventID string, stateEvents []*rstypes.HeaderedEvent,
) (types.StreamPosition, error) {
	return d.repairRoomState(ctx, roomID, latestEventID, stateEvents, true)
}

func (d *Database) repairRoomState(
	ctx context.Context, roomID, latestEventID string, stateEvents []*rstypes.HeaderedEvent, markJoins bool,
) (markerPos types.StreamPosition, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		depth, pos, err := d.Topology.SelectPositionInTopology(ctx, txn, latestEventID)
		if errors.Is(err, sql.ErrNoRows) {
			// A redaction is not stored until its target arrives, so date the
			// change by the newest event there is.
			var eventIDs []string
			var newest types.TopologyToken
			eventIDs, newest, _, err = d.Topology.SelectEventIDsInRange(ctx, txn, roomID, -1, math.MaxInt64, math.MaxInt64, 1, false)
			if err == nil && len(eventIDs) == 0 {
				err = sql.ErrNoRows
			}
			depth, pos = newest.Depth, newest.PDUPosition
		}
		if err != nil {
			return fmt.Errorf("d.Topology.SelectPositionInTopology: %w", err)
		}
		currentIDs, err := d.CurrentRoomState.SelectRoomStateEventIDs(ctx, txn, roomID)
		if err != nil {
			return fmt.Errorf("d.CurrentRoomState.SelectRoomStateEventIDs: %w", err)
		}
		stale := make(map[string]struct{}, len(currentIDs))
		for _, id := range currentIDs {
			stale[id] = struct{}{}
		}
		var added []*rstypes.HeaderedEvent
		for _, event := range stateEvents {
			if _, ok := stale[event.EventID()]; ok {
				delete(stale, event.EventID())
				continue
			}
			added = append(added, event)
		}
		if markJoins {
			for _, event := range added {
				if event.Type() != spec.MRoomMember || event.StateKey() == nil {
					continue
				}
				if membership, mErr := event.Membership(); mErr == nil && membership == spec.Join {
					freshPos, posErr := d.OutputEvents.NextStreamPosition(ctx, txn)
					if posErr != nil {
						return fmt.Errorf("d.OutputEvents.NextStreamPosition: %w", posErr)
					}
					pos = freshPos
					markerPos = freshPos
					break
				}
			}
		}
		if err = d.updateRoomState(ctx, txn, slices.Collect(maps.Keys(stale)), added, pos, depth); err != nil {
			return err
		}
		if markJoins && markerPos == 0 {
			// A redelivery can arrive after the state transaction committed but
			// before the consumer advanced its in-memory PDU stream. Reuse the
			// stored position of the current repaired join so the retry advances
			// and wakes sync again.
			for _, event := range stateEvents {
				stateKey := event.StateKey()
				if event.Type() != spec.MRoomMember || stateKey == nil {
					continue
				}
				membership, mErr := event.Membership()
				if mErr != nil || membership != spec.Join {
					continue
				}
				userID := *stateKey
				if event.StateKeyResolved != nil {
					userID = *event.StateKeyResolved
				}
				currentMembership, currentEventID, selectErr := d.Memberships.SelectMembershipForUserAtStreamPosition(
					ctx, txn, roomID, userID, math.MaxInt64,
				)
				if selectErr != nil {
					return fmt.Errorf("d.Memberships.SelectMembershipForUserAtStreamPosition: %w", selectErr)
				}
				if currentMembership == spec.Join && currentEventID == event.EventID() {
					currentPos, posErr := d.Memberships.SelectMaxStreamPosition(ctx, txn)
					if posErr != nil {
						return fmt.Errorf("d.Memberships.SelectMaxStreamPosition: %w", posErr)
					}
					if currentPos > markerPos {
						markerPos = currentPos
					}
				}
			}
		}
		return nil
	})
	return markerPos, err
}

func (d *Database) PurgeRoomState(
	ctx context.Context, roomID string,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		// If the event is a create event then we'll delete all of the existing
		// data for the room. The only reason that a create event would be replayed
		// to us in this way is if we're about to receive the entire room state.
		if err := d.CurrentRoomState.DeleteRoomStateForRoom(ctx, txn, roomID); err != nil {
			return fmt.Errorf("d.CurrentRoomState.DeleteRoomStateForRoom: %w", err)
		}
		return nil
	})
}

func (d *Database) CurrentStateEventIDs(
	ctx context.Context, roomID string,
) ([]string, error) {
	return d.CurrentRoomState.SelectRoomStateEventIDs(ctx, nil, roomID)
}

func (d *DatabaseTransaction) MaxStreamPositionForRelations(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.Relations.SelectMaxRelationID(ctx, d.txn)
	return types.StreamPosition(id), err
}

func (d *DatabaseTransaction) MaxStreamPositionForStickyEvents(ctx context.Context) (types.StreamPosition, error) {
	id, err := d.StickyEvents.SelectMaxStickyEventID(ctx, d.txn)
	return types.StreamPosition(id), err
}

// StickyEventsInRooms returns the MSC4354 sticky events in the given rooms
// that are unexpired at now, with stream positions after from and up to and
// including to, in stream order. A limit of zero or less returns them all.
func (d *DatabaseTransaction) StickyEventsInRooms(
	ctx context.Context, roomIDs []string, from, to types.StreamPosition, now spec.Timestamp, limit int,
) ([]types.StickyEvent, error) {
	return d.StickyEvents.SelectStickyEventsInRooms(ctx, d.txn, roomIDs, from, to, now, limit)
}

// StickyEventsByID returns those of the given events that are unexpired
// MSC4354 sticky events at now.
func (d *DatabaseTransaction) StickyEventsByID(
	ctx context.Context, eventIDs []string, now spec.Timestamp,
) ([]types.StickyEvent, error) {
	return d.StickyEvents.SelectStickyEventsByID(ctx, d.txn, eventIDs, now)
}

func isStatefilterEmpty(filter *synctypes.StateFilter) bool {
	if filter == nil {
		return true
	}
	switch {
	case filter.NotTypes != nil && len(*filter.NotTypes) > 0:
		return false
	case filter.Types != nil && len(*filter.Types) > 0:
		return false
	case filter.Senders != nil && len(*filter.Senders) > 0:
		return false
	case filter.NotSenders != nil && len(*filter.NotSenders) > 0:
		return false
	case filter.NotRooms != nil && len(*filter.NotRooms) > 0:
		return false
	case filter.ContainsURL != nil:
		return false
	default:
		return true
	}
}

func (d *DatabaseTransaction) RelationsFor(ctx context.Context, roomID, eventID, relType, eventType string, from, to types.StreamPosition, backwards bool, limit int) (
	events []types.StreamEvent, prevBatch, nextBatch string, err error,
) {
	r := types.Range{
		From:      from,
		To:        to,
		Backwards: backwards,
	}

	if r.Backwards && r.From == 0 {
		// If we're working backwards (dir=b) and there's no ?from= specified then
		// we will automatically want to work backwards from the current position,
		// so find out what that is.
		if r.From, err = d.MaxStreamPositionForRelations(ctx); err != nil {
			return nil, "", "", fmt.Errorf("d.MaxStreamPositionForRelations: %w", err)
		}
		// The result normally isn't inclusive of the event *at* the ?from=
		// position, so add 1 here so that we include the most recent relation.
		r.From++
	} else if !r.Backwards && r.To == 0 {
		// If we're working forwards (dir=f) and there's no ?to= specified then
		// we will automatically want to work forwards towards the current position,
		// so find out what that is.
		if r.To, err = d.MaxStreamPositionForRelations(ctx); err != nil {
			return nil, "", "", fmt.Errorf("d.MaxStreamPositionForRelations: %w", err)
		}
	}

	// First look up any relations from the database. We add one to the limit here
	// so that we can tell if we're overflowing, as we will only set the "next_batch"
	// in the response if we are.
	relations, _, err := d.Relations.SelectRelationsInRange(ctx, d.txn, roomID, eventID, relType, eventType, r, limit+1)
	if err != nil {
		return nil, "", "", fmt.Errorf("d.Relations.SelectRelationsInRange: %w", err)
	}

	// If we specified a relation type then just get those results, otherwise collate
	// them from all of the returned relation types.
	entries := []types.RelationEntry{}
	if relType != "" {
		entries = relations[relType]
	} else {
		for _, e := range relations {
			entries = append(entries, e...)
		}
	}

	// If there were no entries returned, there were no relations, so stop at this point.
	if len(entries) == 0 {
		return nil, "", "", nil
	}

	// Otherwise, let's try and work out what sensible prev_batch and next_batch values
	// could be. We've requested an extra event by adding one to the limit already so
	// that we can determine whether or not to provide a "next_batch", so trim off that
	// event off the end if needs be.
	if len(entries) > limit {
		entries = entries[:len(entries)-1]
		nextBatch = fmt.Sprintf("%d", entries[len(entries)-1].Position)
	}
	// TODO: set prevBatch? doesn't seem to affect the tests...

	// Extract all of the event IDs from the relation entries so that we can pull the
	// events out of the database. Then go and fetch the events.
	eventIDs := make([]string, 0, len(entries))
	for _, entry := range entries {
		eventIDs = append(eventIDs, entry.EventID)
	}
	events, err = d.OutputEvents.SelectEvents(ctx, d.txn, eventIDs, nil, true)
	if err != nil {
		return nil, "", "", fmt.Errorf("d.OutputEvents.SelectEvents: %w", err)
	}

	return events, prevBatch, nextBatch, nil
}

// FullStateDeltas returns, for each room, a delta with the room's whole current
// state as if the user had just joined it. Rooms without current state are left out.
func (d *DatabaseTransaction) FullStateDeltas(
	ctx context.Context, device *userapi.Device, roomIDs []string,
	stateFilter *synctypes.StateFilter, rsAPI api.SyncRoomserverAPI,
) ([]types.StateDelta, error) {
	deltas := make([]types.StateDelta, 0, len(roomIDs))
	for _, roomID := range roomIDs {
		s, err := d.currentStateStreamEventsForRoom(ctx, roomID, stateFilter)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return nil, err
		}
		deltas = append(deltas, types.StateDelta{
			Membership:  spec.Join,
			NewlyJoined: true,
			StateEvents: d.StreamEventsToEvents(ctx, device, s, rsAPI),
			RoomID:      roomID,
		})
	}
	return deltas, nil
}

// UnPartialStatedRoomsInRange returns room IDs that became fully-stated (completed
// partial state resync) for a user in the given range. This is used by MSC3706 faster
// joins to force room summary updates when partial state resync completes.
func (d *DatabaseTransaction) UnPartialStatedRoomsInRange(
	ctx context.Context, userID string, r types.Range,
) ([]string, error) {
	roomIDs, _, err := d.UnPartialStatedRooms.SelectUnPartialStatedRoomsInRange(ctx, d.txn, userID, r)
	return roomIDs, err
}

// ThreadRelations returns a bounded batch of thread replies in topology order.
func (d *DatabaseTransaction) ThreadRelations(ctx context.Context, roomID string, watermark types.StreamPosition, before types.TopologyToken, limit int) ([]types.ThreadRelation, error) {
	return d.Relations.SelectThreadRelations(ctx, d.txn, roomID, watermark, before, limit)
}

// RelationsInTopologicalRange returns a page of a parent's children in topology order.
func (d *DatabaseTransaction) RelationsInTopologicalRange(ctx context.Context, roomID, eventID, relType, eventType string, maxDepth int, from, to types.TopologyToken, backwards bool, limit int) ([]types.TopologicalRelation, error) {
	return d.Relations.SelectRelationsInTopologicalRange(ctx, d.txn, roomID, eventID, relType, eventType, maxDepth, from, to, backwards, limit)
}

// RelationTypesFor reports which of relTypes have children for each parent event, up to the relation watermark.
func (d *DatabaseTransaction) RelationTypesFor(ctx context.Context, roomID string, eventIDs, relTypes []string, watermark types.StreamPosition) (map[string]map[string]bool, error) {
	return d.Relations.SelectRelationTypesForEvents(ctx, d.txn, roomID, eventIDs, relTypes, watermark)
}

// EventsByTimestamp returns candidates in timestamp order using an exclusive cursor after the first batch.
func (d *DatabaseTransaction) EventsByTimestamp(ctx context.Context, roomID string, timestamp int64, afterID types.StreamPosition, backwards bool, limit int) ([]types.StreamEvent, error) {
	return d.OutputEvents.SelectEventsByTimestamp(ctx, d.txn, roomID, timestamp, afterID, backwards, limit)
}
