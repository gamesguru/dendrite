// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package query

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/clientapi/auth/authtypes"
	fsAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/roomserver/acls"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/internal/helpers"
	"codefloe.com/pat-s/zendrite/roomserver/state"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	// "codefloe.com/pat-s/zendrite/roomserver/internal".
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
)

type Queryer struct {
	DB                storage.Database
	Cache             caching.RoomServerCaches
	IsLocalServerName func(spec.ServerName) bool
	ServerACLs        *acls.ServerACLs
	Cfg               *config.Zendrite
	FSAPI             fsAPI.RoomserverFederationAPI
}

func (r *Queryer) RestrictedRoomJoinInfo(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID, localServerName spec.ServerName) (*gomatrixserverlib.RestrictedRoomJoinInfo, error) {
	roomInfo, err := r.QueryRoomInfo(ctx, roomID)
	if err != nil || roomInfo == nil || roomInfo.IsStub() {
		return nil, err
	}

	req := api.QueryServerJoinedToRoomRequest{
		ServerName: localServerName,
		RoomID:     roomID.String(),
	}
	res := api.QueryServerJoinedToRoomResponse{}
	if err = r.QueryServerJoinedToRoom(ctx, &req, &res); err != nil {
		util.GetLogger(ctx).WithError(err).Error("rsAPI.QueryServerJoinedToRoom failed")
		return nil, fmt.Errorf("InternalServerError: Failed to query room: %w", err)
	}

	userJoinedToRoom, err := r.UserJoinedToRoom(ctx, roomInfo.RoomNID, senderID)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("rsAPI.UserJoinedToRoom failed")
		return nil, fmt.Errorf("InternalServerError: %w", err)
	}

	locallyJoinedUsers, err := r.LocallyJoinedUsers(ctx, roomInfo.RoomVersion, roomInfo.RoomNID)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("rsAPI.GetLocallyJoinedUsers failed")
		return nil, fmt.Errorf("InternalServerError: %w", err)
	}

	return &gomatrixserverlib.RestrictedRoomJoinInfo{
		LocalServerInRoom: res.RoomExists && res.IsInRoom,
		UserJoinedToRoom:  userJoinedToRoom,
		JoinedUsers:       locallyJoinedUsers,
	}, nil
}

// QueryLatestEventsAndState implements api.RoomserverInternalAPI.
func (r *Queryer) QueryLatestEventsAndState(
	ctx context.Context,
	request *api.QueryLatestEventsAndStateRequest,
	response *api.QueryLatestEventsAndStateResponse,
) error {
	return helpers.QueryLatestEventsAndState(ctx, r.DB, r, request, response)
}

// QueryStateAfterEvents implements api.RoomserverInternalAPI.
func (r *Queryer) QueryStateAfterEvents(
	ctx context.Context,
	request *api.QueryStateAfterEventsRequest,
	response *api.QueryStateAfterEventsResponse,
) error {
	info, err := r.DB.RoomInfo(ctx, request.RoomID)
	if err != nil {
		return err
	}
	if info == nil || (info.IsStub() && !request.AllowStubRoom) {
		return nil
	}

	roomState := state.NewStateResolution(r.DB, info, r)
	response.RoomExists = true
	response.RoomVersion = info.RoomVersion
	response.StateIncomplete = r.stateIncomplete(ctx, info)

	prevStates, err := r.DB.StateAtEventIDs(ctx, request.PrevEventIDs)
	if err != nil {
		var missingEventErr types.MissingEventError
		if errors.As(err, &missingEventErr) {
			return nil
		}
		return err
	}
	response.PrevEventsExist = true

	var stateEntries []types.StateEntry
	if len(request.StateToFetch) == 0 {
		// Look up all of the current room state.
		stateEntries, err = roomState.LoadCombinedStateAfterEvents(
			ctx, prevStates,
		)
	} else {
		// Look up the current state for the requested tuples.
		stateEntries, err = roomState.LoadStateAfterEventsForStringTuples(
			ctx, prevStates, request.StateToFetch,
		)
	}
	if err != nil {
		var missingEventErr2 types.MissingEventError
		if errors.As(err, &missingEventErr2) {
			return nil
		}
		var missingStateErr types.MissingStateError
		if errors.As(err, &missingStateErr) {
			return nil
		}
		return err
	}

	stateEvents, err := helpers.LoadStateEvents(ctx, r.DB, info, stateEntries)
	if err != nil {
		return err
	}

	if len(request.PrevEventIDs) > 1 {
		var authEventIDs []string
		for _, e := range stateEvents {
			authEventIDs = append(authEventIDs, e.AuthEventIDs()...)
		}
		authEventIDs = util.UniqueStrings(authEventIDs)

		authEvents, err := GetAuthChain(ctx, r.DB.EventsFromIDs, info, authEventIDs)
		if err != nil {
			return fmt.Errorf("getAuthChain: %w", err)
		}

		// Duplicate the state set so ResolveConflictsNew has ≥2 sets as required.
		// splitConflictedUnconflicted deduplicates by event ID, so unconflicted
		// events pass the "present in every set" check while events with duplicate
		// state key tuples are correctly identified as conflicted.
		stateEvents, err = gomatrixserverlib.ResolveConflictsNew(
			info.RoomVersion, [][]gomatrixserverlib.PDU{stateEvents, stateEvents}, gomatrixserverlib.ToPDUs(authEvents), func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
				return r.QueryUserIDForSender(ctx, roomID, senderID)
			},
			func(eventID string) bool {
				isRejected, rejectedErr := r.DB.IsEventRejected(ctx, info.RoomNID, eventID)
				if rejectedErr != nil {
					return true
				}
				return isRejected
			},
		)
		if err != nil {
			return fmt.Errorf("state.ResolveConflictsAdhoc: %w", err)
		}
	}

	for _, event := range stateEvents {
		response.StateEvents = append(response.StateEvents, &types.HeaderedEvent{PDU: event})
	}

	return nil
}

// QueryRoomReconciliationState returns the room's non-rejected timeline event
// IDs and forward extremities for MSC4521 reconciliation.
func (r *Queryer) QueryRoomReconciliationState(
	ctx context.Context,
	req *api.QueryRoomReconciliationStateRequest,
	res *api.QueryRoomReconciliationStateResponse,
) error {
	info, err := r.DB.RoomInfo(ctx, req.RoomID)
	if err != nil {
		return err
	}
	if info == nil || info.IsStub() {
		return fmt.Errorf("room %s: %w", req.RoomID, types.ErrRoomNotFound)
	}
	// Read the extremities first: events are only ever added, so a later read
	// of the event list is guaranteed to include every extremity read here.
	latest, _, _, err := r.DB.LatestEventIDs(ctx, info.RoomNID)
	if err != nil {
		return err
	}
	eventIDs, err := r.DB.EventIDsInRoom(ctx, info.RoomNID)
	if err != nil {
		return err
	}
	var isServerInRoom bool
	if req.ServerName != "" {
		isServerInRoom, err = r.DB.GetServerInRoom(ctx, info.RoomNID, req.ServerName)
		if err != nil {
			return fmt.Errorf("check server membership for reconciliation: %w", err)
		}
		visibleEventIDs := eventIDs[:0]
		for _, eventID := range eventIDs {
			allowed, _, err := helpers.CheckServerEventAccess(
				ctx, r.DB, info, req.RoomID, eventID, req.ServerName, isServerInRoom, r,
			)
			if err != nil {
				return fmt.Errorf("check reconciliation event visibility for %s: %w", eventID, err)
			}
			if allowed {
				visibleEventIDs = append(visibleEventIDs, eventID)
			}
		}
		eventIDs = visibleEventIDs
	}
	if req.ServerName != "" {
		// Extremities name events, so the frame must not reveal one the
		// requesting server cannot see. frame_id is derived from this set.
		visibleLatest := latest[:0]
		for _, eventID := range latest {
			allowed, _, err := helpers.CheckServerEventAccess(
				ctx, r.DB, info, req.RoomID, eventID, req.ServerName, isServerInRoom, r,
			)
			if err != nil {
				return fmt.Errorf("check reconciliation extremity visibility for %s: %w", eventID, err)
			}
			if allowed {
				visibleLatest = append(visibleLatest, eventID)
			}
		}
		latest = visibleLatest
	}
	// LatestEventIDs builds its slice from a map of event NIDs, so its order
	// changes between calls. Sort it to keep the MSC4521 frame deterministic.
	sort.Strings(latest)
	res.RoomVersion = info.RoomVersion
	res.EventIDs = eventIDs
	res.ForwardExtremities = latest
	return nil
}

// QueryEventsByID queries a list of events by event ID for one room. If no room is specified, it will try to determine
// which room to use by querying the first event's room ID. Returned events include
// local event orderings, also indexed by event ID in response.EventNIDs. Rejected
// events are omitted when ExcludeRejected is set. An empty event list or unknown
// room returns without adding events; database and rejection-filter errors propagate.
func (r *Queryer) QueryEventsByID(
	ctx context.Context,
	request *api.QueryEventsByIDRequest,
	response *api.QueryEventsByIDResponse,
) error {
	if len(request.EventIDs) == 0 {
		return nil
	}
	var err error
	// We didn't receive a room ID, we need to fetch it first before we can continue.
	// This happens for e.g. ` /_matrix/federation/v1/event/{eventId}`
	var roomInfo *types.RoomInfo
	if request.RoomID == "" {
		var eventNIDs map[string]types.EventMetadata
		eventNIDs, err = r.DB.EventNIDs(ctx, []string{request.EventIDs[0]})
		if err != nil {
			return err
		}
		if len(eventNIDs) == 0 {
			return nil
		}
		roomInfo, err = r.DB.RoomInfoByNID(ctx, eventNIDs[request.EventIDs[0]].RoomNID)
	} else {
		roomInfo, err = r.DB.RoomInfo(ctx, request.RoomID)
	}
	if err != nil {
		return err
	}
	if roomInfo == nil {
		return nil
	}
	events, err := r.DB.EventsFromIDs(ctx, roomInfo, request.EventIDs)
	if err != nil {
		return err
	}

	if request.ExcludeRejected {
		events, err = r.filterRejectedEvents(ctx, request.EventIDs, events)
		if err != nil {
			return err
		}
	}

	for _, event := range events {
		response.Events = append(response.Events, &types.HeaderedEvent{PDU: event.PDU, EventNID: event.EventNID})
	}
	// EventNIDs is the authoritative source of event NIDs for callers:
	// HeaderedEvent.MarshalJSON drops EventNID, so Events[i].EventNID does
	// not survive an HTTP round trip.
	response.EventNIDs = make(map[string]types.EventNID, len(events))
	for _, event := range events {
		response.EventNIDs[event.EventID()] = event.EventNID
	}

	return nil
}

// filterRejectedEvents drops events that are stored but marked rejected.
// StateEntriesForEventIDs(excludeRejected=true) returns one entry per present,
// non-rejected event ID, so its NID set identifies exactly the events that must
// be kept; anything loaded but absent from that set is a stored-rejected event.
func (r *Queryer) filterRejectedEvents(
	ctx context.Context, eventIDs []string, events []types.Event,
) ([]types.Event, error) {
	nonRejected, err := r.DB.StateEntriesForEventIDs(ctx, eventIDs, true)
	if err != nil {
		return nil, err
	}
	allowed := make(map[types.EventNID]struct{}, len(nonRejected))
	for i := range nonRejected {
		allowed[nonRejected[i].EventNID] = struct{}{}
	}
	filtered := events[:0]
	for _, ev := range events {
		if _, ok := allowed[ev.EventNID]; ok {
			filtered = append(filtered, ev)
		}
	}
	return filtered, nil
}

// QueryMembershipForSenderID implements api.RoomserverInternalAPI.
func (r *Queryer) QueryMembershipForSenderID(
	ctx context.Context,
	roomID spec.RoomID,
	senderID spec.SenderID,
	response *api.QueryMembershipForUserResponse,
) error {
	return r.queryMembershipForOptionalSenderID(ctx, roomID, &senderID, response)
}

// QueryMembershipForUser implements api.RoomserverInternalAPI.
func (r *Queryer) QueryMembershipForUser(
	ctx context.Context,
	request *api.QueryMembershipForUserRequest,
	response *api.QueryMembershipForUserResponse,
) error {
	roomID, err := spec.NewRoomID(request.RoomID)
	if err != nil {
		return err
	}
	senderID, err := r.QuerySenderIDForUser(ctx, *roomID, request.UserID)
	if err != nil {
		return err
	}

	return r.queryMembershipForOptionalSenderID(ctx, *roomID, senderID, response)
}

// Query membership information for provided sender ID and room ID
//
// If sender ID is nil, then act as if the provided sender is not a member of the room.
func (r *Queryer) queryMembershipForOptionalSenderID(ctx context.Context, roomID spec.RoomID, senderID *spec.SenderID, response *api.QueryMembershipForUserResponse) error {
	response.SenderID = senderID

	info, err := r.DB.RoomInfo(ctx, roomID.String())
	if err != nil {
		return err
	}
	if info == nil {
		response.RoomExists = false
		return nil
	}
	response.RoomExists = true

	if senderID == nil {
		return nil
	}

	membershipEventNID, stillInRoom, isRoomforgotten, err := r.DB.GetMembership(ctx, info.RoomNID, *senderID)
	if err != nil {
		return err
	}

	response.IsRoomForgotten = isRoomforgotten

	if membershipEventNID == 0 {
		response.HasBeenInRoom = false
		return nil
	}

	response.IsInRoom = stillInRoom
	response.HasBeenInRoom = true

	evs, err := r.DB.Events(ctx, info.RoomVersion, []types.EventNID{membershipEventNID})
	if err != nil {
		return err
	}
	if len(evs) != 1 {
		return fmt.Errorf("failed to load membership event for event NID %d", membershipEventNID)
	}

	response.EventID = evs[0].EventID()
	response.Membership, err = evs[0].Membership()
	return err
}

// dbPoolStats returns the application-side connection pool counters. A
// goroutine waiting for a free database connection never appears in
// pg_stat_activity, so this is the only view of that wait.
func (r *Queryer) dbPoolStats() (sql.DBStats, bool) {
	statser, ok := r.DB.(interface{ DBPoolStats() sql.DBStats })
	if !ok {
		return sql.DBStats{}, false
	}
	return statser.DBPoolStats(), true
}

// logDBPoolOnSlowLookup reports the pool counters when a roomserver lookup is
// slow. WaitCount and WaitDuration are cumulative and pool-wide, so the deltas
// show contention during this call, including waits by other requests.
func (r *Queryer) logDBPoolOnSlowLookup(ctx context.Context, stage string, started time.Time, before sql.DBStats, haveBefore bool) {
	elapsed := time.Since(started)
	if elapsed <= time.Second {
		return
	}
	fields := logrus.Fields{
		"stage":      stage,
		"elapsed_ms": elapsed.Milliseconds(),
	}
	if after, ok := r.dbPoolStats(); ok {
		fields["open"] = after.OpenConnections
		fields["in_use"] = after.InUse
		fields["idle"] = after.Idle
		fields["max_open"] = after.MaxOpenConnections
		fields["wait_count"] = after.WaitCount
		fields["wait_ms"] = after.WaitDuration.Milliseconds()
		if haveBefore {
			fields["wait_count_delta"] = after.WaitCount - before.WaitCount
			fields["wait_ms_delta"] = (after.WaitDuration - before.WaitDuration).Milliseconds()
		}
	}
	util.GetLogger(ctx).WithFields(fields).Warn("Slow roomserver database lookup")
}

// QueryMembershipAtEvent returns the known memberships at a given event.
// If the state before an event is not known, an empty list will be returned
// for that event instead.
//
// Returned map from eventID to membership event. Events that
// do not have known state will return a nil event, resulting in a "leave" membership
// when calculating history visibility.
func (r *Queryer) QueryMembershipAtEvent(
	ctx context.Context,
	roomID spec.RoomID,
	eventIDs []string,
	senderID spec.SenderID,
) (map[string]*types.HeaderedEvent, error) {
	// Time the whole lookup, including the fallback path when the state
	// optimisation is unsupported, so no slow branch escapes the counters.
	beforeStats, haveBeforeStats := r.dbPoolStats()
	lookupStarted := time.Now()
	defer r.logDBPoolOnSlowLookup(ctx, "membership_at_event", lookupStarted, beforeStats, haveBeforeStats)

	info, err := r.DB.RoomInfo(ctx, roomID.String())
	if err != nil {
		return nil, fmt.Errorf("unable to get roomInfo: %w", err)
	}
	if info == nil {
		return nil, fmt.Errorf("no roomInfo found")
	}

	// get the users stateKeyNID
	stateKeyNIDs, err := r.DB.EventStateKeyNIDs(ctx, []string{string(senderID)})
	if err != nil {
		return nil, fmt.Errorf("unable to get stateKeyNIDs for %s: %w", senderID, err)
	}
	if _, ok := stateKeyNIDs[string(senderID)]; !ok {
		return nil, fmt.Errorf("requested stateKeyNID for %s was not found", senderID)
	}

	eventIDMembershipMap, err := r.DB.GetMembershipForHistoryVisibility(ctx, stateKeyNIDs[string(senderID)], info, eventIDs...)
	switch {
	case err == nil:
		return eventIDMembershipMap, nil
	case errors.Is(err, tables.ErrOptimisationNotSupported):
		// fallthrough, slow way of getting the membership events for each event
	default:
		return eventIDMembershipMap, err
	}

	eventIDMembershipMap = make(map[string]*types.HeaderedEvent)
	stateEntries, err := helpers.MembershipAtEvent(ctx, r.DB, nil, eventIDs, stateKeyNIDs[string(senderID)], r)
	if err != nil {
		return eventIDMembershipMap, fmt.Errorf("unable to get state before event: %w", err)
	}

	// If we only have one or less state entries, we can short circuit the below
	// loop and avoid hitting the database
	allStateEventNIDs := make(map[types.EventNID]types.StateEntry)
	for _, eventID := range eventIDs {
		stateEntry := stateEntries[eventID]
		for _, s := range stateEntry {
			allStateEventNIDs[s.EventNID] = s
		}
	}

	var canShortCircuit bool
	if len(allStateEventNIDs) <= 1 {
		canShortCircuit = true
	}

	var memberships []types.Event
	for _, eventID := range eventIDs {
		stateEntry, ok := stateEntries[eventID]
		if !ok || len(stateEntry) == 0 {
			eventIDMembershipMap[eventID] = nil
			continue
		}

		// If we can short circuit, e.g. we only have 0 or 1 membership events, we only get the memberships
		// once. If we have more than one membership event, we need to get the state for each state entry.
		if canShortCircuit {
			if len(memberships) == 0 {
				memberships, err = helpers.GetMembershipsAtState(ctx, r.DB, info, stateEntry, false)
			}
		} else {
			memberships, err = helpers.GetMembershipsAtState(ctx, r.DB, info, stateEntry, false)
		}
		if err != nil {
			return eventIDMembershipMap, fmt.Errorf("unable to get memberships at state: %w", err)
		}

		// Iterate over all membership events we got. Given we only query the membership for
		// one user and assuming this user only ever has one membership event associated to
		// a given event, overwrite any other existing membership events.
		for i := range memberships {
			ev := memberships[i]
			if ev.Type() == spec.MRoomMember && ev.StateKeyEquals(string(senderID)) {
				eventIDMembershipMap[eventID] = &types.HeaderedEvent{PDU: ev.PDU}
			}
		}
	}

	return eventIDMembershipMap, nil
}

// QueryMembershipsForRoom implements api.RoomserverInternalAPI.
func (r *Queryer) QueryMembershipsForRoom(
	ctx context.Context,
	request *api.QueryMembershipsForRoomRequest,
	response *api.QueryMembershipsForRoomResponse,
) error {
	info, err := r.DB.RoomInfo(ctx, request.RoomID)
	if err != nil {
		return err
	}
	if info == nil {
		return nil
	}

	// If no sender is specified then we will just return the entire
	// set of memberships for the room, regardless of whether a specific
	// user is allowed to see them or not.
	if request.SenderID == "" {
		var events []types.Event
		var eventNIDs []types.EventNID
		eventNIDs, err = r.DB.GetMembershipEventNIDsForRoom(ctx, info.RoomNID, request.JoinedOnly, request.LocalOnly)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("r.DB.GetMembershipEventNIDsForRoom: %w", err)
		}
		events, err = r.DB.Events(ctx, info.RoomVersion, eventNIDs)
		if err != nil {
			return fmt.Errorf("r.DB.Events: %w", err)
		}
		for _, event := range events {
			clientEvent := synctypes.ToClientEventDefault(func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
				return r.QueryUserIDForSender(ctx, roomID, senderID)
			}, event)
			response.JoinEvents = append(response.JoinEvents, clientEvent)
		}
		return nil
	}

	membershipEventNID, stillInRoom, isRoomforgotten, err := r.DB.GetMembership(ctx, info.RoomNID, request.SenderID)
	if err != nil {
		return err
	}

	response.IsRoomForgotten = isRoomforgotten

	if membershipEventNID == 0 {
		response.HasBeenInRoom = false
		response.JoinEvents = nil
		return nil
	}

	response.HasBeenInRoom = true
	response.JoinEvents = []synctypes.ClientEvent{}

	var events []types.Event
	var stateEntries []types.StateEntry
	if stillInRoom {
		var eventNIDs []types.EventNID
		eventNIDs, err = r.DB.GetMembershipEventNIDsForRoom(ctx, info.RoomNID, request.JoinedOnly, false)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}

		events, err = r.DB.Events(ctx, info.RoomVersion, eventNIDs)
	} else {
		stateEntries, err = helpers.StateBeforeEvent(ctx, r.DB, info, membershipEventNID, r)
		if err != nil {
			logrus.WithField("membership_event_nid", membershipEventNID).WithError(err).Error("failed to load state before event")
			return err
		}
		events, err = helpers.GetMembershipsAtState(ctx, r.DB, info, stateEntries, request.JoinedOnly)
	}

	if err != nil {
		return err
	}

	for _, event := range events {
		clientEvent := synctypes.ToClientEventDefault(func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return r.QueryUserIDForSender(ctx, roomID, senderID)
		}, event)
		response.JoinEvents = append(response.JoinEvents, clientEvent)
	}

	return nil
}

// QueryServerJoinedToRoom implements api.RoomserverInternalAPI.
func (r *Queryer) QueryServerJoinedToRoom(
	ctx context.Context,
	request *api.QueryServerJoinedToRoomRequest,
	response *api.QueryServerJoinedToRoomResponse,
) error {
	info, err := r.DB.RoomInfo(ctx, request.RoomID)
	if err != nil {
		return fmt.Errorf("r.DB.RoomInfo: %w", err)
	}
	if info != nil {
		response.RoomVersion = info.RoomVersion
	}
	if info == nil || info.IsStub() {
		return nil
	}
	response.RoomExists = true

	if r.IsLocalServerName(request.ServerName) || request.ServerName == "" {
		response.IsInRoom, err = r.DB.GetLocalServerInRoom(ctx, info.RoomNID)
		if err != nil {
			return fmt.Errorf("r.DB.GetLocalServerInRoom: %w", err)
		}
	} else {
		response.IsInRoom, err = r.DB.GetServerInRoom(ctx, info.RoomNID, request.ServerName)
		if err != nil {
			return fmt.Errorf("r.DB.GetServerInRoom: %w", err)
		}
	}

	// Check if room is in partial state (MSC3706 faster joins)
	response.IsPartialState, err = r.DB.IsRoomPartialState(ctx, info.RoomNID)
	if err != nil {
		return fmt.Errorf("r.DB.IsRoomPartialState: %w", err)
	}

	return nil
}

// QueryServerAllowedToSeeEvent implements api.RoomserverInternalAPI.
func (r *Queryer) QueryServerAllowedToSeeEvent(
	ctx context.Context,
	serverName spec.ServerName,
	eventID string,
	roomID string,
) (allowed bool, err error) {
	events, err := r.DB.EventNIDs(ctx, []string{eventID})
	if err != nil {
		return
	}
	if len(events) == 0 {
		return allowed, nil
	}
	info, err := r.DB.RoomInfoByNID(ctx, events[eventID].RoomNID)
	if err != nil {
		return allowed, err
	}
	if info == nil || info.IsStub() {
		return allowed, nil
	}
	var isInRoom bool
	if r.IsLocalServerName(serverName) || serverName == "" {
		isInRoom, err = r.DB.GetLocalServerInRoom(ctx, info.RoomNID)
		if err != nil {
			return allowed, fmt.Errorf("r.DB.GetLocalServerInRoom: %w", err)
		}
	} else {
		isInRoom, err = r.DB.GetServerInRoom(ctx, info.RoomNID, serverName)
		if err != nil {
			return allowed, fmt.Errorf("r.DB.GetServerInRoom: %w", err)
		}
	}

	return helpers.CheckServerAllowedToSeeEvent(
		ctx, r.DB, info, roomID, eventID, serverName, isInRoom, r,
	)
}

// QueryServerEventVisibility implements api.FederationRoomserverAPI.
func (r *Queryer) QueryServerEventVisibility(
	ctx context.Context,
	serverName spec.ServerName,
	event gomatrixserverlib.PDU,
) (allowed, redact bool, err error) {
	info, err := r.DB.RoomInfo(ctx, event.RoomID().String())
	if err != nil {
		return false, false, err
	}
	if info == nil || info.IsStub() {
		return false, false, nil
	}
	isInRoom, err := r.DB.GetServerInRoom(ctx, info.RoomNID, serverName)
	if err != nil {
		return false, false, fmt.Errorf("r.DB.GetServerInRoom: %w", err)
	}
	allowed, member, err := helpers.CheckServerEventAccess(
		ctx, r.DB, info, event.RoomID().String(), event.EventID(), serverName, isInRoom, r,
	)
	if err != nil || !allowed || member {
		return allowed, false, err
	}
	erased, err := helpers.ErasedSenderEvents(ctx, r.DB, r, []gomatrixserverlib.PDU{event}, map[string]struct{}{event.EventID(): {}})
	if err != nil {
		return false, false, err
	}
	_, redact = erased[event.EventID()]
	return true, redact, nil
}

// QueryErasedUsers implements api.SyncRoomserverAPI.
func (r *Queryer) QueryErasedUsers(ctx context.Context, userIDs []string) (map[string]struct{}, error) {
	return r.DB.ErasedUsers(ctx, userIDs)
}

// QueryMissingEvents implements api.RoomserverInternalAPI.
func (r *Queryer) QueryMissingEvents(
	ctx context.Context,
	request *api.QueryMissingEventsRequest,
	response *api.QueryMissingEventsResponse,
) error {
	var front []string
	eventsToFilter := make(map[string]bool, len(request.LatestEvents))
	visited := make(map[string]bool, request.Limit) // request.Limit acts as a hint to size.
	for _, id := range request.EarliestEvents {
		visited[id] = true
	}

	for _, id := range request.LatestEvents {
		if !visited[id] {
			front = append(front, id)
			eventsToFilter[id] = true
		}
	}
	if len(front) == 0 {
		return nil // no events to query, give up.
	}
	events, err := r.DB.EventNIDs(ctx, []string{front[0]})
	if err != nil {
		return err
	}
	if len(events) == 0 {
		return nil // we are missing the events being asked to search from, give up.
	}
	info, err := r.DB.RoomInfoByNID(ctx, events[front[0]].RoomNID)
	if err != nil {
		return err
	}
	if info == nil || info.IsStub() {
		return fmt.Errorf("missing RoomInfo for room %d", events[front[0]].RoomNID)
	}

	resultNIDs, redactEventIDs, err := helpers.ScanEventTree(ctx, r.DB, info, front, visited, request.Limit, request.ServerName, r)
	if err != nil {
		return err
	}

	loadedEvents, err := helpers.LoadEvents(ctx, r.DB, info, resultNIDs)
	if err != nil {
		return err
	}

	response.Events = missingEventsResponse(loadedEvents, eventsToFilter, redactEventIDs)
	return err
}

func missingEventsResponse(
	loadedEvents []gomatrixserverlib.PDU,
	eventsToFilter map[string]bool,
	redactEventIDs map[string]struct{},
) []*types.HeaderedEvent {
	// Not every event in eventsToFilter is guaranteed to have been loaded.
	// Using the difference as a capacity can therefore become negative and
	// panic for otherwise valid federation requests.
	events := make([]*types.HeaderedEvent, 0, len(loadedEvents))
	for _, event := range loadedEvents {
		if !eventsToFilter[event.EventID()] {
			if _, ok := redactEventIDs[event.EventID()]; ok {
				// Loaded events can be shared through the event cache, so
				// redact a copy. A copy that cannot be made is left out.
				redacted, err := types.RedactedCopy(event)
				if err != nil {
					continue
				}
				event = redacted
			}
			events = append(events, &types.HeaderedEvent{PDU: event})
		}
	}
	return events
}

// QueryStateAndAuthChain implements api.RoomserverInternalAPI.
func (r *Queryer) QueryStateAndAuthChain(
	ctx context.Context,
	request *api.QueryStateAndAuthChainRequest,
	response *api.QueryStateAndAuthChainResponse,
) error {
	info, err := r.DB.RoomInfo(ctx, request.RoomID)
	if err != nil {
		return err
	}
	if info == nil || info.IsStub() {
		return nil
	}
	response.RoomExists = true
	response.RoomVersion = info.RoomVersion

	// handle this entirely separately to the other case so we don't have to pull out
	// the entire current state of the room
	// TODO: this probably means it should be a different query operation...
	if request.OnlyFetchAuthChain {
		var authEvents []gomatrixserverlib.PDU
		authEvents, err = GetAuthChain(ctx, r.DB.EventsFromIDs, info, request.AuthEventIDs)
		if err != nil {
			return err
		}
		for _, event := range authEvents {
			response.AuthChainEvents = append(response.AuthChainEvents, &types.HeaderedEvent{PDU: event})
		}
		return nil
	}

	var stateEvents []gomatrixserverlib.PDU
	eventIDs, before := request.PrevEventIDs, request.BeforeEventID != ""
	if before {
		eventIDs = []string{request.BeforeEventID}
	}
	stateEvents, rejected, stateMissing, err := r.loadStateAtEventIDs(ctx, info, eventIDs, before)
	if err != nil {
		return err
	}
	response.StateKnown = !stateMissing
	response.IsRejected = rejected
	response.PrevEventsExist = true

	// add the auth event IDs for the current state events too
	var authEventIDs []string
	authEventIDs = append(authEventIDs, request.AuthEventIDs...)
	for _, se := range stateEvents {
		authEventIDs = append(authEventIDs, se.AuthEventIDs()...)
	}
	authEventIDs = util.UniqueStrings(authEventIDs) // de-dupe

	authEvents, err := GetAuthChain(ctx, r.DB.EventsFromIDs, info, authEventIDs)
	if err != nil {
		return err
	}

	if request.ResolveState {
		// Duplicate the state set so ResolveConflictsNew has ≥2 sets as required.
		stateEvents, err = gomatrixserverlib.ResolveConflictsNew(
			info.RoomVersion, [][]gomatrixserverlib.PDU{stateEvents, stateEvents}, gomatrixserverlib.ToPDUs(authEvents), func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
				return r.QueryUserIDForSender(ctx, roomID, senderID)
			},
			func(eventID string) bool {
				isRejected, rejectedErr := r.DB.IsEventRejected(ctx, info.RoomNID, eventID)
				if rejectedErr != nil {
					return true
				}
				return isRejected
			},
		)
		if err != nil {
			return err
		}
	}

	for _, event := range stateEvents {
		response.StateEvents = append(response.StateEvents, &types.HeaderedEvent{PDU: event})
	}

	for _, event := range authEvents {
		response.AuthChainEvents = append(response.AuthChainEvents, &types.HeaderedEvent{PDU: event})
	}

	return err
}

// first bool: is rejected, second bool: state missing.
// Loads the combined state after the given events or, if
// before is set, the state before the only one.
func (r *Queryer) loadStateAtEventIDs(ctx context.Context, roomInfo *types.RoomInfo, eventIDs []string, before bool) ([]gomatrixserverlib.PDU, bool, bool, error) {
	roomState := state.NewStateResolution(r.DB, roomInfo, r)
	prevStates, err := r.DB.StateAtEventIDs(ctx, eventIDs)
	if err != nil {
		var missingEventErr types.MissingEventError
		var missingStateErr types.MissingStateError
		if errors.As(err, &missingEventErr) || errors.As(err, &missingStateErr) {
			return nil, false, true, nil
		}
		return nil, false, false, err
	}
	// Currently only used on /state and /state_ids
	rejected := false
	for i := range prevStates {
		if prevStates[i].IsRejected {
			rejected = true
			break
		}
	}

	var stateEntries []types.StateEntry
	switch {
	case !before:
		stateEntries, err = roomState.LoadCombinedStateAfterEvents(ctx, prevStates)
	case prevStates[0].BeforeStateSnapshotNID == 0:
		// Only a create event has no snapshot here: the state before it is empty.
		return nil, rejected, false, nil
	default:
		stateEntries, err = roomState.LoadStateAtSnapshot(ctx, prevStates[0].BeforeStateSnapshotNID)
	}
	if err != nil {
		return nil, rejected, false, err
	}

	events, err := helpers.LoadStateEvents(ctx, r.DB, roomInfo, stateEntries)
	return events, rejected, false, err
}

type eventsFromIDs func(context.Context, *types.RoomInfo, []string) ([]types.Event, error)

// GetAuthChain fetches the auth chain for the given auth events. An auth chain
// is the list of all events that are referenced in the auth_events section, and
// all their auth_events, recursively. The returned set of events contain the
// given events. Will *not* error if we don't have all auth events.
func GetAuthChain(
	ctx context.Context, fn eventsFromIDs, roomInfo *types.RoomInfo, authEventIDs []string,
) ([]gomatrixserverlib.PDU, error) {
	// List of event IDs to fetch. On each pass, these events will be requested
	// from the database and the `eventsToFetch` will be updated with any new
	// events that we have learned about and need to find. When `eventsToFetch`
	// is eventually empty, we should have reached the end of the chain.
	eventsToFetch := append([]string{}, authEventIDs...)
	authEventsMap := make(map[string]gomatrixserverlib.PDU)

	for len(eventsToFetch) > 0 {
		// Try to retrieve the events from the database.
		events, err := fn(ctx, roomInfo, eventsToFetch)
		if err != nil {
			return nil, err
		}

		// We've now fetched these events so clear out `eventsToFetch`. Soon we may
		// add newly discovered events to this for the next pass.
		eventsToFetch = eventsToFetch[:0]

		for _, event := range events {
			// Store the event in the event map - this prevents us from requesting it
			// from the database again.
			authEventsMap[event.EventID()] = event.PDU

			// Extract all of the auth events from the newly obtained event. If we
			// don't already have a record of the event, record it in the list of
			// events we want to request for the next pass.
			for _, authEventID := range event.AuthEventIDs() {
				if _, ok := authEventsMap[authEventID]; !ok {
					eventsToFetch = append(eventsToFetch, authEventID)
				}
			}
		}
	}

	// We've now retrieved all of the events we can. Flatten them down into an
	// array and return them.
	authEvents := make([]gomatrixserverlib.PDU, 0, len(authEventsMap))
	for _, event := range authEventsMap {
		authEvents = append(authEvents, event)
	}

	return authEvents, nil
}

// QueryRoomVersionForRoom implements api.RoomserverInternalAPI.
func (r *Queryer) QueryRoomVersionForRoom(ctx context.Context, roomID string) (gomatrixserverlib.RoomVersion, error) {
	if roomVersion, ok := r.Cache.GetRoomVersion(roomID); ok {
		return roomVersion, nil
	}

	info, err := r.DB.RoomInfo(ctx, roomID)
	if err != nil {
		return "", err
	}
	if info == nil {
		return "", fmt.Errorf("QueryRoomVersionForRoom: %w: %s", types.ErrRoomNotFound, roomID)
	}
	r.Cache.StoreRoomVersion(roomID, info.RoomVersion)
	return info.RoomVersion, nil
}

func (r *Queryer) QueryPublishedRooms(
	ctx context.Context,
	req *api.QueryPublishedRoomsRequest,
	res *api.QueryPublishedRoomsResponse,
) error {
	if req.RoomID != "" {
		visible, err := r.DB.GetPublishedRoom(ctx, req.RoomID)
		if err == nil && visible {
			res.RoomIDs = []string{req.RoomID}
			return nil
		}
		return err
	}
	rooms, err := r.DB.GetPublishedRooms(ctx, req.NetworkID, req.IncludeAllNetworks)
	if err != nil {
		return err
	}
	res.RoomIDs = rooms
	return nil
}

func (r *Queryer) QueryCurrentState(ctx context.Context, req *api.QueryCurrentStateRequest, res *api.QueryCurrentStateResponse) error {
	res.StateEvents = make(map[gomatrixserverlib.StateKeyTuple]*types.HeaderedEvent)
	var exact []gomatrixserverlib.StateKeyTuple
	for _, tuple := range req.StateTuples {
		if tuple.StateKey == "*" && req.AllowWildcards {
			events, err := r.DB.GetStateEventsWithEventType(ctx, req.RoomID, tuple.EventType)
			if err != nil {
				return err
			}
			for _, e := range events {
				res.StateEvents[gomatrixserverlib.StateKeyTuple{
					EventType: e.Type(),
					StateKey:  *e.StateKey(),
				}] = e
			}
		} else {
			exact = append(exact, tuple)
		}
	}
	if len(exact) == 0 {
		return nil
	}
	roomInfo, err := r.DB.RoomInfo(ctx, req.RoomID)
	if err != nil {
		return err
	}
	if roomInfo == nil {
		return fmt.Errorf("room %s doesn't exist", req.RoomID)
	}
	if roomInfo.IsStub() {
		return nil
	}
	resolver := state.NewStateResolution(r.DB, roomInfo, r)
	entries, err := resolver.LoadStateAtSnapshotForStringTuples(ctx, roomInfo.StateSnapshotNID(), exact)
	if err != nil {
		return err
	}
	eventNIDs := make([]types.EventNID, 0, len(entries))
	for _, entry := range entries {
		eventNIDs = append(eventNIDs, entry.EventNID)
	}
	events, err := r.DB.Events(ctx, roomInfo.RoomVersion, eventNIDs)
	if err != nil {
		return err
	}
	for _, event := range events {
		if event.StateKey() == nil {
			continue
		}
		tuple := gomatrixserverlib.StateKeyTuple{EventType: event.Type(), StateKey: *event.StateKey()}
		res.StateEvents[tuple] = &types.HeaderedEvent{PDU: event.PDU}
	}
	return nil
}

func (r *Queryer) QueryRoomsForUser(ctx context.Context, userID spec.UserID, desiredMembership string) ([]spec.RoomID, error) {
	roomIDStrs, err := r.DB.GetRoomsByMembership(ctx, userID, desiredMembership)
	if err != nil {
		return nil, err
	}
	roomIDs := make([]spec.RoomID, len(roomIDStrs))
	for i, roomIDStr := range roomIDStrs {
		roomID, err := spec.NewRoomID(roomIDStr)
		if err != nil {
			return nil, err
		}
		roomIDs[i] = *roomID
	}
	return roomIDs, nil
}

// QueryMediaReferences returns the rooms UserID is joined to which contain an
// event referencing MediaURI exactly and which the user can see under the
// event's history visibility rules. This is the room-scoped authorisation for
// room-aware remote media fallback.
//
// The lookup scans the newest locally persisted events of each room, newest
// first, within a fixed total budget. A production implementation should
// index media references at ingest time instead.
func (r *Queryer) QueryMediaReferences(
	ctx context.Context,
	req *api.QueryMediaReferencesRequest,
	res *api.QueryMediaReferencesResponse,
) error {
	const (
		maxEventsScanned = 50_000
		eventsChunkSize  = 500 // stays well under SQLite's bound-variable limit
	)

	if req.MediaURI == "" || req.UserID == "" {
		return nil
	}
	mediaMatcher := newMediaURIReferenceMatcher(req.MediaURI)
	userID, err := spec.NewUserID(req.UserID, true)
	if err != nil {
		return nil
	}
	roomIDs, err := r.DB.GetRoomsByMembership(ctx, *userID, "join")
	if err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(roomIDs))
	scanned := 0
	for _, roomID := range roomIDs {
		if ctx.Err() != nil || scanned >= maxEventsScanned {
			break
		}
		roomInfo, err := r.DB.RoomInfo(ctx, roomID)
		if err != nil {
			util.GetLogger(ctx).WithError(err).WithField("room_id", roomID).Warn("QueryMediaReferences: failed to load room")
			continue
		}
		if roomInfo == nil {
			continue
		}
		eventIDs, err := r.DB.LatestEventIDsInRoom(ctx, roomInfo.RoomNID, maxEventsScanned-scanned)
		if err != nil {
			util.GetLogger(ctx).WithError(err).WithField("room_id", roomID).Warn("QueryMediaReferences: failed to list room events")
			continue
		}
		scanned += len(eventIDs)
	chunks:
		for start := 0; start < len(eventIDs); start += eventsChunkSize {
			end := min(start+eventsChunkSize, len(eventIDs))
			eventJSONs, err := r.DB.EventJSONsFromIDs(ctx, eventIDs[start:end])
			if err != nil {
				util.GetLogger(ctx).WithError(err).WithField("room_id", roomID).Warn("QueryMediaReferences: failed to load room events")
				break
			}
			var matchingEventIDs []string
			for _, eventID := range eventIDs[start:end] {
				if mediaMatcher.references(eventJSONs[eventID]) {
					matchingEventIDs = append(matchingEventIDs, eventID)
				}
			}
			if len(matchingEventIDs) == 0 {
				continue
			}
			visible, err := r.mediaReferencesVisibleToUser(ctx, roomInfo, roomID, *userID, matchingEventIDs, eventJSONs)
			if err != nil {
				util.GetLogger(ctx).WithError(err).WithField("room_id", roomID).Warn("QueryMediaReferences: failed to check event visibility")
				continue
			}
			if visible {
				if _, ok := seen[roomID]; !ok {
					seen[roomID] = struct{}{}
					res.RoomIDs = append(res.RoomIDs, roomID)
				}
				break chunks
			}
		}
	}
	return nil
}

func (r *Queryer) stateIncomplete(ctx context.Context, info *types.RoomInfo) bool {
	// A partial-state room (MSC3706) can answer from an incomplete state set,
	// and the durable marker records rooms that left partial state without
	// repairing every stored snapshot. Treat an unreadable flag as incomplete
	// so callers do not persist state derived from a snapshot that is not
	// provably complete.
	partial, partialErr := r.DB.IsRoomPartialState(ctx, info.RoomNID)
	if partialErr != nil {
		util.GetLogger(ctx).WithError(partialErr).Error("IsRoomPartialState failed; treating state as incomplete")
	}
	if partialErr != nil || partial {
		return true
	}
	incomplete, incompleteErr := r.DB.StateSnapshotsIncomplete(ctx, info.RoomNID)
	if incompleteErr != nil {
		util.GetLogger(ctx).WithError(incompleteErr).Error("StateSnapshotsIncomplete failed; treating state as incomplete")
	}
	if incompleteErr != nil || incomplete {
		return true
	}
	return false
}

// mediaReferencesVisibleToUser applies the history visibility rules to exact
// media-reference events. QueryMediaReferences has already established that
// the user is currently joined to the room.
func (r *Queryer) mediaReferencesVisibleToUser(
	ctx context.Context, roomInfo *types.RoomInfo, roomID string, userID spec.UserID, eventIDs []string,
	eventJSONs map[string][]byte,
) (bool, error) {
	parsedRoomID, err := spec.NewRoomID(roomID)
	if err != nil {
		return false, err
	}
	senderID, err := r.QuerySenderIDForUser(ctx, *parsedRoomID, userID)
	if err != nil {
		return false, err
	}
	if senderID == nil {
		return false, nil
	}
	memberships, err := r.QueryMembershipAtEvent(ctx, *parsedRoomID, eventIDs, *senderID)
	if err != nil {
		return false, err
	}
	// Events sharing a state snapshot share the same history visibility, so
	// read the state once per distinct snapshot rather than once per event.
	snapshots, err := r.DB.BulkSelectSnapshotsFromEventIDs(ctx, eventIDs)
	if err != nil {
		return false, err
	}
	snapshotOf := make(map[string]types.StateSnapshotNID, len(eventIDs))
	for nid, ids := range snapshots {
		for _, id := range ids {
			snapshotOf[id] = nid
		}
	}
	incomplete := r.stateIncomplete(ctx, roomInfo)
	visibilityBySnapshot := make(map[types.StateSnapshotNID]gomatrixserverlib.HistoryVisibility, len(snapshots))
	for _, eventID := range eventIDs {
		nid, haveSnapshot := snapshotOf[eventID]
		visibility, cached := visibilityBySnapshot[nid]
		if !haveSnapshot || nid == 0 || !cached {
			// Only complete before-state can establish that the room used
			// the default shared visibility. A create event legitimately has
			// no before-state snapshot and used the shared default itself.
			visibility = gomatrixserverlib.HistoryVisibilityJoined
			if isCreateEvent(eventJSONs[eventID]) || (!incomplete && haveSnapshot && nid != 0) {
				visibility = gomatrixserverlib.HistoryVisibilityShared
			}
			state, err := r.DB.GetHistoryVisibilityState(ctx, roomInfo, eventID, string(userID.Domain()))
			if err != nil {
				return false, err
			}
			for _, stateEvent := range state {
				if stateEvent.Type() == spec.MRoomHistoryVisibility {
					visibility, err = stateEvent.HistoryVisibility()
					if err != nil {
						return false, err
					}
					break
				}
			}
			if haveSnapshot && nid != 0 {
				visibilityBySnapshot[nid] = visibility
			}
		}
		membership := spec.Leave
		if membershipEvent := memberships[eventID]; membershipEvent != nil && membershipEvent.PDU != nil {
			membership, err = membershipEvent.Membership()
			if err != nil {
				return false, err
			}
		}
		switch visibility {
		case gomatrixserverlib.HistoryVisibilityWorldReadable, gomatrixserverlib.HistoryVisibilityShared:
			return true, nil
		case gomatrixserverlib.HistoryVisibilityJoined:
			if membership == spec.Join {
				return true, nil
			}
		case gomatrixserverlib.HistoryVisibilityInvited:
			if membership == spec.Join || membership == spec.Invite {
				return true, nil
			}
		}
	}
	return false, nil
}

func isCreateEvent(eventJSON []byte) bool {
	var header struct {
		Type     string  `json:"type"`
		StateKey *string `json:"state_key"`
	}
	if err := json.Unmarshal(eventJSON, &header); err != nil {
		return false
	}
	return header.Type == spec.MRoomCreate && header.StateKey != nil && *header.StateKey == ""
}

type mediaURIReferenceMatcher struct {
	uri                 string
	literal             []byte
	mayNeedOtherEscapes bool
}

func newMediaURIReferenceMatcher(mediaURI string) mediaURIReferenceMatcher {
	return mediaURIReferenceMatcher{
		uri:                 mediaURI,
		literal:             []byte(mediaURI),
		mayNeedOtherEscapes: strings.ContainsAny(mediaURI, "\"\\\b\f\n\r\t"),
	}
}

func (m mediaURIReferenceMatcher) references(eventJSON []byte) bool {
	// A valid MXC URI can contain escaped slashes or Unicode escapes. Other
	// short JSON escapes only matter if those characters occur in the target.
	if !bytes.Contains(eventJSON, m.literal) {
		if bytes.IndexByte(eventJSON, '\\') == -1 {
			return false
		}
		if !m.mayNeedOtherEscapes && !bytes.Contains(eventJSON, []byte(`\/`)) && !bytes.Contains(eventJSON, []byte(`\u`)) {
			return false
		}
	}
	var content any
	if err := json.Unmarshal(eventJSON, &content); err != nil {
		return false
	}
	return valueReferencesMediaURI(content, m.uri)
}

func valueReferencesMediaURI(value any, mediaURI string) bool {
	switch v := value.(type) {
	case string:
		return v == mediaURI
	case []any:
		for _, item := range v {
			if valueReferencesMediaURI(item, mediaURI) {
				return true
			}
		}
	case map[string]any:
		for _, item := range v {
			if valueReferencesMediaURI(item, mediaURI) {
				return true
			}
		}
	}
	return false
}

func (r *Queryer) QueryKnownUsers(ctx context.Context, req *api.QueryKnownUsersRequest, res *api.QueryKnownUsersResponse) error {
	users, err := r.DB.GetKnownUsers(ctx, req.UserID, req.SearchString, req.Limit)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	for _, user := range users {
		res.Users = append(res.Users, authtypes.FullyQualifiedProfile{
			UserID: user,
		})
	}
	return nil
}

func (r *Queryer) QueryBulkStateContent(ctx context.Context, req *api.QueryBulkStateContentRequest, res *api.QueryBulkStateContentResponse) error {
	events, err := r.DB.GetBulkStateContent(ctx, req.RoomIDs, req.StateTuples, req.AllowWildcards)
	if err != nil {
		return err
	}
	res.Rooms = make(map[string]map[gomatrixserverlib.StateKeyTuple]string)
	for _, ev := range events {
		if res.Rooms[ev.RoomID] == nil {
			res.Rooms[ev.RoomID] = make(map[gomatrixserverlib.StateKeyTuple]string)
		}
		room := res.Rooms[ev.RoomID]
		room[gomatrixserverlib.StateKeyTuple{
			EventType: ev.EventType,
			StateKey:  ev.StateKey,
		}] = ev.ContentValue
		res.Rooms[ev.RoomID] = room
	}
	return nil
}

func (r *Queryer) QueryLeftUsers(ctx context.Context, req *api.QueryLeftUsersRequest, res *api.QueryLeftUsersResponse) error {
	var err error
	res.LeftUsers, err = r.DB.GetLeftUsers(ctx, req.StaleDeviceListUsers)
	return err
}

func (r *Queryer) QueryUsersSharingRoomWithLocal(ctx context.Context, req *api.QueryUsersSharingRoomWithLocalRequest, res *api.QueryUsersSharingRoomWithLocalResponse) error {
	var err error
	res.UserIDs, err = r.DB.GetUsersSharingRoomWithLocal(ctx, req.UserIDs)
	return err
}

func (r *Queryer) QuerySharedUsers(ctx context.Context, req *api.QuerySharedUsersRequest, res *api.QuerySharedUsersResponse) error {
	parsedUserID, err := spec.NewUserID(req.UserID, true)
	if err != nil {
		return err
	}

	roomIDs, err := r.DB.GetRoomsByMembership(ctx, *parsedUserID, "join")
	if err != nil {
		return err
	}
	roomIDs = append(roomIDs, req.IncludeRoomIDs...)
	excludeMap := make(map[string]bool)
	for _, roomID := range req.ExcludeRoomIDs {
		excludeMap[roomID] = true
	}
	// filter out excluded rooms
	j := 0
	for i := range roomIDs {
		// move elements to include to the beginning of the slice
		// then trim elements on the right
		if !excludeMap[roomIDs[i]] {
			roomIDs[j] = roomIDs[i]
			j++
		}
	}
	roomIDs = roomIDs[:j]

	users, err := r.DB.JoinedUsersSetInRooms(ctx, roomIDs, req.OtherUserIDs, req.LocalOnly)
	if err != nil {
		return err
	}
	res.UserIDsToCount = users
	return nil
}

func (r *Queryer) QueryServerBannedFromRoom(ctx context.Context, req *api.QueryServerBannedFromRoomRequest, res *api.QueryServerBannedFromRoomResponse) error {
	if r.ServerACLs == nil {
		return errors.New("no server ACL tracking")
	}
	res.Banned = r.ServerACLs.IsServerBannedFromRoom(req.ServerName, req.RoomID)
	return nil
}

func (r *Queryer) QueryAuthChain(ctx context.Context, req *api.QueryAuthChainRequest, res *api.QueryAuthChainResponse) error {
	chain, err := GetAuthChain(ctx, r.DB.EventsFromIDs, nil, req.EventIDs)
	if err != nil {
		return err
	}
	hchain := make([]*types.HeaderedEvent, len(chain))
	for i := range chain {
		hchain[i] = &types.HeaderedEvent{PDU: chain[i]}
	}
	res.AuthChain = hchain
	return nil
}

// InvitePending reports whether the user has a pending invite to the room. A
// room this server has never seen cannot have an invite, so that is not an error.
func (r *Queryer) InvitePending(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (bool, error) {
	info, err := r.DB.RoomInfo(ctx, roomID.String())
	if err != nil {
		return false, err
	}
	if info == nil {
		return false, nil
	}
	pending, _, inviteEventID, _, err := helpers.IsInvitePending(ctx, r.DB, roomID.String(), senderID)
	_ = inviteEventID
	return pending, err
}

func (r *Queryer) QueryRoomInfo(ctx context.Context, roomID spec.RoomID) (*types.RoomInfo, error) {
	return r.DB.RoomInfo(ctx, roomID.String())
}

func (r *Queryer) CurrentStateEvent(ctx context.Context, roomID spec.RoomID, eventType string, stateKey string) (gomatrixserverlib.PDU, error) {
	res, err := r.DB.GetStateEvent(ctx, roomID.String(), eventType, stateKey)
	if res == nil {
		return nil, err
	}
	return res, err
}

func (r *Queryer) UserJoinedToRoom(ctx context.Context, roomNID types.RoomNID, senderID spec.SenderID) (bool, error) {
	_, isIn, _, err := r.DB.GetMembership(ctx, roomNID, senderID)
	return isIn, err
}

func (r *Queryer) LocallyJoinedUsers(ctx context.Context, roomVersion gomatrixserverlib.RoomVersion, roomNID types.RoomNID) ([]gomatrixserverlib.PDU, error) {
	joinNIDs, err := r.DB.GetMembershipEventNIDsForRoom(ctx, roomNID, true, true)
	if err != nil {
		return nil, err
	}

	events, err := r.DB.Events(ctx, roomVersion, joinNIDs)
	if err != nil {
		return nil, err
	}

	// For each of the joined users, let's see if we can get a valid
	// membership event.
	joinedUsers := []gomatrixserverlib.PDU{}
	for _, event := range events {
		if event.Type() != spec.MRoomMember || event.StateKey() == nil {
			continue // shouldn't happen
		}

		joinedUsers = append(joinedUsers, event)
	}

	return joinedUsers, nil
}

func (r *Queryer) JoinedUserCount(ctx context.Context, roomID string) (int, error) {
	info, err := r.DB.RoomInfo(ctx, roomID)
	if err != nil {
		return 0, err
	}
	if info == nil {
		return 0, nil
	}

	// TODO: this can be further optimized by just using a SELECT COUNT query
	nids, err := r.DB.GetMembershipEventNIDsForRoom(ctx, info.RoomNID, true, false)
	return len(nids), err
}

//nolint:gocyclo
func (r *Queryer) QueryRestrictedJoinAllowed(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (string, error) {
	// Look up if we know anything about the room. If it doesn't exist
	// or is a stub entry then we can't do anything.
	roomInfo, err := r.DB.RoomInfo(ctx, roomID.String())
	if err != nil {
		return "", fmt.Errorf("r.DB.RoomInfo: %w", err)
	}
	if roomInfo == nil || roomInfo.IsStub() {
		return "", nil // fmt.Errorf("room %q doesn't exist or is stub room", req.RoomID)
	}
	verImpl, err := gomatrixserverlib.GetRoomVersion(roomInfo.RoomVersion)
	if err != nil {
		return "", err
	}

	querier := &api.JoinRoomQuerier{Roomserver: r, TargetRoomID: roomID.String()}
	authorisedVia, err := verImpl.CheckRestrictedJoin(ctx, r.Cfg.Global.ServerName, querier, roomID, senderID)
	return authorisedVia, querier.RestrictedJoinError(err)
}

func (r *Queryer) QuerySenderIDForUser(ctx context.Context, roomID spec.RoomID, userID spec.UserID) (*spec.SenderID, error) {
	version, err := r.DB.GetRoomVersion(ctx, roomID.String())
	if err != nil {
		return nil, err
	}

	switch version {
	case gomatrixserverlib.RoomVersionPseudoIDs:
		key, err := r.DB.SelectUserRoomPublicKey(ctx, userID, roomID)
		if err != nil {
			return nil, err
		}
		if key == nil {
			return nil, nil
		}
		senderID := spec.SenderID(spec.Base64Bytes(key).Encode())
		return &senderID, nil
	default:
		senderID := spec.SenderID(userID.String())
		return &senderID, nil
	}
}

func (r *Queryer) QueryUserIDForSender(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	userID, err := spec.NewUserID(string(senderID), true)
	if err == nil {
		return userID, nil
	}

	bytes := spec.Base64Bytes{}
	err = bytes.Decode(string(senderID))
	if err != nil {
		return nil, err
	}
	queryMap := map[spec.RoomID][]ed25519.PublicKey{roomID: {ed25519.PublicKey(bytes)}}
	result, err := r.DB.SelectUserIDsForPublicKeys(ctx, queryMap)
	if err != nil {
		return nil, err
	}

	if userKeys, ok := result[roomID]; ok {
		if userID, ok := userKeys[string(senderID)]; ok {
			return spec.NewUserID(userID, true)
		}
	}

	return nil, nil
}

// RoomsWithACLs returns all room IDs for rooms with ACLs.
func (r *Queryer) RoomsWithACLs(ctx context.Context) ([]string, error) {
	return r.DB.RoomsWithACLs(ctx)
}

// EmptyRooms returns all rooms that the local server has left.
func (r *Queryer) EmptyRooms(ctx context.Context) ([]string, error) {
	return r.DB.EmptyRooms(ctx)
}

// QueryAdminEventReports returns event reports given a filter.
func (r *Queryer) QueryAdminEventReports(ctx context.Context, from uint64, limit uint64, backwards bool, userID, roomID string) ([]api.QueryAdminEventReportsResponse, int64, error) {
	return r.DB.QueryAdminEventReports(ctx, from, limit, backwards, userID, roomID)
}

// QueryAnnotationExists implements api.ClientRoomserverAPI.
func (r *Queryer) QueryAnnotationExists(
	ctx context.Context, roomID, targetEventID string, senderID spec.SenderID, eventType, key string, transactionID *api.TransactionID,
) (bool, error) {
	// The annotation this transaction produced, if it was already sent.
	var transactionEventID string
	if transactionID != nil {
		var err error
		transactionEventID, err = r.DB.ClientTransactionEventID(ctx, roomID, string(senderID), transactionID.SessionID, transactionID.TransactionID)
		if err != nil {
			return false, fmt.Errorf("r.DB.ClientTransactionEventID: %w", err)
		}
	}
	return r.DB.AnnotationExists(ctx, roomID, targetEventID, senderID, eventType, key, transactionEventID)
}

// QueryAdminEventReport returns a single event report.
func (r *Queryer) QueryAdminEventReport(ctx context.Context, reportID uint64) (api.QueryAdminEventReportResponse, error) {
	return r.DB.QueryAdminEventReport(ctx, reportID)
}
