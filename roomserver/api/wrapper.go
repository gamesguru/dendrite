// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/roomserver/types"
)

// RepairedStateAPI is the part of the roomserver API RepairedStateEvents needs.
type RepairedStateAPI interface {
	QueryLatestEventsAndStateAPI
	QueryEventsByID(ctx context.Context, req *QueryEventsByIDRequest, res *QueryEventsByIDResponse) error
}

// RepairedStateEvents returns the state events a consumer must replace its copy
// of a repaired room's state with. If there are none, there is nothing to apply.
//
// The first delivery of a repair comes after all earlier output and before all
// later output. It must be given the state in the message: the roomserver's
// current state can be ahead of it, and the next event's changes are relative to
// the message. Once a repair is redelivered, later output may already have been
// applied, and the state in the message would undo it. From then on the
// roomserver's current state is used, which is right however late the repair is.
func RepairedStateEvents(
	ctx context.Context, rsAPI RepairedStateAPI, repair OutputRepairedState, redelivered bool,
) ([]*types.HeaderedEvent, error) {
	if len(repair.StateEventIDs) == 0 {
		// Sent by a build which didn't include the state. No room has none.
		logrus.WithField("room_id", repair.RoomID).Warn("Ignoring a state repair without state; repeat the repair")
		return nil, nil
	}
	if redelivered {
		res := &QueryLatestEventsAndStateResponse{}
		if err := rsAPI.QueryLatestEventsAndState(ctx, &QueryLatestEventsAndStateRequest{
			RoomID: repair.RoomID, AfterPendingUpdate: true,
		}, res); err != nil {
			return nil, fmt.Errorf("rsAPI.QueryLatestEventsAndState: %w", err)
		}
		// There are none if the room was purged since.
		return res.StateEvents, nil
	}
	res := &QueryEventsByIDResponse{}
	if err := rsAPI.QueryEventsByID(ctx, &QueryEventsByIDRequest{RoomID: repair.RoomID, EventIDs: repair.StateEventIDs}, res); err != nil {
		return nil, fmt.Errorf("rsAPI.QueryEventsByID: %w", err)
	}
	if len(res.Events) != 0 && len(res.Events) != len(repair.StateEventIDs) {
		return nil, fmt.Errorf("got %d of %d state events", len(res.Events), len(repair.StateEventIDs))
	}
	// There are none if the room was purged since.
	return res.Events, nil
}

// SendEvents to the roomserver The events are written with KindNew.
func SendEvents(
	ctx context.Context, rsAPI InputRoomEventsAPI,
	kind Kind, events []*types.HeaderedEvent,
	virtualHost, origin spec.ServerName,
	sendAsServer spec.ServerName, txnID *TransactionID,
	async bool,
) error {
	ires := make([]InputRoomEvent, len(events))
	for i, event := range events {
		ires[i] = InputRoomEvent{
			Kind:          kind,
			Event:         event,
			Origin:        origin,
			SendAsServer:  string(sendAsServer),
			TransactionID: txnID,
		}
	}
	return SendInputRoomEvents(ctx, rsAPI, virtualHost, ires, async)
}

// SendEventForTransaction synchronously sends a local client's new event
// together with the client's transaction ID. It returns the ID of the event
// the transaction produced: the event's own ID, or that of the event stored
// for an earlier attempt of the same transaction, in which case this event
// was discarded.
func SendEventForTransaction(
	ctx context.Context, rsAPI InputRoomEventsAPI,
	event *types.HeaderedEvent,
	virtualHost, origin spec.ServerName,
	sendAsServer spec.ServerName, txnID *TransactionID,
) (string, error) {
	request := InputRoomEventsRequest{
		InputRoomEvents: []InputRoomEvent{{
			Kind:          KindNew,
			Event:         event,
			Origin:        origin,
			SendAsServer:  string(sendAsServer),
			TransactionID: txnID,
		}},
		VirtualHost: virtualHost,
	}
	var response InputRoomEventsResponse
	rsAPI.InputRoomEvents(ctx, &request, &response)
	if err := response.Err(); err != nil {
		return "", err
	}
	if original, ok := response.DuplicateOf[event.EventID()]; ok {
		return original, nil
	}
	return event.EventID(), nil
}

// SendStateAsOutliers writes state events to the roomserver as outliers.
// This is used during MSC3706 partial state resync to add full room state
// without having a new event to add.
func SendStateAsOutliers(
	ctx context.Context, rsAPI InputRoomEventsAPI,
	virtualHost spec.ServerName, roomID string,
	roomVersion gomatrixserverlib.RoomVersion,
	state gomatrixserverlib.StateResponse,
	origin spec.ServerName, haveEventIDs map[string]bool, async bool,
) error {
	outliers := gomatrixserverlib.LineariseStateResponse(roomVersion, state)
	ires := make([]InputRoomEvent, 0, len(outliers))
	for _, outlier := range outliers {
		if haveEventIDs != nil && haveEventIDs[outlier.EventID()] {
			continue
		}
		ires = append(ires, InputRoomEvent{
			Kind:   KindOutlier,
			Event:  &types.HeaderedEvent{PDU: outlier},
			Origin: origin,
		})
	}

	logrus.WithContext(ctx).WithFields(logrus.Fields{
		"room_id":  roomID,
		"outliers": len(ires),
	}).Info("Submitting state events to roomserver as outliers (partial state resync)")

	return SendInputRoomEvents(ctx, rsAPI, virtualHost, ires, async)
}

// SendEventWithState writes an event with the specified kind to the roomserver
// with the state at the event as KindOutlier before it. Will not send any event that is
// marked as `true` in haveEventIDs.
func SendEventWithState(
	ctx context.Context, rsAPI InputRoomEventsAPI,
	virtualHost spec.ServerName, kind Kind,
	state gomatrixserverlib.StateResponse, event *types.HeaderedEvent,
	origin spec.ServerName, haveEventIDs map[string]bool, async bool,
	extraStateEventIDs ...string,
) error {
	outliers := gomatrixserverlib.LineariseStateResponse(event.Version(), state)
	ires := make([]InputRoomEvent, 0, len(outliers))
	for _, outlier := range outliers {
		if haveEventIDs[outlier.EventID()] {
			continue
		}
		ires = append(ires, InputRoomEvent{
			Kind:   KindOutlier,
			Event:  &types.HeaderedEvent{PDU: outlier},
			Origin: origin,
		})
	}

	// Build state event IDs from state events. When members_omitted=true in
	// send_join response (MSC3706), member events are only in auth_events,
	// not state_events. We need to include them in the state snapshot.
	stateEvents := state.GetStateEvents().UntrustedEvents(event.Version())
	stateEventIDSet := make(map[string]bool, len(stateEvents))
	for _, ev := range stateEvents {
		stateEventIDSet[ev.EventID()] = true
	}
	// Also include any member events from auth_events that have state_keys
	// (i.e., are state events). This handles the members_omitted case.
	authEvents := state.GetAuthEvents().UntrustedEvents(event.Version())
	for _, ev := range authEvents {
		if ev.StateKey() != nil && ev.Type() == spec.MRoomMember {
			stateEventIDSet[ev.EventID()] = true
		}
	}
	// Partial-state responses may omit local members. The caller can supply
	// their events so the state snapshot does not drop them.
	for _, id := range extraStateEventIDs {
		stateEventIDSet[id] = true
	}
	stateEventIDs := make([]string, 0, len(stateEventIDSet))
	for id := range stateEventIDSet {
		stateEventIDs = append(stateEventIDs, id)
	}

	logrus.WithContext(ctx).WithFields(logrus.Fields{
		"room_id":   event.RoomID().String(),
		"event_id":  event.EventID(),
		"outliers":  len(ires),
		"state_ids": len(stateEventIDs),
	}).Infof("Submitting %q event to roomserver with state snapshot", event.Type())

	ires = append(ires, InputRoomEvent{
		Kind:          kind,
		Event:         event,
		Origin:        origin,
		HasState:      true,
		StateEventIDs: stateEventIDs,
	})

	return SendInputRoomEvents(ctx, rsAPI, virtualHost, ires, async)
}

// SendInputRoomEvents to the roomserver.
func SendInputRoomEvents(
	ctx context.Context, rsAPI InputRoomEventsAPI,
	virtualHost spec.ServerName,
	ires []InputRoomEvent, async bool,
) error {
	request := InputRoomEventsRequest{
		InputRoomEvents: ires,
		Asynchronous:    async,
		VirtualHost:     virtualHost,
	}
	var response InputRoomEventsResponse
	rsAPI.InputRoomEvents(ctx, &request, &response)
	return response.Err()
}

// GetEvent returns the event or nil, even on errors.
func GetEvent(ctx context.Context, rsAPI QueryEventsAPI, roomID, eventID string) *types.HeaderedEvent {
	var res QueryEventsByIDResponse
	err := rsAPI.QueryEventsByID(ctx, &QueryEventsByIDRequest{
		RoomID:   roomID,
		EventIDs: []string{eventID},
	}, &res)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("Failed to QueryEventsByID")
		return nil
	}
	if len(res.Events) != 1 {
		return nil
	}
	return res.Events[0]
}

// GetStateEvent returns the current state event in the room or nil.
func GetStateEvent(ctx context.Context, rsAPI QueryEventsAPI, roomID string, tuple gomatrixserverlib.StateKeyTuple) *types.HeaderedEvent {
	var res QueryCurrentStateResponse
	err := rsAPI.QueryCurrentState(ctx, &QueryCurrentStateRequest{
		RoomID:      roomID,
		StateTuples: []gomatrixserverlib.StateKeyTuple{tuple},
	}, &res)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("Failed to QueryCurrentState")
		return nil
	}
	ev, ok := res.StateEvents[tuple]
	if ok {
		return ev
	}
	return nil
}

// IsServerBannedFromRoom returns whether the server is banned from a room by server ACLs.
func IsServerBannedFromRoom(ctx context.Context, rsAPI FederationRoomserverAPI, roomID string, serverName spec.ServerName) bool {
	req := &QueryServerBannedFromRoomRequest{
		ServerName: serverName,
		RoomID:     roomID,
	}
	res := &QueryServerBannedFromRoomResponse{}
	if err := rsAPI.QueryServerBannedFromRoom(ctx, req, res); err != nil {
		util.GetLogger(ctx).WithError(err).Error("Failed to QueryServerBannedFromRoom")
		return true
	}
	return res.Banned
}

// PublicRoom preserves the distinction between an absent room type and a string,
// including an explicitly empty string, in directory results.
type PublicRoom struct {
	fclient.PublicRoom
	RoomType *string `json:"room_type,omitempty"`
}

// PopulatePublicRooms extracts PublicRoom information for all the provided room IDs. The IDs are not checked to see if they are visible in the
// published room directory.
// Due to lots of switches.
func PopulatePublicRooms(ctx context.Context, roomIDs []string, rsAPI QueryBulkStateContentAPI) ([]PublicRoom, error) {
	avatarTuple := gomatrixserverlib.StateKeyTuple{EventType: "m.room.avatar", StateKey: ""}
	nameTuple := gomatrixserverlib.StateKeyTuple{EventType: "m.room.name", StateKey: ""}
	canonicalTuple := gomatrixserverlib.StateKeyTuple{EventType: spec.MRoomCanonicalAlias, StateKey: ""}
	topicTuple := gomatrixserverlib.StateKeyTuple{EventType: "m.room.topic", StateKey: ""}
	guestTuple := gomatrixserverlib.StateKeyTuple{EventType: "m.room.guest_access", StateKey: ""}
	visibilityTuple := gomatrixserverlib.StateKeyTuple{EventType: spec.MRoomHistoryVisibility, StateKey: ""}
	createTuple := gomatrixserverlib.StateKeyTuple{EventType: spec.MRoomCreate, StateKey: ""}
	joinRuleTuple := gomatrixserverlib.StateKeyTuple{EventType: spec.MRoomJoinRules, StateKey: ""}

	var stateRes QueryBulkStateContentResponse
	err := rsAPI.QueryBulkStateContent(ctx, &QueryBulkStateContentRequest{
		RoomIDs:        roomIDs,
		AllowWildcards: true,
		StateTuples: []gomatrixserverlib.StateKeyTuple{
			nameTuple, canonicalTuple, topicTuple, guestTuple, visibilityTuple, joinRuleTuple, avatarTuple, createTuple,
			{EventType: spec.MRoomMember, StateKey: "*"},
		},
	}, &stateRes)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("QueryBulkStateContent failed")
		return nil, err
	}
	chunk := make([]PublicRoom, 0, len(stateRes.Rooms))
	for roomID, data := range stateRes.Rooms {
		pub := PublicRoom{PublicRoom: fclient.PublicRoom{RoomID: roomID}}
		joinCount := 0
		var guestAccess string
		for tuple, contentVal := range data {
			if tuple.EventType == spec.MRoomMember && contentVal == "join" {
				joinCount++
				continue
			}
			switch tuple {
			case createTuple:
				var content struct {
					Type *string `json:"type"`
				}
				if err := json.Unmarshal([]byte(contentVal), &content); err != nil {
					return nil, fmt.Errorf("parse create content for %s: %w", roomID, err)
				}
				pub.RoomType = content.Type
				if content.Type != nil {
					pub.PublicRoom.RoomType = *content.Type
				}
			case avatarTuple:
				pub.AvatarURL = contentVal
			case nameTuple:
				pub.Name = contentVal
			case topicTuple:
				pub.Topic = contentVal
			case canonicalTuple:
				if _, _, err := gomatrixserverlib.SplitID('#', contentVal); err == nil {
					pub.CanonicalAlias = contentVal
				}
			case visibilityTuple:
				pub.WorldReadable = contentVal == "world_readable"
			// need both of these to determine whether guests can join
			case joinRuleTuple:
				pub.JoinRule = contentVal
			case guestTuple:
				guestAccess = contentVal
			}
		}
		if pub.JoinRule == spec.Public && guestAccess == "can_join" {
			pub.GuestCanJoin = true
		}
		pub.JoinedMembersCount = joinCount
		chunk = append(chunk, pub)
	}
	return chunk, nil
}

// MatchesRoomType reports whether a room of the given type passes a
// room_types filter (MSC3827). A nil filter matches every room, and a nil
// entry matches rooms without a type.
func MatchesRoomType(roomType *string, types []*string) bool {
	if types == nil {
		return true
	}
	for _, wanted := range types {
		if wanted == nil && roomType == nil || wanted != nil && roomType != nil && *wanted == *roomType {
			return true
		}
	}
	return false
}

// FilterPublicRooms keeps the rooms whose type passes roomTypes and whose
// name, topic or canonical alias contains searchTerm, ignoring case.
func FilterPublicRooms(rooms []PublicRoom, searchTerm string, roomTypes []*string) []PublicRoom {
	if searchTerm == "" && roomTypes == nil {
		return rooms
	}
	normalizedTerm := strings.ToLower(searchTerm)
	result := make([]PublicRoom, 0)
	for _, room := range rooms {
		if !MatchesRoomType(room.RoomType, roomTypes) {
			continue
		}
		if strings.Contains(strings.ToLower(room.Name), normalizedTerm) ||
			strings.Contains(strings.ToLower(room.Topic), normalizedTerm) ||
			strings.Contains(strings.ToLower(room.CanonicalAlias), normalizedTerm) {
			result = append(result, room)
		}
	}
	return result
}

func GenerateCreateContent(ctx context.Context, roomVer gomatrixserverlib.RoomVersion, senderID string, createContentJSON json.RawMessage, additionalCreators []string) (map[string]any, error) {
	createContent := map[string]any{}
	if len(createContentJSON) > 0 {
		if err := json.Unmarshal(createContentJSON, &createContent); err != nil {
			return nil, fmt.Errorf("invalid create content: %w", err)
		}
	}
	// TODO: Maybe, at some point, GMSL should return the events to create, so we can define the version
	// entirely there.
	switch roomVer {
	case gomatrixserverlib.RoomVersionV11:
		fallthrough
	case gomatrixserverlib.RoomVersionV12:
		// RoomVersionV11 removed the creator field from the create content: https://github.com/matrix-org/matrix-spec-proposals/pull/2175
	default:
		createContent["creator"] = senderID
	}
	createContent["room_version"] = string(roomVer)

	verImpl := gomatrixserverlib.MustGetRoomVersion(roomVer)

	if verImpl.PrivilegedCreators() {
		var finalAdditionalCreators []string
		creatorsSet := make(map[string]struct{})
		var unverifiedCreators []string
		unverifiedCreators = append(unverifiedCreators, additionalCreators...)
		// they get added to any additional creators specified already
		existingAdditionalCreators, ok := createContent["additional_creators"].([]any)
		if ok {
			for _, add := range existingAdditionalCreators {
				addStr, ok := add.(string)
				if ok {
					unverifiedCreators = append(unverifiedCreators, addStr)
				}
			}
		}

		for _, add := range unverifiedCreators {
			if _, exists := creatorsSet[add]; exists {
				continue
			}
			_, err := spec.NewUserID(add, true)
			if err != nil {
				return nil, fmt.Errorf("invalid additional creator: '%s': %w", add, err)
			}
			finalAdditionalCreators = append(finalAdditionalCreators, add)
			creatorsSet[add] = struct{}{}
		}
		if len(finalAdditionalCreators) > 0 {
			createContent["additional_creators"] = finalAdditionalCreators
		}
	}

	return createContent, nil
}

func GeneratePDU(
	ctx context.Context, verImpl gomatrixserverlib.IRoomVersion, e gomatrixserverlib.FledglingEvent, authEvents *gomatrixserverlib.AuthEvents, depth int, prevEventID string,
	identity *fclient.SigningIdentity, timestamp time.Time, senderID, roomID string, queryer QuerySenderIDAPI,
) (gomatrixserverlib.PDU, *util.JSONResponse) {
	builder := verImpl.NewEventBuilderFromProtoEvent(&gomatrixserverlib.ProtoEvent{
		SenderID: senderID,
		RoomID:   roomID,
		Type:     e.Type,
		StateKey: &e.StateKey,
		Depth:    int64(depth),
	})
	err := builder.SetContent(e.Content)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("builder.SetContent failed")
		return nil, &util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	if prevEventID != "" {
		builder.PrevEvents = []string{prevEventID}
	}
	var ev gomatrixserverlib.PDU
	if err = builder.AddAuthEvents(authEvents); err != nil {
		util.GetLogger(ctx).WithError(err).Error("AddAuthEvents failed")
		return nil, &util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	ev, err = builder.Build(timestamp, identity.ServerName, identity.KeyID, identity.PrivateKey)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("buildEvent failed")
		return nil, &util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}

	if err = gomatrixserverlib.Allowed(ev, authEvents, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return queryer.QueryUserIDForSender(ctx, roomID, senderID)
	}); err != nil {
		util.GetLogger(ctx).WithError(err).Error("gomatrixserverlib.Allowed failed")
		var validationErr *gomatrixserverlib.EventValidationError
		if errors.As(err, &validationErr) {
			return nil, &util.JSONResponse{
				Code: validationErr.Code,
				JSON: spec.Forbidden(err.Error()),
			}
		}
		return nil, &util.JSONResponse{
			Code: http.StatusForbidden,
			JSON: spec.Forbidden(err.Error()),
		}
	}
	return ev, nil
}
