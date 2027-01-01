// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package types

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
)

// ErrStoreRelation marks a failure to store an event's relation while
// writing the event. The write is rolled back as a whole, so it can be
// retried.
var ErrStoreRelation = errors.New("failed to store event relation")

// ErrPrevEventLookup marks a failure to ask the roomserver whether an event's
// prev events are rejected while writing the event. Nothing has been written,
// so the message can be redelivered and the purge recalculated, rather than
// leaving a false backward-extremity marker behind.
var ErrPrevEventLookup = errors.New("failed to look up an event's prev events")

// ErrStateEventsNotLoaded marks a state rewrite which was not written because
// it adds state events the caller did not supply. Nothing has been written, so
// the caller can load them and try again.
var ErrStateEventsNotLoaded = errors.New("state events of the rewrite are not loaded")

// ErrMalformedSyncToken is returned when parsing sync tokens if the token is invalid. Callers can
// use this error to detect whether to 400 or 401 the client. It is recommended to 401 them to force
// a logout.
var ErrMalformedSyncToken = errors.New("malformed sync token")

type StateDelta struct {
	RoomID      string
	StateEvents []*types.HeaderedEvent
	NewlyJoined bool
	Membership  string
	// The PDU stream position of the latest membership event for this user, if applicable.
	// Can be 0 if there is no membership event in this delta.
	MembershipPos StreamPosition
}

// StreamPosition represents the offset in the sync stream a client is at.
type StreamPosition int64

func NewStreamPositionFromString(s string) (StreamPosition, error) {
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, err
	}
	return StreamPosition(n), nil
}

// StreamEvent is the same as gomatrixserverlib.Event but also has the PDU stream position for this event.
type StreamEvent struct {
	*types.HeaderedEvent
	StreamPosition  StreamPosition
	TransactionID   *api.TransactionID
	ExcludeFromSync bool
}

type RecentEvents struct {
	Limited bool
	Events  []StreamEvent
	// PrevBatchAnchor is an explicit, already-normalized backward cursor. It is
	// set when the timeline starts after a hidden excluded-event gap, so
	// getJoinResponseForCompleteSync must not decrement it again.
	PrevBatchAnchor *TopologyToken
}

// Range represents a range between two stream positions.
type Range struct {
	// From is the position the client has already received.
	From StreamPosition
	// To is the position the client is going towards.
	To StreamPosition
	// True if the client is going backwards
	Backwards bool
}

// Low returns the low number of the range.
// This represents the position the client already has and hence is exclusive.
func (r *Range) Low() StreamPosition {
	if !r.Backwards {
		return r.From
	}
	return r.To
}

// High returns the high number of the range
// This represents the position the client is going towards and hence is inclusive.
func (r *Range) High() StreamPosition {
	if !r.Backwards {
		return r.To
	}
	return r.From
}

// SyncTokenType represents the type of a sync token.
// It can be either "s" (representing a position in the whole stream of events)
// or "t" (representing a position in a room's topology/depth).
type SyncTokenType string

const (
	// SyncTokenTypeStream represents a position in the server's whole
	// stream of events.
	SyncTokenTypeStream SyncTokenType = "s"
	// SyncTokenTypeTopology represents a position in a room's topology.
	SyncTokenTypeTopology SyncTokenType = "t"
)

type StreamingToken struct {
	PDUPosition              StreamPosition
	TypingPosition           StreamPosition
	ReceiptPosition          StreamPosition
	SendToDevicePosition     StreamPosition
	InvitePosition           StreamPosition
	AccountDataPosition      StreamPosition
	DeviceListPosition       StreamPosition
	NotificationDataPosition StreamPosition
	PresencePosition         StreamPosition
	// StickyPosition is the position in the MSC4354 sticky events stream.
	// Tokens issued before the stream existed omit it, which reads as zero.
	StickyPosition StreamPosition
}

// This will be used as a fallback by json.Marshal.
func (s StreamingToken) MarshalText() ([]byte, error) {
	return []byte(s.String()), nil
}

// This will be used as a fallback by json.Unmarshal.
func (s *StreamingToken) UnmarshalText(text []byte) (err error) {
	*s, err = NewStreamTokenFromString(string(text))
	return err
}

func (t StreamingToken) String() string {
	posStr := fmt.Sprintf(
		"s%d_%d_%d_%d_%d_%d_%d_%d_%d_%d",
		t.PDUPosition, t.TypingPosition,
		t.ReceiptPosition, t.SendToDevicePosition,
		t.InvitePosition, t.AccountDataPosition,
		t.DeviceListPosition, t.NotificationDataPosition,
		t.PresencePosition, t.StickyPosition,
	)
	return posStr
}

// IsAfter returns true if ANY position in this token is greater than `other`.
func (t *StreamingToken) IsAfter(other StreamingToken) bool {
	switch {
	case t.PDUPosition > other.PDUPosition:
		return true
	case t.TypingPosition > other.TypingPosition:
		return true
	case t.ReceiptPosition > other.ReceiptPosition:
		return true
	case t.SendToDevicePosition > other.SendToDevicePosition:
		return true
	case t.InvitePosition > other.InvitePosition:
		return true
	case t.AccountDataPosition > other.AccountDataPosition:
		return true
	case t.DeviceListPosition > other.DeviceListPosition:
		return true
	case t.NotificationDataPosition > other.NotificationDataPosition:
		return true
	case t.PresencePosition > other.PresencePosition:
		return true
	case t.StickyPosition > other.StickyPosition:
		return true
	}
	return false
}

func (t *StreamingToken) IsEmpty() bool {
	return t == nil || t.PDUPosition+t.TypingPosition+t.ReceiptPosition+t.SendToDevicePosition+t.InvitePosition+t.AccountDataPosition+t.DeviceListPosition+t.NotificationDataPosition+t.PresencePosition+t.StickyPosition == 0
}

// WithUpdates returns a copy of the StreamingToken with updates applied from another StreamingToken.
// If the latter StreamingToken contains a field that is not 0, it is considered an update,
// and its value will replace the corresponding value in the StreamingToken on which WithUpdates is called.
// If the other token has a log, they will replace any existing log on this token.
func (t *StreamingToken) WithUpdates(other StreamingToken) StreamingToken {
	ret := *t
	ret.ApplyUpdates(other)
	return ret
}

// ApplyUpdates applies any changes from the supplied StreamingToken. If the supplied
// streaming token contains any positions that are not 0, they are considered updates
// and will overwrite the value in the token.
func (t *StreamingToken) ApplyUpdates(other StreamingToken) {
	if other.PDUPosition > t.PDUPosition {
		t.PDUPosition = other.PDUPosition
	}
	if other.TypingPosition > t.TypingPosition {
		t.TypingPosition = other.TypingPosition
	}
	if other.ReceiptPosition > t.ReceiptPosition {
		t.ReceiptPosition = other.ReceiptPosition
	}
	if other.SendToDevicePosition > t.SendToDevicePosition {
		t.SendToDevicePosition = other.SendToDevicePosition
	}
	if other.InvitePosition > t.InvitePosition {
		t.InvitePosition = other.InvitePosition
	}
	if other.AccountDataPosition > t.AccountDataPosition {
		t.AccountDataPosition = other.AccountDataPosition
	}
	if other.DeviceListPosition > t.DeviceListPosition {
		t.DeviceListPosition = other.DeviceListPosition
	}
	if other.NotificationDataPosition > t.NotificationDataPosition {
		t.NotificationDataPosition = other.NotificationDataPosition
	}
	if other.PresencePosition > t.PresencePosition {
		t.PresencePosition = other.PresencePosition
	}
	if other.StickyPosition > t.StickyPosition {
		t.StickyPosition = other.StickyPosition
	}
}

type TopologyToken struct {
	Depth       StreamPosition
	PDUPosition StreamPosition
}

// This will be used as a fallback by json.Marshal.
func (t TopologyToken) MarshalText() ([]byte, error) {
	return []byte(t.String()), nil
}

// This will be used as a fallback by json.Unmarshal.
func (t *TopologyToken) UnmarshalText(text []byte) (err error) {
	*t, err = NewTopologyTokenFromString(string(text))
	return err
}

func (t *TopologyToken) StreamToken() StreamingToken {
	return StreamingToken{
		PDUPosition: t.PDUPosition,
	}
}

func (t TopologyToken) String() string {
	if t.Depth <= 0 && t.PDUPosition <= 0 {
		return ""
	}
	return fmt.Sprintf("t%d_%d", t.Depth, t.PDUPosition)
}

// Decrement moves the token to just before the event it identifies.
//
// Events are ordered by depth, then by stream position, and a backward range
// includes events at the token's depth whose stream position is at most the
// token's. Keeping the depth and stepping the stream position back therefore
// excludes exactly this event. Stepping the depth back instead would skip
// every other event at this depth that arrived earlier, which happens
// whenever the room DAG forks, such as when a remote server sends an event
// concurrently with a local one.
func (t *TopologyToken) Decrement() {
	if t.Depth < 1 {
		t.Depth = 1
	}
	if t.PDUPosition > 0 {
		t.PDUPosition--
	}
}

func NewTopologyTokenFromString(tok string) (token TopologyToken, err error) {
	if len(tok) < 1 {
		err = fmt.Errorf("empty topology token")
		return
	}
	if tok[0] != SyncTokenTypeTopology[0] {
		err = fmt.Errorf("topology token must start with 't'")
		return
	}
	parts := strings.Split(tok[1:], "_")
	var positions [2]StreamPosition
	for i, p := range parts {
		if i > len(positions) {
			break
		}
		var pos int64
		pos, err = strconv.ParseInt(p, 10, 64)
		if err != nil {
			return
		}
		positions[i] = StreamPosition(pos)
	}
	token = TopologyToken{
		Depth:       positions[0],
		PDUPosition: positions[1],
	}
	return
}

func NewStreamTokenFromString(tok string) (token StreamingToken, err error) {
	if len(tok) < 1 {
		err = ErrMalformedSyncToken
		return
	}
	if tok[0] != SyncTokenTypeStream[0] {
		err = ErrMalformedSyncToken
		return
	}
	// Migration: Remove everything after and including '.' - we previously had tokens like:
	// s478_0_0_0_0_13.dl-0-2 but we have now removed partitioned stream positions
	tok = strings.Split(tok, ".")[0]
	parts := strings.Split(tok[1:], "_")
	var positions [10]StreamPosition
	for i, p := range parts {
		if i >= len(positions) {
			break
		}
		var pos int64
		pos, err = strconv.ParseInt(p, 10, 64)
		if err != nil {
			err = ErrMalformedSyncToken
			return
		}
		positions[i] = StreamPosition(pos)
	}
	token = StreamingToken{
		PDUPosition:              positions[0],
		TypingPosition:           positions[1],
		ReceiptPosition:          positions[2],
		SendToDevicePosition:     positions[3],
		InvitePosition:           positions[4],
		AccountDataPosition:      positions[5],
		DeviceListPosition:       positions[6],
		NotificationDataPosition: positions[7],
		PresencePosition:         positions[8],
		StickyPosition:           positions[9],
	}
	return token, nil
}

type DeviceLists struct {
	Changed []string `json:"changed,omitempty"`
	Left    []string `json:"left,omitempty"`
}

type RoomsResponse struct {
	Join   map[string]*JoinResponse   `json:"join,omitempty"`
	Peek   map[string]*JoinResponse   `json:"peek,omitempty"`
	Invite map[string]*InviteResponse `json:"invite,omitempty"`
	Knock  map[string]*KnockResponse  `json:"knock,omitempty"`
	Leave  map[string]*LeaveResponse  `json:"leave,omitempty"`
}

type ToDeviceResponse struct {
	Events []gomatrixserverlib.SendToDeviceEvent `json:"events,omitempty"`
}

// Response represents a /sync API response. See https://matrix.org/docs/spec/client_server/r0.2.0.html#get-matrix-client-r0-sync
type Response struct {
	NextBatch                           StreamingToken    `json:"next_batch"`
	AccountData                         *ClientEvents     `json:"account_data,omitempty"`
	Presence                            *ClientEvents     `json:"presence,omitempty"`
	Rooms                               *RoomsResponse    `json:"rooms,omitempty"`
	ToDevice                            *ToDeviceResponse `json:"to_device,omitempty"`
	DeviceLists                         *DeviceLists      `json:"device_lists,omitempty"`
	DeviceListsOTKCount                 map[string]int    `json:"device_one_time_keys_count,omitempty"`
	DeviceListsUnusedFallbackAlgorithms []string          `json:"device_unused_fallback_key_types"`
}

func (r Response) MarshalJSON() ([]byte, error) {
	type alias Response
	a := alias(r)
	if r.AccountData != nil && len(r.AccountData.Events) == 0 {
		a.AccountData = nil
	}
	if r.Presence != nil && len(r.Presence.Events) == 0 {
		a.Presence = nil
	}
	if r.DeviceLists != nil {
		if len(r.DeviceLists.Left) == 0 && len(r.DeviceLists.Changed) == 0 {
			a.DeviceLists = nil
		}
	}
	if r.Rooms != nil {
		if len(r.Rooms.Join) == 0 && len(r.Rooms.Peek) == 0 &&
			len(r.Rooms.Invite) == 0 && len(r.Rooms.Knock) == 0 && len(r.Rooms.Leave) == 0 {
			a.Rooms = nil
		}
	}
	if r.ToDevice != nil && len(r.ToDevice.Events) == 0 {
		a.ToDevice = nil
	}
	return json.Marshal(a)
}

func (r *Response) HasUpdates() bool {
	// purposefully exclude DeviceListsOTKCount as we always include them
	return (len(r.AccountData.Events) > 0 ||
		len(r.Presence.Events) > 0 ||
		len(r.Rooms.Invite) > 0 ||
		len(r.Rooms.Knock) > 0 ||
		len(r.Rooms.Join) > 0 ||
		len(r.Rooms.Leave) > 0 ||
		len(r.Rooms.Peek) > 0 ||
		len(r.ToDevice.Events) > 0 ||
		len(r.DeviceLists.Changed) > 0 ||
		len(r.DeviceLists.Left) > 0)
}

// NewResponse creates an empty response with initialized maps.
func NewResponse() *Response {
	res := Response{}
	// Pre-initialize the maps. Synapse will return {} even if there are no rooms under a specific section,
	// so let's do the same thing. Bonus: this means we can't get dreaded 'assignment to entry in nil map' errors.
	res.Rooms = &RoomsResponse{
		Join:   map[string]*JoinResponse{},
		Peek:   map[string]*JoinResponse{},
		Invite: map[string]*InviteResponse{},
		Knock:  map[string]*KnockResponse{},
		Leave:  map[string]*LeaveResponse{},
	}

	// Also pre-intialise empty slices or else we'll insert 'null' instead of '[]' for the value.
	// TODO: We really shouldn't have to do all this to coerce encoding/json to Do The Right Thing. We should
	//       really be using our own Marshal/Unmarshal implementations otherwise this may prove to be a CPU bottleneck.
	//       This also applies to NewJoinResponse, NewInviteResponse and NewLeaveResponse.
	res.AccountData = &ClientEvents{}
	res.Presence = &ClientEvents{}
	res.DeviceLists = &DeviceLists{}
	res.ToDevice = &ToDeviceResponse{}
	res.DeviceListsOTKCount = map[string]int{}
	res.DeviceListsUnusedFallbackAlgorithms = []string{}

	return &res
}

// IsEmpty returns true if the response is empty, i.e. used to decided whether
// to return the response immediately to the client or to wait for more data.
func (r *Response) IsEmpty() bool {
	return len(r.Rooms.Join) == 0 &&
		len(r.Rooms.Invite) == 0 &&
		len(r.Rooms.Knock) == 0 &&
		len(r.Rooms.Leave) == 0 &&
		len(r.AccountData.Events) == 0 &&
		len(r.Presence.Events) == 0 &&
		len(r.ToDevice.Events) == 0
}

type UnreadNotifications struct {
	HighlightCount    int `json:"highlight_count"`
	NotificationCount int `json:"notification_count"`
}

type ClientEvents struct {
	Events []synctypes.ClientEvent `json:"events"`
}

// StateAfter is the state_after section of a room (MSC4222): the state
// changes up to the end of the timeline. Unlike state, it is sent even when
// empty, which tells the client that the server supports the opt-in.
type StateAfter struct {
	Events []synctypes.ClientEvent `json:"events"`
}

// The room response keys of the state_after section (MSC4222). A client
// that opted in with the unstable query parameter gets the unstable key.
const (
	StateAfterKey         = "state_after"
	UnstableStateAfterKey = "org.matrix.msc4222.state_after"
)

// newStateAfter returns the given state as a state_after section.
func newStateAfter(state *ClientEvents) *StateAfter {
	sa := &StateAfter{Events: []synctypes.ClientEvent{}}
	if state != nil && len(state.Events) > 0 {
		sa.Events = state.Events
	}
	return sa
}

// MoveStateToStateAfter replaces the state section of every joined, peeked
// and left room with a state_after section under the given key (MSC4222).
// The PDU stream has already put the state at the end of the timeline into
// the state section of a client that opted in.
func (r *Response) MoveStateToStateAfter(key string) {
	if r.Rooms == nil {
		return
	}
	for _, jr := range r.Rooms.Join {
		jr.moveStateToStateAfter(key)
	}
	for _, jr := range r.Rooms.Peek {
		jr.moveStateToStateAfter(key)
	}
	for _, lr := range r.Rooms.Leave {
		lr.moveStateToStateAfter(key)
	}
}

type Timeline struct {
	Events    []synctypes.ClientEvent `json:"events"`
	Limited   bool                    `json:"limited"`
	PrevBatch *string                 `json:"prev_batch,omitempty"`
}

// PrevBatchToken returns the prev_batch token for a timeline whose first event
// is just after tok. As in Synapse it is a stream token: paginating back from it
// returns the events persisted before the timeline, in topological order.
func PrevBatchToken(tok TopologyToken) *string {
	prevBatch := StreamingToken{PDUPosition: tok.PDUPosition}.String()
	return &prevBatch
}

type Summary struct {
	Heroes             []string `json:"m.heroes,omitempty"`
	JoinedMemberCount  *int     `json:"m.joined_member_count,omitempty"`
	InvitedMemberCount *int     `json:"m.invited_member_count,omitempty"`
}

// JoinResponse represents a /sync response for a room which is under the 'join' or 'peek' key.
type JoinResponse struct {
	Summary            *Summary      `json:"summary,omitempty"`
	State              *ClientEvents `json:"state,omitempty"`
	StateAfter         *StateAfter   `json:"state_after,omitempty"`
	UnstableStateAfter *StateAfter   `json:"org.matrix.msc4222.state_after,omitempty"`
	Timeline           *Timeline     `json:"timeline,omitempty"`
	Ephemeral          *ClientEvents `json:"ephemeral,omitempty"`
	AccountData        *ClientEvents `json:"account_data,omitempty"`
	// MSC4354Sticky holds unexpired sticky events that the timeline does not
	// already carry (MSC4354).
	MSC4354Sticky        *ClientEvents `json:"msc4354_sticky,omitempty"`
	*UnreadNotifications `json:"unread_notifications,omitempty"`
	// UnreadThreadNotifications holds per-thread counts, keyed by thread
	// root, when the filter asks for them (MSC3773).
	UnreadThreadNotifications map[string]*UnreadNotifications `json:"unread_thread_notifications,omitempty"`
	// UnreadNotificationsChanged keeps an explicit zero count in an incremental
	// response that contains only a notification-count update.
	UnreadNotificationsChanged bool `json:"-"`
}

func (jr JoinResponse) MarshalJSON() ([]byte, error) {
	type alias JoinResponse
	a := alias(jr)
	if jr.State != nil && len(jr.State.Events) == 0 {
		a.State = nil
	}
	if jr.Ephemeral != nil {
		// Remove the room_id from EDUs, as this seems to cause Element Web
		// to trigger notifications - https://github.com/vector-im/element-web/issues/17263
		if jr.Ephemeral.Events == nil {
			jr.Ephemeral.Events = []synctypes.ClientEvent{}
		}
		for i := range jr.Ephemeral.Events {
			jr.Ephemeral.Events[i].RoomID = ""
		}
	}
	if jr.AccountData != nil && jr.AccountData.Events == nil {
		// An explicit empty account_data section represents a deletion in an
		// incremental sync; NewJoinResponse leaves this nil without an update.
		jr.AccountData.Events = []synctypes.ClientEvent{}
	}
	if jr.Timeline != nil && len(jr.Timeline.Events) == 0 {
		a.Timeline = nil
	}
	if jr.Summary != nil {
		var nilPtr int
		joinedEmpty := jr.Summary.JoinedMemberCount == nil || jr.Summary.JoinedMemberCount == &nilPtr
		invitedEmpty := jr.Summary.InvitedMemberCount == nil || jr.Summary.InvitedMemberCount == &nilPtr
		if joinedEmpty && invitedEmpty && len(jr.Summary.Heroes) == 0 {
			a.Summary = nil
		}
	}
	if jr.UnreadNotifications != nil {
		// If everything else is nil, drop an empty notification section, but keep
		// non-zero counts: a room may be in the response only to deliver a count
		// that changed without a new event.
		emptyEphemeral := a.Ephemeral == nil || len(a.Ephemeral.Events) == 0
		hasCounts := jr.UnreadNotificationsChanged || jr.NotificationCount != 0 ||
			jr.HighlightCount != 0 || len(jr.UnreadThreadNotifications) > 0
		if !hasCounts && a.State == nil && a.StateAfter.isEmpty() && a.UnstableStateAfter.isEmpty() &&
			emptyEphemeral && a.AccountData == nil && a.Timeline == nil && a.Summary == nil && a.MSC4354Sticky == nil {
			a.UnreadNotifications = nil
			a.UnreadThreadNotifications = nil
		}
	}
	return json.Marshal(a)
}

func (jr *JoinResponse) moveStateToStateAfter(key string) {
	sa := newStateAfter(jr.State)
	jr.State = nil
	if key == UnstableStateAfterKey {
		jr.UnstableStateAfter = sa
	} else {
		jr.StateAfter = sa
	}
}

func (sa *StateAfter) isEmpty() bool {
	return sa == nil || len(sa.Events) == 0
}

// NewJoinResponse creates an empty response with initialized arrays.
func NewJoinResponse() *JoinResponse {
	return &JoinResponse{
		Summary:             &Summary{},
		State:               &ClientEvents{},
		Timeline:            &Timeline{},
		Ephemeral:           &ClientEvents{},
		UnreadNotifications: &UnreadNotifications{},
	}
}

// InviteResponse represents a /sync response for a room which is under the 'invite' key.
type InviteResponse struct {
	InviteState struct {
		Events []json.RawMessage `json:"events"`
	} `json:"invite_state"`
}

// NewInviteResponse creates an empty response with initialized arrays.
func NewInviteResponse(ctx context.Context, rsAPI api.QuerySenderIDAPI, event *types.HeaderedEvent, eventFormat synctypes.ClientEventFormat) (*InviteResponse, error) {
	res := InviteResponse{}
	events, err := strippedStateWithEvent(ctx, rsAPI, event, "invite_room_state", eventFormat)
	if err != nil {
		return nil, err
	}
	res.InviteState.Events = events
	return &res, nil
}

// KnockResponse represents a /sync response for a room which is under the 'knock' key.
type KnockResponse struct {
	KnockState struct {
		Events []json.RawMessage `json:"events"`
	} `json:"knock_state"`
}

// NewKnockResponse builds the knock_state for a room the user knocked on
// from the room state recorded with the knock and the knock event itself.
func NewKnockResponse(ctx context.Context, rsAPI api.QuerySenderIDAPI, event *types.HeaderedEvent, eventFormat synctypes.ClientEventFormat) (*KnockResponse, error) {
	res := KnockResponse{}
	events, err := strippedStateWithEvent(ctx, rsAPI, event, "knock_room_state", eventFormat)
	if err != nil {
		return nil, err
	}
	res.KnockState.Events = events
	return &res, nil
}

// strippedStateWithEvent returns the stripped state stored under the given
// unsigned key of an invite or knock event, followed by the event itself so
// clients can tell who sent it.
func strippedStateWithEvent(
	ctx context.Context, rsAPI api.QuerySenderIDAPI, event *types.HeaderedEvent,
	unsignedKey string, eventFormat synctypes.ClientEventFormat,
) ([]json.RawMessage, error) {
	events := []json.RawMessage{}

	// First see if there's stripped state in the unsigned key of the event.
	// If there is then unmarshal it into the response. This will contain the
	// partial room state such as join rules, room name etc.
	// Older invites may store an empty object here rather than a list.
	if roomState := gjson.GetBytes(event.Unsigned(), unsignedKey); roomState.IsArray() {
		if event.Version() == gomatrixserverlib.RoomVersionPseudoIDs && eventFormat != synctypes.FormatSyncFederation {
			updated, err := synctypes.GetUpdatedInviteRoomState(func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
				return rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
			}, roomState, event.PDU, event.RoomID(), eventFormat)
			if err != nil {
				return nil, err
			}
			if err := json.Unmarshal(updated, &events); err != nil {
				return nil, fmt.Errorf("failed to unmarshal updated %s: %w", unsignedKey, err)
			}
		} else {
			if err := json.Unmarshal([]byte(roomState.Raw), &events); err != nil {
				return nil, fmt.Errorf("failed to unmarshal %s: %w", unsignedKey, err)
			}
		}
	}

	// Clear unsigned so it doesn't have pseudoIDs converted during ToClientEvent
	eventNoUnsigned, err := event.SetUnsigned(nil)
	if err != nil {
		return nil, err
	}

	// Then we'll see if we can create a partial of the event itself.
	clientEvent, err := synctypes.ToClientEvent(eventNoUnsigned, eventFormat, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return rsAPI.QueryUserIDForSender(ctx, roomID, senderID)
	})
	if err != nil {
		return nil, err
	}

	// Ensure unsigned field is empty so it isn't marshaled into the final JSON
	clientEvent.Unsigned = nil

	var ev []byte
	if eventFormat == synctypes.FormatSyncFederation {
		ev, err = json.Marshal(*clientEvent)
	} else {
		// Stripped state events carry only these fields (MSC4311); any more, such
		// as origin_server_ts, tells a client that it was sent a full event.
		ev, err = json.Marshal(strippedStateEvent{
			Content:  clientEvent.Content,
			Sender:   clientEvent.Sender,
			StateKey: clientEvent.StateKey,
			Type:     clientEvent.Type,
		})
	}
	if err == nil {
		events = append(events, ev)
	}
	return events, nil
}

// strippedStateEvent is an event in the invite_state or knock_state of a sync.
type strippedStateEvent struct {
	Content  spec.RawJSON `json:"content"`
	Sender   string       `json:"sender"`
	StateKey *string      `json:"state_key,omitempty"`
	Type     string       `json:"type"`
}

// LeaveResponse represents a /sync response for a room which is under the 'leave' key.
type LeaveResponse struct {
	State              *ClientEvents `json:"state,omitempty"`
	StateAfter         *StateAfter   `json:"state_after,omitempty"`
	UnstableStateAfter *StateAfter   `json:"org.matrix.msc4222.state_after,omitempty"`
	Timeline           *Timeline     `json:"timeline,omitempty"`
}

func (lr LeaveResponse) MarshalJSON() ([]byte, error) {
	type alias LeaveResponse
	a := alias(lr)
	if lr.State != nil && len(lr.State.Events) == 0 {
		a.State = nil
	}
	// The timeline of a left room is always present, even when empty, e.g. with a limit of 0.
	if lr.Timeline != nil && lr.Timeline.Events == nil {
		a.Timeline = &Timeline{Events: []synctypes.ClientEvent{}, Limited: lr.Timeline.Limited, PrevBatch: lr.Timeline.PrevBatch}
	}
	return json.Marshal(a)
}

func (lr *LeaveResponse) moveStateToStateAfter(key string) {
	sa := newStateAfter(lr.State)
	lr.State = nil
	if key == UnstableStateAfterKey {
		lr.UnstableStateAfter = sa
	} else {
		lr.StateAfter = sa
	}
}

// NewLeaveResponse creates an empty response with initialized arrays.
func NewLeaveResponse() *LeaveResponse {
	res := LeaveResponse{
		State:    &ClientEvents{},
		Timeline: &Timeline{},
	}
	return &res
}

type SendToDeviceEvent struct {
	gomatrixserverlib.SendToDeviceEvent
	ID       StreamPosition
	UserID   string
	DeviceID string
}

type PeekingDevice struct {
	UserID   string
	DeviceID string
}

type Peek struct {
	RoomID  string
	New     bool
	Deleted bool
}

// OutputReceiptEvent is an entry in the receipt output JetStream stream.
type OutputReceiptEvent struct {
	ThreadID  string         `json:"thread_id,omitempty"`
	UserID    string         `json:"user_id"`
	RoomID    string         `json:"room_id"`
	EventID   string         `json:"event_id"`
	Type      string         `json:"type"`
	Timestamp spec.Timestamp `json:"timestamp"`
}

// OutputSendToDeviceEvent is an entry in the send-to-device output JetStream stream.
// This contains the full event content, along with the user ID and device ID
// to which it is destined.
type OutputSendToDeviceEvent struct {
	UserID   string `json:"user_id"`
	DeviceID string `json:"device_id"`
	gomatrixserverlib.SendToDeviceEvent
}

type IgnoredUsers struct {
	List map[string]any `json:"ignored_users"`
}

type RelationEntry struct {
	Position StreamPosition
	EventID  string
}

// TopologicalRelation identifies a child event and its position in room topology.
type TopologicalRelation struct {
	EventID  string
	Position TopologyToken
}

// MaxStickyEventsInSync is how many sticky events one sync response carries
// at most, as suggested by MSC4354. Newly joined rooms are exempt.
const MaxStickyEventsInSync = 100

// StickyEvent is an MSC4354 sticky event in the sticky events stream.
type StickyEvent struct {
	// Position is the event's position in the sticky events stream.
	Position StreamPosition
	RoomID   string
	EventID  string
	// Sender is the user ID of the sender.
	Sender string
	// ExpiresAt is when the event stops being sticky.
	ExpiresAt spec.Timestamp
}

// TTL reports how long the event remains sticky after now, or zero once it
// has expired.
func (e StickyEvent) TTL(now time.Time) time.Duration {
	return max(e.ExpiresAt.Time().Sub(now), 0)
}

// ThreadRelation identifies a thread reply and its position in room topology.
type ThreadRelation struct {
	RootEventID string
	EventID     string
	Position    TopologyToken
}
