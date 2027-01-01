package api

import (
	"crypto/ed25519"
	"encoding/json"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/roomserver/types"
)

type PerformCreateRoomRequest struct {
	InvitedUsers              []string
	RoomName                  string
	Visibility                string
	Topic                     string
	StatePreset               string
	CreationContent           json.RawMessage
	CreateEvent               json.RawMessage
	InitialState              []gomatrixserverlib.FledglingEvent
	RoomAliasName             string
	RoomVersion               gomatrixserverlib.RoomVersion
	PowerLevelContentOverride json.RawMessage
	IsDirect                  bool

	UserDisplayName string
	UserAvatarURL   string
	KeyID           gomatrixserverlib.KeyID
	PrivateKey      ed25519.PrivateKey
	EventTime       time.Time
}

type PerformJoinRequest struct {
	RoomIDOrAlias string `json:"room_id_or_alias"`
	UserID        string `json:"user_id"`
	IsGuest       bool   `json:"is_guest"`
	// LocalOnly refuses a join that would need federation: resolving a
	// remote alias, or joining a room this server is not fully in. Call
	// guests join this way.
	LocalOnly   bool              `json:"local_only,omitempty"`
	Content     map[string]any    `json:"content"`
	ServerNames []spec.ServerName `json:"server_names"`
	Unsigned    map[string]any    `json:"unsigned"`
}

// PerformKnockRequest asks to knock on a room, i.e. to request an invite.
type PerformKnockRequest struct {
	RoomIDOrAlias string
	UserID        spec.UserID
	// Content of the knock event besides the membership, e.g. the reason
	// and the user's profile.
	Content map[string]any
	// Servers to knock through when this server is not in the room.
	ServerNames []spec.ServerName
}

type PerformLeaveRequest struct {
	RoomID string
	Leaver spec.UserID
	// Reason is the optional reason for leaving, added to the leave event.
	Reason string
}

type PerformLeaveResponse struct {
	Code    int `json:"code,omitempty"`
	Message any `json:"message,omitempty"`
}

type InviteInput struct {
	RoomID     spec.RoomID
	Inviter    spec.UserID
	Invitee    spec.UserID
	Reason     string
	IsDirect   bool
	KeyID      gomatrixserverlib.KeyID
	PrivateKey ed25519.PrivateKey
	EventTime  time.Time
}

type PerformInviteRequest struct {
	InviteInput     InviteInput
	InviteRoomState []gomatrixserverlib.InviteStrippedState `json:"invite_room_state"`
	SendAsServer    string                                  `json:"send_as_server"`
	TransactionID   *TransactionID                          `json:"transaction_id"`
}

type PerformPeekRequest struct {
	RoomIDOrAlias string            `json:"room_id_or_alias"`
	UserID        string            `json:"user_id"`
	DeviceID      string            `json:"device_id"`
	ServerNames   []spec.ServerName `json:"server_names"`
}

// PerformBackfillRequest is a request to PerformBackfill.
type PerformBackfillRequest struct {
	// The room to backfill
	RoomID string `json:"room_id"`
	// A map of backwards extremity event ID to a list of its prev_event IDs.
	BackwardsExtremities map[string][]string `json:"backwards_extremities"`
	// The maximum number of events to retrieve.
	Limit int `json:"limit"`
	// The server interested in the events.
	ServerName spec.ServerName `json:"server_name"`
	// Which virtual host are we doing this for?
	VirtualHost spec.ServerName `json:"virtual_host"`
}

// limitPrevEventIDs is the maximum of eventIDs we
// return when calling PrevEventIDs.
const limitPrevEventIDs = 100

// PrevEventIDs returns the prev_event IDs of either 100 backwards extremities or
// len(r.BackwardsExtremities). Limited to 100, due to Synapse/Zendrite stopping after reaching
// this limit. (which sounds sane).
func (r *PerformBackfillRequest) PrevEventIDs() []string {
	var uniqueIDs map[string]struct{}

	// Create a unique eventID map of either 100 or len(r.BackwardsExtremities).
	// 100 since Synapse/Zendrite stops after reaching 100 events.
	if len(r.BackwardsExtremities) > limitPrevEventIDs {
		uniqueIDs = make(map[string]struct{}, limitPrevEventIDs)
	} else {
		uniqueIDs = make(map[string]struct{}, len(r.BackwardsExtremities))
	}

outerLoop:
	for _, pes := range r.BackwardsExtremities {
		for _, evID := range pes {
			uniqueIDs[evID] = struct{}{}
			// We found enough unique eventIDs.
			if len(uniqueIDs) >= limitPrevEventIDs {
				break outerLoop
			}
		}
	}

	// map -> []string
	result := make([]string, len(uniqueIDs))
	i := 0
	for evID := range uniqueIDs {
		result[i] = evID
		i++
	}

	return result
}

// BackfillUnavailableError reports that a backfill returned no events.
// Retryable is true if an attempt failed in a way that could succeed later.
// It is false when all attempted servers definitively reported that they do
// not have the requested events.
type BackfillUnavailableError struct {
	Retryable bool
	Err       error
}

// Error implements error.
func (e *BackfillUnavailableError) Error() string {
	if e.Err == nil {
		return "backfill returned no events"
	}
	return "backfill returned no events: " + e.Err.Error()
}

// Unwrap returns the underlying backfill error.
func (e *BackfillUnavailableError) Unwrap() error { return e.Err }

// PerformBackfillResponse is a response to PerformBackfill.
type PerformBackfillResponse struct {
	// Missing events, arbritrary order.
	Events []*types.HeaderedEvent `json:"events"`
	// RedactedEvents carries redacted copies of targets that may already exist
	// in the sync timeline but were not included in this backfill batch.
	RedactedEvents map[string]*types.HeaderedEvent `json:"redacted_events,omitempty"`
	// ExcludedEvents are stored events that were deliberately left out of the
	// response, for example because authorization failed. Sync must clear their
	// backward-extremity markers so the backfill cursor can move past them.
	ExcludedEvents []string `json:"excluded_events,omitempty"`
	// RetryableEvents are stored events withheld from the response because they
	// could not be verified yet, for example after a state lookup failure. Sync
	// must keep their backward-extremity markers and retry the gap later.
	RetryableEvents   []string                            `json:"retryable_events,omitempty"`
	HistoryVisibility gomatrixserverlib.HistoryVisibility `json:"history_visibility"`
}

type PerformPublishRequest struct {
	RoomID       string
	Visibility   string
	AppserviceID string
	NetworkID    string
}

type PerformInboundPeekRequest struct {
	UserID          string          `json:"user_id"`
	RoomID          string          `json:"room_id"`
	PeekID          string          `json:"peek_id"`
	ServerName      spec.ServerName `json:"server_name"`
	RenewalInterval int64           `json:"renewal_interval"`
}

type PerformInboundPeekResponse struct {
	// Does the room exist on this roomserver?
	// If the room doesn't exist this will be false and StateEvents will be empty.
	RoomExists bool `json:"room_exists"`
	// The room version of the room.
	RoomVersion gomatrixserverlib.RoomVersion `json:"room_version"`
	// The current state and auth chain events.
	// The lists will be in an arbitrary order.
	StateEvents     []*types.HeaderedEvent `json:"state_events"`
	AuthChainEvents []*types.HeaderedEvent `json:"auth_chain_events"`
	// The event at which this state was captured
	LatestEvent *types.HeaderedEvent `json:"latest_event"`
}

// PerformForgetRequest is a request to PerformForget.
type PerformForgetRequest struct {
	RoomID string `json:"room_id"`
	UserID string `json:"user_id"`
}

type PerformForgetResponse struct{}
