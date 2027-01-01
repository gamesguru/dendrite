// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

// Package api provides the types that are used to communicate with the roomserver.
package api

import (
	"fmt"
	"strings"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/roomserver/types"
)

// InputWasRejected marks the error returned when the roomserver refused an
// event because it failed the auth checks, so that callers can map it to 403
// instead of 500ing. The auth reason, when known, follows as ": <reason>".
const InputWasRejected = "InputWasRejected"

// IsInputRejected reports whether err signals that the roomserver rejected an
// event because it failed the auth checks, as opposed to a transient failure.
func IsInputRejected(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return msg == InputWasRejected || strings.HasPrefix(msg, InputWasRejected+": ")
}

// InputRejectionReason returns the auth reason behind a rejection with the
// InputWasRejected marker stripped, so that it can be shown to the client.
// For any other error it returns the error's own message.
func InputRejectionReason(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if reason, ok := strings.CutPrefix(msg, InputWasRejected+": "); ok {
		return reason
	}
	if msg == InputWasRejected {
		return "the event was rejected"
	}
	return msg
}

type Kind int

const (
	// KindOutlier event fall outside the contiguous event graph.
	// We do not have the state for these events.
	// These events are state events used to authenticate other events.
	// They can become part of the contiguous event graph via backfill.
	KindOutlier Kind = iota + 1
	// KindNew event extend the contiguous graph going forwards.
	// They usually don't need state, but may include state if the
	// there was a new event that references an event that we don't
	// have a copy of. New events will influence the fwd extremities
	// of the room and output events will be generated as a result.
	KindNew
	// KindOld event extend the graph backwards, or fill gaps in
	// history. They may or may not include state. They will not be
	// considered for forward extremities, and output events will NOT
	// be generated for them.
	KindOld
	// KindDownloadedState queues an output-only state repair in room order.
	KindDownloadedState
)

func (k Kind) String() string {
	switch k {
	case KindOutlier:
		return "KindOutlier"
	case KindNew:
		return "KindNew"
	case KindDownloadedState:
		return "KindDownloadedState"
	case KindOld:
		return "KindOld"
	default:
		return "(unknown)"
	}
}

// DoNotSendToOtherServers tells us not to send the event to other matrix
// servers.
const DoNotSendToOtherServers = ""

// DownloadedState identifies the state returned for one federation lookup.
type DownloadedState struct {
	Anchor   string
	EventIDs []string `json:"EventIDs,omitempty"`
	// Half-open runs in DownloadedEventIDs, in the order returned by the peer.
	Ranges [][2]int `json:"ranges,omitempty"`
}

// SetDownloadedState interns event IDs across anchors. Adjacent references
// coalesce so identical responses need just one range per anchor.
func (e *InputRoomEvent) SetDownloadedState(responses []DownloadedState) {
	const minResponsesToIntern = 2

	e.DownloadedEventIDs = nil
	e.DownloadedState = responses
	if len(responses) < minResponsesToIntern {
		return
	}
	indices := make(map[string]int)
	e.DownloadedState = make([]DownloadedState, len(responses))
	for i, response := range responses {
		out := &e.DownloadedState[i]
		out.Anchor = response.Anchor
		for _, id := range response.EventIDs {
			index, ok := indices[id]
			if !ok {
				index = len(e.DownloadedEventIDs)
				indices[id] = index
				e.DownloadedEventIDs = append(e.DownloadedEventIDs, id)
			}
			if n := len(out.Ranges); n > 0 && out.Ranges[n-1][1] == index {
				out.Ranges[n-1][1]++
			} else {
				out.Ranges = append(out.Ranges, [2]int{index, index + 1})
			}
		}
	}
}

// ExpandDownloadedState also accepts queued inputs with inline event IDs.
func (e *InputRoomEvent) ExpandDownloadedState() error {
	for i := range e.DownloadedState {
		response := &e.DownloadedState[i]
		for _, span := range response.Ranges {
			if span[0] < 0 || span[1] <= span[0] || span[1] > len(e.DownloadedEventIDs) {
				return fmt.Errorf("invalid downloaded state range for %s", response.Anchor)
			}
			response.EventIDs = append(response.EventIDs, e.DownloadedEventIDs[span[0]:span[1]]...)
		}
		response.Ranges = nil
	}
	return nil
}

// InputRoomEvent is a matrix room event to add to the room server database.
// TODO: Implement UnmarshalJSON/MarshalJSON in a way that does something sensible with the event JSON.
type InputRoomEvent struct {
	// Whether this event is new, backfilled or an outlier.
	// This controls how the event is processed.
	Kind               Kind              `json:"kind"`
	DownloadedState    []DownloadedState `json:"downloaded_state,omitempty"`
	DownloadedEventIDs []string          `json:"downloaded_event_ids,omitempty"`
	// The event JSON for the event to add.
	Event *types.HeaderedEvent `json:"event"`
	// Which server told us about this event.
	Origin spec.ServerName `json:"origin"`
	// Whether the state is supplied as a list of event IDs or whether it
	// should be derived from the state at the previous events.
	HasState bool `json:"has_state"`
	// Optional list of state event IDs forming the state before this event.
	// These state events must have already been persisted.
	// These are only used if HasState is true.
	// The list can be empty, for example when storing the first event in a room.
	StateEventIDs []string `json:"state_event_ids"`
	// The server name to use to push this event to other servers.
	// Or empty if this event shouldn't be pushed to other servers.
	SendAsServer string `json:"send_as_server"`
	// The transaction ID of the send request if sent by a local user and one
	// was specified
	TransactionID *TransactionID `json:"transaction_id"`
	// SkipMissingEvents, if true, will skip the missing event backfill process
	// for this event. This is used for local user leave events where we don't
	// want to block on federation to process missing events.
	SkipMissingEvents bool `json:"skip_missing_events,omitempty"`
	// SkipEventAuth, if true, will skip the auth and soft-fail checks for this
	// event. This is used by admin endpoints (e.g. downloadState) that need to
	// inject events into rooms where the sender may lack the necessary power level.
	SkipEventAuth bool `json:"skip_event_auth,omitempty"`
	// GapFill marks a KindOld event fetched while filling a DAG gap. It is
	// informational; sync timeline visibility is determined from the event's
	// prospective topological position and the room's live boundary, not from
	// the path by which the event arrived.
	GapFill bool `json:"gap_fill,omitempty"`
}

// TransactionID contains the transaction ID sent by a client when sending an
// event, along with the ID of the client session.
type TransactionID struct {
	SessionID     int64  `json:"session_id"`
	TransactionID string `json:"id"`
}

// DelayedEventSessionID is the session ID of the transactions that send
// MSC4140 delayed events, whose transaction ID is the delay ID. A resend after
// a crash is then recognized as the same transaction. No device has a
// negative session ID, so the delay ID is never reported as a transaction
// ID; the sync API reports it to the sender as the event's delay ID instead.
const DelayedEventSessionID int64 = -4140

// InputRoomEventsRequest is a request to InputRoomEvents.
type InputRoomEventsRequest struct {
	InputRoomEvents []InputRoomEvent `json:"input_room_events"`
	Asynchronous    bool             `json:"async"`
	VirtualHost     spec.ServerName  `json:"virtual_host"`
}

// InputRoomEventsResponse is a response to InputRoomEvents.
type InputRoomEventsResponse struct {
	ErrMsg     string // set if there was any error
	NotAllowed bool   // true if an event in the input was not allowed.
	// DuplicateOf maps the ID of an input event that retried a client
	// transaction to the event the transaction already produced. The input
	// event was not stored.
	DuplicateOf map[string]string
}

func (r *InputRoomEventsResponse) Err() error {
	if r.ErrMsg == "" {
		return nil
	}
	if r.NotAllowed {
		return &gomatrixserverlib.NotAllowed{
			Message: r.ErrMsg,
		}
	}
	return fmt.Errorf("%s", r.ErrMsg)
}
