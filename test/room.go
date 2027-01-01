// Copyright 2024 New Vector Ltd.
// Copyright 2022 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package test

import (
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
)

type Preset int

var (
	PresetNone               Preset = 0
	PresetPrivateChat        Preset = 1
	PresetPublicChat         Preset = 2
	PresetTrustedPrivateChat Preset = 3

	roomIDCounter = int64(0)
)

func UserIDForSender(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

type Room struct {
	ID            string
	Version       gomatrixserverlib.RoomVersion
	preset        Preset
	guestCanJoin  bool
	noPowerLevels bool
	noVisibility  bool
	roomType      string
	visibility    gomatrixserverlib.HistoryVisibility
	creator       *User

	authEvents   *gomatrixserverlib.AuthEvents
	currentState map[string]*rstypes.HeaderedEvent
	events       []*rstypes.HeaderedEvent
}

// Create a new test room. Automatically creates the initial create events.
func NewRoom(t *testing.T, creator *User, modifiers ...RoomModifier) *Room {
	t.Helper()
	counter := atomic.AddInt64(&roomIDCounter, 1)
	if creator.srvName == "" {
		t.Fatalf("NewRoom: creator doesn't belong to a server: %+v", *creator)
	}
	authEvents, _ := gomatrixserverlib.NewAuthEvents(nil)
	r := &Room{
		ID:           fmt.Sprintf("!%d:%s", counter, creator.srvName),
		creator:      creator,
		authEvents:   authEvents,
		preset:       PresetPublicChat,
		Version:      gomatrixserverlib.RoomVersionV9,
		currentState: make(map[string]*rstypes.HeaderedEvent),
		visibility:   gomatrixserverlib.HistoryVisibilityShared,
	}
	for _, m := range modifiers {
		m(t, r)
	}
	// Domainless room IDs (v12+) are derived from the create event ID,
	// so the create event must be built with an empty room ID.
	if gomatrixserverlib.MustGetRoomVersion(r.Version).DomainlessRoomIDs() {
		r.ID = ""
	}
	r.insertCreateEvents(t)
	return r
}

func (r *Room) MustGetAuthEventRefsForEvent(t *testing.T, needed gomatrixserverlib.StateNeeded) []string {
	t.Helper()
	a, err := needed.AuthEventReferences(r.authEvents)
	if err != nil {
		t.Fatalf("MustGetAuthEvents: %v", err)
	}
	return a
}

func (r *Room) ForwardExtremities() []string {
	if len(r.events) == 0 {
		return nil
	}
	return []string{
		r.events[len(r.events)-1].EventID(),
	}
}

func (r *Room) insertCreateEvents(t *testing.T) {
	t.Helper()
	var joinRule gomatrixserverlib.JoinRuleContent
	var hisVis gomatrixserverlib.HistoryVisibilityContent
	verImpl := gomatrixserverlib.MustGetRoomVersion(r.Version)
	plContent := eventutil.InitialPowerLevelsContent(verImpl, r.creator.ID)
	switch r.preset {
	case PresetTrustedPrivateChat:
		fallthrough
	case PresetPrivateChat:
		joinRule.JoinRule = "invite"
		hisVis.HistoryVisibility = gomatrixserverlib.HistoryVisibilityShared
	case PresetPublicChat:
		joinRule.JoinRule = "public"
		hisVis.HistoryVisibility = gomatrixserverlib.HistoryVisibilityShared
	}

	if r.visibility != "" {
		hisVis.HistoryVisibility = r.visibility
	}

	createContent := map[string]any{
		"room_version": r.Version,
	}
	// v11+ removed the creator field from create event content
	// (the sender is the implicit creator).
	if !verImpl.PrivilegedCreators() {
		createContent["creator"] = r.creator.ID
	}
	if r.roomType != "" {
		createContent["type"] = r.roomType
	}
	createEv := r.CreateAndInsert(t, r.creator, spec.MRoomCreate, createContent, WithStateKey(""))
	// For domainless room IDs (v12+), derive the room ID from the create event.
	if verImpl.DomainlessRoomIDs() {
		r.ID = createEv.RoomID().String()
	}
	r.CreateAndInsert(t, r.creator, spec.MRoomMember, map[string]any{
		"membership": "join",
	}, WithStateKey(r.creator.ID))
	if !r.noPowerLevels {
		r.CreateAndInsert(t, r.creator, spec.MRoomPowerLevels, plContent, WithStateKey(""))
	}
	r.CreateAndInsert(t, r.creator, spec.MRoomJoinRules, joinRule, WithStateKey(""))
	if !r.noVisibility {
		r.CreateAndInsert(t, r.creator, spec.MRoomHistoryVisibility, hisVis, WithStateKey(""))
	}
	if r.guestCanJoin {
		r.CreateAndInsert(t, r.creator, spec.MRoomGuestAccess, map[string]string{
			"guest_access": "can_join",
		}, WithStateKey(""))
	}
}

// Create an event in this room but do not insert it. Does not modify the room in any way (depth, fwd extremities, etc) so is thread-safe.
func (r *Room) CreateEvent(t *testing.T, creator *User, eventType string, content any, mods ...eventModifier) *rstypes.HeaderedEvent {
	t.Helper()
	depth := 1 + len(r.events) // depth starts at 1

	// possible event modifiers (optional fields)
	mod := &eventMods{}
	for _, m := range mods {
		m(mod)
	}

	if mod.privKey == nil {
		mod.privKey = creator.privKey
	}
	if mod.keyID == "" {
		mod.keyID = creator.keyID
	}
	if mod.originServerTS.IsZero() {
		mod.originServerTS = time.Now()
	}
	if mod.origin == "" {
		mod.origin = creator.srvName
	}

	var unsigned spec.RawJSON
	var err error
	if mod.unsigned != nil {
		unsigned, err = json.Marshal(mod.unsigned)
		if err != nil {
			t.Fatalf("CreateEvent[%s]: failed to marshal unsigned field: %s", eventType, err)
		}
	}

	eventDepth := int64(depth)
	if mod.depth != nil {
		eventDepth = *mod.depth
	}
	builder := gomatrixserverlib.MustGetRoomVersion(r.Version).NewEventBuilderFromProtoEvent(&gomatrixserverlib.ProtoEvent{
		SenderID: creator.ID,
		RoomID:   r.ID,
		Type:     eventType,
		StateKey: mod.stateKey,
		Depth:    eventDepth,
		Unsigned: unsigned,
		Redacts:  mod.redacts,

		UnstableSticky: mod.sticky,
	})
	err = builder.SetContent(content)
	if err != nil {
		t.Fatalf("CreateEvent[%s]: failed to SetContent: %s", eventType, err)
	}
	if depth > 1 {
		builder.PrevEvents = []string{r.events[len(r.events)-1].EventID()}
	}
	if len(mod.prevEvents) > 0 {
		builder.PrevEvents = mod.prevEvents
	}

	err = builder.AddAuthEvents(r.authEvents)
	if err != nil {
		t.Fatalf("CreateEvent[%s]: failed to AuthEventReferences: %s", eventType, err)
	}

	if len(mod.authEvents) > 0 {
		builder.AuthEvents = mod.authEvents
	}

	ev, err := builder.Build(
		mod.originServerTS, mod.origin, mod.keyID,
		mod.privKey,
	)
	if err != nil {
		t.Fatalf("CreateEvent[%s]: failed to build event: %s", eventType, err)
	}
	if err = gomatrixserverlib.Allowed(ev, r.authEvents, UserIDForSender); err != nil {
		t.Fatalf("CreateEvent[%s]: failed to verify event was allowed: %s", eventType, err)
	}
	headeredEvent := &rstypes.HeaderedEvent{PDU: ev}
	headeredEvent.Visibility = r.visibility
	headeredEvent.StateKeyResolved = ev.StateKey()
	materialiseEventID(headeredEvent)
	return headeredEvent
}

// materialiseEventID forces the lazily generated event ID to be computed.
//
// PDU.EventID() memoises the ID into the event on first call, which is an
// unsynchronised read-then-write. Tests routinely build a room once and then
// share its events across the parallel subtests of WithAllDatabases, so leaving
// that first call to the subtests makes them race. Doing it while the event is
// still owned by a single goroutine leaves the subtests with reads only.
func materialiseEventID(he *rstypes.HeaderedEvent) {
	_ = he.EventID()
}

// Add a new event to this room DAG. Not thread-safe.
func (r *Room) InsertEvent(t *testing.T, he *rstypes.HeaderedEvent) {
	t.Helper()
	// Events built outside CreateEvent reach us with the ID still unset.
	materialiseEventID(he)
	// Add the event to the list of auth/state events
	r.events = append(r.events, he)
	if he.StateKey() != nil {
		err := r.authEvents.AddEvent(he.PDU)
		if err != nil {
			t.Fatalf("InsertEvent: failed to add event to auth events: %s", err)
		}
		r.currentState[he.Type()+" "+*he.StateKey()] = he
	}
}

func (r *Room) Events() []*rstypes.HeaderedEvent {
	return r.events
}

func (r *Room) CurrentState() []*rstypes.HeaderedEvent {
	events := make([]*rstypes.HeaderedEvent, len(r.currentState))
	i := 0
	for _, e := range r.currentState {
		events[i] = e
		i++
	}
	return events
}

func (r *Room) CreateAndInsert(t *testing.T, creator *User, eventType string, content any, mods ...eventModifier) *rstypes.HeaderedEvent {
	t.Helper()
	he := r.CreateEvent(t, creator, eventType, content, mods...)
	r.InsertEvent(t, he)
	return he
}

// All room modifiers are below.

type RoomModifier func(t *testing.T, r *Room)

func RoomPreset(p Preset) RoomModifier {
	return func(t *testing.T, r *Room) {
		switch p {
		case PresetPrivateChat:
			fallthrough
		case PresetPublicChat:
			fallthrough
		case PresetTrustedPrivateChat:
			fallthrough
		case PresetNone:
			r.preset = p
		default:
			t.Errorf("invalid RoomPreset: %v", p)
		}
	}
}

func RoomHistoryVisibility(vis gomatrixserverlib.HistoryVisibility) RoomModifier {
	return func(t *testing.T, r *Room) {
		r.visibility = vis
	}
}

func RoomVersion(ver gomatrixserverlib.RoomVersion) RoomModifier {
	return func(t *testing.T, r *Room) {
		r.Version = ver
	}
}

// RoomType sets the room's type in its create event, such as m.space.
func RoomType(roomType string) RoomModifier {
	return func(t *testing.T, r *Room) {
		r.roomType = roomType
	}
}

func GuestsCanJoin(canJoin bool) RoomModifier {
	return func(t *testing.T, r *Room) {
		r.guestCanJoin = canJoin
	}
}

// WithoutPowerLevels suppresses the initial m.room.power_levels event during
// room construction. Used to simulate the spec-allowed but rare state of a
// v1-v11 room whose creator has implicit power 100 because no PL event exists.
func WithoutPowerLevels() RoomModifier {
	return func(t *testing.T, r *Room) {
		r.noPowerLevels = true
	}
}

// WithoutHistoryVisibility suppresses the initial m.room.history_visibility
// event during room construction. Such a room uses the default visibility.
func WithoutHistoryVisibility() RoomModifier {
	return func(t *testing.T, r *Room) {
		r.noVisibility = true
	}
}
