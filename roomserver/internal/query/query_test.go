// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package query

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

// used to implement RoomserverInternalAPIEventDB to test getAuthChain.
type getEventDB struct {
	eventMap map[string]gomatrixserverlib.PDU
}

func createEventDB() *getEventDB {
	return &getEventDB{
		eventMap: make(map[string]gomatrixserverlib.PDU),
	}
}

// Adds a fake event to the storage with given auth events.
func (db *getEventDB) addFakeEvent(eventID string, authIDs []string) error {
	authEvents := make([]any, 0, len(authIDs))
	for _, authID := range authIDs {
		authEvents = append(authEvents, []any{authID, struct{}{}})
	}
	builder := map[string]any{
		"event_id":    eventID,
		"room_id":     "!room:a",
		"auth_events": authEvents,
	}

	eventJSON, err := json.Marshal(&builder)
	if err != nil {
		return err
	}

	event, err := gomatrixserverlib.MustGetRoomVersion(gomatrixserverlib.RoomVersionV1).NewEventFromTrustedJSON(
		eventJSON, false,
	)
	if err != nil {
		return err
	}

	db.eventMap[eventID] = event

	return nil
}

// Adds multiple events at once, each entry in the map is an eventID and set of
// auth events that are converted to an event and added.
func (db *getEventDB) addFakeEvents(graph map[string][]string) error {
	for eventID, authIDs := range graph {
		err := db.addFakeEvent(eventID, authIDs)
		if err != nil {
			return err
		}
	}

	return nil
}

// EventsFromIDs implements RoomserverInternalAPIEventDB.
func (db *getEventDB) EventsFromIDs(ctx context.Context, roomInfo *types.RoomInfo, eventIDs []string) (res []types.Event, err error) {
	for _, evID := range eventIDs {
		res = append(res, types.Event{
			EventNID: 0,
			PDU:      db.eventMap[evID],
		})
	}

	return
}

func TestGetAuthChainSingle(t *testing.T) {
	db := createEventDB()

	err := db.addFakeEvents(map[string][]string{
		"a": {},
		"b": {"a"},
		"c": {"a", "b"},
		"d": {"b", "c"},
		"e": {"a", "d"},
	})
	if err != nil {
		t.Fatalf("Failed to add events to db: %v", err)
	}

	result, err := GetAuthChain(context.TODO(), db.EventsFromIDs, nil, []string{"e"})
	if err != nil {
		t.Fatalf("getAuthChain failed: %v", err)
	}

	var returnedIDs []string
	for _, event := range result {
		returnedIDs = append(returnedIDs, event.EventID())
	}

	expectedIDs := []string{"a", "b", "c", "d", "e"}

	if !test.UnsortedStringSliceEqual(expectedIDs, returnedIDs) {
		t.Fatalf("returnedIDs got '%v', expected '%v'", returnedIDs, expectedIDs)
	}
}

func TestGetAuthChainMultiple(t *testing.T) {
	db := createEventDB()

	err := db.addFakeEvents(map[string][]string{
		"a": {},
		"b": {"a"},
		"c": {"a", "b"},
		"d": {"b", "c"},
		"e": {"a", "d"},
		"f": {"a", "b", "c"},
	})
	if err != nil {
		t.Fatalf("Failed to add events to db: %v", err)
	}

	result, err := GetAuthChain(context.TODO(), db.EventsFromIDs, nil, []string{"e", "f"})
	if err != nil {
		t.Fatalf("getAuthChain failed: %v", err)
	}

	var returnedIDs []string
	for _, event := range result {
		returnedIDs = append(returnedIDs, event.EventID())
	}

	expectedIDs := []string{"a", "b", "c", "d", "e", "f"}

	if !test.UnsortedStringSliceEqual(expectedIDs, returnedIDs) {
		t.Fatalf("returnedIDs got '%v', expected '%v'", returnedIDs, expectedIDs)
	}
}

func TestMissingEventsResponseWithUnloadedFilterEvents(t *testing.T) {
	db := createEventDB()
	if err := db.addFakeEvent("loaded", nil); err != nil {
		t.Fatalf("failed to create event: %v", err)
	}

	events := missingEventsResponse(
		[]gomatrixserverlib.PDU{db.eventMap["loaded"]},
		map[string]bool{
			"unloaded-1": true,
			"unloaded-2": true,
		},
		nil,
	)

	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	if events[0].EventID() != "loaded" {
		t.Fatalf("got event %q, want %q", events[0].EventID(), "loaded")
	}
}

func TestMediaURIReferenceMatcher(t *testing.T) {
	matcher := newMediaURIReferenceMatcher("mxc://example.org/media-id")
	tests := []struct {
		name string
		json string
		want bool
	}{
		{name: "nested exact reference", json: `{"content":{"url":"mxc://example.org/media-id"}}`, want: true},
		{name: "escaped slashes", json: `{"content":{"url":"mxc:\/\/example.org\/media-id"}}`, want: true},
		{name: "mixed escaped and literal slashes", json: `{"content":{"url":"mxc:\//example.org/media-id"}}`, want: true},
		{name: "Unicode escapes", json: `{"content":{"url":"\u006dxc:\u002f\u002Fexample.org/media-\u0069d"}}`, want: true},
		{name: "mixed Unicode and slash escapes", json: `{"content":{"url":["mxc:\/\u002fexample.org/media-id"]}}`, want: true},
		{name: "different URI", json: `{"content":{"url":"mxc://example.org/other"}}`},
		{name: "ordinary escapes in unrelated text", json: `{"content":{"body":"first line\n\"second line\""}}`},
		{name: "substring is not an exact reference", json: `{"content":{"url":"mxc://example.org/media-id-extra"}}`},
		{name: "escaped substring is not an exact reference", json: `{"content":{"url":"\u006dxc://example.org/media-id-extra"}}`},
		{name: "URI in key only", json: `{"content":{"mxc://example.org/media-id":true}}`},
		{name: "escaped URI in key only", json: `{"content":{"mxc:\/\u002fexample.org/media-id":true}}`},
		{name: "invalid JSON", json: `mxc://example.org/media-id`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := matcher.references([]byte(tt.json)); got != tt.want {
				t.Fatalf("references() = %v, want %v", got, tt.want)
			}
		})
	}
	// Preserve exact matching even when the target contains a character that
	// ordinarily would not be part of an MXC URI.
	matcherWithQuote := newMediaURIReferenceMatcher(`mxc://example.org/media"id`)
	if !matcherWithQuote.references([]byte(`{"content":{"url":"mxc://example.org/media\"id"}}`)) {
		t.Fatal("reference with escaped quote was skipped")
	}
}

func mustCreateDatabase(t *testing.T, dbType test.DBType) (storage.Database, func()) {
	conStr, close := test.PrepareDBConnectionString(t, dbType)
	caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
	cm := sqlutil.NewConnectionManager(nil, config.DatabaseOptions{})
	db, err := storage.Open(context.Background(), cm, &config.DatabaseOptions{ConnectionString: config.DataSource(conStr)}, caches)
	if err != nil {
		t.Fatalf("failed to create Database: %v", err)
	}
	return db, close
}

func TestCurrentEventIsNil(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateDatabase(t, dbType)
		defer close()
		querier := Queryer{
			DB: db,
		}

		roomID, _ := spec.NewRoomID("!room:server")
		event, _ := querier.CurrentStateEvent(context.Background(), *roomID, spec.MRoomMember, "@user:server")
		if event != nil {
			t.Fatal("Event should equal nil, most likely this is failing because the interface type is not nil, but the value is.")
		}
	})
}

// A join to a room this server has never seen must not look like a failed invite
// lookup, or every partial-state join would fall back to full state.
func TestInvitePendingUnknownRoom(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateDatabase(t, dbType)
		defer close()
		querier := Queryer{DB: db}

		roomID, _ := spec.NewRoomID("!unknown:server")
		pending, err := querier.InvitePending(context.Background(), *roomID, "@user:server")
		if err != nil {
			t.Fatalf("an unknown room is not a lookup error, got %v", err)
		}
		if pending {
			t.Fatal("an unknown room cannot have a pending invite")
		}
	})
}
