// Copyright 2025 Patrick Schratz
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.
package input

import (
	"fmt"
	"testing"

	"codefloe.com/pat-s/zendrite/roomserver/types"
)

func memberEntry(stateKey types.EventStateKeyNID, eventNID types.EventNID) types.StateEntry {
	return types.StateEntry{
		StateKeyTuple: types.StateKeyTuple{EventTypeNID: types.MRoomMemberNID, EventStateKeyNID: stateKey},
		EventNID:      eventNID,
	}
}

func nonMemberEntry(typeNID types.EventTypeNID, eventNID types.EventNID) types.StateEntry {
	return types.StateEntry{
		StateKeyTuple: types.StateKeyTuple{EventTypeNID: typeNID, EventStateKeyNID: 1},
		EventNID:      eventNID,
	}
}

func memberNIDForKey(entries []types.StateEntry, stateKey types.EventStateKeyNID) types.EventNID {
	for _, e := range entries {
		if e.EventTypeNID == types.MRoomMemberNID && e.EventStateKeyNID == stateKey {
			return e.EventNID
		}
	}
	return 0
}

func TestSameEventIDs(t *testing.T) {
	tests := []struct {
		name string
		a, b []string
		want bool
	}{
		{name: "same frontier", a: []string{"$a", "$b"}, b: []string{"$a", "$b"}, want: true},
		{name: "order does not matter", a: []string{"$a", "$b"}, b: []string{"$b", "$a"}, want: true},
		{name: "new event", a: []string{"$a"}, b: []string{"$a", "$b"}, want: false},
		{name: "different event", a: []string{"$a"}, b: []string{"$b"}, want: false},
		{name: "duplicate differs", a: []string{"$a", "$a"}, b: []string{"$a", "$b"}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameEventIDs(tc.a, tc.b); got != tc.want {
				t.Fatalf("sameEventIDs(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

const (
	localKey  types.EventStateKeyNID = 65536
	remoteKey types.EventStateKeyNID = 170655
)

func TestReconcileResyncMembers(t *testing.T) {
	t.Run("local user invite is overridden by our join", func(t *testing.T) {
		// Remote /state predates our join: it carries our invite (NID 10).
		// Our old state has our actual join (NID 20).
		remote := []types.StateEntry{
			nonMemberEntry(1, 1),       // create
			memberEntry(localKey, 10),  // our pre-join invite (stale)
			memberEntry(remoteKey, 30), // remote creator join
		}
		old := []types.StateEntry{
			memberEntry(localKey, 20),  // our join
			memberEntry(remoteKey, 30), // remote creator join (same)
		}
		localNIDs := map[types.EventNID]bool{20: true}

		merged, kept := reconcileResyncMembers(remote, old, localNIDs)
		if got := memberNIDForKey(merged, localKey); got != 20 {
			t.Fatalf("local member should be our join (20), got %d", got)
		}
		if got := memberNIDForKey(merged, remoteKey); got != 30 {
			t.Fatalf("remote member should be unchanged (30), got %d", got)
		}
		if kept != 1 {
			t.Fatalf("expected 1 kept local member, got %d", kept)
		}
	})

	t.Run("non-local overlap is not overridden", func(t *testing.T) {
		remote := []types.StateEntry{memberEntry(remoteKey, 30)}
		old := []types.StateEntry{memberEntry(remoteKey, 40)}
		// 40 is not flagged local, so the remote state must win.
		merged, kept := reconcileResyncMembers(remote, old, map[types.EventNID]bool{})
		if got := memberNIDForKey(merged, remoteKey); got != 30 {
			t.Fatalf("remote member should keep remote state (30), got %d", got)
		}
		if kept != 0 {
			t.Fatalf("expected 0 kept, got %d", kept)
		}
	})

	t.Run("member absent from remote state is preserved", func(t *testing.T) {
		remote := []types.StateEntry{nonMemberEntry(1, 1)}
		old := []types.StateEntry{memberEntry(localKey, 20)}
		merged, kept := reconcileResyncMembers(remote, old, map[types.EventNID]bool{})
		if got := memberNIDForKey(merged, localKey); got != 20 {
			t.Fatalf("absent member should be preserved (20), got %d", got)
		}
		if kept != 1 {
			t.Fatalf("expected 1 kept, got %d", kept)
		}
	})
}

func TestOverlappingOldMembers(t *testing.T) {
	remote := []types.StateEntry{
		memberEntry(localKey, 10),
		memberEntry(remoteKey, 30),
	}
	old := []types.StateEntry{
		memberEntry(localKey, 20),  // differs from remote (10) -> overlap
		memberEntry(remoteKey, 30), // same as remote -> not an overlap
		nonMemberEntry(1, 1),       // non-member -> ignored
	}
	overlap := overlappingOldMembers(remote, old)
	if len(overlap) != 1 {
		t.Fatalf("expected 1 overlapping member, got %d", len(overlap))
	}
	if overlap[0].EventStateKeyNID != localKey || overlap[0].EventNID != 20 {
		t.Fatalf("unexpected overlap entry: %+v", overlap[0])
	}
}

func TestResyncStateIncomplete(t *testing.T) {
	cases := []struct {
		name           string
		requestedIDs   []string
		loaded         int
		wantDistinct   int
		wantIncomplete bool
	}{
		{
			name:           "all requested events loaded",
			requestedIDs:   []string{"$a", "$b", "$c"},
			loaded:         3,
			wantDistinct:   3,
			wantIncomplete: false,
		},
		{
			name:           "shortfall is incomplete",
			requestedIDs:   []string{"$a", "$b", "$c"},
			loaded:         2,
			wantDistinct:   3,
			wantIncomplete: true,
		},
		{
			name:           "catastrophic shortfall (issue #247: 35 of ~1.2k)",
			requestedIDs:   makeIDs(1200),
			loaded:         35,
			wantDistinct:   1200,
			wantIncomplete: true,
		},
		{
			name:           "zero loaded with requested is incomplete",
			requestedIDs:   []string{"$a"},
			loaded:         0,
			wantDistinct:   1,
			wantIncomplete: true,
		},
		{
			name: "duplicate requested IDs are deduplicated, not a shortfall",
			// /state_ids repeats an ID; loaded matches the distinct count.
			requestedIDs:   []string{"$a", "$b", "$a"},
			loaded:         2,
			wantDistinct:   2,
			wantIncomplete: false,
		},
		{
			name:           "nothing requested is a genuine no-op",
			requestedIDs:   nil,
			loaded:         0,
			wantDistinct:   0,
			wantIncomplete: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			distinct, incomplete := resyncStateIncomplete(tc.requestedIDs, tc.loaded)
			if distinct != tc.wantDistinct {
				t.Fatalf("distinct = %d, want %d", distinct, tc.wantDistinct)
			}
			if incomplete != tc.wantIncomplete {
				t.Fatalf("incomplete = %v, want %v", incomplete, tc.wantIncomplete)
			}
		})
	}
}

func TestWindowEventsDerivedFromJoinRequiresEveryPrevBranch(t *testing.T) {
	order := []windowEvent{
		{id: "joined", prevIDs: []string{"join"}},
		{id: "separate", prevIDs: []string{"before-join"}},
		{id: "merged", prevIDs: []string{"joined", "separate"}},
	}

	derived := windowEventsDerivedFromJoin(order, "join")
	if !derived["joined"] {
		t.Fatal("event directly descending from the join should be derived")
	}
	if derived["separate"] {
		t.Fatal("event with a known but unrelated prev branch must be uncovered")
	}
	if derived["merged"] {
		t.Fatal("event with one unrelated prev branch must be uncovered")
	}
}

func TestWindowEventsSkipPropagatesThroughDescendants(t *testing.T) {
	order := []windowEvent{
		{id: "a", prevIDs: []string{"join"}},
		{id: "b", prevIDs: []string{"a"}},
		{id: "c", prevIDs: []string{"b"}},
		{id: "unrelated", prevIDs: []string{"join"}},
	}

	// The event "a" was kept because its own prev state was unknown.
	skipped := map[string]bool{"a": true}
	for _, ev := range order {
		if windowEventHasSkippedPrev(ev, skipped) {
			skipped[ev.id] = true
		}
	}
	if !skipped["b"] || !skipped["c"] {
		t.Fatalf("descendants of a skipped event must be skipped: %v", skipped)
	}
	if skipped["unrelated"] {
		t.Fatal("an event off the skipped branch must still be recomputed")
	}
}

func makeIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("$event%d", i)
	}
	return ids
}

// Only keys the extremity lacks are filled in. A key it already has keeps its
// own event, since that can be newer than the resync state.
func TestMissingStateEntries(t *testing.T) {
	have := []types.StateEntry{
		nonMemberEntry(types.MRoomCreateNID, 1),
		memberEntry(localKey, 10), // newer than the resync's entry for this key
	}
	resync := []types.StateEntry{
		nonMemberEntry(types.MRoomCreateNID, 1),
		memberEntry(localKey, 5),
		memberEntry(remoteKey, 20),
	}
	missing := missingStateEntries(have, resync)
	if len(missing) != 1 || missing[0] != memberEntry(remoteKey, 20) {
		t.Fatalf("expected only the remote member to be filled in, got %v", missing)
	}
	if got := missingStateEntries(resync, resync); len(got) != 0 {
		t.Fatalf("expected nothing missing from complete state, got %v", got)
	}
}
