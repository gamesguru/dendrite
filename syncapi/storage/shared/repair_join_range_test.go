// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared_test

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type repairRangeRoomserverAPI struct {
	repairedJoinRoomserverAPI
}

func (repairRangeRoomserverAPI) QuerySenderIDForUser(_ context.Context, _ spec.RoomID, userID spec.UserID) (*spec.SenderID, error) {
	senderID := spec.SenderID(userID.String())
	return &senderID, nil
}

// A repaired join counts for a range only if the user is still joined at the
// end of it, whatever happened to the membership afterwards.
func TestRepairedJoinFollowsMembershipAtEndOfRange(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, cleanup := newSyncDB(t, dbType)
		defer cleanup()
		ctx := t.Context()
		alice, bob := test.NewUser(t), test.NewUser(t)
		write := func(ev *rstypes.HeaderedEvent) types.StreamPosition {
			t.Helper()
			ev = repairedStateEvent(ev)
			pos, err := db.WriteEvent(ctx, ev, []*rstypes.HeaderedEvent{ev}, []string{ev.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
			return pos
		}
		member := func(room *test.Room, membership string) *rstypes.HeaderedEvent {
			t.Helper()
			return room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": membership}, test.WithStateKey(bob.ID))
		}
		quiet, room := test.NewRoom(t, alice), test.NewRoom(t, alice)
		var before types.StreamPosition
		for _, ev := range append(quiet.Events(), room.Events()...) {
			before = write(ev)
		}
		before = max(before, write(member(quiet, spec.Join)))

		latest := room.Events()[len(room.Events())-1].EventID()
		member(room, spec.Join)
		var state []*rstypes.HeaderedEvent
		for _, ev := range room.CurrentState() {
			state = append(state, repairedStateEvent(ev))
		}
		repaired, err := db.RepairRoomStateWithJoins(ctx, room.ID, latest, state)
		require.NoError(t, err)
		require.Greater(t, repaired, before)
		left := write(member(room, spec.Leave))
		write(member(room, spec.Join))

		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, snapshot.Rollback()) }()
		filter := synctypes.DefaultStateFilter()
		for name, tc := range map[string]struct {
			from, to types.StreamPosition
			want     bool
		}{
			"joined at the end":      {before, repaired, true},
			"left again at the end":  {before, left, false},
			"no change in the range": {repaired, repaired, false},
		} {
			deltas, _, err := snapshot.GetStateDeltas(ctx, &userapi.Device{UserID: bob.ID, ID: "test"},
				types.Range{From: tc.from, To: tc.to}, bob.ID, &filter, repairRangeRoomserverAPI{})
			require.NoError(t, err, name)
			newlyJoined := map[string]bool{}
			for _, delta := range deltas {
				if delta.Membership == spec.Join {
					newlyJoined[delta.RoomID] = delta.NewlyJoined
				}
			}
			require.Equal(t, map[string]bool{quiet.ID: false, room.ID: tc.want}, newlyJoined, name)
		}
	})
}

// A user who left and was joined again by a repair within one range has the room
// newly joined. The leave is no longer true, so it must not be reported.
func TestRepairedRejoinWithinRange(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, cleanup := newSyncDB(t, dbType)
		defer cleanup()
		ctx := t.Context()
		alice, bob := test.NewUser(t), test.NewUser(t)
		write := func(ev *rstypes.HeaderedEvent) types.StreamPosition {
			t.Helper()
			ev = repairedStateEvent(ev)
			pos, err := db.WriteEvent(ctx, ev, []*rstypes.HeaderedEvent{ev}, []string{ev.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
			return pos
		}
		room := test.NewRoom(t, alice)
		member := func(content map[string]any) *rstypes.HeaderedEvent {
			t.Helper()
			return room.CreateAndInsert(t, bob, spec.MRoomMember, content, test.WithStateKey(bob.ID))
		}
		for _, ev := range room.Events() {
			write(ev)
		}
		joined := write(member(map[string]any{"membership": spec.Join}))
		rename := member(map[string]any{"membership": spec.Join, "displayname": "Bob"})
		require.NoError(t, rename.SetUnsignedField("prev_content", map[string]any{"membership": spec.Join}))
		renamed := write(rename)
		leave := member(map[string]any{"membership": spec.Leave})
		left := write(leave)
		member(map[string]any{"membership": spec.Join})
		var state []*rstypes.HeaderedEvent
		for _, ev := range room.CurrentState() {
			state = append(state, repairedStateEvent(ev))
		}
		repaired, err := db.RepairRoomStateWithJoins(ctx, room.ID, leave.EventID(), state)
		require.NoError(t, err)
		require.Greater(t, repaired, left)

		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, snapshot.Rollback()) }()
		filter := synctypes.DefaultStateFilter()
		for name, tc := range map[string]struct {
			from, to types.StreamPosition
			want     bool
		}{
			"left and rejoined":    {renamed, repaired, true},
			"rejoined":             {left, repaired, true},
			"renamed while joined": {joined, renamed, false},
		} {
			deltas, _, err := snapshot.GetStateDeltas(ctx, &userapi.Device{UserID: bob.ID, ID: "test"},
				types.Range{From: tc.from, To: tc.to}, bob.ID, &filter, repairRangeRoomserverAPI{})
			require.NoError(t, err, name)
			require.Len(t, deltas, 1, name)
			require.Equal(t, spec.Join, deltas[0].Membership, name)
			require.Equal(t, tc.want, deltas[0].NewlyJoined, name)
			if tc.want {
				require.Len(t, deltas[0].StateEvents, len(state), name)
			}
		}
	})
}
