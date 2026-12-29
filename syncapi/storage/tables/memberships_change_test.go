// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package tables_test

import (
	"testing"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/storage/postgres"
	"codefloe.com/pat-s/zendrite/syncapi/storage/sqlite3"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
)

// Whenever the user's membership differs between two positions, the room must be
// among those reported as changed between them, including where only one of the
// two tables has a row for the change.
func TestSelectRoomsWithMembershipChangeFindsEveryTransition(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice, bob := test.NewUser(t), test.NewUser(t)
		table, db, closeDB := newMembershipsTable(t, dbType)
		defer closeDB()
		ctx := t.Context()
		var current tables.CurrentRoomState
		var err error
		switch dbType {
		case test.DBTypePostgres:
			current, err = postgres.NewPostgresCurrentRoomStateTable(db)
		case test.DBTypeSQLite:
			var stream sqlite3.StreamIDStatements
			require.NoError(t, stream.Prepare(db))
			current, err = sqlite3.NewSqliteCurrentRoomStateTable(db, &stream)
		}
		require.NoError(t, err)

		member := func(room *test.Room, membership string) *rstypes.HeaderedEvent {
			sender := bob
			if membership == spec.Invite {
				sender = alice
			}
			return room.CreateAndInsert(t, sender, spec.MRoomMember, map[string]any{"membership": membership}, test.WithStateKey(bob.ID))
		}
		upsert := func(ev *rstypes.HeaderedEvent, pos, topology types.StreamPosition) {
			require.NoError(t, table.UpsertMembership(ctx, nil, ev, pos, topology))
		}

		// The first join comes back at 40 with the same event, which only the
		// history records.
		restored := test.NewRoom(t, alice)
		firstJoin := member(restored, spec.Join)
		upsert(firstJoin, 10, 10)
		upsert(member(restored, spec.Leave), 20, 20)
		upsert(firstJoin, 40, 10)

		// The invite and the join share position 30. The history keeps the
		// invite, but the join is the current event and wins.
		tied := test.NewRoom(t, alice)
		invite, join := member(tied, spec.Invite), member(tied, spec.Join)
		upsert(join, 30, 0)
		upsert(invite, 30, 30)
		joined := spec.Join
		require.NoError(t, current.UpsertRoomState(ctx, nil, join, &joined, 30))

		quiet := test.NewRoom(t, alice)
		upsert(member(quiet, spec.Join), 5, 5)

		roomIDs := []string{restored.ID, tied.ID, quiet.ID}
		joins := 0
		for after := types.StreamPosition(5); after < 50; after += 5 {
			for upTo := after; upTo <= 50; upTo += 5 {
				changed, err := table.SelectRoomsWithMembershipChange(ctx, nil, bob.ID, roomIDs, after, upTo)
				require.NoError(t, err)
				require.NotContains(t, changed, quiet.ID)
				for _, roomID := range roomIDs {
					atStart, _, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, roomID, bob.ID, int64(after))
					require.NoError(t, err)
					atEnd, _, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, roomID, bob.ID, int64(upTo))
					require.NoError(t, err)
					if atStart != atEnd {
						require.Contains(t, changed, roomID, "%s at %d, %s at %d", atStart, after, atEnd, upTo)
						if atEnd == spec.Join {
							joins++
						}
					}
				}
			}
		}
		require.Positive(t, joins)

		changed, err := table.SelectRoomsWithMembershipChange(ctx, nil, bob.ID, []string{restored.ID}, 25, 50)
		require.NoError(t, err)
		require.Equal(t, []string{restored.ID}, changed, "only the rooms asked for, at (after, upTo]")
		changed, err = table.SelectRoomsWithMembershipChange(ctx, nil, bob.ID, roomIDs, 40, 50)
		require.NoError(t, err)
		require.Empty(t, changed)
	})
}
