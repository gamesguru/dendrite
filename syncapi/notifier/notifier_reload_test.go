// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package notifier_test

import (
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// Reloading a room after its state was repaired adds and removes joined users,
// down to none, and leaves other rooms alone.
func TestReloadJoinedUsers(t *testing.T) {
	alice, bob, charlie := test.NewUser(t), test.NewUser(t), test.NewUser(t)
	join := map[string]any{"membership": spec.Join}
	room, otherRoom := test.NewRoom(t, alice), test.NewRoom(t, alice)
	room.CreateAndInsert(t, bob, spec.MRoomMember, join, test.WithStateKey(bob.ID))
	charlieJoinEvent := room.CreateEvent(t, charlie, spec.MRoomMember, join, test.WithStateKey(charlie.ID))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		db, err := storage.NewSyncServerDatasource(processCtx.Context(), cm, &cfg.SyncAPI.Database)
		require.NoError(t, err)
		ctx := t.Context()
		for _, events := range [][]*rstypes.HeaderedEvent{room.Events(), otherRoom.Events()} {
			for _, ev := range events {
				copy := *ev
				copy.StateKeyResolved = copy.StateKey()
				_, err = db.WriteEvent(ctx, &copy, []*rstypes.HeaderedEvent{&copy}, []string{copy.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
				require.NoError(t, err)
			}
		}
		n := notifier.NewNotifier(nil)
		require.NoError(t, n.Load(ctx, db))
		require.ElementsMatch(t, []string{alice.ID, bob.ID}, n.JoinedUsers(room.ID))

		var withoutMembers []*rstypes.HeaderedEvent
		for _, ev := range room.CurrentState() {
			if ev.Type() != spec.MRoomMember {
				copy := *ev
				withoutMembers = append(withoutMembers, &copy)
			}
		}
		charlieEvent := *charlieJoinEvent
		charlieEvent.StateKeyResolved = charlieEvent.StateKey()
		latest := room.Events()[len(room.Events())-1]
		require.NoError(t, db.RepairRoomState(ctx, room.ID, latest.EventID(), append(withoutMembers, &charlieEvent)))
		require.NoError(t, n.ReloadJoinedUsers(ctx, db, room.ID))
		require.Equal(t, []string{charlie.ID}, n.JoinedUsers(room.ID))

		require.NoError(t, db.RepairRoomState(ctx, room.ID, latest.EventID(), withoutMembers))
		require.NoError(t, n.ReloadJoinedUsers(ctx, db, room.ID))
		require.Empty(t, n.JoinedUsers(room.ID))
		require.Equal(t, []string{alice.ID}, n.JoinedUsers(otherRoom.ID))
	})
}
