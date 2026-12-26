// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage/postgres"
	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
	"codefloe.com/pat-s/zendrite/roomserver/storage/sqlite3"
	"codefloe.com/pat-s/zendrite/test"
)

func TestRepairOutputAtomicityAndRecovery(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := mustCreateFullDatabase(t, dbType)
		defer closeDB()
		ctx := t.Context()
		room := test.NewRoom(t, test.NewUser(t))
		create := room.Events()[0]
		storeMember(ctx, t, db, create.PDU)
		info, err := db.RoomInfo(ctx, room.ID)
		require.NoError(t, err)
		entries, err := db.StateEntriesForEventIDs(ctx, []string{create.EventID()}, true)
		require.NoError(t, err)
		snapshot, err := db.AddState(ctx, info.RoomNID, entries)
		require.NoError(t, err)
		output := []api.OutputEvent{{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{
			RoomID: room.ID, LatestEventID: create.EventID(), StateEventIDs: []string{create.EventID()},
			RetireInviteEvents: []api.OutputRetireInviteEvent{{EventID: "$invite", RoomID: room.ID, Repaired: true}},
		}}}
		aborted := errors.New("abort repair")
		for _, commit := range []bool{false, true} {
			updater, err := db.GetRoomUpdater(ctx, info)
			require.NoError(t, err)
			err = updater.Atomically(func() error {
				if err := updater.SetCurrentStateSnapshotNID(snapshot); err != nil {
					return err
				}
				if err := updater.StoreRepairOutput(ctx, room.ID, output); err != nil {
					return err
				}
				if err := updater.StoreRepairACL(ctx, room.ID); err != nil {
					return err
				}
				if !commit {
					return aborted
				}
				return nil
			})
			if !commit {
				require.ErrorIs(t, err, aborted)
				require.NoError(t, updater.Rollback())
				_, current, _, err := db.LatestEventIDs(ctx, info.RoomNID)
				require.NoError(t, err)
				require.Zero(t, current, "state must roll back with the output")
				pending, err := db.PendingRepairRooms(ctx)
				require.NoError(t, err)
				require.Empty(t, pending)
				pendingACL, err := db.PendingRepairACLRooms(ctx)
				require.NoError(t, err)
				require.Empty(t, pendingACL)
				continue
			}
			require.NoError(t, err)
			require.NoError(t, updater.Commit())
		}
		// Recreate the delivery handle with no application memory from the repair.
		var resumed *shared.Database
		switch d := db.(type) {
		case *postgres.Database:
			resumed = &shared.Database{DB: d.DB, Writer: d.Writer}
		case *sqlite3.Database:
			resumed = &shared.Database{DB: d.DB, Writer: d.Writer}
		default:
			t.Fatalf("unexpected database %T", db)
		}
		_, current, _, err := db.LatestEventIDs(ctx, info.RoomNID)
		require.NoError(t, err)
		require.Equal(t, snapshot, current)
		attempts := 0
		publish := func(roomID string, got []api.OutputEvent) error {
			attempts++
			require.Equal(t, room.ID, roomID)
			require.Equal(t, output, got, "embedded invite work must survive recovery")
			if attempts == 1 {
				return errors.New("broker unavailable")
			}
			return nil
		}
		require.Error(t, resumed.FlushRepairOutput(ctx, room.ID, publish))
		pending, err := resumed.PendingRepairRooms(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{room.ID}, pending)
		require.NoError(t, resumed.FlushRepairOutput(ctx, room.ID, publish))
		require.NoError(t, resumed.FlushRepairOutput(ctx, room.ID, publish))
		require.Equal(t, 2, attempts, "a delivered notice must be removed durably")
		pending, err = resumed.PendingRepairRooms(ctx)
		require.NoError(t, err)
		require.Empty(t, pending)
		pendingACL, err := resumed.PendingRepairACLRooms(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{room.ID}, pendingACL)
		updater, err := db.GetRoomUpdater(ctx, info)
		require.NoError(t, err)
		require.NoError(t, updater.ClearRepairACL(ctx, room.ID))
		require.NoError(t, updater.Commit())
		pendingACL, err = resumed.PendingRepairACLRooms(ctx)
		require.NoError(t, err)
		require.Empty(t, pendingACL)
	})
}
