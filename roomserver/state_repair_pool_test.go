// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/storage/postgres"
	"codefloe.com/pat-s/zendrite/roomserver/storage/sqlite3"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
)

func rawSQLDB(t *testing.T, db storage.Database) *sql.DB {
	t.Helper()
	switch d := db.(type) {
	case *postgres.Database:
		return d.DB
	case *sqlite3.Database:
		return d.DB
	default:
		t.Fatalf("unexpected database %T", db)
		return nil
	}
}

// runRepairWithSingleConnection runs repair with one PostgreSQL connection when
// the backend is PostgreSQL, where a transaction in RoomUpdater holds a
// connection from the shared pool. SQLite does not hold a connection there.
func runRepairWithSingleConnection(t *testing.T, dbType test.DBType, rig *repairRig, repair func() error) {
	t.Helper()
	if dbType != test.DBTypePostgres {
		require.NoError(t, repair())
		return
	}
	raw := rawSQLDB(t, rig.db)
	raw.SetMaxOpenConns(1)
	done := make(chan error, 1)
	go func() {
		done <- repair()
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		raw.SetMaxOpenConns(10)
		require.NoError(t, <-done)
		t.Fatal("repair waited for a second database connection")
	}
}

// A repair must not need a second connection while its updater holds one, and
// an earlier committed notice must still be drained before the new one.
func TestRepairNeedsOnlyItsOwnConnection(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	topic := room.CreateEvent(t, alice, "m.room.topic", map[string]any{"topic": "repaired"}, test.WithStateKey(""))
	remote := &remoteStateFedAPI{state: *respState(append(room.CurrentState(), topic)...)}
	latest := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		for _, pending := range []bool{false, true} {
			t.Run(fmt.Sprintf("pending output %t", pending), func(t *testing.T) {
				rig := newRepairRig(t, dbType, remote)
				rig.send(room.Events()...)
				rig.published()
				if pending {
					info, err := rig.db.RoomInfo(t.Context(), room.ID)
					require.NoError(t, err)
					updater, err := rig.db.GetRoomUpdater(t.Context(), info)
					require.NoError(t, err)
					old := []api.OutputEvent{{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{
						RoomID: room.ID, LatestEventID: "$old", StateEventIDs: []string{latest.EventID()},
					}}}
					require.NoError(t, updater.Atomically(func() error {
						return updater.StoreRepairOutput(t.Context(), room.ID, old)
					}))
					require.NoError(t, updater.Commit())
				}
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				runRepairWithSingleConnection(t, dbType, rig, func() error {
					return rig.rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer)
				})
				outputs := rig.published()
				if pending {
					require.Len(t, outputs, 2, "the earlier notice must be delivered first")
					require.Equal(t, "$old", outputs[0].RepairedState.LatestEventID)
				} else {
					require.Len(t, outputs, 1)
				}
				require.Equal(t, latest.EventID(), outputs[len(outputs)-1].RepairedState.LatestEventID)
			})
		}
	})
}

// A repair whose latest event is a state event must look up the replaced state
// through its updater rather than borrowing another connection from the pool.
func TestRepairReplacedStateUsesOneConnection(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	remoteState := make([]*types.HeaderedEvent, 0, len(room.CurrentState())+1)
	for _, ev := range room.CurrentState() {
		if ev.Type() == "m.room.topic" && ev.StateKeyEquals("") {
			continue
		}
		remoteState = append(remoteState, ev)
	}
	remoteTopicEvent := room.CreateEvent(t, alice, "m.room.topic", map[string]any{"topic": "remote"}, test.WithStateKey(""))
	remoteState = append(remoteState, remoteTopicEvent)
	localTopic := room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "local"}, test.WithStateKey(""))
	remote := &remoteStateFedAPI{state: *respState(remoteState...)}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		rig := newRepairRig(t, dbType, remote)
		rig.send(room.Events()...)
		rig.published()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		runRepairWithSingleConnection(t, dbType, rig, func() error {
			return rig.rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer)
		})
		outputs := rig.published()
		require.Len(t, outputs, 1)
		require.Equal(t, localTopic.EventID(), outputs[0].RepairedState.LatestEventID)
	})
}

// Canceling the caller's request must end a flush waiting for a connection; it
// must not stay blocked on the process lifetime instead.
func TestFlushRepairOutputHonoursContext(t *testing.T) {
	rig := newRepairRig(t, test.DBTypePostgres, nil)
	raw := rawSQLDB(t, rig.db)
	raw.SetMaxOpenConns(1)
	blocker, err := raw.Begin()
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback() }()

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- rig.rsAPI.FlushRepairOutput(ctx, "!room:test")
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		require.NoError(t, blocker.Rollback())
		require.ErrorIs(t, <-done, context.DeadlineExceeded)
		t.Fatal("flush ignored the request context")
	}
}
