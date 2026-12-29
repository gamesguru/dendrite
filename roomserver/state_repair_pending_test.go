// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage/postgres"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
)

// withOneConnection runs f with empty caches and a pool of a single connection,
// and fails if f needs a second one while it holds the first. Only PostgreSQL's
// pool can be limited, and only its room lock occupies a connection.
func (r *repairRig) withOneConnection(f func() error) {
	r.t.Helper()
	db, ok := r.db.(*postgres.Database)
	require.True(r.t, ok)
	db.Cache = caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
	db.DB.SetMaxOpenConns(1)
	defer db.DB.SetMaxOpenConns(10)
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		require.NoError(r.t, err)
	case <-time.After(5 * time.Second):
		// Raising the limit doesn't wake those already waiting for a connection,
		// but returning one to the pool does.
		db.DB.SetMaxOpenConns(10)
		for {
			select {
			case err := <-done:
				r.t.Logf("finished once the pool was larger: %v", err)
				r.t.Fatal("waited for a second database connection")
			case <-time.After(10 * time.Millisecond):
				_ = db.DB.PingContext(context.Background())
			}
		}
	}
}

// storeNotice commits the output of an earlier repair without delivering it.
func (r *repairRig) storeNotice(roomID string) {
	r.t.Helper()
	info, err := r.db.RoomInfo(context.Background(), roomID)
	require.NoError(r.t, err)
	updater, err := r.db.GetRoomUpdater(context.Background(), info)
	require.NoError(r.t, err)
	require.NoError(r.t, updater.StoreRepairOutput(context.Background(), roomID, []api.OutputEvent{{
		Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{RoomID: roomID, LatestEventID: "$old"},
	}}))
	require.NoError(r.t, updater.Commit())
}

// The first event after a repair delivers the repair's output if that is still
// outstanding, or looks for it if the outcome of the commit was unknown. The
// event locks its room as well, so it must not wait for a connection either.
func TestEventAfterRepairNeedsOnlyItsOwnConnection(t *testing.T) {
	alice := remoteUser(t)
	for name, committed := range map[string]bool{"undelivered repair": true, "repair which wasn't stored": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
			before := slices.Clone(room.Events())
			later := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "later"})
			rig := newRepairRig(t, test.DBTypePostgres, nil)
			rig.send(before...)
			rig.published()
			want := []api.OutputType{api.OutputTypeNewRoomEvent}
			if committed {
				rig.storeNotice(room.ID)
				want = append([]api.OutputType{api.OutputTypeRepairedState}, want...)
			}
			rig.rsAPI.OutputProducer.MarkRepairPending(room.ID)
			rig.withOneConnection(func() error {
				return api.SendEvents(context.Background(), rig.rsAPI, api.KindNew, cloneRepairTestEvents([]*types.HeaderedEvent{later}), "test", "test", "test", nil, false)
			})
			var got []api.OutputType
			for _, output := range rig.published() {
				got = append(got, output.Type)
			}
			require.Equal(t, want, got)
		})
	}
}

// A request that only delivers a repair can be canceled while it waits for a
// connection. Output of a change that is already stored must not be lost.
func TestCanceledCallerWithPendingRepair(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	rig := newRepairRig(t, test.DBTypePostgres, nil)
	rig.send(room.Events()...)
	rig.published()
	rig.storeNotice(room.ID)

	db, ok := rig.db.(*postgres.Database)
	require.True(t, ok)
	db.DB.SetMaxOpenConns(1)
	blocker, err := db.DB.Begin()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(rig.rsAPI.ProcessContext.Context(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- rig.rsAPI.FlushRepairOutput(ctx, room.ID) }()
	select {
	case err = <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		require.NoError(t, blocker.Rollback())
		err = <-done
		t.Logf("finished once the connection was free: %v", err)
		t.Fatal("the flush ignored its context")
	}
	require.NoError(t, blocker.Rollback())
	db.DB.SetMaxOpenConns(10)

	require.Error(t, ctx.Err())
	require.NoError(t, rig.rsAPI.OutputProducer.ProduceRoomEvents(ctx, room.ID, []api.OutputEvent{{
		Type: api.OutputTypePurgeRoom, PurgeRoom: &api.OutputPurgeRoom{RoomID: room.ID},
	}}))
	outputs := rig.published()
	require.Len(t, outputs, 2)
	require.Equal(t, api.OutputTypeRepairedState, outputs[0].Type)
	require.Equal(t, api.OutputTypePurgeRoom, outputs[1].Type)
}
