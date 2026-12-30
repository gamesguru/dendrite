// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
)

// Output is published before the update it belongs to is committed. A consumer
// that reads the state back must wait for the update.
func TestQueryLatestStateAfterPendingUpdate(t *testing.T) {
	alice := test.NewUser(t)
	room := test.NewRoom(t, alice)
	room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "removed"}, test.WithStateKey(""))
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		ctx := t.Context()
		rig := newRoomRig(t, dbType, nil)
		rig.send(room.Events()...)
		info, err := rig.db.RoomInfo(ctx, room.ID)
		require.NoError(t, err)
		created, err := rig.db.StateEntriesForEventIDs(ctx, []string{room.Events()[0].EventID()}, true)
		require.NoError(t, err)

		updater, err := rig.db.GetRoomUpdater(ctx, info)
		require.NoError(t, err)
		nid, err := updater.AddState(ctx, info.RoomNID, created)
		require.NoError(t, err)
		require.NoError(t, updater.SetLatestEvents(info.RoomNID, updater.LatestEvents(), updater.LatestEvents()[0].EventNID, nid))

		type result struct {
			state []*types.HeaderedEvent
			err   error
		}
		done := make(chan result, 1)
		go func() {
			var res api.QueryLatestEventsAndStateResponse
			qerr := rig.rsAPI.QueryLatestEventsAndState(context.WithoutCancel(ctx), &api.QueryLatestEventsAndStateRequest{RoomID: room.ID, AfterPendingUpdate: true}, &res)
			done <- result{res.StateEvents, qerr}
		}()
		select {
		case <-done:
			require.Fail(t, "the query must wait for the update")
		case <-time.After(200 * time.Millisecond):
		}
		require.NoError(t, updater.Commit())
		select {
		case res := <-done:
			require.NoError(t, res.err)
			require.Len(t, res.state, 1)
		case <-time.After(10 * time.Second):
			require.Fail(t, "the query must continue after the update")
		}
	})
}

func TestMediaReferencesWithIncompleteState(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		ctx := t.Context()
		rig := newRoomRig(t, dbType, nil)
		alice, bob := test.NewUser(t), test.NewUser(t)
		// Incomplete state cannot show that the room uses the default visibility,
		// but an explicit setting would still be trusted.
		room := test.NewRoom(t, alice, test.WithoutHistoryVisibility())
		room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"url": "mxc://remote/before"})
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"url": "mxc://remote/after"})
		rig.send(room.Events()...)
		info, err := rig.db.RoomInfo(ctx, room.ID)
		require.NoError(t, err)
		references := func(uri string) []string {
			var res api.QueryMediaReferencesResponse
			require.NoError(t, rig.rsAPI.QueryMediaReferences(ctx, &api.QueryMediaReferencesRequest{UserID: bob.ID, MediaURI: uri}, &res))
			return res.RoomIDs
		}
		require.Contains(t, references("mxc://remote/before"), room.ID)
		require.NoError(t, rig.rsAPI.SetRoomPartialState(ctx, info.RoomNID, join.EventID(), "test", []string{"test"}, 0))
		require.Empty(t, references("mxc://remote/before"))
		require.Contains(t, references("mxc://remote/after"), room.ID)
		_, err = rig.rsAPI.ClearRoomPartialState(ctx, info.RoomNID)
		require.NoError(t, err)
		require.Empty(t, references("mxc://remote/before"))
	})
}
