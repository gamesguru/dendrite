// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"testing"
	"time"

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
