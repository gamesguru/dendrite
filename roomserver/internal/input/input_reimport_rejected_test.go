// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input_test

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// Messages rejected because of an incomplete snapshot can be submitted again after
// a resync: they reach the output stream and current state is kept.
func TestReimportRejectedMessages(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		nats := &jetstream.NATSInstance{}
		_, nc := nats.Prepare(processCtx, &cfg.Global.JetStream)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, nats, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(noPeersFederation{}, nil)
		ctx := processCtx.Context()
		sub, err := nc.SubscribeSync(cfg.Global.JetStream.Prefixed(jetstream.OutputRoomEvent))
		require.NoError(t, err)

		alice, bob, carol := test.NewUser(t), test.NewUser(t), test.NewUser(t)
		room := test.NewRoom(t, alice)
		initial := stateEventIDs(room.CurrentState())
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		room.CreateAndInsert(t, carol, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(carol.ID))
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events(), "test", "test", "test", nil, false))
		full := stateEventIDs(room.CurrentState())

		old := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "old"})
		topic := room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "x"}, test.WithStateKey(""))
		m1 := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "1"})
		m2 := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "2"})
		require.NoError(t, api.SendInputRoomEvents(ctx, rsAPI, "test", []api.InputRoomEvent{{
			Kind: api.KindOld, Event: old, Origin: "test", HasState: true, StateEventIDs: initial, SkipEventAuth: true,
		}}, false))
		send := func(e *types.HeaderedEvent) error {
			return api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{e}, "test", "test", "test", nil, false)
		}
		require.NoError(t, send(topic))
		require.ErrorContains(t, send(m1), "stateBeforeEvent")
		require.ErrorContains(t, send(m2), "not in room")

		roomID, err := spec.NewRoomID(room.ID)
		require.NoError(t, err)
		info, err := rsAPI.QueryRoomInfo(ctx, *roomID)
		require.NoError(t, err)
		current := func() []string {
			res := &api.QueryLatestEventsAndStateResponse{}
			require.NoError(t, rsAPI.QueryLatestEventsAndState(ctx, &api.QueryLatestEventsAndStateRequest{RoomID: room.ID}, res))
			ids := stateEventIDs(res.StateEvents)
			slices.Sort(ids)
			t.Logf("latest=%v state_entries=%d has_bob=%v", res.LatestEvents, len(ids), slices.Contains(ids, join.EventID()))
			return ids
		}
		t.Log("before resync")
		current()
		require.NoError(t, rsAPI.SetRoomPartialState(ctx, info.RoomNID, join.EventID(), "test", []string{"test"}, 0))
		fullTopic := append(slices.Clone(full), topic.EventID())
		require.NoError(t, rsAPI.UpdateCurrentStateAfterResync(ctx, room.ID, fullTopic, full, []string{topic.EventID()}))
		_, err = rsAPI.ClearRoomPartialState(ctx, info.RoomNID)
		require.NoError(t, err)
		t.Log("after resync")
		want := current()

		drain := func() map[string]bool {
			seen := map[string]bool{}
			for {
				msg, err := sub.NextMsg(500 * time.Millisecond)
				if err != nil {
					return seen
				}
				var out api.OutputEvent
				require.NoError(t, json.Unmarshal(msg.Data, &out))
				if n := out.NewRoomEvent; n != nil {
					seen[n.Event.EventID()] = true
					t.Logf("output %s adds=%d removes=%d beforeAdds=%d beforeRemoves=%d", n.Event.Type(), len(n.AddsStateEventIDs), len(n.RemovesStateEventIDs), len(n.StateBeforeAddsEventIDs), len(n.StateBeforeRemovesEventIDs))
				}
			}
		}
		require.NotEmpty(t, drain(), "subscription captured nothing")
		for i, e := range []*types.HeaderedEvent{m1, m2} {
			t.Logf("resubmit m%d", i+1)
			require.NoError(t, send(e))
			require.True(t, drain()[e.EventID()], "no output for resubmitted event")
			require.Equal(t, want, current(), "current state changed")
		}
	})
}
