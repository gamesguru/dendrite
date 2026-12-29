// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input_test

import (
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rsinternal "codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// The resident server can send our own join back before the join has finished,
// when the room is known here but has no current state. The history fetched to
// bridge the gap before that join must not be rejected: a rejection is permanent
// and spreads to every later event that cites a rejected one.
func TestHistoryFetchedDuringJoinIsNotRejected(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	carol := test.NewUser(t, test.WithSigningServer("test", "ed25519:test", test.PrivateKeyB))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "before the gap"})
		stateIDs := stateEventIDs(room.CurrentState())
		known := len(room.Events())

		room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "oldest fetched"})
		room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "x"}, test.WithStateKey(""))
		room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "from the new member"})
		gap := room.Events()[known:]
		join := room.CreateAndInsert(t, carol, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(carol.ID))
		finalState := stateEventIDs(room.CurrentState())

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		ctx := processCtx.Context()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(128*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		keyRing := &gomatrixserverlib.KeyRing{KeyDatabase: serverKeys{"test": test.PrivateKeyB, remoteServer: test.PrivateKeyA}}
		hidden := map[string]*types.HeaderedEvent{}
		for _, ev := range room.Events() {
			hidden[ev.EventID()] = ev
		}
		rsAPI.SetFederationAPI(&hiddenPrevFederation{
			remoteFederation: remoteFederation{room: room, keyRing: keyRing, missing: gap},
			hidden:           hidden,
			stateIDs:         stateIDs,
		}, keyRing)
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)

		// The room exists, without any current state.
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindOutlier, room.Events()[:1], "test", remoteServer, api.DoNotSendToOtherServers, nil, false))
		info, err := internalAPI.DB.RoomInfo(ctx, room.ID)
		require.NoError(t, err)
		require.True(t, info.IsStub())

		// The echo may fail, as the join it belongs to is still in progress.
		echoErr := api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{join}, "test", remoteServer, api.DoNotSendToOtherServers, nil, false)
		t.Logf("echoed join: %v", echoErr)

		requireAccepted := func() {
			t.Helper()
			for _, ev := range gap {
				rejected, rejErr := internalAPI.DB.IsEventRejected(ctx, info.RoomNID, ev.EventID())
				require.NoError(t, rejErr, "%s was not stored", ev.Type())
				require.False(t, rejected, "%s was rejected", ev.Type())
			}
		}
		requireAccepted()

		// Our own copy, with the state from the join response, completes it.
		require.NoError(t, api.SendInputRoomEvents(ctx, rsAPI, "test", []api.InputRoomEvent{{
			Kind: api.KindNew, Event: join, Origin: remoteServer, HasState: true,
			StateEventIDs: withoutID(finalState, join.EventID()), SendAsServer: api.DoNotSendToOtherServers,
		}}, false))
		requireAccepted()
		res := &api.QueryLatestEventsAndStateResponse{}
		require.NoError(t, rsAPI.QueryLatestEventsAndState(ctx, &api.QueryLatestEventsAndStateRequest{RoomID: room.ID}, res))
		require.ElementsMatch(t, finalState, stateEventIDs(res.StateEvents))
		require.Equal(t, []string{join.EventID()}, res.LatestEvents)
	})
}

func withoutID(ids []string, drop string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id != drop {
			out = append(out, id)
		}
	}
	return out
}
