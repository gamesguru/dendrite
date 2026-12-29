// Copyright 2026 The Zendrite Authors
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

// A gap can hold an event that cites a definitively rejected auth event. In an
// initialized room that rejection will not be repaired, so rejecting the
// dependent event must not block the rest of the gap from being processed.
func TestKindOldRejectedAuthDependencyIsRejectedWithoutBlockingGap(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		beforeGap := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "before gap"})
		stateIDs := stateEventIDs(room.CurrentState())
		known := len(room.Events())

		var createID, powerID, aliceJoinID string
		for _, ev := range room.Events() {
			switch {
			case ev.Type() == spec.MRoomCreate && ev.StateKeyEquals(""):
				createID = ev.EventID()
			case ev.Type() == spec.MRoomPowerLevels && ev.StateKeyEquals(""):
				powerID = ev.EventID()
			case ev.Type() == spec.MRoomMember && ev.StateKeyEquals(alice.ID):
				aliceJoinID = ev.EventID()
			}
		}
		require.NotEmpty(t, createID)
		require.NotEmpty(t, powerID)
		require.NotEmpty(t, aliceJoinID)

		// Give Bob power in the test room so that the invalid event below can be
		// built. This grant is never sent, so the roomserver still has the old
		// power levels where Bob cannot send a power levels event.
		room.CreateAndInsert(t, alice, spec.MRoomPowerLevels, map[string]any{
			"users": map[string]any{alice.ID: 100, bob.ID: 100},
		}, test.WithStateKey(""))
		invalid := room.CreateEvent(t, bob, spec.MRoomPowerLevels, map[string]any{
			"users": map[string]any{alice.ID: 100, bob.ID: 100},
		}, test.WithStateKey(""), test.WithPrevEvents(beforeGap.EventID()),
			test.WithAuthIDs([]string{createID, bobJoin.EventID(), powerID}))

		// An event in the gap that cites the invalid event, followed by another
		// gap event that does not depend on it.
		badGap := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "cites invalid"},
			test.WithPrevEvents(beforeGap.EventID()),
			test.WithAuthIDs([]string{createID, aliceJoinID, powerID, invalid.EventID()}))
		goodGap := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "independent gap event"},
			test.WithPrevEvents(badGap.EventID()),
			test.WithAuthIDs([]string{createID, aliceJoinID, powerID}))
		live := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "live"},
			test.WithPrevEvents(goodGap.EventID()),
			test.WithAuthIDs([]string{createID, aliceJoinID, powerID}))

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		ctx := processCtx.Context()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		keyRing := &gomatrixserverlib.KeyRing{KeyDatabase: serverKeys{remoteServer: test.PrivateKeyA}}
		rsAPI.SetFederationAPI(&remoteFederation{
			room: room, keyRing: keyRing, missing: []*types.HeaderedEvent{badGap, goodGap},
		}, keyRing)
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)

		sendNew := func(ev *types.HeaderedEvent) error {
			return api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{ev}, "test", remoteServer, api.DoNotSendToOtherServers, nil, false)
		}
		sendOld := func(ev *types.HeaderedEvent, hasState bool) error {
			return api.SendInputRoomEvents(ctx, rsAPI, "test", []api.InputRoomEvent{{
				Kind: api.KindOld, Event: ev, Origin: "test", HasState: hasState,
				StateEventIDs: stateIDs, SendAsServer: api.DoNotSendToOtherServers,
			}}, false)
		}
		rejected := func(ev *types.HeaderedEvent) bool {
			info, err := internalAPI.DB.RoomInfo(ctx, room.ID)
			require.NoError(t, err)
			isRejected, err := internalAPI.DB.IsEventRejected(ctx, info.RoomNID, ev.EventID())
			require.NoError(t, err, "%s was not stored", ev.EventID())
			return isRejected
		}

		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events()[:known], "test", remoteServer, api.DoNotSendToOtherServers, nil, false))
		if err := sendNew(invalid); err != nil {
			require.True(t, api.IsInputRejected(err), "invalid event failed instead of being rejected: %v", err)
		}
		require.True(t, rejected(invalid))

		// The live event fills the gap containing badGap, goodGap and itself.
		require.NoError(t, sendNew(live))
		require.True(t, rejected(badGap), "an event citing a definitively rejected auth event must be rejected")
		require.False(t, rejected(goodGap), "an independent event in the gap must still be accepted")
		require.False(t, rejected(live))

		res := &api.QueryLatestEventsAndStateResponse{}
		require.NoError(t, rsAPI.QueryLatestEventsAndState(ctx, &api.QueryLatestEventsAndStateRequest{RoomID: room.ID}, res))
		require.Equal(t, []string{live.EventID()}, res.LatestEvents)
		require.ElementsMatch(t, stateIDs, stateEventIDs(res.StateEvents))

		// A KindOld event with supplied before-state is rejected too, and its
		// state snapshot lets an independent descendant continue.
		oldWithState := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "old with invalid auth"},
			test.WithPrevEvents(live.EventID()),
			test.WithAuthIDs([]string{createID, aliceJoinID, powerID, invalid.EventID()}))
		err := sendOld(oldWithState, true)
		require.Error(t, err)
		require.True(t, api.IsInputRejected(err), "event was deferred instead of rejected: %v", err)
		require.True(t, rejected(oldWithState))

		oldChild := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "old child"},
			test.WithPrevEvents(oldWithState.EventID()),
			test.WithAuthIDs([]string{createID, aliceJoinID, powerID}))
		require.NoError(t, sendOld(oldChild, false))
		require.False(t, rejected(oldChild))
	})
}
