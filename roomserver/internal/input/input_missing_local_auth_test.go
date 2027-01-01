// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input_test

import (
	"context"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rsinternal "codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/roomserver/internal/input"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// State loaded locally for resolution has to carry its whole auth chain. Without
// it, a merge with a branch fetched over federation authorizes this branch
// against the other branch's auth events only, and resets the room state.
func TestLocalStateAfterEventHasFullAuthChain(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer("test", "ed25519:test", test.PrivateKeyB))
	bob := test.NewUser(t, test.WithSigningServer("test", "ed25519:test", test.PrivateKeyB))
	ctx := context.Background()

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		// The first join is only reachable from the final state through the
		// auth events of the second, which is itself replaced by the kick.
		room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Join, "displayname": "Bob"}, test.WithStateKey(bob.ID))
		kick := room.CreateAndInsert(t, alice, spec.MRoomMember,
			map[string]any{"membership": spec.Leave}, test.WithStateKey(bob.ID))

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(128*1024*1024, time.Hour, caching.DisableMetrics)
		natsInstance := jetstream.NATSInstance{}
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &natsInstance, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(nil, nil)
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events(), "test", "test", "test", nil, false))

		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)
		roomInfo, err := internalAPI.DB.RoomInfo(ctx, room.ID)
		require.NoError(t, err)

		stateEvents, authEvents, ok := input.LookupStateAfterEventLocallyForTest(ctx, internalAPI.Inputer, roomInfo, kick.EventID())
		require.True(t, ok)
		require.NotEmpty(t, stateEvents)

		have := map[string]bool{}
		for _, ev := range authEvents {
			require.False(t, have[ev.EventID()], "duplicate auth event %s", ev.EventID())
			have[ev.EventID()] = true
		}
		for _, ev := range append(stateEvents, authEvents...) {
			for _, id := range ev.AuthEventIDs() {
				require.True(t, have[id], "auth event %s of %s %s is missing", id, ev.Type(), ev.EventID())
			}
		}
		stateIDs := make(map[string]bool, len(stateEvents))
		for _, ev := range stateEvents {
			stateIDs[ev.EventID()] = true
		}
		for _, ev := range authEvents {
			if !stateIDs[ev.EventID()] {
				ok, stored := input.LookupStateWithCachedAuthForTest(ctx, internalAPI.Inputer, roomInfo, kick.EventID(), ev)
				require.True(t, ok)
				require.False(t, stored, "a cache hit does not establish that the cached copy is stored")
				return
			}
		}
		t.Fatal("expected an auth event outside the current state")
	})
}
