// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input_test

import (
	"slices"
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

// A rejected state event is not part of the state after it. A banned user who
// tries to join again must stay banned for the events that follow their attempt,
// also when those are fetched to fill a gap.
func TestKindOldAfterRejectedJoinIsAuthorizedAgainstBan(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		var authIDs []string // allow anything Bob could do before the ban
		for _, ev := range room.CurrentState() {
			if ev.Type() != spec.MRoomMember && ev.Type() != spec.MRoomHistoryVisibility {
				authIDs = append(authIDs, ev.EventID())
			}
		}
		authIDs = append(authIDs, bobJoin.EventID())

		// None of these are inserted, so that Bob's events can still be built.
		ban := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(bob.ID))
		rejoin := room.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join, "displayname": "again"},
			test.WithStateKey(bob.ID), test.WithPrevEvents(ban.EventID()), test.WithAuthIDs(authIDs))
		// This cites the join from before the ban, which is a valid auth event.
		message := room.CreateEvent(t, bob, "m.room.message", map[string]any{"body": "evades the ban"},
			test.WithPrevEvents(rejoin.EventID()), test.WithAuthIDs(authIDs))
		live := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "live"}, test.WithPrevEvents(message.EventID()))

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		ctx := processCtx.Context()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		keyRing := &gomatrixserverlib.KeyRing{KeyDatabase: serverKeys{remoteServer: test.PrivateKeyA}}
		rsAPI.SetFederationAPI(&remoteFederation{room: room, keyRing: keyRing, missing: []*types.HeaderedEvent{ban, rejoin, message}}, keyRing)
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)
		send := func(events ...*types.HeaderedEvent) error {
			return api.SendEvents(ctx, rsAPI, api.KindNew, events, "test", remoteServer, api.DoNotSendToOtherServers, nil, false)
		}
		rejected := func(ev *types.HeaderedEvent) bool {
			info, err := internalAPI.DB.RoomInfo(ctx, room.ID)
			require.NoError(t, err)
			isRejected, err := internalAPI.DB.IsEventRejected(ctx, info.RoomNID, ev.EventID())
			require.NoError(t, err, "%s was not stored", ev.EventID())
			return isRejected
		}

		require.NoError(t, send(append(room.Events(), ban)...))
		// The live event makes us fetch both of Bob's events to fill the gap.
		require.NoError(t, send(live))
		require.True(t, rejected(rejoin))
		require.True(t, rejected(message), "a banned user's message must be rejected")
		require.False(t, rejected(live), "following a rejected event is no reason to reject one")
		member, err := internalAPI.DB.GetStateEvent(ctx, room.ID, spec.MRoomMember, bob.ID)
		require.NoError(t, err)
		require.Equal(t, ban.EventID(), member.EventID())
	})
}

// If the state before a rejected event is unknown, the state for an event which
// follows it comes from another server. It must not include the rejected event.
func TestRemoteStateAfterRejectedPrevEventLeavesItOut(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		var authIDs, stateIDs []string
		for _, ev := range room.CurrentState() {
			stateIDs = append(stateIDs, ev.EventID())
			if ev.Type() != spec.MRoomMember && ev.Type() != spec.MRoomHistoryVisibility {
				authIDs = append(authIDs, ev.EventID())
			}
		}
		beforeBan := append(slices.Clone(authIDs), bobJoin.EventID())

		// None of these are inserted, so that Bob's events can still be built.
		ban := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(bob.ID))
		stateIDs[slices.Index(stateIDs, bobJoin.EventID())] = ban.EventID()
		rejoin := room.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join, "displayname": "again"},
			test.WithStateKey(bob.ID), test.WithPrevEvents(ban.EventID()), test.WithAuthIDs(append(slices.Clone(authIDs), ban.EventID())))
		message := room.CreateEvent(t, bob, "m.room.message", map[string]any{"body": "evades the ban"},
			test.WithPrevEvents(rejoin.EventID()), test.WithAuthIDs(beforeBan))
		live := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "live"}, test.WithPrevEvents(message.EventID()))

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		ctx := processCtx.Context()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		keyRing := &gomatrixserverlib.KeyRing{KeyDatabase: serverKeys{remoteServer: test.PrivateKeyA}}
		federation := &hiddenPrevFederation{
			remoteFederation: remoteFederation{room: room, keyRing: keyRing, missing: []*types.HeaderedEvent{message}},
			hidden:           map[string]*types.HeaderedEvent{rejoin.EventID(): rejoin, message.EventID(): message},
			stateIDs:         stateIDs,
		}
		rsAPI.SetFederationAPI(federation, keyRing)
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)
		rejected := func(ev *types.HeaderedEvent) bool {
			info, err := internalAPI.DB.RoomInfo(ctx, room.ID)
			require.NoError(t, err)
			isRejected, err := internalAPI.DB.IsEventRejected(ctx, info.RoomNID, ev.EventID())
			require.NoError(t, err)
			return isRejected
		}
		send := func(kind api.Kind, events ...*types.HeaderedEvent) error {
			return api.SendEvents(ctx, rsAPI, kind, events, "test", remoteServer, api.DoNotSendToOtherServers, nil, false)
		}

		require.NoError(t, send(api.KindNew, append(slices.Clone(room.Events()), ban)...))
		// An outlier is stored without the state before it.
		if err := send(api.KindOutlier, rejoin); err != nil {
			require.True(t, api.IsInputRejected(err), "the join failed instead of being rejected: %v", err)
		}
		require.True(t, rejected(rejoin))

		before := federation.stateHits.Load()
		require.NoError(t, send(api.KindNew, live))
		require.False(t, rejected(live), "a live descendant must not be rejected solely for following a rejected event")
		require.Greater(t, federation.stateHits.Load(), before)
		require.True(t, rejected(message), "a banned user's message must be rejected")
	})
}

// The oldest event which fills a gap may be refused by the state fetched for
// it. Only that event is rejected, not the live event which led to it.
func TestLiveEventAfterDisallowedExtremityIsAccepted(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		var authIDs, stateIDs []string
		for _, ev := range room.CurrentState() {
			stateIDs = append(stateIDs, ev.EventID())
			if ev.Type() != spec.MRoomMember && ev.Type() != spec.MRoomHistoryVisibility {
				authIDs = append(authIDs, ev.EventID())
			}
		}
		// None of these are inserted, and we do not have the ban yet.
		ban := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(bob.ID))
		message := room.CreateEvent(t, bob, "m.room.message", map[string]any{"body": "evades the ban"},
			test.WithPrevEvents(ban.EventID()), test.WithAuthIDs(append(authIDs, bobJoin.EventID())))
		live := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "live"}, test.WithPrevEvents(message.EventID()))

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		ctx := processCtx.Context()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		keyRing := &gomatrixserverlib.KeyRing{KeyDatabase: serverKeys{remoteServer: test.PrivateKeyA}}
		rsAPI.SetFederationAPI(&hiddenPrevFederation{
			remoteFederation: remoteFederation{room: room, keyRing: keyRing, missing: []*types.HeaderedEvent{message}},
			hidden:           map[string]*types.HeaderedEvent{ban.EventID(): ban, message.EventID(): message},
			stateIDs:         stateIDs,
		}, keyRing)
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)
		send := func(events ...*types.HeaderedEvent) error {
			return api.SendEvents(ctx, rsAPI, api.KindNew, events, "test", remoteServer, api.DoNotSendToOtherServers, nil, false)
		}
		require.NoError(t, send(room.Events()...))
		require.NoError(t, send(live))

		info, err := internalAPI.DB.RoomInfo(ctx, room.ID)
		require.NoError(t, err)
		for ev, want := range map[*types.HeaderedEvent]bool{message: true, live: false} {
			rejected, err := internalAPI.DB.IsEventRejected(ctx, info.RoomNID, ev.EventID())
			require.NoError(t, err)
			require.Equal(t, want, rejected, string(ev.Content()))
		}
	})
}
