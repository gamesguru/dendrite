// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/syncapi"
	syncstorage "codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// A room whose stored state lost a ban and reverted to an older topic and
// server ACL is repaired from the state at an earlier event it already holds,
// without losing changes made after that event.
func TestPerformAdminRepairState(t *testing.T) {
	alice := test.NewUser(t)
	bob := test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	start := time.Now()
	at := func(sec int) func(string, any, string) *types.HeaderedEvent {
		return func(evType string, content any, stateKey string) *types.HeaderedEvent {
			ts := test.WithTimestamp(start.Add(time.Duration(sec) * time.Second))
			if evType == "m.room.message" {
				return room.CreateAndInsert(t, alice, evType, content, ts)
			}
			return room.CreateAndInsert(t, alice, evType, content, ts, test.WithStateKey(stateKey))
		}
	}
	room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
	acl := func(denied string) map[string]any {
		return map[string]any{"allow": []string{"*"}, "deny": []string{denied}}
	}

	oldTopic := at(1)("m.room.topic", map[string]any{"topic": "old"}, "")
	oldACL := at(1)("m.room.server_acl", acl("old.example"), "")
	oldVisibility := at(1)(spec.MRoomHistoryVisibility, map[string]any{"history_visibility": "shared"}, "")
	ban := at(2)(spec.MRoomMember, map[string]any{"membership": spec.Ban}, bob.ID)
	newTopic := at(2)("m.room.topic", map[string]any{"topic": "new"}, "")
	newACL := at(2)("m.room.server_acl", acl("new.example"), "")
	newVisibility := at(2)(spec.MRoomHistoryVisibility, map[string]any{"history_visibility": "joined"}, "")
	at(2)("m.room.avatar", map[string]any{"url": "mxc://test/before"}, "")
	good := at(3)("m.room.message", map[string]any{"body": "before the damage"}, "")
	// Set after the good event: the repair must not take it back.
	avatar := at(4)("m.room.avatar", map[string]any{"url": "mxc://test/after"}, "")
	name := at(4)("m.room.name", map[string]any{"name": "later"}, "")
	at(5)("m.room.message", map[string]any{"body": "latest"}, "")

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		nats := &jetstream.NATSInstance{}
		_, nc := nats.Prepare(processCtx, &cfg.Global.JetStream)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		db, err := storage.Open(processCtx.Context(), cm, &cfg.RoomServer.Database, caches)
		require.NoError(t, err)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, nats, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(nil, nil)
		syncapi.AddPublicRoutes(processCtx, httputil.NewRouters(), cfg, cm, nats, nil, rsAPI, caches, caching.DisableMetrics, nil, nil)
		syncDB, err := syncstorage.NewSyncServerDatasource(processCtx.Context(), cm, &cfg.SyncAPI.Database)
		require.NoError(t, err)
		ctx := context.Background()
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events(), "test", "test", "test", nil, false))

		current := func(evType, stateKey string) string {
			ev, gerr := db.GetStateEvent(ctx, room.ID, evType, stateKey)
			require.NoError(t, gerr)
			if ev == nil {
				return ""
			}
			return ev.EventID()
		}
		require.Equal(t, ban.EventID(), current(spec.MRoomMember, bob.ID))
		syncHas := func(want, unwanted []string) func() bool {
			return func() bool {
				ids, serr := syncDB.CurrentStateEventIDs(ctx, room.ID)
				if serr != nil {
					return false
				}
				for _, id := range want {
					if !slices.Contains(ids, id) {
						return false
					}
				}
				for _, id := range unwanted {
					if slices.Contains(ids, id) {
						return false
					}
				}
				return true
			}
		}
		repairedIDs := []string{ban.EventID(), newTopic.EventID(), newACL.EventID(), newVisibility.EventID()}
		damagedIDs := []string{oldTopic.EventID(), oldACL.EventID(), oldVisibility.EventID()}
		require.Eventually(t, syncHas(repairedIDs, damagedIDs), 10*time.Second, 10*time.Millisecond)
		latest := room.Events()[len(room.Events())-1]
		require.Eventually(t, func() bool {
			snapshot, serr := syncDB.NewDatabaseSnapshot(ctx)
			if serr != nil {
				return false
			}
			defer snapshot.Rollback() //nolint:errcheck
			_, serr = snapshot.EventPositionInTopology(ctx, latest.EventID())
			return serr == nil
		}, 10*time.Second, 10*time.Millisecond)
		require.NoError(t, syncDB.RepairRoomState(ctx, latest.EventID(), []*types.HeaderedEvent{oldTopic, oldACL, oldVisibility}, repairedIDs))
		require.True(t, syncHas(damagedIDs, repairedIDs)())
		damagedNID := damage(ctx, t, db, room, map[string]string{
			ban.EventID():           "",
			newTopic.EventID():      oldTopic.EventID(),
			newACL.EventID():        oldACL.EventID(),
			newVisibility.EventID(): oldVisibility.EventID(),
		}, true)
		require.Empty(t, current(spec.MRoomMember, bob.ID))
		require.Equal(t, oldTopic.EventID(), current("m.room.topic", ""))

		sub, err := nc.SubscribeSync(cfg.Global.JetStream.Prefixed(jetstream.OutputRoomEvent))
		require.NoError(t, err)

		dry, err := rsAPI.PerformAdminRepairState(ctx, room.ID, good.EventID(), true)
		require.NoError(t, err)
		require.Len(t, dry.Changes, 4)
		require.Empty(t, current(spec.MRoomMember, bob.ID), "a dry run must change nothing")
		snap, err := db.SnapshotNIDFromEventID(ctx, latest.EventID())
		require.NoError(t, err)
		require.Equal(t, damagedNID, snap, "a dry run must not update the latest event's snapshot")

		res, err := rsAPI.PerformAdminRepairState(ctx, room.ID, good.EventID(), false)
		require.NoError(t, err)
		require.Equal(t, dry.Changes, res.Changes)
		require.Equal(t, ban.EventID(), current(spec.MRoomMember, bob.ID))
		require.Equal(t, newTopic.EventID(), current("m.room.topic", ""))
		require.Equal(t, newACL.EventID(), current("m.room.server_acl", ""))
		require.Equal(t, newVisibility.EventID(), current(spec.MRoomHistoryVisibility, ""))
		require.Equal(t, name.EventID(), current("m.room.name", ""))
		require.Equal(t, avatar.EventID(), current("m.room.avatar", ""), "a newer value must not be taken back")

		msg, err := sub.NextMsg(5 * time.Second)
		require.NoError(t, err)
		var out api.OutputEvent
		require.NoError(t, json.Unmarshal(msg.Data, &out))
		require.Equal(t, api.OutputTypeRepairedState, out.Type, "no event may be announced as new")
		require.ElementsMatch(t, repairedIDs, out.RepairedState.AddsStateEventIDs)
		require.ElementsMatch(t, damagedIDs, out.RepairedState.RemovesStateEventIDs)
		require.Equal(t, gomatrixserverlib.HistoryVisibilityJoined, out.RepairedState.HistoryVisibility)
		require.Eventually(t, syncHas(repairedIDs, damagedIDs), 10*time.Second, 10*time.Millisecond)

		var banned api.QueryServerBannedFromRoomResponse
		require.NoError(t, rsAPI.QueryServerBannedFromRoom(ctx, &api.QueryServerBannedFromRoomRequest{RoomID: room.ID, ServerName: "new.example"}, &banned))
		require.True(t, banned.Banned, "the repaired ACL must be in force")

		// The next event must build on the repaired state, not undo it.
		next := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "next"})
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{next}, "test", "test", "test", nil, false))
		require.Equal(t, ban.EventID(), current(spec.MRoomMember, bob.ID))
		require.Equal(t, newTopic.EventID(), current("m.room.topic", ""))

		// Current state is correct, but a latest event can have a stale snapshot.
		// This repair has no aggregate state changes to announce, but the latest
		// event must still have its before-state fixed.
		damagedNID = damage(ctx, t, db, room, map[string]string{newTopic.EventID(): oldTopic.EventID()}, false)
		require.Equal(t, newTopic.EventID(), current("m.room.topic", ""))
		dry, err = rsAPI.PerformAdminRepairState(ctx, room.ID, good.EventID(), true)
		require.NoError(t, err)
		require.Empty(t, dry.Changes)
		snap, err = db.SnapshotNIDFromEventID(ctx, next.EventID())
		require.NoError(t, err)
		require.Equal(t, damagedNID, snap)
		again, err := rsAPI.PerformAdminRepairState(ctx, room.ID, good.EventID(), false)
		require.NoError(t, err)
		require.Empty(t, again.Changes)
		snap, err = db.SnapshotNIDFromEventID(ctx, next.EventID())
		require.NoError(t, err)
		require.NotEqual(t, damagedNID, snap, "the snapshot repair must be committed even without a current state change")
		var afterNext api.QueryStateAfterEventsResponse
		require.NoError(t, rsAPI.QueryStateAfterEvents(ctx, &api.QueryStateAfterEventsRequest{
			RoomID:       room.ID,
			PrevEventIDs: []string{next.EventID()},
			StateToFetch: []gomatrixserverlib.StateKeyTuple{{EventType: "m.room.topic", StateKey: ""}},
		}, &afterNext))
		require.Len(t, afterNext.StateEvents, 1)
		require.Equal(t, newTopic.EventID(), afterNext.StateEvents[0].EventID(), "events from this extremity must use the repaired topic")
	})
}

// damage rewrites the state at the latest event and optionally the current
// state, replacing each key of swap with its value, or dropping it if the
// value is "". It returns the damaged snapshot NID.
func damage(ctx context.Context, t *testing.T, db storage.Database, room *test.Room, swap map[string]string, damageCurrent bool) types.StateSnapshotNID {
	t.Helper()
	info, err := db.RoomInfo(ctx, room.ID)
	require.NoError(t, err)
	state := map[[2]string]string{}
	for _, ev := range room.Events() {
		if ev.StateKey() != nil {
			state[[2]string{ev.Type(), *ev.StateKey()}] = ev.EventID()
		}
	}
	var ids []string
	for _, id := range state {
		if replacement, ok := swap[id]; ok {
			id = replacement
		}
		if id != "" {
			ids = append(ids, id)
		}
	}
	entries, err := db.StateEntriesForEventIDs(ctx, ids, true)
	require.NoError(t, err)
	require.Len(t, entries, len(ids))

	updater, err := db.GetRoomUpdater(ctx, info)
	require.NoError(t, err)
	nid, err := updater.AddState(ctx, info.RoomNID, types.DeduplicateStateEntries(entries))
	require.NoError(t, err)
	for _, latest := range updater.LatestEvents() {
		require.NoError(t, updater.SetState(ctx, latest.EventNID, nid))
	}
	if damageCurrent {
		require.NoError(t, updater.SetCurrentStateSnapshotNID(nid))
	}
	require.NoError(t, updater.Commit())
	return nid
}
