// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	fedapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/syncapi"
	syncstorage "codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// remoteStateFedAPI answers every state lookup with the given state.
type remoteStateFedAPI struct {
	fedapi.RoomserverFederationAPI
	state fclient.RespState
}

func (f *remoteStateFedAPI) LookupState(
	context.Context, spec.ServerName, spec.ServerName, string, string, gomatrixserverlib.RoomVersion,
) (gomatrixserverlib.StateResponse, error) {
	return &f.state, nil
}

// A room whose stored state lost a ban and reverted to an older topic and
// server ACL is repaired from another server's state, without losing changes
// that server doesn't have. Repeating the download repairs a stale sync API.
func TestPerformAdminDownloadState(t *testing.T) {
	public, ok := test.PrivateKeyA.Public().(ed25519.PublicKey)
	require.True(t, ok)
	onRemote := test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA)
	alice := test.NewUser(t, onRemote)
	bob := test.NewUser(t, onRemote)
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
	remote := &remoteStateFedAPI{}
	for _, ev := range room.CurrentState() {
		remote.state.StateEvents = append(remote.state.StateEvents, ev.JSON())
	}
	// The remote server lacks these: the repair must not take them back.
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
		rsAPI.SetFederationAPI(remote, &gomatrixserverlib.KeyRing{KeyDatabase: remoteKeys{public: public}})
		syncapi.AddPublicRoutes(processCtx, httputil.NewRouters(), cfg, cm, nats, nil, rsAPI, caches, caching.DisableMetrics, nil, nil)
		syncDB, err := syncstorage.NewSyncServerDatasource(processCtx.Context(), cm, &cfg.SyncAPI.Database)
		require.NoError(t, err)
		ctx := context.Background()
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, cloneRepairTestEvents(room.Events()), "test", "test", "test", nil, false))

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
		damageSync := func() {
			var damaged []*types.HeaderedEvent
			for _, ev := range room.CurrentState() {
				if !slices.Contains(repairedIDs, ev.EventID()) {
					damaged = append(damaged, ev)
				}
			}
			damaged = append(damaged, oldTopic, oldACL, oldVisibility)
			damaged = cloneRepairTestEvents(damaged)
			for i := range damaged {
				damaged[i] = ownWrapper(damaged[i])
			}
			require.NoError(t, syncDB.RepairRoomState(ctx, room.ID, latest.EventID(), damaged))
			require.True(t, syncHas(damagedIDs, repairedIDs)())
		}
		damageSync()
		damage(ctx, t, db, room, map[string]string{
			ban.EventID():           "",
			newTopic.EventID():      oldTopic.EventID(),
			newACL.EventID():        oldACL.EventID(),
			newVisibility.EventID(): oldVisibility.EventID(),
		})
		require.Empty(t, current(spec.MRoomMember, bob.ID))
		require.Equal(t, oldTopic.EventID(), current("m.room.topic", ""))

		sub, err := nc.SubscribeSync(cfg.Global.JetStream.Prefixed(jetstream.OutputRoomEvent))
		require.NoError(t, err)

		require.NoError(t, rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		bobID, err := spec.NewUserID(bob.ID, true)
		require.NoError(t, err)
		var membership api.QueryMembershipForUserResponse
		require.NoError(t, rsAPI.QueryMembershipForUser(ctx, &api.QueryMembershipForUserRequest{RoomID: room.ID, UserID: *bobID}, &membership))
		require.Equal(t, spec.Ban, membership.Membership, "the membership table must be repaired")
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
		require.Equal(t, latest.EventID(), out.RepairedState.LatestEventID)
		require.Eventually(t, syncHas(repairedIDs, damagedIDs), 10*time.Second, 10*time.Millisecond)

		var banned api.QueryServerBannedFromRoomResponse
		require.NoError(t, rsAPI.QueryServerBannedFromRoom(ctx, &api.QueryServerBannedFromRoomRequest{RoomID: room.ID, ServerName: "new.example"}, &banned))
		require.True(t, banned.Banned, "the repaired ACL must be in force")

		// The next event must build on the repaired state, not undo it.
		next := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "next"})
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{next}, "test", "test", "test", nil, false))
		require.Equal(t, ban.EventID(), current(spec.MRoomMember, bob.ID))
		require.Equal(t, newTopic.EventID(), current("m.room.topic", ""))

		// Local-only state must also survive the next state event, not just the
		// repaired snapshot.
		nextState := room.CreateEvent(t, alice, "m.room.canonical_alias", map[string]any{"alias": "#next:test"}, test.WithStateKey(""))
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{nextState}, "test", "test", "test", nil, false))
		require.Equal(t, name.EventID(), current("m.room.name", ""), "local-only state must survive later state resolution")
		require.Equal(t, avatar.EventID(), current("m.room.avatar", ""), "local-only state must survive later state resolution")

		// The roomserver has nothing left to repair, but the sync API does.
		damageSync()
		require.NoError(t, rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		require.Eventually(t, syncHas(repairedIDs, damagedIDs), 10*time.Second, 10*time.Millisecond)
	})
}

// ownWrapper copies an event's mutable wrapper, which the database subtests
// would otherwise share while running in parallel.
func ownWrapper(ev *types.HeaderedEvent) *types.HeaderedEvent {
	c := *ev
	c.StateKeyResolved = c.StateKey()
	return &c
}

// failingJetStream refuses every message.
// Switching availability rather than replacing the producer's client lets the
// background delivery worker retry safely while a test changes broker health.
type switchableJetStream struct {
	natsgo.JetStreamContext
	unavailable atomic.Bool
}

func (s *switchableJetStream) PublishMsg(msg *natsgo.Msg, opts ...natsgo.PubOpt) (*natsgo.PubAck, error) {
	if s.unavailable.Load() {
		return nil, errors.New("unavailable")
	}
	return s.JetStreamContext.PublishMsg(msg, opts...)
}

// A repair persists its output through a failed publish, doesn't make the latest
// event part of the state before itself, and reaches the sync API even if that
// doesn't have the latest event.
func TestDownloadStateLatestEvent(t *testing.T) {
	public, ok := test.PrivateKeyA.Public().(ed25519.PublicKey)
	require.True(t, ok)
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	start := time.Now()
	state := func(sec int, evType string, content map[string]any) *types.HeaderedEvent {
		return room.CreateAndInsert(t, alice, evType, content, test.WithStateKey(""), test.WithTimestamp(start.Add(time.Duration(sec)*time.Second)))
	}
	acl := func(denied string) map[string]any {
		return map[string]any{"allow": []string{"*"}, "deny": []string{denied}}
	}
	oldACL := state(1, "m.room.server_acl", acl("old.example"))
	newACL := state(2, "m.room.server_acl", acl("new.example"))
	oldTopic := state(3, "m.room.topic", map[string]any{"topic": "old"})
	remote := &remoteStateFedAPI{}
	for _, ev := range room.CurrentState() {
		remote.state.StateEvents = append(remote.state.StateEvents, ev.JSON())
	}
	newTopic := state(4, "m.room.topic", map[string]any{"topic": "new"})
	events := slices.Clone(room.Events())

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		nats := &jetstream.NATSInstance{}
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		db, err := storage.Open(processCtx.Context(), cm, &cfg.RoomServer.Database, caches)
		require.NoError(t, err)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, nats, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(remote, &gomatrixserverlib.KeyRing{KeyDatabase: remoteKeys{public: public}})
		syncapi.AddPublicRoutes(processCtx, httputil.NewRouters(), cfg, cm, nats, nil, rsAPI, caches, caching.DisableMetrics, nil, nil)
		syncDB, err := syncstorage.NewSyncServerDatasource(processCtx.Context(), cm, &cfg.SyncAPI.Database)
		require.NoError(t, err)
		ctx := context.Background()
		events := cloneRepairTestEvents(events)
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, events, "test", "test", "test", nil, false))

		current := func(evType string) string {
			ev, gerr := db.GetStateEvent(ctx, room.ID, evType, "")
			require.NoError(t, gerr)
			require.NotNil(t, ev)
			return ev.EventID()
		}
		syncHasTopic := func(want string) func() bool {
			return func() bool {
				ids, serr := syncDB.CurrentStateEventIDs(ctx, room.ID)
				return serr == nil && slices.Contains(ids, want)
			}
		}
		require.Eventually(t, syncHasTopic(newTopic.EventID()), 10*time.Second, 10*time.Millisecond)

		// This also makes the latest event part of the state before itself, as
		// repairs used to do.
		damage(ctx, t, db, room, map[string]string{newACL.EventID(): oldACL.EventID()})
		internalAPI, ok := rsAPI.(*internal.RoomserverInternalAPI)
		require.True(t, ok)
		producer := internalAPI.Inputer.OutputProducer
		js := &switchableJetStream{JetStreamContext: producer.JetStream}
		producer.JetStream = js

		// Make the ACL cache as stale as the damaged state.
		internalAPI.ACLs.OnServerACLUpdate(tables.StrippedEvent{
			RoomID: room.ID, EventType: "m.room.server_acl", ContentValue: string(oldACL.Content()),
		})
		newServerBanned := func() bool {
			var res api.QueryServerBannedFromRoomResponse
			require.NoError(t, rsAPI.QueryServerBannedFromRoom(ctx, &api.QueryServerBannedFromRoomRequest{RoomID: room.ID, ServerName: "new.example"}, &res))
			return res.Banned
		}

		js.unavailable.Store(true)
		require.Error(t, rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		// Publication follows commit. Even during a broker outage the stricter
		// committed ACL is enforced, and the durable output remains pending.
		require.Equal(t, newACL.EventID(), current("m.room.server_acl"))
		require.True(t, newServerBanned(), "the committed ACL must be in force despite a failed publish")
		pending, pendingErr := db.PendingRepairRooms(ctx)
		require.NoError(t, pendingErr)
		require.Contains(t, pending, room.ID)
		js.unavailable.Store(false)

		// The first repair takes the old topic from the remote server, the
		// second one from the first.
		for range 2 {
			require.NoError(t, rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
			require.Equal(t, newACL.EventID(), current("m.room.server_acl"))
			require.True(t, newServerBanned(), "the repaired ACL must be in force")
			require.Equal(t, newTopic.EventID(), current("m.room.topic"))
			var before api.QueryStateAndAuthChainResponse
			require.NoError(t, rsAPI.QueryStateAndAuthChain(ctx, &api.QueryStateAndAuthChainRequest{
				RoomID: room.ID, BeforeEventID: newTopic.EventID(),
			}, &before))
			var beforeIDs []string
			for _, ev := range before.StateEvents {
				beforeIDs = append(beforeIDs, ev.EventID())
			}
			require.Contains(t, beforeIDs, oldTopic.EventID())
			require.NotContains(t, beforeIDs, newTopic.EventID())
			require.Contains(t, beforeIDs, newACL.EventID())
		}

		// The sync API doesn't store a redaction whose target hasn't arrived.
		redaction := room.CreateEvent(t, alice, spec.MRoomRedaction, map[string]any{"redacts": "$unknown"}, test.WithRedacts("$unknown"))
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{redaction}, "test", "test", "test", nil, false))
		require.Equal(t, newTopic.EventID(), current("m.room.topic"), "the next event must build on the repaired state")
		require.Equal(t, newACL.EventID(), current("m.room.server_acl"))
		var damaged []*types.HeaderedEvent
		for _, ev := range events {
			if ev.StateKey() != nil && ev.EventID() != newTopic.EventID() && ev.EventID() != oldACL.EventID() {
				damaged = append(damaged, ownWrapper(ev))
			}
		}
		require.NoError(t, syncDB.RepairRoomState(ctx, room.ID, newTopic.EventID(), damaged))
		require.True(t, syncHasTopic(oldTopic.EventID())())
		require.NoError(t, rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		require.Eventually(t, syncHasTopic(newTopic.EventID()), 10*time.Second, 10*time.Millisecond)
		snapshot, err := syncDB.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer snapshot.Rollback() //nolint:errcheck
		_, err = snapshot.EventPositionInTopology(ctx, redaction.EventID())
		require.ErrorIs(t, err, sql.ErrNoRows)

		// A repair that leaves the room without an ACL must drop the cached one.
		noACLRemote := &remoteStateFedAPI{}
		for _, ev := range room.CurrentState() {
			if ev.Type() == "m.room.server_acl" {
				continue
			}
			noACLRemote.state.StateEvents = append(noACLRemote.state.StateEvents, ev.JSON())
		}
		rsAPI.SetFederationAPI(noACLRemote, &gomatrixserverlib.KeyRing{KeyDatabase: remoteKeys{public: public}})
		damage(ctx, t, db, room, map[string]string{newACL.EventID(): ""})
		noACL := func() bool {
			ev, gerr := db.GetStateEvent(ctx, room.ID, "m.room.server_acl", "")
			require.NoError(t, gerr)
			return ev == nil
		}
		require.True(t, noACL())
		require.True(t, newServerBanned())
		require.NoError(t, rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		require.True(t, noACL())
		require.False(t, newServerBanned(), "a repair leaving no ACL must drop the cached one")
	})
}

func cloneRepairTestEvents(events []*types.HeaderedEvent) []*types.HeaderedEvent {
	clones := make([]*types.HeaderedEvent, len(events))
	for i, ev := range events {
		copy := *ev
		clones[i] = &copy
	}
	return clones
}

// damage rewrites the current state and the state at the latest event, replacing
// each key of swap with its value, or dropping it if the value is "".
func damage(ctx context.Context, t *testing.T, db storage.Database, room *test.Room, swap map[string]string) {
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
	require.NoError(t, updater.SetCurrentStateSnapshotNID(nid))
	require.NoError(t, updater.Commit())
}
