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
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	fedapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/acls"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/storage/postgres"
	"codefloe.com/pat-s/zendrite/roomserver/storage/sqlite3"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// repairRig is a roomserver whose rooms can be repaired from a remote server.
type repairRig struct {
	t      *testing.T
	rsAPI  *internal.RoomserverInternalAPI
	db     storage.Database
	output *natsgo.Subscription
}

func newRepairRig(t *testing.T, dbType test.DBType, remote fedapi.RoomserverFederationAPI) *repairRig {
	t.Helper()
	public, ok := test.PrivateKeyA.Public().(ed25519.PublicKey)
	require.True(t, ok)
	cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
	t.Cleanup(closeDB)
	cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
	nats := &jetstream.NATSInstance{}
	_, nc := nats.Prepare(processCtx, &cfg.Global.JetStream)
	caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
	rsAPI, ok := roomserver.NewInternalAPI(processCtx, cfg, cm, nats, caches, caching.DisableMetrics).(*internal.RoomserverInternalAPI)
	require.True(t, ok)
	rsAPI.SetFederationAPI(remote, &gomatrixserverlib.KeyRing{KeyDatabase: remoteKeys{public: public}})
	output, err := nc.SubscribeSync(cfg.Global.JetStream.Prefixed(jetstream.OutputRoomEvent))
	require.NoError(t, err)
	return &repairRig{t: t, rsAPI: rsAPI, db: rsAPI.DB, output: output}
}

func (r *repairRig) send(events ...*types.HeaderedEvent) {
	r.t.Helper()
	require.NoError(r.t, api.SendEvents(context.Background(), r.rsAPI, api.KindNew, cloneRepairTestEvents(events), "test", "test", "test", nil, false))
}

func (r *repairRig) current(roomID, evType, stateKey string) string {
	r.t.Helper()
	ev, err := r.db.GetStateEvent(context.Background(), roomID, evType, stateKey)
	require.NoError(r.t, err)
	if ev == nil {
		return ""
	}
	return ev.EventID()
}

func (r *repairRig) stateBefore(roomID, eventID string) (ids []string) {
	r.t.Helper()
	var res api.QueryStateAndAuthChainResponse
	require.NoError(r.t, r.rsAPI.QueryStateAndAuthChain(context.Background(), &api.QueryStateAndAuthChainRequest{
		RoomID: roomID, BeforeEventID: eventID,
	}, &res))
	for _, ev := range res.StateEvents {
		ids = append(ids, ev.EventID())
	}
	return ids
}

// published returns the output since it was last called.
func (r *repairRig) published() (outputs []api.OutputEvent) {
	r.t.Helper()
	for {
		msg, err := r.output.NextMsg(500 * time.Millisecond)
		if err != nil {
			return outputs
		}
		var out api.OutputEvent
		require.NoError(r.t, json.Unmarshal(msg.Data, &out))
		outputs = append(outputs, out)
	}
}

// edit rewrites the room's current state and the state before each of its
// latest events.
func (r *repairRig) edit(roomID string, f func([]types.StateEntry) []types.StateEntry, latestToo bool) {
	r.t.Helper()
	ctx := context.Background()
	info, err := r.db.RoomInfo(ctx, roomID)
	require.NoError(r.t, err)
	entries := func(ids []string) []types.StateEntry {
		out, serr := r.db.StateEntriesForEventIDs(ctx, ids, true)
		require.NoError(r.t, serr)
		return types.DeduplicateStateEntries(f(out))
	}
	var state api.QueryLatestEventsAndStateResponse
	require.NoError(r.t, r.rsAPI.QueryLatestEventsAndState(ctx, &api.QueryLatestEventsAndStateRequest{RoomID: roomID}, &state))
	var currentIDs []string
	for _, ev := range state.StateEvents {
		currentIDs = append(currentIDs, ev.EventID())
	}
	before := map[string][]types.StateEntry{}
	for _, id := range state.LatestEvents {
		before[id] = entries(r.stateBefore(roomID, id))
	}
	updater, err := r.db.GetRoomUpdater(ctx, info)
	require.NoError(r.t, err)
	nid, err := updater.AddState(ctx, info.RoomNID, entries(currentIDs))
	require.NoError(r.t, err)
	require.NoError(r.t, updater.SetCurrentStateSnapshotNID(nid))
	if latestToo {
		for _, latest := range updater.LatestEvents() {
			nid, err = updater.AddState(ctx, info.RoomNID, before[latest.EventID])
			require.NoError(r.t, err)
			require.NoError(r.t, updater.SetState(ctx, latest.EventNID, nid))
		}
	}
	require.NoError(r.t, updater.Commit())
}

// remoteBranchesFedAPI answers a state lookup with the state before that event.
type remoteBranchesFedAPI struct {
	fedapi.RoomserverFederationAPI
	before map[string]*fclient.RespState
}

func (f *remoteBranchesFedAPI) LookupState(
	_ context.Context, _, _ spec.ServerName, _, eventID string, _ gomatrixserverlib.RoomVersion,
) (gomatrixserverlib.StateResponse, error) {
	return f.before[eventID], nil
}

func respState(events ...*types.HeaderedEvent) *fclient.RespState {
	state := &fclient.RespState{}
	for _, ev := range events {
		state.StateEvents = append(state.StateEvents, ev.JSON())
	}
	return state
}

func remoteUser(t *testing.T) *test.User {
	return test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
}

// State the remote server lacks survives a repair. It must also survive the next
// state event, whose state is calculated from the repaired latest events.
func TestRepairedStateSurvivesNextStateEvent(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	start := time.Now()
	state := func(sec int, evType string, content map[string]any) *types.HeaderedEvent {
		return room.CreateAndInsert(t, alice, evType, content, test.WithStateKey(""), test.WithTimestamp(start.Add(time.Duration(sec)*time.Second)))
	}
	state(1, "m.room.avatar", map[string]any{"url": "mxc://test/before"})
	remote := &remoteStateFedAPI{state: *respState(room.CurrentState()...)}
	avatar := state(2, "m.room.avatar", map[string]any{"url": "mxc://test/after"})
	name := state(3, "m.room.name", map[string]any{"name": "local"})
	room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"}, test.WithTimestamp(start.Add(4*time.Second)))
	next := room.CreateEvent(t, alice, "m.room.topic", map[string]any{"topic": "next"}, test.WithStateKey(""), test.WithTimestamp(start.Add(5*time.Second)))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		rig := newRepairRig(t, dbType, remote)
		rig.send(room.Events()...)
		check := func(when string) {
			t.Helper()
			require.Equal(t, name.EventID(), rig.current(room.ID, "m.room.name", ""), "name %s", when)
			require.Equal(t, avatar.EventID(), rig.current(room.ID, "m.room.avatar", ""), "avatar %s", when)
		}
		check("before the repair")
		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(context.Background(), room.ID, alice.ID, remoteServer))
		check("after the repair")
		rig.send(next)
		check("after the next state event")
	})
}

// A committed repair retains its invite retirement through a broker outage.
// Recovery delivers it without repeating the administrative repair.
func TestRepairFailedPublishRecoversInviteRetirement(t *testing.T) {
	alice := remoteUser(t)
	charlie := test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	invite := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(charlie.ID))
	ban := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(charlie.ID))
	remoteEvents := slices.DeleteFunc(room.CurrentState(), func(ev *types.HeaderedEvent) bool { return ev.StateKeyEquals(charlie.ID) })
	remote := &remoteStateFedAPI{state: *respState(append(remoteEvents, ban)...)}
	room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		rig := newRepairRig(t, dbType, remote)
		rig.send(room.Events()...)
		rig.published()

		producer := rig.rsAPI.Inputer.OutputProducer
		js := &switchableJetStream{JetStreamContext: producer.JetStream}
		js.unavailable.Store(true)
		producer.JetStream = js
		require.Error(t, rig.rsAPI.PerformAdminDownloadState(context.Background(), room.ID, alice.ID, remoteServer))
		require.Equal(t, ban.EventID(), rig.current(room.ID, spec.MRoomMember, charlie.ID))
		pending, err := rig.db.PendingRepairRooms(t.Context())
		require.NoError(t, err)
		require.Contains(t, pending, room.ID)
		require.Empty(t, rig.published(), "unpublished output stays in the outbox")
		js.unavailable.Store(false)

		// The background recovery also covers quiet rooms and process startup.
		require.Eventually(t, func() bool {
			pending, err = rig.db.PendingRepairRooms(t.Context())
			return err == nil && !slices.Contains(pending, room.ID)
		}, 15*time.Second, 20*time.Millisecond)
		outputs := rig.published()
		require.Len(t, outputs, 1)
		require.Equal(t, api.OutputTypeRepairedState, outputs[0].Type)
		require.Len(t, outputs[0].RepairedState.RetireInviteEvents, 1)
		require.Equal(t, invite.EventID(), outputs[0].RepairedState.RetireInviteEvents[0].EventID)
		require.True(t, outputs[0].RepairedState.RetireInviteEvents[0].Repaired)
	})
}

// When a latest state event has no before-state snapshot, repair must restore a
// known predecessor rather than report the event's own value as its before-state.
func TestRepairLatestStateEventWithoutBeforeSnapshot(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	oldTopic := room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "old"}, test.WithStateKey(""))
	remote := &remoteStateFedAPI{state: *respState(room.CurrentState()...)}
	latest := room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "new"}, test.WithStateKey(""))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		rig := newRepairRig(t, dbType, remote)
		rig.send(room.Events()...)
		info, err := rig.db.RoomInfo(context.Background(), room.ID)
		require.NoError(t, err)
		updater, err := rig.db.GetRoomUpdater(context.Background(), info)
		require.NoError(t, err)
		for _, ev := range updater.LatestEvents() {
			if ev.EventID == latest.EventID() {
				require.NoError(t, updater.SetState(context.Background(), ev.EventNID, 0))
			}
		}
		require.NoError(t, updater.Commit())

		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(context.Background(), room.ID, alice.ID, remoteServer))
		require.Equal(t, latest.EventID(), rig.current(room.ID, "m.room.topic", ""))
		before := rig.stateBefore(room.ID, latest.EventID())
		require.NotContains(t, before, latest.EventID(), "state before an event must not contain the event's own value")
		require.Contains(t, before, oldTopic.EventID())
	})
}

// A repair of a room with two branches fixes both, without making what happened
// on one of them part of the other one's history.
func TestRepairKeepsBranchesApart(t *testing.T) {
	alice, bob := remoteUser(t), remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
	ban := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(bob.ID))
	base, fork := room.CurrentState(), ban.EventID()
	branch := func(evType string, content map[string]any) (state, latest *types.HeaderedEvent) {
		state = room.CreateEvent(t, alice, evType, content, test.WithStateKey(""), test.WithPrevEvents(fork))
		return state, room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": evType}, test.WithPrevEvents(state.EventID()))
	}
	topic, topicLatest := branch("m.room.topic", map[string]any{"topic": "a"})
	name, nameLatest := branch("m.room.name", map[string]any{"name": "b"})
	remote := &remoteBranchesFedAPI{before: map[string]*fclient.RespState{
		topicLatest.EventID(): respState(append(slices.Clone(base), topic)...),
		nameLatest.EventID():  respState(append(slices.Clone(base), name)...),
	}}
	next := room.CreateEvent(t, alice, "m.room.avatar", map[string]any{"url": "mxc://test/next"}, test.WithStateKey(""),
		test.WithPrevEvents(topicLatest.EventID(), nameLatest.EventID()))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		rig := newRepairRig(t, dbType, remote)
		rig.send(append(room.Events(), topic, topicLatest, name, nameLatest)...)
		entry, err := rig.db.StateEntriesForEventIDs(context.Background(), []string{ban.EventID()}, true)
		require.NoError(t, err)
		rig.edit(room.ID, func(state []types.StateEntry) []types.StateEntry {
			return slices.DeleteFunc(state, func(e types.StateEntry) bool { return e == entry[0] })
		}, true)
		require.Empty(t, rig.current(room.ID, spec.MRoomMember, bob.ID))
		require.NotContains(t, rig.stateBefore(room.ID, topicLatest.EventID()), ban.EventID())

		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(context.Background(), room.ID, alice.ID, remoteServer))
		check := func(when string) {
			t.Helper()
			require.Equal(t, ban.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID), "ban %s", when)
			require.Equal(t, topic.EventID(), rig.current(room.ID, "m.room.topic", ""), "topic %s", when)
			require.Equal(t, name.EventID(), rig.current(room.ID, "m.room.name", ""), "name %s", when)
		}
		check("after the repair")
		before := rig.stateBefore(room.ID, topicLatest.EventID())
		require.Contains(t, before, ban.EventID())
		require.Contains(t, before, topic.EventID())
		require.NotContains(t, before, name.EventID(), "the name was set on the other branch")
		before = rig.stateBefore(room.ID, nameLatest.EventID())
		require.Contains(t, before, ban.EventID())
		require.Contains(t, before, name.EventID())
		require.NotContains(t, before, topic.EventID(), "the topic was set on the other branch")

		rig.send(next)
		check("after the next state event")
	})
}

// If the room has state that is on none of its branches, a repair must keep it,
// also when the next event's state is calculated from them.
func TestRepairKeepsStateOnNoBranch(t *testing.T) {
	alice, bob := remoteUser(t), remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	fork := room.Events()[len(room.Events())-1].EventID()
	message := func(body string) *types.HeaderedEvent {
		return room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": body}, test.WithPrevEvents(fork))
	}
	one, two := message("one"), message("two")
	bobJoin := room.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID), test.WithPrevEvents(fork))
	next := room.CreateEvent(t, alice, "m.room.topic", map[string]any{"topic": "next"}, test.WithStateKey(""), test.WithPrevEvents(one.EventID(), two.EventID()))
	remote := &remoteStateFedAPI{state: *respState(room.CurrentState()...)}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		ctx := context.Background()
		rig := newRepairRig(t, dbType, remote)
		rig.send(append(room.Events(), one, two)...)
		require.NoError(t, api.SendEvents(ctx, rig.rsAPI, api.KindOutlier, cloneRepairTestEvents([]*types.HeaderedEvent{bobJoin}), "test", "test", "test", nil, false))
		entry, err := rig.db.StateEntriesForEventIDs(ctx, []string{bobJoin.EventID()}, true)
		require.NoError(t, err)
		rig.edit(room.ID, func(state []types.StateEntry) []types.StateEntry { return append(state, entry...) }, false)
		require.Equal(t, bobJoin.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID))

		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		require.Equal(t, bobJoin.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID), "after the repair")
		rig.send(next)
		require.Equal(t, bobJoin.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID), "after the next state event")
	})
}

// State on no branch must be kept without putting the state of one branch
// into the history of another.
func TestRepairKeepsBranchesApartWithStateOnNoBranch(t *testing.T) {
	alice, bob, eve := remoteUser(t), remoteUser(t), remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
	ban := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(bob.ID))
	base, fork := room.CurrentState(), ban.EventID()
	branch := func(evType string, content map[string]any) (state, latest *types.HeaderedEvent) {
		state = room.CreateEvent(t, alice, evType, content, test.WithStateKey(""), test.WithPrevEvents(fork))
		return state, room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": evType}, test.WithPrevEvents(state.EventID()))
	}
	topic, topicLatest := branch("m.room.topic", map[string]any{"topic": "a"})
	name, nameLatest := branch("m.room.name", map[string]any{"name": "b"})
	remote := &remoteBranchesFedAPI{before: map[string]*fclient.RespState{
		topicLatest.EventID(): respState(append(slices.Clone(base), topic)...),
		nameLatest.EventID():  respState(append(slices.Clone(base), name)...),
	}}
	// eveJoin is on no branch and only in the room's current state.
	eveJoin := room.CreateEvent(t, eve, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(eve.ID), test.WithPrevEvents(fork))
	next := room.CreateEvent(t, alice, "m.room.avatar", map[string]any{"url": "mxc://test/next"}, test.WithStateKey(""),
		test.WithPrevEvents(topicLatest.EventID(), nameLatest.EventID()))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		ctx := context.Background()
		rig := newRepairRig(t, dbType, remote)
		rig.send(append(room.Events(), topic, topicLatest, name, nameLatest)...)
		require.NoError(t, api.SendEvents(ctx, rig.rsAPI, api.KindOutlier, cloneRepairTestEvents([]*types.HeaderedEvent{eveJoin}), "test", "test", "test", nil, false))
		entry, err := rig.db.StateEntriesForEventIDs(ctx, []string{eveJoin.EventID()}, true)
		require.NoError(t, err)
		rig.edit(room.ID, func(state []types.StateEntry) []types.StateEntry { return append(state, entry...) }, false)
		require.Equal(t, eveJoin.EventID(), rig.current(room.ID, spec.MRoomMember, eve.ID))

		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(ctx, room.ID, alice.ID, remoteServer))
		check := func(when string) {
			t.Helper()
			require.Equal(t, eveJoin.EventID(), rig.current(room.ID, spec.MRoomMember, eve.ID), "eve %s", when)
			require.Equal(t, topic.EventID(), rig.current(room.ID, "m.room.topic", ""), "topic %s", when)
			require.Equal(t, name.EventID(), rig.current(room.ID, "m.room.name", ""), "name %s", when)
		}
		check("after the repair")
		before := rig.stateBefore(room.ID, topicLatest.EventID())
		require.Contains(t, before, topic.EventID())
		require.NotContains(t, before, name.EventID(), "the name was set on the other branch")
		before = rig.stateBefore(room.ID, nameLatest.EventID())
		require.Contains(t, before, name.EventID())
		require.NotContains(t, before, topic.EventID(), "the topic was set on the other branch")

		rig.send(next)
		check("after the next state event")
	})
}

// A partial-state resync of a room with two latest events must give both of them
// the members only the resync knows. Otherwise the next join evicts them.
func TestResyncRepairsAllLatestEvents(t *testing.T) {
	alice, bob, dave := test.NewUser(t), test.NewUser(t), test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	fork := room.Events()[len(room.Events())-1].EventID()
	message := func(body string) *types.HeaderedEvent {
		return room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": body}, test.WithPrevEvents(fork))
	}
	one, two := message("one"), message("two")
	bobJoin := room.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
	daveJoin := room.CreateEvent(t, dave, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(dave.ID),
		test.WithPrevEvents(one.EventID(), two.EventID()))
	stateIDs := []string{bobJoin.EventID()}
	for _, ev := range room.CurrentState() {
		stateIDs = append(stateIDs, ev.EventID())
	}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		ctx := context.Background()
		rig := newRepairRig(t, dbType, nil)
		rig.send(append(room.Events(), one, two)...)
		require.NoError(t, api.SendEvents(ctx, rig.rsAPI, api.KindOutlier, cloneRepairTestEvents([]*types.HeaderedEvent{bobJoin}), "test", "test", "test", nil, false))
		require.NoError(t, rig.rsAPI.UpdateCurrentStateAfterResync(ctx, room.ID, stateIDs, nil, []string{one.EventID(), two.EventID()}))
		require.Equal(t, bobJoin.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID))

		rig.send(daveJoin)
		require.Equal(t, daveJoin.EventID(), rig.current(room.ID, spec.MRoomMember, dave.ID))
		require.Equal(t, bobJoin.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID), "the next join must not evict a member")
	})
}

// failRepairCommitSQL makes PostgreSQL return an error for a repair's commit.
const failRepairCommitSQL = `CREATE FUNCTION fail_repair_commit() RETURNS trigger AS $$
	BEGIN RAISE EXCEPTION 'forced repair commit failure'; END; $$ LANGUAGE plpgsql;
	CREATE CONSTRAINT TRIGGER fail_repair_commit AFTER INSERT ON roomserver_repair_output
	DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_repair_commit()`

// PostgreSQL rejects the repair at deferred commit, after every repair write
// has succeeded. SQLite rejects the final insert in its atomic write group.
// Neither failure may expose state or invite operations downstream.
func TestRepairCommitFailurePublishesNothing(t *testing.T) {
	alice := remoteUser(t)
	bob := test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	invite := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(bob.ID))
	ban := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Ban}, test.WithStateKey(bob.ID))
	remoteEvents := slices.DeleteFunc(room.CurrentState(), func(ev *types.HeaderedEvent) bool { return ev.StateKeyEquals(bob.ID) })
	remote := &remoteStateFedAPI{state: *respState(append(remoteEvents, ban)...)}
	room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		rig := newRepairRig(t, dbType, remote)
		rig.send(room.Events()...)
		rig.published()
		var raw *sql.DB
		switch db := rig.db.(type) {
		case *postgres.Database:
			raw = db.DB
			_, err := raw.ExecContext(t.Context(), failRepairCommitSQL)
			require.NoError(t, err)
		case *sqlite3.Database:
			raw = db.DB
			_, err := raw.ExecContext(t.Context(), `CREATE TRIGGER fail_repair_commit AFTER INSERT ON roomserver_repair_output
			BEGIN SELECT RAISE(ABORT, 'forced repair commit failure'); END`)
			require.NoError(t, err)
		default:
			t.Fatalf("unexpected database %T", rig.db)
		}
		err := rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, alice.ID, remoteServer)
		require.ErrorContains(t, err, "forced repair commit failure")
		require.Equal(t, invite.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID))
		pending, err := rig.db.PendingRepairRooms(t.Context())
		require.NoError(t, err)
		require.Empty(t, pending)
		require.Empty(t, rig.published(), "failed commits must publish no repair or invite retirement")
		drop := "DROP TRIGGER fail_repair_commit"
		if dbType == test.DBTypePostgres {
			drop += " ON roomserver_repair_output"
		}
		_, err = raw.ExecContext(t.Context(), drop)
		require.NoError(t, err)
		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, alice.ID, remoteServer))
		require.Equal(t, ban.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID))
		require.Len(t, rig.published(), 1)
	})
}

// The cached server ACL must end up matching the committed state, also if it could
// not be read right after a repair or if the repair's commit returned an error, in
// which case the repair itself must not be assumed to have been stored.
func TestServerACLIsRefreshedAfterFailure(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	acl := func(denied string) map[string]any {
		return map[string]any{"allow": []string{"*"}, "deny": []string{denied}}
	}
	old := room.CreateEvent(t, alice, acls.MRoomServerACL, acl("old.example"), test.WithStateKey(""))
	committed := room.CreateAndInsert(t, alice, acls.MRoomServerACL, acl("committed.example"), test.WithStateKey(""))
	remoteEvents := slices.DeleteFunc(room.CurrentState(), func(ev *types.HeaderedEvent) bool { return ev.Type() == acls.MRoomServerACL })
	assumed := room.CreateEvent(t, alice, acls.MRoomServerACL, acl("assumed.example"), test.WithStateKey(""))
	remote := &remoteStateFedAPI{state: *respState(append(remoteEvents, assumed)...)}
	room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})

	for name, fail := range map[string]func(*testing.T, *repairRig){
		"refresh failed": func(t *testing.T, rig *repairRig) {
			info, err := rig.db.RoomInfo(t.Context(), room.ID)
			require.NoError(t, err)
			updater, err := rig.db.GetRoomUpdater(t.Context(), info)
			require.NoError(t, err)
			require.NoError(t, updater.Atomically(func() error {
				return updater.StoreRepairACL(t.Context(), room.ID)
			}))
			require.NoError(t, updater.Commit())
			canceled, cancel := context.WithCancelCause(t.Context())
			cancel(errors.New("the database went away"))
			require.Error(t, rig.rsAPI.RefreshServerACL(canceled, room.ID))
			pending, err := rig.db.PendingRepairACLRooms(t.Context())
			require.NoError(t, err)
			require.Contains(t, pending, room.ID)
		},
		"commit returned an error": func(t *testing.T, rig *repairRig) {
			db, ok := rig.db.(*postgres.Database)
			if !ok {
				t.Skip("SQLite has no connection to lose")
			}
			_, err := db.DB.ExecContext(t.Context(), failRepairCommitSQL)
			require.NoError(t, err)
			require.ErrorContains(t, rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, alice.ID, remoteServer), "forced repair commit failure")
		},
	} {
		t.Run(name, func(t *testing.T) {
			test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
				rig := newRepairRig(t, dbType, remote)
				rig.send(room.Events()...)
				cache := rig.rsAPI.ACLs
				cache.OnServerACLUpdate(tables.StrippedEvent{
					RoomID: room.ID, EventType: acls.MRoomServerACL, ContentValue: string(old.Content()),
				})
				fail(t, rig)
				require.Eventually(t, func() bool {
					return cache.IsServerBannedFromRoom("committed.example", room.ID)
				}, 15*time.Second, 20*time.Millisecond, "the ACL in the committed state must be in force")
				require.False(t, cache.IsServerBannedFromRoom("old.example", room.ID))
				require.False(t, cache.IsServerBannedFromRoom("assumed.example", room.ID), "a repair which was not stored must not be applied")
				require.Equal(t, committed.EventID(), rig.current(room.ID, acls.MRoomServerACL, ""))
				require.Eventually(t, func() bool {
					pending, pendingErr := rig.db.PendingRepairACLRooms(t.Context())
					return pendingErr == nil && !slices.Contains(pending, room.ID)
				}, 15*time.Second, 20*time.Millisecond, "the reconciled room must leave the retry queue")
			})
		})
	}
}

// A commit can be stored although it returned an error, if the connection is lost
// before PostgreSQL confirms it. Later output must not overtake that repair.
func TestRepairWithLostCommitConfirmationIsNotOvertaken(t *testing.T) {
	alice := remoteUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	topic := room.CreateEvent(t, alice, "m.room.topic", map[string]any{"topic": "repaired"}, test.WithStateKey(""))
	remote := &remoteStateFedAPI{state: *respState(append(room.CurrentState(), topic)...)}
	latest := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})
	before := slices.Clone(room.Events())
	later := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "later"})
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		if dbType != test.DBTypePostgres {
			t.Skip("SQLite has no connection to lose")
		}
		rig := newRepairRig(t, dbType, remote)
		rig.send(before...)
		rig.published()
		db, ok := rig.db.(*postgres.Database)
		require.True(t, ok)
		_, err := db.DB.ExecContext(t.Context(), failRepairCommitSQL)
		require.NoError(t, err)
		require.ErrorContains(t, rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, alice.ID, remoteServer), "forced repair commit failure")
		_, err = db.DB.ExecContext(t.Context(), "DROP TRIGGER fail_repair_commit ON roomserver_repair_output")
		require.NoError(t, err)

		// Store the notice, as if the commit had gone through after all.
		notice, err := json.Marshal([]api.OutputEvent{{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{
			RoomID: room.ID, LatestEventID: latest.EventID(), StateEventIDs: []string{topic.EventID()},
		}}})
		require.NoError(t, err)
		_, err = db.DB.ExecContext(t.Context(), "INSERT INTO roomserver_repair_output (room_id, output_json) VALUES ($1, $2)", room.ID, string(notice))
		require.NoError(t, err)
		rig.send(later)

		var types []api.OutputType
		for _, output := range rig.published() {
			types = append(types, output.Type)
		}
		require.Equal(t, []api.OutputType{api.OutputTypeRepairedState, api.OutputTypeNewRoomEvent}, types)
	})
}
