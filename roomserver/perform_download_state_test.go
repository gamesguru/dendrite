// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"codefloe.com/pat-s/zendrite/federationapi"
	fedapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/syncapi"
	syncstorage "codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	syncapitypes "codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// sharedKey answers for every server with the public key of test.PrivateKeyA.
type sharedKey struct{ remoteKeys }

func (sharedKey) FetchKeys(
	_ context.Context, requests map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp,
) (map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult, error) {
	public, ok := test.PrivateKeyA.Public().(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("not an ed25519 key")
	}
	res := make(map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult, len(requests))
	for req := range requests {
		res[req] = gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(public)},
			ExpiredTS:    gomatrixserverlib.PublicKeyNotExpired,
			ValidUntilTS: spec.AsTimestamp(time.Now().Add(time.Hour)),
		}
	}
	return res, nil
}

// remoteStateFedAPI answers a lookup of the state at one event only, as a server
// which doesn't know any of our local-only events.
type remoteStateFedAPI struct {
	fedapi.RoomserverFederationAPI
	knownEvent string
	state      fclient.RespState
	// duringLookup, if set, runs before a lookup is answered.
	duringLookup func()
}

func (f *remoteStateFedAPI) LookupState(
	_ context.Context, _, _ spec.ServerName, _, eventID string, _ gomatrixserverlib.RoomVersion,
) (gomatrixserverlib.StateResponse, error) {
	if eventID != f.knownEvent {
		return nil, errors.New("unknown event " + eventID)
	}
	if f.duringLookup != nil {
		f.duringLookup()
	}
	return &f.state, nil
}

// downloadAdmin is a local administrator who is in none of the rooms.
const downloadAdmin = "@admin:test"

// sentEvents records the type and body of the events sent to each server.
type sentEvents struct {
	fclient.FederationClient
	mu   sync.Mutex
	sent map[spec.ServerName][]string
}

func (s *sentEvents) SendTransaction(_ context.Context, txn gomatrixserverlib.Transaction) (fclient.RespSend, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, pdu := range txn.PDUs {
		s.sent[txn.Destination] = append(s.sent[txn.Destination], gjson.GetBytes(pdu, "type").String()+" "+gjson.GetBytes(pdu, "content.body").String())
	}
	return fclient.RespSend{}, nil
}

func (s *sentEvents) to(server spec.ServerName) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent[server])
}

// State which never reached us is filled in from another server, and reaches the
// other components as it does for any other event: clients get it in their next
// incremental sync, and the server of a missing member gets our events. What we
// already have is kept, even where the other server disagrees.
func TestPerformAdminDownloadState(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t, test.WithSigningServer("other.example", "ed25519:other", test.PrivateKeyA))
	dave := test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	room.CreateAndInsert(t, dave, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(dave.ID))
	fork := room.Events()[len(room.Events())-1].EventID()

	// These are on a branch we never heard of.
	unheard := func(user *test.User, evType, stateKey string, content map[string]any) *types.HeaderedEvent {
		return room.CreateEvent(t, user, evType, content, test.WithStateKey(stateKey), test.WithPrevEvents(fork))
	}
	bobJoin := unheard(bob, spec.MRoomMember, bob.ID, map[string]any{"membership": spec.Join})
	topic := unheard(alice, spec.MRoomTopic, "", map[string]any{"topic": "missing"})
	acl := unheard(alice, "m.room.server_acl", "", map[string]any{"allow": []string{"*"}, "deny": []string{"banned.example"}})
	theirName := unheard(alice, spec.MRoomName, "", map[string]any{"name": "theirs"})
	missing := []string{bobJoin.EventID(), topic.EventID(), acl.EventID()}

	var remoteState fclient.RespState
	for _, ev := range append(room.CurrentState(), bobJoin, topic, acl, theirName) {
		remoteState.StateEvents = append(remoteState.StateEvents, ev.JSON())
	}
	ourName := room.CreateAndInsert(t, alice, spec.MRoomName, map[string]any{"name": "ours"}, test.WithStateKey(""))
	latest := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		ctx := t.Context()
		remote := &remoteStateFedAPI{knownEvent: latest.EventID(), state: remoteState}
		rig := newRoomRig(t, dbType, remote)
		syncapi.AddPublicRoutes(rig.processCtx, httputil.NewRouters(), rig.cfg, rig.cm, rig.nats, nil, rig.rsAPI, rig.caches, caching.DisableMetrics, nil, nil)
		syncDB, err := syncstorage.NewSyncServerDatasource(ctx, rig.cm, &rig.cfg.SyncAPI.Database)
		require.NoError(t, err)
		client := &sentEvents{sent: map[spec.ServerName][]string{}}
		fsAPI := federationapi.NewInternalAPI(rig.processCtx, rig.cfg, rig.cm, rig.nats, client, rig.rsAPI, rig.caches, nil, true)
		rig.send(room.Events()...)

		syncState := func() []string {
			ids, serr := syncDB.CurrentStateEventIDs(ctx, room.ID)
			require.NoError(t, serr)
			return ids
		}
		joinedServers := func() []spec.ServerName {
			var res fedapi.QueryJoinedHostServerNamesInRoomResponse
			require.NoError(t, fsAPI.QueryJoinedHostServerNamesInRoom(ctx, &fedapi.QueryJoinedHostServerNamesInRoomRequest{RoomID: room.ID}, &res))
			return res.ServerNames
		}
		maxPosition := func(snapshot syncstorage.DatabaseTransaction) syncapitypes.StreamPosition {
			pos, serr := snapshot.MaxStreamPositionForPDUs(ctx)
			require.NoError(t, serr)
			return pos
		}
		hasEvent := func(eventID string) func() bool {
			return func() bool {
				events, serr := syncDB.Events(ctx, []string{eventID})
				return serr == nil && len(events) == 1
			}
		}
		require.Eventually(t, hasEvent(latest.EventID()), 10*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool { return slices.Contains(joinedServers(), remoteServer) }, 10*time.Second, 10*time.Millisecond)
		require.NotContains(t, joinedServers(), spec.ServerName("other.example"))
		for _, id := range missing {
			require.NotContains(t, syncState(), id)
		}
		snapshot, err := syncDB.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		before := maxPosition(snapshot)
		require.NoError(t, snapshot.Rollback())

		_, nc := rig.nats.Prepare(rig.processCtx, &rig.cfg.Global.JetStream)
		output, err := nc.SubscribeSync(rig.cfg.Global.JetStream.Prefixed(jetstream.OutputRoomEvent))
		require.NoError(t, err)
		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(ctx, room.ID, downloadAdmin, remoteServer))

		requireState := func() {
			t.Helper()
			require.Equal(t, bobJoin.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID))
			require.Equal(t, topic.EventID(), rig.current(room.ID, spec.MRoomTopic, ""))
			require.Equal(t, acl.EventID(), rig.current(room.ID, "m.room.server_acl", ""))
			require.Equal(t, ourName.EventID(), rig.current(room.ID, spec.MRoomName, ""), "our own state must be kept")
			require.NotEmpty(t, rig.current(room.ID, spec.MRoomMember, dave.ID))
		}
		requireState()
		bobID, err := spec.NewUserID(bob.ID, true)
		require.NoError(t, err)
		var membership api.QueryMembershipForUserResponse
		require.NoError(t, rig.rsAPI.QueryMembershipForUser(ctx, &api.QueryMembershipForUserRequest{RoomID: room.ID, UserID: *bobID}, &membership))
		require.Equal(t, spec.Join, membership.Membership)
		var banned api.QueryServerBannedFromRoomResponse
		require.NoError(t, rig.rsAPI.QueryServerBannedFromRoom(ctx, &api.QueryServerBannedFromRoomRequest{RoomID: room.ID, ServerName: "banned.example"}, &banned))
		require.True(t, banned.Banned, "the downloaded ACL must be in force")

		// One local notification carries the state to the other components.
		msg, err := output.NextMsg(5 * time.Second)
		require.NoError(t, err)
		var out api.OutputEvent
		require.NoError(t, json.Unmarshal(msg.Data, &out))
		require.Equal(t, api.OutputTypeNewRoomEvent, out.Type)
		require.Equal(t, api.DoNotSendToOtherServers, out.NewRoomEvent.SendAsServer)
		_, err = output.NextMsg(200 * time.Millisecond)
		require.Error(t, err, "nothing else may be announced")

		require.Eventually(t, func() bool { return slices.Contains(joinedServers(), "other.example") }, 10*time.Second, 10*time.Millisecond)
		require.Eventually(t, hasEvent(out.NewRoomEvent.Event.EventID()), 10*time.Second, 10*time.Millisecond)
		for _, id := range append(missing, ourName.EventID()) {
			require.Contains(t, syncState(), id)
		}
		require.NotContains(t, syncState(), theirName.EventID())

		// A client which is already in the room gets just the missing state.
		snapshot, err = syncDB.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		filter := synctypes.DefaultStateFilter()
		deltas, _, err := snapshot.GetStateDeltas(ctx, &userapi.Device{UserID: dave.ID, ID: "test"},
			syncapitypes.Range{From: before, To: maxPosition(snapshot)}, dave.ID, &filter, rig.rsAPI)
		require.NoError(t, err)
		require.NoError(t, snapshot.Rollback())
		require.Len(t, deltas, 1)
		require.False(t, deltas[0].NewlyJoined)
		var delivered []string
		for _, ev := range deltas[0].StateEvents {
			delivered = append(delivered, ev.EventID())
		}
		require.ElementsMatch(t, missing, delivered)

		// The download must leave the room's graph at the last event known to peers.
		var state api.QueryLatestEventsAndStateResponse
		require.NoError(t, rig.rsAPI.QueryLatestEventsAndState(ctx, &api.QueryLatestEventsAndStateRequest{RoomID: room.ID}, &state))
		require.Equal(t, []string{latest.EventID()}, state.LatestEvents)
		require.Equal(t, state.LatestEvents, out.NewRoomEvent.LatestEventIDs)

		// The other server continues from the last event it knows.
		next := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "next"}, test.WithPrevEvents(latest.EventID()))
		rig.send(next)
		requireState()

		// Our next event reaches the missing member's server. No server gets the
		// event which came with the state.
		require.NoError(t, rig.rsAPI.QueryLatestEventsAndState(ctx, &api.QueryLatestEventsAndStateRequest{RoomID: room.ID}, &state))
		require.Equal(t, []string{next.EventID()}, state.LatestEvents)
		ours := room.CreateEvent(t, dave, "m.room.message", map[string]any{"body": "ours"}, test.WithPrevEvents(state.LatestEvents...))
		require.Equal(t, []string{next.EventID()}, ours.PrevEventIDs())
		rig.send(ours)
		requireState()
		for _, server := range []spec.ServerName{remoteServer, "other.example"} {
			require.Eventually(t, func() bool { return slices.Contains(client.to(server), "m.room.message ours") }, 10*time.Second, 10*time.Millisecond)
			require.NotContains(t, client.to(server), out.NewRoomEvent.Event.Type()+" ", "the event with the state must stay on this server")
		}

		// Nothing is missing here any more, but another download still restores a
		// sync API which lost its copy.
		require.NoError(t, syncDB.PurgeRoomState(ctx, room.ID))
		require.NotContains(t, syncState(), topic.EventID())
		remote.knownEvent = ours.EventID()
		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(ctx, room.ID, downloadAdmin, remoteServer))
		require.Eventually(t, func() bool {
			ids := syncState()
			return !slices.ContainsFunc(append(missing, ourName.EventID()), func(id string) bool { return !slices.Contains(ids, id) })
		}, 10*time.Second, 10*time.Millisecond)
	})
}

// The event of an earlier download is unknown to other servers, so repeating a
// download must ask for the state at the event before it.
func TestPerformAdminDownloadStateTwice(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	latest := room.Events()[len(room.Events())-1]
	state := func(evType string, content map[string]any) *types.HeaderedEvent {
		return room.CreateEvent(t, alice, evType, content, test.WithStateKey(""), test.WithPrevEvents(latest.EventID()))
	}
	topic := state(spec.MRoomTopic, map[string]any{"topic": "first"})
	name := state(spec.MRoomName, map[string]any{"name": "second"})

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		remote := &remoteStateFedAPI{knownEvent: latest.EventID()}
		for _, ev := range room.CurrentState() {
			remote.state.StateEvents = append(remote.state.StateEvents, ev.JSON())
		}
		rig := newRoomRig(t, dbType, remote)
		rig.send(room.Events()...)
		for _, ev := range []*types.HeaderedEvent{topic, name} {
			remote.state.StateEvents = append(remote.state.StateEvents, ev.JSON())
			require.NoError(t, rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, downloadAdmin, remoteServer))
			require.Equal(t, ev.EventID(), rig.current(room.ID, ev.Type(), ""))
		}
		require.Equal(t, topic.EventID(), rig.current(room.ID, spec.MRoomTopic, ""))
	})
}

// The other server can take minutes to answer. What happens in the room in the
// meantime must not be undone, nor replaced by that server's older state.
func TestPerformAdminDownloadStateKeepsConcurrentChanges(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	bob := test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	events := slices.Clone(room.Events())
	latest := events[len(events)-1]
	state := func(evType string, content map[string]any) *types.HeaderedEvent {
		return room.CreateEvent(t, alice, evType, content, test.WithStateKey(""), test.WithPrevEvents(latest.EventID()))
	}
	topic := state(spec.MRoomTopic, map[string]any{"topic": "missing"})
	oldName := state(spec.MRoomName, map[string]any{"name": "old"})
	initial := room.CurrentState()
	join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
	newName := room.CreateAndInsert(t, alice, spec.MRoomName, map[string]any{"name": "new"}, test.WithStateKey(""))

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		remote := &remoteStateFedAPI{knownEvent: latest.EventID()}
		for _, ev := range append(slices.Clone(initial), topic, oldName) {
			remote.state.StateEvents = append(remote.state.StateEvents, ev.JSON())
		}
		rig := newRoomRig(t, dbType, remote)
		rig.send(events...)
		remote.duringLookup = func() { rig.send(join, newName) }
		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, downloadAdmin, remoteServer))
		require.Equal(t, topic.EventID(), rig.current(room.ID, spec.MRoomTopic, ""))
		require.Equal(t, join.EventID(), rig.current(room.ID, spec.MRoomMember, bob.ID))
		require.Equal(t, newName.EventID(), rig.current(room.ID, spec.MRoomName, ""))

		// The downloaded state must survive later state resolution, not just
		// be patched into the current snapshot once.
		after := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "after"})
		rig.send(after)
		require.Equal(t, topic.EventID(), rig.current(room.ID, spec.MRoomTopic, ""))
	})
}

// A copy of an event with a bad signature is skipped, but must not hide a good
// copy of the same event later in the answer.
func TestPerformAdminDownloadStateSkipsOnlyBadCopies(t *testing.T) {
	alice := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	latest := room.Events()[len(room.Events())-1]
	state := func(evType string, content map[string]any) *types.HeaderedEvent {
		return room.CreateEvent(t, alice, evType, content, test.WithStateKey(""), test.WithPrevEvents(latest.EventID()))
	}
	topic := state(spec.MRoomTopic, map[string]any{"topic": "missing"})
	name := state(spec.MRoomName, map[string]any{"name": "badly signed"})
	badCopy := func(ev *types.HeaderedEvent) []byte {
		// The event ID does not depend on the signatures.
		bad, err := sjson.SetBytes(ev.JSON(), "signatures", map[string]any{
			string(remoteServer): map[string]string{"ed25519:remote": spec.Base64Bytes(make([]byte, ed25519.SignatureSize)).Encode()},
		})
		require.NoError(t, err)
		return bad
	}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		remote := &remoteStateFedAPI{knownEvent: latest.EventID()}
		for _, ev := range room.CurrentState() {
			remote.state.StateEvents = append(remote.state.StateEvents, ev.JSON())
		}
		remote.state.StateEvents = append(remote.state.StateEvents, badCopy(topic), topic.JSON(), badCopy(name))
		rig := newRoomRig(t, dbType, remote)
		rig.send(room.Events()...)
		require.NoError(t, rig.rsAPI.PerformAdminDownloadState(t.Context(), room.ID, downloadAdmin, remoteServer))
		require.Equal(t, topic.EventID(), rig.current(room.ID, spec.MRoomTopic, ""))
		require.Empty(t, rig.current(room.ID, spec.MRoomName, ""), "an event without a good copy must be skipped")
	})
}
