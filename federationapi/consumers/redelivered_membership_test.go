// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/queue"
	"codefloe.com/pat-s/zendrite/federationapi/statistics"
	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
	"codefloe.com/pat-s/zendrite/test"
)

// joinedHostStore keeps the joined hosts of one room, as the database does.
type joinedHostStore struct {
	storage.Database
	hosts    map[string]spec.ServerName
	removed  map[string]bool
	progress map[string]uint64
	rewrites map[string]bool
}

func (s *joinedHostStore) RewriteRoom(ctx context.Context, roomID, eventID string, hosts []types.JoinedHost, sequence uint64) ([]types.JoinedHost, error) {
	if s.rewrites[eventID] {
		return s.GetJoinedHosts(ctx, roomID)
	}
	old, err := s.UpdateRoom(ctx, roomID, hosts, nil, nil, true, sequence)
	if err == nil {
		if s.rewrites == nil {
			s.rewrites = make(map[string]bool)
		}
		s.rewrites[eventID] = true
	}
	return old, err
}

func (s *joinedHostStore) UpdateRoom(_ context.Context, _ string, add []types.JoinedHost, remove, keepRemoved []string, purge bool, sequence uint64) (old []types.JoinedHost, err error) {
	for id, name := range s.hosts {
		old = append(old, types.JoinedHost{MemberEventID: id, ServerName: name})
	}
	if s.removed == nil {
		s.removed = make(map[string]bool)
	}
	if s.progress == nil {
		s.progress = make(map[string]uint64)
	}
	remove = slices.DeleteFunc(remove, func(id string) bool { return s.progress[id] > sequence })
	for _, host := range add {
		s.progress[host.MemberEventID] = max(sequence, s.progress[host.MemberEventID])
	}
	if purge {
		newIDs := make(map[string]bool, len(add))
		for _, host := range add {
			newIDs[host.MemberEventID] = true
		}
		for id := range s.hosts {
			if !newIDs[id] {
				s.removed[id] = true
			}
		}
		clear(s.hosts)
		for _, host := range add {
			if s.removed[host.MemberEventID] && slices.Contains(keepRemoved, host.MemberEventID) {
				continue
			}
			delete(s.removed, host.MemberEventID)
			s.hosts[host.MemberEventID] = host.ServerName
		}
	} else {
		for _, id := range remove {
			s.removed[id] = true
		}
		for _, host := range add {
			if s.removed[host.MemberEventID] && slices.Contains(keepRemoved, host.MemberEventID) {
				continue
			}
			delete(s.removed, host.MemberEventID)
			s.hosts[host.MemberEventID] = host.ServerName
		}
		for _, id := range remove {
			delete(s.hosts, id)
		}
	}
	return old, nil
}

func (s *joinedHostStore) GetJoinedHosts(_ context.Context, _ string) ([]types.JoinedHost, error) {
	var hosts []types.JoinedHost
	for id, name := range s.hosts {
		hosts = append(hosts, types.JoinedHost{MemberEventID: id, ServerName: name})
	}
	return hosts, nil
}

func (s *joinedHostStore) names() (names []string) {
	for _, name := range s.hosts {
		names = append(names, string(name))
	}
	slices.Sort(names)
	return names
}

// storedEventsRoomserverAPI knows the given events.
type storedEventsRoomserverAPI struct {
	api.FederationRoomserverAPI
	events []*rstypes.HeaderedEvent
}

func (f *storedEventsRoomserverAPI) QueryEventsByID(_ context.Context, req *api.QueryEventsByIDRequest, res *api.QueryEventsByIDResponse) error {
	for _, ev := range f.events {
		if slices.Contains(req.EventIDs, ev.EventID()) {
			res.Events = append(res.Events, ev)
		}
	}
	return nil
}

func (f *storedEventsRoomserverAPI) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

// currentStateRoomserverAPI also knows the room's current state.
type currentStateRoomserverAPI struct {
	storedEventsRoomserverAPI
	current []*rstypes.HeaderedEvent
}

func (f *currentStateRoomserverAPI) QueryLatestEventsAndState(_ context.Context, req *api.QueryLatestEventsAndStateRequest, res *api.QueryLatestEventsAndStateResponse) error {
	if !req.AfterPendingUpdate {
		return errors.New("the state can predate output which was already received")
	}
	if len(req.StateToFetch) == 0 && len(f.current) == 0 {
		return errors.New("unexpected full-state lookup without current room state")
	}
	res.RoomExists = len(f.current) > 0
	for _, ev := range f.current {
		if len(req.StateToFetch) == 0 || slices.Contains(req.StateToFetch, gomatrixserverlib.StateKeyTuple{EventType: ev.Type(), StateKey: *ev.StateKey()}) {
			res.StateEvents = append(res.StateEvents, ev)
		}
	}
	return nil
}

func (f *currentStateRoomserverAPI) QueryRoomInfo(context.Context, spec.RoomID) (*rstypes.RoomInfo, error) {
	// A non-nil result keeps an unexpected processMessage failure from being
	// mistaken for a purged-room fallback and silently acknowledged.
	return &rstypes.RoomInfo{RoomVersion: gomatrixserverlib.RoomVersionV10}, nil
}

func (f *currentStateRoomserverAPI) IsRoomPartialState(context.Context, rstypes.RoomNID) (bool, error) {
	return false, nil
}

// deliverOutput hands output to the consumer as its delivery-th delivery.
func deliverOutput(t *testing.T, consumer *OutputRoomEventConsumer, delivery int, output api.OutputEvent) bool {
	t.Helper()
	return deliverSequencedOutput(t, consumer, delivery, 1, output)
}

func deliverSequencedOutput(t *testing.T, consumer *OutputRoomEventConsumer, delivery int, sequence uint64, output api.OutputEvent) bool {
	t.Helper()
	data, err := json.Marshal(output)
	require.NoError(t, err)
	msg := &nats.Msg{
		Data: data, Header: nats.Header{}, Sub: &nats.Subscription{},
		Reply: fmt.Sprintf("$JS.ACK.stream.consumer.%d.%d.1.1.0", delivery, sequence),
	}
	msg.Header.Set(jetstream.RoomEventType, string(output.Type))
	return consumer.onMessage(t.Context(), []*nats.Msg{msg})
}

// A membership event which is redelivered after later ones were processed must
// still be sent, but must not bring back a server which has left since.
func TestRedeliveredJoinKeepsLaterMemberships(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user, test.RoomVersion(gomatrixserverlib.RoomVersionV10))
	member := func(user *test.User, membership, name string) *rstypes.HeaderedEvent {
		return room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{"membership": membership, "displayname": name}, test.WithStateKey(user.ID))
	}
	other := test.NewUser(t, test.WithSigningServer("other.example", "ed25519:other", test.PrivateKeyB))
	otherJoin := member(other, spec.Join, "other")
	later := test.NewUser(t, test.WithSigningServer("later.example", "ed25519:later", test.PrivateKeyB))
	join := member(later, spec.Join, "first")
	stateAtJoin := room.CurrentState()
	rename := member(later, spec.Join, "second")
	stateAtRename := room.CurrentState()
	leave := member(later, spec.Leave, "")
	stateAtLeave := room.CurrentState()

	output := func(ev *rstypes.HeaderedEvent, removes ...string) api.OutputEvent {
		return api.OutputEvent{Type: api.OutputTypeNewRoomEvent, NewRoomEvent: &api.OutputNewRoomEvent{
			Event: ev, AddsStateEventIDs: []string{ev.EventID()}, RemovesStateEventIDs: removes,
			StateBeforeAddsEventIDs: removes, StateBeforeRemovesEventIDs: []string{ev.EventID()}, SendAsServer: "test",
		}}
	}
	processCtx := process.NewProcessContext()
	t.Cleanup(processCtx.ShutdownZendrite)
	queueDB := test.NewInMemoryFederationDatabase()
	stats := statistics.NewStatistics(queueDB, 16, 16, false)
	client := &recordingFederationClient{sent: make(map[spec.ServerName][]string)}
	queues := queue.NewOutgoingQueues(queueDB, processCtx, false, "test", client, &stats, []*fclient.SigningIdentity{{
		ServerName: "test", KeyID: "ed25519:test", PrivateKey: test.PrivateKeyA,
	}})
	db := &joinedHostStore{Database: queueDB}
	var creatorJoinID string
	for _, ev := range stateAtLeave {
		if ev.Type() == spec.MRoomMember && ev.StateKeyEquals(user.ID) {
			creatorJoinID = ev.EventID()
			break
		}
	}
	require.NotEmpty(t, creatorJoinID)
	rsAPI := &currentStateRoomserverAPI{storedEventsRoomserverAPI: storedEventsRoomserverAPI{events: room.Events()}}
	consumer := &OutputRoomEventConsumer{
		ctx: t.Context(), rsAPI: rsAPI, db: db, queues: queues, sticky: newStickyTracker(),
		cfg: &config.FederationAPI{Matrix: &config.Global{ServerName: "test"}},
	}
	reset := func() {
		db.hosts = map[string]spec.ServerName{creatorJoinID: "test", otherJoin.EventID(): "other.example"}
		db.removed = nil
		db.progress = nil
		db.rewrites = nil
	}

	// The user joined, changed their name and left before the join is retried.
	reset()
	rsAPI.current = stateAtLeave
	require.True(t, deliverOutput(t, consumer, 1, output(rename, join.EventID())))
	require.True(t, deliverOutput(t, consumer, 1, output(leave, rename.EventID())))
	require.True(t, deliverOutput(t, consumer, 2, output(join)))
	require.Equal(t, []string{"other.example", "test"}, db.names())
	require.Eventually(t, func() bool { return slices.Contains(client.sentTo("other.example"), join.EventID()) },
		5*time.Second, 10*time.Millisecond, "the retried join must still be sent")

	// The user only changed their name before the join is retried, and leaves
	// afterwards. The leave only removes their latest membership.
	reset()
	rsAPI.current = stateAtRename
	require.True(t, deliverOutput(t, consumer, 1, output(rename, join.EventID())))
	require.True(t, deliverOutput(t, consumer, 2, output(join)))
	require.Equal(t, []string{"later.example", "other.example", "test"}, db.names())
	require.True(t, deliverOutput(t, consumer, 1, output(leave, rename.EventID())))
	require.Equal(t, []string{"other.example", "test"}, db.names())

	// A retry which nothing overtook still adds the server.
	reset()
	rsAPI.current = stateAtJoin
	require.True(t, deliverOutput(t, consumer, 2, output(join)))
	require.Equal(t, []string{"later.example", "other.example", "test"}, db.names())

	// A retried rewrite of the state must not undo a later join.
	rewrite := output(otherJoin)
	rewrite.NewRoomEvent.RewritesState = true
	require.True(t, deliverOutput(t, consumer, 2, rewrite))
	require.Equal(t, []string{"later.example", "other.example", "test"}, db.names())

	// A join retried before later roomserver events are applied must still add
	// the server, so events sent during its membership reach it.
	message := room.CreateAndInsert(t, user, "m.room.message", map[string]any{"msgtype": "m.text", "body": "hello"})
	reset()
	rsAPI.current = stateAtLeave
	require.True(t, deliverOutput(t, consumer, 2, output(join)))
	require.Equal(t, []string{"later.example", "other.example", "test"}, db.names())
	require.True(t, deliverOutput(t, consumer, 1, output(message)))
	require.Eventually(t, func() bool { return slices.Contains(client.sentTo("later.example"), message.EventID()) },
		5*time.Second, 10*time.Millisecond, "the retried join must allow later messages to reach the server")

	// State resolution can bring back a join which an earlier event removed.
	restored := func() api.OutputEvent {
		out := output(message, leave.EventID())
		out.NewRoomEvent.AddsStateEventIDs = []string{join.EventID()}
		out.NewRoomEvent.StateBeforeAddsEventIDs = []string{leave.EventID()}
		out.NewRoomEvent.StateBeforeRemovesEventIDs = []string{join.EventID()}
		return out
	}
	for _, delivery := range []int{1, 2} { // 2: the first one failed before it was stored
		reset()
		rsAPI.current = stateAtJoin
		require.True(t, deliverOutput(t, consumer, 1, output(join)))
		require.True(t, deliverSequencedOutput(t, consumer, delivery, 2, output(leave, join.EventID())))
		require.Equal(t, []string{"other.example", "test"}, db.names())
		require.True(t, deliverSequencedOutput(t, consumer, delivery, 3, restored()))
		require.Equal(t, []string{"later.example", "other.example", "test"}, db.names(), "delivery %d", delivery)

		// Retrying the leave must not remove the join again.
		require.True(t, deliverSequencedOutput(t, consumer, 2, 2, output(leave, join.EventID())))
		require.Equal(t, []string{"later.example", "other.example", "test"}, db.names(), "delivery %d", delivery)
	}

	// Non-membership state removals do not need redelivery tombstones.
	topic := room.CreateAndInsert(t, user, spec.MRoomTopic, map[string]any{"topic": "first"}, test.WithStateKey(""))
	topicUpdate := room.CreateAndInsert(t, user, spec.MRoomTopic, map[string]any{"topic": "second"}, test.WithStateKey(""))
	// The roomserver mock was initialized before these events existed. Make
	// both copies visible so removal lookup exercises the actual tombstone path.
	rsAPI.events = room.Events()
	reset()
	require.True(t, deliverOutput(t, consumer, 1, output(topicUpdate, topic.EventID())))
	require.NotContains(t, db.removed, topic.EventID())
}
