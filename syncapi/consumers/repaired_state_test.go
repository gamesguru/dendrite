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

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/producers"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/streams"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type repairedStateRoomserverAPI struct {
	api.SyncRoomserverAPI
	events, current []*rstypes.HeaderedEvent
	err             error
}

func (f *repairedStateRoomserverAPI) QueryEventsByID(_ context.Context, req *api.QueryEventsByIDRequest, res *api.QueryEventsByIDResponse) error {
	for _, ev := range f.events {
		if slices.Contains(req.EventIDs, ev.EventID()) {
			res.Events = append(res.Events, syncEvent(ev))
		}
	}
	return f.err
}

func (f *repairedStateRoomserverAPI) QueryLatestEventsAndState(_ context.Context, req *api.QueryLatestEventsAndStateRequest, res *api.QueryLatestEventsAndStateResponse) error {
	if !req.AfterPendingUpdate {
		return errors.New("the state can predate output which was already received")
	}
	for _, ev := range f.current {
		res.StateEvents = append(res.StateEvents, syncEvent(ev))
	}
	return nil
}

func (*repairedStateRoomserverAPI) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

func syncEvent(ev *rstypes.HeaderedEvent) *rstypes.HeaderedEvent {
	c := *ev
	c.StateKeyResolved = c.StateKey()
	return &c
}

// A repair which is redelivered after later state was processed must not undo
// that state, wherever the state is in the room's topology. It must still
// replace wrong state, even if that was stored after the room's latest event.
func TestRedeliveredRepairKeepsLaterState(t *testing.T) {
	alice := test.NewUser(t)
	room := test.NewRoom(t, alice)
	state := func(evType, value string) *rstypes.HeaderedEvent {
		return room.CreateEvent(t, alice, evType, map[string]any{"value": value}, test.WithStateKey(""))
	}
	base := room.CurrentState()
	repairedTopic, laterTopic := state("m.room.topic", "repaired"), state("m.room.topic", "later")
	name, wrongName := state("m.room.name", "right"), state("m.room.name", "wrong")
	latest := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "latest"})
	repaired := append(slices.Clone(base), repairedTopic, name)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := storage.NewSyncServerDatasource(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)
		write := func(ev *rstypes.HeaderedEvent, removes ...string) {
			t.Helper()
			var adds []*rstypes.HeaderedEvent
			var addIDs []string
			if ev.StateKey() != nil {
				adds, addIDs = []*rstypes.HeaderedEvent{syncEvent(ev)}, []string{ev.EventID()}
			}
			_, werr := db.WriteEvent(t.Context(), syncEvent(ev), adds, addIDs, removes, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, werr)
		}
		require.Equal(t, latest.EventID(), room.Events()[len(room.Events())-1].EventID())
		for _, ev := range room.Events() {
			write(ev)
		}
		write(wrongName) // stored after the latest event

		rsAPI := &repairedStateRoomserverAPI{
			events: append(slices.Clone(repaired), laterTopic), current: append(slices.Clone(base), laterTopic, name),
			err: errors.New("unavailable"),
		}
		var ids []string
		for _, ev := range repaired {
			ids = append(ids, ev.EventID())
		}
		deliver := func(delivery int) bool {
			data, merr := json.Marshal(api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{
				RoomID: room.ID, LatestEventID: latest.EventID(), StateEventIDs: ids,
			}})
			require.NoError(t, merr)
			msg := &nats.Msg{
				Data: data, Header: nats.Header{}, Sub: &nats.Subscription{},
				Reply: fmt.Sprintf("$JS.ACK.stream.consumer.%d.1.1.1.0", delivery),
			}
			msg.Header.Set(jetstream.RoomEventType, string(api.OutputTypeRepairedState))
			// A new consumer each time, as after a restart.
			consumer := &OutputRoomEventConsumer{ctx: t.Context(), db: db, rsAPI: rsAPI, notifier: notifier.NewNotifier(rsAPI)}
			return consumer.onMessage(t.Context(), []*nats.Msg{msg})
		}
		has := func(want, unwanted *rstypes.HeaderedEvent) {
			t.Helper()
			current, serr := db.CurrentStateEventIDs(t.Context(), room.ID)
			require.NoError(t, serr)
			require.Contains(t, current, want.EventID())
			require.NotContains(t, current, unwanted.EventID())
		}

		require.False(t, deliver(1))
		has(wrongName, name)
		rsAPI.err = nil
		write(laterTopic)
		require.True(t, deliver(2))
		has(laterTopic, repairedTopic)
		has(name, wrongName)

		// The first delivery is in order, so the later topic is still to come.
		require.True(t, deliver(1))
		has(repairedTopic, laterTopic)
	})
}

type retiredInviteDatabase struct{ storage.Database }

func (retiredInviteDatabase) RetireInviteEvent(context.Context, string, string) (types.StreamPosition, error) {
	return 1, nil
}

type advancedStream struct {
	streams.StreamProvider
	advanced bool
}

func (s *advancedStream) Advance(types.StreamPosition) { s.advanced = true }

// Accepting an invite normally adds the join to the timeline, so clients aren't
// told that the invite is gone. A repair adds nothing to it, so they must be.
func TestRepairedInviteTransitionIsNotified(t *testing.T) {
	alice := test.NewUser(t)
	room := test.NewRoom(t, alice)
	for _, repaired := range []bool{false, true} {
		stream := &advancedStream{}
		rsAPI := &repairedStateRoomserverAPI{}
		consumer := &OutputRoomEventConsumer{
			ctx: t.Context(), db: retiredInviteDatabase{}, rsAPI: rsAPI, inviteStream: stream, notifier: notifier.NewNotifier(rsAPI),
			cfg: &config.SyncAPI{Matrix: &config.Global{SigningIdentity: fclient.SigningIdentity{ServerName: "test"}}},
		}
		require.NoError(t, consumer.onRetireInviteEvent(t.Context(), api.OutputRetireInviteEvent{
			EventID: "$invite", RoomID: room.ID, TargetSenderID: spec.SenderID(alice.ID), Membership: spec.Join, Repaired: repaired,
		}))
		require.Equal(t, repaired, stream.advanced)
	}
}

// An invite embedded in a repaired-state output reaches userapi as its own
// invite output, with the headers userapi routes on and the original event.
func TestRepairedInvitePushMessage(t *testing.T) {
	alice := test.NewUser(t)
	bob := test.NewUser(t)
	room := test.NewRoom(t, alice)
	invite := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(bob.ID))

	msg, err := newInvitePushMsg(room.ID, &api.OutputNewInviteEvent{
		RoomVersion: room.Version,
		Event:       invite,
	})
	require.NoError(t, err)
	require.Equal(t, string(api.OutputTypeNewInviteEvent), msg.Header.Get(jetstream.RoomEventType))
	require.Equal(t, room.ID, msg.Header.Get(jetstream.RoomID))
	var output api.OutputEvent
	require.NoError(t, json.Unmarshal(msg.Data, &output))
	require.Equal(t, api.OutputTypeNewInviteEvent, output.Type)
	require.NotNil(t, output.NewInviteEvent)
	require.Equal(t, invite.EventID(), output.NewInviteEvent.Event.EventID())
}

type pendingInviteDatabase struct {
	storage.Database
	event *rstypes.HeaderedEvent
}

func (d *pendingInviteDatabase) AddInviteEvent(_ context.Context, event *rstypes.HeaderedEvent) (types.StreamPosition, bool, error) {
	d.event = event
	return 8, true, nil
}

type resolvedInviteTarget struct {
	repairedStateRoomserverAPI
	target *spec.UserID
}

func (r *resolvedInviteTarget) QueryUserIDForSender(context.Context, spec.RoomID, spec.SenderID) (*spec.UserID, error) {
	return r.target, nil
}

func TestInviteWakesResolvedUserID(t *testing.T) {
	alice, target := test.NewUser(t), test.NewUser(t)
	room := test.NewRoom(t, alice)
	const pseudoIDStateKey = "opaque-target"
	event := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(pseudoIDStateKey))
	resolvedTarget, err := spec.NewUserID(target.ID, true)
	require.NoError(t, err)
	rsAPI := &resolvedInviteTarget{target: resolvedTarget}
	n := notifier.NewNotifier(rsAPI)
	listener := n.GetListener(types.SyncRequest{
		Context: t.Context(), Device: &userapi.Device{UserID: target.ID, ID: "DEVICE"},
	})
	defer listener.Close()
	ready := listener.GetNotifyChannel(types.StreamingToken{})

	db := &pendingInviteDatabase{}
	consumer := &OutputRoomEventConsumer{
		db: db, rsAPI: rsAPI, notifier: n, inviteStream: &advancedStream{},
		cfg: &config.SyncAPI{Matrix: &config.Global{SigningIdentity: fclient.SigningIdentity{ServerName: "test"}}},
	}
	active, err := consumer.onNewInviteEvent(t.Context(), api.OutputNewInviteEvent{Event: event})
	require.NoError(t, err)
	require.True(t, active)
	require.Equal(t, target.ID, db.event.UserID.String())
	select {
	case <-ready:
	default:
		t.Fatal("the active sync for the resolved invite target was not woken")
	}
}

// failingPublisher records the messages published to it, unless err is set.
type failingPublisher struct {
	nats.JetStreamContext
	published []*nats.Msg
	err       error
}

func (p *failingPublisher) PublishMsg(msg *nats.Msg, _ ...nats.PubOpt) (*nats.PubAck, error) {
	if p.err != nil {
		return nil, p.err
	}
	p.published = append(p.published, msg)
	return &nats.PubAck{}, nil
}

// An invite which replaces a knock in a repair is what sync shows afterwards. It
// is pushed until that succeeds, but not once the invite is retired.
func TestRepairedInviteReplacesKnockAndIsPushed(t *testing.T) {
	alice, bob := test.NewUser(t), test.NewUser(t)
	room := test.NewRoom(t, alice)
	room.CreateAndInsert(t, alice, spec.MRoomJoinRules, map[string]any{"join_rule": spec.Knock}, test.WithStateKey(""))
	member := func(sender *test.User, membership string) *rstypes.HeaderedEvent {
		return room.CreateEvent(t, sender, spec.MRoomMember, map[string]any{"membership": membership}, test.WithStateKey(bob.ID))
	}
	knock, invite := member(bob, spec.Knock), member(alice, spec.Invite)
	state := append(slices.Clone(room.CurrentState()), invite)
	var ids []string
	for _, ev := range state {
		ids = append(ids, ev.EventID())
	}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := storage.NewSyncServerDatasource(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)
		for _, ev := range room.Events() {
			_, err = db.WriteEvent(t.Context(), syncEvent(ev), []*rstypes.HeaderedEvent{syncEvent(ev)}, []string{ev.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}

		rsAPI := &repairedStateRoomserverAPI{events: state, current: state}
		publisher := &failingPublisher{err: errors.New("unavailable")}
		consumer := &OutputRoomEventConsumer{
			ctx: t.Context(), db: db, rsAPI: rsAPI, inviteStream: &advancedStream{}, notifier: notifier.NewNotifier(rsAPI),
			cfg:          &config.SyncAPI{Matrix: &config.Global{SigningIdentity: fclient.SigningIdentity{ServerName: "test"}}},
			pushProducer: &producers.PushEventProducer{Topic: "push", JetStream: publisher},
		}
		_, err = consumer.addPendingMembershipEvent(t.Context(), syncEvent(knock))
		require.NoError(t, err)

		data, err := json.Marshal(api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{
			RoomID: room.ID, LatestEventID: room.Events()[len(room.Events())-1].EventID(), StateEventIDs: ids,
			RetireInviteEvents: []api.OutputRetireInviteEvent{{
				EventID: knock.EventID(), RoomID: room.ID, TargetSenderID: spec.SenderID(bob.ID), Membership: spec.Invite, Repaired: true,
			}},
			NewInviteEvents: []api.OutputNewInviteEvent{{RoomVersion: room.Version, Event: invite}},
		}})
		require.NoError(t, err)
		deliver := func(delivery int) bool {
			msg := &nats.Msg{
				Data: data, Header: nats.Header{}, Sub: &nats.Subscription{},
				Reply: fmt.Sprintf("$JS.ACK.stream.consumer.%d.1.1.1.0", delivery),
			}
			msg.Header.Set(jetstream.RoomEventType, string(api.OutputTypeRepairedState))
			return consumer.onMessage(t.Context(), []*nats.Msg{msg})
		}

		// An aborted or overtaken repair reloads a snapshot which still has
		// the knock. It must neither retire it nor create/push the old invite.
		rsAPI.current = append(slices.Clone(room.CurrentState()), knock)
		require.True(t, deliver(2))
		require.Empty(t, publisher.published)
		snapshotBefore, err := db.NewDatabaseSnapshot(t.Context())
		require.NoError(t, err)
		pending, retiredBefore, _, err := snapshotBefore.InviteEventsInRange(t.Context(), bob.ID, types.Range{From: 0, To: 1000})
		require.NoError(t, err)
		require.NoError(t, snapshotBefore.Rollback())
		require.Empty(t, retiredBefore)
		require.Contains(t, pending, room.ID)
		require.Equal(t, knock.EventID(), pending[room.ID].EventID())
		rsAPI.current = state

		require.False(t, deliver(1), "a failed push must be retried")
		publisher.err = nil
		require.True(t, deliver(2))
		require.Len(t, publisher.published, 1)
		require.Equal(t, "push", publisher.published[0].Subject)
		require.Equal(t, string(api.OutputTypeNewInviteEvent), publisher.published[0].Header.Get(jetstream.RoomEventType))

		snapshot, err := db.NewDatabaseSnapshot(t.Context())
		require.NoError(t, err)
		invites, retired, _, err := snapshot.InviteEventsInRange(t.Context(), bob.ID, types.Range{From: 0, To: 1000})
		require.NoError(t, err)
		require.NoError(t, snapshot.Rollback())
		require.Empty(t, retired)
		require.Contains(t, invites, room.ID)
		require.Equal(t, invite.EventID(), invites[room.ID].EventID())

		_, err = db.RetireInviteEvent(t.Context(), invite.EventID(), room.ID)
		require.NoError(t, err)
		require.True(t, deliver(3))
		require.Len(t, publisher.published, 1, "a retired invite must not be pushed")
	})
}

// Later events can be processed before a repair is redelivered, and the repair
// may never have been committed. Retiring the invite which it accepted must not
// be lost in the first case, or hide the user's current invite in either.
func TestRedeliveredRepairReconcilesRetiredInvite(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := storage.NewSyncServerDatasource(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)

		for _, tt := range []struct {
			name string
			// The memberships after the repaired join, of which the last is current.
			since []string
			// Whether the room's state still has the invite, or no membership.
			uncommitted, reset bool
			wantInvite         bool
		}{
			{name: "nothing since"},
			{name: "renamed since", since: []string{spec.Join}},
			{name: "left since", since: []string{spec.Leave}},
			{name: "membership lost since", reset: true},
			{name: "invited again since", since: []string{spec.Leave, spec.Invite}, wantInvite: true},
			{name: "never committed", uncommitted: true, wantInvite: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				alice, bob := test.NewUser(t), test.NewUser(t)
				room := test.NewRoom(t, alice)
				member := func(membership string) *rstypes.HeaderedEvent {
					sender := bob
					if membership == spec.Invite {
						sender = alice
					}
					return room.CreateAndInsert(t, sender, spec.MRoomMember, map[string]any{"membership": membership}, test.WithStateKey(bob.ID))
				}
				base := slices.Clone(room.Events())
				for _, ev := range base {
					_, werr := db.WriteEvent(t.Context(), syncEvent(ev), []*rstypes.HeaderedEvent{syncEvent(ev)}, []string{ev.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
					require.NoError(t, werr)
				}
				invite, join := member(spec.Invite), member(spec.Join)
				var ids []string
				for _, ev := range append(slices.Clone(base), join) {
					ids = append(ids, ev.EventID())
				}

				rsAPI := &repairedStateRoomserverAPI{}
				consumer := &OutputRoomEventConsumer{
					ctx: t.Context(), db: db, rsAPI: rsAPI, inviteStream: &advancedStream{}, notifier: notifier.NewNotifier(rsAPI),
					cfg: &config.SyncAPI{Matrix: &config.Global{SigningIdentity: fclient.SigningIdentity{ServerName: "test"}}},
				}
				_, err := consumer.addPendingMembershipEvent(t.Context(), syncEvent(invite))
				require.NoError(t, err)
				current := join
				if tt.uncommitted {
					current = invite
				}
				for _, membership := range tt.since {
					current = member(membership)
				}
				if tt.wantInvite {
					_, err = consumer.addPendingMembershipEvent(t.Context(), syncEvent(current))
					require.NoError(t, err)
				}
				rsAPI.current = slices.Clone(base)
				if !tt.reset {
					rsAPI.current = append(rsAPI.current, current)
				}

				require.NoError(t, consumer.onRepairedState(t.Context(), api.OutputRepairedState{
					RoomID: room.ID, LatestEventID: base[len(base)-1].EventID(), StateEventIDs: ids,
					RetireInviteEvents: []api.OutputRetireInviteEvent{{
						EventID: invite.EventID(), RoomID: room.ID, TargetSenderID: spec.SenderID(bob.ID),
						Membership: spec.Join, RetiredByEventID: join.EventID(), Repaired: true,
					}},
				}, true))

				snapshot, err := db.NewDatabaseSnapshot(t.Context())
				require.NoError(t, err)
				invites, _, _, err := snapshot.InviteEventsInRange(t.Context(), bob.ID, types.Range{From: 0, To: 1000})
				require.NoError(t, err)
				require.NoError(t, snapshot.Rollback())
				if !tt.wantInvite {
					require.Empty(t, invites)
					return
				}
				require.Contains(t, invites, room.ID)
				require.Equal(t, current.EventID(), invites[room.ID].EventID())
			})
		}
	})
}
