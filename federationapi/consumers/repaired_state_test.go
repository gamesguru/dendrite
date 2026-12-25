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

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
)

// joinedHostStore keeps the joined hosts of one room, as the database does.
type joinedHostStore struct {
	storage.Database
	hosts map[string]spec.ServerName
}

func (s *joinedHostStore) UpdateRoom(_ context.Context, _ string, add []types.JoinedHost, remove []string, purge bool) ([]types.JoinedHost, error) {
	if purge {
		clear(s.hosts)
	} else {
		for _, id := range remove {
			delete(s.hosts, id)
		}
	}
	for _, host := range add {
		s.hosts[host.MemberEventID] = host.ServerName
	}
	return nil, nil
}

func (s *joinedHostStore) names() (names []string) {
	for _, name := range s.hosts {
		names = append(names, string(name))
	}
	slices.Sort(names)
	return names
}

// currentStateRoomserverAPI also knows the room's current state.
type currentStateRoomserverAPI struct {
	repairedStateRoomserverAPI
	current []*rstypes.HeaderedEvent
}

func (f *currentStateRoomserverAPI) QueryLatestEventsAndState(_ context.Context, req *api.QueryLatestEventsAndStateRequest, res *api.QueryLatestEventsAndStateResponse) error {
	if !req.AfterPendingUpdate {
		return errors.New("the state can predate output which was already received")
	}
	res.RoomExists, res.StateEvents = len(f.current) > 0, f.current
	return nil
}

// A repair which is redelivered after later events were processed must not undo
// them, nor hold up the room, even if the server restarted in between.
func TestRedeliveredRepairKeepsLaterJoinedHosts(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	var repairedIDs []string
	for _, ev := range room.CurrentState() {
		repairedIDs = append(repairedIDs, ev.EventID())
	}
	later := test.NewUser(t, test.WithSigningServer("later.example", "ed25519:later", test.PrivateKeyB))
	join := room.CreateAndInsert(t, later, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(later.ID))

	db := &joinedHostStore{hosts: map[string]spec.ServerName{"$wrong": "wrong.example"}}
	newConsumer := func() (*OutputRoomEventConsumer, *currentStateRoomserverAPI) {
		rsAPI := &currentStateRoomserverAPI{repairedStateRoomserverAPI{state: room.Events()}, room.CurrentState()}
		return &OutputRoomEventConsumer{
			ctx: t.Context(), rsAPI: rsAPI, db: db, sticky: newStickyTracker(), cfg: &config.FederationAPI{Matrix: &config.Global{}},
		}, rsAPI
	}
	deliver := func(consumer *OutputRoomEventConsumer, delivery int, output api.OutputEvent) bool {
		data, err := json.Marshal(output)
		require.NoError(t, err)
		msg := &nats.Msg{
			Data: data, Header: nats.Header{}, Sub: &nats.Subscription{},
			Reply: fmt.Sprintf("$JS.ACK.stream.consumer.%d.1.1.1.0", delivery),
		}
		msg.Header.Set(jetstream.RoomEventType, string(output.Type))
		return consumer.onMessage(t.Context(), []*nats.Msg{msg})
	}
	repair := func(ids []string) api.OutputEvent {
		return api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{RoomID: room.ID, StateEventIDs: ids}}
	}
	joined := api.OutputEvent{Type: api.OutputTypeNewRoomEvent, NewRoomEvent: &api.OutputNewRoomEvent{
		Event: join, AddsStateEventIDs: []string{join.EventID()}, SendAsServer: api.DoNotSendToOtherServers,
	}}

	consumer, rsAPI := newConsumer()
	rsAPI.err = errors.New("unavailable")
	require.False(t, deliver(consumer, 1, repair(repairedIDs)))
	rsAPI.err = nil
	require.True(t, deliver(consumer, 1, joined), "a failing repair must not hold up the room")

	consumer, rsAPI = newConsumer()
	require.True(t, deliver(consumer, 2, repair(repairedIDs)))
	require.Equal(t, []string{"later.example", "test"}, db.names())

	// State which can't be read must not make the repair fail forever.
	db.hosts["$wrong"] = "wrong.example"
	missing := repair(append([]string{"$missing"}, repairedIDs...))
	require.False(t, deliver(consumer, 1, missing))
	require.True(t, deliver(consumer, 1, repair(repairedIDs)), "a corrected repair must not wait for the failing one")
	require.True(t, deliver(consumer, 2, missing))
	require.Equal(t, []string{"later.example", "test"}, db.names())

	// The first delivery is in order, so the join is still to come.
	require.True(t, deliver(consumer, 1, repair(repairedIDs)))
	require.Equal(t, []string{"test"}, db.names())

	rsAPI.current = nil
	require.True(t, deliver(consumer, 2, repair(repairedIDs)), "the room was purged")
	require.Equal(t, []string{"test"}, db.names())
}
