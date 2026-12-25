// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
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

type recordingRepairStore struct {
	storage.Database
	hosts  []types.JoinedHost
	purged bool
}

func (s *recordingRepairStore) UpdateRoom(_ context.Context, _ string, add []types.JoinedHost, _ []string, purge bool) ([]types.JoinedHost, error) {
	s.hosts, s.purged = add, purge
	return nil, nil
}

type mapRepairStore struct {
	storage.Database
	hosts map[string]spec.ServerName
}

func (s *mapRepairStore) UpdateRoom(
	_ context.Context, _ string, add []types.JoinedHost, remove []string, purge bool,
) ([]types.JoinedHost, error) {
	if s.hosts == nil || purge {
		s.hosts = map[string]spec.ServerName{}
	}
	for _, host := range add {
		s.hosts[host.MemberEventID] = host.ServerName
	}
	for _, id := range remove {
		delete(s.hosts, id)
	}
	return nil, nil
}

func (s *mapRepairStore) serverNames() []spec.ServerName {
	result := make([]spec.ServerName, 0, len(s.hosts))
	for _, server := range s.hosts {
		result = append(result, server)
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

type repairedStateRoomserverAPI struct {
	api.FederationRoomserverAPI
	state []*rstypes.HeaderedEvent
	err   error
}

func (f *repairedStateRoomserverAPI) QueryEventsByID(_ context.Context, req *api.QueryEventsByIDRequest, res *api.QueryEventsByIDResponse) error {
	for _, ev := range f.state {
		if slices.Contains(req.EventIDs, ev.EventID()) {
			res.Events = append(res.Events, ev)
		}
	}
	return f.err
}

func (f *repairedStateRoomserverAPI) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

// A repaired state updates the joined hosts with the state in the message,
// merges them into existing hosts, and is retried if that state can't be read.
func TestRepairedStateReplacesJoinedHosts(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	var stateIDs []string
	for _, ev := range room.CurrentState() {
		stateIDs = append(stateIDs, ev.EventID())
	}
	later := test.NewUser(t, test.WithSigningServer("later.example", "ed25519:later", test.PrivateKeyB))
	room.CreateAndInsert(t, later, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(later.ID))
	rsAPI := &repairedStateRoomserverAPI{state: room.CurrentState(), err: errors.New("unavailable")}
	db := &recordingRepairStore{}
	consumer := &OutputRoomEventConsumer{ctx: t.Context(), rsAPI: rsAPI, db: db}

	deliver := func(stateEventIDs []string) bool {
		data, err := json.Marshal(api.OutputEvent{
			Type:          api.OutputTypeRepairedState,
			RepairedState: &api.OutputRepairedState{RoomID: room.ID, StateEventIDs: stateEventIDs},
		})
		require.NoError(t, err)
		msg := &nats.Msg{Data: data, Header: nats.Header{}}
		msg.Header.Set(jetstream.RoomEventType, string(api.OutputTypeRepairedState))
		return consumer.onMessage(t.Context(), []*nats.Msg{msg})
	}

	require.False(t, deliver(stateIDs))
	rsAPI.err = nil
	require.False(t, deliver(append([]string{"$missing"}, stateIDs...)))
	require.True(t, deliver(nil), "a message without state must be dropped")
	require.False(t, db.purged)

	require.True(t, deliver(stateIDs))
	require.False(t, db.purged, "repairs merge into the existing joined hosts instead of replacing them")
	require.Len(t, db.hosts, 1)
	require.NotEqual(t, spec.ServerName("later.example"), db.hosts[0].ServerName)
}

// A delayed or retried repair must not remove a join processed after it or
// resurrect a membership removed by a later event. Corrected repairs must not
// be blocked behind an earlier invalid repair.
func TestRepairedStateRetryOrdering(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	var initialIDs []string
	for _, ev := range room.CurrentState() {
		initialIDs = append(initialIDs, ev.EventID())
	}
	later := test.NewUser(t, test.WithSigningServer("later.example", "ed25519:later", test.PrivateKeyB))
	join := room.CreateAndInsert(t, later, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(later.ID))
	leave := room.CreateAndInsert(t, later, spec.MRoomMember, map[string]any{"membership": spec.Leave}, test.WithStateKey(later.ID))

	send := func(c *OutputRoomEventConsumer, out api.OutputEvent) bool {
		data, err := json.Marshal(out)
		require.NoError(t, err)
		msg := &nats.Msg{Data: data, Header: nats.Header{}}
		msg.Header.Set(jetstream.RoomEventType, string(out.Type))
		return c.onMessage(t.Context(), []*nats.Msg{msg})
	}
	event := func(ev *rstypes.HeaderedEvent, removes ...string) api.OutputEvent {
		return api.OutputEvent{Type: api.OutputTypeNewRoomEvent, NewRoomEvent: &api.OutputNewRoomEvent{
			Event: ev, AddsStateEventIDs: []string{ev.EventID()}, RemovesStateEventIDs: removes,
			SendAsServer: api.DoNotSendToOtherServers,
		}}
	}
	repair := func(ids []string) api.OutputEvent {
		return api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{
			RoomID: room.ID, LatestEventID: "$latest", StateEventIDs: ids,
		}}
	}
	fresh := func(db *mapRepairStore) (*OutputRoomEventConsumer, *repairedStateRoomserverAPI) {
		rs := &repairedStateRoomserverAPI{state: room.Events()}
		c := &OutputRoomEventConsumer{
			ctx: t.Context(), rsAPI: rs, db: db, sticky: newStickyTracker(),
			cfg: &config.FederationAPI{Matrix: &config.Global{}},
		}
		return c, rs
	}

	t.Run("restart preserves later join", func(t *testing.T) {
		db := &mapRepairStore{}
		c, rs := fresh(db)
		rs.err = errors.New("unavailable")
		require.False(t, send(c, repair(initialIDs)))
		c, _ = fresh(db)
		require.True(t, send(c, event(join)))
		require.True(t, send(c, repair(initialIDs)))
		require.Contains(t, db.serverNames(), spec.ServerName("later.example"))
		require.Contains(t, db.serverNames(), spec.ServerName("test"))
	})

	t.Run("stale join redelivery does not undo later leave", func(t *testing.T) {
		db := &mapRepairStore{}
		c, rs := fresh(db)
		rs.err = errors.New("unavailable")
		require.False(t, send(c, repair(initialIDs)))
		rs.err = nil
		require.True(t, send(c, event(join)))
		require.True(t, send(c, repair(initialIDs)))
		require.True(t, send(c, event(leave, join.EventID())))
		require.NotContains(t, db.serverNames(), spec.ServerName("later.example"))
		require.True(t, send(c, event(join)), "stale redelivery is acknowledged and discarded")
		require.NotContains(t, db.serverNames(), spec.ServerName("later.example"))
		require.Contains(t, db.serverNames(), spec.ServerName("test"))
	})

	t.Run("corrected repair is not blocked by failed repair", func(t *testing.T) {
		db := &mapRepairStore{}
		c, _ := fresh(db)
		require.False(t, send(c, repair(append([]string{"$missing"}, initialIDs...))))
		require.True(t, send(c, repair(initialIDs)))
		require.True(t, send(c, event(join)))
		require.Contains(t, db.serverNames(), spec.ServerName("later.example"))
	})
}

func TestCombineNoOp(t *testing.T) {
	inputAdd1 := []string{"a", "b", "c"}
	inputDel1 := []string{"a", "b", "d"}
	inputAdd2 := []string{"a", "d", "e"}
	inputDel2 := []string{"a", "c", "e", "e"}

	gotAdd, gotDel := combineDeltas(inputAdd1, inputDel1, inputAdd2, inputDel2)

	if len(gotAdd) != 0 {
		t.Errorf("wanted combined adds to be an empty list, got %#v", gotAdd)
	}

	if len(gotDel) != 0 {
		t.Errorf("wanted combined removes to be an empty list, got %#v", gotDel)
	}
}

func TestCombineDedup(t *testing.T) {
	inputAdd1 := []string{"a", "a"}
	inputDel1 := []string{"b", "b"}
	inputAdd2 := []string{"a", "a"}
	inputDel2 := []string{"b", "b"}

	gotAdd, gotDel := combineDeltas(inputAdd1, inputDel1, inputAdd2, inputDel2)

	if len(gotAdd) != 1 || gotAdd[0] != "a" {
		t.Errorf("wanted combined adds to be %#v, got %#v", []string{"a"}, gotAdd)
	}

	if len(gotDel) != 1 || gotDel[0] != "b" {
		t.Errorf("wanted combined removes to be %#v, got %#v", []string{"b"}, gotDel)
	}
}
