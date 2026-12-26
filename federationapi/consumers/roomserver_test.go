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
	"testing"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
)

type recordingRepairStore struct {
	storage.Database
	hosts  []types.JoinedHost
	purged bool
}

func (s *recordingRepairStore) UpdateRoom(_ context.Context, _ string, add []types.JoinedHost, _, _ []string, purge bool) ([]types.JoinedHost, error) {
	s.hosts, s.purged = add, purge
	return nil, nil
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

// A repaired state replaces the joined hosts with those of the state in the
// message, even if the roomserver is already ahead of it, and is retried if that
// state can't be read.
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
	require.True(t, db.purged)
	require.Len(t, db.hosts, 1)
	require.NotEqual(t, spec.ServerName("later.example"), db.hosts[0].ServerName)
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
