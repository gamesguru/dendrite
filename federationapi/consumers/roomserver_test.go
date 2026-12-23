// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"encoding/json"
	"testing"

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
	updates int
}

func (s *recordingRepairStore) UpdateRoom(context.Context, string, []types.JoinedHost, []string, bool) ([]types.JoinedHost, error) {
	s.updates++
	return nil, nil
}

func TestRepairedStateWithMissingEventsIsRetried(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	event := room.Events()[0]
	name := room.CreateAndInsert(t, user, "m.room.name", map[string]any{"name": "Repaired"}, test.WithStateKey(""))
	rsAPI := &eventsRoomserverAPI{events: map[string]*rstypes.HeaderedEvent{event.EventID(): event}}
	db := &recordingRepairStore{}
	consumer := &OutputRoomEventConsumer{ctx: t.Context(), rsAPI: rsAPI, db: db}

	data, err := json.Marshal(api.OutputEvent{
		Type: api.OutputTypeRepairedState,
		RepairedState: &api.OutputRepairedState{
			RoomID:               room.ID,
			AddsStateEventIDs:    []string{event.EventID(), name.EventID()},
			RemovesStateEventIDs: []string{"$old:test"},
		},
	})
	require.NoError(t, err)
	msg := &nats.Msg{Data: data, Header: nats.Header{}}
	msg.Header.Set(jetstream.RoomEventType, string(api.OutputTypeRepairedState))

	require.False(t, consumer.onMessage(t.Context(), []*nats.Msg{msg}))
	require.Zero(t, db.updates, "an incomplete repair must not update joined hosts")

	rsAPI.events[name.EventID()] = name
	require.True(t, consumer.onMessage(t.Context(), []*nats.Msg{msg}))
	require.Equal(t, 1, db.updates)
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
