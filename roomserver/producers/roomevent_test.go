// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package producers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
)

type repairPublisher struct {
	nats.JetStreamContext
	output []api.OutputEvent
}

func (p *repairPublisher) PublishMsg(msg *nats.Msg, _ ...nats.PubOpt) (*nats.PubAck, error) {
	var event api.OutputEvent
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		return nil, err
	}
	p.output = append(p.output, event)
	return &nats.PubAck{}, nil
}

// An accepted repair followed by a failed outbox acknowledgement must block
// later output. Retrying may duplicate the repair, but cannot backdate it.
func TestPendingRepairBlocksLaterOutputUntilAcknowledged(t *testing.T) {
	publisher := &repairPublisher{}
	repair := api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{RoomID: "!room:test"}}
	later := api.OutputEvent{Type: api.OutputTypeRetireInviteEvent, RetireInviteEvent: &api.OutputRetireInviteEvent{EventID: "$later"}}
	pending, failAck := true, true
	producer := &RoomEventProducer{
		Topic: "output", JetStream: publisher,
		FlushPendingRepair: func(_ context.Context, roomID string, publish func(string, []api.OutputEvent) error) (bool, error) {
			if !pending {
				return false, nil
			}
			if err := publish(roomID, []api.OutputEvent{repair}); err != nil {
				return false, err
			}
			if failAck {
				return false, errors.New("outbox acknowledgement failed")
			}
			pending = false
			return true, nil
		},
	}
	// Output without a pending repair does not query the outbox.
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!other:test", []api.OutputEvent{later}))
	require.Equal(t, []api.OutputEvent{later}, publisher.output)
	publisher.output = nil

	producer.MarkRepairPending("!room:test")
	require.Error(t, producer.ProduceRoomEvents(t.Context(), "!room:test", []api.OutputEvent{later}))
	require.Equal(t, []api.OutputEvent{repair}, publisher.output)
	failAck = false
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!room:test", []api.OutputEvent{later}))
	require.Equal(t, []api.OutputEvent{repair, repair, later}, publisher.output)
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!room:test", nil))
	require.Len(t, publisher.output, 3)
}

// An output from another path can run after a repair was staged but before its
// transaction commits. A not-yet-visible row must keep the routing marker.
func TestRepairMarkerSurvivesUncommittedOutbox(t *testing.T) {
	publisher := &repairPublisher{}
	committed := false
	repair := api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{RoomID: "!room:test"}}
	later := api.OutputEvent{Type: api.OutputTypeRetireInviteEvent, RetireInviteEvent: &api.OutputRetireInviteEvent{EventID: "$later"}}
	producer := &RoomEventProducer{
		Topic: "output", JetStream: publisher,
		FlushPendingRepair: func(_ context.Context, roomID string, publish func(string, []api.OutputEvent) error) (bool, error) {
			if !committed {
				return false, nil
			}
			return true, publish(roomID, []api.OutputEvent{repair})
		},
	}
	producer.MarkRepairPending("!room:test")
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!room:test", nil))
	committed = true
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!room:test", []api.OutputEvent{later}))
	require.Equal(t, []api.OutputEvent{repair, later}, publisher.output)
}
