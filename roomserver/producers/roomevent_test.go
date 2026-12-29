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
	"time"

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

// A repair can be stored while the output of the one before it is delivered. Its
// marker must survive that, or later output would overtake it.
func TestDeliveryKeepsMarkerOfNewerRepair(t *testing.T) {
	publisher := &repairPublisher{}
	notice := func(eventID string) api.OutputEvent {
		return api.OutputEvent{Type: api.OutputTypeRepairedState, RepairedState: &api.OutputRepairedState{RoomID: "!room:test", LatestEventID: eventID}}
	}
	first, second := notice("$first"), notice("$second")
	later := api.OutputEvent{Type: api.OutputTypeRetireInviteEvent, RetireInviteEvent: &api.OutputRetireInviteEvent{EventID: "$later"}}
	stored := []api.OutputEvent{first}
	producer := &RoomEventProducer{Topic: "output", JetStream: publisher}
	producer.FlushPendingRepair = func(_ context.Context, roomID string, publish func(string, []api.OutputEvent) error) (bool, error) {
		if len(stored) == 0 {
			return false, nil
		}
		output := stored
		stored = nil
		err := publish(roomID, output)
		if output[0].RepairedState.LatestEventID == "$first" {
			producer.MarkRepairStored(roomID)
			stored = []api.OutputEvent{second}
		}
		return true, err
	}
	producer.MarkRepairStored("!room:test")
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!room:test", nil))
	require.True(t, producer.HasPendingRepair("!room:test"))
	require.NoError(t, producer.ProduceRoomEvents(t.Context(), "!room:test", []api.OutputEvent{later}))
	require.Equal(t, []api.OutputEvent{first, second, later}, publisher.output)
	require.False(t, producer.HasPendingRepair("!room:test"))
}

func TestProduceRoomEventsCanCancelWhileWaitingForRepairLock(t *testing.T) {
	producer := &RoomEventProducer{
		FlushPendingRepair: func(context.Context, string, func(string, []api.OutputEvent) error) (bool, error) {
			return false, nil
		},
	}
	lock := producer.roomLock("!room:test")
	lock.Lock()
	defer lock.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	require.ErrorIs(t, producer.ProduceRoomEvents(ctx, "!room:test", nil), context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
}

func TestProduceRoomEventsDeliversCommittedUpdatesDespiteCanceledCaller(t *testing.T) {
	publisher := &repairPublisher{}
	producer := &RoomEventProducer{
		Topic: "output", JetStream: publisher,
		FlushPendingRepair: func(context.Context, string, func(string, []api.OutputEvent) error) (bool, error) {
			return false, nil
		},
	}
	update := api.OutputEvent{Type: api.OutputTypeRetireInviteEvent, RetireInviteEvent: &api.OutputRetireInviteEvent{EventID: "$later"}}
	lock := producer.roomLock("!room:test")
	lock.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			lock.Unlock()
		}
	}()

	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(nil)
	result := make(chan error, 1)
	go func() { result <- producer.ProduceRoomEvents(ctx, "!room:test", []api.OutputEvent{update}) }()
	select {
	case err := <-result:
		t.Fatalf("committed update returned before the room lock was available: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	lock.Unlock()
	unlocked = true
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("committed update did not deliver after the room lock was released")
	}
	require.Equal(t, []api.OutputEvent{update}, publisher.output)
}
