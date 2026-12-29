// Copyright 2024 New Vector Ltd.
// Copyright 2022 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package producers

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/roomserver/acls"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
)

var keyContentFields = map[string]string{
	"m.room.join_rules":         "join_rule",
	"m.room.history_visibility": "history_visibility",
	"m.room.member":             "membership",
}

const (
	repairOutputLockStripes = 256
	repairOutputFNVOffset   = 2166136261
	repairOutputFNVPrime    = 16777619
)

type RoomEventProducer struct {
	Topic     string
	ACLs      *acls.ServerACLs
	JetStream nats.JetStreamContext
	// FlushPendingRepair runs before any output, including standalone invites
	// and resyncs. It calls the supplied publisher without recursing here,
	// and reports whether it actually delivered and acknowledged a notice.
	FlushPendingRepair func(context.Context, string, func(string, []api.OutputEvent) error) (bool, error)
	roomLocks          [repairOutputLockStripes]sync.Mutex
	pendingMu          sync.RWMutex
	pendingRepairs     map[string]uint64
	storedRepairs      uint64
}

// MarkRepairPending records rooms which may have undelivered repair output.
// Other rooms need no outbox query.
func (r *RoomEventProducer) MarkRepairPending(roomIDs ...string) {
	if len(roomIDs) == 0 {
		return
	}
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	if r.pendingRepairs == nil {
		r.pendingRepairs = make(map[string]uint64, len(roomIDs))
	}
	for _, roomID := range roomIDs {
		if _, ok := r.pendingRepairs[roomID]; !ok {
			r.pendingRepairs[roomID] = r.storedRepairs
		}
	}
}

// MarkRepairStored is MarkRepairPending for a transaction which has stored
// repair output and is about to commit. The marker is a new one, as a delivery
// under way may not have seen that output and must then not clear its marker.
func (r *RoomEventProducer) MarkRepairStored(roomID string) {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	if r.pendingRepairs == nil {
		r.pendingRepairs = make(map[string]uint64, 1)
	}
	r.storedRepairs++
	r.pendingRepairs[roomID] = r.storedRepairs
}

// HasPendingRepair reports whether the room may have undelivered repair output.
func (r *RoomEventProducer) HasPendingRepair(roomID string) bool {
	_, ok := r.pendingRepair(roomID)
	return ok
}

func (r *RoomEventProducer) pendingRepair(roomID string) (marker uint64, ok bool) {
	r.pendingMu.RLock()
	defer r.pendingMu.RUnlock()
	marker, ok = r.pendingRepairs[roomID]
	return marker, ok
}

// ClearRepairPending drops a routing marker after its repair transaction fails
// or its delivery is otherwise abandoned.
func (r *RoomEventProducer) ClearRepairPending(roomID string) {
	r.pendingMu.Lock()
	delete(r.pendingRepairs, roomID)
	r.pendingMu.Unlock()
}

// clearDeliveredRepair drops the marker unless another repair replaced it.
func (r *RoomEventProducer) clearDeliveredRepair(roomID string, marker uint64) {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()
	if r.pendingRepairs[roomID] == marker {
		delete(r.pendingRepairs, roomID)
	}
}

func (r *RoomEventProducer) roomLock(roomID string) *sync.Mutex {
	hash := uint32(repairOutputFNVOffset)
	for i := 0; i < len(roomID); i++ {
		hash ^= uint32(roomID[i])
		hash *= repairOutputFNVPrime
	}
	return &r.roomLocks[hash%repairOutputLockStripes]
}

// ProduceRoomEvents delivers the room's pending repair output, if any, and then
// updates. Do not call it while holding a room updater: the delivery needs a
// database connection besides the updater's. Use ProduceLockedRoomEvents there.
func (r *RoomEventProducer) ProduceRoomEvents(ctx context.Context, roomID string, updates []api.OutputEvent) error {
	lockCtx := ctx
	if len(updates) > 0 {
		// The updates describe changes which are already committed, so they must
		// not be lost because the caller goes away while a repair is delivered.
		ctx = process.Lifetime(ctx)
		// Waiting for the room lock must not depend on the caller either. The
		// original blocking lock did not observe shutdown cancellation.
		lockCtx = context.WithoutCancel(ctx)
	}
	if r.FlushPendingRepair != nil {
		lock := r.roomLock(roomID)
		if err := lockCtx.Err(); err != nil {
			return err
		}
		locked := lock.TryLock()
		if !locked {
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for !locked {
				select {
				case <-lockCtx.Done():
					return lockCtx.Err()
				case <-ticker.C:
					if err := lockCtx.Err(); err != nil {
						return err
					}
					locked = lock.TryLock()
				}
			}
		}
		defer lock.Unlock()
		if marker, pending := r.pendingRepair(roomID); pending {
			flushed, err := r.FlushPendingRepair(ctx, roomID, r.produceRoomEvents)
			if err != nil {
				return err
			}
			// A marker can precede its transaction's commit. An empty read
			// must not discard it and let output overtake the later commit.
			if flushed {
				r.clearDeliveredRepair(roomID, marker)
			}
		}
	}
	return r.produceRoomEvents(roomID, updates)
}

// ProduceLockedRoomEvents publishes output under a room updater obtained from
// Inputer.LockRoomForOutput. Every committed repair has been delivered by then
// and no other can commit before the updater is finished, so there is nothing to
// flush. It must not wait for the per-room output lock either, whose holder may
// be waiting for the connection which the updater has.
func (r *RoomEventProducer) ProduceLockedRoomEvents(roomID string, updates []api.OutputEvent) error {
	return r.produceRoomEvents(roomID, updates)
}

func (r *RoomEventProducer) produceRoomEvents(roomID string, updates []api.OutputEvent) error {
	var err error
	for _, update := range updates {
		msg := nats.NewMsg(r.Topic)
		msg.Header.Set(jetstream.RoomEventType, string(update.Type))
		msg.Header.Set(jetstream.RoomID, roomID)
		msg.Data, err = json.Marshal(update)
		if err != nil {
			return err
		}
		logger := log.WithFields(log.Fields{
			"room_id": roomID,
			"type":    update.Type,
		})
		if update.NewRoomEvent != nil {
			eventType := update.NewRoomEvent.Event.Type()
			logger = logger.WithFields(log.Fields{
				"event_type":     eventType,
				"event_id":       update.NewRoomEvent.Event.EventID(),
				"adds_state":     len(update.NewRoomEvent.AddsStateEventIDs),
				"removes_state":  len(update.NewRoomEvent.RemovesStateEventIDs),
				"send_as_server": update.NewRoomEvent.SendAsServer,
				"sender":         update.NewRoomEvent.Event.SenderID(),
			})
			if update.NewRoomEvent.Event.StateKey() != nil {
				logger = logger.WithField("state_key", *update.NewRoomEvent.Event.StateKey())
			}
			contentKey := keyContentFields[eventType]
			if contentKey != "" {
				value := gjson.GetBytes(update.NewRoomEvent.Event.Content(), contentKey)
				if value.Exists() {
					logger = logger.WithField("content_value", value.String())
				}
			}

			if eventType == acls.MRoomServerACL && update.NewRoomEvent.Event.StateKeyEquals("") {
				ev := update.NewRoomEvent.Event.PDU
				strippedEvent := tables.StrippedEvent{
					RoomID:       ev.RoomID().String(),
					EventType:    ev.Type(),
					StateKey:     *ev.StateKey(),
					ContentValue: string(ev.Content()),
				}
				defer r.ACLs.OnServerACLUpdate(strippedEvent)
			}
		}
		logger.Tracef("Producing to topic '%s'", r.Topic)
		if _, err := r.JetStream.PublishMsg(msg); err != nil {
			logger.WithError(err).Errorf("Failed to produce to topic '%s': %s", r.Topic, err)
			return err
		}
	}
	return nil
}
