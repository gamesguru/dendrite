// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/acls"
	"codefloe.com/pat-s/zendrite/roomserver/state"
	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/process"
)

// FlushRepairOutput passes through the producer's per-room output ordering.
// Passing no new output flushes the durable notice without repeating the repair.
func (r *Inputer) FlushRepairOutput(ctx context.Context, roomID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.OutputProducer == nil {
		return nil
	}
	// Callers explicitly request a flush, including recovery after a restart
	// or an earlier failed delivery, so do not rely on cached routing alone.
	r.OutputProducer.MarkRepairPending(roomID)
	return r.OutputProducer.ProduceRoomEvents(ctx, roomID, nil)
}

// LockRoomForOutput returns the room's updater once every committed repair of the
// room has been delivered, so that output produced under the lock cannot overtake
// one. Delivering needs a connection of its own, and on PostgreSQL the updater
// already holds one. The room is therefore unlocked first, or updaters could use
// up the pool while waiting for each other. Publish using
// ProduceLockedRoomEvents while holding the returned updater.
func (r *Inputer) LockRoomForOutput(ctx context.Context, roomInfo *types.RoomInfo, roomID string) (*shared.RoomUpdater, error) {
	for {
		updater, err := r.DB.GetRoomUpdater(ctx, roomInfo)
		if err != nil {
			return nil, fmt.Errorf("r.DB.GetRoomUpdater: %w", err)
		}
		// Repairs are marked before they commit, which needs this lock, so a room
		// without the marker has nothing to deliver.
		if r.OutputProducer == nil || !r.OutputProducer.HasPendingRepair(roomID) {
			return updater, nil
		}
		pending, err := updater.RepairOutputPending(ctx, roomID)
		if err != nil {
			err = fmt.Errorf("updater.RepairOutputPending: %w", err)
		} else if !pending {
			return updater, nil
		}
		if err = errors.Join(err, updater.Rollback()); err != nil {
			return nil, err
		}
		if err = r.FlushRepairOutput(ctx, roomID); err != nil {
			return nil, err
		}
	}
}

func (r *Inputer) loadPendingRepairOutputs(ctx context.Context) error {
	if r.DB == nil || r.OutputProducer == nil {
		return nil
	}
	rooms, err := r.DB.PendingRepairRooms(ctx)
	if err != nil {
		return err
	}
	r.OutputProducer.MarkRepairPending(rooms...)
	return nil
}

// RefreshServerACL applies the ACL in the room's committed state to the ACL
// cache, and is retried in the background if it fails. It holds the room lock, as
// event input does when it applies an ACL, so that it cannot replace a newer one.
// A repair's own lock can't be used for this: PostgreSQL releases it on commit,
// before the cache could be updated. The durable marker is only cleared after
// the cache matches the committed state, in the same lock's transaction.
func (r *Inputer) RefreshServerACL(ctx context.Context, roomID string) (err error) {
	if r.DB == nil {
		return nil
	}
	roomInfo, err := r.DB.RoomInfo(ctx, roomID)
	if err != nil {
		return fmt.Errorf("r.DB.RoomInfo: %w", err)
	}
	if roomInfo == nil || roomInfo.IsStub() {
		// The room was purged and has no state to take an ACL from.
		if r.ACLs != nil {
			r.ACLs.OnServerACLRemove(roomID)
		}
		return nil
	}
	updater, err := r.DB.GetRoomUpdater(ctx, roomInfo)
	if err != nil {
		return fmt.Errorf("r.DB.GetRoomUpdater: %w", err)
	}
	var succeeded bool
	defer sqlutil.EndTransactionWithCheck(updater, &succeeded, &err)

	if r.ACLs != nil {
		typeNIDs, err := updater.EventTypeNIDs(ctx, []string{acls.MRoomServerACL})
		if err != nil {
			return fmt.Errorf("updater.EventTypeNIDs: %w", err)
		}
		if typeNID, ok := typeNIDs[acls.MRoomServerACL]; !ok {
			r.ACLs.OnServerACLRemove(roomID)
		} else {
			roomState := state.NewStateResolution(updater, roomInfo, r.Queryer)
			entries, err := roomState.LoadStateAtSnapshot(ctx, updater.CurrentStateSnapshotNID())
			if err != nil {
				return fmt.Errorf("roomState.LoadStateAtSnapshot: %w", err)
			}
			found := false
			for _, entry := range entries {
				if entry.EventTypeNID != typeNID || entry.EventStateKeyNID != types.EmptyStateKeyNID {
					continue
				}
				events, eventsErr := updater.Events(ctx, roomInfo.RoomVersion, []types.EventNID{entry.EventNID})
				if eventsErr != nil {
					return fmt.Errorf("updater.Events: %w", eventsErr)
				}
				if len(events) != 1 {
					return fmt.Errorf("missing server ACL event for event NID %d", entry.EventNID)
				}
				r.ACLs.OnServerACLUpdate(tables.StrippedEvent{
					RoomID:       roomID,
					EventType:    acls.MRoomServerACL,
					ContentValue: string(events[0].Content()),
				})
				found = true
				break
			}
			if !found {
				r.ACLs.OnServerACLRemove(roomID)
			}
		}
	}
	if err = updater.ClearRepairACL(ctx, roomID); err != nil {
		return fmt.Errorf("updater.ClearRepairACL: %w", err)
	}
	succeeded = true
	return nil
}

const repairOutputRetryInterval = 5 * time.Second

// retryRepairOutputs delivers the notices of committed repairs and refreshes
// repaired server ACLs. Neither waits for the other.
func (r *Inputer) retryRepairOutputs() {
	ctx := r.ProcessContext.Context()
	var active, activeACLs sync.Map
	for {
		rooms, err := r.DB.PendingRepairRooms(ctx)
		if err != nil {
			logrus.WithError(err).Warn("Failed to list pending room repair output")
		} else {
			r.OutputProducer.MarkRepairPending(rooms...)
		}
		for _, roomID := range rooms {
			if ctx.Err() != nil {
				return
			}
			if _, running := active.LoadOrStore(roomID, struct{}{}); running {
				continue
			}
			r.ProcessContext.Go(func() {
				defer active.Delete(roomID)
				if flushErr := r.FlushRepairOutput(ctx, roomID); flushErr != nil {
					logrus.WithField("room_id", roomID).WithError(flushErr).Warn("Committed room repair output will be retried")
				}
			})
		}
		aclRooms, err := r.DB.PendingRepairACLRooms(ctx)
		if err != nil {
			logrus.WithError(err).Warn("Failed to list pending room repair ACLs")
		}
		for _, roomID := range aclRooms {
			if ctx.Err() != nil {
				return
			}
			if _, running := activeACLs.LoadOrStore(roomID, struct{}{}); running {
				continue
			}
			r.ProcessContext.Go(func() {
				defer activeACLs.Delete(roomID)
				if aclErr := r.RefreshServerACL(ctx, roomID); aclErr != nil {
					logrus.WithField("room_id", roomID).WithError(aclErr).Warn("Refreshing the server ACL of a repaired room will be retried")
				}
			})
		}
		if !process.Sleep(ctx, repairOutputRetryInterval) {
			return
		}
	}
}
