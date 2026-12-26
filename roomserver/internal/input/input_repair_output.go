// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input

import (
	"context"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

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
	return r.OutputProducer.ProduceRoomEvents(roomID, nil)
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

const repairOutputRetryInterval = 5 * time.Second

func (r *Inputer) retryRepairOutputs() {
	ctx := r.ProcessContext.Context()
	var active sync.Map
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
		if !process.Sleep(ctx, repairOutputRetryInterval) {
			return
		}
	}
}
