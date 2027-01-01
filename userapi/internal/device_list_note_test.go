// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/process"
)

type blockingPartialStateAPI struct {
	api.KeyserverRoomserverAPI
}

func (b *blockingPartialStateAPI) GetPartialStateRoomIDs(ctx context.Context) ([]string, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestNoteLocalDeviceChangeReleasesPendingLockOnTimeout(t *testing.T) {
	rsAPI := &blockingPartialStateAPI{}
	updater := NewDeviceListUpdater(
		process.NewProcessContextWithParent(t.Context()),
		&mockDeviceListUpdaterDatabase{},
		&mockDeviceListUpdaterAPI{},
		&mockKeyChangeProducer{},
		nil, 1, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff,
	)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := updater.NoteLocalDeviceChange(ctx, "@alice:local.test")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, updater.pendingMu.TryLock(), "a stalled partial-state lookup must not hold pendingMu")
	updater.pendingMu.Unlock()
}
