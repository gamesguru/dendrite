// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/setup/process"
)

// blockedStaleDatabase does not finish marking a list stale until released.
type blockedStaleDatabase struct {
	*mockDeviceListUpdaterDatabase
	release         chan struct{}
	writing, atOnce atomic.Int32
}

func (d *blockedStaleDatabase) MarkDeviceListStale(ctx context.Context, userID string, isStale bool) error {
	writing := d.writing.Add(1)
	defer d.writing.Add(-1)
	for most := d.atOnce.Load(); writing > most && !d.atOnce.CompareAndSwap(most, writing); most = d.atOnce.Load() {
	}
	select {
	case <-d.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return d.mockDeviceListUpdaterDatabase.MarkDeviceListStale(ctx, userID, isStale)
}

func newBlockedStaleUpdater(t *testing.T, queue int) (*DeviceListUpdater, *blockedStaleDatabase) {
	t.Helper()
	db := &blockedStaleDatabase{
		mockDeviceListUpdaterDatabase: &mockDeviceListUpdaterDatabase{staleUsers: make(map[string]bool)},
		release:                       make(chan struct{}),
	}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	updater.workerChans[0] = make(chan spec.ServerName, queue)
	return updater, db
}

// Running out of time while the list is being fetched is not a failure: the list
// was marked stale, and what is stored of it can still be used.
func TestManualUpdateSucceedsWithoutTheFetch(t *testing.T) {
	updater, db := newBlockedStaleUpdater(t, 1)
	close(db.release)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	require.NoError(t, updater.ManualUpdate(ctx, "remote.test", "@elsie:remote.test"))
	require.Error(t, ctx.Err(), "returned before the fetch or the deadline")
}

// A caller that stops waiting after the list was marked stale must not stop the
// worker wake-up, even when the worker queue is still full.
func TestManualUpdateTimeoutDoesNotDropWorkerWakeUp(t *testing.T) {
	const userID = "@elsie:remote.test"
	updater, db := newBlockedStaleUpdater(t, 1)
	close(db.release)
	updater.workerChans[0] <- "busy.test"

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.NoError(t, updater.ManualUpdate(ctx, "remote.test", userID))
	require.Error(t, ctx.Err())
	require.Eventually(t, func() bool { return db.isStale(userID) }, time.Second, time.Millisecond)

	select {
	case server := <-updater.workerChans[0]:
		require.EqualValues(t, "busy.test", server)
	case <-time.After(5 * time.Second):
		t.Fatal("the queued worker request disappeared")
	}
	select {
	case server := <-updater.workerChans[0]:
		require.EqualValues(t, "remote.test", server)
	case <-time.After(5 * time.Second):
		t.Fatal("the caller timeout dropped the worker wake-up")
	}
	updater.clearChannel(userID)
}

// A query for many users goes on to the next one when its time is up. The writes
// it leaves behind must not take up all of the database's connections.
func TestAbandonedStaleMarksDoNotFloodTheDatabase(t *testing.T) {
	const users = 200
	updater, db := newBlockedStaleUpdater(t, users)
	expired, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	for i := range users {
		require.ErrorIs(t, updater.ManualUpdate(expired, "remote.test", fmt.Sprintf("@user%d:remote.test", i)), context.DeadlineExceeded)
	}
	require.Eventually(t, func() bool { return db.writing.Load() > 0 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	close(db.release)
	require.Eventually(t, func() bool {
		stale, err := db.StaleDeviceLists(t.Context(), nil)
		return err == nil && len(stale) == users
	}, 5*time.Second, 5*time.Millisecond, "every list must still be marked stale")
	require.LessOrEqual(t, db.atOnce.Load(), int32(maxConcurrentStaleMarks))
}
