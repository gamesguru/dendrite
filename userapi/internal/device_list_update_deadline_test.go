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

// When the server's worker is behind, queries which are out of time must not queue
// up for it. The list stays marked stale, so the next query tries again.
func TestManualUpdateDoesNotStayInAFullQueue(t *testing.T) {
	const userID = "@elsie:remote.test"
	updater, db := newBlockedStaleUpdater(t, 1)
	close(db.release)
	updater.workerChans[0] <- "busy.test"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.NoError(t, updater.ManualUpdate(ctx, "remote.test", userID))
	require.True(t, db.isStale(userID))

	require.EqualValues(t, "busy.test", <-updater.workerChans[0])
	select {
	case serverName := <-updater.workerChans[0]:
		t.Fatalf("still queued for %s", serverName)
	case <-time.After(50 * time.Millisecond):
	}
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

func TestManualUpdatesCoalesceBlockedStaleMark(t *testing.T) {
	const userID = "@elsie:remote.test"
	updater, db := newBlockedStaleUpdater(t, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- updater.ManualUpdate(ctx, "remote.test", userID) }()
	require.Eventually(t, func() bool { return db.writing.Load() == 1 }, time.Second, time.Millisecond)
	require.ErrorIs(t, <-first, context.DeadlineExceeded)
	for range 100 {
		require.ErrorIs(t, updater.ManualUpdate(ctx, "remote.test", userID), context.DeadlineExceeded)
	}
	require.EqualValues(t, 1, db.writing.Load(), "repeated callers must reuse the outstanding write")
	close(db.release)
	require.Eventually(t, func() bool { return db.isStale(userID) }, time.Second, time.Millisecond)
	require.EqualValues(t, "remote.test", <-updater.workerChans[0])
	updater.clearChannel(userID)
}

// A caller which shares an earlier caller's write still waits for the devices,
// even if the earlier caller has given up.
func TestManualUpdateSharingAWriteWaitsForTheFetch(t *testing.T) {
	const userID = "@elsie:remote.test"
	updater, db := newBlockedStaleUpdater(t, 2)
	expired, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	require.ErrorIs(t, updater.ManualUpdate(expired, "remote.test", userID), context.DeadlineExceeded)
	require.Eventually(t, func() bool { return db.writing.Load() == 1 }, time.Second, time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- updater.ManualUpdate(t.Context(), "remote.test", userID) }()
	select {
	case err := <-done:
		t.Fatalf("returned before the list was marked stale: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(db.release)
	select {
	case err := <-done:
		t.Fatalf("returned before the devices were fetched: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	updater.clearChannel(userID)
	require.NoError(t, <-done)
}
