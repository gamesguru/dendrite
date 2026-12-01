// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/syncapi/storage"
)

// membershipWaitTimeout bounds how long a request waits for the sync API to
// catch up with a membership event the roomserver has already accepted.
const membershipWaitTimeout = 3 * time.Second

// WaitForMembershipInTopology polls until the sync API has the given membership
// event in its topology, or the timeout or context ends. It never fails the
// request: an event that doesn't arrive just gets the old behavior.
func WaitForMembershipInTopology(ctx context.Context, db storage.Database, eventID string) {
	if db == nil {
		return
	}
	WaitForTopologyEvent(ctx, eventID, func(ctx context.Context, eventID string) error {
		snapshot, err := db.NewDatabaseSnapshot(ctx)
		if err != nil {
			return err
		}
		defer snapshot.Rollback() //nolint:errcheck
		_, err = snapshot.EventPositionInTopology(ctx, eventID)
		return err
	})
}

// WaitForTopologyEvent is WaitForMembershipInTopology with the lookup supplied
// by the caller. The lookup returns sql.ErrNoRows while the event is missing.
// It reports whether the event was found before the wait ended.
func WaitForTopologyEvent(ctx context.Context, eventID string, lookup func(context.Context, string) error) bool {
	if eventID == "" {
		return false
	}
	// Bound the lookups as well as the waits between them, as a lookup can itself
	// block, for instance on a busy connection pool.
	ctx, cancel := context.WithTimeout(ctx, membershipWaitTimeout)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var lookupErr error
	for {
		err := lookup(ctx, eventID)
		if err == nil {
			return true
		}
		if !errors.Is(err, sql.ErrNoRows) {
			// A transient database error must not end the wait early.
			lookupErr = err
		}
		select {
		case <-ctx.Done():
			if lookupErr != nil && !errors.Is(lookupErr, context.Canceled) && !errors.Is(lookupErr, context.DeadlineExceeded) {
				logrus.WithError(lookupErr).WithField("event_id", eventID).Warn("Event lookup failed while waiting for the event")
			}
			return false
		case <-ticker.C:
		}
	}
}
