// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package tables_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
)

// Accepting a rejected event must drop its snapshot, which may leave out state
// from prev events that were rejected with it. Other writes must keep it.
func TestInsertEventClearsSnapshotOfAcceptedEvent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		tab, closeDB := mustCreateEventsTable(t, dbType)
		defer closeDB()
		ctx := context.Background()
		nid, _, err := tab.InsertEvent(ctx, nil, 1, 1, 1, "$event", nil, 1, true)
		require.NoError(t, err)
		require.NoError(t, tab.UpdateEventState(ctx, nil, nid, 7))

		_, snapshot, err := tab.InsertEvent(ctx, nil, 1, 1, 1, "$event", nil, 1, true)
		require.NoError(t, err)
		require.Equal(t, types.StateSnapshotNID(7), snapshot, "still rejected")

		sameNID, snapshot, err := tab.InsertEvent(ctx, nil, 1, 1, 1, "$event", nil, 1, false)
		require.NoError(t, err)
		require.Equal(t, nid, sameNID)
		require.Zero(t, snapshot, "accepted")
	})
}
