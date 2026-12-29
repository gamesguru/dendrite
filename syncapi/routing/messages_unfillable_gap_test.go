// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// When the servers answer but the missing events never arrive, for example
// because they fail authorization, retrying cannot help. The page must hold the
// stored history on both sides of the gap rather than fail for good, and the
// gap must stay recorded so that it can still be filled later.
func TestUnfillableGapDoesNotBlockStoredHistory(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		ctx := context.Background()
		db, err := storage.NewSyncServerDatasource(ctx, sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		for _, body := range []string{"older 1", "older 2", "lost 1", "lost 2", "newer 1", "newer 2"} {
			room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": body})
		}
		msgs := room.Events()[len(room.Events())-6:]
		older, newer := msgs[:2], msgs[4:]
		aliceID, err := spec.NewUserID(alice.ID, true)
		require.NoError(t, err)
		for _, ev := range append(append([]*rstypes.HeaderedEvent{}, room.Events()[:len(room.Events())-6]...), append(older, newer...)...) {
			ev.UserID = *aliceID
			_, err = db.WriteEvent(ctx, ev, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}

		snapshot, err := db.NewDatabaseTransaction(ctx)
		require.NoError(t, err)
		defer func() { _ = snapshot.Rollback() }()
		page := make([]types.StreamEvent, 0, len(newer))
		for i := len(newer) - 1; i >= 0; i-- {
			position, posErr := snapshot.EventPositionInTopology(ctx, newer[i].EventID())
			require.NoError(t, posErr)
			page = append(page, types.StreamEvent{HeaderedEvent: newer[i], StreamPosition: position.PDUPosition})
		}
		// Every round returns the events around the gap, never the lost ones, so
		// the frontier does not move.
		around := []*rstypes.HeaderedEvent{older[1], newer[0]}
		federation := &sequencedBackfillAPI{batches: [][]*rstypes.HeaderedEvent{around, around, around}}
		req := &messagesReq{
			ctx: ctx, db: db, snapshot: snapshot, rsAPI: federation,
			cfg:              &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
			roomID:           room.ID,
			device:           &userapi.Device{UserID: alice.ID},
			backwardOrdering: true,
			from:             &types.TopologyToken{Depth: 1 << 40, PDUPosition: 1 << 40},
			to:               &types.TopologyToken{},
			filter:           &synctypes.RoomEventFilter{Limit: 20},
		}
		events, err := req.handleNonEmptyEventsSlice(page)
		require.NoError(t, err)
		got := map[string]bool{}
		for _, ev := range events {
			got[ev.EventID()] = true
		}
		for _, ev := range []*rstypes.HeaderedEvent{newer[0], newer[1], older[1]} {
			require.True(t, got[ev.EventID()], "stored event %s is missing from the page", ev.Content())
		}

		after, err := db.NewDatabaseTransaction(ctx)
		require.NoError(t, err)
		defer func() { _ = after.Rollback() }()
		extremities, err := after.BackwardExtremitiesForRoom(ctx, room.ID)
		require.NoError(t, err)
		require.Contains(t, extremities, newer[0].EventID(), "the gap must stay recorded")
	})
}
