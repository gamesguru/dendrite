// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"context"
	"fmt"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// A stalled frontier is not an incomplete page: returning incomplete makes an
// empty page answer 429 on every retry instead of ending obtainable history.
func TestStalledBackfillIsNotIncomplete(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		ctx := t.Context()
		db, err := storage.NewSyncServerDatasource(ctx, sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)
		alice := test.NewUser(t)
		aliceID, err := spec.NewUserID(alice.ID, true)
		require.NoError(t, err)
		room := test.NewRoom(t, alice)
		for i := range 9 {
			room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": i})
		}
		all := room.Events()
		gap := len(all) - 5
		for _, ev := range append(append([]*rstypes.HeaderedEvent{}, all[:gap]...), all[gap+2:]...) {
			ev.UserID = *aliceID
			_, err = db.WriteEvent(ctx, ev, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}
		snapshot, err := db.NewDatabaseTransaction(ctx)
		require.NoError(t, err)
		defer func() { _ = snapshot.Rollback() }()
		extremities, err := snapshot.BackwardExtremitiesForRoom(ctx, room.ID)
		require.NoError(t, err)
		require.NotEmpty(t, extremities)

		federation := &unmovedGapAPI{join: all[1], around: []*rstypes.HeaderedEvent{all[gap-1], all[gap+2]}}
		req := &messagesReq{
			ctx: ctx, db: db, snapshot: snapshot, rsAPI: federation,
			cfg:    &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
			roomID: room.ID, device: &userapi.Device{UserID: alice.ID}, deviceUserID: *aliceID,
			filter: &synctypes.RoomEventFilter{Limit: 20},
		}
		events, incomplete, err := req.backfillBackwardUntilComplete(extremities, nil, 20)
		require.NoError(t, err)
		require.NotEmpty(t, events)
		require.False(t, incomplete, "a frontier that cannot move is not incomplete")
	})
}

// An empty page with no stored history below the gap must end instead of
// returning 429 on every retry, while the gap marker stays for a later fill.
func TestPagingEmptyHistoryAtUnfillableGap(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		ctx := t.Context()
		db, err := storage.NewSyncServerDatasource(ctx, sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)
		alice := test.NewUser(t)
		aliceID, err := spec.NewUserID(alice.ID, true)
		require.NoError(t, err)
		room := test.NewRoom(t, alice)
		for i := range 9 {
			room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": i})
		}
		all := room.Events()
		gap := len(all) - 5
		stored := all[gap+2:]
		for _, ev := range stored {
			ev.UserID = *aliceID
			_, err = db.WriteEvent(ctx, ev, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}
		federation := &unmovedGapAPI{join: all[1]}

		seen := map[string]bool{}
		from := types.TopologyToken{Depth: 1 << 40, PDUPosition: 1 << 40}
		completed := false
		for range 20 {
			snapshot, err := db.NewDatabaseTransaction(ctx)
			require.NoError(t, err)
			req := &messagesReq{
				ctx: ctx, db: db, snapshot: snapshot, rsAPI: federation,
				cfg:    &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
				roomID: room.ID, device: &userapi.Device{UserID: alice.ID}, deviceUserID: *aliceID,
				backwardOrdering: true, fromTopologyToken: true, from: &from, to: &types.TopologyToken{},
				filter: &synctypes.RoomEventFilter{Limit: 2},
			}
			page, _, end, err := req.retrieveEvents(ctx, federation)
			_ = snapshot.Rollback()
			require.NoError(t, err, "page from %v", from)
			for _, ev := range page {
				seen[ev.EventID] = true
			}
			if end == (types.TopologyToken{}) {
				completed = true
				break
			}
			from = end
		}
		require.True(t, completed, "pagination did not reach the end")
		for i, ev := range stored {
			require.True(t, seen[ev.EventID()], "stored event %d of %d was skipped", i, len(stored))
		}
		after, err := db.NewDatabaseTransaction(ctx)
		require.NoError(t, err)
		defer func() { _ = after.Rollback() }()
		extremities, err := after.BackwardExtremitiesForRoom(ctx, room.ID)
		require.NoError(t, err)
		require.Contains(t, extremities, all[gap+2].EventID(), "the gap must stay recorded")
	})
}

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

// unmovedGapAPI answers every backfill with the same events around a gap.
type unmovedGapAPI struct {
	sequencedBackfillAPI
	around []*rstypes.HeaderedEvent
	join   *rstypes.HeaderedEvent // the requesting user's membership at every event
}

func (a *unmovedGapAPI) PerformBackfill(_ context.Context, _ *api.PerformBackfillRequest, res *api.PerformBackfillResponse) error {
	a.calls++
	res.Events = a.around
	res.HistoryVisibility = gomatrixserverlib.HistoryVisibilityShared
	return nil
}

func (*unmovedGapAPI) QueryEventsByID(context.Context, *api.QueryEventsByIDRequest, *api.QueryEventsByIDResponse) error {
	return nil
}

func (*unmovedGapAPI) QuerySenderIDForUser(_ context.Context, _ spec.RoomID, userID spec.UserID) (*spec.SenderID, error) {
	senderID := spec.SenderID(userID.String())
	return &senderID, nil
}

func (*unmovedGapAPI) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

func (*unmovedGapAPI) QueryErasedUsers(context.Context, []string) (map[string]struct{}, error) {
	return nil, nil
}

func (a *unmovedGapAPI) QueryMembershipAtEvent(_ context.Context, _ spec.RoomID, eventIDs []string, _ spec.SenderID) (map[string]*rstypes.HeaderedEvent, error) {
	memberships := make(map[string]*rstypes.HeaderedEvent, len(eventIDs))
	for _, id := range eventIDs {
		memberships[id] = a.join
	}
	return memberships, nil
}

// Paging from the newest event to the end must return everything stored, on
// whichever side of the gap a page starts.
func TestPagingPassesUnfillableGap(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := storage.NewSyncServerDatasource(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}), &config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		})
		require.NoError(t, err)
		for _, limit := range []int{1, 2, 3, 20} {
			for _, around := range []string{"both sides", "above", "below", "nothing"} {
				t.Run(fmt.Sprintf("limit %d, servers return %s", limit, around), func(t *testing.T) {
					ctx := t.Context()
					alice := test.NewUser(t)
					aliceID, err := spec.NewUserID(alice.ID, true)
					require.NoError(t, err)
					room := test.NewRoom(t, alice)
					for i := range 9 {
						room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": i})
					}
					all := room.Events()
					gap := len(all) - 5
					stored := append(append([]*rstypes.HeaderedEvent{}, all[:gap]...), all[gap+2:]...)
					for _, ev := range stored {
						ev.UserID = *aliceID
						_, err = db.WriteEvent(ctx, ev, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
						require.NoError(t, err)
					}
					federation := &unmovedGapAPI{join: all[1], around: map[string][]*rstypes.HeaderedEvent{
						"both sides": {all[gap-1], all[gap+2]}, "above": {all[gap+2]}, "below": {all[gap-1]}, "nothing": nil,
					}[around]}

					seen := map[string]bool{}
					from := types.TopologyToken{Depth: 1 << 40, PDUPosition: 1 << 40}
					for range 40 {
						snapshot, err := db.NewDatabaseTransaction(ctx)
						require.NoError(t, err)
						req := &messagesReq{
							ctx: ctx, db: db, snapshot: snapshot, rsAPI: federation,
							cfg:    &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
							roomID: room.ID, device: &userapi.Device{UserID: alice.ID}, deviceUserID: *aliceID,
							backwardOrdering: true, fromTopologyToken: true, from: &from, to: &types.TopologyToken{},
							filter: &synctypes.RoomEventFilter{Limit: limit},
						}
						page, _, end, err := req.retrieveEvents(ctx, federation)
						_ = snapshot.Rollback()
						require.NoError(t, err, "page from %v", from)
						for _, ev := range page {
							seen[ev.EventID] = true
						}
						if end == (types.TopologyToken{}) {
							break
						}
						require.NotEqual(t, from, end, "the cursor is stuck")
						from = end
					}
					for i, ev := range stored {
						require.True(t, seen[ev.EventID()], "stored event %d of %d was skipped", i, len(stored))
					}
				})
			}
		}
	})
}
