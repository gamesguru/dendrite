// Copyright 2026 The Zendrite Authors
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
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type retryableGapAPI struct {
	unmovedGapAPI
}

func (a *retryableGapAPI) PerformBackfill(ctx context.Context, req *api.PerformBackfillRequest, res *api.PerformBackfillResponse) error {
	err := a.unmovedGapAPI.PerformBackfill(ctx, req, res)
	res.RetryableEvents = []string{"$withheld-retryable"}
	return err
}

// A transient authorization failure withholds an event from the backfill
// response; although the frontier looks unchanged, the page must stay
// incomplete so pagination retries instead of stepping past the gap.
func TestRetryableWithheldBackfillRemainsIncomplete(t *testing.T) {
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

		federation := &retryableGapAPI{unmovedGapAPI: unmovedGapAPI{
			join: all[1], around: []*rstypes.HeaderedEvent{all[gap-1], all[gap+2]},
		}}
		req := &messagesReq{
			ctx: ctx, db: db, snapshot: snapshot, rsAPI: federation,
			cfg:    &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
			roomID: room.ID, device: &userapi.Device{UserID: alice.ID}, deviceUserID: *aliceID,
			filter: &synctypes.RoomEventFilter{Limit: 20},
		}
		events, incomplete, err := req.backfillBackwardUntilComplete(extremities, nil, 20)
		require.NoError(t, err)
		require.NotEmpty(t, events)
		require.True(t, incomplete, "a retryable withheld event must keep the cursor in place")
	})
}
