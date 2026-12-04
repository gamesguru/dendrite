// Copyright 2026 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// pooledRoomserver needs a connection from the sync API's pool to answer, as the
// roomserver does when both share a database.
type pooledRoomserver struct {
	api.SyncRoomserverAPI
	db       storage.Database
	probeErr chan error
}

func (r *pooledRoomserver) QueryEventsByID(ctx context.Context, _ *api.QueryEventsByIDRequest, _ *api.QueryEventsByIDResponse) error {
	_, err := r.db.Events(ctx, []string{"$probe"})
	r.probeErr <- err
	return err
}

// GetEvent must not hold a connection while it calls the roomserver, or enough
// concurrent requests deadlock the pool. With a single connection one is enough.
func TestGetEventHoldsNoConnectionAcrossRoomserverCalls(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(nil, config.DatabaseOptions{})
		db, err := storage.NewSyncServerDatasource(context.Background(), cm, &config.DatabaseOptions{
			ConnectionString:   config.DataSource(connStr),
			MaxOpenConnections: 1,
		})
		require.NoError(t, err)

		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		event := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "hello"})
		_, err = db.WriteEvent(context.Background(), event, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		// Against the old transaction-holding GetEvent, the roomserver's query
		// cannot borrow the only connection and returns an error at this deadline.
		ctx, cancel := context.WithTimeoutCause(context.Background(), 2*time.Second, context.DeadlineExceeded)
		defer cancel()
		rsAPI := &pooledRoomserver{db: db, probeErr: make(chan error, 1)}
		req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
		response := GetEvent(req, &userapi.Device{UserID: alice.ID}, room.ID, event.EventID(), &config.SyncAPI{}, db, rsAPI)

		require.Len(t, rsAPI.probeErr, 1, "the roomserver was never called")
		assert.NoError(t, <-rsAPI.probeErr, "no connection was left for the roomserver")
		assert.Equal(t, http.StatusNotFound, response.Code, "the roomserver lookup should complete and report its empty result")
	})
}
