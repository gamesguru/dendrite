package roomserver_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rsinternal "codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

func TestMembershipsAtOutputPositionSingleConnection(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(nil, nil)
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		require.NoError(t, api.SendEvents(t.Context(), rsAPI, api.KindNew, room.Events(), "test", "test", "test", nil, false))
		db, _, err := cm.Connection(&cfg.RoomServer.Database)
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)
		members, incarnation, position, err := internalAPI.QueryMembershipsAtOutputPosition(ctx, room.ID, func(context.Context) (string, uint64, error) {
			return "stream", 123, nil
		})
		require.NoError(t, err)
		require.Equal(t, "stream", incarnation)
		require.EqualValues(t, 123, position)
		require.Len(t, members.JoinEvents, 1)
		require.Equal(t, alice.ID, *members.JoinEvents[0].StateKey)
	})
}
