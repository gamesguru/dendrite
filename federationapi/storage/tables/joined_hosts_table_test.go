package tables_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/storage/postgres"
	"codefloe.com/pat-s/zendrite/federationapi/storage/sqlite3"
	"codefloe.com/pat-s/zendrite/federationapi/storage/tables"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

func TestSelectRoomsWithJoinedHostsPages(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := sqlutil.Open(&config.DatabaseOptions{
			ConnectionString: config.DataSource(connStr),
		}, sqlutil.NewExclusiveWriter())
		require.NoError(t, err)
		var tab tables.FederationJoinedHosts
		switch dbType {
		case test.DBTypePostgres:
			// Preparing the joined hosts statements needs the blacklist table.
			_, err = postgres.NewPostgresBlacklistTable(db)
			require.NoError(t, err)
			tab, err = postgres.NewPostgresJoinedHostsTable(db)
		case test.DBTypeSQLite:
			tab, err = sqlite3.NewSQLiteJoinedHostsTable(db)
		}
		require.NoError(t, err)

		ctx := t.Context()
		for i, roomID := range []string{"!c:test", "!a:test", "!b:test", "!a:test"} {
			require.NoError(t, tab.InsertJoinedHosts(ctx, nil, roomID, string(rune('a'+i)), "remote"))
		}
		page, err := tab.SelectRoomsWithJoinedHosts(ctx, "", 2)
		require.NoError(t, err)
		require.Equal(t, []string{"!a:test", "!b:test"}, page)
		page, err = tab.SelectRoomsWithJoinedHosts(ctx, "!b:test", 2)
		require.NoError(t, err)
		require.Equal(t, []string{"!c:test"}, page)
	})
}
