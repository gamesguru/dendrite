package deltas_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/storage/sqlite3/deltas"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

func openSQLiteDeltaDB(t *testing.T) *sql.DB {
	t.Helper()
	connStr, cleanup := test.PrepareDBConnectionString(t, test.DBTypeSQLite)
	t.Cleanup(cleanup)
	db, err := sqlutil.Open(&config.DatabaseOptions{ConnectionString: config.DataSource(connStr)}, sqlutil.NewExclusiveWriter())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func TestUpAddEventBacked(t *testing.T) {
	db := openSQLiteDeltaDB(t)
	_, err := db.Exec(`CREATE TABLE federationsender_notary_server_keys_retention (
		server_name TEXT NOT NULL, key_id TEXT NOT NULL, expired_ts BIGINT NOT NULL,
		corroborated BOOLEAN NOT NULL, UNIQUE (server_name, key_id))`)
	require.NoError(t, err)
	txn, err := db.Begin()
	require.NoError(t, err)
	require.NoError(t, deltas.UpAddEventBacked(context.Background(), txn))
	require.NoError(t, txn.Commit())
	var count int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('federationsender_notary_server_keys_retention') WHERE name = 'event_backed'`).Scan(&count))
	require.Equal(t, 1, count)

	txn, err = db.Begin()
	require.NoError(t, err)
	require.NoError(t, deltas.UpAddEventBacked(context.Background(), txn))
	require.NoError(t, txn.Commit())
}

func TestUpBackfillServerKeyBodies(t *testing.T) {
	db := openSQLiteDeltaDB(t)
	_, err := db.Exec(`CREATE TABLE keydb_server_keys (
		server_name TEXT NOT NULL, server_key_id TEXT NOT NULL, server_name_and_key_id TEXT NOT NULL,
		valid_until_ts BIGINT NOT NULL, expired_ts BIGINT NOT NULL, server_key TEXT NOT NULL,
		UNIQUE (server_name, server_key_id))`)
	require.NoError(t, err)
	_, err = db.Exec(`CREATE TABLE keydb_server_key_bodies (
		server_name TEXT NOT NULL, server_key_id TEXT NOT NULL, server_name_and_key_id TEXT NOT NULL,
		valid_until_ts BIGINT NOT NULL, expired_ts BIGINT NOT NULL, server_key TEXT NOT NULL,
		PRIMARY KEY (server_name, server_key_id, server_key))`)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO keydb_server_keys VALUES
		('example.org', 'ed25519:active', 'example.org\x1fed25519:active', 9000, 0, 'active-body'),
		('example.org', 'ed25519:retired', 'example.org\x1fed25519:retired', 0, 8000, 'retired-body')`)
	require.NoError(t, err)
	txn, err := db.Begin()
	require.NoError(t, err)
	require.NoError(t, deltas.UpBackfillServerKeyBodies(context.Background(), txn))
	require.NoError(t, txn.Commit())
	rows, err := db.Query(`SELECT server_key_id, valid_until_ts, expired_ts, server_key FROM keydb_server_key_bodies ORDER BY server_key_id`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	type keyBody struct {
		id             string
		valid, expired int64
		body           string
	}
	var got []keyBody
	for rows.Next() {
		var item keyBody
		require.NoError(t, rows.Scan(&item.id, &item.valid, &item.expired, &item.body))
		got = append(got, item)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []keyBody{{"ed25519:active", 9000, 0, "active-body"}, {"ed25519:retired", 0, 8000, "retired-body"}}, got)
}
