// Copyright 2024 New Vector Ltd.
// Copyright 2021 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sqlite3

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/federationapi/storage/sqlite3/deltas"
	"codefloe.com/pat-s/zendrite/federationapi/storage/tables"
	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
)

const notaryServerKeysMetadataSchema = `
CREATE TABLE IF NOT EXISTS federationsender_notary_server_keys_metadata (
    notary_id BIGINT NOT NULL,
	server_name TEXT NOT NULL,
	key_id TEXT NOT NULL,
	UNIQUE (server_name, key_id)
);
CREATE TABLE IF NOT EXISTS federationsender_notary_server_keys_retention (
	server_name TEXT NOT NULL,
	key_id TEXT NOT NULL,
	expired_ts BIGINT NOT NULL,
	corroborated BOOLEAN NOT NULL,
	event_backed BOOLEAN NOT NULL DEFAULT 0,
	UNIQUE (server_name, key_id)
);
`

const upsertServerKeysSQL = "" +
	"INSERT INTO federationsender_notary_server_keys_metadata (notary_id, server_name, key_id) VALUES ($1, $2, $3)" +
	" ON CONFLICT (server_name, key_id) DO UPDATE SET notary_id = excluded.notary_id"

// for a given (server_name, key_id), find the existing notary ID and valid until. Used to check if we will replace it
// JOINs with the json table.
const selectNotaryKeyMetadataSQL = `
	SELECT federationsender_notary_server_keys_metadata.notary_id, valid_until FROM federationsender_notary_server_keys_json
	JOIN federationsender_notary_server_keys_metadata ON
	federationsender_notary_server_keys_metadata.notary_id = federationsender_notary_server_keys_json.notary_id
	WHERE federationsender_notary_server_keys_metadata.server_name = $1 AND federationsender_notary_server_keys_metadata.key_id = $2
`

// select the response which has the highest valid_until value
// JOINs with the json table.
const selectNotaryKeyResponsesSQL = `
	SELECT response_json FROM federationsender_notary_server_keys_json
	WHERE server_name = $1 AND valid_until = (
		SELECT MAX(valid_until) FROM federationsender_notary_server_keys_json WHERE server_name = $1
	)
`

// select the responses which have the given key IDs
// JOINs with the json table.
const selectNotaryKeyResponsesWithKeyIDsSQL = `
	SELECT response_json FROM federationsender_notary_server_keys_json
	JOIN federationsender_notary_server_keys_metadata ON
	federationsender_notary_server_keys_metadata.notary_id = federationsender_notary_server_keys_json.notary_id
	WHERE federationsender_notary_server_keys_json.server_name = $1 AND federationsender_notary_server_keys_metadata.key_id IN ($2)
	GROUP BY federationsender_notary_server_keys_json.notary_id
`

// Select all retained JSON responses for a server.
const selectAllServerKeysJSONSQL = `
	SELECT response_json FROM federationsender_notary_server_keys_json
	WHERE server_name = $1
`

const selectRetainedKeyIDsSQL = `SELECT key_id FROM federationsender_notary_server_keys_metadata WHERE server_name = $1`

// Delete a stored response which the metadata table no longer selects.
const deleteUnreferencedServerKeysJSONSQL = `
	DELETE FROM federationsender_notary_server_keys_json
	WHERE server_name = $1 AND response_json = $2 AND notary_id NOT IN (
		SELECT notary_id FROM federationsender_notary_server_keys_metadata
	)
`

const upsertKeyRetentionSQL = `
INSERT INTO federationsender_notary_server_keys_retention (server_name, key_id, expired_ts, corroborated)
VALUES ($1, $2, $3, $4)
ON CONFLICT (server_name, key_id) DO UPDATE SET
	expired_ts = CASE WHEN federationsender_notary_server_keys_retention.expired_ts > 0
		THEN federationsender_notary_server_keys_retention.expired_ts ELSE excluded.expired_ts END,
	corroborated = CASE WHEN federationsender_notary_server_keys_retention.corroborated OR excluded.corroborated THEN TRUE ELSE FALSE END
`

const markKeyEventBackedSQL = `
INSERT INTO federationsender_notary_server_keys_retention (server_name, key_id, expired_ts, corroborated, event_backed)
VALUES ($1, $2, 0, FALSE, TRUE)
ON CONFLICT (server_name, key_id) DO UPDATE SET event_backed = TRUE
WHERE federationsender_notary_server_keys_retention.event_backed = FALSE
`

const evictRetiredMetadataSQL = `
DELETE FROM federationsender_notary_server_keys_metadata WHERE server_name = $1 AND key_id IN (
	SELECT key_id FROM federationsender_notary_server_keys_retention
	WHERE server_name = $1 AND expired_ts > 0 AND event_backed = FALSE
	ORDER BY expired_ts DESC, key_id ASC LIMIT -1 OFFSET $2
)
`

const evictRetiredRetentionSQL = `
DELETE FROM federationsender_notary_server_keys_retention WHERE server_name = $1 AND key_id IN (
	SELECT key_id FROM federationsender_notary_server_keys_retention
	WHERE server_name = $1 AND expired_ts > 0 AND event_backed = FALSE
	ORDER BY expired_ts DESC, key_id ASC LIMIT -1 OFFSET $2
)
`

type notaryServerKeysMetadataStatements struct {
	db                              *sql.DB
	upsertServerKeysStmt            *sql.Stmt
	selectNotaryKeyResponsesStmt    *sql.Stmt
	selectNotaryKeyMetadataStmt     *sql.Stmt
	selectAllNotaryKeyResponsesStmt *sql.Stmt
	selectRetainedKeyIDsStmt        *sql.Stmt
	deleteUnreferencedJSONStmt      *sql.Stmt
	upsertKeyRetentionStmt          *sql.Stmt
	markKeyEventBackedStmt          *sql.Stmt
	evictRetiredMetadataStmt        *sql.Stmt
	evictRetiredRetentionStmt       *sql.Stmt
}

func NewSQLiteNotaryServerKeysMetadataTable(db *sql.DB) (s *notaryServerKeysMetadataStatements, err error) {
	s = &notaryServerKeysMetadataStatements{
		db: db,
	}
	_, err = db.Exec(notaryServerKeysMetadataSchema)
	if err != nil {
		return
	}
	m := sqlutil.NewMigrator(db)
	m.AddMigrations(sqlutil.Migration{
		Version: "federationapi: add event_backed to notary key retention",
		Up:      deltas.UpAddEventBacked,
	})
	if err = m.Up(context.Background()); err != nil {
		return
	}

	return s, sqlutil.StatementList{
		{&s.upsertServerKeysStmt, upsertServerKeysSQL},
		{&s.selectNotaryKeyResponsesStmt, selectNotaryKeyResponsesSQL},
		{&s.selectNotaryKeyMetadataStmt, selectNotaryKeyMetadataSQL},
		{&s.selectAllNotaryKeyResponsesStmt, selectAllServerKeysJSONSQL},
		{&s.selectRetainedKeyIDsStmt, selectRetainedKeyIDsSQL},
		{&s.deleteUnreferencedJSONStmt, deleteUnreferencedServerKeysJSONSQL},
		{&s.upsertKeyRetentionStmt, upsertKeyRetentionSQL},
		{&s.markKeyEventBackedStmt, markKeyEventBackedSQL},
		{&s.evictRetiredMetadataStmt, evictRetiredMetadataSQL},
		{&s.evictRetiredRetentionStmt, evictRetiredRetentionSQL},
	}.Prepare(db)
}

func (s *notaryServerKeysMetadataStatements) UpsertKeyRetention(
	ctx context.Context, txn *sql.Tx, serverName spec.ServerName, keyID gomatrixserverlib.KeyID,
	expiredTS spec.Timestamp, corroborated bool,
) error {
	stmt := txn.Stmt(s.upsertKeyRetentionStmt)
	defer internal.CloseAndLogIfError(ctx, stmt, "UpsertKeyRetention: failed to close statement")
	_, err := stmt.ExecContext(ctx, serverName, keyID, expiredTS, corroborated)
	return err
}

func (s *notaryServerKeysMetadataStatements) MarkKeyEventBacked(
	ctx context.Context, txn *sql.Tx, serverName spec.ServerName, keyID gomatrixserverlib.KeyID,
) error {
	stmt := txn.Stmt(s.markKeyEventBackedStmt)
	defer internal.CloseAndLogIfError(ctx, stmt, "MarkKeyEventBacked: failed to close statement")
	_, err := stmt.ExecContext(ctx, serverName, keyID)
	return err
}

func (s *notaryServerKeysMetadataStatements) EvictRetiredKeys(
	ctx context.Context, txn *sql.Tx, serverName spec.ServerName, limit int,
) error {
	metadataStmt := txn.Stmt(s.evictRetiredMetadataStmt)
	defer internal.CloseAndLogIfError(ctx, metadataStmt, "EvictRetiredKeys: failed to close metadata statement")
	if _, err := metadataStmt.ExecContext(ctx, serverName, limit); err != nil {
		return err
	}
	retentionStmt := txn.Stmt(s.evictRetiredRetentionStmt)
	defer internal.CloseAndLogIfError(ctx, retentionStmt, "EvictRetiredKeys: failed to close retention statement")
	_, err := retentionStmt.ExecContext(ctx, serverName, limit)
	return err
}

func (s *notaryServerKeysMetadataStatements) UpsertKey(
	ctx context.Context, txn *sql.Tx, serverName spec.ServerName, keyID gomatrixserverlib.KeyID, newNotaryID tables.NotaryID, newValidUntil spec.Timestamp,
) (tables.NotaryID, error) {
	notaryID := newNotaryID
	// see if the existing notary ID a) exists, b) has a longer valid_until
	var existingNotaryID tables.NotaryID
	var existingValidUntil spec.Timestamp
	selectNotaryKeyMetadataStmt := txn.Stmt(s.selectNotaryKeyMetadataStmt)
	defer selectNotaryKeyMetadataStmt.Close()
	if err := selectNotaryKeyMetadataStmt.QueryRowContext(ctx, serverName, keyID).Scan(&existingNotaryID, &existingValidUntil); err != nil {
		if err != sql.ErrNoRows {
			return 0, err
		}
	}
	if existingValidUntil.Time().After(newValidUntil.Time()) {
		// the existing valid_until is valid longer, so use that.
		return existingNotaryID, nil
	}
	// Rebind the key ID to the newer response. This applies even if the key
	// material differs: MSC4499 selects by greatest valid_until_ts, not arrival
	// order, and superseded bodies stay available through history.
	upsertServerKeysStmt := txn.Stmt(s.upsertServerKeysStmt)
	defer upsertServerKeysStmt.Close()
	_, err := upsertServerKeysStmt.ExecContext(ctx, notaryID, serverName, keyID)
	if err != nil {
		return 0, err
	}
	if err = selectNotaryKeyMetadataStmt.QueryRowContext(ctx, serverName, keyID).Scan(&existingNotaryID, &existingValidUntil); err != nil {
		return 0, err
	}
	return existingNotaryID, nil
}

func (s *notaryServerKeysMetadataStatements) SelectKeys(ctx context.Context, txn *sql.Tx, serverName spec.ServerName, keyIDs []gomatrixserverlib.KeyID) ([]gomatrixserverlib.ServerKeys, error) {
	var rows *sql.Rows
	var err error
	if len(keyIDs) == 0 {
		selectNotaryKeyResponsesStmt := txn.Stmt(s.selectNotaryKeyResponsesStmt)
		defer selectNotaryKeyResponsesStmt.Close()
		rows, err = selectNotaryKeyResponsesStmt.QueryContext(ctx, string(serverName))
	} else {
		iKeyIDs := make([]any, len(keyIDs)+1)
		iKeyIDs[0] = serverName
		for i := range keyIDs {
			iKeyIDs[i+1] = string(keyIDs[i])
		}
		sql := strings.Replace(selectNotaryKeyResponsesWithKeyIDsSQL, "($2)", sqlutil.QueryVariadicOffset(len(keyIDs), 1), 1)
		rows, err = s.db.QueryContext(ctx, sql, iKeyIDs...)
	}
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectNotaryKeyResponsesStmt close failed")
	var results []gomatrixserverlib.ServerKeys
	for rows.Next() {
		var sk gomatrixserverlib.ServerKeys
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(raw), &sk); err != nil {
			return nil, err
		}
		results = append(results, sk)
	}
	return results, rows.Err()
}

func (s *notaryServerKeysMetadataStatements) SelectAllKeys(ctx context.Context, txn *sql.Tx, serverName spec.ServerName) ([]gomatrixserverlib.ServerKeys, error) {
	stmt := txn.Stmt(s.selectAllNotaryKeyResponsesStmt)
	defer internal.CloseAndLogIfError(ctx, stmt, "SelectAllKeys: failed to close statement")
	rows, err := stmt.QueryContext(ctx, string(serverName))
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectAllKeys: rows.close() failed")
	var results []gomatrixserverlib.ServerKeys
	for rows.Next() {
		var sk gomatrixserverlib.ServerKeys
		var raw string
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal([]byte(raw), &sk); err != nil {
			return nil, err
		}
		results = append(results, sk)
	}
	return results, rows.Err()
}

func (s *notaryServerKeysMetadataStatements) SelectRetainedKeyIDs(ctx context.Context, txn *sql.Tx, serverName spec.ServerName) ([]gomatrixserverlib.KeyID, error) {
	stmt := txn.Stmt(s.selectRetainedKeyIDsStmt)
	defer internal.CloseAndLogIfError(ctx, stmt, "SelectRetainedKeyIDs: failed to close statement")
	rows, err := stmt.QueryContext(ctx, string(serverName))
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectRetainedKeyIDs: rows.close() failed")
	var ids []gomatrixserverlib.KeyID
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, gomatrixserverlib.KeyID(id))
	}
	return ids, rows.Err()
}

func (s *notaryServerKeysMetadataStatements) DeleteUnreferencedJSONResponse(
	ctx context.Context, txn *sql.Tx, serverName spec.ServerName, responseJSON []byte,
) error {
	stmt := txn.Stmt(s.deleteUnreferencedJSONStmt)
	defer internal.CloseAndLogIfError(ctx, stmt, "DeleteUnreferencedJSONResponse: failed to close statement")
	_, err := stmt.ExecContext(ctx, string(serverName), string(responseJSON))
	return err
}
