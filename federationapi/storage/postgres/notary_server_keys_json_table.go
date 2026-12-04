// Copyright 2024 New Vector Ltd.
// Copyright 2021 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/federationapi/storage/tables"
	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
)

const notaryServerKeysJSONSchema = `
CREATE SEQUENCE IF NOT EXISTS federationsender_notary_server_keys_json_pkey;
CREATE TABLE IF NOT EXISTS federationsender_notary_server_keys_json (
    notary_id BIGINT PRIMARY KEY NOT NULL DEFAULT nextval('federationsender_notary_server_keys_json_pkey'),
	response_json TEXT NOT NULL,
	server_name TEXT NOT NULL,
	valid_until BIGINT NOT NULL
);
`

const insertServerKeysJSONSQL = "" +
	"INSERT INTO federationsender_notary_server_keys_json (response_json, server_name, valid_until) VALUES ($1, $2, $3)" +
	" RETURNING notary_id"

// An identical response is stored once, with the greatest valid_until seen.
const updateServerKeysJSONSQL = "" +
	"UPDATE federationsender_notary_server_keys_json" +
	" SET valid_until = CASE WHEN valid_until < $3 THEN $3 ELSE valid_until END" +
	" WHERE response_json = $1 AND server_name = $2" +
	" RETURNING notary_id"

const notaryServerKeysJSONIndexSQL = `
CREATE INDEX IF NOT EXISTS federationsender_notary_server_keys_json_server_name_idx
	ON federationsender_notary_server_keys_json (server_name);
`

type notaryServerKeysStatements struct {
	db                       *sql.DB
	insertServerKeysJSONStmt *sql.Stmt
	updateServerKeysJSONStmt *sql.Stmt
}

func NewPostgresNotaryServerKeysTable(db *sql.DB) (s *notaryServerKeysStatements, err error) {
	s = &notaryServerKeysStatements{
		db: db,
	}
	_, err = db.Exec(notaryServerKeysJSONSchema + notaryServerKeysJSONIndexSQL)
	if err != nil {
		return
	}

	return s, sqlutil.StatementList{
		{&s.insertServerKeysJSONStmt, insertServerKeysJSONSQL},
		{&s.updateServerKeysJSONStmt, updateServerKeysJSONSQL},
	}.Prepare(db)
}

func (s *notaryServerKeysStatements) InsertJSONResponse(
	ctx context.Context, txn *sql.Tx, keyQueryResponseJSON gomatrixserverlib.ServerKeys, serverName spec.ServerName, validUntil spec.Timestamp,
) (tables.NotaryID, error) {
	var notaryID tables.NotaryID
	updateStmt := txn.Stmt(s.updateServerKeysJSONStmt)
	defer internal.CloseAndLogIfError(ctx, updateStmt, "InsertJSONResponse: failed to close update statement")
	err := updateStmt.QueryRowContext(ctx, string(keyQueryResponseJSON.Raw), serverName, validUntil).Scan(&notaryID)
	if !errors.Is(err, sql.ErrNoRows) {
		return notaryID, err
	}
	stmt := txn.Stmt(s.insertServerKeysJSONStmt)
	defer stmt.Close()
	err = stmt.QueryRowContext(ctx, string(keyQueryResponseJSON.Raw), serverName, validUntil).Scan(&notaryID)
	return notaryID, err
}
