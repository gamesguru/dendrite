// Copyright 2024 New Vector Ltd.
// Copyright 2019, 2020 The Matrix.org Foundation C.I.C.
// Copyright 2017, 2018 New Vector Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package postgres

import (
	"context"
	"database/sql"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
)

const serverSigningKeysSchema = `
-- A cache of signing keys downloaded from remote servers.
CREATE TABLE IF NOT EXISTS keydb_server_keys (
	-- The name of the matrix server the key is for.
	server_name TEXT NOT NULL,
	-- The ID of the server key.
	server_key_id TEXT NOT NULL,
	-- Combined server name and key ID separated by the ASCII unit separator
	-- to make it easier to run bulk queries.
	server_name_and_key_id TEXT NOT NULL,
	-- When the key is valid until as a millisecond timestamp.
	-- 0 if this is an expired key (in which case expired_ts will be non-zero)
	valid_until_ts BIGINT NOT NULL,
	-- When the key expired as a millisecond timestamp.
	-- 0 if this is an active key (in which case valid_until_ts will be non-zero)
	expired_ts BIGINT NOT NULL,
	-- The base64-encoded public key.
	server_key TEXT NOT NULL,
	CONSTRAINT keydb_server_keys_unique UNIQUE (server_name, server_key_id)
);

CREATE INDEX IF NOT EXISTS keydb_server_name_and_key_id ON keydb_server_keys (server_name_and_key_id);

-- Every body ever retained for a key ID, including superseded colliding
-- bodies. The ordinary key cache above keeps only the current body.
CREATE TABLE IF NOT EXISTS keydb_server_key_bodies (
	server_name TEXT NOT NULL,
	server_key_id TEXT NOT NULL,
	server_name_and_key_id TEXT NOT NULL,
	valid_until_ts BIGINT NOT NULL,
	expired_ts BIGINT NOT NULL,
	server_key TEXT NOT NULL,
	PRIMARY KEY (server_name, server_key_id, server_key)
);
CREATE INDEX IF NOT EXISTS keydb_server_key_bodies_name_and_key_id ON keydb_server_key_bodies (server_name_and_key_id);

-- Retain current keys stored before bodies were kept separately, before a
-- replacement can overwrite them. Rows already retained are left unchanged.
INSERT INTO keydb_server_key_bodies
	(server_name, server_key_id, server_name_and_key_id, valid_until_ts, expired_ts, server_key)
	SELECT server_name, server_key_id, server_name_and_key_id, valid_until_ts, expired_ts, server_key
	FROM keydb_server_keys
	ON CONFLICT (server_name, server_key_id, server_key) DO NOTHING;
`

const bulkSelectServerSigningKeysSQL = "" +
	"SELECT server_name, server_key_id, valid_until_ts, expired_ts, " +
	"   server_key FROM keydb_server_keys" +
	" WHERE server_name_and_key_id = ANY($1)"

const upsertServerSigningKeysSQL = "" +
	"INSERT INTO keydb_server_keys (server_name, server_key_id," +
	" server_name_and_key_id, valid_until_ts, expired_ts, server_key)" +
	" VALUES ($1, $2, $3, $4, $5, $6)" +
	" ON CONFLICT ON CONSTRAINT keydb_server_keys_unique" +
	" DO UPDATE SET valid_until_ts = $4," +
	// An expiry belongs to the key material, so new material does not inherit it.
	" expired_ts = CASE WHEN keydb_server_keys.server_key = EXCLUDED.server_key" +
	" THEN GREATEST(keydb_server_keys.expired_ts, $5) ELSE $5 END," +
	" server_key = EXCLUDED.server_key" +
	" WHERE keydb_server_keys.server_key = EXCLUDED.server_key OR keydb_server_keys.valid_until_ts <= $4"

// backfillServerKeyBodiesSQL seeds retained bodies from the current key rows.
// Bodies written by newer builds are already present; DO NOTHING keeps repeated
// startups idempotent and preserves the oldest retained evidence.
const backfillServerKeyBodiesSQL = `
	INSERT INTO keydb_server_key_bodies (server_name, server_key_id, server_name_and_key_id, valid_until_ts, expired_ts, server_key)
	SELECT server_name, server_key_id, server_name_and_key_id, valid_until_ts, expired_ts, server_key
	FROM keydb_server_keys
	ON CONFLICT (server_name, server_key_id, server_key) DO NOTHING
`

const bulkSelectServerKeyBodiesSQL = "" +
	"SELECT server_name, server_key_id, valid_until_ts, expired_ts, " +
	"   server_key FROM keydb_server_key_bodies" +
	" WHERE server_name_and_key_id = ANY($1)"

const upsertServerKeyBodiesSQL = "" +
	"INSERT INTO keydb_server_key_bodies (server_name, server_key_id," +
	" server_name_and_key_id, valid_until_ts, expired_ts, server_key)" +
	" VALUES ($1, $2, $3, $4, $5, $6)" +
	" ON CONFLICT (server_name, server_key_id, server_key)" +
	" DO UPDATE SET valid_until_ts = GREATEST(keydb_server_key_bodies.valid_until_ts, $4)," +
	" expired_ts = GREATEST(keydb_server_key_bodies.expired_ts, $5)"

type serverSigningKeyStatements struct {
	bulkSelectServerKeysStmt      *sql.Stmt
	bulkSelectServerKeyBodiesStmt *sql.Stmt
	upsertServerKeysStmt          *sql.Stmt
	upsertServerKeyBodiesStmt     *sql.Stmt
}

func NewPostgresServerSigningKeysTable(db *sql.DB) (s *serverSigningKeyStatements, err error) {
	s = &serverSigningKeyStatements{}
	_, err = db.Exec(serverSigningKeysSchema)
	if err != nil {
		return
	}
	if _, err = db.Exec(backfillServerKeyBodiesSQL); err != nil {
		return
	}
	return s, sqlutil.StatementList{
		{&s.bulkSelectServerKeysStmt, bulkSelectServerSigningKeysSQL},
		{&s.bulkSelectServerKeyBodiesStmt, bulkSelectServerKeyBodiesSQL},
		{&s.upsertServerKeysStmt, upsertServerSigningKeysSQL},
		{&s.upsertServerKeyBodiesStmt, upsertServerKeyBodiesSQL},
	}.Prepare(db)
}

func (s *serverSigningKeyStatements) BulkSelectServerKeys(
	ctx context.Context, txn *sql.Tx,
	requests map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp,
) (map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult, error) {
	var nameAndKeyIDs []string
	for request := range requests {
		nameAndKeyIDs = append(nameAndKeyIDs, nameAndKeyID(request))
	}
	stmt := s.bulkSelectServerKeysStmt
	rows, err := stmt.QueryContext(ctx, nameAndKeyIDs)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "bulkSelectServerKeys: rows.close() failed")
	results := map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult{}

	var serverName string
	var keyID string
	var key string
	var validUntilTS int64
	var expiredTS int64
	var vk gomatrixserverlib.VerifyKey
	for rows.Next() {
		if err = rows.Scan(&serverName, &keyID, &validUntilTS, &expiredTS, &key); err != nil {
			return nil, err
		}
		r := gomatrixserverlib.PublicKeyLookupRequest{
			ServerName: spec.ServerName(serverName),
			KeyID:      gomatrixserverlib.KeyID(keyID),
		}
		err = vk.Key.Decode(key)
		if err != nil {
			return nil, err
		}
		results[r] = gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    vk,
			ValidUntilTS: spec.Timestamp(validUntilTS),
			ExpiredTS:    spec.Timestamp(expiredTS),
		}
	}
	return results, rows.Err()
}

func (s *serverSigningKeyStatements) UpsertServerKeys(
	ctx context.Context, txn *sql.Tx,
	request gomatrixserverlib.PublicKeyLookupRequest,
	key gomatrixserverlib.PublicKeyLookupResult,
) error {
	stmt := sqlutil.TxStmt(txn, s.upsertServerKeysStmt)
	_, err := stmt.ExecContext(
		ctx,
		string(request.ServerName),
		string(request.KeyID),
		nameAndKeyID(request),
		key.ValidUntilTS,
		key.ExpiredTS,
		key.Key.Encode(),
	)
	return err
}

func (s *serverSigningKeyStatements) BulkSelectServerKeyBodies(
	ctx context.Context, txn *sql.Tx,
	requests map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp,
) (map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult, error) {
	var nameAndKeyIDs []string
	for request := range requests {
		nameAndKeyIDs = append(nameAndKeyIDs, nameAndKeyID(request))
	}
	stmt := sqlutil.TxStmt(txn, s.bulkSelectServerKeyBodiesStmt)
	rows, err := stmt.QueryContext(ctx, nameAndKeyIDs)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "BulkSelectServerKeyBodies: rows.close() failed")
	results := map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult{}
	for rows.Next() {
		var serverName, keyID, key string
		var validUntilTS, expiredTS int64
		if err = rows.Scan(&serverName, &keyID, &validUntilTS, &expiredTS, &key); err != nil {
			return nil, err
		}
		var vk gomatrixserverlib.VerifyKey
		if err = vk.Key.Decode(key); err != nil {
			return nil, err
		}
		request := gomatrixserverlib.PublicKeyLookupRequest{
			ServerName: spec.ServerName(serverName),
			KeyID:      gomatrixserverlib.KeyID(keyID),
		}
		results[request] = append(results[request], gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    vk,
			ValidUntilTS: spec.Timestamp(validUntilTS),
			ExpiredTS:    spec.Timestamp(expiredTS),
		})
	}
	return results, rows.Err()
}

func (s *serverSigningKeyStatements) UpsertServerKeyBody(
	ctx context.Context, txn *sql.Tx,
	request gomatrixserverlib.PublicKeyLookupRequest,
	key gomatrixserverlib.PublicKeyLookupResult,
) error {
	stmt := sqlutil.TxStmt(txn, s.upsertServerKeyBodiesStmt)
	_, err := stmt.ExecContext(
		ctx,
		string(request.ServerName),
		string(request.KeyID),
		nameAndKeyID(request),
		key.ValidUntilTS,
		key.ExpiredTS,
		key.Key.Encode(),
	)
	return err
}

func nameAndKeyID(request gomatrixserverlib.PublicKeyLookupRequest) string {
	return string(request.ServerName) + "\x1F" + string(request.KeyID)
}
