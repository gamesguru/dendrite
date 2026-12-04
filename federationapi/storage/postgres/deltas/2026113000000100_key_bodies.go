// Copyright 2026 The zendrite authors.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package deltas

import (
	"context"
	"database/sql"
	"fmt"
)

// UpBackfillServerKeyBodies seeds retained bodies from the current key rows.
func UpBackfillServerKeyBodies(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO keydb_server_key_bodies (server_name, server_key_id, server_name_and_key_id, valid_until_ts, expired_ts, server_key)
		SELECT server_name, server_key_id, server_name_and_key_id, valid_until_ts, expired_ts, server_key
		FROM keydb_server_keys
		WHERE TRUE
		ON CONFLICT (server_name, server_key_id, server_key) DO NOTHING
	`)
	if err != nil {
		return fmt.Errorf("failed to backfill server key bodies: %w", err)
	}
	return nil
}
