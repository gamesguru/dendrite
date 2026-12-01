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

// UpAddEventBacked adds event-backed retention to databases which predate it.
func UpAddEventBacked(ctx context.Context, tx *sql.Tx) error {
	// SQLite has no ADD COLUMN IF NOT EXISTS, and new databases already have
	// the column.
	var count int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('federationsender_notary_server_keys_retention') WHERE name = 'event_backed'`).Scan(&count)
	if err != nil {
		return fmt.Errorf("failed to check for event_backed: %w", err)
	}
	if count > 0 {
		return nil
	}
	_, err = tx.ExecContext(ctx, `ALTER TABLE federationsender_notary_server_keys_retention
		ADD COLUMN event_backed BOOLEAN NOT NULL DEFAULT 0`)
	if err != nil {
		return fmt.Errorf("failed to execute upgrade: %w", err)
	}
	return nil
}
