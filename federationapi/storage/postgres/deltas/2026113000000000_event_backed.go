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
	_, err := tx.ExecContext(ctx, `ALTER TABLE federationsender_notary_server_keys_retention
		ADD COLUMN IF NOT EXISTS event_backed BOOLEAN NOT NULL DEFAULT FALSE`)
	if err != nil {
		return fmt.Errorf("failed to execute upgrade: %w", err)
	}
	return nil
}
