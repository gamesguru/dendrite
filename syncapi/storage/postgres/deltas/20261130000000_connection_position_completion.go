// Copyright 2026 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package deltas

import (
	"context"
	"database/sql"
	"fmt"
)

// UpAddConnectionPositionCompletion adds a flag for positions that are still
// being written, so cleanup can remove unfinished ones without touching newer
// positions completed by an overlapping response. Existing rows default to
// complete.
func UpAddConnectionPositionCompletion(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `
		ALTER TABLE syncapi_sliding_sync_connection_positions
		ADD COLUMN IF NOT EXISTS incomplete BOOLEAN NOT NULL DEFAULT FALSE
	`); err != nil {
		return fmt.Errorf("failed to add connection position completion flag: %w", err)
	}
	return nil
}
