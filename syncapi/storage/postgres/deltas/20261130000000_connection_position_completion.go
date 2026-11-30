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

// UpAddConnectionPositionCompletion marks positions that were only partly
// written. Cleanup can remove those without touching newer positions that were
// completed by an overlapping response.
func UpAddConnectionPositionCompletion(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `
		ALTER TABLE syncapi_sliding_sync_connection_positions
		ADD COLUMN IF NOT EXISTS incomplete BOOLEAN NOT NULL DEFAULT FALSE
	`); err != nil {
		return fmt.Errorf("failed to add connection position completion flag: %w", err)
	}
	return nil
}
