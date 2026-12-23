// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package tables

import (
	"context"
	"database/sql"
)

// AddDelayedEventStable records whether a delayed event was scheduled through
// the stable MSC4140 endpoint. The unstable management endpoints keep
// accepting an unauthenticated delay ID, but must not manage stable events
// without their owner's access token.
func AddDelayedEventStable(ctx context.Context, tx *sql.Tx) error {
	// Before this migration only the unstable API could schedule events.
	// Keep those events manageable by their existing delay-ID holders, while
	// requiring explicit provenance for new events. Keep TRUE as the column
	// default so rows inserted by an older build during a rolling upgrade are
	// treated as stable rather than exposed through the unstable endpoints.
	if _, err := tx.ExecContext(ctx, `ALTER TABLE userapi_delayed_events ADD COLUMN stable BOOLEAN NOT NULL DEFAULT TRUE;`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE userapi_delayed_events SET stable = FALSE`)
	return err
}
