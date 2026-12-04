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
	// Existing rows have no recorded API version. Require ownership for them
	// rather than risk exposing a previously stable-scheduled event through the
	// unauthenticated unstable management endpoint.
	_, err := tx.ExecContext(ctx, `ALTER TABLE userapi_delayed_events ADD COLUMN stable BOOLEAN NOT NULL DEFAULT TRUE;`)
	return err
}
