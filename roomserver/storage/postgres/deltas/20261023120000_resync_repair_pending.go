// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package deltas

import (
	"context"
	"database/sql"
	"fmt"
)

// UpResyncRepairPending adds a resync_repair_pending column to
// roomserver_rooms and sets it for every room that already completed a
// partial-state resync. Those resyncs replaced only the current state and left
// the forward extremities with partial state, so the roomserver repairs them
// once at startup and clears the flag.
func UpResyncRepairPending(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `ALTER TABLE roomserver_rooms ADD COLUMN IF NOT EXISTS resync_repair_pending BOOLEAN NOT NULL DEFAULT FALSE;`); err != nil {
		return fmt.Errorf("failed to add resync_repair_pending: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE roomserver_rooms SET resync_repair_pending = TRUE WHERE resync_state_nid > 0;`); err != nil {
		return fmt.Errorf("failed to flag resynced rooms: %w", err)
	}
	// The trigger guards writers that do not clear the flag themselves: a
	// binary from before this migration, run again after a rollback, resyncs
	// without repairing the extremities. UpdateStateAfterResync clears the flag
	// again after it records the resync state, unless it skipped extremities it
	// could not repair; those rooms stay flagged for RepairResyncedRooms.
	if _, err := tx.ExecContext(ctx, `CREATE OR REPLACE FUNCTION roomserver_mark_resync_repair_pending() RETURNS trigger AS $$
		BEGIN
			IF NEW.resync_state_nid IS DISTINCT FROM OLD.resync_state_nid AND NEW.resync_state_nid > 0 THEN
				NEW.resync_repair_pending := TRUE;
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;`); err != nil {
		return fmt.Errorf("failed to create resync repair trigger function: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TRIGGER IF EXISTS roomserver_resync_repair_pending ON roomserver_rooms;`); err != nil {
		return fmt.Errorf("failed to replace resync repair trigger: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TRIGGER roomserver_resync_repair_pending
		BEFORE UPDATE OF resync_state_nid ON roomserver_rooms
		FOR EACH ROW EXECUTE FUNCTION roomserver_mark_resync_repair_pending();`); err != nil {
		return fmt.Errorf("failed to create resync repair trigger: %w", err)
	}
	return nil
}
