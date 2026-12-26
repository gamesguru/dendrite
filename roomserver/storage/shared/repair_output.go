// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/roomserver/api"
)

// CreateRepairOutputTable creates the repair outbox on either database backend.
func CreateRepairOutputTable(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS roomserver_repair_output (
 room_id TEXT PRIMARY KEY NOT NULL,
 output_json TEXT NOT NULL
 )`); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS roomserver_repair_acl (
 room_id TEXT PRIMARY KEY NOT NULL
 )`)
	return err
}

// PendingRepairACLRooms returns rooms whose cached ACL may not match the
// committed state after a repair.
func (d *Database) PendingRepairACLRooms(ctx context.Context) ([]string, error) {
	rows, err := d.DB.QueryContext(ctx, `SELECT room_id FROM roomserver_repair_acl ORDER BY room_id`)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "failed to close pending repair ACL rows")
	var rooms []string
	for rows.Next() {
		var roomID string
		if err = rows.Scan(&roomID); err != nil {
			return nil, err
		}
		rooms = append(rooms, roomID)
	}
	return rooms, rows.Err()
}

// StoreRepairACL records that this repair transaction needs its room's server
// ACL reconciled from committed state after commit.
func (u *RoomUpdater) StoreRepairACL(ctx context.Context, roomID string) error {
	if u.txn == nil {
		return errors.New("repair ACL reconciliation requires a transaction")
	}
	_, err := u.txn.ExecContext(ctx, `INSERT INTO roomserver_repair_acl (room_id) VALUES ($1) ON CONFLICT (room_id) DO NOTHING`, roomID)
	return err
}

// ClearRepairACL records that the room's cached server ACL now matches its
// committed state. Callers hold the room updater lock while updating the cache.
func (u *RoomUpdater) ClearRepairACL(ctx context.Context, roomID string) error {
	return u.Atomically(func() error {
		_, err := u.txn.ExecContext(ctx, `DELETE FROM roomserver_repair_acl WHERE room_id = $1`, roomID)
		return err
	})
}

// PendingRepairRooms includes quiet rooms, whose output must also be recovered
// after a broker outage or a process restart.
func (d *Database) PendingRepairRooms(ctx context.Context) ([]string, error) {
	rows, err := d.DB.QueryContext(ctx, `SELECT room_id FROM roomserver_repair_output ORDER BY room_id`)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "failed to close pending repair rows")
	var rooms []string
	for rows.Next() {
		var roomID string
		if err = rows.Scan(&roomID); err != nil {
			return nil, err
		}
		rooms = append(rooms, roomID)
	}
	return rooms, rows.Err()
}

// StoreRepairOutput saves the notice in the same transaction as the repair.
// The caller must flush any older notice while holding this room's updater.
func (u *RoomUpdater) StoreRepairOutput(ctx context.Context, roomID string, output []api.OutputEvent) error {
	if u.txn == nil {
		return errors.New("repair output requires a transaction")
	}
	data, err := json.Marshal(output)
	if err != nil {
		return err
	}
	_, err = u.txn.ExecContext(ctx, `INSERT INTO roomserver_repair_output (room_id, output_json) VALUES ($1, $2)`, roomID, string(data))
	return err
}

// FlushRepairOutput publishes only committed output. The producer serializes
// this with all other output for the room. Deletion commits independently of
// the caller's room updater, so a later rollback cannot resurrect older output.
// Failed publication or deletion keeps the row and blocks later output.
func (d *Database) FlushRepairOutput(ctx context.Context, roomID string, publish func(string, []api.OutputEvent) error) error {
	var data string
	err := d.DB.QueryRowContext(ctx, `SELECT output_json FROM roomserver_repair_output WHERE room_id = $1`, roomID).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var output []api.OutputEvent
	if err = json.Unmarshal([]byte(data), &output); err != nil {
		return fmt.Errorf("decode repair output: %w", err)
	}
	if err = publish(roomID, output); err != nil {
		return fmt.Errorf("publish committed repair (delivery will retry): %w", err)
	}
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		_, err := txn.ExecContext(ctx, `DELETE FROM roomserver_repair_output WHERE room_id = $1 AND output_json = $2`, roomID, data)
		return err
	})
}
