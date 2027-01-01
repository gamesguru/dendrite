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

	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
)

const joinedHostsSchema = `
-- The joined_hosts table stores a list of m.room.member event ids in the
-- current state for each room where the membership is "join".
-- There will be an entry for every user that is joined to the room.
CREATE TABLE IF NOT EXISTS federationsender_joined_hosts (
    -- The string ID of the room.
    room_id TEXT NOT NULL,
    -- The event ID of the m.room.member join event.
    event_id TEXT NOT NULL,
    -- The domain part of the user ID the m.room.member event is for.
    server_name TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS federatonsender_joined_hosts_event_id_idx
    ON federationsender_joined_hosts (event_id);

CREATE INDEX IF NOT EXISTS federatonsender_joined_hosts_room_id_idx
    ON federationsender_joined_hosts (room_id);

CREATE TABLE IF NOT EXISTS federationsender_join_progress (
    room_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    stream_seq BIGINT NOT NULL,
    PRIMARY KEY (room_id, event_id)
);

CREATE TABLE IF NOT EXISTS federationsender_room_stream_progress (
    room_id TEXT NOT NULL PRIMARY KEY,
    stream_incarnation TEXT NOT NULL,
    stream_seq BIGINT NOT NULL
);

-- Removed state event IDs must not be re-added by a redelivered event after
-- the event which removed them has already been processed.
CREATE TABLE IF NOT EXISTS federationsender_removed_state_events (
    room_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY (room_id, event_id)
)
`

const insertJoinedHostsSQL = "" +
	"INSERT INTO federationsender_joined_hosts (room_id, event_id, server_name)" +
	" VALUES ($1, $2, $3) ON CONFLICT DO NOTHING"

const deleteJoinedHostsSQL = "" +
	"DELETE FROM federationsender_joined_hosts WHERE event_id = ANY($1)"

const deleteJoinedHostsForRoomSQL = "" +
	"DELETE FROM federationsender_joined_hosts WHERE room_id = $1"

const insertRemovedStateEventSQL = "" +
	"INSERT INTO federationsender_removed_state_events (room_id, event_id)" +
	" VALUES ($1, $2) ON CONFLICT DO NOTHING"

const deleteRemovedStateEventSQL = "" +
	"DELETE FROM federationsender_removed_state_events WHERE room_id = $1 AND event_id = $2"

const isRemovedStateEventSQL = "" +
	"SELECT 1 FROM federationsender_removed_state_events WHERE room_id = $1 AND event_id = $2 LIMIT 1"

const deleteRemovedStateEventsForRoomSQL = "" +
	"DELETE FROM federationsender_removed_state_events WHERE room_id = $1"

const selectJoinedHostsSQL = "" +
	"SELECT event_id, server_name FROM federationsender_joined_hosts" +
	" WHERE room_id = $1"

const selectAllJoinedHostsSQL = "" +
	"SELECT DISTINCT server_name FROM federationsender_joined_hosts"

const selectRoomsWithJoinedHostsSQL = "" +
	"SELECT DISTINCT room_id FROM federationsender_joined_hosts" +
	" WHERE room_id > $1 ORDER BY room_id LIMIT $2"

const selectJoinedHostsForRoomsSQL = "" +
	"SELECT DISTINCT server_name FROM federationsender_joined_hosts WHERE room_id = ANY($1)"

const selectJoinedHostsForRoomsExcludingBlacklistedSQL = "" +
	"SELECT DISTINCT server_name FROM federationsender_joined_hosts j WHERE room_id = ANY($1) AND NOT EXISTS (" +
	"  SELECT server_name FROM federationsender_blacklist WHERE j.server_name = server_name" +
	");"

type joinedHostsStatements struct {
	db                                                *sql.DB
	insertJoinedHostsStmt                             *sql.Stmt
	deleteJoinedHostsStmt                             *sql.Stmt
	deleteJoinedHostsForRoomStmt                      *sql.Stmt
	selectJoinedHostsStmt                             *sql.Stmt
	selectAllJoinedHostsStmt                          *sql.Stmt
	selectRoomsWithJoinedHostsStmt                    *sql.Stmt
	selectJoinedHostsForRoomsStmt                     *sql.Stmt
	selectJoinedHostsForRoomsExcludingBlacklistedStmt *sql.Stmt
	insertRemovedStateEventStmt                       *sql.Stmt
	deleteRemovedStateEventStmt                       *sql.Stmt
	isRemovedStateEventStmt                           *sql.Stmt
	deleteRemovedStateEventsForRoomStmt               *sql.Stmt
}

func NewPostgresJoinedHostsTable(db *sql.DB) (s *joinedHostsStatements, err error) {
	s = &joinedHostsStatements{
		db: db,
	}
	_, err = s.db.Exec(joinedHostsSchema)
	if err != nil {
		return
	}
	return s, sqlutil.StatementList{
		{&s.insertJoinedHostsStmt, insertJoinedHostsSQL},
		{&s.deleteJoinedHostsStmt, deleteJoinedHostsSQL},
		{&s.deleteJoinedHostsForRoomStmt, deleteJoinedHostsForRoomSQL},
		{&s.selectJoinedHostsStmt, selectJoinedHostsSQL},
		{&s.selectAllJoinedHostsStmt, selectAllJoinedHostsSQL},
		{&s.selectRoomsWithJoinedHostsStmt, selectRoomsWithJoinedHostsSQL},
		{&s.selectJoinedHostsForRoomsStmt, selectJoinedHostsForRoomsSQL},
		{&s.selectJoinedHostsForRoomsExcludingBlacklistedStmt, selectJoinedHostsForRoomsExcludingBlacklistedSQL},
		{&s.insertRemovedStateEventStmt, insertRemovedStateEventSQL},
		{&s.deleteRemovedStateEventStmt, deleteRemovedStateEventSQL},
		{&s.isRemovedStateEventStmt, isRemovedStateEventSQL},
		{&s.deleteRemovedStateEventsForRoomStmt, deleteRemovedStateEventsForRoomSQL},
	}.Prepare(db)
}

func (s *joinedHostsStatements) SelectRoomsWithJoinedHosts(ctx context.Context, afterRoomID string, limit int) ([]string, error) {
	rows, err := s.selectRoomsWithJoinedHostsStmt.QueryContext(ctx, afterRoomID, limit)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectRoomsWithJoinedHosts: rows.close() failed")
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

func (s *joinedHostsStatements) InsertJoinedHosts(
	ctx context.Context,
	txn *sql.Tx,
	roomID, eventID string,
	serverName spec.ServerName,
) error {
	stmt := sqlutil.TxStmt(txn, s.insertJoinedHostsStmt)
	_, err := stmt.ExecContext(ctx, roomID, eventID, serverName)
	return err
}

func (s *joinedHostsStatements) DeleteJoinedHosts(
	ctx context.Context, txn *sql.Tx, eventIDs []string,
) error {
	stmt := sqlutil.TxStmt(txn, s.deleteJoinedHostsStmt)
	_, err := stmt.ExecContext(ctx, eventIDs)
	return err
}

func (s *joinedHostsStatements) DeleteJoinedHostsForRoom(
	ctx context.Context, txn *sql.Tx, roomID string,
) error {
	stmt := sqlutil.TxStmt(txn, s.deleteJoinedHostsForRoomStmt)
	_, err := stmt.ExecContext(ctx, roomID)
	return err
}

func (s *joinedHostsStatements) InsertRemovedStateEvent(
	ctx context.Context, txn *sql.Tx, roomID, eventID string,
) error {
	stmt := sqlutil.TxStmt(txn, s.insertRemovedStateEventStmt)
	_, err := stmt.ExecContext(ctx, roomID, eventID)
	return err
}

func (s *joinedHostsStatements) DeleteRemovedStateEvent(
	ctx context.Context, txn *sql.Tx, roomID, eventID string,
) error {
	stmt := sqlutil.TxStmt(txn, s.deleteRemovedStateEventStmt)
	_, err := stmt.ExecContext(ctx, roomID, eventID)
	return err
}

func (s *joinedHostsStatements) IsRemovedStateEvent(
	ctx context.Context, txn *sql.Tx, roomID, eventID string,
) (bool, error) {
	stmt := sqlutil.TxStmt(txn, s.isRemovedStateEventStmt)
	rows, err := stmt.QueryContext(ctx, roomID, eventID)
	if err != nil {
		return false, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "IsRemovedStateEvent: rows.close() failed")
	return rows.Next(), rows.Err()
}

func (s *joinedHostsStatements) DeleteRemovedStateEventsForRoom(
	ctx context.Context, txn *sql.Tx, roomID string,
) error {
	stmt := sqlutil.TxStmt(txn, s.deleteRemovedStateEventsForRoomStmt)
	_, err := stmt.ExecContext(ctx, roomID)
	return err
}

func (s *joinedHostsStatements) SelectJoinedHostsWithTx(
	ctx context.Context, txn *sql.Tx, roomID string,
) ([]types.JoinedHost, error) {
	stmt := sqlutil.TxStmt(txn, s.selectJoinedHostsStmt)
	return joinedHostsFromStmt(ctx, stmt, roomID)
}

func (s *joinedHostsStatements) SelectJoinedHosts(
	ctx context.Context, roomID string,
) ([]types.JoinedHost, error) {
	return joinedHostsFromStmt(ctx, s.selectJoinedHostsStmt, roomID)
}

func (s *joinedHostsStatements) SelectAllJoinedHosts(
	ctx context.Context,
) ([]spec.ServerName, error) {
	rows, err := s.selectAllJoinedHostsStmt.QueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectAllJoinedHosts: rows.close() failed")

	var result []spec.ServerName
	for rows.Next() {
		var serverName string
		if err = rows.Scan(&serverName); err != nil {
			return nil, err
		}
		result = append(result, spec.ServerName(serverName))
	}

	return result, rows.Err()
}

func (s *joinedHostsStatements) SelectJoinedHostsForRooms(
	ctx context.Context, roomIDs []string, excludingBlacklisted bool,
) ([]spec.ServerName, error) {
	stmt := s.selectJoinedHostsForRoomsStmt
	if excludingBlacklisted {
		stmt = s.selectJoinedHostsForRoomsExcludingBlacklistedStmt
	}
	rows, err := stmt.QueryContext(ctx, roomIDs)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectJoinedHostsForRoomsStmt: rows.close() failed")

	var result []spec.ServerName
	for rows.Next() {
		var serverName string
		if err = rows.Scan(&serverName); err != nil {
			return nil, err
		}
		result = append(result, spec.ServerName(serverName))
	}

	return result, rows.Err()
}

func joinedHostsFromStmt(
	ctx context.Context, stmt *sql.Stmt, roomID string,
) ([]types.JoinedHost, error) {
	rows, err := stmt.QueryContext(ctx, roomID)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "joinedHostsFromStmt: rows.close() failed")

	var result []types.JoinedHost
	for rows.Next() {
		var eventID, serverName string
		if err = rows.Scan(&eventID, &serverName); err != nil {
			return nil, err
		}
		result = append(result, types.JoinedHost{
			MemberEventID: eventID,
			ServerName:    spec.ServerName(serverName),
		})
	}

	return result, rows.Err()
}
