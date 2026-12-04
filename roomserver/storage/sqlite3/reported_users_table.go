// Copyright 2026 Patrick Schratz
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sqlite3

import (
	"context"
	"database/sql"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage/tables"
)

// User reports (MSC4260) keep both user IDs as text, so that a report
// outlives the reported user, who may also be remote.
const reportedUsersSchema = `
CREATE TABLE IF NOT EXISTS roomserver_reported_users
(
	id             INTEGER PRIMARY KEY AUTOINCREMENT,
	target_user_id TEXT NOT NULL, -- the user being reported
	user_id        TEXT NOT NULL, -- the user reporting them
	reason         TEXT NOT NULL,
	received_ts    BIGINT NOT NULL
);`

const insertReportedUserSQL = "" +
	"INSERT INTO roomserver_reported_users (target_user_id, user_id, reason, received_ts) VALUES ($1, $2, $3, $4) RETURNING id"

const selectReportedUsersDescSQL = "" +
	"WITH page AS (SELECT id, target_user_id, user_id, reason, received_ts FROM roomserver_reported_users" +
	" WHERE ($1 = '' OR target_user_id = $1) AND ($2 = '' OR user_id = $2)" +
	" ORDER BY received_ts DESC, id DESC LIMIT $3 OFFSET $4)" +
	" SELECT (SELECT COUNT(*) FROM roomserver_reported_users WHERE ($1 = '' OR target_user_id = $1) AND ($2 = '' OR user_id = $2))," +
	" page.id, page.target_user_id, page.user_id, page.reason, page.received_ts" +
	" FROM (SELECT 1) AS anchor LEFT JOIN page ON TRUE ORDER BY page.received_ts DESC, page.id DESC"

const selectReportedUsersAscSQL = "" +
	"WITH page AS (SELECT id, target_user_id, user_id, reason, received_ts FROM roomserver_reported_users" +
	" WHERE ($1 = '' OR target_user_id = $1) AND ($2 = '' OR user_id = $2)" +
	" ORDER BY received_ts ASC, id ASC LIMIT $3 OFFSET $4)" +
	" SELECT (SELECT COUNT(*) FROM roomserver_reported_users WHERE ($1 = '' OR target_user_id = $1) AND ($2 = '' OR user_id = $2))," +
	" page.id, page.target_user_id, page.user_id, page.reason, page.received_ts" +
	" FROM (SELECT 1) AS anchor LEFT JOIN page ON TRUE ORDER BY page.received_ts ASC, page.id ASC"

type reportedUsersStatements struct {
	insertReportedUserStmt      *sql.Stmt
	selectReportedUsersDescStmt *sql.Stmt
	selectReportedUsersAscStmt  *sql.Stmt
}

func CreateReportedUsersTable(db *sql.DB) error {
	_, err := db.Exec(reportedUsersSchema)
	return err
}

func PrepareReportedUsersTable(db *sql.DB) (tables.ReportedUsers, error) {
	s := &reportedUsersStatements{}
	return s, sqlutil.StatementList{
		{&s.insertReportedUserStmt, insertReportedUserSQL},
		{&s.selectReportedUsersDescStmt, selectReportedUsersDescSQL},
		{&s.selectReportedUsersAscStmt, selectReportedUsersAscSQL},
	}.Prepare(db)
}

func (s *reportedUsersStatements) InsertReportedUser(
	ctx context.Context, txn *sql.Tx, targetUserID, userID, reason string,
) (reportID int64, err error) {
	err = sqlutil.TxStmt(txn, s.insertReportedUserStmt).QueryRowContext(
		ctx, targetUserID, userID, reason, spec.AsTimestamp(time.Now()),
	).Scan(&reportID)
	return
}

func (s *reportedUsersStatements) SelectReportedUsers(
	ctx context.Context, txn *sql.Tx, from, limit uint64, backwards bool, userID, targetUserID string,
) ([]api.QueryAdminUserReportsResponse, int64, error) {
	var count int64
	stmt := s.selectReportedUsersAscStmt
	if backwards {
		stmt = s.selectReportedUsersDescStmt
	}
	rows, err := sqlutil.TxStmt(txn, stmt).QueryContext(ctx, targetUserID, userID, limit, from)
	if err != nil {
		return nil, 0, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectReportedUsers: failed to close rows")
	reports := []api.QueryAdminUserReportsResponse{}
	for rows.Next() {
		var id sql.NullInt64
		var target, reporter, reason sql.NullString
		var receivedTS sql.NullInt64
		if err = rows.Scan(&count, &id, &target, &reporter, &reason, &receivedTS); err != nil {
			return nil, 0, err
		}
		if !id.Valid {
			continue
		}
		report := api.QueryAdminUserReportsResponse{
			ID: id.Int64, TargetUserID: target.String, UserID: reporter.String,
			Reason: reason.String, ReceivedTS: spec.Timestamp(receivedTS.Int64),
		}
		reports = append(reports, report)
	}
	return reports, count, rows.Err()
}
