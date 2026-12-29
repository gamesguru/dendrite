// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sqlite3

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/setup/config"
)

// The lookup runs on every incremental sync, so it must not read the membership
// changes of all users, also in a database made before it had indexes.
func TestMembershipLookupsUseTheRightIndex(t *testing.T) {
	db, err := sqlutil.Open(&config.DatabaseOptions{
		ConnectionString: config.DataSource("file:" + filepath.Join(t.TempDir(), "sync.db")),
	}, sqlutil.NewExclusiveWriter())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	_, err = db.Exec(`CREATE TABLE syncapi_current_room_state (room_id TEXT, type TEXT, state_key TEXT, event_id TEXT)`)
	require.NoError(t, err)
	_, err = NewSqliteMembershipsTable(db)
	require.NoError(t, err)
	_, err = db.Exec(`DROP INDEX syncapi_membership_history_user_stream_pos_idx; DROP INDEX syncapi_memberships_user_stream_pos_idx`)
	require.NoError(t, err)
	_, err = NewSqliteMembershipsTable(db)
	require.NoError(t, err)

	plan := func(query string, params ...any) (plan string) {
		t.Helper()
		rows, err := db.Query("EXPLAIN QUERY PLAN "+query, params...)
		require.NoError(t, err)
		defer func() { require.NoError(t, rows.Close()) }()
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			plan += detail + "\n"
		}
		require.NoError(t, rows.Err())
		return plan
	}
	changes := plan(selectRoomsWithMembershipChangeSQL, "@user:test", 1, 2)
	require.Contains(t, changes, "syncapi_membership_history_user_stream_pos_idx (user_id=? AND stream_pos>? AND stream_pos<?)")
	require.Contains(t, changes, "syncapi_memberships_user_stream_pos_idx (user_id=? AND stream_pos>? AND stream_pos<?)")

	// The indexes must not draw in the lookups for a single room, which would
	// then read the user's rows of every room.
	for name, lookup := range map[string]string{
		"history":   plan(selectMembershipHistoryAtStreamSQL, "!room:test", "@user:test", 1),
		"at stream": plan(selectMembershipAtStreamSQL, "!room:test", "@user:test", 1),
		"current":   plan(selectMembershipCurrentSQL, "!room:test", "@user:test"),
		"before":    plan(selectMembershipBeforeSQL, "!room:test", "@user:test", 1),
	} {
		require.Contains(t, lookup, "(room_id=? AND user_id=?", name)
	}
}
