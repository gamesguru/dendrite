package tables_test

import (
	"context"
	"database/sql"
	"math"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage/postgres"
	postgresdeltas "codefloe.com/pat-s/zendrite/syncapi/storage/postgres/deltas"
	"codefloe.com/pat-s/zendrite/syncapi/storage/sqlite3"
	sqlitedeltas "codefloe.com/pat-s/zendrite/syncapi/storage/sqlite3/deltas"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
)

func newMembershipsTable(t *testing.T, dbType test.DBType) (tables.Memberships, *sql.DB, func()) {
	t.Helper()
	return newMembershipsTableWithStubCurrentState(t, dbType, false)
}

// newMembershipsTableWithStubCurrentState makes the memberships table. With
// stubCurrentState it creates a minimal current-state table instead of the real
// one, for tests that insert hand-written rows into it.
func newMembershipsTableWithStubCurrentState(t *testing.T, dbType test.DBType, stubCurrentState bool) (tables.Memberships, *sql.DB, func()) {
	t.Helper()
	connStr, close := test.PrepareDBConnectionString(t, dbType)
	db, err := sqlutil.Open(&config.DatabaseOptions{
		ConnectionString: config.DataSource(connStr),
	}, sqlutil.NewExclusiveWriter())
	if err != nil {
		t.Fatalf("failed to open db: %s", err)
	}

	// The membership queries consult the current-state table, so it must exist.
	if stubCurrentState {
		_, err = db.Exec(`CREATE TABLE syncapi_current_room_state (room_id TEXT NOT NULL, type TEXT NOT NULL, state_key TEXT NOT NULL, event_id TEXT NOT NULL DEFAULT '', headered_event_json TEXT NOT NULL)`)
		if err != nil {
			t.Fatalf("failed to make stub current state table: %s", err)
		}
	}
	var tab tables.Memberships
	switch dbType {
	case test.DBTypePostgres:
		if stubCurrentState {
			tab, err = postgres.NewPostgresMembershipsTable(db)
			break
		}
		if _, err = postgres.NewPostgresCurrentRoomStateTable(db); err != nil {
			t.Fatalf("failed to make current state table: %s", err)
		}
		tab, err = postgres.NewPostgresMembershipsTable(db)
	case test.DBTypeSQLite:
		if stubCurrentState {
			tab, err = sqlite3.NewSqliteMembershipsTable(db)
			break
		}
		var stream sqlite3.StreamIDStatements
		if err = stream.Prepare(db); err != nil {
			t.Fatalf("failed to prepare stream stmts: %s", err)
		}
		if _, err = sqlite3.NewSqliteCurrentRoomStateTable(db, &stream); err != nil {
			t.Fatalf("failed to make current state table: %s", err)
		}
		tab, err = sqlite3.NewSqliteMembershipsTable(db)
	}
	if err != nil {
		t.Fatalf("failed to make new table: %s", err)
	}
	return tab, db, close
}

func TestMembershipChangeIndexes(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		_, db, close := newMembershipsTableWithStubCurrentState(t, dbType, true)
		defer close()
		want := []string{
			"syncapi_membership_history_user_stream_pos_idx",
			"syncapi_memberships_user_stream_pos_idx",
		}
		if dbType == test.DBTypeSQLite {
			want = append(want,
				"syncapi_membership_history_stream_pos_idx",
				"syncapi_memberships_stream_pos_idx",
			)
		} else {
			want = append(want,
				"syncapi_memberships_stream_pos_idx",
			)
		}
		assertIndexes := func() {
			var rows *sql.Rows
			var err error
			if dbType == test.DBTypePostgres {
				rows, err = db.Query(`SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()`)
			} else {
				rows, err = db.Query(`SELECT name FROM sqlite_master WHERE type = 'index'`)
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			indexes := make(map[string]bool)
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				indexes[name] = true
			}
			require.NoError(t, rows.Err())
			for _, name := range want {
				require.True(t, indexes[name], "missing index %s", name)
			}
		}
		assertIndexes()

		// Opening an existing database runs membershipsSchema again and should
		// recreate indexes removed during an earlier database lifetime.
		for _, name := range []string{want[0], want[1]} {
			_, err := db.Exec(`DROP INDEX ` + name)
			require.NoError(t, err)
		}
		var err error
		if dbType == test.DBTypePostgres {
			_, err = postgres.NewPostgresMembershipsTable(db)
		} else {
			_, err = sqlite3.NewSqliteMembershipsTable(db)
		}
		require.NoError(t, err)
		assertIndexes()
	})
}

func TestMembershipHistoryBackfillRecoversOverwrittenTransitions(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		joinAt10 := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		joinAt20 := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join, "displayname": "updated"}, test.WithStateKey(bob.ID))
		leaveAt30 := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Leave}, test.WithStateKey(bob.ID))

		table, db, close := newMembershipsTableWithStubCurrentState(t, dbType, true)
		defer close()
		ctx := context.Background()
		outputEventsSchema := `CREATE TABLE syncapi_output_room_events (id BIGINT PRIMARY KEY, room_id TEXT NOT NULL, event_id TEXT NOT NULL, headered_event_json TEXT NOT NULL, type TEXT NOT NULL, add_state_ids TEXT[])`
		if dbType == test.DBTypeSQLite {
			outputEventsSchema = `CREATE TABLE syncapi_output_room_events (id INTEGER PRIMARY KEY, room_id TEXT NOT NULL, event_id TEXT NOT NULL, headered_event_json TEXT NOT NULL, type TEXT NOT NULL, add_state_ids TEXT)`
		}
		_, err := db.ExecContext(ctx, outputEventsSchema)
		require.NoError(t, err)
		insertOutput := func(id int, eventID, raw string, addState bool) {
			var addIDs any
			switch {
			case dbType == test.DBTypeSQLite && addState:
				addIDs = `["` + eventID + `"]`
			case dbType == test.DBTypeSQLite:
				addIDs = "" // InsertEvent stores an empty list as an empty string
			case addState:
				addIDs = []string{eventID}
			default:
				addIDs = []string{}
			}
			_, insertErr := db.ExecContext(ctx,
				`INSERT INTO syncapi_output_room_events (id, room_id, event_id, headered_event_json, type, add_state_ids) VALUES ($1, $2, $3, $4, $5, $6)`,
				id, room.ID, eventID, raw, spec.MRoomMember, addIDs,
			)
			require.NoError(t, insertErr)
		}
		for i, event := range []*rstypes.HeaderedEvent{joinAt10, joinAt20, leaveAt30} {
			insertOutput((i+1)*10, event.EventID(), string(event.JSON()), true)
		}
		// An old (backfilled) event is never recorded by the live path, so the
		// backfill must not invent history for it.
		insertOutput(5, "$old", `{"state_key":"@old:test","content":{"membership":"join"}}`, false)
		// Stored content may hold \u0000, which a jsonb cast would reject.
		insertOutput(40, "$nul", `{"state_key":"@nul:test","content":{"membership":"join","displayname":"a\u0000b"}}`, true)
		// Pseudo-ID rooms (MSC4014) store a sender key in state_key, while the
		// live path records the resolved user ID in history and the current
		// state table. The backfill must use the same key.
		carol := test.NewUser(t)
		insertOutput(50, "$pseudo", `{"state_key":"AAAApseudo","content":{"membership":"join"}}`, true)
		_, err = db.ExecContext(ctx,
			`INSERT INTO syncapi_current_room_state (room_id, type, state_key, headered_event_json) VALUES ($1, $2, $3, $4)`,
			room.ID, spec.MRoomMember, carol.ID, `{"state_key":"AAAApseudo","content":{"membership":"join"}}`,
		)
		require.NoError(t, err)

		// A later output event may add an older membership event back to room
		// state. The live writer records it at the later event's position.
		var restoreIDs any = []string{joinAt10.EventID()}
		if dbType == test.DBTypeSQLite {
			restoreIDs = `["` + joinAt10.EventID() + `"]`
		}
		_, err = db.ExecContext(ctx,
			`INSERT INTO syncapi_output_room_events (id, room_id, event_id, headered_event_json, type, add_state_ids) VALUES ($1, $2, $3, $4, $5, $6)`,
			60, room.ID, "$restorer", `{"content":{}}`, "m.room.power_levels", restoreIDs,
		)
		require.NoError(t, err)

		// Simulate the compact rows and incomplete history left by the old
		// backfill: only the latest row for each membership survives.
		for i, event := range []*rstypes.HeaderedEvent{joinAt20, leaveAt30} {
			membership, membershipErr := event.Membership()
			require.NoError(t, membershipErr)
			streamPos := (i + 2) * 10
			_, err = db.ExecContext(ctx,
				`INSERT INTO syncapi_memberships (room_id, user_id, membership, event_id, stream_pos, topological_pos) VALUES ($1, $2, $3, $4, $5, $5)`,
				room.ID, bob.ID, membership, event.EventID(), streamPos,
			)
			require.NoError(t, err)
			_, err = db.ExecContext(ctx,
				`INSERT INTO syncapi_membership_history (room_id, user_id, membership, event_id, stream_pos) VALUES ($1, $2, $3, $4, $5)`,
				room.ID, bob.ID, membership, event.EventID(), streamPos,
			)
			require.NoError(t, err)
		}

		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		var backfillErr error
		if dbType == test.DBTypePostgres {
			backfillErr = postgresdeltas.UpBackfillMembershipHistory(ctx, tx)
		} else {
			backfillErr = sqlitedeltas.UpBackfillMembershipHistory(ctx, tx)
		}
		require.NoError(t, backfillErr)
		require.NoError(t, tx.Commit())

		membership, eventID, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, bob.ID, 15)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership)
		require.Equal(t, joinAt10.EventID(), eventID)

		// Bob's join was restored at position 60, after his leave at 30.
		membership, eventID, err = table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, bob.ID, 65)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership)
		require.Equal(t, joinAt10.EventID(), eventID, "restored membership must be recorded at the adding event's position")
		membership, _, err = table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, bob.ID, 35)
		require.NoError(t, err)
		require.Equal(t, spec.Leave, membership)

		oldMembership, _, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, "@old:test", 100)
		require.NoError(t, err)
		require.NotEqual(t, spec.Join, oldMembership, "old events must not be backfilled")
		membership, _, err = table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, "@nul:test", 100)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership)
		membership, eventID, err = table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, carol.ID, 100)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership)
		require.Equal(t, "$pseudo", eventID, "pseudo-ID history must use the resolved user ID")
	})
}

func TestMembershipsTable(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		// Create test data inside the callback to avoid data races
		// (event methods like EventID() cache on first access)
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)

		// Create users
		var userEvents []*rstypes.HeaderedEvent
		for _, x := range room.CurrentState() {
			if x.StateKeyEquals(alice.ID) {
				if _, err := x.Membership(); err == nil {
					userEvents = append(userEvents, x)
					break
				}
			}
		}

		if len(userEvents) == 0 {
			t.Fatalf("didn't find creator membership event")
		}

		for i := 0; i < 10; i++ {
			u := test.NewUser(t)

			ev := room.CreateAndInsert(t, u, spec.MRoomMember, map[string]any{
				"membership": "join",
			}, test.WithStateKey(u.ID))
			userEvents = append(userEvents, ev)
		}
		table, _, close := newMembershipsTable(t, dbType)
		defer close()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		for _, ev := range userEvents {
			if err := table.UpsertMembership(ctx, nil, ev, types.StreamPosition(ev.Depth()), 1); err != nil {
				t.Fatalf("failed to upsert membership: %s", err)
			}
		}

		testMembershipCount(t, ctx, table, room)
		testUpsert(t, ctx, table, userEvents[0], alice, room)
	})
}

func testMembershipCount(t *testing.T, ctx context.Context, table tables.Memberships, room *test.Room) {
	t.Run("membership counts are correct", func(t *testing.T) {
		// After 10 events, we should have 6 users (5 create related [incl. one member event], 5 member events = 6 users)
		count, err := table.SelectMembershipCount(ctx, nil, room.ID, spec.Join, 10)
		if err != nil {
			t.Fatalf("failed to get membership count: %s", err)
		}
		expectedCount := 6
		if expectedCount != count {
			t.Fatalf("expected member count to be %d, got %d", expectedCount, count)
		}

		// After 100 events, we should have all 11 users
		count, err = table.SelectMembershipCount(ctx, nil, room.ID, spec.Join, 100)
		if err != nil {
			t.Fatalf("failed to get membership count: %s", err)
		}
		expectedCount = 11
		if expectedCount != count {
			t.Fatalf("expected member count to be %d, got %d", expectedCount, count)
		}
	})
}

func testUpsert(t *testing.T, ctx context.Context, table tables.Memberships, membershipEvent *rstypes.HeaderedEvent, user *test.User, room *test.Room) {
	t.Run("upserting works as expected", func(t *testing.T) {
		if err := table.UpsertMembership(ctx, nil, membershipEvent, 1, 1); err != nil {
			t.Fatalf("failed to upsert membership: %s", err)
		}
		membership, pos, err := table.SelectMembershipForUser(ctx, nil, room.ID, user.ID, 1)
		if err != nil {
			t.Fatalf("failed to select membership: %s", err)
		}
		var expectedPos int64 = 1
		if pos != expectedPos {
			t.Fatalf("expected pos to be %d, got %d", expectedPos, pos)
		}
		if membership != spec.Join {
			t.Fatalf("expected membership to be join, got %s", membership)
		}
		// Create a new event which gets upserted and should not cause issues
		ev := room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{
			"membership": spec.Join,
		}, test.WithStateKey(user.ID))
		// Insert the same event again, but with different positions, which should get updated
		if err = table.UpsertMembership(ctx, nil, ev, 2, 2); err != nil {
			t.Fatalf("failed to upsert membership: %s", err)
		}

		// Verify the position got updated
		membership, pos, err = table.SelectMembershipForUser(ctx, nil, room.ID, user.ID, 10)
		if err != nil {
			t.Fatalf("failed to select membership: %s", err)
		}
		expectedPos = 2
		if pos != expectedPos {
			t.Fatalf("expected pos to be %d, got %d", expectedPos, pos)
		}
		if membership != spec.Join {
			t.Fatalf("expected membership to be join, got %s", membership)
		}

		// If we can't find a membership, it should default to leave
		if membership, _, err = table.SelectMembershipForUser(ctx, nil, room.ID, user.ID, 1); err != nil {
			t.Fatalf("failed to select membership: %s", err)
		}
		if membership != spec.Leave {
			t.Fatalf("expected membership to be leave, got %s", membership)
		}

		// Position-bounded membership reads must retain transitions even when
		// a later event with the same membership overwrites the compact row.
		joinAt10 := room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(user.ID))
		joinAt20 := room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(user.ID))
		leaveAt30 := room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{"membership": spec.Leave}, test.WithStateKey(user.ID))
		for i, ev := range []*rstypes.HeaderedEvent{joinAt10, joinAt20, leaveAt30} {
			position := types.StreamPosition((i + 1) * 10)
			if err = table.UpsertMembership(ctx, nil, ev, position, position); err != nil {
				t.Fatalf("failed to upsert membership history: %s", err)
			}
		}
		membership, eventID, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, user.ID, 15)
		if err != nil {
			t.Fatalf("failed to select membership history: %s", err)
		}
		if membership != spec.Join || eventID != joinAt10.EventID() {
			t.Fatalf("expected join at position 10 when reading at 15, got %s (%s)", membership, eventID)
		}
	})
}

// Moving the event that last changed a membership in the topology moves the
// membership's copy of that position too, and never lowers it.
func TestUpdateMembershipTopologicalPos(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))

		table, _, close := newMembershipsTable(t, dbType)
		defer close()
		ctx := context.Background()
		require.NoError(t, table.UpsertMembership(ctx, nil, join, 5, 10))

		require.NoError(t, table.UpdateMembershipTopologicalPos(ctx, nil, join.RoomID().String(), join.EventID(), 20))
		_, pos, err := table.SelectMembershipForUser(ctx, nil, room.ID, bob.ID, 100)
		require.NoError(t, err)
		require.Equal(t, int64(20), pos)

		require.NoError(t, table.UpdateMembershipTopologicalPos(ctx, nil, join.RoomID().String(), join.EventID(), 15))
		_, pos, err = table.SelectMembershipForUser(ctx, nil, room.ID, bob.ID, 100)
		require.NoError(t, err)
		require.Equal(t, int64(20), pos, "a position is never lowered")
	})
}

// A state resync stamps every membership row it writes with the same stream
// position, so a user's stale invite row can tie with their join row. The row
// matching the room's current member event must win, or a joined user is
// listed and counted as invited.
func TestMembershipTiedStreamPositionPrefersCurrentEvent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		invite := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(bob.ID))
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))

		table, db, close := newMembershipsTable(t, dbType)
		defer close()
		ctx := context.Background()

		var current tables.CurrentRoomState
		switch dbType {
		case test.DBTypePostgres:
			var err error
			current, err = postgres.NewPostgresCurrentRoomStateTable(db)
			require.NoError(t, err)
		case test.DBTypeSQLite:
			var stream sqlite3.StreamIDStatements
			require.NoError(t, stream.Prepare(db))
			var err error
			current, err = sqlite3.NewSqliteCurrentRoomStateTable(db, &stream)
			require.NoError(t, err)
		}

		// The invite is stamped last with the join's stream position and a
		// higher topological position, the worst case for any tie-break that
		// does not look at the room's current state.
		require.NoError(t, table.UpsertMembership(ctx, nil, join, 50, 0))
		require.NoError(t, table.UpsertMembership(ctx, nil, invite, 50, 460))
		joined := spec.Join
		require.NoError(t, current.UpsertRoomState(ctx, nil, join, &joined, 50))

		for _, tc := range []struct {
			membership string
			want       int
		}{{spec.Join, 1}, {spec.Invite, 0}} {
			count, err := table.SelectMembershipCount(ctx, nil, room.ID, tc.membership, 100)
			require.NoError(t, err)
			require.Equal(t, tc.want, count, "%s count", tc.membership)
		}

		currentMembership, _, err := table.SelectMembershipForUser(ctx, nil, room.ID, bob.ID, math.MaxInt64)
		require.NoError(t, err)
		require.Equal(t, spec.Join, currentMembership, "current membership must follow the current member event, not the stale invite's topology")

		membership, eventID, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, bob.ID, 100)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership)
		require.Equal(t, join.EventID(), eventID)

		eventIDs, err := table.SelectMemberships(ctx, nil, room.ID,
			types.TopologyToken{Depth: math.MaxInt64, PDUPosition: 100}, nil, nil)
		require.NoError(t, err)
		require.Contains(t, eventIDs, join.EventID())
		require.NotContains(t, eventIDs, invite.EventID())
	})
}

func TestResyncUpsertPreservesUnchangedMembershipTopology(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		bob := test.NewUser(t)
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		table, _, close := newMembershipsTable(t, dbType)
		defer close()
		ctx := context.Background()

		require.NoError(t, table.UpsertMembership(ctx, nil, join, 10, 100))
		// An ordinary replay of the same event must not move the row.
		require.NoError(t, table.UpsertMembership(ctx, nil, join, 20, 100))
		beforeResync, err := table.SelectMemberships(ctx, nil, room.ID,
			types.TopologyToken{Depth: 50, PDUPosition: 20}, nil, nil)
		require.NoError(t, err)
		require.NotContains(t, beforeResync, join.EventID())

		// Resync writes use topology zero. An unchanged event keeps its real
		// topology, so a historical depth/stream query can still find it.
		require.NoError(t, table.UpsertMembership(ctx, nil, join, 30, 0))
		afterResync, err := table.SelectMemberships(ctx, nil, room.ID,
			types.TopologyToken{Depth: 150, PDUPosition: 5}, nil, nil)
		require.NoError(t, err)
		require.Contains(t, afterResync, join.EventID())
	})
}

// A row first written by a resync has no topology. When the same event is later
// written with its real one, the row takes it but keeps its stream position.
func TestUpsertMembershipFillsMissingTopology(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		bob := test.NewUser(t)
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		table, _, close := newMembershipsTable(t, dbType)
		defer close()
		ctx := context.Background()

		check := func() {
			t.Helper()
			membership, topologicalPos, err := table.SelectMembershipForUser(ctx, nil, room.ID, bob.ID, math.MaxInt64)
			require.NoError(t, err)
			require.Equal(t, spec.Join, membership)
			require.EqualValues(t, 100, topologicalPos)
			count, err := table.SelectMembershipCount(ctx, nil, room.ID, spec.Join, 10)
			require.NoError(t, err)
			require.Equal(t, 1, count, "the stream position must not move")
		}

		require.NoError(t, table.UpsertMembership(ctx, nil, join, 10, 0))
		require.NoError(t, table.UpsertMembership(ctx, nil, join, 20, 100))
		check()
		require.NoError(t, table.UpsertMemberships(ctx, nil, []*rstypes.HeaderedEvent{join}, 30, 100))
		check()
	})
}

// A later update of the same membership (a profile change) moves the compact
// join row to its own position, leaving only the stale invite at the earlier
// one. A lookup at that earlier position must still find the join the history
// recorded there, not fall back to the invite.
func TestMembershipAtStreamPositionKeepsHistoryAfterProfileUpdate(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		invite := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(bob.ID))
		join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		rename := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join, "displayname": "Bob"}, test.WithStateKey(bob.ID))

		table, db, close := newMembershipsTable(t, dbType)
		defer close()
		ctx := context.Background()

		var current tables.CurrentRoomState
		switch dbType {
		case test.DBTypePostgres:
			var err error
			current, err = postgres.NewPostgresCurrentRoomStateTable(db)
			require.NoError(t, err)
		case test.DBTypeSQLite:
			var stream sqlite3.StreamIDStatements
			require.NoError(t, stream.Prepare(db))
			var err error
			current, err = sqlite3.NewSqliteCurrentRoomStateTable(db, &stream)
			require.NoError(t, err)
		}
		joined := spec.Join

		// Invite then join at one position; the join is the current state.
		require.NoError(t, table.UpsertMembership(ctx, nil, invite, 50, 460))
		require.NoError(t, table.UpsertMembership(ctx, nil, join, 50, 0))
		require.NoError(t, current.UpsertRoomState(ctx, nil, join, &joined, 50))
		// The profile update replaces the compact join row and the current event.
		require.NoError(t, table.UpsertMembership(ctx, nil, rename, 70, 0))
		require.NoError(t, current.UpsertRoomState(ctx, nil, rename, &joined, 70))

		membership, eventID, err := table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, bob.ID, 50)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership, "the join at position 50, not the compact invite")
		require.Equal(t, join.EventID(), eventID)

		membership, eventID, err = table.SelectMembershipForUserAtStreamPosition(ctx, nil, room.ID, bob.ID, 100)
		require.NoError(t, err)
		require.Equal(t, spec.Join, membership)
		require.Equal(t, rename.EventID(), eventID)
	})
}
