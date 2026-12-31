package storage_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	postgresstorage "codefloe.com/pat-s/zendrite/syncapi/storage/postgres"
	postgresdeltas "codefloe.com/pat-s/zendrite/syncapi/storage/postgres/deltas"
	sqlitestorage "codefloe.com/pat-s/zendrite/syncapi/storage/sqlite3"
	sqlitedeltas "codefloe.com/pat-s/zendrite/syncapi/storage/sqlite3/deltas"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
)

var ctx = context.Background()

func MustCreateDatabase(t *testing.T, dbType test.DBType) (storage.Database, func()) {
	connStr, close := test.PrepareDBConnectionString(t, dbType)
	cm := sqlutil.NewConnectionManager(nil, config.DatabaseOptions{})
	db, err := storage.NewSyncServerDatasource(context.Background(), cm, &config.DatabaseOptions{
		ConnectionString: config.DataSource(connStr),
	})
	if err != nil {
		t.Fatalf("NewSyncServerDatasource returned %s", err)
	}
	return db, close
}

func MustWriteEvents(t *testing.T, db storage.Database, events []*rstypes.HeaderedEvent) (positions []types.StreamPosition) {
	for _, ev := range events {
		var addStateEvents []*rstypes.HeaderedEvent
		var addStateEventIDs []string
		var removeStateEventIDs []string
		if ev.StateKey() != nil {
			addStateEvents = append(addStateEvents, ev)
			addStateEventIDs = append(addStateEventIDs, ev.EventID())
		}
		pos, err := db.WriteEvent(ctx, ev, addStateEvents, addStateEventIDs, removeStateEventIDs, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		if err != nil {
			t.Fatalf("WriteEvent failed: %s", err)
		}
		t.Logf("Event ID %s spos=%v depth=%v", ev.EventID(), pos, ev.Depth())
		positions = append(positions, pos)
	}
	return
}

func TestWriteEvents(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		MustWriteEvents(t, db, r.Events())
	})
}

func TestWriteEventRedeliveryDoesNotOverwriteLaterState(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		bobLeave := room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Leave}, test.WithStateKey(bob.ID))
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()

		write := func(ev *rstypes.HeaderedEvent, remove []string) types.StreamPosition {
			pos, err := db.WriteEvent(ctx, ev, []*rstypes.HeaderedEvent{ev},
				[]string{ev.EventID()}, remove, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
			return pos
		}
		joinPos := write(bobJoin, nil)
		leavePos := write(bobLeave, []string{bobJoin.EventID()})
		require.Greater(t, leavePos, joinPos)
		redeliveredPos := write(bobJoin, nil)
		require.Equal(t, joinPos, redeliveredPos)

		reader := db.NewDatabaseReader(ctx)
		state, err := reader.GetStateEvent(ctx, room.ID, spec.MRoomMember, bob.ID)
		require.NoError(t, err)
		require.NotNil(t, state)
		require.Equal(t, bobLeave.EventID(), state.EventID(), "redelivering the join must not undo the leave")
	})
}

func TestWriteEventPromotesBackfilledStateEventAndCleansTopology(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		oldTopic := room.CreateAndInsert(t, alice, spec.MRoomTopic,
			map[string]any{"topic": "old"}, test.WithStateKey(""))
		newTopic := room.CreateAndInsert(t, alice, spec.MRoomTopic,
			map[string]any{"topic": "new"}, test.WithStateKey(""))
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()

		_, err := db.WriteEvent(ctx, oldTopic, []*rstypes.HeaderedEvent{oldTopic},
			[]string{oldTopic.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		backfillPos, err := db.WriteEvent(ctx, newTopic, nil, []string{}, []string{}, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		before, err := db.NewDatabaseReader(ctx).EventPositionInTopology(ctx, newTopic.EventID())
		require.NoError(t, err)
		require.Equal(t, backfillPos, before.PDUPosition)

		pos, err := db.WriteEvent(ctx, newTopic, []*rstypes.HeaderedEvent{newTopic},
			[]string{newTopic.EventID()}, []string{oldTopic.EventID()}, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		require.Greater(t, pos, backfillPos)
		after, err := db.NewDatabaseReader(ctx).EventPositionInTopology(ctx, newTopic.EventID())
		require.NoError(t, err)
		require.Equal(t, pos, after.PDUPosition)
		state, err := db.NewDatabaseReader(ctx).GetStateEvent(ctx, room.ID, spec.MRoomTopic, "")
		require.NoError(t, err)
		require.NotNil(t, state)
		require.Equal(t, newTopic.EventID(), state.EventID())

		tx, err := db.NewDatabaseTransaction(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback()) }()
		var count int
		var maxStreamPosition types.StreamPosition
		err = tx.DB.QueryRowContext(ctx,
			"SELECT count(*), MAX(stream_position) FROM syncapi_output_room_events_topology WHERE event_id = $1",
			newTopic.EventID(),
		).Scan(&count, &maxStreamPosition)
		require.NoError(t, err)
		require.Equal(t, 1, count)
		require.Equal(t, pos, maxStreamPosition)
	})
}

func TestContextUsesTopologyOrder(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		events := room.Events()
		require.GreaterOrEqual(t, len(events), 3)
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()
		// The room is created, a later event arrives, and the intervening event
		// is backfilled after it. Backfilled events must still appear in context.
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{events[0], events[2]})
		_, err := db.WriteEvent(ctx, events[1], nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		forkA := room.CreateEvent(t, alice, "m.room.message", map[string]string{"body": "fork A"}, test.WithPrevEvents(events[2].EventID()))
		forkB := room.CreateEvent(t, alice, "m.room.message", map[string]string{"body": "fork B"}, test.WithPrevEvents(events[2].EventID()))
		require.Equal(t, forkA.Depth(), forkB.Depth())
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{forkA, forkB})
		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, snapshot.Rollback()) }()
		filter := synctypes.DefaultRoomEventFilter()
		id, _, err := snapshot.SelectContextEvent(ctx, room.ID, events[0].EventID())
		require.NoError(t, err)
		before, err := snapshot.SelectContextBeforeEvent(ctx, id, room.ID, &filter)
		require.NoError(t, err)
		require.Empty(t, before)
		_, after, err := snapshot.SelectContextAfterEvent(ctx, id, room.ID, &filter)
		require.NoError(t, err)
		require.Len(t, after, 4)
		require.Equal(t, events[1].EventID(), after[0].EventID())
		require.Equal(t, events[2].EventID(), after[1].EventID())

		id, _, err = snapshot.SelectContextEvent(ctx, room.ID, events[1].EventID())
		require.NoError(t, err)
		before, err = snapshot.SelectContextBeforeEvent(ctx, id, room.ID, &filter)
		require.NoError(t, err)
		require.Len(t, before, 1)
		require.Equal(t, events[0].EventID(), before[0].EventID())
		_, after, err = snapshot.SelectContextAfterEvent(ctx, id, room.ID, &filter)
		require.NoError(t, err)
		require.Len(t, after, 3)
		require.Equal(t, events[2].EventID(), after[0].EventID())

		filter.Limit = 1
		id, _, err = snapshot.SelectContextEvent(ctx, room.ID, forkA.EventID())
		require.NoError(t, err)
		_, after, err = snapshot.SelectContextAfterEvent(ctx, id, room.ID, &filter)
		require.NoError(t, err)
		require.Len(t, after, 1)
		require.Equal(t, forkB.EventID(), after[0].EventID())
		id, _, err = snapshot.SelectContextEvent(ctx, room.ID, forkB.EventID())
		require.NoError(t, err)
		before, err = snapshot.SelectContextBeforeEvent(ctx, id, room.ID, &filter)
		require.NoError(t, err)
		require.Len(t, before, 1)
		require.Equal(t, forkA.EventID(), before[0].EventID())
	})
}

func TestContextCreateEventStoredAfterSuccessors(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		for i := range 3 {
			room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("m%d", i+1)})
		}
		events := room.Events()
		create, initial, messages := events[0], events[1:5], events[5:8]
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()
		write := func(ev *rstypes.HeaderedEvent, backfill bool) {
			var addState []*rstypes.HeaderedEvent
			var addStateIDs []string
			if ev.StateKey() != nil {
				addState = []*rstypes.HeaderedEvent{ev}
				addStateIDs = []string{ev.EventID()}
			}
			_, err := db.WriteEvent(ctx, ev, addState, addStateIDs, nil, nil, backfill, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}
		// Store successors before the create event so insertion order puts a
		// later message just before it, then backfill the January state events
		// with exclude_from_sync set, as in the reported room.
		write(messages[1], false)
		write(messages[2], false)
		write(create, false)
		write(messages[0], false)
		for _, ev := range initial {
			write(ev, true)
		}

		filter := synctypes.DefaultRoomEventFilter()
		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			id, _, err := snapshot.SelectContextEvent(ctx, room.ID, create.EventID())
			require.NoError(t, err)
			before, err := snapshot.SelectContextBeforeEvent(ctx, id, room.ID, &filter)
			require.NoError(t, err)
			require.Empty(t, before, "a create event cannot have events before it")
			_, after, err := snapshot.SelectContextAfterEvent(ctx, id, room.ID, &filter)
			require.NoError(t, err)
			want := append(append([]*rstypes.HeaderedEvent{}, initial...), messages...)
			require.Len(t, after, len(want))
			for i := range want {
				require.Equal(t, want[i].EventID(), after[i].EventID(), "event %d", i)
			}

			id, _, err = snapshot.SelectContextEvent(ctx, room.ID, messages[0].EventID())
			require.NoError(t, err)
			before, err = snapshot.SelectContextBeforeEvent(ctx, id, room.ID, &filter)
			require.NoError(t, err)
			require.Len(t, before, 5)
			for i, want := range []*rstypes.HeaderedEvent{initial[3], initial[2], initial[1], initial[0], create} {
				require.Equal(t, want.EventID(), before[i].EventID(), "before %d", i)
			}
			_, after, err = snapshot.SelectContextAfterEvent(ctx, id, room.ID, &filter)
			require.NoError(t, err)
			require.Len(t, after, 2)
			require.Equal(t, messages[1].EventID(), after[0].EventID())
			require.Equal(t, messages[2].EventID(), after[1].EventID())
		})
	})
}

func TestSelectRoomEventsAfterIDIncludesBackfilledEvents(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()
		var positions []types.StreamPosition
		for i, ev := range room.Events()[:3] {
			pos, err := db.WriteEvent(ctx, ev, nil, nil, nil, nil, i == 1, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
			positions = append(positions, pos)
		}
		first, err := db.SelectRoomEventsAfterID(ctx, room.ID, 0, 2)
		require.NoError(t, err)
		require.Len(t, first, 2)
		require.Equal(t, positions[0], first[0].StreamPosition)
		require.Equal(t, positions[1], first[1].StreamPosition)
		require.True(t, first[1].ExcludeFromSync)
		second, err := db.SelectRoomEventsAfterID(ctx, room.ID, first[1].StreamPosition, 2)
		require.NoError(t, err)
		require.Len(t, second, 1)
		require.Equal(t, positions[2], second[0].StreamPosition)
	})
}

func TestUpdateUnredactedEventJSON(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()

		// A row that becomes redacted after it was read must not be rewritten.
		redacted := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "redacted"})
		_, err := db.WriteEvent(ctx, redacted, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		originalJSON, err := redacted.MarshalJSON()
		require.NoError(t, err)
		var stale rstypes.HeaderedEvent
		require.NoError(t, stale.UnmarshalJSON(originalJSON))
		require.NoError(t, redacted.SetUnsignedField("redacted_because", map[string]any{"type": "m.room.redaction"}))
		require.NoError(t, db.UpdateEventJSON(ctx, redacted.EventID(), redacted))
		require.NoError(t, stale.SetUnsignedField("age", 1))
		// Expect the JSON that is stored now, so only the redaction guard can
		// block the write.
		redactedJSON, err := redacted.MarshalJSON()
		require.NoError(t, err)
		require.NotEqual(t, originalJSON, redactedJSON)

		written, err := db.UpdateUnredactedEventJSON(ctx, stale.EventID(), redactedJSON, &stale)
		require.NoError(t, err)
		require.False(t, written, "a redacted row must not be rewritten")

		stored, err := db.Events(ctx, []string{redacted.EventID()})
		require.NoError(t, err)
		require.Len(t, stored, 1)
		require.True(t, gjson.GetBytes(stored[0].Unsigned(), "redacted_because").Exists())
		require.False(t, gjson.GetBytes(stored[0].Unsigned(), "age").Exists())

		// An unredacted row is written normally.
		live := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "live"})
		_, err = db.WriteEvent(ctx, live, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		liveJSON, err := live.MarshalJSON()
		require.NoError(t, err)
		require.NoError(t, live.SetUnsignedField("age", 2))
		written, err = db.UpdateUnredactedEventJSON(ctx, live.EventID(), liveJSON, live)
		require.NoError(t, err)
		require.True(t, written)

		stored, err = db.Events(ctx, []string{live.EventID()})
		require.NoError(t, err)
		require.Len(t, stored, 1)
		require.Equal(t, int64(2), gjson.GetBytes(stored[0].Unsigned(), "age").Int())

		// A re-marshaled expectation can differ from the stored text in
		// whitespace while describing the same JSON value.
		reformatted, err := json.MarshalIndent(stored[0], "", "  ")
		require.NoError(t, err)
		require.NoError(t, live.SetUnsignedField("age", 7))
		written, err = db.UpdateUnredactedEventJSON(ctx, live.EventID(), reformatted, live)
		require.NoError(t, err)
		require.True(t, written, "a semantically equal expectation must still match")
		stored, err = db.Events(ctx, []string{live.EventID()})
		require.NoError(t, err)
		require.Len(t, stored, 1)
		require.Equal(t, int64(7), gjson.GetBytes(stored[0].Unsigned(), "age").Int())

		// A redacted_because key in the content is not a redaction and must not
		// block the write.
		contentKey := room.CreateEvent(t, alice, "com.example.custom", map[string]any{
			"redacted_because": "a value in the content",
		})
		_, err = db.WriteEvent(ctx, contentKey, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		contentKeyJSON, err := contentKey.MarshalJSON()
		require.NoError(t, err)
		require.NoError(t, contentKey.SetUnsignedField("age", 3))
		written, err = db.UpdateUnredactedEventJSON(ctx, contentKey.EventID(), contentKeyJSON, contentKey)
		require.NoError(t, err)
		require.True(t, written)

		stored, err = db.Events(ctx, []string{contentKey.EventID()})
		require.NoError(t, err)
		require.Len(t, stored, 1)
		require.Equal(t, int64(3), gjson.GetBytes(stored[0].Unsigned(), "age").Int())

		// Valid content can contain a NUL escape, which jsonb
		// rejects. The guard must still match, and still protect.
		nul := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "a\x00b"})
		_, err = db.WriteEvent(ctx, nul, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		nulJSON, err := nul.MarshalJSON()
		require.NoError(t, err)
		var staleNul rstypes.HeaderedEvent
		require.NoError(t, staleNul.UnmarshalJSON(nulJSON))
		require.NoError(t, nul.SetUnsignedField("age", 5))
		written, err = db.UpdateUnredactedEventJSON(ctx, nul.EventID(), nulJSON, nul)
		require.NoError(t, err, "a NUL in the stored JSON must not fail the guard")
		require.True(t, written)
		// The stored copy changed, so the old expectation no longer matches.
		require.NoError(t, staleNul.SetUnsignedField("age", 6))
		written, err = db.UpdateUnredactedEventJSON(ctx, nul.EventID(), nulJSON, &staleNul)
		require.NoError(t, err)
		require.False(t, written, "a stale expectation must not match a NUL-bearing row")
		// A redacted NUL-bearing row is still refused.
		require.NoError(t, nul.SetUnsignedField("redacted_because", map[string]any{"type": "m.room.redaction"}))
		require.NoError(t, db.UpdateEventJSON(ctx, nul.EventID(), nul))
		redactedNulJSON, err := nul.MarshalJSON()
		require.NoError(t, err)
		written, err = db.UpdateUnredactedEventJSON(ctx, nul.EventID(), redactedNulJSON, &staleNul)
		require.NoError(t, err)
		require.False(t, written, "a redacted NUL-bearing row must not be rewritten")

		// Literal "\\u0000" text is valid JSON (an escaped backslash), so a
		// reformatted expectation must still match semantically.
		literal := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "a\\u0000b"})
		_, err = db.WriteEvent(ctx, literal, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		literalJSON, err := literal.MarshalJSON()
		require.NoError(t, err)
		var indented bytes.Buffer
		require.NoError(t, json.Indent(&indented, literalJSON, "", "  "))
		require.NoError(t, literal.SetUnsignedField("age", 7))
		written, err = db.UpdateUnredactedEventJSON(ctx, literal.EventID(), indented.Bytes(), literal)
		require.NoError(t, err)
		require.True(t, written, "escaped-backslash text must not force an exact-text comparison")

		// A non-redaction rewrite after the repair read must not be overwritten.
		changed := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "changed"})
		_, err = db.WriteEvent(ctx, changed, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)
		staleJSON, err := changed.MarshalJSON()
		require.NoError(t, err)
		var staleChanged rstypes.HeaderedEvent
		require.NoError(t, staleChanged.UnmarshalJSON(staleJSON))
		require.NoError(t, changed.SetUnsignedField("concurrent", true))
		require.NoError(t, db.UpdateEventJSON(ctx, changed.EventID(), changed))
		require.NoError(t, staleChanged.SetUnsignedField("age", 4))
		written, err = db.UpdateUnredactedEventJSON(ctx, changed.EventID(), staleJSON, &staleChanged)
		require.NoError(t, err)
		require.False(t, written, "a row changed after the repair read must not be rewritten")
		stored, err = db.Events(ctx, []string{changed.EventID()})
		require.NoError(t, err)
		require.Len(t, stored, 1)
		require.True(t, gjson.GetBytes(stored[0].Unsigned(), "concurrent").Bool())
		require.False(t, gjson.GetBytes(stored[0].Unsigned(), "age").Exists())
	})
}

func TestGetOrCreateConnectionConcurrent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()

		const workers = 16
		start := make(chan struct{})
		keys := make(chan int64, workers)
		errs := make(chan error, workers)
		for i := 0; i < workers; i++ {
			go func() {
				<-start
				key, err := db.GetOrCreateConnection(ctx, "@user:test", "DEVICE", "connection")
				if err != nil {
					errs <- err
					return
				}
				keys <- key
			}()
		}
		close(start)

		var first int64
		for i := 0; i < workers; i++ {
			select {
			case err := <-errs:
				t.Fatalf("GetOrCreateConnection: %s", err)
			case key := <-keys:
				if first == 0 {
					first = key
				} else if key != first {
					t.Fatalf("GetOrCreateConnection returned different keys: %d and %d", first, key)
				}
			}
		}
	})
}

// TestMaxStreamPositionForPDUsAcrossSnapshots ensures that reading the PDU
// high-water mark from one snapshot does not close the shared prepared
// statement used by later snapshots.
func TestMaxStreamPositionForPDUsAcrossSnapshots(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		MustWriteEvents(t, db, r.Events())

		var positions [2]types.StreamPosition
		for i := range positions {
			WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
				pos, err := snapshot.MaxStreamPositionForPDUs(ctx)
				if err != nil {
					t.Fatalf("MaxStreamPositionForPDUs (snapshot %d) failed: %s", i, err)
				}
				positions[i] = pos
			})
		}
		if positions[0] != positions[1] {
			t.Fatalf("MaxStreamPositionForPDUs changed between snapshots: %d != %d", positions[0], positions[1])
		}
	})
}

func WithSnapshot(t *testing.T, db storage.Database, f func(snapshot storage.DatabaseTransaction)) {
	snapshot, err := db.NewDatabaseSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f(snapshot)
	if err := snapshot.Rollback(); err != nil {
		t.Fatal(err)
	}
}

// These tests assert basic functionality of RecentEvents for PDUs.
func TestRecentEventsPDU(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		// dummy room to make sure SQL queries are filtering on room ID
		MustWriteEvents(t, db, test.NewRoom(t, alice).Events())

		// actual test room
		r := test.NewRoom(t, alice)
		r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "hi"})
		events := r.Events()
		positions := MustWriteEvents(t, db, events)

		// dummy room to make sure SQL queries are filtering on room ID
		MustWriteEvents(t, db, test.NewRoom(t, alice).Events())

		var latest types.StreamPosition
		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			var err error
			if latest, err = snapshot.MaxStreamPositionForPDUs(ctx); err != nil {
				t.Fatal("failed to get MaxStreamPositionForPDUs: %w", err)
			}
		})

		testCases := []struct {
			Name         string
			From         types.StreamPosition
			To           types.StreamPosition
			Limit        int
			ReverseOrder bool
			WantEvents   []*rstypes.HeaderedEvent
			WantLimited  bool
		}{
			// The purpose of this test is to make sure that incremental syncs are including up to the latest events.
			// It's a basic sanity test that sync works. It creates a streaming position that is on the penultimate event.
			// It makes sure the response includes the final event.
			{
				Name:        "penultimate",
				From:        positions[len(positions)-2], // pretend we are at the penultimate event
				To:          latest,
				Limit:       100,
				WantEvents:  events[len(events)-1:],
				WantLimited: false,
			},
			// The purpose of this test is to check that limits can be applied and work.
			// This is critical for big rooms hence the test here.
			{
				Name:        "limited",
				From:        0,
				To:          latest,
				Limit:       1,
				WantEvents:  events[len(events)-1:],
				WantLimited: true,
			},
			// The purpose of this test is to check that we can return every event with a high
			// enough limit
			{
				Name:        "large limited",
				From:        0,
				To:          latest,
				Limit:       100,
				WantEvents:  events,
				WantLimited: false,
			},
			// The purpose of this test is to check that we can return events in reverse order
			{
				Name:         "reverse",
				From:         positions[len(positions)-3], // 2 events back
				To:           latest,
				Limit:        100,
				ReverseOrder: true,
				WantEvents:   test.Reversed(events[len(events)-2:]),
				WantLimited:  false,
			},
		}

		for i := range testCases {
			tc := testCases[i]
			t.Run(tc.Name, func(st *testing.T) {
				var filter synctypes.RoomEventFilter
				var gotEvents map[string]types.RecentEvents
				var limited bool
				filter.Limit = tc.Limit
				WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
					var err error
					gotEvents, err = snapshot.RecentEvents(ctx, []string{r.ID}, types.Range{
						From: tc.From,
						To:   tc.To,
					}, &filter, !tc.ReverseOrder, true)
					if err != nil {
						st.Fatalf("failed to do sync: %s", err)
					}
				})
				streamEvents := gotEvents[r.ID]
				limited = streamEvents.Limited
				if limited != tc.WantLimited {
					st.Errorf("got limited=%v want %v", limited, tc.WantLimited)
				}
				if len(streamEvents.Events) != len(tc.WantEvents) {
					st.Errorf("got %d events, want %d", len(gotEvents), len(tc.WantEvents))
				}

				for j := range streamEvents.Events {
					if !reflect.DeepEqual(streamEvents.Events[j].JSON(), tc.WantEvents[j].JSON()) {
						st.Errorf("event %d got %s want %s", j, string(streamEvents.Events[j].JSON()), string(tc.WantEvents[j].JSON()))
					}
				}
			})
		}
	})
}

func TestSelectMembershipsAtStreamPosition(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		charlie := test.NewUser(t)
		r := test.NewRoom(t, alice)
		// These joins are concurrent: both have the same depth but different
		// stream positions, as can happen when a room DAG forks.
		bobJoin := r.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		charlieJoin := r.CreateEvent(t, charlie, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(charlie.ID))
		r.InsertEvent(t, bobJoin)
		r.InsertEvent(t, charlieJoin)

		db, close := MustCreateDatabase(t, dbType)
		defer close()
		positions := MustWriteEvents(t, db, r.Events())
		beforeBobJoin := positions[len(positions)-3]
		atBobJoin := positions[len(positions)-2]

		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer snapshot.Rollback() //nolint:errcheck

		streamOnly := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: beforeBobJoin}
		got, err := snapshot.SelectMemberships(ctx, r.ID, streamOnly, nil, nil)
		require.NoError(t, err)
		require.NotContains(t, got, bobJoin.EventID(), "a stream token excludes memberships committed after it")

		streamAtBob := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: atBobJoin}
		got, err = snapshot.SelectMemberships(ctx, r.ID, streamAtBob, nil, nil)
		require.NoError(t, err)
		require.Contains(t, got, bobJoin.EventID(), "a stream token includes memberships committed before it")
		require.NotContains(t, got, charlieJoin.EventID(), "a stream token excludes memberships committed after it")

		topologyAtBob := types.TopologyToken{Depth: types.StreamPosition(bobJoin.Depth()), PDUPosition: atBobJoin}
		got, err = snapshot.SelectMemberships(ctx, r.ID, topologyAtBob, nil, nil)
		require.NoError(t, err)
		require.Contains(t, got, bobJoin.EventID(), "a topology token includes events at its depth up to its stream position")
		require.NotContains(t, got, charlieJoin.EventID(), "a topology token excludes later events at the same depth")
	})
}

// A partial-state resync fills in the state the join was missing and stamps
// those memberships at the resync's stream position with topological position
// zero. A client that synced just after the join then asks for /members at its
// own earlier stream token; the resynced members are state the join already
// implied, so they must still be returned.
func TestSelectMembershipsIncludesResyncedStateAtEarlierStreamToken(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		charlie := test.NewUser(t)
		r := test.NewRoom(t, alice)

		db, close := MustCreateDatabase(t, dbType)
		defer close()
		MustWriteEvents(t, db, r.Events())
		charlieInvite := r.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(charlie.ID))
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{charlieInvite})
		charlieJoin := r.CreateEvent(t, charlie, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(charlie.ID))
		bobJoin := r.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		joinPos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{bobJoin})[0]
		laterMessage := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "between join and resync"})
		atToken := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{laterMessage})[0]
		require.Greater(t, atToken, joinPos)

		stateEvents := []*rstypes.HeaderedEvent{bobJoin, charlieJoin}
		_, err := db.PopulateRoomStateAfterResync(ctx, stateEvents, []string{bob.ID})
		require.NoError(t, err)
		// A later resync moves the compact row again. The seeded membership
		// history must keep state first learned in the initial resync visible.
		newerMessage := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "before second resync"})
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{newerMessage})
		_, err = db.PopulateRoomStateAfterResync(ctx, stateEvents, []string{bob.ID})
		require.NoError(t, err)

		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer snapshot.Rollback() //nolint:errcheck

		streamOnly := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: atToken}
		got, err := snapshot.SelectMemberships(ctx, r.ID, streamOnly, nil, nil)
		require.NoError(t, err)
		require.Contains(t, got, charlieJoin.EventID(), "state first learned by resync belongs to the room at the earlier token")
		require.NotContains(t, got, charlieInvite.EventID(), "resync state must supersede an older invite at the earlier token")
		topologyToken := types.TopologyToken{Depth: types.StreamPosition(laterMessage.Depth()), PDUPosition: atToken}
		got, err = snapshot.SelectMemberships(ctx, r.ID, topologyToken, nil, nil)
		require.NoError(t, err)
		require.Contains(t, got, charlieJoin.EventID(), "position-zero resync rows use saved history for topology tokens")
		require.NotContains(t, got, charlieInvite.EventID())
	})
}

func TestSelectMembershipsKeepsHistoricalJoinAfterResync(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		r := test.NewRoom(t, alice)

		db, close := MustCreateDatabase(t, dbType)
		defer close()
		for len(r.Events()) < 19 {
			r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "before join"})
		}
		bobJoin := r.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID), test.WithDepth(100))
		positions := MustWriteEvents(t, db, r.Events())
		require.Equal(t, types.StreamPosition(20), positions[len(positions)-1])

		// The completion marker is written after the client's stream position.
		laterEvent := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "after join"})
		laterPos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{laterEvent})[0]
		require.Greater(t, laterPos, types.StreamPosition(20))
		depthAndStreamToken := types.TopologyToken{Depth: 100, PDUPosition: 20}
		streamOnlyToken := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: 20}
		beforeDepthAndStream, err := db.SelectMemberships(ctx, r.ID, depthAndStreamToken, nil, nil)
		require.NoError(t, err)
		require.Contains(t, beforeDepthAndStream, bobJoin.EventID())
		beforeStreamOnly, err := db.SelectMemberships(ctx, r.ID, streamOnlyToken, nil, nil)
		require.NoError(t, err)
		require.Contains(t, beforeStreamOnly, bobJoin.EventID())

		_, err = db.PopulateRoomStateAfterResync(ctx, []*rstypes.HeaderedEvent{bobJoin}, []string{bob.ID})
		require.NoError(t, err)

		afterDepthAndStream, err := db.SelectMemberships(ctx, r.ID, depthAndStreamToken, nil, nil)
		require.NoError(t, err)
		require.Equal(t, beforeDepthAndStream, afterDepthAndStream, "resync must not erase the join at the exact historical topology and stream token")
		afterStreamOnly, err := db.SelectMemberships(ctx, r.ID, streamOnlyToken, nil, nil)
		require.NoError(t, err)
		require.Equal(t, beforeStreamOnly, afterStreamOnly, "resync must not erase the join at its historical stream token")
	})
}

// A resync stores the room's CURRENT members, not the members it had at an
// earlier token. If a member joined after that token, the resync's position-zero
// row must not make /members?at report them as having already joined.
func TestSelectMembershipsExcludesResyncedStateAddedAfterToken(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		r := test.NewRoom(t, alice)

		db, close := MustCreateDatabase(t, dbType)
		defer close()
		positions := MustWriteEvents(t, db, r.Events())
		atToken := positions[len(positions)-1]

		bobJoin := r.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{bobJoin})
		// The resync stamps its current members at a later stream position with
		// topological position zero, as PopulateRoomStateAfterResync does.
		_, err := db.PopulateRoomStateAfterResync(ctx, []*rstypes.HeaderedEvent{bobJoin}, []string{bob.ID})
		require.NoError(t, err)

		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer snapshot.Rollback() //nolint:errcheck

		streamOnly := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: atToken}
		got, err := snapshot.SelectMemberships(ctx, r.ID, streamOnly, nil, nil)
		require.NoError(t, err)
		require.NotContains(t, got, bobJoin.EventID(), "a member added after the stream token must not be included")

		topologyOnly := types.TopologyToken{
			Depth:       types.StreamPosition(r.Events()[len(r.Events())-1].Depth()),
			PDUPosition: atToken,
		}
		got, err = snapshot.SelectMemberships(ctx, r.ID, topologyOnly, nil, nil)
		require.NoError(t, err)
		require.NotContains(t, got, bobJoin.EventID(), "a member added after the topology token must not be included")
	})
}

// The purpose of this test is to ensure that backfill does indeed go backwards, using a topology token.
func TestGetEventsInRangeWithTopologyToken(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		for i := 0; i < 10; i++ {
			r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("hi %d", i)})
		}
		events := r.Events()
		_ = MustWriteEvents(t, db, events)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			from := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64}
			t.Logf("max topo pos = %+v", from)
			// head towards the beginning of time
			to := types.TopologyToken{}

			// backpaginate 5 messages starting at the latest position.
			filter := &synctypes.RoomEventFilter{Limit: 5}
			paginatedEvents, start, end, err := snapshot.GetEventsInTopologicalRange(ctx, &from, &to, r.ID, filter, true)
			if err != nil {
				t.Fatalf("GetEventsInTopologicalRange returned an error: %s", err)
			}
			gots := snapshot.StreamEventsToEvents(context.Background(), nil, paginatedEvents, nil)
			test.AssertEventsEqual(t, gots, test.Reversed(events[len(events)-5:]))
			assert.Equal(t, types.TopologyToken{Depth: 15, PDUPosition: 15}, start)
			assert.Equal(t, types.TopologyToken{Depth: 11, PDUPosition: 11}, end)
		})
	})
}

// The purpose of this test is to ensure that backfilling returns no start/end if a given filter removes
// all events.
func TestGetEventsInRangeWithTopologyTokenNoEventsForFilter(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		for i := 0; i < 10; i++ {
			r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("hi %d", i)})
		}
		events := r.Events()
		_ = MustWriteEvents(t, db, events)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			from := types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64}
			t.Logf("max topo pos = %+v", from)
			// head towards the beginning of time
			to := types.TopologyToken{}

			// backpaginate 20 messages starting at the latest position.
			notTypes := []string{spec.MRoomRedaction}
			senders := []string{alice.ID}
			filter := &synctypes.RoomEventFilter{Limit: 20, NotTypes: &notTypes, Senders: &senders}
			paginatedEvents, start, end, err := snapshot.GetEventsInTopologicalRange(ctx, &from, &to, r.ID, filter, true)
			assert.NoError(t, err)
			assert.Equal(t, 0, len(paginatedEvents))
			// Even if we didn't get anything back due to the filter, we should still have start/end
			assert.Equal(t, types.TopologyToken{Depth: 15, PDUPosition: 15}, start)
			assert.Equal(t, types.TopologyToken{Depth: 1, PDUPosition: 1}, end)
		})
	})
}

func TestStreamToTopologicalPosition(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		// The database subtests below run in parallel and WriteEvent sets
		// Visibility on the events it is given, so a room built out here would be
		// mutated by both subtests at once. Each subtest gets its own.
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)

		testCases := []struct {
			name             string
			roomID           string
			streamPos        types.StreamPosition
			backwardOrdering bool
			wantToken        types.TopologyToken
		}{
			{
				name:             "forward ordering found streamPos returns found position",
				roomID:           r.ID,
				streamPos:        1,
				backwardOrdering: false,
				wantToken:        types.TopologyToken{Depth: 1, PDUPosition: 1},
			},
			{
				name:             "forward ordering not found streamPos returns max position",
				roomID:           r.ID,
				streamPos:        100,
				backwardOrdering: false,
				wantToken:        types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64},
			},
			{
				name:             "backward ordering found streamPos returns found position",
				roomID:           r.ID,
				streamPos:        1,
				backwardOrdering: true,
				wantToken:        types.TopologyToken{Depth: 1, PDUPosition: 1},
			},
			{
				name:             "backward ordering not found streamPos returns maxDepth with param pduPosition",
				roomID:           r.ID,
				streamPos:        100,
				backwardOrdering: true,
				wantToken:        types.TopologyToken{Depth: 5, PDUPosition: 100},
			},
			{
				name:             "backward non-existent room returns zero token",
				roomID:           "!doesnotexist:localhost",
				streamPos:        1,
				backwardOrdering: true,
				wantToken:        types.TopologyToken{Depth: 0, PDUPosition: 1},
			},
			{
				name:             "forward non-existent room returns max token",
				roomID:           "!doesnotexist:localhost",
				streamPos:        1,
				backwardOrdering: false,
				wantToken:        types.TopologyToken{Depth: math.MaxInt64, PDUPosition: math.MaxInt64},
			},
		}

		db, close := MustCreateDatabase(t, dbType)
		defer close()

		txn, err := db.NewDatabaseTransaction(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = txn.Rollback() }()
		MustWriteEvents(t, db, r.Events())

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				token, err := txn.StreamToTopologicalPosition(ctx, tc.roomID, tc.streamPos, tc.backwardOrdering)
				if err != nil {
					t.Fatal(err)
				}
				if tc.wantToken != token {
					t.Fatalf("expected token %q, got %q", tc.wantToken, token)
				}
			})
		}
	})
}

/*
// The purpose of this test is to make sure that backpagination returns all events, even if some events have the same depth.
// For cases where events have the same depth, the streaming token should be used to tie break so events written via WriteEvent
// will appear FIRST when going backwards. This test creates a DAG like:
//                            .-----> Message ---.
//     Create -> Membership --------> Message -------> Message
//                            `-----> Message ---`
// depth  1          2                   3                 4
//
// With a total depth of 4. It tests that:
// - Backpagination over the whole fork should include all messages and not leave any out.
// - Backpagination from the middle of the fork should not return duplicates (things later than the token).
Func TestGetEventsInRangeWithEventsSameDepth(t *testing.T) {
	t.Parallel()
	db := MustCreateDatabase(t)

	var events []*types.HeaderedEvent
	events = append(events, MustCreateEvent(t, testRoomID, nil, &gomatrixserverlib.EventBuilder{
		Content:  []byte(fmt.Sprintf(`{"room_version":"4","creator":"%s"}`, testUserIDA)),
		Type:     "m.room.create",
		StateKey: &emptyStateKey,
		Sender:   testUserIDA,
		Depth:    int64(len(events) + 1),
	}))
	events = append(events, MustCreateEvent(t, testRoomID, []*types.HeaderedEvent{events[len(events)-1]}, &gomatrixserverlib.EventBuilder{
		Content:  []byte(`{"membership":"join"}`),
		Type:     "m.room.member",
		StateKey: &testUserIDA,
		Sender:   testUserIDA,
		Depth:    int64(len(events) + 1),
	}))
	// fork the dag into three, same prev_events and depth
	parent := []*types.HeaderedEvent{events[len(events)-1]}
	depth := int64(len(events) + 1)
	for i := 0; i < 3; i++ {
		events = append(events, MustCreateEvent(t, testRoomID, parent, &gomatrixserverlib.EventBuilder{
			Content: []byte(fmt.Sprintf(`{"body":"Message A %d"}`, i+1)),
			Type:    "m.room.message",
			Sender:  testUserIDA,
			Depth:   depth,
		}))
	}
	// merge the fork, prev_events are all 3 messages, depth is increased by 1.
	events = append(events, MustCreateEvent(t, testRoomID, events[len(events)-3:], &gomatrixserverlib.EventBuilder{
		Content: []byte(`{"body":"Message merge"}`),
		Type:    "m.room.message",
		Sender:  testUserIDA,
		Depth:   depth + 1,
	}))
	MustWriteEvents(t, db, events)
	fromLatest, err := db.EventPositionInTopology(ctx, events[len(events)-1].EventID())
	if err != nil {
		t.Fatalf("failed to get EventPositionInTopology: %s", err)
	}
	fromFork, err := db.EventPositionInTopology(ctx, events[len(events)-3].EventID()) // Message 2
	if err != nil {
		t.Fatalf("failed to get EventPositionInTopology for event: %s", err)
	}
	// head towards the beginning of time
	to := types.TopologyToken{}

	testCases := []struct {
		Name  string
		From  types.TopologyToken
		Limit int
		Wants []*types.HeaderedEvent
	}{
		{
			Name:  "Pagination over the whole fork",
			From:  fromLatest,
			Limit: 5,
			Wants: reversed(events[len(events)-5:]),
		},
		{
			Name:  "Paginating to the middle of the fork",
			From:  fromLatest,
			Limit: 2,
			Wants: reversed(events[len(events)-2:]),
		},
		{
			Name:  "Pagination FROM the middle of the fork",
			From:  fromFork,
			Limit: 3,
			Wants: reversed(events[len(events)-5 : len(events)-2]),
		},
	}

	for _, tc := range testCases {
		// backpaginate messages starting at the latest position.
		paginatedEvents, err := db.GetEventsInTopologicalRange(ctx, &tc.From, &to, testRoomID, tc.Limit, true)
		if err != nil {
			t.Fatalf("%s GetEventsInRange returned an error: %s", tc.Name, err)
		}
		gots := gomatrixserverlib.HeaderedToClientEvents(db.StreamEventsToEvents(&testUserDeviceA, paginatedEvents), gomatrixserverlib.FormatAll)
		assertEventsEqual(t, tc.Name, true, gots, tc.Wants)
	}
}

// TestGetEventsInTopologicalRangeMultiRoom makes sure that the query to pull out events is honoring the room ID correctly.
// It works by creating two rooms with the same events in them, then selecting events by topological range.
// Specifically, we know that events with the same depth but lower stream positions are selected, and it's possible that this check isn't using the room ID if the brackets are wrong in the SQL query.
Func TestGetEventsInTopologicalRangeMultiRoom(t *testing.T) {
	t.Parallel()
	db := MustCreateDatabase(t)

	makeEvents := func(roomID string) (events []*types.HeaderedEvent) {
		events = append(events, MustCreateEvent(t, roomID, nil, &gomatrixserverlib.EventBuilder{
			Content:  []byte(fmt.Sprintf(`{"room_version":"4","creator":"%s"}`, testUserIDA)),
			Type:     "m.room.create",
			StateKey: &emptyStateKey,
			Sender:   testUserIDA,
			Depth:    int64(len(events) + 1),
		}))
		events = append(events, MustCreateEvent(t, roomID, []*types.HeaderedEvent{events[len(events)-1]}, &gomatrixserverlib.EventBuilder{
			Content:  []byte(`{"membership":"join"}`),
			Type:     "m.room.member",
			StateKey: &testUserIDA,
			Sender:   testUserIDA,
			Depth:    int64(len(events) + 1),
		}))
		return
	}

	roomA := "!room_a:" + string(testOrigin)
	roomB := "!room_b:" + string(testOrigin)
	eventsA := makeEvents(roomA)
	eventsB := makeEvents(roomB)
	MustWriteEvents(t, db, eventsA)
	MustWriteEvents(t, db, eventsB)
	from, err := db.MaxTopologicalPosition(ctx, roomB)
	if err != nil {
		t.Fatalf("failed to get MaxTopologicalPosition: %s", err)
	}
	// head towards the beginning of time
	to := types.TopologyToken{}

	// Query using room B as room A was inserted first and hence A will have lower stream positions but identical depths,
	// allowing this bug to surface.
	paginatedEvents, err := db.GetEventsInTopologicalRange(ctx, &from, &to, roomB, 5, true)
	if err != nil {
		t.Fatalf("GetEventsInRange returned an error: %s", err)
	}
	gots := gomatrixserverlib.HeaderedToClientEvents(db.StreamEventsToEvents(&testUserDeviceA, paginatedEvents), gomatrixserverlib.FormatAll)
	assertEventsEqual(t, "", true, gots, reversed(eventsB))
}

// TestGetEventsInRangeWithEventsInsertedLikeBackfill makes sure that events are returned in the right *order* when they have been inserted in a manner similar to
// how any kind of backfill operation will insert the events. This test inserts the SimpleRoom events in a manner similar to how backfill over
// federation would:
// - First inserts join event of test user C
// - Inserts chunks of history in strata e.g (25-30, 20-25, 15-20, 10-15, 5-10, 0-5).
// The test then does a backfill to ensure that the response is ordered correctly according to depth.
Func TestGetEventsInRangeWithEventsInsertedLikeBackfill(t *testing.T) {
	t.Parallel()
	db := MustCreateDatabase(t)
	events, _ := SimpleRoom(t, testRoomID, testUserIDA, testUserIDB)

	// "federation" join
	userC := fmt.Sprintf("@radiance:%s", testOrigin)
	joinEvent := MustCreateEvent(t, testRoomID, []*types.HeaderedEvent{events[len(events)-1]}, &gomatrixserverlib.EventBuilder{
		Content:  []byte(`{"membership":"join"}`),
		Type:     "m.room.member",
		StateKey: &userC,
		Sender:   userC,
		Depth:    int64(len(events) + 1),
	})
	MustWriteEvents(t, db, []*types.HeaderedEvent{joinEvent})

	// Sync will return this for the prev_batch
	from := topologyTokenBefore(t, db, joinEvent.EventID())

	// inject events in batches as if they were from backfill
	// e.g [1,2,3,4,5,6] => [4,5,6] , [1,2,3]
	chunkSize := 5
	for i := len(events); i >= 0; i -= chunkSize {
		start := i - chunkSize
		if start < 0 {
			start = 0
		}
		backfill := events[start:i]
		MustWriteEvents(t, db, backfill)
	}

	// head towards the beginning of time
	to := types.TopologyToken{}

	// starting at `from`, backpaginate to the beginning of time, asserting as we go.
	chunkSize = 3
	events = reversed(events)
	for i := 0; i < len(events); i += chunkSize {
		paginatedEvents, err := db.GetEventsInTopologicalRange(ctx, from, &to, testRoomID, chunkSize, true)
		if err != nil {
			t.Fatalf("GetEventsInRange returned an error: %s", err)
		}
		gots := gomatrixserverlib.HeaderedToClientEvents(db.StreamEventsToEvents(&testUserDeviceA, paginatedEvents), gomatrixserverlib.FormatAll)
		endi := i + chunkSize
		if endi > len(events) {
			endi = len(events)
		}
		assertEventsEqual(t, from.String(), true, gots, events[i:endi])
		from = topologyTokenBefore(t, db, paginatedEvents[len(paginatedEvents)-1].EventID())
	}
}.
*/

func TestSendToDeviceBehaviour(t *testing.T) {
	t.Parallel()
	alice := test.NewUser(t)
	bob := test.NewUser(t)
	deviceID := "one"
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		// At this point there should be no messages. We haven't sent anything
		// yet.

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			_, events, err := snapshot.SendToDeviceUpdatesForSync(ctx, alice.ID, deviceID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 0 {
				t.Fatal("first call should have no updates")
			}
		})

		// Try sending a message.
		streamPos, err := db.StoreNewSendForDeviceMessage(ctx, alice.ID, deviceID, gomatrixserverlib.SendToDeviceEvent{
			Sender:  bob.ID,
			Type:    "m.type",
			Content: json.RawMessage("{}"),
		})
		if err != nil {
			t.Fatal(err)
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			// At this point we should get exactly one message. We're sending the sync position
			// that we were given from the update and the send-to-device update will be updated
			// in the database to reflect that this was the sync position we sent the message at.
			var events []types.SendToDeviceEvent
			streamPos, events, err = snapshot.SendToDeviceUpdatesForSync(ctx, alice.ID, deviceID, 0, streamPos)
			if err != nil {
				t.Fatal(err)
			}
			if count := len(events); count != 1 {
				t.Fatalf("second call should have one update, got %d", count)
			}

			// At this point we should still have one message because we haven't progressed the
			// sync position yet. This is equivalent to the client failing to /sync and retrying
			// with the same position.
			streamPos, events, err = snapshot.SendToDeviceUpdatesForSync(ctx, alice.ID, deviceID, 0, streamPos)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 1 {
				t.Fatal("third call should have one update still")
			}
		})

		err = db.CleanSendToDeviceUpdates(context.Background(), alice.ID, deviceID, streamPos)
		if err != nil {
			return
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			// At this point we should now have no updates, because we've progressed the sync
			// position. Therefore the update from before will not be sent again.
			var events []types.SendToDeviceEvent
			_, events, err = snapshot.SendToDeviceUpdatesForSync(ctx, alice.ID, deviceID, streamPos, streamPos+10)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 0 {
				t.Fatal("fourth call should have no updates")
			}

			// At this point we should still have no updates, because no new updates have been
			// sent.
			_, events, err = snapshot.SendToDeviceUpdatesForSync(ctx, alice.ID, deviceID, streamPos, streamPos+10)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 0 {
				t.Fatal("fifth call should have no updates")
			}
		})

		// Send some more messages and verify the ordering is correct ("in order of arrival")
		var lastPos types.StreamPosition = 0
		for i := 0; i < 10; i++ {
			streamPos, err = db.StoreNewSendForDeviceMessage(ctx, alice.ID, deviceID, gomatrixserverlib.SendToDeviceEvent{
				Sender:  bob.ID,
				Type:    "m.type",
				Content: json.RawMessage(fmt.Sprintf(`{"count":%d}`, i)),
			})
			if err != nil {
				t.Fatal(err)
			}
			lastPos = streamPos
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			_, events, err := snapshot.SendToDeviceUpdatesForSync(ctx, alice.ID, deviceID, 0, lastPos)
			if err != nil {
				t.Fatalf("unable to get events: %v", err)
			}

			for i := 0; i < 10; i++ {
				want := json.RawMessage(fmt.Sprintf(`{"count":%d}`, i))
				got := events[i].Content
				if !bytes.Equal(got, want) {
					t.Fatalf("messages are out of order\nwant: %s\ngot: %s", string(want), string(got))
				}
			}
		})
	})
}

func TestRoomsWithInvitesInRangeSnapshotSQLite(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		if dbType != test.DBTypeSQLite {
			t.Skip("SQLite-specific regression test")
		}

		db, close := MustCreateDatabase(t, dbType)
		defer close()

		alice := test.NewUser(t)
		bob := test.NewUser(t)
		charlie := test.NewUser(t)
		aliceUserID, err := spec.NewUserID(alice.ID, true)
		if err != nil {
			t.Fatalf("failed to parse alice user ID: %s", err)
		}
		charlieUserID, err := spec.NewUserID(charlie.ID, true)
		if err != nil {
			t.Fatalf("failed to parse charlie user ID: %s", err)
		}

		room1 := test.NewRoom(t, bob)
		room2 := test.NewRoom(t, bob)
		room3 := test.NewRoom(t, bob)

		invite1 := room1.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
			"membership": spec.Invite,
		}, test.WithStateKey(alice.ID))
		invite1.UserID = *aliceUserID
		pos1, _, err := db.AddInviteEvent(ctx, invite1)
		if err != nil {
			t.Fatalf("failed to AddInviteEvent for room1: %s", err)
		}

		invite2 := room2.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
			"membership": spec.Invite,
		}, test.WithStateKey(alice.ID))
		invite2.UserID = *aliceUserID
		_, _, err = db.AddInviteEvent(ctx, invite2)
		if err != nil {
			t.Fatalf("failed to AddInviteEvent for room2: %s", err)
		}

		// Different target user and different room: must not appear in results for alice.
		invite3 := room3.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
			"membership": spec.Invite,
		}, test.WithStateKey(charlie.ID))
		invite3.UserID = *charlieUserID
		_, _, err = db.AddInviteEvent(ctx, invite3)
		if err != nil {
			t.Fatalf("failed to AddInviteEvent for room3: %s", err)
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			got, err := snapshot.RoomsWithInvitesInRange(ctx, alice.ID, []string{room1.ID, room2.ID, room3.ID}, types.Range{From: pos1, To: math.MaxInt64})
			if err != nil {
				t.Fatalf("RoomsWithInvitesInRange returned error: %s", err)
			}
			assert.ElementsMatch(t, []string{room2.ID}, got)
		})
	})
}

// Retiring an invite moves it to a new position, which for an accepted invite
// is beyond the position that sync responses return. The room must not count as
// changed until they reach it, or it is sent again on every request.
func TestRetiredInviteIsOnlyInRangeOnce(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice, bob := test.NewUser(t), test.NewUser(t)
		aliceUserID, err := spec.NewUserID(alice.ID, true)
		require.NoError(t, err)
		room := test.NewRoom(t, bob)
		invite := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(alice.ID))
		invite.UserID = *aliceUserID
		invited, _, err := db.AddInviteEvent(ctx, invite)
		require.NoError(t, err)

		requireRooms := func(from, to types.StreamPosition, want ...string) {
			t.Helper()
			WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
				got, rangeErr := snapshot.RoomsWithInvitesInRange(ctx, alice.ID, []string{room.ID}, types.Range{From: from, To: to})
				require.NoError(t, rangeErr)
				require.ElementsMatch(t, want, got)
			})
		}
		requireRooms(invited-1, invited, room.ID)

		retired, err := db.RetireInviteEvent(ctx, invite.EventID(), room.ID)
		require.NoError(t, err)
		require.Greater(t, retired, invited)
		requireRooms(invited, invited)
		requireRooms(invited, retired, room.ID)
		requireRooms(retired, retired+1)
	})
}

func TestInviteRedeliveryIsIdempotent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()

		alice := test.NewUser(t)
		bob := test.NewUser(t)
		aliceUserID, err := spec.NewUserID(alice.ID, true)
		if err != nil {
			t.Fatalf("failed to parse alice user ID: %s", err)
		}

		room := test.NewRoom(t, bob)
		invite := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
			"membership": spec.Invite,
		}, test.WithStateKey(alice.ID))
		invite.UserID = *aliceUserID

		pos, active, err := db.AddInviteEvent(ctx, invite)
		if err != nil {
			t.Fatalf("failed to add invite: %s", err)
		}
		if !active {
			t.Fatalf("new invite was marked inactive")
		}
		redeliveredPos, active, err := db.AddInviteEvent(ctx, invite)
		if err != nil {
			t.Fatalf("failed to redeliver invite: %s", err)
		}
		if !active {
			t.Fatalf("active redelivered invite was marked inactive")
		}
		if pos != redeliveredPos {
			t.Fatalf("redelivered invite moved from position %d to %d", pos, redeliveredPos)
		}

		retiredPos, err := db.RetireInviteEvent(ctx, invite.EventID(), room.ID)
		if err != nil {
			t.Fatalf("failed to retire invite: %s", err)
		}
		retriedPos, err := db.RetireInviteEvent(ctx, invite.EventID(), room.ID)
		if err != nil {
			t.Fatalf("failed to retry retirement: %s", err)
		}
		if retiredPos != retriedPos {
			t.Fatalf("retried retirement moved from position %d to %d", retiredPos, retriedPos)
		}

		// A redelivery after retirement must not resurrect the invite.
		afterRetirePos, active, err := db.AddInviteEvent(ctx, invite)
		if err != nil {
			t.Fatalf("failed to redeliver retired invite: %s", err)
		}
		if active {
			t.Fatalf("retired invite was marked active")
		}
		if afterRetirePos != retiredPos {
			t.Fatalf("retired invite was reinserted at position %d instead of %d", afterRetirePos, retiredPos)
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			invites, retired, _, err := snapshot.InviteEventsInRange(ctx, alice.ID, types.Range{From: 0, To: math.MaxInt64})
			if err != nil {
				t.Fatalf("InviteEventsInRange returned error: %s", err)
			}
			if _, ok := invites[room.ID]; ok {
				t.Fatalf("retired invite is still active")
			}
			if _, ok := retired[room.ID]; !ok {
				t.Fatalf("retired invite is missing from the retirement range")
			}
		})

		// A retirement can arrive before its invite is written. Keep a
		// tombstone so that the later invite delivery cannot make it active.
		lateInvite := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
			"membership": spec.Invite,
		}, test.WithStateKey(alice.ID))
		lateInvite.UserID = *aliceUserID
		lateRetiredPos, err := db.RetireInviteEvent(ctx, lateInvite.EventID(), room.ID)
		if err != nil {
			t.Fatalf("failed to retire invite before it was stored: %s", err)
		}
		lateInvitePos, active, err := db.AddInviteEvent(ctx, lateInvite)
		if err != nil {
			t.Fatalf("failed to add late invite: %s", err)
		}
		if active {
			t.Fatal("invite delivered after its retirement was marked active")
		}
		if lateInvitePos != lateRetiredPos {
			t.Fatalf("late invite position %d differs from tombstone position %d", lateInvitePos, lateRetiredPos)
		}
		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			invites, _, _, err := snapshot.InviteEventsInRange(ctx, alice.ID, types.Range{From: 0, To: math.MaxInt64})
			if err != nil {
				t.Fatalf("InviteEventsInRange returned error: %s", err)
			}
			if _, ok := invites[room.ID]; ok {
				t.Fatal("late invite appeared in active invite results")
			}
		})
	})
}

func TestUniqueInviteMigrationPrefersRetiredDuplicate(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()

		var rawDB *sql.DB
		switch d := db.(type) {
		case *postgresstorage.SyncServerDatasource:
			rawDB = d.DB
		case *sqlitestorage.SyncServerDatasource:
			rawDB = d.DB
		default:
			t.Fatalf("unexpected database type %T", db)
		}
		if _, err := rawDB.ExecContext(ctx, "DROP INDEX IF EXISTS syncapi_invites_event_id_unique_idx"); err != nil {
			t.Fatalf("failed to drop unique invite index: %s", err)
		}
		for _, row := range []struct {
			id      int64
			deleted bool
		}{{1000000, true}, {1000001, false}} {
			if _, err := rawDB.ExecContext(ctx, `INSERT INTO syncapi_invite_events
				(id, event_id, room_id, target_user_id, headered_event_json, deleted)
				VALUES ($1, '$duplicate-invite', '!room', '@user:server', '{}', $2)`, row.id, row.deleted); err != nil {
				t.Fatalf("failed to create duplicate invite row: %s", err)
			}
		}

		txn, err := rawDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("failed to begin migration transaction: %s", err)
		}
		switch dbType {
		case test.DBTypePostgres:
			err = postgresdeltas.UpUniqueInviteEventIDs(ctx, txn)
		case test.DBTypeSQLite:
			err = sqlitedeltas.UpUniqueInviteEventIDs(ctx, txn)
		}
		if err != nil {
			_ = txn.Rollback()
			t.Fatalf("failed to apply invite deduplication migration: %s", err)
		}
		if err = txn.Commit(); err != nil {
			t.Fatalf("failed to commit invite migration: %s", err)
		}

		var count int
		var id int64
		var deleted bool
		var anyDeleted int
		if err = rawDB.QueryRowContext(ctx, `SELECT COUNT(*), MAX(id), MAX(CASE WHEN deleted THEN 1 ELSE 0 END)
			FROM syncapi_invite_events WHERE event_id = '$duplicate-invite'`).Scan(&count, &id, &anyDeleted); err != nil {
			t.Fatalf("failed to inspect migrated invite rows: %s", err)
		}
		deleted = anyDeleted == 1
		if count != 1 || id != 1000000 || !deleted {
			t.Fatalf("migration kept count=%d id=%d deleted=%v; want the older retired row at id 1000000", count, id, deleted)
		}
	})
}

/* TestInviteBehaviour is currently disabled.
Func TestInviteBehaviour(t *testing.T) {
	db := MustCreateDatabase(t)
	inviteRoom1 := "!inviteRoom1:somewhere"
	inviteEvent1 := MustCreateEvent(t, inviteRoom1, nil, &gomatrixserverlib.EventBuilder{
		Content:  []byte(`{"membership":"invite"}`),
		Type:     "m.room.member",
		StateKey: &testUserIDA,
		Sender:   "@inviteUser1:somewhere",
	})
	inviteRoom2 := "!inviteRoom2:somewhere"
	inviteEvent2 := MustCreateEvent(t, inviteRoom2, nil, &gomatrixserverlib.EventBuilder{
		Content:  []byte(`{"membership":"invite"}`),
		Type:     "m.room.member",
		StateKey: &testUserIDA,
		Sender:   "@inviteUser2:somewhere",
	})
	for _, ev := range []*types.HeaderedEvent{inviteEvent1, inviteEvent2} {
		_, _, err := db.AddInviteEvent(ctx, ev)
		if err != nil {
			t.Fatalf("Failed to AddInviteEvent: %s", err)
		}
	}
	latest, err := db.SyncPosition(ctx)
	if err != nil {
		t.Fatalf("failed to get SyncPosition: %s", err)
	}
	// both invite events should appear in a new sync
	beforeRetireRes := types.NewResponse()
	beforeRetireRes, err = db.IncrementalSync(ctx, beforeRetireRes, testUserDeviceA, types.StreamingToken{}, latest, 0, false)
	if err != nil {
		t.Fatalf("IncrementalSync failed: %s", err)
	}
	assertInvitedToRooms(t, beforeRetireRes, []string{inviteRoom1, inviteRoom2})

	// retire one event: a fresh sync should just return 1 invite room
	if _, err = db.RetireInviteEvent(ctx, inviteEvent1.EventID(), inviteRoom1); err != nil {
		t.Fatalf("Failed to RetireInviteEvent: %s", err)
	}
	latest, err = db.SyncPosition(ctx)
	if err != nil {
		t.Fatalf("failed to get SyncPosition: %s", err)
	}
	res := types.NewResponse()
	res, err = db.IncrementalSync(ctx, res, testUserDeviceA, types.StreamingToken{}, latest, 0, false)
	if err != nil {
		t.Fatalf("IncrementalSync failed: %s", err)
	}
	assertInvitedToRooms(t, res, []string{inviteRoom2})

	// a sync after we have received both invites should result in a leave for the retired room
	res = types.NewResponse()
	res, err = db.IncrementalSync(ctx, res, testUserDeviceA, beforeRetireRes.NextBatch, latest, 0, false)
	if err != nil {
		t.Fatalf("IncrementalSync failed: %s", err)
	}
	assertInvitedToRooms(t, res, []string{})
	if _, ok := res.Rooms.Leave[inviteRoom1]; !ok {
		t.Fatalf("IncrementalSync: expected to see room left after it was retired but it wasn't")
	}
}

func assertInvitedToRooms(t *testing.T, res *types.Response, roomIDs []string) {
	t.Helper()
	if len(res.Rooms.Invite) != len(roomIDs) {
		t.Fatalf("got %d invited rooms, want %d", len(res.Rooms.Invite), len(roomIDs))
	}
	for _, roomID := range roomIDs {
		if _, ok := res.Rooms.Invite[roomID]; !ok {
			t.Fatalf("missing room ID %s", roomID)
		}
	}
}

func assertEventsEqual(t *testing.T, msg string, checkRoomID bool, gots []gomatrixserverlib.ClientEvent, wants []*types.HeaderedEvent) {
	t.Helper()
	if len(gots) != len(wants) {
		t.Fatalf("%s response returned %d events, want %d", msg, len(gots), len(wants))
	}
	for i := range gots {
		g := gots[i]
		w := wants[i]
		if g.EventID != w.EventID() {
			t.Errorf("%s event[%d] event_id mismatch: got %s want %s", msg, i, g.EventID, w.EventID())
		}
		if g.Sender != w.Sender() {
			t.Errorf("%s event[%d] sender mismatch: got %s want %s", msg, i, g.Sender, w.Sender())
		}
		if checkRoomID && g.RoomID != w.RoomID() {
			t.Errorf("%s event[%d] room_id mismatch: got %s want %s", msg, i, g.RoomID, w.RoomID())
		}
		if g.Type != w.Type() {
			t.Errorf("%s event[%d] event type mismatch: got %s want %s", msg, i, g.Type, w.Type())
		}
		if g.OriginServerTS != w.OriginServerTS() {
			t.Errorf("%s event[%d] origin_server_ts mismatch: got %v want %v", msg, i, g.OriginServerTS, w.OriginServerTS())
		}
		if string(g.Content) != string(w.Content()) {
			t.Errorf("%s event[%d] content mismatch: got %s want %s", msg, i, string(g.Content), string(w.Content()))
		}
		if string(g.Unsigned) != string(w.Unsigned()) {
			t.Errorf("%s event[%d] unsigned mismatch: got %s want %s", msg, i, string(g.Unsigned), string(w.Unsigned()))
		}
		if (g.StateKey == nil && w.StateKey() != nil) || (g.StateKey != nil && w.StateKey() == nil) {
			t.Errorf("%s event[%d] state_key [not] missing: got %v want %v", msg, i, g.StateKey, w.StateKey())
			continue
		}
		if g.StateKey != nil {
			if !w.StateKeyEquals(*g.StateKey) {
				t.Errorf("%s event[%d] state_key mismatch: got %s want %s", msg, i, *g.StateKey, *w.StateKey())
			}
		}
	}
}

func topologyTokenBefore(t *testing.T, db storage.Database, eventID string) *types.TopologyToken {
	tok, err := db.EventPositionInTopology(ctx, eventID)
	if err != nil {
		t.Fatalf("failed to get EventPositionInTopology: %s", err)
	}
	tok.Decrement()
	return &tok
}.
*/

func pointer[t any](s t) *t {
	return &s
}

func TestRoomSummary(t *testing.T) {
	alice := test.NewUser(t)
	bob := test.NewUser(t)
	charlie := test.NewUser(t)

	// Create some dummy users
	moreUsers := []*test.User{}
	moreUserIDs := []string{}
	for i := 0; i < 10; i++ {
		u := test.NewUser(t)
		moreUsers = append(moreUsers, u)
		moreUserIDs = append(moreUserIDs, u.ID)
	}

	testCases := []struct {
		name             string
		wantSummary      *types.Summary
		additionalEvents func(t *testing.T, room *test.Room)
	}{
		{
			name:        "after initial creation",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(1), InvitedMemberCount: pointer(0), Heroes: []string{}},
		},
		{
			name:        "invited user",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(1), InvitedMemberCount: pointer(1), Heroes: []string{bob.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{
					"membership": "invite",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "invited user, but declined",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(1), InvitedMemberCount: pointer(0), Heroes: []string{bob.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{
					"membership": "invite",
				}, test.WithStateKey(bob.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "leave",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "joined user after invitation",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(2), InvitedMemberCount: pointer(0), Heroes: []string{bob.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{
					"membership": "invite",
				}, test.WithStateKey(bob.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "multiple joined user",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(3), InvitedMemberCount: pointer(0), Heroes: []string{charlie.ID, bob.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, charlie, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(charlie.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "multiple joined/invited user",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(2), InvitedMemberCount: pointer(1), Heroes: []string{charlie.ID, bob.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{
					"membership": "invite",
				}, test.WithStateKey(charlie.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "multiple joined/invited/left user",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(1), InvitedMemberCount: pointer(1), Heroes: []string{charlie.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{
					"membership": "invite",
				}, test.WithStateKey(charlie.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "leave",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "leaving user after joining",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(1), InvitedMemberCount: pointer(0), Heroes: []string{bob.ID}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "leave",
				}, test.WithStateKey(bob.ID))
			},
		},
		{
			name:        "many users", // heroes ordered by stream id
			wantSummary: &types.Summary{JoinedMemberCount: pointer(len(moreUserIDs) + 1), InvitedMemberCount: pointer(0), Heroes: moreUserIDs[:5]},
			additionalEvents: func(t *testing.T, room *test.Room) {
				for _, x := range moreUsers {
					room.CreateAndInsert(t, x, spec.MRoomMember, map[string]any{
						"membership": "join",
					}, test.WithStateKey(x.ID))
				}
			},
		},
		{
			name:        "canonical alias set",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(2), InvitedMemberCount: pointer(0), Heroes: []string{}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
				room.CreateAndInsert(t, alice, spec.MRoomCanonicalAlias, map[string]any{
					"alias": "myalias",
				}, test.WithStateKey(""))
			},
		},
		{
			name:        "room name set",
			wantSummary: &types.Summary{JoinedMemberCount: pointer(2), InvitedMemberCount: pointer(0), Heroes: []string{}},
			additionalEvents: func(t *testing.T, room *test.Room) {
				room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": "join",
				}, test.WithStateKey(bob.ID))
				room.CreateAndInsert(t, alice, spec.MRoomName, map[string]any{
					"name": "my room name",
				}, test.WithStateKey(""))
			},
		},
	}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				r := test.NewRoom(t, alice)

				if tc.additionalEvents != nil {
					tc.additionalEvents(t, r)
				}

				// write the room before creating a transaction
				MustWriteEvents(t, db, r.Events())

				transaction, err := db.NewDatabaseTransaction(ctx)
				assert.NoError(t, err)
				defer func() { _ = transaction.Rollback() }()

				summary, err := transaction.GetRoomSummary(ctx, r.ID, alice.ID)
				assert.NoError(t, err)
				assert.Equal(t, tc.wantSummary, summary)
			})
		}
	})
}

func TestRecentEvents(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room1 := test.NewRoom(t, alice)
		room2 := test.NewRoom(t, alice)
		roomIDs := []string{room1.ID, room2.ID}
		rooms := map[string]*test.Room{
			room1.ID: room1,
			room2.ID: room2,
		}

		filter := synctypes.DefaultRoomEventFilter()
		db, close := MustCreateDatabase(t, dbType)
		t.Cleanup(close)

		MustWriteEvents(t, db, room1.Events())
		MustWriteEvents(t, db, room2.Events())

		transaction, err := db.NewDatabaseTransaction(ctx)
		assert.NoError(t, err)
		defer func() { _ = transaction.Rollback() }()

		// get all recent events from 0 to 100 (we only created 5 events, so we should get 5 back)
		roomEvs, err := transaction.RecentEvents(ctx, roomIDs, types.Range{From: 0, To: 100}, &filter, true, true)
		assert.NoError(t, err)
		assert.Equal(t, len(roomEvs), 2, "unexpected recent events response")
		for _, recentEvents := range roomEvs {
			assert.Equal(t, 5, len(recentEvents.Events), "unexpected recent events for room")
		}

		// update the filter to only return one event
		filter.Limit = 1
		roomEvs, err = transaction.RecentEvents(ctx, roomIDs, types.Range{From: 0, To: 100}, &filter, true, true)
		assert.NoError(t, err)
		assert.Equal(t, len(roomEvs), 2, "unexpected recent events response")
		for roomID, recentEvents := range roomEvs {
			origEvents := rooms[roomID].Events()
			assert.Equal(t, true, recentEvents.Limited, "expected events to be limited")
			assert.Equal(t, 1, len(recentEvents.Events), "unexpected recent events for room")
			assert.Equal(t, origEvents[len(origEvents)-1].EventID(), recentEvents.Events[0].EventID())
		}

		// not chronologically ordered still returns the events in order (given ORDER BY id DESC)
		roomEvs, err = transaction.RecentEvents(ctx, roomIDs, types.Range{From: 0, To: 100}, &filter, false, true)
		assert.NoError(t, err)
		assert.Equal(t, len(roomEvs), 2, "unexpected recent events response")
		for roomID, recentEvents := range roomEvs {
			origEvents := rooms[roomID].Events()
			assert.Equal(t, true, recentEvents.Limited, "expected events to be limited")
			assert.Equal(t, 1, len(recentEvents.Events), "unexpected recent events for room")
			assert.Equal(t, origEvents[len(origEvents)-1].EventID(), recentEvents.Events[0].EventID())
		}
	})
}

type FakeQuerier struct {
	api.QuerySenderIDAPI
}

func (f *FakeQuerier) QueryUserIDForSender(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

func TestRedaction(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)

		redactedEvent := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "hi"})
		redactionEvent := room.CreateEvent(t, alice, spec.MRoomRedaction, map[string]string{"redacts": redactedEvent.EventID()})

		db, close := MustCreateDatabase(t, dbType)
		t.Cleanup(close)
		MustWriteEvents(t, db, room.Events())

		err := db.RedactEvent(context.Background(), redactedEvent.EventID(), redactionEvent, &FakeQuerier{})
		if err != nil {
			t.Fatal(err)
		}

		evs, err := db.Events(context.Background(), []string{redactedEvent.EventID()})
		if err != nil {
			t.Fatal(err)
		}

		if len(evs) != 1 {
			t.Fatalf("expected 1 event, got %d", len(evs))
		}

		// check a few fields which shouldn't be there in unsigned
		authEvs := gjson.GetBytes(evs[0].Unsigned(), "redacted_because.auth_events")
		if authEvs.Exists() {
			t.Error("unexpected auth_events in redacted event")
		}
		prevEvs := gjson.GetBytes(evs[0].Unsigned(), "redacted_because.prev_events")
		if prevEvs.Exists() {
			t.Error("unexpected auth_events in redacted event")
		}
		depth := gjson.GetBytes(evs[0].Unsigned(), "redacted_because.depth")
		if depth.Exists() {
			t.Error("unexpected auth_events in redacted event")
		}
	})
}

// The marker for a room that finished its partial state resync takes a position in
// the PDU stream. A sync whose token is before it then covers it, and a long poll
// is woken to a position past the one it started from.
func TestUnPartialStatedMarkerUsesPDUPositions(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		db, close := MustCreateDatabase(t, dbType)
		defer close()

		positions := MustWriteEvents(t, db, r.Events())
		lastEventPos := positions[len(positions)-1]

		markerPos, err := db.InsertUnPartialStatedRoom(ctx, r.ID, alice.ID)
		if err != nil {
			t.Fatalf("InsertUnPartialStatedRoom: %v", err)
		}
		if markerPos <= lastEventPos {
			t.Fatalf("the marker position %d is not after the room's last event at %d", markerPos, lastEventPos)
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			rooms, err := snapshot.UnPartialStatedRoomsInRange(ctx, alice.ID, types.Range{From: lastEventPos, To: markerPos})
			if err != nil {
				t.Fatalf("UnPartialStatedRoomsInRange: %v", err)
			}
			assert.Equal(t, []string{r.ID}, rooms, "a sync from just before the marker covers it")

			rooms, err = snapshot.UnPartialStatedRoomsInRange(ctx, alice.ID, types.Range{From: 0, To: lastEventPos})
			if err != nil {
				t.Fatalf("UnPartialStatedRoomsInRange: %v", err)
			}
			assert.Empty(t, rooms, "a sync that ended before the marker does not")
		})
	})
}

// After a network partition heals, an event can be persisted after events that
// are deeper in the DAG. Paginating back from a stream token just before it
// must return the events persisted earlier, in topological order, rather than
// stopping at its depth (TestNetworkPartitionOrdering).
func TestGetEventsBeforeStreamPositionAfterPartition(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		base := r.Events()

		// 1' is created at the same depth as 1, but only arrives after 1-4.
		onePrime := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "1'"})
		var local []*rstypes.HeaderedEvent
		for i := 1; i <= 4; i++ {
			local = append(local, r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("%d", i)}))
		}
		require.Equal(t, local[0].Depth(), onePrime.Depth())

		_ = MustWriteEvents(t, db, base)
		_ = MustWriteEvents(t, db, local)
		onePrimePos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{onePrime})[0]

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			filter := &synctypes.RoomEventFilter{Limit: 4}
			paginated, _, end, err := snapshot.GetEventsBeforeStreamPosition(ctx, onePrimePos-1, &types.TopologyToken{}, r.ID, filter, true)
			require.NoError(t, err)
			gots := snapshot.StreamEventsToEvents(context.Background(), nil, paginated, nil)
			test.AssertEventsEqual(t, gots, test.Reversed(local))
			assert.Equal(t, local[0].Depth(), int64(end.Depth))
		})
	})
}

// A stream token before the room's first event has no topological position to
// bound backfilled history with (a federated join's prev_batch). All backfilled
// history is older than it, so it must stay reachable.
func TestGetEventsBeforeStreamPositionBeforeFirstEventIncludesBackfilled(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		all := r.Events()
		// The newest event is live, and the history below it arrives afterwards
		// through backfill.
		live := all[len(all)-1:]
		_ = MustWriteEvents(t, db, live)

		backfilled := all[len(all)-2]
		_, err := db.WriteEvent(ctx, backfilled, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			events, _, _, err := snapshot.GetEventsBeforeStreamPosition(ctx, 0, &types.TopologyToken{}, r.ID,
				&synctypes.RoomEventFilter{Limit: 10}, true)
			require.NoError(t, err)
			// The live join is after the token, so only the history below it is returned.
			require.Len(t, events, 1, "a token before every stored event (a federated join's prev_batch) must reach backfilled history")
			assert.Equal(t, backfilled.EventID(), events[0].EventID())
		})
	})
}

// Backfilled history persisted after a token is only reachable when it is no
// deeper than the token's own position: a deeper backfilled event is newer than
// the token and must not appear on a page requested with it.
func TestGetEventsBeforeStreamPositionExcludesDeeperBackfilled(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		base := r.Events()
		var later []*rstypes.HeaderedEvent
		for i := 0; i < 3; i++ {
			later = append(later, r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("%d", i)}))
		}

		_ = MustWriteEvents(t, db, base)
		tokenPos := MustWriteEvents(t, db, later[:1])[0]
		// The deeper events arrive afterwards as backfill (excluded from sync).
		for _, ev := range later[1:] {
			_, err := db.WriteEvent(ctx, ev, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			events, _, _, err := snapshot.GetEventsBeforeStreamPosition(ctx, tokenPos, &types.TopologyToken{}, r.ID,
				&synctypes.RoomEventFilter{Limit: 20}, true)
			require.NoError(t, err)
			for _, ev := range events {
				assert.NotContains(t, []string{later[1].EventID(), later[2].EventID()}, ev.EventID(),
					"a backfilled event deeper than the token must not be returned")
			}
			require.NotEmpty(t, events)
			assert.Equal(t, later[0].EventID(), events[0].EventID())
		})
	})
}

// The first event of a timeline (in practice a join) can be stored before its
// parents: the history between the last event stored before it and the event
// itself arrives later as backfill. The prev_batch token of that timeline sits
// just before the event, so paging back from it must reach that history, which
// is deeper than every event persisted at or below the token. The event type
// does not matter to the code under test.
func TestGetEventsBeforeStreamPositionReachesParentsStoredAfterTimelineStart(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		base := r.Events()
		var mid []*rstypes.HeaderedEvent
		for i := 0; i < 3; i++ {
			mid = append(mid, r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("mid %d", i)}))
		}
		first := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "timeline start"})

		_ = MustWriteEvents(t, db, base)
		firstPos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{first})[0]
		// The parents arrive afterwards as backfill (excluded from sync).
		for _, ev := range mid {
			_, err := db.WriteEvent(ctx, ev, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			events, _, _, err := snapshot.GetEventsBeforeStreamPosition(ctx, firstPos-1, &types.TopologyToken{}, r.ID,
				&synctypes.RoomEventFilter{Limit: 20}, true)
			require.NoError(t, err)
			var got []string
			for _, ev := range events {
				got = append(got, ev.EventID())
			}
			for _, ev := range mid {
				assert.Contains(t, got, ev.EventID(), "a parent stored after the timeline start must be reachable from its prev_batch")
			}
			assert.NotContains(t, got, first.EventID(), "the first event starts the timeline the token precedes")
		})
	})
}

// A sender or type filter that removes every event of a non-empty range must
// still leave the range's cursor, so /messages can tell a filtered-empty page
// from the end of history.
func TestTopologyPageKeepsCursorWhenFilterRemovesEveryEvent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		var msgs []*rstypes.HeaderedEvent
		for i := 0; i < 3; i++ {
			msgs = append(msgs, r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": fmt.Sprintf("%d", i)}))
		}
		_ = MustWriteEvents(t, db, r.Events())
		pos := MustWriteEvents(t, db, msgs)
		last := pos[len(pos)-1]

		noSuchType := []string{"org.example.no_such_type"}
		filter := &synctypes.RoomEventFilter{Limit: 10, Types: &noSuchType}
		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			from := types.TopologyToken{Depth: types.StreamPosition(math.MaxInt64), PDUPosition: types.StreamPosition(math.MaxInt64)}
			events, start, end, err := snapshot.GetEventsInTopologicalRange(ctx, &from, &types.TopologyToken{}, r.ID, filter, true)
			require.NoError(t, err)
			assert.Empty(t, events)
			assert.NotEqual(t, types.TopologyToken{}, start, "the range had events, so its bounds must survive the filter")
			assert.NotEqual(t, types.TopologyToken{}, end)

			events, start, end, err = snapshot.GetEventsBeforeStreamPosition(ctx, last, &types.TopologyToken{}, r.ID, filter, true)
			require.NoError(t, err)
			assert.Empty(t, events)
			assert.NotEqual(t, types.TopologyToken{}, start)
			assert.NotEqual(t, types.TopologyToken{}, end)
		})
	})
}

// A backfilled event at the token's own depth was persisted after the token,
// so it is newer than the token's position and must not appear in an older page.
func TestGetEventsBeforeStreamPositionExcludesBackfilledAtTokenDepth(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		base := r.Events()
		// Siblings: both follow the same prev event, so they share a depth and
		// neither is placed above the other in the topology.
		sameDepth := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "same depth"})
		anchor := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "anchor"})
		require.Equal(t, anchor.Depth(), sameDepth.Depth())

		_ = MustWriteEvents(t, db, base)
		tokenPos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{anchor})[0]
		_, err := db.WriteEvent(ctx, sameDepth, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			events, _, _, err := snapshot.GetEventsBeforeStreamPosition(ctx, tokenPos, &types.TopologyToken{}, r.ID,
				&synctypes.RoomEventFilter{Limit: 20}, true)
			require.NoError(t, err)
			require.NotEmpty(t, events)
			for _, ev := range events {
				assert.NotEqual(t, sameDepth.EventID(), ev.EventID(), "a backfilled event at the token's depth is newer than the token")
			}
		})
	})
}

// LastExcludedEventAfterTopologyPosition uses the stream position to resolve
// same-depth events at both ends of its inclusive topology window.
func TestLastExcludedEventAfterTopologyPositionSameDepthBounds(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		create := r.Events()[0]
		createPos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{create})[0]

		// These forked events share the depth of the create and delivered event,
		// respectively. The excluded event at each depth is persisted later.
		hiddenAtCreateDepth := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "hidden at create depth"},
			test.WithDepth(create.Depth()), test.WithPrevEvents())
		hiddenAtCreatePos, err := db.WriteEvent(ctx, hiddenAtCreateDepth, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		visible := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "visible"},
			test.WithDepth(create.Depth()+1), test.WithPrevEvents(create.EventID()))
		visiblePos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{visible})[0]
		hiddenAtVisibleDepth := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "hidden after visible"},
			test.WithDepth(visible.Depth()), test.WithPrevEvents(create.EventID()))
		hiddenAtVisiblePos, err := db.WriteEvent(ctx, hiddenAtVisibleDepth, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			lower, err := snapshot.EventPositionInTopology(ctx, create.EventID())
			require.NoError(t, err)
			upper, err := snapshot.EventPositionInTopology(ctx, visible.EventID())
			require.NoError(t, err)
			want, err := snapshot.EventPositionInTopology(ctx, hiddenAtCreateDepth.EventID())
			require.NoError(t, err)
			afterUpper, err := snapshot.EventPositionInTopology(ctx, hiddenAtVisibleDepth.EventID())
			require.NoError(t, err)
			assert.Equal(t, createPos, lower.PDUPosition)
			assert.Equal(t, visiblePos, upper.PDUPosition)
			assert.Equal(t, hiddenAtCreatePos, want.PDUPosition)
			assert.Equal(t, lower.Depth, want.Depth, "the first hidden event shares the create's topology depth")
			assert.Equal(t, upper.Depth, afterUpper.Depth, "the excluded event shares the delivered event's topology depth")
			assert.Greater(t, afterUpper.PDUPosition, upper.PDUPosition)

			got, found, err := snapshot.LastExcludedEventAfterTopologyPosition(ctx, r.ID, lower, upper)
			require.NoError(t, err)
			require.True(t, found, "the later-stream event at the create's depth is inside the window")
			assert.Equal(t, want, got, "the later-stream event at the upper depth is outside the window")
			assert.NotEqual(t, hiddenAtVisiblePos, got.PDUPosition)
		})
	})
}

// A stream token before every stored event refers to the first event persisted
// after it, not to the start of the depth axis: depth can restart in a room, so
// an unbounded cursor would begin at the deepest events.
func TestStreamToTopologicalPositionBeforeFirstEventAnchorsAtFirstLiveEvent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		live := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "live"})
		_ = MustWriteEvents(t, db, r.Events())

		backfilled := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "backfilled"})
		_, err := db.WriteEvent(ctx, backfilled, nil, nil, nil, nil, true, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			tok, err := snapshot.StreamToTopologicalPosition(ctx, r.ID, 0, true)
			require.NoError(t, err)
			assert.Equal(t, types.StreamPosition(r.Events()[0].Depth()), tok.Depth,
				"anchored at the first live event, ignoring backfilled ones")
			assert.NotEqual(t, types.StreamPosition(live.Depth()), tok.Depth)

			tok, err = snapshot.StreamToTopologicalPosition(ctx, "!empty:test", 0, true)
			require.NoError(t, err)
			assert.Zero(t, tok.Depth, "a room with no stored events keeps the unbounded cursor")
		})
	})
}

func TestSelectMembershipsAtStreamAndTopologyTokens(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := MustCreateDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		charlie := test.NewUser(t)
		r := test.NewRoom(t, alice)

		// Charlie's join is created at the same depth as Bob's, but arrives later.
		charlieJoin := r.CreateEvent(t, charlie, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(charlie.ID))
		bobJoin := r.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		require.Equal(t, bobJoin.Depth(), charlieJoin.Depth())

		basePositions := MustWriteEvents(t, db, r.Events()[:len(r.Events())-1])
		bobPos := MustWriteEvents(t, db, []*rstypes.HeaderedEvent{bobJoin})[0]
		_ = MustWriteEvents(t, db, []*rstypes.HeaderedEvent{charlieJoin})

		members := func(pos types.TopologyToken) []string {
			eventIDs, err := db.SelectMemberships(ctx, r.ID, pos, nil, nil)
			require.NoError(t, err)
			return eventIDs
		}
		streamOnly := func(pos types.StreamPosition) types.TopologyToken {
			return types.TopologyToken{Depth: math.MaxInt64, PDUPosition: pos}
		}

		// s... tokens bound memberships by stream position only.
		assert.Len(t, members(streamOnly(basePositions[len(basePositions)-1])), 1)
		assert.ElementsMatch(t, []string{r.Events()[1].EventID(), bobJoin.EventID()}, members(streamOnly(bobPos)))
		assert.Len(t, members(streamOnly(math.MaxInt64)), 3)

		// t... tokens bound by depth, cutting within a depth by stream position.
		depth := types.StreamPosition(bobJoin.Depth())
		assert.ElementsMatch(t, []string{r.Events()[1].EventID(), bobJoin.EventID()}, members(types.TopologyToken{Depth: depth, PDUPosition: bobPos}))
		assert.Len(t, members(types.TopologyToken{Depth: depth, PDUPosition: math.MaxInt64}), 3)
		assert.Len(t, members(types.TopologyToken{Depth: depth - 1, PDUPosition: math.MaxInt64}), 1)
	})
}

// A server that restarts its depth counter claims a depth below its parents.
// The topology must still place the event after them, or the room splits into
// two depth ranges that a backward walk cannot cross.
func TestInsertEventInTopologyLiftsAboveStoredPrevEvents(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)
		parent := r.CreateAndInsert(t, alice, "m.room.message",
			map[string]any{"body": "before the reset"}, test.WithDepth(1000))
		require.Equal(t, int64(1000), parent.Depth())
		_ = MustWriteEvents(t, db, r.Events())

		reset := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "after reset"}, test.WithDepth(0))
		require.Equal(t, int64(0), reset.Depth(), "the event claims a restarted depth")
		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			prospective, err := snapshot.ProspectiveEventPosition(ctx, reset)
			require.NoError(t, err)
			assert.Equal(t, types.StreamPosition(1001), prospective)
		})
		_, err := db.WriteEvent(ctx, reset, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			pos, err := snapshot.EventPositionInTopology(ctx, reset.EventID())
			require.NoError(t, err)
			assert.Equal(t, types.StreamPosition(1001), pos.Depth,
				"the event is lifted above its stored parent")
		})
	})
}

// A parent may arrive after its child was stored. When the parent is placed
// above its own parent, all stored descendants must be raised with it.
func TestInsertLateParentLiftsStoredDescendants(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)

		root := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "root"}, test.WithDepth(1000))
		_ = MustWriteEvents(t, db, r.Events())

		lateParent := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "late parent"},
			test.WithDepth(0), test.WithPrevEvents(root.EventID()))
		child := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "child"},
			test.WithDepth(0), test.WithPrevEvents(lateParent.EventID()))
		grandchild := r.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "grandchild"},
			test.WithDepth(1), test.WithPrevEvents(child.EventID()))

		for _, event := range []*rstypes.HeaderedEvent{child, grandchild} {
			_, err := db.WriteEvent(ctx, event, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}
		var oldChildCursor types.TopologyToken
		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			position, err := snapshot.EventPositionInTopology(ctx, child.EventID())
			require.NoError(t, err)
			oldChildCursor = position
			oldChildCursor.Decrement()
		})
		_, err := db.WriteEvent(ctx, lateParent, nil, nil, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			for event, want := range map[*rstypes.HeaderedEvent]types.StreamPosition{
				root:       1000,
				lateParent: 1001,
				child:      1002,
				grandchild: 1003,
			} {
				position, err := snapshot.EventPositionInTopology(ctx, event.EventID())
				require.NoError(t, err)
				assert.Equal(t, want, position.Depth, "event %s should follow all stored parents", event.EventID())
			}
			anchor, err := snapshot.EventPositionByStreamPosition(ctx, r.ID, oldChildCursor.PDUPosition+1)
			require.NoError(t, err)
			assert.Equal(t, types.StreamPosition(1002), anchor.Depth,
				"a previously issued cursor can resolve its event anchor after topology repair")
		})
	})
}

func TestInsertEventInTopologyLiftsStoredChildSubtree(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := MustCreateDatabase(t, dbType)
		defer closeDB()
		alice := test.NewUser(t)
		r := test.NewRoom(t, alice)

		ancestor := r.CreateAndInsert(t, alice, "m.room.message",
			map[string]any{"body": "ancestor"}, test.WithDepth(1000))
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{ancestor})

		// The parent is missing when its child and grandchild arrive, so both
		// are placed using their own depths.
		parent := r.CreateEvent(t, alice, "m.room.message",
			map[string]any{"body": "late parent"},
			test.WithDepth(101), test.WithPrevEvents(ancestor.EventID()))
		child := r.CreateEvent(t, alice, "m.room.message",
			map[string]any{"body": "child"},
			test.WithDepth(102), test.WithPrevEvents(parent.EventID()))
		grandchild := r.CreateEvent(t, alice, "m.room.message",
			map[string]any{"body": "grandchild"},
			test.WithDepth(103), test.WithPrevEvents(child.EventID()))

		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{child, grandchild})
		// The parent arrives late and is lifted above the stored ancestor. The
		// stored child and grandchild have to move above it with it.
		MustWriteEvents(t, db, []*rstypes.HeaderedEvent{parent})

		WithSnapshot(t, db, func(snapshot storage.DatabaseTransaction) {
			for event, wantDepth := range map[*rstypes.HeaderedEvent]types.StreamPosition{
				ancestor:   1000,
				parent:     1001,
				child:      1002,
				grandchild: 1003,
			} {
				pos, err := snapshot.EventPositionInTopology(ctx, event.EventID())
				require.NoError(t, err)
				assert.Equal(t, wantDepth, pos.Depth, event.EventID())
			}
		})
	})
}
