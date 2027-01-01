// Copyright 2024 New Vector Ltd.
// Copyright 2019, 2020 The Matrix.org Foundation C.I.C.
// Copyright 2017, 2018 New Vector Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/gamesguru/gomatrixserverlib"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/storage/postgres/deltas"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

const outputRoomEventsSchema = `
-- This sequence is shared between all the tables populated from JetStream streams.
CREATE SEQUENCE IF NOT EXISTS syncapi_stream_id;

-- Stores output room events received from the roomserver.
CREATE TABLE IF NOT EXISTS syncapi_output_room_events (
  -- An incrementing ID which denotes the position in the log that this event resides at.
  -- NB: 'serial' makes no guarantees to increment by 1 every time, only that it increments.
  --     This isn't a problem for us since we just want to order by this field.
  id BIGINT PRIMARY KEY DEFAULT nextval('syncapi_stream_id'),
  -- The event ID for the event
  event_id TEXT NOT NULL CONSTRAINT syncapi_output_room_event_id_idx UNIQUE,
  -- The 'room_id' key for the event.
  room_id TEXT NOT NULL,
  -- The headered JSON for the event, containing potentially additional metadata such as
  -- the room version. Stored as TEXT because this should be valid UTF-8.
  headered_event_json TEXT NOT NULL,
  -- The event type e.g 'm.room.member'.
  type TEXT NOT NULL,
  -- The 'sender' property of the event.
  sender TEXT NOT NULL,
  -- true if the event content contains a url key.
  contains_url BOOL NOT NULL,
  -- A list of event IDs which represent a delta of added/removed room state. This can be NULL
  -- if there is no delta.
  add_state_ids TEXT[],
  remove_state_ids TEXT[],
  -- The client session that sent the event, if any
  session_id BIGINT,
  -- The transaction id used to send the event, if any
  transaction_id TEXT,
  -- Should the event be excluded from responses to /sync requests. Useful for
  -- events retrieved through backfilling that have a position in the stream
  -- that relates to the moment these were retrieved rather than the moment these
  -- were emitted.
  exclude_from_sync BOOL DEFAULT FALSE,
  -- The history visibility before this event (1 - world_readable; 2 - shared; 3 - invited; 4 - joined)
  history_visibility SMALLINT NOT NULL DEFAULT 2
);

CREATE INDEX IF NOT EXISTS syncapi_output_room_events_type_idx ON syncapi_output_room_events (type);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_sender_idx ON syncapi_output_room_events (sender);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_room_id_idx ON syncapi_output_room_events (room_id);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_exclude_from_sync_idx ON syncapi_output_room_events (exclude_from_sync);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_add_state_ids_idx ON syncapi_output_room_events ((add_state_ids IS NOT NULL));
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_remove_state_ids_idx ON syncapi_output_room_events ((remove_state_ids IS NOT NULL));
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_recent_events_idx ON syncapi_output_room_events (room_id, exclude_from_sync, id, sender, type);


`

// Older backfills stored two empty arrays. A rewrite with no changes stores
// an empty additions array and NULL removals so it can be recognized on replay.
// Rewrites written before that marker existed also used two empty arrays, but
// live ones were not excluded from sync and state downloads use the local
// download event type. Do not mistake an old backfill for an applied rewrite.
var hasStateDeltaSQL = `(cardinality(syncapi_output_room_events.add_state_ids) > 0 OR cardinality(syncapi_output_room_events.remove_state_ids) > 0
	OR (syncapi_output_room_events.add_state_ids IS NOT NULL AND syncapi_output_room_events.remove_state_ids IS NULL)
	OR (syncapi_output_room_events.add_state_ids IS NOT NULL AND syncapi_output_room_events.remove_state_ids IS NOT NULL
		AND (syncapi_output_room_events.exclude_from_sync = FALSE OR syncapi_output_room_events.type = 'org.matrix.zendrite.state_download')
		AND (syncapi_output_room_events.type = 'org.matrix.zendrite.state_download' OR (` +
	nulSafeJSONB("syncapi_output_room_events.headered_event_json") + ` -> 'state_key') IS NOT NULL)))`

// The exclusion marker is decided by the first write of an event and is kept
// on conflict. A backfill write replaying an event that is already live must
// not hide it from sync, and a later write of a backfilled event (for example
// when a gap is filled with /get_missing_events) must not clear the marker:
// the marker is also what keeps backfilled history reachable from the stream
// token used as /messages prev_batch.
var insertEventSQL = "" +
	"INSERT INTO syncapi_output_room_events (" +
	"room_id, event_id, headered_event_json, type, sender, contains_url, add_state_ids, remove_state_ids, session_id, transaction_id, exclude_from_sync, history_visibility, origin_server_ts" +
	") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) " +
	"ON CONFLICT ON CONSTRAINT syncapi_output_room_event_id_idx DO UPDATE SET " +
	"id = EXCLUDED.id, add_state_ids = EXCLUDED.add_state_ids, remove_state_ids = EXCLUDED.remove_state_ids " +
	"WHERE NOT COALESCE(" + hasStateDeltaSQL + ", FALSE) AND (EXCLUDED.add_state_ids IS NOT NULL OR EXCLUDED.remove_state_ids IS NOT NULL) " +
	"RETURNING id"

const selectRoomEventsAfterIDSQL = "" +
	"SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility FROM syncapi_output_room_events" +
	" WHERE room_id = $1 AND id > $2 ORDER BY id ASC LIMIT $3"

const selectEventsSQL = "" +
	"SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility FROM syncapi_output_room_events WHERE event_id = ANY($1)"

const selectEventsWithFilterSQL = "" +
	"SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility FROM syncapi_output_room_events WHERE event_id = ANY($1)" +
	" AND ( $2::text[] IS NULL OR     sender  = ANY($2)  )" +
	" AND ( $3::text[] IS NULL OR NOT(sender  = ANY($3)) )" +
	" AND ( $4::text[] IS NULL OR     type LIKE ANY($4)  )" +
	" AND ( $5::text[] IS NULL OR NOT(type LIKE ANY($5)) )" +
	" AND ( $6::bool   IS NULL OR     contains_url = $6 )" +
	" LIMIT $7"

// The recent-events queries take a list of rooms ($1) and use a LATERAL JOIN so the
// per-room limit is applied inside the sub select, which is executed for every room ID.
// The query for sync additionally leaves out events marked as excluded from sync; the
// two must otherwise stay identical, as both are called with the same arguments and
// scanned by the same code.
const selectRecentEventsHead = `
WITH room_ids AS (
     SELECT unnest($1::text[]) AS room_id
)
SELECT    x.*
FROM room_ids,
          LATERAL  (
              SELECT room_id, event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility
                    FROM syncapi_output_room_events recent_events
                    WHERE
                      recent_events.room_id = room_ids.room_id
`

const selectRecentEventsTail = `
                      AND id > $2 AND id <= $3
                      AND ( $4::text[] IS NULL OR     sender  = ANY($4)  )
                      AND ( $5::text[] IS NULL OR NOT(sender  = ANY($5)) )
                      AND ( $6::text[] IS NULL OR     type LIKE ANY($6)  )
                      AND ( $7::text[] IS NULL OR NOT(type LIKE ANY($7)) )
                    ORDER BY recent_events.id DESC
                    LIMIT $8
              ) AS x
`

// selectRecentEventsSQL returns the recent events of every room in $1, including those
// excluded from sync.
const selectRecentEventsSQL = selectRecentEventsHead + selectRecentEventsTail

// selectRecentEventsForSyncSQL returns the recent events of every room in $1 that are
// not excluded from sync.
const selectRecentEventsForSyncSQL = selectRecentEventsHead +
	"                      AND recent_events.exclude_from_sync = FALSE" + selectRecentEventsTail

const selectMaxEventIDSQL = "" +
	"SELECT MAX(id) FROM syncapi_output_room_events"

const updateEventJSONSQL = "" +
	"UPDATE syncapi_output_room_events SET headered_event_json=$1, origin_server_ts=$3 WHERE event_id=$2"

// invalidJSONEscapeSQL matches the escapes PostgreSQL rejects when casting
// text to json or jsonb: a NUL escape, or a lone surrogate escape. A backslash
// run must have odd length to start an escape, so escaped backslashes such as
// \\u0000 text do not match, and a valid surrogate pair does not match either.
// A high surrogate only pairs with an immediately following active low escape.
// An escaped high, such as the literal text \\ud83d, cannot pair, so a
// following \ude00 is matched as a lone low. The lookbehind stays fixed width
// because PostgreSQL before 18 rejects variable-length lookbehind.
// An equality guard falls back to exact text for matches, so distinct values
// such as \u0000 and \uFFFD never compare equal.
const invalidJSONEscapeSQL = `'(?<!\\)(\\\\)*(\\u0000|\\u[dD][89abAB][0-9a-fA-F]{2}(?!\\u[dD][c-fC-F][0-9a-fA-F]{2})|(?<!\\u[dD][89abAB][0-9a-fA-F]{2})\\u[dD][c-fC-F][0-9a-fA-F]{2}|(\\\\)+u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2})'`

// sanitizeEscapeSQL is the broader pattern used only to sanitize JSON before
// inspecting it. Over-matching valid escapes is harmless there.
const sanitizeEscapeSQL = `'\\u(0000|[dD][89a-fA-F][0-9a-fA-F]{2})'`

// The nulSafeJSONB function casts a text expression holding event JSON to
// JSONB. The JSONB type rejects the \u0000 escape and lone surrogate escapes
// that valid event content can contain, and one such row must not make a
// guarded update fail. Those escapes are replaced by U+FFFD first; the result
// is used only to inspect top-level keys, never stored.
func nulSafeJSONB(expr string) string {
	return "(CASE WHEN " + expr + " LIKE '%\\\\u%'" +
		" THEN regexp_replace(" + expr + ", " + sanitizeEscapeSQL + ", '\\\\uFFFD', 'g')" +
		" ELSE " + expr + " END)::jsonb"
}

// The redacted_because guard makes the write conditional on the stored event
// not being redacted; the check and the write are one statement. Read the same
// JSON path as IsRedacted so that a redacted_because key in the event content
// does not count as a redaction. The expected copy may differ from the stored
// text in key order or spacing, so valid JSON is compared semantically. JSON
// carrying an escape PostgreSQL cannot parse is compared as exact text, which
// preserves its string values and still protects it from an overwrite.
var updateUnredactedEventJSONSQL = "" +
	"UPDATE syncapi_output_room_events SET headered_event_json=$1, contains_url=$2, origin_server_ts=$3 WHERE event_id=$4" +
	" AND CASE WHEN headered_event_json ~ " + invalidJSONEscapeSQL +
	" OR $5::text ~ " + invalidJSONEscapeSQL +
	" THEN headered_event_json = $5::text" +
	" ELSE headered_event_json::jsonb = $5::text::jsonb END" +
	" AND (" + nulSafeJSONB("headered_event_json") + " -> 'unsigned' -> 'redacted_because') IS NULL"

// In order for us to apply the state updates correctly, rows need to be ordered in the order they were received (id).
const selectStateInRangeFilteredSQL = "" +
	"SELECT event_id, id, headered_event_json, exclude_from_sync, add_state_ids, remove_state_ids, history_visibility" +
	" FROM syncapi_output_room_events" +
	" WHERE (id > $1 AND id <= $2) AND (add_state_ids IS NOT NULL OR remove_state_ids IS NOT NULL)" +
	" AND room_id = ANY($3)" +
	" AND ( $4::text[] IS NULL OR     sender  = ANY($4)  )" +
	" AND ( $5::text[] IS NULL OR NOT(sender  = ANY($5)) )" +
	" AND ( $6::text[] IS NULL OR     type LIKE ANY($6)  )" +
	" AND ( $7::text[] IS NULL OR NOT(type LIKE ANY($7)) )" +
	" AND ( $8::bool IS NULL   OR     contains_url = $8  )" +
	" ORDER BY id ASC"

// In order for us to apply the state updates correctly, rows need to be ordered in the order they were received (id).
const selectStateInRangeSQL = "" +
	"SELECT event_id, id, headered_event_json, exclude_from_sync, add_state_ids, remove_state_ids, history_visibility" +
	" FROM syncapi_output_room_events" +
	" WHERE (id > $1 AND id <= $2) AND (add_state_ids IS NOT NULL OR remove_state_ids IS NOT NULL)" +
	" AND room_id = ANY($3)" +
	" ORDER BY id ASC"

const deleteEventsForRoomSQL = "" +
	"DELETE FROM syncapi_output_room_events WHERE room_id = $1"

const selectContextEventSQL = "" +
	"SELECT id, headered_event_json, history_visibility FROM syncapi_output_room_events WHERE room_id = $1 AND event_id = $2"

// /context neighbors follow the room's topology rather than the local stream
// position: backfilled events can be inserted after events that follow them in
// the room. The tuple comparison keeps events at the same depth on the right
// side, ordered by their stream position. Events excluded from sync are still
// part of the room history for /context and must not be filtered out.
const selectContextBeforeEventSQL = "" +
	"SELECT e.headered_event_json, e.history_visibility FROM syncapi_output_room_events e" +
	" JOIN syncapi_output_room_events_topology t ON t.event_id = e.event_id AND t.room_id = e.room_id" +
	" WHERE e.room_id = $1 AND (t.topological_position, t.stream_position) <" +
	" (SELECT topological_position, stream_position FROM syncapi_output_room_events_topology WHERE room_id = $1 AND stream_position = $2)" +
	" AND ( $4::text[] IS NULL OR     e.sender  = ANY($4)  )" +
	" AND ( $5::text[] IS NULL OR NOT(e.sender  = ANY($5)) )" +
	" AND ( $6::text[] IS NULL OR     e.type LIKE ANY($6)  )" +
	" AND ( $7::text[] IS NULL OR NOT(e.type LIKE ANY($7)) )" +
	" ORDER BY t.topological_position DESC, t.stream_position DESC LIMIT $3"

const selectContextAfterEventSQL = "" +
	"SELECT e.id, e.headered_event_json, e.history_visibility FROM syncapi_output_room_events e" +
	" JOIN syncapi_output_room_events_topology t ON t.event_id = e.event_id AND t.room_id = e.room_id" +
	" WHERE e.room_id = $1 AND (t.topological_position, t.stream_position) >" +
	" (SELECT topological_position, stream_position FROM syncapi_output_room_events_topology WHERE room_id = $1 AND stream_position = $2)" +
	" AND ( $4::text[] IS NULL OR     e.sender  = ANY($4)  )" +
	" AND ( $5::text[] IS NULL OR NOT(e.sender  = ANY($5)) )" +
	" AND ( $6::text[] IS NULL OR     e.type LIKE ANY($6)  )" +
	" AND ( $7::text[] IS NULL OR NOT(e.type LIKE ANY($7)) )" +
	" ORDER BY t.topological_position ASC, t.stream_position ASC LIMIT $3"

// selectRoomsWithEventsSinceSQL returns distinct room IDs that have events with id > since
// Used for filtering rooms in incremental sync.
const selectRoomsWithEventsSinceSQL = "" +
	"SELECT DISTINCT room_id FROM syncapi_output_room_events" +
	" WHERE room_id = ANY($1) AND id > $2"

const purgeEventsSQL = "" +
	"DELETE FROM syncapi_output_room_events WHERE room_id = $1"

const deleteEventSQL = "" +
	"DELETE FROM syncapi_output_room_events WHERE event_id = $1"

const selectSearchSQL = "SELECT id, event_id, headered_event_json FROM syncapi_output_room_events WHERE id > $1 AND type = ANY($2) ORDER BY id ASC LIMIT $3"

// selectMaxStreamPositionsForRoomsSQL gets the maximum stream position (latest "bump" event) for each room
// This is used by sliding sync to sort rooms by activity (bump_stamp)
// Per MSC4186/Synapse, only certain event types count as "bump" events:
// m.room.create, m.room.message, m.room.encrypted, m.sticker, m.call.invite, m.poll.start, m.beacon_info.
const selectMaxStreamPositionsForRoomsSQL = "" +
	"SELECT room_id, MAX(id) AS max_stream_pos FROM syncapi_output_room_events " +
	"WHERE room_id = ANY($1) AND type = ANY($2) GROUP BY room_id"

const selectTimestampForwardSQL = `SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility
FROM syncapi_output_room_events
WHERE room_id = $1 AND origin_server_ts >= $2
AND ($3 = 0 OR origin_server_ts > $2 OR (origin_server_ts = $2 AND id > $3))
ORDER BY origin_server_ts ASC, COALESCE((substring(headered_event_json from '"depth"[[:space:]]*:[[:space:]]*([0-9]+)'))::bigint, 0) ASC, id ASC LIMIT $4`

const selectTimestampBackwardSQL = `SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility
FROM syncapi_output_room_events
WHERE room_id = $1 AND origin_server_ts <= $2
AND ($3 = 0 OR origin_server_ts < $2 OR (origin_server_ts = $2 AND id < $3))
ORDER BY origin_server_ts DESC, COALESCE((substring(headered_event_json from '"depth"[[:space:]]*:[[:space:]]*([0-9]+)'))::bigint, 0) DESC, id DESC LIMIT $4`

type outputRoomEventsStatements struct {
	db                                   *sql.DB
	selectTimestampForwardStmt           *sql.Stmt
	selectTimestampBackwardStmt          *sql.Stmt
	insertEventStmt                      *sql.Stmt
	selectEventsStmt                     *sql.Stmt
	selectRoomEventsAfterIDStmt          *sql.Stmt
	selectEventsWitFilterStmt            *sql.Stmt
	selectMaxEventIDStmt                 *sql.Stmt
	selectRecentEventsStmt               *sql.Stmt
	selectRecentEventsForSyncStmt        *sql.Stmt
	selectStateInRangeFilteredStmt       *sql.Stmt
	selectStateInRangeStmt               *sql.Stmt
	updateEventJSONStmt                  *sql.Stmt
	updateUnredactedEventJSONStmt        *sql.Stmt
	deleteEventsForRoomStmt              *sql.Stmt
	selectContextEventStmt               *sql.Stmt
	selectRoomsWithEventsSinceStmt       *sql.Stmt
	purgeEventsStmt                      *sql.Stmt
	deleteEventStmt                      *sql.Stmt
	selectSearchStmt                     *sql.Stmt
	selectMaxStreamPositionsForRoomsStmt *sql.Stmt
}

func NewPostgresEventsTable(ctx context.Context, db *sql.DB) (tables.Events, error) {
	s := &outputRoomEventsStatements{db: db}
	_, err := db.ExecContext(ctx, outputRoomEventsSchema)
	if err != nil {
		return nil, err
	}

	migrationName := "syncapi: rename dupe index (output_room_events)"

	var cName string
	err = db.QueryRowContext(ctx, "select constraint_name from information_schema.table_constraints where table_name = 'syncapi_output_room_events' AND constraint_name = 'syncapi_event_id_idx'").Scan(&cName)
	if errors.Is(err, sql.ErrNoRows) {
		// migration was already executed, as the index was renamed
		if err = sqlutil.InsertMigration(ctx, db, migrationName); err != nil {
			return nil, fmt.Errorf("unable to manually insert migration '%s': %w", migrationName, err)
		}
	} else if err != nil {
		return nil, err
	}

	m := sqlutil.NewMigrator(db)
	m.AddMigrations(
		sqlutil.Migration{
			Version: "syncapi: store output event timestamps separately",
			Up: func(ctx context.Context, tx *sql.Tx) error {
				return deltas.UpAddOutputRoomEventTimestamp(ctx, db, tx)
			},
		},
		sqlutil.Migration{
			Version: "syncapi: add history visibility column (output_room_events)",
			Up:      deltas.UpAddHistoryVisibilityColumnOutputRoomEvents,
		},
		sqlutil.Migration{
			Version: migrationName,
			Up:      deltas.UpRenameOutputRoomEventsIndex,
		},
		sqlutil.Migration{
			Version: "syncapi: restore event IDs of redacted output events",
			Up:      deltas.UpRestoreOutputRoomEventIDs,
		},
	)
	err = m.Up(ctx)
	if err != nil {
		return nil, err
	}

	return s, sqlutil.StatementList{
		{&s.selectTimestampForwardStmt, selectTimestampForwardSQL},
		{&s.selectTimestampBackwardStmt, selectTimestampBackwardSQL},
		{&s.insertEventStmt, insertEventSQL},
		{&s.selectEventsStmt, selectEventsSQL},
		{&s.selectRoomEventsAfterIDStmt, selectRoomEventsAfterIDSQL},
		{&s.selectEventsWitFilterStmt, selectEventsWithFilterSQL},
		{&s.selectMaxEventIDStmt, selectMaxEventIDSQL},
		{&s.selectRecentEventsStmt, selectRecentEventsSQL},
		{&s.selectRecentEventsForSyncStmt, selectRecentEventsForSyncSQL},
		{&s.selectStateInRangeFilteredStmt, selectStateInRangeFilteredSQL},
		{&s.selectStateInRangeStmt, selectStateInRangeSQL},
		{&s.updateEventJSONStmt, updateEventJSONSQL},
		{&s.updateUnredactedEventJSONStmt, updateUnredactedEventJSONSQL},
		{&s.deleteEventsForRoomStmt, deleteEventsForRoomSQL},
		{&s.selectContextEventStmt, selectContextEventSQL},
		{&s.selectRoomsWithEventsSinceStmt, selectRoomsWithEventsSinceSQL},
		{&s.purgeEventsStmt, purgeEventsSQL},
		{&s.deleteEventStmt, deleteEventSQL},
		{&s.selectSearchStmt, selectSearchSQL},
		{&s.selectMaxStreamPositionsForRoomsStmt, selectMaxStreamPositionsForRoomsSQL},
	}.Prepare(db)
}

func (s *outputRoomEventsStatements) UpdateEventJSON(ctx context.Context, txn *sql.Tx, eventID string, event *rstypes.HeaderedEvent) error {
	headeredJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}
	// A PDU's Redact method clears its event ID. Restore it in the stored
	// header so subsequent event lookups can still find the redacted event.
	headeredJSON, err = restoreEventID(headeredJSON, eventID)
	if err != nil {
		return err
	}
	updateEventJSONStmt := sqlutil.TxStmt(txn, s.updateEventJSONStmt)
	_, err = updateEventJSONStmt.ExecContext(ctx, headeredJSON, eventID, event.OriginServerTS())
	return err
}

// UpdateUnredactedEventJSON writes only if the stored JSON matches expectedJSON
// and the event is not redacted.
func (s *outputRoomEventsStatements) UpdateUnredactedEventJSON(ctx context.Context, txn *sql.Tx, eventID string, expectedJSON []byte, event *rstypes.HeaderedEvent) (bool, error) {
	headeredJSON, err := json.Marshal(event)
	if err != nil {
		return false, err
	}
	headeredJSON, err = restoreEventID(headeredJSON, eventID)
	if err != nil {
		return false, err
	}
	containsURL := eventContainsURL(event.Content())
	res, err := sqlutil.TxStmt(txn, s.updateUnredactedEventJSONStmt).ExecContext(ctx, headeredJSON, containsURL, event.OriginServerTS(), eventID, string(expectedJSON))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func eventContainsURL(content []byte) bool {
	var fields map[string]any
	if json.Unmarshal(content, &fields) != nil {
		return false
	}
	_, ok := fields["url"]
	return ok
}

func restoreEventID(eventJSON []byte, eventID string) ([]byte, error) {
	encodedID, err := json.Marshal(eventID)
	if err != nil {
		return nil, err
	}
	return bytes.Replace(eventJSON, []byte(`"_event_id":""`), append([]byte(`"_event_id":`), encodedID...), 1), nil
}

// selectStateInRange returns the state events between the two given PDU stream positions, exclusive of oldPos, inclusive of newPos.
// Results are bucketed based on the room ID. If the same state is overwritten multiple times between the
// two positions, only the most recent state is returned.
func (s *outputRoomEventsStatements) SelectStateInRange(
	ctx context.Context, txn *sql.Tx, r types.Range,
	stateFilter *synctypes.StateFilter, roomIDs []string,
) (map[string]map[string]bool, map[string]types.StreamEvent, error) {
	var rows *sql.Rows
	var err error
	if stateFilter != nil {
		stmt := sqlutil.TxStmt(txn, s.selectStateInRangeFilteredStmt)
		senders, notSenders := getSendersStateFilterFilter(stateFilter)
		rows, err = stmt.QueryContext(
			ctx, r.Low(), r.High(), roomIDs,
			senders,
			notSenders,
			filterConvertTypeWildcardToSQL(stateFilter.Types),
			filterConvertTypeWildcardToSQL(stateFilter.NotTypes),
			stateFilter.ContainsURL,
		)
	} else {
		stmt := sqlutil.TxStmt(txn, s.selectStateInRangeStmt)
		rows, err = stmt.QueryContext(
			ctx, r.Low(), r.High(), roomIDs,
		)
	}

	if err != nil {
		return nil, nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectStateInRange: rows.close() failed")
	// Fetch all the state change events for all rooms between the two positions then loop each event and:
	//  - Keep a cache of the event by ID (99% of state change events are for the event itself)
	//  - For each room ID, build up an array of event IDs which represents cumulative adds/removes
	// For each room, map cumulative event IDs to events and return. This may need to a batch SELECT based on event ID
	// if they aren't in the event ID cache. We don't handle state deletion yet.
	eventIDToEvent := make(map[string]types.StreamEvent)

	// RoomID => A set (map[string]bool) of state event IDs which are between the two positions
	stateNeeded := make(map[string]map[string]bool)

	for rows.Next() {
		var (
			eventID           string
			streamPos         types.StreamPosition
			eventBytes        []byte
			excludeFromSync   bool
			addIDs            sqlutil.StringArray
			delIDs            sqlutil.StringArray
			historyVisibility gomatrixserverlib.HistoryVisibility
		)
		if err := rows.Scan(&eventID, &streamPos, &eventBytes, &excludeFromSync, &addIDs, &delIDs, &historyVisibility); err != nil {
			return nil, nil, err
		}

		// TODO: Handle redacted events
		var ev rstypes.HeaderedEvent
		if err := json.Unmarshal(eventBytes, &ev); err != nil {
			return nil, nil, err
		}
		needSet := stateNeeded[ev.RoomID().String()]
		if needSet == nil { // make set if required
			needSet = make(map[string]bool)
		}
		for _, id := range delIDs {
			needSet[id] = false
		}
		for _, id := range addIDs {
			needSet[id] = true
		}
		stateNeeded[ev.RoomID().String()] = needSet
		ev.Visibility = historyVisibility

		eventIDToEvent[eventID] = types.StreamEvent{
			HeaderedEvent:   &ev,
			StreamPosition:  streamPos,
			ExcludeFromSync: excludeFromSync,
		}
	}

	return stateNeeded, eventIDToEvent, rows.Err()
}

// MaxID returns the ID of the last inserted event in this table. 'txn' is optional. If it is not supplied,
// then this function should only ever be used at startup, as it will race with inserting events if it is
// done afterwards. If there are no inserted events, 0 is returned.
func (s *outputRoomEventsStatements) SelectMaxEventID(
	ctx context.Context, txn *sql.Tx,
) (id int64, err error) {
	var nullableID sql.NullInt64
	stmt := sqlutil.TxStmt(txn, s.selectMaxEventIDStmt)
	err = stmt.QueryRowContext(ctx).Scan(&nullableID)
	if nullableID.Valid {
		id = nullableID.Int64
	}
	return
}

func (s *outputRoomEventsStatements) HasStateDelta(ctx context.Context, eventID string) (bool, error) {
	return s.HasStateDeltaTx(ctx, nil, eventID)
}

func (s *outputRoomEventsStatements) HasStateDeltaTx(ctx context.Context, txn *sql.Tx, eventID string) (bool, error) {
	var applied bool
	query := "SELECT EXISTS (SELECT 1 FROM syncapi_output_room_events WHERE event_id = $1 AND " + hasStateDeltaSQL + ")"
	var err error
	if txn != nil {
		err = txn.QueryRowContext(ctx, query, eventID).Scan(&applied)
	} else {
		err = s.db.QueryRowContext(ctx, query, eventID).Scan(&applied)
	}
	return applied, err
}

// InsertEvent inserts an event into output_room_events and returns its stream
// position. When the event already exists without an applied state delta, a
// write carrying state replaces that delta and moves the event to a new stream
// position. Written reports whether the row was inserted or moved; false means
// the existing row already had its state delta applied.
func (s *outputRoomEventsStatements) InsertEvent(
	ctx context.Context, txn *sql.Tx,
	event *rstypes.HeaderedEvent, addState, removeState []string,
	transactionID *api.TransactionID, excludeFromSync bool, historyVisibility gomatrixserverlib.HistoryVisibility,
) (streamPos types.StreamPosition, written bool, err error) {
	var txnID *string
	var sessionID *int64
	if transactionID != nil {
		sessionID = &transactionID.SessionID
		txnID = &transactionID.TransactionID
	}

	// Parse content as JSON and search for an "url" key
	containsURL := false
	var content map[string]any
	if json.Unmarshal(event.Content(), &content) == nil {
		// Set containsURL to true if url is present
		_, containsURL = content["url"]
	}

	var headeredJSON []byte
	headeredJSON, err = json.Marshal(event)
	if err != nil {
		return
	}

	stmt := sqlutil.TxStmt(txn, s.insertEventStmt)
	if len(addState) == 0 && len(removeState) == 0 && removeState != nil {
		addState, removeState = nil, nil
	}
	err = stmt.QueryRowContext(
		ctx,
		event.RoomID().String(),
		event.EventID(),
		headeredJSON,
		event.Type(),
		event.UserID.String(),
		containsURL,
		addState,
		removeState,
		sessionID,
		txnID,
		excludeFromSync,
		historyVisibility,
		event.OriginServerTS(),
	).Scan(&streamPos)
	if err == nil {
		return streamPos, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}
	// The conflict did not add any state. Return the original position.
	const query = "SELECT id FROM syncapi_output_room_events WHERE event_id = $1"
	if txn != nil {
		err = txn.QueryRowContext(ctx, query, event.EventID()).Scan(&streamPos)
	} else {
		err = s.db.QueryRowContext(ctx, query, event.EventID()).Scan(&streamPos)
	}
	if err != nil {
		return 0, false, err
	}
	return streamPos, false, nil
}

// selectRecentEvents returns the most recent events in the given room, up to a maximum of 'limit'.
// If onlySyncEvents has a value of true, only returns the events that aren't marked as to exclude
// from sync.
func (s *outputRoomEventsStatements) SelectRecentEvents(
	ctx context.Context, txn *sql.Tx,
	roomIDs []string, ra types.Range, eventFilter *synctypes.RoomEventFilter,
	chronologicalOrder bool, onlySyncEvents bool,
) (map[string]types.RecentEvents, error) {
	var stmt *sql.Stmt
	if onlySyncEvents {
		stmt = sqlutil.TxStmt(txn, s.selectRecentEventsForSyncStmt)
	} else {
		stmt = sqlutil.TxStmt(txn, s.selectRecentEventsStmt)
	}
	senders, notSenders := getSendersRoomEventFilter(eventFilter)

	rows, err := stmt.QueryContext(
		ctx, roomIDs, ra.Low(), ra.High(),
		senders,
		notSenders,
		filterConvertTypeWildcardToSQL(eventFilter.Types),
		filterConvertTypeWildcardToSQL(eventFilter.NotTypes),
		eventFilter.Limit+1,
	)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectRecentEvents: rows.close() failed")

	result := make(map[string]types.RecentEvents)

	for rows.Next() {
		var (
			roomID            string
			eventID           string
			streamPos         types.StreamPosition
			eventBytes        []byte
			excludeFromSync   bool
			sessionID         *int64
			txnID             *string
			transactionID     *api.TransactionID
			historyVisibility gomatrixserverlib.HistoryVisibility
		)
		if err := rows.Scan(&roomID, &eventID, &streamPos, &eventBytes, &sessionID, &excludeFromSync, &txnID, &historyVisibility); err != nil {
			return nil, err
		}
		// TODO: Handle redacted events
		var ev rstypes.HeaderedEvent
		if err := json.Unmarshal(eventBytes, &ev); err != nil {
			return nil, err
		}

		if sessionID != nil && txnID != nil {
			transactionID = &api.TransactionID{
				SessionID:     *sessionID,
				TransactionID: *txnID,
			}
		}

		r := result[roomID]

		ev.Visibility = historyVisibility
		r.Events = append(r.Events, types.StreamEvent{
			HeaderedEvent:   &ev,
			StreamPosition:  streamPos,
			TransactionID:   transactionID,
			ExcludeFromSync: excludeFromSync,
		})

		result[roomID] = r
	}

	if chronologicalOrder {
		for roomID, evs := range result {
			// The events need to be returned from oldest to latest, which isn't
			// necessary the way the SQL query returns them, so a sort is necessary to
			// ensure the events are in the right order in the slice.
			sort.SliceStable(evs.Events, func(i int, j int) bool {
				return evs.Events[i].StreamPosition < evs.Events[j].StreamPosition
			})

			if len(evs.Events) > eventFilter.Limit {
				evs.Limited = true
				evs.Events = evs.Events[1:]
			}

			result[roomID] = evs
		}
	} else {
		for roomID, evs := range result {
			if len(evs.Events) > eventFilter.Limit {
				evs.Limited = true
				evs.Events = evs.Events[:len(evs.Events)-1]
			}

			result[roomID] = evs
		}
	}
	return result, rows.Err()
}

// SelectRoomsWithEventsSince returns a list of room IDs that have events with stream_position > since
// This is used for incremental sync to filter rooms that haven't changed.
func (s *outputRoomEventsStatements) SelectRoomsWithEventsSince(
	ctx context.Context, txn *sql.Tx,
	roomIDs []string, since types.StreamPosition,
) ([]string, error) {
	stmt := sqlutil.TxStmt(txn, s.selectRoomsWithEventsSinceStmt)
	rows, err := stmt.QueryContext(ctx, roomIDs, since)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectRoomsWithEventsSince: rows.close() failed")

	var result []string
	for rows.Next() {
		var roomID string
		if err := rows.Scan(&roomID); err != nil {
			return nil, err
		}
		result = append(result, roomID)
	}
	return result, rows.Err()
}

// selectEvents returns the events for the given event IDs. If an event is
// missing from the database, it will be omitted.
func (s *outputRoomEventsStatements) SelectEvents(
	ctx context.Context, txn *sql.Tx, eventIDs []string, filter *synctypes.RoomEventFilter, preserveOrder bool,
) ([]types.StreamEvent, error) {
	var (
		stmt *sql.Stmt
		rows *sql.Rows
		err  error
	)
	if filter == nil {
		stmt = sqlutil.TxStmt(txn, s.selectEventsStmt)
		rows, err = stmt.QueryContext(ctx, eventIDs)
	} else {
		senders, notSenders := getSendersRoomEventFilter(filter)
		stmt = sqlutil.TxStmt(txn, s.selectEventsWitFilterStmt)
		rows, err = stmt.QueryContext(ctx,
			eventIDs,
			senders,
			notSenders,
			filterConvertTypeWildcardToSQL(filter.Types),
			filterConvertTypeWildcardToSQL(filter.NotTypes),
			filter.ContainsURL,
			filter.Limit,
		)
	}
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectEvents: rows.close() failed")
	streamEvents, err := rowsToStreamEvents(rows)
	if err != nil {
		return nil, err
	}
	if preserveOrder {
		eventMap := make(map[string]types.StreamEvent)
		for _, ev := range streamEvents {
			eventMap[ev.EventID()] = ev
		}
		var returnEvents []types.StreamEvent
		for _, eventID := range eventIDs {
			ev, ok := eventMap[eventID]
			if ok {
				returnEvents = append(returnEvents, ev)
			}
		}
		return returnEvents, nil
	}
	return streamEvents, nil
}

func (s *outputRoomEventsStatements) SelectRoomEventsAfterID(
	ctx context.Context, txn *sql.Tx, roomID string, afterID types.StreamPosition, limit int,
) ([]types.StreamEvent, error) {
	rows, err := sqlutil.TxStmt(txn, s.selectRoomEventsAfterIDStmt).QueryContext(ctx, roomID, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectRoomEventsAfterID: rows.close() failed")
	return rowsToStreamEvents(rows)
}

func (s *outputRoomEventsStatements) DeleteEventsForRoom(
	ctx context.Context, txn *sql.Tx, roomID string,
) (err error) {
	deleteEventsForRoomStmt := sqlutil.TxStmt(txn, s.deleteEventsForRoomStmt)
	_, err = deleteEventsForRoomStmt.ExecContext(ctx, roomID)
	return err
}

func (s *outputRoomEventsStatements) SelectContextEvent(ctx context.Context, txn *sql.Tx, roomID, eventID string) (id int, evt rstypes.HeaderedEvent, err error) {
	selectStmt := sqlutil.TxStmt(txn, s.selectContextEventStmt)
	row := selectStmt.QueryRowContext(ctx, roomID, eventID)

	var eventAsString string
	var historyVisibility gomatrixserverlib.HistoryVisibility
	if err = row.Scan(&id, &eventAsString, &historyVisibility); err != nil {
		return 0, evt, err
	}

	if err = json.Unmarshal([]byte(eventAsString), &evt); err != nil {
		return 0, evt, err
	}
	evt.Visibility = historyVisibility
	return id, evt, nil
}

func (s *outputRoomEventsStatements) SelectContextBeforeEvent(
	ctx context.Context, txn *sql.Tx, id int, roomID string, filter *synctypes.RoomEventFilter,
) (evts []*rstypes.HeaderedEvent, err error) {
	senders, notSenders := getSendersRoomEventFilter(filter)
	var queryer interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	} = s.db
	if txn != nil {
		queryer = txn
	}
	rows, err := queryer.QueryContext(ctx, selectContextBeforeEventSQL,
		roomID, id, filter.Limit,
		senders,
		notSenders,
		filterConvertTypeWildcardToSQL(filter.Types),
		filterConvertTypeWildcardToSQL(filter.NotTypes),
	)
	if err != nil {
		return
	}
	defer internal.CloseAndLogIfError(ctx, rows, "rows.close() failed")

	for rows.Next() {
		var (
			eventBytes        []byte
			evt               *rstypes.HeaderedEvent
			historyVisibility gomatrixserverlib.HistoryVisibility
		)
		if err = rows.Scan(&eventBytes, &historyVisibility); err != nil {
			return evts, err
		}
		if err = json.Unmarshal(eventBytes, &evt); err != nil {
			return evts, err
		}
		evt.Visibility = historyVisibility
		evts = append(evts, evt)
	}

	return evts, rows.Err()
}

func (s *outputRoomEventsStatements) SelectContextAfterEvent(
	ctx context.Context, txn *sql.Tx, id int, roomID string, filter *synctypes.RoomEventFilter,
) (lastID int, evts []*rstypes.HeaderedEvent, err error) {
	senders, notSenders := getSendersRoomEventFilter(filter)
	var queryer interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	} = s.db
	if txn != nil {
		queryer = txn
	}
	rows, err := queryer.QueryContext(ctx, selectContextAfterEventSQL,
		roomID, id, filter.Limit,
		senders,
		notSenders,
		filterConvertTypeWildcardToSQL(filter.Types),
		filterConvertTypeWildcardToSQL(filter.NotTypes),
	)
	if err != nil {
		return
	}
	defer internal.CloseAndLogIfError(ctx, rows, "rows.close() failed")

	for rows.Next() {
		var (
			eventBytes        []byte
			evt               *rstypes.HeaderedEvent
			historyVisibility gomatrixserverlib.HistoryVisibility
		)
		if err = rows.Scan(&lastID, &eventBytes, &historyVisibility); err != nil {
			return 0, evts, err
		}
		if err = json.Unmarshal(eventBytes, &evt); err != nil {
			return 0, evts, err
		}
		evt.Visibility = historyVisibility
		evts = append(evts, evt)
	}

	return lastID, evts, rows.Err()
}

func rowsToStreamEvents(rows *sql.Rows) ([]types.StreamEvent, error) {
	var result []types.StreamEvent
	for rows.Next() {
		var (
			eventID           string
			streamPos         types.StreamPosition
			eventBytes        []byte
			excludeFromSync   bool
			sessionID         *int64
			txnID             *string
			transactionID     *api.TransactionID
			historyVisibility gomatrixserverlib.HistoryVisibility
		)
		if err := rows.Scan(&eventID, &streamPos, &eventBytes, &sessionID, &excludeFromSync, &txnID, &historyVisibility); err != nil {
			return nil, err
		}
		// TODO: Handle redacted events
		var ev rstypes.HeaderedEvent
		if err := json.Unmarshal(eventBytes, &ev); err != nil {
			return nil, err
		}

		if sessionID != nil && txnID != nil {
			transactionID = &api.TransactionID{
				SessionID:     *sessionID,
				TransactionID: *txnID,
			}
		}
		ev.Visibility = historyVisibility
		result = append(result, types.StreamEvent{
			HeaderedEvent:   &ev,
			StreamPosition:  streamPos,
			TransactionID:   transactionID,
			ExcludeFromSync: excludeFromSync,
		})
	}
	return result, rows.Err()
}

func (s *outputRoomEventsStatements) PurgeEvents(
	ctx context.Context, txn *sql.Tx, roomID string,
) error {
	purgeEventsStmt := sqlutil.TxStmt(txn, s.purgeEventsStmt)
	_, err := purgeEventsStmt.ExecContext(ctx, roomID)
	return err
}

func (s *outputRoomEventsStatements) DeleteEvent(
	ctx context.Context, txn *sql.Tx, eventID string,
) error {
	deleteEventStmt := sqlutil.TxStmt(txn, s.deleteEventStmt)
	_, err := deleteEventStmt.ExecContext(ctx, eventID)
	return err
}

func (s *outputRoomEventsStatements) ReIndex(ctx context.Context, txn *sql.Tx, limit, afterID int64, types []string) (map[int64]rstypes.HeaderedEvent, error) {
	selectSearchStmt := sqlutil.TxStmt(txn, s.selectSearchStmt)
	rows, err := selectSearchStmt.QueryContext(ctx, afterID, types, limit)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "rows.close() failed")

	var eventID string
	var id int64
	result := make(map[int64]rstypes.HeaderedEvent)
	for rows.Next() {
		var ev rstypes.HeaderedEvent
		var eventBytes []byte
		if err = rows.Scan(&id, &eventID, &eventBytes); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(eventBytes, &ev); err != nil {
			return nil, err
		}
		result[id] = ev
	}
	return result, rows.Err()
}

// BumpEventTypes defines the event types that count as "activity" for bump_stamp calculation
// Per MSC4186/Synapse, only these events should bump a room to the top of the list.
var BumpEventTypes = []string{
	"m.room.create",
	"m.room.message",
	"m.room.encrypted",
	"m.sticker",
	"m.call.invite",
	"m.poll.start",
	"m.beacon_info",
}

// SelectMaxStreamPositionsForRooms returns the maximum stream position (latest "bump" event) for each room.
// This is used by sliding sync to sort rooms by activity (bump_stamp).
// Only events of certain types (messages, encrypted, stickers, etc.) count as "bump" events.
func (s *outputRoomEventsStatements) SelectMaxStreamPositionsForRooms(
	ctx context.Context, txn *sql.Tx, roomIDs []string,
) (map[string]types.StreamPosition, error) {
	if len(roomIDs) == 0 {
		return make(map[string]types.StreamPosition), nil
	}

	stmt := sqlutil.TxStmt(txn, s.selectMaxStreamPositionsForRoomsStmt)
	rows, err := stmt.QueryContext(ctx, roomIDs, BumpEventTypes)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectMaxStreamPositionsForRooms: rows.close() failed")

	result := make(map[string]types.StreamPosition)
	for rows.Next() {
		var roomID string
		var maxPos types.StreamPosition
		if err := rows.Scan(&roomID, &maxPos); err != nil {
			return nil, err
		}
		result[roomID] = maxPos
	}
	return result, rows.Err()
}

// SelectEventsByTimestamp returns a bounded batch ordered by timestamp and stream ID.
// A zero afterID includes exact timestamp matches; otherwise the cursor is exclusive.
// Backfilled events are eligible even when excluded from incremental sync.
func (s *outputRoomEventsStatements) SelectEventsByTimestamp(ctx context.Context, txn *sql.Tx, roomID string, timestamp int64, afterID types.StreamPosition, backwards bool, limit int) ([]types.StreamEvent, error) {
	stmt := s.selectTimestampForwardStmt
	if backwards {
		stmt = s.selectTimestampBackwardStmt
	}
	rows, err := sqlutil.TxStmt(txn, stmt).QueryContext(ctx, roomID, timestamp, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "SelectEventsByTimestamp: close rows")
	return rowsToStreamEvents(rows)
}
