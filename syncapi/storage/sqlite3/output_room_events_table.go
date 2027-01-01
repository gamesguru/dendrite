// Copyright 2024 New Vector Ltd.
// Copyright 2019, 2020 The Matrix.org Foundation C.I.C.
// Copyright 2017, 2018 New Vector Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sqlite3

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/gamesguru/gomatrixserverlib"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/storage/sqlite3/deltas"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

const outputRoomEventsSchema = `
-- Stores output room events received from the roomserver.
CREATE TABLE IF NOT EXISTS syncapi_output_room_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  room_id TEXT NOT NULL,
  headered_event_json TEXT NOT NULL,
  type TEXT NOT NULL,
  sender TEXT NOT NULL,
  contains_url BOOL NOT NULL,
  add_state_ids TEXT, -- JSON encoded string array
  remove_state_ids TEXT, -- JSON encoded string array
  session_id BIGINT,
  transaction_id TEXT,
  exclude_from_sync BOOL NOT NULL DEFAULT FALSE,
  history_visibility SMALLINT NOT NULL DEFAULT 2 -- The history visibility before this event (1 - world_readable; 2 - shared; 3 - invited; 4 - joined)
);

CREATE INDEX IF NOT EXISTS syncapi_output_room_events_timestamp_idx ON syncapi_output_room_events (room_id, (CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT)), id);

CREATE INDEX IF NOT EXISTS syncapi_output_room_events_type_idx ON syncapi_output_room_events (type);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_sender_idx ON syncapi_output_room_events (sender);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_room_id_idx ON syncapi_output_room_events (room_id);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_exclude_from_sync_idx ON syncapi_output_room_events (exclude_from_sync);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_room_exclude_idx ON syncapi_output_room_events (room_id, exclude_from_sync);
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_add_state_ids_idx ON syncapi_output_room_events ((add_state_ids IS NOT NULL));
CREATE INDEX IF NOT EXISTS syncapi_output_room_events_remove_state_ids_idx ON syncapi_output_room_events ((remove_state_ids IS NOT NULL));
`

// Older backfills stored two empty strings. A rewrite with no changes stores
// an empty JSON array, which is non-empty text, while absent lists are now
// stored as NULL. Rewrites written before that marker existed also used two
// empty strings, but live ones were state events and state downloads use the
// local download event type. Do not mistake an old backfill or an ordinary
// live event for an applied rewrite.
const hasStateDeltaSQL = "(COALESCE(add_state_ids, '') != '' OR COALESCE(remove_state_ids, '') != '' " +
	"OR (add_state_ids = '' AND remove_state_ids = '' " +
	"AND (exclude_from_sync = FALSE OR type = 'org.matrix.zendrite.state_download') " +
	"AND (type = 'org.matrix.zendrite.state_download' OR json_type(headered_event_json, '$.state_key') IS NOT NULL)))"

// The exclusion marker is decided by the first write of an event and is kept
// on conflict. A backfill write replaying an event that is already live must
// not hide it from sync, and a later write of a backfilled event (for example
// when a gap is filled with /get_missing_events) must not clear the marker:
// the marker is also what keeps backfilled history reachable from the stream
// token used as /messages prev_batch.
const insertEventSQL = "" +
	"INSERT INTO syncapi_output_room_events (" +
	"id, room_id, event_id, headered_event_json, type, sender, contains_url, add_state_ids, remove_state_ids, session_id, transaction_id, exclude_from_sync, history_visibility" +
	") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) " +
	"ON CONFLICT (event_id) DO UPDATE SET id = excluded.id, add_state_ids = excluded.add_state_ids, remove_state_ids = excluded.remove_state_ids " +
	"WHERE NOT COALESCE(" + hasStateDeltaSQL + ", FALSE) " +
	"AND (excluded.add_state_ids IS NOT NULL OR excluded.remove_state_ids IS NOT NULL)"

const selectEventsSQL = "" +
	"SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility FROM syncapi_output_room_events WHERE event_id IN ($1)"

const selectRecentEventsSQL = "" +
	"SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility FROM syncapi_output_room_events" +
	" WHERE room_id = $1 AND id > $2 AND id <= $3"

// WHEN, ORDER BY and LIMIT are appended by prepareWithFilters.

const selectRecentEventsForSyncSQL = "" +
	"SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility FROM syncapi_output_room_events" +
	" WHERE room_id = $1 AND id > $2 AND id <= $3 AND exclude_from_sync = FALSE"

// WHEN, ORDER BY and LIMIT are appended by prepareWithFilters.

const selectMaxEventIDSQL = "" +
	"SELECT MAX(id) FROM syncapi_output_room_events"

const updateEventJSONSQL = "" +
	"UPDATE syncapi_output_room_events SET headered_event_json=$1 WHERE event_id=$2"

// The redacted_because guard makes the write conditional on the stored event
// not being redacted; the check and the write are one statement. Read the same
// JSON path as IsRedacted so that a redacted_because key in the event content
// does not count as a redaction.
const updateUnredactedEventJSONSQL = "" +
	"UPDATE syncapi_output_room_events SET headered_event_json=$1, contains_url=$2 WHERE event_id=$3" +
	" AND json(headered_event_json) = json($4)" +
	" AND json_type(headered_event_json, '$.unsigned.redacted_because') IS NULL"

const selectStateInRangeSQL = "" +
	"SELECT event_id, id, headered_event_json, exclude_from_sync, add_state_ids, remove_state_ids, history_visibility" +
	" FROM syncapi_output_room_events" +
	" WHERE (id > $1 AND id <= $2)" +
	" AND room_id IN ($3)" +
	" AND ((add_state_ids IS NOT NULL AND add_state_ids != '') OR (remove_state_ids IS NOT NULL AND remove_state_ids != ''))"

// WHEN, ORDER BY and LIMIT are appended by prepareWithFilters.

const deleteEventsForRoomSQL = "" +
	"DELETE FROM syncapi_output_room_events WHERE room_id = $1"

const selectContextEventSQL = "" +
	"SELECT id, headered_event_json, history_visibility FROM syncapi_output_room_events WHERE room_id = $1 AND event_id = $2"

// /context neighbors follow the room's topology rather than the local stream
// position: backfilled events can be inserted after events that follow them in
// the room. USING merges event_id and room_id so the filters and ordering
// appended by prepareWithFilters stay unambiguous. Events excluded from sync
// are still part of the room history for /context and must not be filtered out.
const selectContextBeforeEventSQL = "" +
	"SELECT headered_event_json, history_visibility FROM syncapi_output_room_events JOIN syncapi_output_room_events_topology USING (event_id, room_id) WHERE room_id = $1 AND (topological_position, stream_position) < (SELECT topological_position, stream_position FROM syncapi_output_room_events_topology WHERE room_id = $1 AND stream_position = $2)"

// WHEN, ORDER BY and LIMIT are appended by prepareWithFilters.

const selectContextAfterEventSQL = "" +
	"SELECT id, headered_event_json, history_visibility FROM syncapi_output_room_events JOIN syncapi_output_room_events_topology USING (event_id, room_id) WHERE room_id = $1 AND (topological_position, stream_position) > (SELECT topological_position, stream_position FROM syncapi_output_room_events_topology WHERE room_id = $1 AND stream_position = $2)"

// WHEN, ORDER BY and LIMIT are appended by prepareWithFilters.

const selectSearchSQL = "SELECT id, event_id, headered_event_json FROM syncapi_output_room_events WHERE id > $1 AND type IN ($2)"

const purgeEventsSQL = "" +
	"DELETE FROM syncapi_output_room_events WHERE room_id = $1"

const deleteEventSQL = "" +
	"DELETE FROM syncapi_output_room_events WHERE event_id = $1"

const selectRoomEventsAfterIDSQL = `SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility
FROM syncapi_output_room_events WHERE room_id = $1 AND id > $2 ORDER BY id ASC LIMIT $3`

const selectTimestampForwardSQL = `SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility
FROM syncapi_output_room_events
WHERE room_id = $1 AND CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) >= $2
AND ($3 = 0 OR CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) > $2 OR (CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) = $2 AND id > $3))
ORDER BY CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) ASC,
         CAST(json_extract(headered_event_json, '$.depth') AS BIGINT) ASC, id ASC LIMIT $4`

const selectTimestampBackwardSQL = `SELECT event_id, id, headered_event_json, session_id, exclude_from_sync, transaction_id, history_visibility
FROM syncapi_output_room_events
WHERE room_id = $1 AND CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) <= $2
AND ($3 = 0 OR CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) < $2 OR (CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) = $2 AND id < $3))
ORDER BY CAST(json_extract(headered_event_json, '$.origin_server_ts') AS BIGINT) DESC,
         CAST(json_extract(headered_event_json, '$.depth') AS BIGINT) DESC, id DESC LIMIT $4`

type outputRoomEventsStatements struct {
	selectTimestampForwardStmt    *sql.Stmt
	selectRoomEventsAfterIDStmt   *sql.Stmt
	selectTimestampBackwardStmt   *sql.Stmt
	db                            *sql.DB
	streamIDStatements            *StreamIDStatements
	insertEventStmt               *sql.Stmt
	selectMaxEventIDStmt          *sql.Stmt
	updateEventJSONStmt           *sql.Stmt
	updateUnredactedEventJSONStmt *sql.Stmt
	deleteEventsForRoomStmt       *sql.Stmt
	selectContextEventStmt        *sql.Stmt
	purgeEventsStmt               *sql.Stmt
	deleteEventStmt               *sql.Stmt
	// selectSearchStmt             *sql.Stmt - prepared at runtime
}

func NewSqliteEventsTable(ctx context.Context, db *sql.DB, streamID *StreamIDStatements) (tables.Events, error) {
	s := &outputRoomEventsStatements{
		db:                 db,
		streamIDStatements: streamID,
	}
	_, err := db.ExecContext(ctx, outputRoomEventsSchema)
	if err != nil {
		return nil, err
	}

	m := sqlutil.NewMigrator(db)
	m.AddMigrations(
		sqlutil.Migration{
			Version: "syncapi: add history visibility column (output_room_events)",
			Up:      deltas.UpAddHistoryVisibilityColumnOutputRoomEvents,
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
		{&s.selectRoomEventsAfterIDStmt, selectRoomEventsAfterIDSQL},
		{&s.selectTimestampBackwardStmt, selectTimestampBackwardSQL},
		{&s.insertEventStmt, insertEventSQL},
		{&s.selectMaxEventIDStmt, selectMaxEventIDSQL},
		{&s.updateEventJSONStmt, updateEventJSONSQL},
		{&s.updateUnredactedEventJSONStmt, updateUnredactedEventJSONSQL},
		{&s.deleteEventsForRoomStmt, deleteEventsForRoomSQL},
		{&s.selectContextEventStmt, selectContextEventSQL},
		{&s.purgeEventsStmt, purgeEventsSQL},
		{&s.deleteEventStmt, deleteEventSQL},
		// {&s.selectSearchStmt, selectSearchSQL}, - prepared at runtime
	}.Prepare(db)
}

func (s *outputRoomEventsStatements) UpdateEventJSON(ctx context.Context, txn *sql.Tx, eventID string, event *rstypes.HeaderedEvent) error {
	headeredJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}
	headeredJSON, err = restoreEventID(headeredJSON, eventID)
	if err != nil {
		return err
	}
	updateEventJSONStmt := sqlutil.TxStmt(txn, s.updateEventJSONStmt)
	_, err = updateEventJSONStmt.ExecContext(ctx, headeredJSON, eventID)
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
	res, err := sqlutil.TxStmt(txn, s.updateUnredactedEventJSONStmt).ExecContext(ctx, headeredJSON, containsURL, eventID, string(expectedJSON))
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
	stmtSQL := strings.Replace(selectStateInRangeSQL, "($3)", sqlutil.QueryVariadicOffset(len(roomIDs), 2), 1) //nolint:mnd
	inputParams := []any{
		r.Low(), r.High(),
	}
	for _, roomID := range roomIDs {
		inputParams = append(inputParams, roomID)
	}
	var (
		stmt   *sql.Stmt
		params []any
		err    error
	)
	if stateFilter != nil {
		stmt, params, err = prepareWithFilters(
			s.db, txn, stmtSQL, inputParams,
			stateFilter.Senders, stateFilter.NotSenders,
			stateFilter.Types, stateFilter.NotTypes,
			nil, stateFilter.ContainsURL, 0, FilterOrderAsc,
		)
	} else {
		stmt, params, err = prepareWithFilters(
			s.db, txn, stmtSQL, inputParams,
			nil, nil,
			nil, nil,
			nil, nil, int(r.High()-r.Low()), FilterOrderAsc,
		)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("s.prepareWithFilters: %w", err)
	}
	defer internal.CloseAndLogIfError(ctx, stmt, "selectStateInRange: stmt.close() failed")

	rows, err := stmt.QueryContext(ctx, params...)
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
			addIDsJSON        sql.NullString
			delIDsJSON        sql.NullString
			historyVisibility gomatrixserverlib.HistoryVisibility
		)
		if err := rows.Scan(&eventID, &streamPos, &eventBytes, &excludeFromSync, &addIDsJSON, &delIDsJSON, &historyVisibility); err != nil {
			return nil, nil, err
		}

		addIDs, delIDs, err := unmarshalStateIDs(addIDsJSON.String, delIDsJSON.String)
		if err != nil {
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
	// Do not close a statement returned by TxStmt: it may be the shared
	// prepared statement, which must remain available to later calls.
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
) (types.StreamPosition, bool, error) {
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
	headeredJSON, err := json.Marshal(event)
	if err != nil {
		return 0, false, err
	}

	var addStateJSON, removeStateJSON []byte
	if len(addState) > 0 || (addState != nil && removeState == nil) {
		addStateJSON, err = json.Marshal(addState)
	}
	if err != nil {
		return 0, false, fmt.Errorf("json.Marshal(addState): %w", err)
	}
	if len(removeState) > 0 {
		removeStateJSON, err = json.Marshal(removeState)
	}
	if err != nil {
		return 0, false, fmt.Errorf("json.Marshal(removeState): %w", err)
	}
	var addStateValue, removeStateValue any
	if len(addStateJSON) > 0 {
		addStateValue = string(addStateJSON)
	}
	if len(removeStateJSON) > 0 {
		removeStateValue = string(removeStateJSON)
	}

	streamPos, err := s.streamIDStatements.nextPDUID(ctx, txn)
	if err != nil {
		return 0, false, err
	}
	insertStmt := sqlutil.TxStmt(txn, s.insertEventStmt)
	result, err := insertStmt.ExecContext(
		ctx,
		streamPos,
		event.RoomID().String(),
		event.EventID(),
		headeredJSON,
		event.Type(),
		event.UserID.String(),
		containsURL,
		addStateValue,
		removeStateValue,
		sessionID,
		txnID,
		excludeFromSync,
		historyVisibility,
	)
	if err != nil {
		return 0, false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if affected != 0 {
		return streamPos, true, nil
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

func (s *outputRoomEventsStatements) SelectRecentEvents(
	ctx context.Context, txn *sql.Tx,
	roomIDs []string, r types.Range, eventFilter *synctypes.RoomEventFilter,
	chronologicalOrder bool, onlySyncEvents bool,
) (map[string]types.RecentEvents, error) {
	var query string
	if onlySyncEvents {
		query = selectRecentEventsForSyncSQL
	} else {
		query = selectRecentEventsSQL
	}

	result := make(map[string]types.RecentEvents, len(roomIDs))
	for _, roomID := range roomIDs {
		stmt, params, err := prepareWithFilters(
			s.db, txn, query,
			[]any{
				roomID, r.Low(), r.High(),
			},
			eventFilter.Senders, eventFilter.NotSenders,
			eventFilter.Types, eventFilter.NotTypes,
			nil, eventFilter.ContainsURL, eventFilter.Limit+1, FilterOrderDesc,
		)
		if err != nil {
			return nil, fmt.Errorf("s.prepareWithFilters: %w", err)
		}
		defer internal.CloseAndLogIfError(ctx, stmt, "selectRecentEvents: stmt.close() failed")

		rows, err := stmt.QueryContext(ctx, params...)
		if err != nil {
			return nil, err
		}
		defer internal.CloseAndLogIfError(ctx, rows, "selectRecentEvents: rows.close() failed")
		events, err := rowsToStreamEvents(rows)
		if err != nil {
			return nil, err
		}
		if chronologicalOrder {
			// The events need to be returned from oldest to latest, which isn't
			// necessary the way the SQL query returns them, so a sort is necessary to
			// ensure the events are in the right order in the slice.
			sort.SliceStable(events, func(i int, j int) bool {
				return events[i].StreamPosition < events[j].StreamPosition
			})
		}
		res := types.RecentEvents{}
		// we queried for 1 more than the limit, so if we returned one more mark limited=true
		if len(events) > eventFilter.Limit {
			res.Limited = true
			// re-slice the extra (oldest) event out: in chronological order this is the first entry, else the last.
			if chronologicalOrder {
				events = events[1:]
			} else {
				events = events[:len(events)-1]
			}
		}
		res.Events = events
		result[roomID] = res
	}

	return result, nil
}

// SelectEvents binds at most selectEventsChunkSize event IDs per query.
// SQLite refuses a statement with more than 32766 variables, which the state
// of a room with tens of thousands of members exceeds.
const selectEventsChunkSize = 999

// SelectEvents returns the events for the given event IDs. If an event is
// missing from the database, it will be omitted.
func (s *outputRoomEventsStatements) SelectEvents(
	ctx context.Context, txn *sql.Tx, eventIDs []string, filter *synctypes.RoomEventFilter, preserveOrder bool,
) ([]types.StreamEvent, error) {
	if filter == nil {
		// No filter returns every requested event, as on PostgreSQL. A
		// default limit here made Events silently drop all but 20.
		filter = &synctypes.RoomEventFilter{}
	}
	if len(eventIDs) <= selectEventsChunkSize {
		return s.selectEvents(ctx, txn, eventIDs, filter, preserveOrder)
	}
	// Each chunk applies the filter and limit, then the combined result is cut
	// back to the limit in the stream order a single query would have used.
	var streamEvents []types.StreamEvent
	for chunk := range slices.Chunk(eventIDs, selectEventsChunkSize) {
		events, err := s.selectEvents(ctx, txn, chunk, filter, false)
		if err != nil {
			return nil, err
		}
		streamEvents = append(streamEvents, events...)
	}
	sort.SliceStable(streamEvents, func(i, j int) bool {
		return streamEvents[i].StreamPosition < streamEvents[j].StreamPosition
	})
	if filter.Limit > 0 && len(streamEvents) > filter.Limit {
		streamEvents = streamEvents[:filter.Limit]
	}
	if preserveOrder {
		return inRequestOrder(streamEvents, eventIDs), nil
	}
	return streamEvents, nil
}

func (s *outputRoomEventsStatements) selectEvents(
	ctx context.Context, txn *sql.Tx, eventIDs []string, filter *synctypes.RoomEventFilter, preserveOrder bool,
) ([]types.StreamEvent, error) {
	iEventIDs := make([]any, len(eventIDs))
	for i := range eventIDs {
		iEventIDs[i] = eventIDs[i]
	}
	selectSQL := strings.Replace(selectEventsSQL, "($1)", sqlutil.QueryVariadic(len(eventIDs)), 1)

	stmt, params, err := prepareWithFilters(
		s.db, txn, selectSQL, iEventIDs,
		filter.Senders, filter.NotSenders,
		filter.Types, filter.NotTypes,
		nil, filter.ContainsURL, filter.Limit, FilterOrderAsc,
	)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, stmt, "SelectEvents: stmt.close() failed")

	rows, err := stmt.QueryContext(ctx, params...)
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "selectEvents: rows.close() failed")
	streamEvents, err := rowsToStreamEvents(rows)
	if err != nil {
		return nil, err
	}
	if preserveOrder {
		return inRequestOrder(streamEvents, eventIDs), nil
	}
	return streamEvents, nil
}

// inRequestOrder returns the events in the order their IDs were requested.
func inRequestOrder(streamEvents []types.StreamEvent, eventIDs []string) []types.StreamEvent {
	var returnEvents []types.StreamEvent
	eventMap := make(map[string]types.StreamEvent)
	for _, ev := range streamEvents {
		eventMap[ev.EventID()] = ev
	}
	for _, eventID := range eventIDs {
		ev, ok := eventMap[eventID]
		if ok {
			returnEvents = append(returnEvents, ev)
		}
	}
	return returnEvents
}

func (s *outputRoomEventsStatements) DeleteEventsForRoom(
	ctx context.Context, txn *sql.Tx, roomID string,
) (err error) {
	deleteEventsForRoomStmt := sqlutil.TxStmt(txn, s.deleteEventsForRoomStmt)
	_, err = deleteEventsForRoomStmt.ExecContext(ctx, roomID)
	return err
}

// SelectRoomsWithEventsSince returns a list of room IDs that have events with stream_position > since
// TODO: Implement proper SQLite version - for now returns all rooms (no filtering)
func (s *outputRoomEventsStatements) SelectRoomsWithEventsSince(
	ctx context.Context, txn *sql.Tx,
	roomIDs []string, since types.StreamPosition,
) ([]string, error) {
	// Stub implementation - returns all rooms
	// This maintains backward compatibility while postgres gets the optimization
	return roomIDs, nil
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

func (s *outputRoomEventsStatements) SelectContextEvent(
	ctx context.Context, txn *sql.Tx, roomID, eventID string,
) (id int, evt rstypes.HeaderedEvent, err error) {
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
	// prepareWithFilters leaves out LIMIT when the limit is zero, which would
	// return the whole room instead of no events.
	if filter.Limit <= 0 {
		return nil, nil
	}
	stmt, params, err := prepareWithFilters(
		s.db, txn, selectContextBeforeEventSQL,
		[]any{
			roomID, id,
		},
		filter.Senders, filter.NotSenders,
		filter.Types, filter.NotTypes,
		nil, filter.ContainsURL, filter.Limit, FilterOrderTopologyDesc,
	)
	if err != nil {
		return
	}
	defer internal.CloseAndLogIfError(ctx, stmt, "SelectContextBeforeEvent: stmt.close() failed")

	rows, err := stmt.QueryContext(ctx, params...)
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
	// prepareWithFilters leaves out LIMIT when the limit is zero, which would
	// return the whole room instead of no events.
	if filter.Limit <= 0 {
		return 0, nil, nil
	}
	stmt, params, err := prepareWithFilters(
		s.db, txn, selectContextAfterEventSQL,
		[]any{
			roomID, id,
		},
		filter.Senders, filter.NotSenders,
		filter.Types, filter.NotTypes,
		nil, filter.ContainsURL, filter.Limit, FilterOrderTopologyAsc,
	)
	if err != nil {
		return
	}
	defer internal.CloseAndLogIfError(ctx, stmt, "SelectContextAfterEvent: stmt.close() failed")

	rows, err := stmt.QueryContext(ctx, params...)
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

func unmarshalStateIDs(addIDsJSON, delIDsJSON string) (addIDs []string, delIDs []string, err error) {
	if len(addIDsJSON) > 0 {
		if err = json.Unmarshal([]byte(addIDsJSON), &addIDs); err != nil {
			return
		}
	}
	if len(delIDsJSON) > 0 {
		if err = json.Unmarshal([]byte(delIDsJSON), &delIDs); err != nil {
			return
		}
	}
	return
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
	params := make([]any, len(types)+1)
	params[0] = afterID
	for i := range types {
		params[i+1] = types[i]
	}

	selectSQL := strings.Replace(selectSearchSQL, "($2)", sqlutil.QueryVariadicOffset(len(types), 1), 1)
	stmt, params, err := prepareWithFilters(s.db, txn, selectSQL, params, nil, nil, nil, nil, nil, nil, int(limit), FilterOrderAsc)
	if err != nil {
		return nil, err
	}

	defer internal.CloseAndLogIfError(ctx, stmt, "selectEvents: stmt.close() failed")
	queryStmt := sqlutil.TxStmt(txn, stmt)
	rows, err := queryStmt.QueryContext(ctx, params...)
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

	// Build the SQL query with the correct number of placeholders for SQLite
	// We need placeholders for roomIDs and for event types
	// Note: QueryVariadic/QueryVariadicOffset already include parentheses
	roomIDPlaceholders := sqlutil.QueryVariadic(len(roomIDs))
	eventTypePlaceholders := sqlutil.QueryVariadicOffset(len(BumpEventTypes), len(roomIDs))

	query := "SELECT room_id, MAX(id) AS max_stream_pos FROM syncapi_output_room_events " +
		"WHERE room_id IN " + roomIDPlaceholders + " AND type IN " + eventTypePlaceholders + " GROUP BY room_id"

	params := make([]any, len(roomIDs)+len(BumpEventTypes))
	for i, roomID := range roomIDs {
		params[i] = roomID
	}
	for i, eventType := range BumpEventTypes {
		params[len(roomIDs)+i] = eventType
	}

	rows, err := s.db.QueryContext(ctx, query, params...)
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

// SelectRoomEventsAfterID returns up to limit events of a room with an id greater than afterID, in id order.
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
