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
	"errors"
	"fmt"
	"sync"

	// Import the postgres database driver.
	_ "github.com/jackc/pgx/v5/stdlib"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/storage/postgres/deltas"
	"codefloe.com/pat-s/zendrite/roomserver/storage/shared"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
)

// A Database is used to store room events and stream offsets.
type Database struct {
	shared.Database
	updaterLocks sync.Map // room NID -> chan struct{}
}

// GetRoomUpdater holds an in-process per-room lock until the updater commits or
// rolls back, in addition to PostgreSQL's row lock. Successful-commit hooks
// then update ordered derived state (such as the ACL cache) before a later
// room update can start in this process.
func (d *Database) GetRoomUpdater(
	ctx context.Context, roomInfo *types.RoomInfo,
) (*shared.RoomUpdater, error) {
	if roomInfo == nil {
		return d.Database.GetRoomUpdater(ctx, roomInfo)
	}
	lockAny, _ := d.updaterLocks.LoadOrStore(roomInfo.RoomNID, make(chan struct{}, 1))
	lock, ok := lockAny.(chan struct{})
	if !ok {
		return nil, fmt.Errorf("unexpected room updater lock type %T", lockAny)
	}
	select {
	case lock <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	updater, err := d.Database.GetRoomUpdater(ctx, roomInfo)
	if err != nil {
		<-lock
		return nil, err
	}
	updater.OnFinish(func() { <-lock })
	return updater, nil
}

// Open a postgres database.
func Open(ctx context.Context, conMan *sqlutil.Connections, dbProperties *config.DatabaseOptions, cache caching.RoomServerCaches) (*Database, error) {
	var d Database
	var err error
	db, writer, err := conMan.Connection(dbProperties)
	if err != nil {
		return nil, fmt.Errorf("sqlutil.Open: %w", err)
	}

	// Create the tables.
	if err = d.create(ctx, db); err != nil {
		return nil, err
	}

	// Special case, since this migration uses several tables, so it needs to
	// be sure that all tables are created first.
	if err = executeMigration(ctx, db); err != nil {
		return nil, err
	}

	// Then prepare the statements. Now that the migrations have run, any columns referred
	// to in the database code should now exist.
	if err = d.prepare(db, writer, cache); err != nil {
		return nil, err
	}

	return &d, nil
}

func executeMigration(ctx context.Context, db *sql.DB) error {
	// TODO: Remove when we are sure we are not having goose artifacts in the db
	// This forces an error, which indicates the migration is already applied, since the
	// column event_nid was removed from the table
	migrationName := "roomserver: state blocks refactor"

	var cName string
	err := db.QueryRowContext(ctx, "select column_name from information_schema.columns where table_name = 'roomserver_state_block' AND column_name = 'event_nid'").Scan(&cName)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) { // migration was already executed, as the column was removed
			if err = sqlutil.InsertMigration(ctx, db, migrationName); err != nil {
				return fmt.Errorf("unable to manually insert migration '%s': %w", migrationName, err)
			}
			return nil
		}
		return err
	}
	m := sqlutil.NewMigrator(db)
	m.AddMigrations(sqlutil.Migration{
		Version: migrationName,
		Up:      deltas.UpStateBlocksRefactor,
	})

	return m.Up(ctx)
}

func (d *Database) create(ctx context.Context, db *sql.DB) error {
	if err := CreateEventStateKeysTable(db); err != nil {
		return err
	}
	if err := CreateEventTypesTable(db); err != nil {
		return err
	}
	if err := CreateEventJSONTable(db); err != nil {
		return err
	}
	if err := CreateEventsTable(ctx, db); err != nil {
		return err
	}
	if err := CreateRoomsTable(ctx, db); err != nil {
		return err
	}
	if err := CreateStateBlockTable(db); err != nil {
		return err
	}
	if err := CreateStateSnapshotTable(db); err != nil {
		return err
	}
	if err := CreatePrevEventsTable(ctx, db); err != nil {
		return err
	}
	if err := CreateRoomAliasesTable(db); err != nil {
		return err
	}
	if err := CreateInvitesTable(db); err != nil {
		return err
	}
	if err := CreateMembershipTable(ctx, db); err != nil {
		return err
	}
	if err := CreatePublishedTable(ctx, db); err != nil {
		return err
	}
	if err := CreateRedactionsTable(db); err != nil {
		return err
	}
	if err := CreateUserRoomKeysTable(db); err != nil {
		return err
	}
	if err := CreateReportedEventsTable(db); err != nil {
		return err
	}
	if err := CreateClientTransactionsTable(db); err != nil {
		return err
	}
	if err := CreatePartialStateTable(ctx, db); err != nil {
		return err
	}
	if err := CreateErasedUsersTable(db); err != nil {
		return err
	}
	if err := CreateReportedRoomsTable(db); err != nil {
		return err
	}
	if err := CreateReportedUsersTable(db); err != nil {
		return err
	}
	// Last, as its migration reads the events tables.
	if err := CreateAnnotationsTable(ctx, db); err != nil {
		return err
	}

	return nil
}

func (d *Database) prepare(db *sql.DB, writer sqlutil.Writer, cache caching.RoomServerCaches) error {
	eventStateKeys, err := PrepareEventStateKeysTable(db)
	if err != nil {
		return err
	}
	eventTypes, err := PrepareEventTypesTable(db)
	if err != nil {
		return err
	}
	eventJSON, err := PrepareEventJSONTable(db)
	if err != nil {
		return err
	}
	events, err := PrepareEventsTable(db)
	if err != nil {
		return err
	}
	rooms, err := PrepareRoomsTable(db)
	if err != nil {
		return err
	}
	stateBlock, err := PrepareStateBlockTable(db)
	if err != nil {
		return err
	}
	stateSnapshot, err := PrepareStateSnapshotTable(db)
	if err != nil {
		return err
	}
	stateHAMT, err := PrepareStateHAMTTable(db)
	if err != nil {
		return err
	}
	prevEvents, err := PreparePrevEventsTable(db)
	if err != nil {
		return err
	}
	roomAliases, err := PrepareRoomAliasesTable(db)
	if err != nil {
		return err
	}
	invites, err := PrepareInvitesTable(db)
	if err != nil {
		return err
	}
	membership, err := PrepareMembershipTable(db)
	if err != nil {
		return err
	}
	published, err := PreparePublishedTable(db)
	if err != nil {
		return err
	}
	redactions, err := PrepareRedactionsTable(db)
	if err != nil {
		return err
	}
	purge, err := PreparePurgeStatements(db)
	if err != nil {
		return err
	}
	userRoomKeys, err := PrepareUserRoomKeysTable(db)
	if err != nil {
		return err
	}
	reportedEvents, err := PrepareReportedEventsTable(db)
	if err != nil {
		return err
	}
	partialState, err := PreparePartialStateTable(db)
	if err != nil {
		return err
	}
	clientTransactions, err := PrepareClientTransactionsTable(db)
	if err != nil {
		return err
	}
	annotations, err := PrepareAnnotationsTable(db)
	if err != nil {
		return err
	}
	erasedUsers, err := PrepareErasedUsersTable(db)
	if err != nil {
		return err
	}
	reportedRooms, err := PrepareReportedRoomsTable(db)
	if err != nil {
		return err
	}
	reportedUsers, err := PrepareReportedUsersTable(db)
	if err != nil {
		return err
	}

	d.Database = shared.Database{
		DB: db,
		EventDatabase: shared.EventDatabase{
			DB:                  db,
			Cache:               cache,
			Writer:              writer,
			EventsTable:         events,
			EventJSONTable:      eventJSON,
			EventTypesTable:     eventTypes,
			EventStateKeysTable: eventStateKeys,
			PrevEventsTable:     prevEvents,
			RedactionsTable:     redactions,
			ReportedEventsTable: reportedEvents,
			AnnotationsTable:    annotations,
		},
		Cache:                   cache,
		Writer:                  writer,
		RoomsTable:              rooms,
		StateBlockTable:         stateBlock,
		StateSnapshotTable:      stateSnapshot,
		StateHAMTTable:          stateHAMT,
		RoomAliasesTable:        roomAliases,
		InvitesTable:            invites,
		MembershipTable:         membership,
		PublishedTable:          published,
		Purge:                   purge,
		UserRoomKeyTable:        userRoomKeys,
		ErasedUsersTable:        erasedUsers,
		ReportedRoomsTable:      reportedRooms,
		ReportedUsersTable:      reportedUsers,
		PartialStateTable:       partialState,
		ClientTransactionsTable: clientTransactions,
	}
	return nil
}
