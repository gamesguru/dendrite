// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
)

type failingReloadDatabase struct {
	storage.Database
	once   sync.Once
	cancel context.CancelCauseFunc
	failed bool
}

func (d *failingReloadDatabase) WriteEvent(
	ctx context.Context, ev *rstypes.HeaderedEvent, addStateEvents []*rstypes.HeaderedEvent,
	addStateEventIDs, removeStateEventIDs []string, transactionID *api.TransactionID,
	excludeFromSync bool, historyVisibility gomatrixserverlib.HistoryVisibility,
	purgePrevEventIDs ...string,
) (types.StreamPosition, error) {
	pos, err := d.Database.WriteEvent(ctx, ev, addStateEvents, addStateEventIDs, removeStateEventIDs,
		transactionID, excludeFromSync, historyVisibility, purgePrevEventIDs...)
	d.afterWrite(err)
	return pos, err
}

func (d *failingReloadDatabase) WriteEventWithRewrite(
	ctx context.Context, msg *api.OutputNewRoomEvent, addStateEvents []*rstypes.HeaderedEvent,
	excludeFromSync bool, purgePrevEventIDs ...string,
) (types.StreamPosition, error) {
	pos, err := d.Database.WriteEventWithRewrite(ctx, msg, addStateEvents, excludeFromSync, purgePrevEventIDs...)
	d.afterWrite(err)
	return pos, err
}

func (d *failingReloadDatabase) afterWrite(err error) {
	if err == nil && d.failed {
		d.once.Do(func() {
			if d.cancel != nil {
				d.cancel(errors.New("injected joined-user reload failure"))
			}
		})
	}
}

type rewriteRoomserverAPI struct {
	api.SyncRoomserverAPI
	events map[string]*rstypes.HeaderedEvent
	users  map[string]*spec.UserID
}

func (r *rewriteRoomserverAPI) QueryUserIDForSender(
	_ context.Context, _ spec.RoomID, senderID spec.SenderID,
) (*spec.UserID, error) {
	return r.users[string(senderID)], nil
}

func (r *rewriteRoomserverAPI) QueryEventsByID(
	_ context.Context, req *api.QueryEventsByIDRequest, res *api.QueryEventsByIDResponse,
) error {
	for _, id := range req.EventIDs {
		if ev, ok := r.events[id]; ok {
			res.Events = append(res.Events, ev)
		}
	}
	return nil
}

// A rewrite whose reload failed after it committed must reconcile the notifier
// on redelivery without restoring state changes that committed later.
func TestCommittedRewriteRedeliveryPreservesLaterLeave(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		initialReloadFails, seededState bool
		seededBeforeRewrite, backfilled bool
		legacyBackfill, legacyEmpty     bool
	}{
		{name: "successful reload"},
		{name: "failed reload", initialReloadFails: true},
		{name: "empty rewrite", seededState: true},
		{name: "pre-upgrade empty rewrite", seededState: true, legacyEmpty: true},
		{name: "backfilled before the first rewrite", backfilled: true, legacyBackfill: true},
		{name: "backfilled rewrite changes existing state", seededBeforeRewrite: true, backfilled: true, legacyBackfill: true},
		{name: "backfilled rewrite changes nothing", seededState: true, backfilled: true},
	} {
		name, initialReloadFails := tc.name, tc.initialReloadFails
		t.Run(name, func(t *testing.T) {
			test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
				alice := test.NewUser(t)
				bob := test.NewUser(t)
				room := test.NewRoom(t, alice)
				bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember,
					map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
				initialTopic := room.CreateAndInsert(t, alice, spec.MRoomTopic,
					map[string]any{"topic": "initial"}, test.WithStateKey(""))
				beforeRewriteState := append([]*rstypes.HeaderedEvent(nil), room.CurrentState()...)
				beforeRewriteIDs := make([]string, 0, len(beforeRewriteState))
				for _, ev := range beforeRewriteState {
					beforeRewriteIDs = append(beforeRewriteIDs, ev.EventID())
				}
				rewriteEvent := room.CreateAndInsert(t, alice, spec.MRoomTopic,
					map[string]any{"topic": "rewritten"}, test.WithStateKey(""))
				joinState := append([]*rstypes.HeaderedEvent(nil), room.CurrentState()...)
				bobLeave := room.CreateAndInsert(t, bob, spec.MRoomMember,
					map[string]any{"membership": spec.Leave}, test.WithStateKey(bob.ID))
				joinStateIDs := make([]string, 0, len(joinState))
				byID := make(map[string]*rstypes.HeaderedEvent, len(room.Events()))
				for _, ev := range room.Events() {
					byID[ev.EventID()] = ev
				}
				for _, ev := range joinState {
					joinStateIDs = append(joinStateIDs, ev.EventID())
				}

				aliceID, err := spec.NewUserID(alice.ID, true)
				require.NoError(t, err)
				bobID, err := spec.NewUserID(bob.ID, true)
				require.NoError(t, err)
				rsAPI := &rewriteRoomserverAPI{
					events: byID,
					users:  map[string]*spec.UserID{alice.ID: aliceID, bob.ID: bobID},
				}

				connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
				defer closeDB()
				db, err := storage.NewSyncServerDatasource(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}),
					&config.DatabaseOptions{ConnectionString: config.DataSource(connStr)})
				require.NoError(t, err)
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				db = &failingReloadDatabase{Database: db, cancel: cancel, failed: initialReloadFails}
				n := notifier.NewNotifier(rsAPI)
				consumer := &OutputRoomEventConsumer{
					ctx: t.Context(), db: db, rsAPI: rsAPI, notifier: n,
					pduStream: ignoredStream{},
					cfg:       &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
				}
				rewrite := api.OutputNewRoomEvent{
					Event:             rewriteEvent,
					AddsStateEventIDs: joinStateIDs,
					RewritesState:     true,
					SendAsServer:      api.DoNotSendToOtherServers,
				}
				if tc.seededState {
					require.NoError(t, consumer.onNewRoomEvent(ctx, api.OutputNewRoomEvent{
						Event: bobJoin, AddsStateEventIDs: joinStateIDs,
						SendAsServer: api.DoNotSendToOtherServers,
					}))
				}
				if tc.seededBeforeRewrite {
					require.NoError(t, consumer.onNewRoomEvent(ctx, api.OutputNewRoomEvent{
						Event: initialTopic, AddsStateEventIDs: beforeRewriteIDs,
						SendAsServer: api.DoNotSendToOtherServers,
					}))
				}
				var backfillPos types.StreamPosition
				if tc.backfilled {
					backfillPos, err = db.WriteEvent(ctx, rewriteEvent, nil, []string{}, []string{}, nil, true, gomatrixserverlib.HistoryVisibilityShared)
					require.NoError(t, err)
					if tc.legacyBackfill {
						setLegacyStateDeltaRow(t, dbType, connStr, rewriteEvent.EventID(), true)
					}
				}
				err = consumer.onNewRoomEvent(ctx, rewrite)
				if initialReloadFails {
					require.ErrorContains(t, err, "reload joined users")
				} else {
					require.NoError(t, err)
				}
				if tc.legacyEmpty {
					setLegacyStateDeltaRow(t, dbType, connStr, rewriteEvent.EventID(), false)
				}
				applied, err := db.HasStateDelta(t.Context(), rewriteEvent.EventID())
				require.NoError(t, err)
				require.True(t, applied, "a committed rewrite must be recorded as applied")

				reader := db.NewDatabaseReader(t.Context())
				member, err := reader.GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
				require.NoError(t, err)
				require.NotNil(t, member)
				require.Equal(t, bobJoin.EventID(), member.EventID())
				topic, err := reader.GetStateEvent(t.Context(), room.ID, spec.MRoomTopic, "")
				require.NoError(t, err)
				require.NotNil(t, topic)
				require.Equal(t, rewriteEvent.EventID(), topic.EventID())
				if tc.backfilled {
					pos, err := reader.EventPositionInTopology(t.Context(), rewriteEvent.EventID())
					require.NoError(t, err)
					require.Greater(t, pos.PDUPosition, backfillPos)
					if !tc.seededState {
						ids, _, err := reader.OutputEvents.SelectStateInRange(t.Context(), nil, types.Range{From: backfillPos, To: pos.PDUPosition}, nil, []string{room.ID})
						require.NoError(t, err)
						require.True(t, ids[room.ID][rewriteEvent.EventID()])
					}
				}

				// A later leave commits while the rewrite is waiting for redelivery.
				leaveMsg := api.OutputNewRoomEvent{
					Event:                bobLeave,
					AddsStateEventIDs:    []string{bobLeave.EventID()},
					RemovesStateEventIDs: []string{bobJoin.EventID()},
					SendAsServer:         api.DoNotSendToOtherServers,
				}
				require.NoError(t, consumer.onNewRoomEvent(t.Context(), leaveMsg))
				members, err := consumer.db.Events(t.Context(), []string{bobLeave.EventID()})
				require.NoError(t, err)
				require.Len(t, members, 1)
				reader = consumer.db.NewDatabaseReader(t.Context())
				state, err := reader.GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
				require.NoError(t, err)
				require.Equal(t, bobLeave.EventID(), state.EventID())

				require.NoError(t, consumer.onNewRoomEvent(t.Context(), rewrite),
					fmt.Sprintf("redelivered rewrite in %s case", name))
				require.Contains(t, n.JoinedUsers(room.ID), alice.ID)
				require.NotContains(t, n.JoinedUsers(room.ID), bob.ID)
				reader = consumer.db.NewDatabaseReader(t.Context())
				state, err = reader.GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
				require.NoError(t, err)
				require.Equal(t, bobLeave.EventID(), state.EventID(), "the redelivered rewrite must not restore the old join")
			})
		})
	}
}

func TestOrdinaryMembershipRedeliveryDoesNotRejoinNotifier(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		bobLeave := room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Leave}, test.WithStateKey(bob.ID))
		byID := make(map[string]*rstypes.HeaderedEvent, len(room.Events()))
		for _, ev := range room.Events() {
			byID[ev.EventID()] = ev
		}
		aliceID, err := spec.NewUserID(alice.ID, true)
		require.NoError(t, err)
		bobID, err := spec.NewUserID(bob.ID, true)
		require.NoError(t, err)
		rsAPI := &rewriteRoomserverAPI{
			events: byID,
			users:  map[string]*spec.UserID{alice.ID: aliceID, bob.ID: bobID},
		}
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := storage.NewSyncServerDatasource(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}),
			&config.DatabaseOptions{ConnectionString: config.DataSource(connStr)})
		require.NoError(t, err)
		n := notifier.NewNotifier(rsAPI)
		consumer := &OutputRoomEventConsumer{
			ctx: t.Context(), db: db, rsAPI: rsAPI, notifier: n,
			pduStream: ignoredStream{},
			cfg:       &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
		}
		joinMsg := api.OutputNewRoomEvent{
			Event:             bobJoin,
			AddsStateEventIDs: []string{bobJoin.EventID()},
			SendAsServer:      api.DoNotSendToOtherServers,
		}
		require.NoError(t, consumer.onNewRoomEvent(t.Context(), joinMsg))
		require.Contains(t, n.JoinedUsers(room.ID), bob.ID)
		require.NoError(t, consumer.onNewRoomEvent(t.Context(), api.OutputNewRoomEvent{
			Event:                bobLeave,
			AddsStateEventIDs:    []string{bobLeave.EventID()},
			RemovesStateEventIDs: []string{bobJoin.EventID()},
			SendAsServer:         api.DoNotSendToOtherServers,
		}))
		require.NotContains(t, n.JoinedUsers(room.ID), bob.ID)

		require.NoError(t, consumer.onNewRoomEvent(t.Context(), joinMsg))
		state, err := db.NewDatabaseReader(t.Context()).GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
		require.NoError(t, err)
		require.NotNil(t, state)
		require.Equal(t, bobLeave.EventID(), state.EventID())
		require.NotContains(t, n.JoinedUsers(room.ID), bob.ID, "a retried join must not rejoin the notifier cache")
	})
}

// setLegacyStateDeltaRow rewrites an event row into the shape left by the
// previous consumer and backfill writes: two empty additions/removals.
func setLegacyStateDeltaRow(t *testing.T, dbType test.DBType, connStr, eventID string, excludeFromSync bool) {
	t.Helper()
	driver := "pgx"
	query := `UPDATE syncapi_output_room_events SET add_state_ids = '{}', remove_state_ids = '{}', exclude_from_sync = $2 WHERE event_id = $1`
	if dbType == test.DBTypeSQLite {
		driver = sqlutil.SQLITE_DRIVER_NAME
		query = `UPDATE syncapi_output_room_events SET add_state_ids = '', remove_state_ids = '', exclude_from_sync = $2 WHERE event_id = $1`
	}
	raw, err := sql.Open(driver, connStr)
	require.NoError(t, err)
	defer func() { require.NoError(t, raw.Close()) }()
	_, err = raw.ExecContext(t.Context(), query, eventID, excludeFromSync)
	require.NoError(t, err)
}
