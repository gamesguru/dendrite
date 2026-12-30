// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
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
	if err == nil && d.failed {
		d.once.Do(func() {
			if d.cancel != nil {
				d.cancel(errors.New("injected joined-user reload failure"))
			}
		})
	}
	return pos, err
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
		name                           string
		initialReloadFails, backfilled bool
		emptyDelta                     bool
	}{
		{name: "successful reload"},
		{name: "failed reload", initialReloadFails: true},
		{name: "backfilled before the first rewrite", backfilled: true},
		{name: "empty rewrite", emptyDelta: true},
	} {
		name, initialReloadFails := tc.name, tc.initialReloadFails
		t.Run(name, func(t *testing.T) {
			test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
				alice := test.NewUser(t)
				bob := test.NewUser(t)
				room := test.NewRoom(t, alice)
				bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember,
					map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
				rewriteEvent := room.CreateAndInsert(t, alice, "m.room.topic",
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
				var backfillPos types.StreamPosition
				if tc.emptyDelta {
					require.NoError(t, consumer.onNewRoomEvent(ctx, api.OutputNewRoomEvent{
						Event: bobJoin, AddsStateEventIDs: joinStateIDs,
					}))
				}
				if tc.backfilled {
					backfillPos, err = db.WriteEvent(ctx, rewriteEvent, nil, []string{}, []string{}, nil, true, gomatrixserverlib.HistoryVisibilityShared)
					require.NoError(t, err)
				}
				err = consumer.onNewRoomEvent(ctx, rewrite)
				if initialReloadFails {
					require.ErrorContains(t, err, "reload joined users")
				} else {
					require.NoError(t, err)
				}

				if tc.backfilled {
					reader := db.NewDatabaseReader(ctx)
					state, err := reader.GetStateEvent(ctx, room.ID, spec.MRoomMember, bob.ID)
					require.NoError(t, err)
					require.NotNil(t, state)
					require.Equal(t, bobJoin.EventID(), state.EventID())
					pos, err := reader.EventPositionInTopology(ctx, rewriteEvent.EventID())
					require.NoError(t, err)
					require.Greater(t, pos.PDUPosition, backfillPos)
					ids, _, err := reader.OutputEvents.SelectStateInRange(ctx, nil, types.Range{From: backfillPos, To: pos.PDUPosition}, nil, []string{room.ID})
					require.NoError(t, err)
					require.True(t, ids[room.ID][bobJoin.EventID()])
				}

				// A later leave commits while the rewrite is waiting for redelivery.
				leaveMsg := api.OutputNewRoomEvent{
					Event:                bobLeave,
					AddsStateEventIDs:    []string{bobLeave.EventID()},
					RemovesStateEventIDs: []string{bobJoin.EventID()},
					SendAsServer:         api.DoNotSendToOtherServers,
				}
				require.NoError(t, consumer.onNewRoomEvent(t.Context(), leaveMsg))
				member, err := consumer.db.Events(t.Context(), []string{bobLeave.EventID()})
				require.NoError(t, err)
				require.Len(t, member, 1)
				reader := consumer.db.NewDatabaseReader(t.Context())
				state, err := reader.GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
				require.NoError(t, err)
				require.Equal(t, bobLeave.EventID(), state.EventID())

				require.NoError(t, consumer.onNewRoomEvent(t.Context(), rewrite),
					fmt.Sprintf("redelivered rewrite in %s case", name))
				state, err = reader.GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
				require.NoError(t, err)
				require.Equal(t, bobLeave.EventID(), state.EventID(), "the redelivered rewrite must not restore the old join")
			})
		})
	}
}
