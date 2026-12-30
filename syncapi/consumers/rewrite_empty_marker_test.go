// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"testing"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/test"
)

// A rewrite with no state difference must still be recorded as applied, so a
// later redelivery cannot replay it against state that changed since.
func TestCommittedEmptyRewriteRedeliveryPreservesLaterLeave(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		bobJoin := room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		topic := room.CreateAndInsert(t, alice, "m.room.topic",
			map[string]any{"topic": "initial"}, test.WithStateKey(""))
		noopRewrite := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "download marker"})
		bobLeave := room.CreateAndInsert(t, bob, spec.MRoomMember,
			map[string]any{"membership": spec.Leave}, test.WithStateKey(bob.ID))
		initialState := append([]*rstypes.HeaderedEvent(nil), room.CurrentState()...)
		initialStateIDs := make([]string, 0, len(initialState))
		byID := make(map[string]*rstypes.HeaderedEvent, len(room.Events())+1)
		for _, ev := range append(room.Events(), noopRewrite) {
			byID[ev.EventID()] = ev
		}
		for _, ev := range initialState {
			initialStateIDs = append(initialStateIDs, ev.EventID())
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
		consumer := &OutputRoomEventConsumer{
			ctx: t.Context(), db: db, rsAPI: rsAPI, notifier: notifier.NewNotifier(rsAPI),
			pduStream: ignoredStream{},
			cfg:       &config.SyncAPI{Matrix: &config.Global{ServerName: "test"}},
		}

		require.NoError(t, consumer.onNewRoomEvent(t.Context(), api.OutputNewRoomEvent{
			Event: topic, AddsStateEventIDs: initialStateIDs, RewritesState: true,
			SendAsServer: api.DoNotSendToOtherServers,
		}))
		stateIDs, err := db.CurrentStateEventIDs(t.Context(), room.ID)
		require.NoError(t, err)
		require.NotEmpty(t, stateIDs)
		require.NoError(t, consumer.onNewRoomEvent(t.Context(), api.OutputNewRoomEvent{
			Event: noopRewrite, AddsStateEventIDs: stateIDs, RewritesState: true,
			SendAsServer: api.DoNotSendToOtherServers,
		}))
		applied, err := db.HasStateDelta(t.Context(), noopRewrite.EventID())
		require.NoError(t, err)
		require.True(t, applied, "an empty rewrite must still record that it was applied")

		require.NoError(t, consumer.onNewRoomEvent(t.Context(), api.OutputNewRoomEvent{
			Event: bobLeave, AddsStateEventIDs: []string{bobLeave.EventID()},
			RemovesStateEventIDs: []string{bobJoin.EventID()},
			SendAsServer:         api.DoNotSendToOtherServers,
		}))
		require.NoError(t, consumer.onNewRoomEvent(t.Context(), api.OutputNewRoomEvent{
			Event: noopRewrite, AddsStateEventIDs: stateIDs, RewritesState: true,
			SendAsServer: api.DoNotSendToOtherServers,
		}))
		state, err := db.NewDatabaseReader(t.Context()).GetStateEvent(t.Context(), room.ID, spec.MRoomMember, bob.ID)
		require.NoError(t, err)
		require.Equal(t, bobLeave.EventID(), state.EventID())
	})
}
