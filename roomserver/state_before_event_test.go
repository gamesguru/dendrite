// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/routing"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// Federation /state and /state_ids return the state before the event, so a
// state event is never part of its own response, but what it replaced is.
func TestFederationStateIsBeforeEvent(t *testing.T) {
	alice := test.NewUser(t)
	room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
	oldTopic := room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "old"}, test.WithStateKey(""))
	newTopic := room.CreateAndInsert(t, alice, "m.room.topic", map[string]any{"topic": "new"}, test.WithStateKey(""))
	message := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "hi"})
	create := room.Events()[0]

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics)
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &jetstream.NATSInstance{}, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(nil, nil)
		ctx := t.Context()
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events(), "test", "test", "test", nil, false))

		stateAt := func(ev *types.HeaderedEvent) []string {
			query := "?event_id=" + url.QueryEscape(ev.EventID())
			req := fclient.NewFederationRequest(http.MethodGet, "test", "test", "/_matrix/federation/v1/state_ids/"+url.PathEscape(room.ID)+query)
			res := routing.GetStateIDs(ctx, &req, rsAPI, room.ID)
			require.Equal(t, http.StatusOK, res.Code, "%v", res.JSON)
			ids, ok := res.JSON.(fclient.RespStateIDs)
			require.True(t, ok)

			req = fclient.NewFederationRequest(http.MethodGet, "test", "test", "/_matrix/federation/v1/state/"+url.PathEscape(room.ID)+query)
			res = routing.GetState(ctx, &req, rsAPI, room.ID)
			require.Equal(t, http.StatusOK, res.Code, "%v", res.JSON)
			full, ok := res.JSON.(*fclient.RespState)
			require.True(t, ok)
			fullIDs := []string{}
			for _, stateEvent := range full.StateEvents.UntrustedEvents(room.Version) {
				fullIDs = append(fullIDs, stateEvent.EventID())
			}
			require.ElementsMatch(t, ids.StateEventIDs, fullIDs)
			return ids.StateEventIDs
		}

		atNewTopic := stateAt(newTopic)
		require.Contains(t, atNewTopic, oldTopic.EventID())
		require.NotContains(t, atNewTopic, newTopic.EventID())

		require.NotContains(t, stateAt(oldTopic), oldTopic.EventID())
		require.Empty(t, stateAt(create), "there is no state before the create event")

		atMessage := stateAt(message)
		require.Contains(t, atMessage, newTopic.EventID())
		require.NotContains(t, atMessage, oldTopic.EventID())

		// The state after prev events, which send_join needs, is unchanged.
		var after api.QueryStateAndAuthChainResponse
		require.NoError(t, rsAPI.QueryStateAndAuthChain(ctx, &api.QueryStateAndAuthChainRequest{
			RoomID: room.ID, PrevEventIDs: []string{newTopic.EventID()},
		}, &after))
		afterIDs := []string{}
		for _, stateEvent := range after.StateEvents {
			afterIDs = append(afterIDs, stateEvent.EventID())
		}
		require.Contains(t, afterIDs, newTopic.EventID())
	})
}
