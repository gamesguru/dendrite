// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package syncapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// Sending a room again makes the client reset its timeline, so a room without
// news must stay out of the response. That must also hold after its invite was
// accepted, and when the client goes back to a timeline limit it used before.
func TestSlidingSyncDoesNotResendUnchangedRoom(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		if dbType == test.DBTypeSQLite {
			t.Skip("RoomsWithEventsSince reports every room as changed on SQLite")
		}
		alice, bob := test.NewUser(t), test.NewUser(t)
		aliceDev := userapi.Device{ID: "ALICEID", UserID: alice.ID, AccessToken: "ALICE_BEARER_TOKEN", AccountType: userapi.AccountTypeUser}
		cfg, processCtx, closeRig := testrig.CreateConfig(t, dbType)
		defer closeRig()
		routers := httputil.NewRouters()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(128*1024*1024, time.Hour, caching.DisableMetrics)
		natsInstance := jetstream.NATSInstance{}
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &natsInstance, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(nil, nil)
		AddPublicRoutes(processCtx, routers, cfg, cm, &natsInstance, accountDataUserAPI{&syncUserAPI{accounts: []userapi.Device{aliceDev}}}, rsAPI, caches, caching.DisableMetrics, nil, nil)
		jsctx, _ := natsInstance.Prepare(processCtx, &cfg.Global.JetStream)
		defer jetstream.DeleteAllStreams(jsctx, &cfg.Global.JetStream)

		room := test.NewRoom(t, bob)
		send := func(events ...*rstypes.HeaderedEvent) {
			t.Helper()
			require.NoError(t, rsapi.SendEvents(t.Context(), rsAPI, rsapi.KindNew, events, "test", "test", "test", nil, false))
			last := events[len(events)-1].EventID()
			syncUntil(t.Context(), t, routers, aliceDev.AccessToken, false, func(body string) bool {
				return gjson.Get(body, fmt.Sprintf(`rooms.join.%s.timeline.events.#(event_id=="%s")`, gjson.Escape(room.ID), last)).Exists()
			})
		}
		message := func(body string) *rstypes.HeaderedEvent {
			return room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"msgtype": "m.text", "body": body})
		}
		room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(alice.ID))
		room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(alice.ID))
		send(room.Events()...)

		pos := ""
		sync := func(limit int) gjson.Result {
			t.Helper()
			params := map[string]string{"access_token": aliceDev.AccessToken, "timeout": "0"}
			if pos != "" {
				params["pos"] = pos
			}
			w := httptest.NewRecorder()
			routers.Client.ServeHTTP(w, test.NewRequest(t, http.MethodPost, "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync",
				test.WithQueryParams(params), test.WithJSONBody(t, map[string]any{"room_subscriptions": map[string]any{
					room.ID: map[string]any{"timeline_limit": limit, "required_state": [][]string{}},
				}})))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			body := gjson.ParseBytes(w.Body.Bytes())
			pos = body.Get("pos").Str
			return body.Get("rooms." + gjson.Escape(room.ID))
		}

		require.True(t, sync(20).Exists())
		require.False(t, sync(20).Exists(), "resent after the invite was accepted")

		send(message("fits the lower limit"))
		require.Len(t, sync(3).Get("timeline").Array(), 1)
		require.False(t, sync(20).Exists(), "resent although nothing had been left out")

		var events []*rstypes.HeaderedEvent
		for i := range 5 {
			events = append(events, message(fmt.Sprintf("message %d", i)))
		}
		send(events...)
		require.Len(t, sync(3).Get("timeline").Array(), 3)
		expanded := sync(20)
		require.True(t, expanded.Exists(), "the client is missing events")
		require.GreaterOrEqual(t, len(expanded.Get("timeline").Array()), 5)
		require.False(t, sync(20).Exists())
	})
}

// Declining an invite moves it to a new stream position, like accepting it does.
// The room must not count as changed on every later request because of that.
func TestSlidingSyncDoesNotResendDeclinedInvite(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		if dbType == test.DBTypeSQLite {
			t.Skip("RoomsWithEventsSince reports every room as changed on SQLite")
		}
		alice, bob := test.NewUser(t), test.NewUser(t)
		aliceDev := userapi.Device{ID: "ALICEID", UserID: alice.ID, AccessToken: "ALICE_BEARER_TOKEN", AccountType: userapi.AccountTypeUser}
		cfg, processCtx, closeRig := testrig.CreateConfig(t, dbType)
		defer closeRig()
		routers := httputil.NewRouters()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(128*1024*1024, time.Hour, caching.DisableMetrics)
		natsInstance := jetstream.NATSInstance{}
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &natsInstance, caches, caching.DisableMetrics)
		rsAPI.SetFederationAPI(nil, nil)
		AddPublicRoutes(processCtx, routers, cfg, cm, &natsInstance, accountDataUserAPI{&syncUserAPI{accounts: []userapi.Device{aliceDev}}}, rsAPI, caches, caching.DisableMetrics, nil, nil)
		jsctx, _ := natsInstance.Prepare(processCtx, &cfg.Global.JetStream)
		defer jetstream.DeleteAllStreams(jsctx, &cfg.Global.JetStream)

		room := test.NewRoom(t, bob)
		send := func(section string, events ...*rstypes.HeaderedEvent) {
			t.Helper()
			require.NoError(t, rsapi.SendEvents(t.Context(), rsAPI, rsapi.KindNew, events, "test", "test", "test", nil, false))
			syncUntil(t.Context(), t, routers, aliceDev.AccessToken, false, func(body string) bool {
				return gjson.Get(body, "rooms."+section+"."+gjson.Escape(room.ID)).Exists()
			})
		}
		pos := ""
		sync := func() (inRooms bool, at types.StreamingToken) {
			t.Helper()
			params := map[string]string{"access_token": aliceDev.AccessToken, "timeout": "0"}
			if pos != "" {
				params["pos"] = pos
			}
			w := httptest.NewRecorder()
			routers.Client.ServeHTTP(w, test.NewRequest(t, http.MethodPost, "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync",
				test.WithQueryParams(params), test.WithJSONBody(t, map[string]any{
					"lists": map[string]any{"all": map[string]any{
						"ranges": [][]int{{0, 20}}, "timeline_limit": 3, "required_state": [][]string{},
					}},
					"room_subscriptions": map[string]any{room.ID: map[string]any{"timeline_limit": 20, "required_state": [][]string{}}},
				})))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			body := gjson.ParseBytes(w.Body.Bytes())
			pos = body.Get("pos").Str
			token, err := types.ParseSlidingSyncStreamToken(pos)
			require.NoError(t, err)
			return body.Get("rooms." + gjson.Escape(room.ID)).Exists(), token.StreamToken
		}

		room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(alice.ID))
		send("invite", room.Events()...)
		sent, invited := sync()
		require.True(t, sent, "the invite was not sent")

		send("leave", room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Leave}, test.WithStateKey(alice.ID)))
		// The retired invite and the leave event reach the stream separately, and
		// each may be sent once. Responses after both of them may not hold the room.
		require.Eventually(t, func() bool {
			_, now := sync()
			return now.InvitePosition > invited.InvitePosition && now.PDUPosition > invited.PDUPosition
		}, 5*time.Second, 20*time.Millisecond, "the token did not move past the decline")
		for range 3 {
			sent, _ = sync()
			require.False(t, sent, "resent after the invite was declined")
		}
	})
}
