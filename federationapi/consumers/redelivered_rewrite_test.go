// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"slices"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

// When a rewrite of a room's state is redelivered, the roomserver's current
// state can be ahead of what was processed. The memberships which were already
// processed must be kept, and those still to come must not take effect early.
func TestRedeliveredRewriteFollowsOutputOrder(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user, test.RoomVersion(gomatrixserverlib.RoomVersionV10))
	member := func(user *test.User, membership string) *rstypes.HeaderedEvent {
		return room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{"membership": membership}, test.WithStateKey(user.ID))
	}
	other := test.NewUser(t, test.WithSigningServer("other.example", "ed25519:other", test.PrivateKeyB))
	later := test.NewUser(t, test.WithSigningServer("later.example", "ed25519:later", test.PrivateKeyB))
	otherJoin := member(other, spec.Join)
	stateBefore := room.CurrentState()
	join := member(later, spec.Join)
	stateJoined := room.CurrentState()
	leave := member(later, spec.Leave)
	stateLeft := room.CurrentState()

	output := func(ev *rstypes.HeaderedEvent, removes ...string) api.OutputEvent {
		return api.OutputEvent{Type: api.OutputTypeNewRoomEvent, NewRoomEvent: &api.OutputNewRoomEvent{
			Event: ev, AddsStateEventIDs: []string{ev.EventID()}, RemovesStateEventIDs: removes, SendAsServer: api.DoNotSendToOtherServers,
		}}
	}
	rewrite := func(state []*rstypes.HeaderedEvent) api.OutputEvent {
		out := output(otherJoin)
		out.NewRoomEvent.RewritesState = true
		out.NewRoomEvent.AddsStateEventIDs = nil
		for _, ev := range state {
			out.NewRoomEvent.AddsStateEventIDs = append(out.NewRoomEvent.AddsStateEventIDs, ev.EventID())
		}
		return out
	}
	joined, left := []string{"later.example", "other.example", "test"}, []string{"other.example", "test"}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		dsn, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		db, err := storage.NewDatabase(t.Context(), sqlutil.NewConnectionManager(nil, config.DatabaseOptions{}),
			&config.DatabaseOptions{ConnectionString: config.DataSource(dsn)},
			caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics),
			func(server spec.ServerName) bool { return server == "test" })
		require.NoError(t, err)
		rsAPI := &currentStateRoomserverAPI{storedEventsRoomserverAPI: storedEventsRoomserverAPI{events: room.Events()}}
		consumer := &OutputRoomEventConsumer{
			ctx: t.Context(), rsAPI: rsAPI, db: db, sticky: newStickyTracker(),
			cfg: &config.FederationAPI{Matrix: &config.Global{ServerName: "test"}},
		}
		// start begins with a host that the rewrite no longer has.
		start := func(current []*rstypes.HeaderedEvent) {
			t.Helper()
			require.NoError(t, db.PurgeRoom(t.Context(), room.ID))
			_, serr := db.UpdateRoom(t.Context(), room.ID, []types.JoinedHost{{MemberEventID: "$stale", ServerName: "stale.example"}}, nil, nil, false, 0)
			require.NoError(t, serr)
			rsAPI.current = current
		}
		requireServers := func(want []string, msg string) {
			t.Helper()
			hosts, herr := db.GetJoinedHosts(t.Context(), room.ID)
			require.NoError(t, herr)
			var names []string
			for _, host := range hosts {
				names = append(names, string(host.ServerName))
			}
			slices.Sort(names)
			require.Equal(t, want, names, msg)
		}

		// The first delivery failed before it was stored.
		start(stateLeft)
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateJoined)))
		requireServers(joined, "a server must get events until its leave is processed")
		require.True(t, deliverOutput(t, consumer, 1, output(leave, join.EventID())))
		requireServers(left, "the leave must still apply")

		start(stateJoined)
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateBefore)))
		requireServers(left, "a server must not get events before its join is processed")
		require.True(t, deliverOutput(t, consumer, 1, output(join)))
		requireServers(joined, "the join must still apply")

		// The rewrite itself removed the server, so no later event will.
		start(stateLeft)
		require.True(t, deliverOutput(t, consumer, 1, output(join)))
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateLeft)))
		requireServers(left, "a server which the rewrite removed must not get events")

		// The rewrite itself brought back a join which was removed before.
		start(stateJoined)
		require.True(t, deliverOutput(t, consumer, 1, output(join)))
		require.True(t, deliverOutput(t, consumer, 1, output(leave, join.EventID())))
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateJoined)))
		requireServers(joined, "a server which the rewrite restored must get events")

		// An earlier removal is stale even if the roomserver already
		// knows of a later leave whose output has not arrived yet.
		start(stateLeft)
		require.True(t, deliverOutput(t, consumer, 1, output(join)))
		require.True(t, deliverOutput(t, consumer, 1, output(leave, join.EventID())))
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateJoined)))
		requireServers(joined, "the restored join receives events until the next removal")
		require.True(t, deliverOutput(t, consumer, 1, output(leave, join.EventID())))
		requireServers(left, "the later removal must apply")

		// The first delivery was stored, and overtaken by a later event.
		start(stateLeft)
		require.True(t, deliverOutput(t, consumer, 1, rewrite(stateJoined)))
		require.True(t, deliverOutput(t, consumer, 1, output(leave, join.EventID())))
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateJoined)))
		requireServers(left, "a processed leave must not be undone")

		start(stateJoined)
		require.True(t, deliverOutput(t, consumer, 1, rewrite(stateBefore)))
		require.True(t, deliverOutput(t, consumer, 1, output(join)))
		require.True(t, deliverOutput(t, consumer, 2, rewrite(stateBefore)))
		requireServers(joined, "a processed join must not be undone")
	})
}
