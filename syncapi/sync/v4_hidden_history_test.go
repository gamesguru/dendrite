// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sync

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// hiddenHistoryRoomserverAPI also answers the erased user lookup of the
// history visibility filter.
type hiddenHistoryRoomserverAPI struct {
	mockRoomserverAPI
}

func (*hiddenHistoryRoomserverAPI) QueryErasedUsers(context.Context, []string) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}

// A room joined over federation has little more than the join delivered by
// sync; its history is backfilled and excluded from sync. When the client
// raises the timeline limit, the historical fetch replaces its timeline, so it
// must be marked limited with a prev_batch that reaches the history.
func TestHistoricalTimelineReachesHiddenHistory(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		type stored struct {
			ev         *rstypes.HeaderedEvent
			excluded   bool
			visibility gomatrixserverlib.HistoryVisibility
		}
		const (
			shared = gomatrixserverlib.HistoryVisibilityShared
			joined = gomatrixserverlib.HistoryVisibilityJoined
		)
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		r := test.NewRoom(t, alice)
		setup := append([]*rstypes.HeaderedEvent(nil), r.Events()...)
		before := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "before the invite"})
		invite := r.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(bob.ID))
		between := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "before the join"})
		join := r.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		after := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "after the join"})
		olderA := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "older delivered event"})
		olderB := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "delivered event before hidden gap"})
		hiddenGap := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "excluded event between delivered events"})
		newerA := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "newer event after hidden gap"})
		newerB := r.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "newest event after hidden gap"})

		history := make([]stored, 0, len(setup)+1)
		for _, ev := range setup {
			history = append(history, stored{ev, true, shared})
		}
		history = append(history, stored{before, true, shared})
		var delivered []stored
		var deliveredIDs []string
		for _, ev := range r.Events() {
			delivered = append(delivered, stored{ev, false, shared})
			deliveredIDs = append(deliveredIDs, ev.EventID())
		}

		// Events are stored in the given order, history after the join.
		tests := []struct {
			name        string
			events      []stored
			incremental bool
			want        []string
			wantLimited bool
			wantPaged   []*rstypes.HeaderedEvent
			limit       int
		}{
			{
				name:        "delivered message withheld by history visibility",
				events:      append([]stored{{between, false, joined}, {join, false, joined}}, history...),
				want:        []string{join.EventID()},
				wantLimited: true,
				wantPaged:   append([]*rstypes.HeaderedEvent{before}, setup...),
			},
			{
				name:        "history not backfilled yet",
				events:      []stored{{join, false, shared}},
				want:        []string{join.EventID()},
				wantLimited: true,
			},
			{
				name: "retained events arrive out of topology order",
				events: []stored{
					{join, false, shared},
					{hiddenGap, true, shared},
					{newerB, false, shared},
					{newerA, false, shared},
				},
				want:        []string{newerB.EventID(), newerA.EventID()},
				wantLimited: true,
				wantPaged:   []*rstypes.HeaderedEvent{hiddenGap, join},
			},
			{
				name: "limited timeline does not jump over an interleaved excluded gap",
				events: append(append([]stored(nil), history...),
					stored{join, false, shared}, stored{olderA, false, shared}, stored{olderB, false, shared},
					stored{hiddenGap, true, shared}, stored{newerA, false, shared}, stored{newerB, false, shared}),
				limit:       3,
				want:        []string{newerA.EventID(), newerB.EventID()},
				wantLimited: true,
				wantPaged:   []*rstypes.HeaderedEvent{hiddenGap, olderB},
			},
			{
				name:        "hidden events between invite and join",
				events:      append([]stored{{invite, false, shared}, {join, false, shared}, {between, true, shared}}, history...),
				want:        []string{join.EventID()},
				wantLimited: true,
				wantPaged:   append([]*rstypes.HeaderedEvent{between, invite, before}, setup...),
			},
			{
				name: "create delivered above hidden history",
				events: append([]stored{{setup[0], false, shared}, {join, false, shared}, {after, false, shared}, {before, true, shared}},
					history[1:len(setup)]...),
				want:        []string{join.EventID(), after.EventID()},
				wantLimited: true,
				wantPaged:   append([]*rstypes.HeaderedEvent{before}, setup...),
			},
			{
				name:        "only the create is visible above hidden history",
				events:      append([]stored{{setup[0], false, joined}, {between, false, joined}}, history[1:]...),
				want:        []string{},
				wantLimited: true,
				wantPaged:   append([]*rstypes.HeaderedEvent{before}, setup...),
			},
			{
				name:        "every delivered event withheld",
				events:      append([]stored{{between, false, joined}}, history...),
				want:        []string{},
				wantLimited: true,
				wantPaged:   append([]*rstypes.HeaderedEvent{between, before}, setup...),
			},
			{
				name:   "lone create with nothing hidden",
				events: []stored{{setup[0], false, shared}},
				want:   []string{setup[0].EventID()},
			},
			{
				name:   "whole room delivered",
				events: delivered,
				want:   deliveredIDs,
			},
			{
				name:        "incremental sync is unchanged",
				events:      append([]stored{{invite, false, shared}, {join, false, shared}}, history...),
				incremental: true,
				want:        []string{invite.EventID(), join.EventID()},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
				defer closeDB()
				cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
				db, err := storage.NewSyncServerDatasource(processCtx.Context(), cm, &cfg.SyncAPI.Database)
				require.NoError(t, err)
				ctx := t.Context()

				for _, s := range tt.events {
					// The consumer resolves the sender before it writes an event.
					sender, err := spec.NewUserID(string(s.ev.SenderID()), true)
					require.NoError(t, err)
					s.ev.UserID = *sender
					var addState []*rstypes.HeaderedEvent
					var addStateIDs []string
					if s.ev.StateKey() != nil {
						addState = []*rstypes.HeaderedEvent{s.ev}
						addStateIDs = []string{s.ev.EventID()}
					}
					_, err = db.WriteEvent(ctx, s.ev, addState, addStateIDs, nil, nil, s.excluded, s.visibility)
					require.NoError(t, err)
				}

				snapshot, err := db.NewDatabaseSnapshot(ctx)
				require.NoError(t, err)
				defer snapshot.Rollback() //nolint:errcheck
				to, err := snapshot.MaxStreamPositionForPDUs(ctx)
				require.NoError(t, err)

				var from *types.StreamingToken
				if tt.incremental {
					from = &types.StreamingToken{}
				}
				rp := &RequestPool{rsAPI: &hiddenHistoryRoomserverAPI{}}
				limit := tt.limit
				if limit == 0 {
					limit = 20
				}
				timeline, limited, anchor, _, err := rp.getTimelineEvents(
					ctx, snapshot, r.ID, bob.ID, limit, types.RoomStreamState{}, types.StreamingToken{PDUPosition: to}, from,
				)
				require.NoError(t, err)
				got := make([]string, 0, len(timeline))
				for _, ev := range timeline {
					got = append(got, ev.EventID)
				}
				require.Equal(t, tt.want, got)
				require.Equal(t, tt.wantLimited, limited)

				roomData := &types.SlidingRoomData{Timeline: timeline}
				rp.populatePrevBatch(ctx, snapshot, roomData, limited, anchor)
				if !tt.wantLimited {
					require.Empty(t, roomData.PrevBatch)
					return
				}

				// The token must page back through everything left out, without
				// repeating the timeline.
				token, err := types.NewTopologyTokenFromString(roomData.PrevBatch)
				require.NoError(t, err)
				page, _, _, err := snapshot.GetEventsInTopologicalRange(
					ctx, &token, &types.TopologyToken{}, r.ID, &synctypes.RoomEventFilter{Limit: 50}, true,
				)
				require.NoError(t, err)
				paged := make([]string, 0, len(page))
				for _, ev := range page {
					paged = append(paged, ev.EventID())
				}
				for _, ev := range tt.wantPaged {
					require.Contains(t, paged, ev.EventID())
				}
				for _, id := range got {
					require.NotContains(t, paged, id)
				}
			})
		}
	})
}
