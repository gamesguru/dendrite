// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input_test

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
)

// A stored snapshot of a room that left partial state may omit the sender's
// join. The cited auth events fill that gap, but must not override an entry the
// snapshot does have.
func TestAuthAgainstIncompleteStateSnapshot(t *testing.T) {
	for _, banned := range []bool{false, true} {
		name := "missing join is filled from auth events"
		if banned {
			name = "ban in the snapshot still applies"
		}
		t.Run(name, func(t *testing.T) {
			withResyncRoomserver(t, func(ctx context.Context, rsAPI api.RoomserverInternalAPI, _ storage.Database) {
				alice := test.NewUser(t)
				bob := test.NewUser(t)
				room := test.NewRoom(t, alice)
				initial := stateEventIDs(room.CurrentState())
				join := room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{
					"membership": spec.Join,
				}, test.WithStateKey(bob.ID))
				require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events(), "test", "test", "test", nil, false))

				// The message is created while bob is still joined, so that it
				// cites the join. Its prev event is inserted before it.
				prev := room.CreateAndInsert(t, alice, "m.room.message", map[string]any{"body": "prev"})
				msg := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "hello"})
				require.Contains(t, msg.AuthEventIDs(), join.EventID())

				snapshot := initial
				if banned {
					ban := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{
						"membership": spec.Ban,
					}, test.WithStateKey(bob.ID))
					require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindOutlier, []*types.HeaderedEvent{ban}, "test", "test", "test", nil, false))
					snapshot = append(append([]string{}, initial...), ban.EventID())
				}

				// Store prev with a snapshot that lacks bob's join.
				require.NoError(t, api.SendInputRoomEvents(ctx, rsAPI, "test", []api.InputRoomEvent{{
					Kind: api.KindOld, Event: prev, Origin: "test",
					HasState: true, StateEventIDs: snapshot, SkipEventAuth: true,
				}}, false))

				roomID, err := spec.NewRoomID(room.ID)
				require.NoError(t, err)
				info, err := rsAPI.QueryRoomInfo(ctx, *roomID)
				require.NoError(t, err)
				require.NoError(t, rsAPI.SetRoomPartialState(ctx, info.RoomNID, join.EventID(), "test", []string{"test"}, 0))
				_, err = rsAPI.ClearRoomPartialState(ctx, info.RoomNID)
				require.NoError(t, err)

				before := &api.QueryStateAfterEventsResponse{}
				require.NoError(t, rsAPI.QueryStateAfterEvents(ctx, &api.QueryStateAfterEventsRequest{
					RoomID: room.ID, PrevEventIDs: msg.PrevEventIDs(),
				}, before))
				require.True(t, before.StateIncomplete)
				require.NotContains(t, stateEventIDs(before.StateEvents), join.EventID())

				err = api.SendEvents(ctx, rsAPI, api.KindNew, []*types.HeaderedEvent{msg}, "test", "test", "test", nil, false)
				if banned {
					assert.ErrorContains(t, err, "stateBeforeEvent")
				} else {
					assert.NoError(t, err)
				}
			})
		})
	}
}
