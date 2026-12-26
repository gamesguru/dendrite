package shared_test

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type repairedJoinRoomserverAPI struct {
	api.SyncRoomserverAPI
}

func (repairedJoinRoomserverAPI) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

func repairedStateEvent(ev *rstypes.HeaderedEvent) *rstypes.HeaderedEvent {
	c := *ev
	c.StateKeyResolved = c.StateKey()
	return &c
}

func TestRepairedJoinIsDeliveredIncrementally(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, cleanup := newSyncDB(t, dbType)
		defer cleanup()
		ctx := context.Background()
		alice := test.NewUser(t)
		bob := test.NewUser(t)
		room := test.NewRoom(t, alice)
		invite := room.CreateAndInsert(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(bob.ID))
		for _, ev := range room.Events() {
			var adds []*rstypes.HeaderedEvent
			var ids []string
			if ev.StateKey() != nil {
				ev = repairedStateEvent(ev)
				adds = []*rstypes.HeaderedEvent{ev}
				ids = []string{ev.EventID()}
			}
			_, err := db.WriteEvent(ctx, ev, adds, ids, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}
		snapshot, err := db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		oldPos, err := snapshot.MaxStreamPositionForPDUs(ctx)
		require.NoError(t, err)
		require.NoError(t, snapshot.Rollback())

		join := repairedStateEvent(room.CreateEvent(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID)))
		var repaired []*rstypes.HeaderedEvent
		for _, ev := range room.CurrentState() {
			if ev.EventID() != invite.EventID() {
				repaired = append(repaired, repairedStateEvent(ev))
			}
		}
		repaired = append(repaired, join)

		newPos, err := db.RepairRoomStateWithJoins(ctx, room.ID, invite.EventID(), repaired)
		require.NoError(t, err)
		require.Greater(t, newPos, oldPos)

		// Retrying after the repair committed must still provide a position for
		// the consumer to advance to if its earlier notification was lost.
		retryPos, err := db.RepairRoomStateWithJoins(ctx, room.ID, invite.EventID(), repaired)
		require.NoError(t, err)
		require.GreaterOrEqual(t, retryPos, newPos)

		snapshot, err = db.NewDatabaseSnapshot(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, snapshot.Rollback()) }()
		maxPos, err := snapshot.MaxStreamPositionForPDUs(ctx)
		require.NoError(t, err)
		require.GreaterOrEqual(t, maxPos, newPos)
		device := &userapi.Device{UserID: bob.ID, ID: "test"}
		filter := synctypes.DefaultStateFilter()
		deltas, _, err := snapshot.GetStateDeltas(ctx, device, types.Range{From: oldPos, To: newPos}, bob.ID, &filter, repairedJoinRoomserverAPI{})
		require.NoError(t, err)
		require.Len(t, deltas, 1)
		require.Equal(t, room.ID, deltas[0].RoomID)
		require.Equal(t, spec.Join, deltas[0].Membership)
		require.True(t, deltas[0].NewlyJoined)
		require.Contains(t, eventIDs(deltas[0].StateEvents), join.EventID())
	})
}

// Memberships are stored under the user ID, which is not the state key in rooms
// with pseudo IDs. Retrying a repair must find the join there too.
func TestRetriedRepairFindsJoinByResolvedUserID(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, cleanup := newSyncDB(t, dbType)
		defer cleanup()
		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		create := repairedStateEvent(room.Events()[0])
		_, err := db.WriteEvent(t.Context(), create, []*rstypes.HeaderedEvent{create}, []string{create.EventID()}, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
		require.NoError(t, err)

		var repaired []*rstypes.HeaderedEvent
		userID := "@resolved:test"
		for _, ev := range room.CurrentState() {
			ev = repairedStateEvent(ev)
			if ev.Type() == spec.MRoomMember {
				ev.StateKeyResolved = &userID
			}
			repaired = append(repaired, ev)
		}
		pos, err := db.RepairRoomStateWithJoins(t.Context(), room.ID, create.EventID(), repaired)
		require.NoError(t, err)
		require.Positive(t, pos)
		retryPos, err := db.RepairRoomStateWithJoins(t.Context(), room.ID, create.EventID(), repaired)
		require.NoError(t, err)
		require.Equal(t, pos, retryPos)
	})
}

func eventIDs(events []*rstypes.HeaderedEvent) []string {
	ids := make([]string, len(events))
	for i, ev := range events {
		ids[i] = ev.EventID()
	}
	return ids
}
