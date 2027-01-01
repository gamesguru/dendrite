package streams

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type receiptSnapshot struct {
	storage.DatabaseTransaction
	receipts []types.OutputReceiptEvent
}

func (s receiptSnapshot) RoomReceiptsAfter(context.Context, []string, types.StreamPosition) (types.StreamPosition, []types.OutputReceiptEvent, error) {
	return 10, s.receipts, nil
}

func TestReceiptSyncPreservesThreadAndPrivacy(t *testing.T) {
	snapshot := receiptSnapshot{receipts: []types.OutputReceiptEvent{
		{RoomID: "!room:test", UserID: "@alice:test", EventID: "$same", Type: "m.read", ThreadID: "", Timestamp: 1},
		{RoomID: "!room:test", UserID: "@alice:test", EventID: "$same", Type: "m.read", ThreadID: "main", Timestamp: 2},
		{RoomID: "!room:test", UserID: "@alice:test", EventID: "$reply", Type: "m.read.private", ThreadID: "$root", Timestamp: 3},
		{RoomID: "!room:test", UserID: "@bob:test", EventID: "$other", Type: "m.read.private", ThreadID: "$root", Timestamp: 4},
	}}
	for _, user := range []string{"@alice:test", "@bob:test"} {
		t.Run(user, func(t *testing.T) {
			req := &types.SyncRequest{Device: &userapi.Device{UserID: user}, Rooms: map[string]string{"!room:test": "join"}, Response: types.NewResponse()}
			provider := &ReceiptStreamProvider{}
			require.Equal(t, types.StreamPosition(10), provider.IncrementalSync(t.Context(), snapshot, req, 0, 10))
			events := req.Response.Rooms.Join["!room:test"].Ephemeral.Events
			// Only the receipts that clash on $same need a second event.
			require.Len(t, events, 2)
			found := map[string]int{}
			for _, event := range events {
				var content map[string]map[string]map[string]ReceiptTS
				require.NoError(t, json.Unmarshal(event.Content, &content))
				for _, receiptTypes := range content {
					for receiptType, users := range receiptTypes {
						for userID, receipt := range users {
							if receiptType == "m.read.private" {
								require.Equal(t, user, userID)
							}
							found[receipt.ThreadID]++
						}
					}
				}
			}
			require.Equal(t, map[string]int{"": 1, "main": 1, "$root": 1}, found)
		})
	}
}

// Some clients only read the first receipt event of a room, so splitting a
// user's old unthreaded receipt from their newer one for the main timeline makes
// the room look unread to them.
func TestReceiptSyncSendsOneEventPerRoom(t *testing.T) {
	const roomID, alice = "!room:test", "@alice:test"
	for name, tc := range map[string]struct {
		receipts []types.OutputReceiptEvent
		want     []string
	}{
		"receipts on different events share one": {
			receipts: []types.OutputReceiptEvent{
				{RoomID: roomID, UserID: alice, EventID: "$new", Type: "m.read", ThreadID: "main", Timestamp: 2},
				{RoomID: roomID, UserID: alice, EventID: "$old", Type: "m.read", Timestamp: 1},
				{RoomID: roomID, UserID: "@bob:test", EventID: "$new", Type: "m.read", ThreadID: "$root", Timestamp: 3},
			},
			want: []string{`{
				"$new": {"m.read": {"@alice:test": {"thread_id": "main", "ts": 2}, "@bob:test": {"thread_id": "$root", "ts": 3}}},
				"$old": {"m.read": {"@alice:test": {"ts": 1}}}
			}`},
		},
		"unthreaded receipt goes first in a clash": {
			receipts: []types.OutputReceiptEvent{
				{RoomID: roomID, UserID: alice, EventID: "$same", Type: "m.read", ThreadID: "$root", Timestamp: 3},
				{RoomID: roomID, UserID: alice, EventID: "$same", Type: "m.read", ThreadID: "main", Timestamp: 2},
				{RoomID: roomID, UserID: alice, EventID: "$same", Type: "m.read", Timestamp: 1},
			},
			want: []string{
				`{"$same": {"m.read": {"@alice:test": {"ts": 1}}}}`,
				`{"$same": {"m.read": {"@alice:test": {"thread_id": "main", "ts": 2}}}}`,
				`{"$same": {"m.read": {"@alice:test": {"thread_id": "$root", "ts": 3}}}}`,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			req := &types.SyncRequest{Device: &userapi.Device{UserID: alice}, Rooms: map[string]string{roomID: "join"}, Response: types.NewResponse()}
			provider := &ReceiptStreamProvider{}
			require.Equal(t, types.StreamPosition(10), provider.IncrementalSync(t.Context(), receiptSnapshot{receipts: tc.receipts}, req, 0, 10))
			events := req.Response.Rooms.Join[roomID].Ephemeral.Events
			require.Len(t, events, len(tc.want))
			for i, want := range tc.want {
				require.Equal(t, "m.receipt", events[i].Type)
				require.JSONEq(t, want, string(events[i].Content))
			}
		})
	}
}
