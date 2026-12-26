package streams

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"

	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

type ReceiptStreamProvider struct {
	DefaultStreamProvider
}

func (p *ReceiptStreamProvider) Setup(
	ctx context.Context, snapshot storage.DatabaseTransaction,
) {
	p.DefaultStreamProvider.Setup(ctx, snapshot)

	p.latestMutex.Lock()
	defer p.latestMutex.Unlock()

	id, err := snapshot.MaxStreamPositionForReceipts(ctx)
	if err != nil {
		panic(err)
	}
	p.latest = id
}

func (p *ReceiptStreamProvider) CompleteSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
) types.StreamPosition {
	return p.IncrementalSync(ctx, snapshot, req, 0, p.LatestPosition(ctx))
}

func (p *ReceiptStreamProvider) IncrementalSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
	from, to types.StreamPosition,
) types.StreamPosition {
	var joinedRooms []string
	for roomID, membership := range req.Rooms {
		if membership == spec.Join {
			joinedRooms = append(joinedRooms, roomID)
		}
	}

	lastPos, receipts, err := snapshot.RoomReceiptsAfter(ctx, joinedRooms, from)
	if err != nil {
		req.Log.WithError(err).Error("p.DB.RoomReceiptsAfter failed")
		return from
	}

	if len(receipts) == 0 || lastPos == 0 {
		return to
	}

	// Group receipts by room, so we can create one ClientEvent for every room
	receiptsByRoom := make(map[string][]types.OutputReceiptEvent)
	for _, receipt := range receipts {
		// skip ignored user events
		if _, ok := req.IgnoredUsers.List[receipt.UserID]; ok {
			continue
		}
		// Don't send private read receipts to other users
		if receipt.Type == "m.read.private" && req.Device.UserID != receipt.UserID {
			continue
		}
		receiptsByRoom[receipt.RoomID] = append(receiptsByRoom[receipt.RoomID], receipt)
	}

	for roomID, receipts := range receiptsByRoom {
		// For a complete sync, make sure we're only including this room if
		// that room was present in the joined rooms.
		if from == 0 && !req.IsRoomPresent(roomID) {
			continue
		}

		jr, ok := req.Response.Rooms.Join[roomID]
		if !ok {
			jr = types.NewJoinResponse()
		}

		for _, content := range receiptContents(receipts) {
			ev := synctypes.ClientEvent{
				Type: spec.MReceipt,
			}
			ev.Content, err = json.Marshal(content)
			if err != nil {
				req.Log.WithError(err).Error("json.Marshal failed")
				return from
			}
			jr.Ephemeral.Events = append(jr.Ephemeral.Events, ev)
		}
		req.Response.Rooms.Join[roomID] = jr
	}

	return lastPos
}

// receiptContent is the content of an m.receipt event, which maps
// eventID -> receiptType -> userID -> {ts, thread_id}.
type receiptContent map[string]map[string]map[string]ReceiptTS

// receiptContents returns the contents of the receipt events to send for a room.
// That is a single event wherever possible, as some clients only read the first
// one. The format has no room for a user's receipts in different threads on the
// same event, so only those go into further events. The unthreaded receipt comes
// first, as MSC4102 prefers it, followed by the one for the main timeline.
func receiptContents(receipts []types.OutputReceiptEvent) []receiptContent {
	// In ascending order of precedence. Other threads are not in the list, so
	// their index of -1 puts them last.
	precedence := []string{"main", ""}
	slices.SortStableFunc(receipts, func(a, b types.OutputReceiptEvent) int {
		return cmp.Compare(slices.Index(precedence, b.ThreadID), slices.Index(precedence, a.ThreadID))
	})

	var contents []receiptContent
	for _, receipt := range receipts {
		i := slices.IndexFunc(contents, func(content receiptContent) bool {
			_, taken := content[receipt.EventID][receipt.Type][receipt.UserID]
			return !taken
		})
		if i == -1 {
			i = len(contents)
			contents = append(contents, receiptContent{})
		}
		content := contents[i]
		if content[receipt.EventID] == nil {
			content[receipt.EventID] = make(map[string]map[string]ReceiptTS)
		}
		if content[receipt.EventID][receipt.Type] == nil {
			content[receipt.EventID][receipt.Type] = make(map[string]ReceiptTS)
		}
		content[receipt.EventID][receipt.Type][receipt.UserID] = ReceiptTS{TS: receipt.Timestamp, ThreadID: receipt.ThreadID}
	}
	return contents
}

type ReceiptMRead struct {
	User map[string]ReceiptTS `json:"m.read"`
}

type ReceiptTS struct {
	ThreadID string         `json:"thread_id,omitempty"`
	TS       spec.Timestamp `json:"ts"`
}
