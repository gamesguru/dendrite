package consumers

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/userapi/storage"
)

type notificationDepthWalkDB struct {
	storage.UserDatabase
	depths   map[string]int64
	progress map[string][]byte
	batches  []int
}

func newNotificationDepthWalkDB() *notificationDepthWalkDB {
	return &notificationDepthWalkDB{
		depths:   make(map[string]int64),
		progress: make(map[string][]byte),
	}
}

func (d *notificationDepthWalkDB) NotificationEventDepths(_ context.Context, _ string, eventIDs []string) (map[string]int64, error) {
	depths := make(map[string]int64)
	for _, eventID := range eventIDs {
		if eventDepth, ok := d.depths[eventID]; ok {
			depths[eventID] = eventDepth
		}
	}
	return depths, nil
}

func (d *notificationDepthWalkDB) StoreNotificationDepthCheckpoints(_ context.Context, _ string, depths map[string]int64) error {
	d.batches = append(d.batches, len(depths))
	for eventID, eventDepth := range depths {
		d.depths[eventID] = eventDepth
	}
	return nil
}

func (d *notificationDepthWalkDB) NotificationDepthWalkProgress(_ context.Context, _, eventID string) ([]byte, error) {
	return append([]byte(nil), d.progress[eventID]...), nil
}

func (d *notificationDepthWalkDB) StoreNotificationDepthWalkProgress(_ context.Context, _, eventID string, progress []byte) error {
	d.progress[eventID] = append([]byte(nil), progress...)
	return nil
}

func (d *notificationDepthWalkDB) DeleteNotificationDepthWalkProgress(_ context.Context, _, eventID string) error {
	delete(d.progress, eventID)
	return nil
}

type notificationDepthWalkRoomserver struct {
	rsapi.UserRoomserverAPI
	events map[string]*types.HeaderedEvent
	// queries counts lookups per event ID, if set.
	queries map[string]int
}

func (r *notificationDepthWalkRoomserver) QueryEventsByID(_ context.Context, req *rsapi.QueryEventsByIDRequest, res *rsapi.QueryEventsByIDResponse) error {
	for _, eventID := range req.EventIDs {
		if r.queries != nil {
			r.queries[eventID]++
		}
		if event, ok := r.events[eventID]; ok {
			res.Events = append(res.Events, event)
		}
	}
	return nil
}

func makeNotificationDepthChain(t *testing.T, count int, room *test.Room, user *test.User, rootID string) ([]*types.HeaderedEvent, *types.HeaderedEvent) {
	t.Helper()
	events := make([]*types.HeaderedEvent, 0, count)
	prevID := rootID
	for i := range count {
		event := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": fmt.Sprintf("chain-%d", i)},
			test.WithDepth(1), test.WithPrevEvents(prevID))
		events = append(events, event)
		prevID = event.EventID()
	}
	return events, events[len(events)-1]
}

func TestNotificationRoomDepthResumesLongHistory(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	root := room.Events()[len(room.Events())-1]
	const rootDepth = int64(20)
	db := newNotificationDepthWalkDB()
	db.depths[root.EventID()] = rootDepth

	const chainLength = maxNotificationDepthWork*2 + 8
	chain, tip := makeNotificationDepthChain(t, chainLength, room, user, root.EventID())
	roomserver := &notificationDepthWalkRoomserver{events: make(map[string]*types.HeaderedEvent, len(chain))}
	for _, event := range chain {
		roomserver.events[event.EventID()] = event
	}
	target := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "target"},
		test.WithDepth(1), test.WithPrevEvents(tip.EventID()))
	consumer := OutputRoomEventConsumer{db: db, rsAPI: roomserver}

	var got int64
	var err error
	attempts := 0
	for ; attempts < 8; attempts++ {
		got, err = consumer.notificationRoomDepth(t.Context(), target)
		if err == nil {
			break
		}
		require.ErrorContains(t, err, "saved progress for retry")
	}
	require.NoError(t, err)
	require.GreaterOrEqual(t, attempts, 2, "the long ancestry should require several resumed attempts")
	require.Equal(t, rootDepth+chainLength+1, got)
	require.Empty(t, db.progress, "completed walks should remove their continuation")
	require.Greater(t, len(db.batches), 1, "checkpoints should be flushed in bounded batches")
	for _, batchSize := range db.batches {
		require.LessOrEqual(t, batchSize, maxNotificationDepthCheckpointBatch)
	}
}

func TestNotificationRoomDepthRechecksMissingBranchOnRetry(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	root := room.Events()[len(room.Events())-1]
	const rootDepth = int64(20)
	db := newNotificationDepthWalkDB()
	db.depths[root.EventID()] = rootDepth

	chain, tip := makeNotificationDepthChain(t, 4, room, user, root.EventID())
	roomserver := &notificationDepthWalkRoomserver{events: make(map[string]*types.HeaderedEvent, len(chain)+2)}
	for _, event := range chain {
		roomserver.events[event.EventID()] = event
	}
	latePredecessor := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "late predecessor"},
		test.WithDepth(rootDepth+int64(len(chain))+10), test.WithPrevEvents(root.EventID()))
	missingEventID := latePredecessor.EventID()
	merge := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "merge"},
		test.WithDepth(1), test.WithPrevEvents(missingEventID, tip.EventID()))
	roomserver.events[merge.EventID()] = merge
	target := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "target"},
		test.WithDepth(1), test.WithPrevEvents(merge.EventID()))
	consumer := OutputRoomEventConsumer{db: db, rsAPI: roomserver}

	_, err := consumer.notificationRoomDepth(t.Context(), target)
	require.ErrorContains(t, err, "saved progress for retry")

	roomserver.events[missingEventID] = latePredecessor
	got, err := consumer.notificationRoomDepth(t.Context(), target)
	require.NoError(t, err)
	require.Equal(t, rootDepth+int64(len(chain))+12, got,
		"a predecessor found on retry must contribute its depth before the merge is finalized")
}

// A predecessor of the event itself which turns up on recheck can have a long
// history. Walking it must keep its progress across further retries.
func TestNotificationRoomDepthKeepsProgressAfterRecoveringDirectPredecessor(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	root := room.Events()[len(room.Events())-1]
	const rootDepth = int64(20)
	db := newNotificationDepthWalkDB()
	db.depths[root.EventID()] = rootDepth

	const chainLength = maxNotificationDepthWork + 8
	chain, late := makeNotificationDepthChain(t, chainLength, room, user, root.EventID())
	roomserver := &notificationDepthWalkRoomserver{
		events:  make(map[string]*types.HeaderedEvent, len(chain)),
		queries: make(map[string]int),
	}
	for _, event := range chain[:len(chain)-1] {
		roomserver.events[event.EventID()] = event
	}
	target := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "target"},
		test.WithDepth(1), test.WithPrevEvents(late.EventID(), root.EventID()))
	consumer := OutputRoomEventConsumer{db: db, rsAPI: roomserver}

	_, err := consumer.notificationRoomDepth(t.Context(), target)
	require.ErrorContains(t, err, "saved progress for retry")
	roomserver.events[late.EventID()] = late

	var got int64
	for attempt := 0; attempt < 8; attempt++ {
		got, err = consumer.notificationRoomDepth(t.Context(), target)
		if err == nil {
			break
		}
		require.ErrorContains(t, err, "saved progress for retry")
	}
	require.NoError(t, err)
	require.Equal(t, rootDepth+chainLength+1, got)
	for eventID, count := range roomserver.queries {
		want := 1
		if eventID == late.EventID() {
			want = 3 // the first miss, the recheck, then the walk into it
		}
		require.Equal(t, want, count, "progress was lost: event %s was walked again", eventID)
	}
}

func TestNotificationRoomDepthKeepsMissingBranchAcrossRetry(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	root := room.Events()[len(room.Events())-1]
	const rootDepth = int64(20)
	db := newNotificationDepthWalkDB()
	db.depths[root.EventID()] = rootDepth

	const chainLength = maxNotificationDepthWork + 8
	chain, tip := makeNotificationDepthChain(t, chainLength, room, user, root.EventID())
	roomserver := &notificationDepthWalkRoomserver{events: make(map[string]*types.HeaderedEvent, len(chain)+1)}
	for _, event := range chain {
		roomserver.events[event.EventID()] = event
	}
	const missingEventID = "$missing-predecessor"
	merge := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "nested merge"},
		test.WithDepth(1), test.WithPrevEvents(missingEventID, tip.EventID()))
	roomserver.events[merge.EventID()] = merge
	target := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "target"},
		test.WithDepth(1), test.WithPrevEvents(merge.EventID()))
	consumer := OutputRoomEventConsumer{db: db, rsAPI: roomserver}

	_, err := consumer.notificationRoomDepth(t.Context(), target)
	require.ErrorContains(t, err, "saved progress for retry")
	var progress notificationDepthWalk
	require.NoError(t, json.Unmarshal(db.progress[target.EventID()], &progress))
	var savedMerge *notificationDepthFrame
	for i := range progress.Stack {
		if progress.Stack[i].EventID == merge.EventID() {
			savedMerge = &progress.Stack[i]
			break
		}
	}
	require.NotNil(t, savedMerge)
	require.True(t, savedMerge.Incomplete, "missing ancestry must survive the retry")
	require.NotContains(t, db.depths, merge.EventID(), "incomplete depths must not be checkpointed")

	var got int64
	for attempt := 0; attempt < 4; attempt++ {
		got, err = consumer.notificationRoomDepth(t.Context(), target)
		if err == nil {
			break
		}
		require.ErrorContains(t, err, "saved progress for retry")
	}
	require.NoError(t, err)
	require.Equal(t, rootDepth+chainLength+2, got, "the deeper resolvable branch must set the fallback depth")
	require.NotContains(t, db.depths, merge.EventID(), "an incomplete result must not become a checkpoint after retry")
	require.Empty(t, db.progress, "completed walks should remove their continuation")
}

// Every descendant of a missing event is incomplete and has no checkpoint. A
// later branch which joins that history must reuse results from earlier retries.
func TestNotificationRoomDepthReusesSharedIncompleteHistory(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	db := newNotificationDepthWalkDB()

	const chainLength = maxNotificationDepthWork + 8
	shared, sharedTip := makeNotificationDepthChain(t, chainLength, room, user, "$missing-predecessor")
	side, sideTip := makeNotificationDepthChain(t, chainLength, room, user, sharedTip.EventID())
	roomserver := &notificationDepthWalkRoomserver{
		events:  make(map[string]*types.HeaderedEvent, 2*chainLength),
		queries: make(map[string]int),
	}
	for _, events := range [][]*types.HeaderedEvent{shared, side} {
		for _, event := range events {
			roomserver.events[event.EventID()] = event
		}
	}
	// The shared chain is walked first and finishes before the side chain
	// reaches it, in a later attempt.
	target := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "target"},
		test.WithDepth(1), test.WithPrevEvents(sharedTip.EventID(), sideTip.EventID()))
	consumer := OutputRoomEventConsumer{db: db, rsAPI: roomserver}

	var got int64
	var err error
	for attempt := 0; attempt < 6; attempt++ {
		got, err = consumer.notificationRoomDepth(t.Context(), target)
		if err == nil {
			break
		}
		require.ErrorContains(t, err, "saved progress for retry")
	}
	require.NoError(t, err)
	require.Equal(t, int64(2*chainLength+1), got)
	for eventID, count := range roomserver.queries {
		want := 1
		if eventID == "$missing-predecessor" {
			want = 2 // initial miss and the required retry recheck
		}
		require.Equal(t, want, count, "unexpected repeated walk for event %s", eventID)
	}
	require.Empty(t, db.depths, "incomplete depths must not be checkpointed")
	require.Empty(t, db.progress, "completed walks should remove their continuation")
}
