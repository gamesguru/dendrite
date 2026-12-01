package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/userapi/producers"
	"codefloe.com/pat-s/zendrite/userapi/storage"
)

type failingNotificationStore struct{ storage.UserDatabase }

func (failingNotificationStore) StoreNotificationEvent(context.Context, string, string, string, uint64, int64, int64) ([]string, error) {
	return nil, errors.New("notification event storage failed")
}

func (failingNotificationStore) NotificationEventDepths(context.Context, string, []string) (map[string]int64, error) {
	return nil, nil
}

func (failingNotificationStore) StoreNotificationDepthCheckpoints(context.Context, string, map[string]int64) error {
	return nil
}

func (failingNotificationStore) NotificationDepthWalkProgress(context.Context, string, string) ([]byte, error) {
	return nil, nil
}

func (failingNotificationStore) StoreNotificationDepthWalkProgress(context.Context, string, string, []byte) error {
	return nil
}

func (failingNotificationStore) DeleteNotificationDepthWalkProgress(context.Context, string, string) error {
	return nil
}

type retryCopyRoomserver struct {
	rsapi.UserRoomserverAPI
	currentStateCalls int
	events            []*types.HeaderedEvent
}

func (r *retryCopyRoomserver) QueryMembershipsForRoom(context.Context, *rsapi.QueryMembershipsForRoomRequest, *rsapi.QueryMembershipsForRoomResponse) error {
	return nil
}

func (r *retryCopyRoomserver) QueryEventsByID(_ context.Context, req *rsapi.QueryEventsByIDRequest, res *rsapi.QueryEventsByIDResponse) error {
	for _, event := range r.events {
		for _, eventID := range req.EventIDs {
			if event.EventID() == eventID {
				res.Events = append(res.Events, event)
			}
		}
	}
	return nil
}

func (r *retryCopyRoomserver) JoinedUserCount(context.Context, string) (int, error) { return 0, nil }

func (r *retryCopyRoomserver) QueryCurrentState(context.Context, *rsapi.QueryCurrentStateRequest, *rsapi.QueryCurrentStateResponse) error {
	r.currentStateCalls++
	if r.currentStateCalls == 1 {
		return errors.New("predecessor state unavailable")
	}
	return nil
}

// threadRoomserver serves a two-member room for push rule evaluation.
type threadRoomserver struct {
	rsapi.UserRoomserverAPI
	member      synctypes.ClientEvent
	events      []*types.HeaderedEvent
	eventsError error
}

func (r *threadRoomserver) QueryEventsByID(_ context.Context, req *rsapi.QueryEventsByIDRequest, res *rsapi.QueryEventsByIDResponse) error {
	if r.eventsError != nil {
		return r.eventsError
	}
	for _, event := range r.events {
		for _, eventID := range req.EventIDs {
			if event.EventID() == eventID {
				res.Events = append(res.Events, event)
			}
		}
	}
	return nil
}

func (r *threadRoomserver) QueryMembershipsForRoom(_ context.Context, _ *rsapi.QueryMembershipsForRoomRequest, res *rsapi.QueryMembershipsForRoomResponse) error {
	res.JoinEvents = []synctypes.ClientEvent{r.member}
	return nil
}

func (r *threadRoomserver) JoinedUserCount(context.Context, string) (int, error) { return 2, nil }

func (r *threadRoomserver) QueryCurrentState(_ context.Context, _ *rsapi.QueryCurrentStateRequest, res *rsapi.QueryCurrentStateResponse) error {
	return nil
}

func (r *threadRoomserver) QueryUserIDForSender(_ context.Context, _ spec.RoomID, sender spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(sender), true)
}

func (r *threadRoomserver) QuerySenderIDForUser(_ context.Context, _ spec.RoomID, user spec.UserID) (*spec.SenderID, error) {
	sender := spec.SenderID(user.String())
	return &sender, nil
}

type capturePublisher struct{ msgs []*nats.Msg }

func (p *capturePublisher) PublishMsg(msg *nats.Msg, _ ...nats.PubOpt) (*nats.PubAck, error) {
	p.msgs = append(p.msgs, msg)
	return &nats.PubAck{}, nil
}

// TestThreadReplyCountedInThread checks that the counts published for a new
// thread reply already attribute it to its thread.
func TestThreadReplyCountedInThread(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := mustCreateDatabase(t, dbType)
		defer closeDB()
		alice, bob := test.NewUser(t), test.NewUser(t)
		room := test.NewRoom(t, alice)
		room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		root := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"msgtype": "m.text", "body": "root"})
		reply := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{
			"msgtype": "m.text", "body": "reply", "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": root.EventID()},
		})
		stateKey := alice.ID
		member := synctypes.ClientEvent{Type: spec.MRoomMember, StateKey: &stateKey, Content: []byte(`{"membership":"join"}`)}

		publisher := &capturePublisher{}
		cfg := &config.UserAPI{Matrix: &config.Global{ServerName: "test"}}
		consumer := OutputRoomEventConsumer{
			cfg: cfg, db: db, rsAPI: &threadRoomserver{member: member, events: room.Events()},
			syncProducer: producers.NewSyncAPI(db, publisher, "client", "notifications"),
		}
		for i, event := range []*types.HeaderedEvent{root, reply} {
			require.NoError(t, consumer.processMessage(t.Context(), event, uint64(i+1)))
		}

		var last eventutil.NotificationData
		for _, msg := range publisher.msgs {
			if msg.Subject == "notifications" && msg.Header.Get("user_id") == alice.ID {
				require.NoError(t, json.Unmarshal(msg.Data, &last))
			}
		}
		require.Equal(t, 2, last.UnreadNotificationCount)
		main, threads := last.SplitByThread()
		require.Equal(t, 1, main.UnreadNotificationCount, "the root is in the main timeline")
		require.Equal(t, map[string]eventutil.ThreadNotificationCounts{root.EventID(): {UnreadNotificationCount: 1}}, threads)

		// When the event's thread cannot be resolved, its stored notification
		// is still published, counted in the main timeline.
		consumer.rsAPI = &threadRoomserver{member: member, events: room.Events(), eventsError: errors.New("roomserver unavailable")}
		reference := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{
			"msgtype": "m.text", "body": "see above", "m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": root.EventID()},
		})
		publisher.msgs = nil
		require.Error(t, consumer.processMessage(t.Context(), reference, 3))
		require.NotEmpty(t, publisher.msgs)
		require.NoError(t, json.Unmarshal(publisher.msgs[len(publisher.msgs)-1].Data, &last))
		require.Equal(t, 3, last.UnreadNotificationCount)
	})
}

func TestProcessMessageRetriesWhenPushRuleCopyAndLaterStepFail(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	join := room.CreateAndInsert(t, user, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(user.ID))

	rsAPI := &retryCopyRoomserver{events: room.Events()}
	consumer := OutputRoomEventConsumer{
		cfg:   &config.UserAPI{Matrix: &config.Global{ServerName: "test"}},
		db:    failingNotificationStore{},
		rsAPI: rsAPI,
	}

	err := consumer.processMessage(t.Context(), join, 1)
	require.ErrorIs(t, err, errRetryPushRuleCopy)
	require.ErrorContains(t, err, "notification event storage failed")
}

type parentDepthRoomserver struct {
	rsapi.UserRoomserverAPI
	parent *types.HeaderedEvent
}

func (r *parentDepthRoomserver) QueryEventsByID(_ context.Context, req *rsapi.QueryEventsByIDRequest, res *rsapi.QueryEventsByIDResponse) error {
	for _, eventID := range req.EventIDs {
		if eventID == r.parent.EventID() {
			res.Events = append(res.Events, r.parent)
		}
	}
	return nil
}

// A remote depth reset can make a child claim a depth below its stored parent.
// Notification ordering must lift it above the parent, as sync's topology does.
func TestNotificationRoomDepthLiftsAboveParents(t *testing.T) {
	user := test.NewUser(t)
	room := test.NewRoom(t, user)
	parent := room.CreateAndInsert(t, user, "m.room.message", map[string]any{"body": "parent"}, test.WithDepth(1000))
	child := room.CreateEvent(t, user, "m.room.message", map[string]any{"body": "child"},
		test.WithDepth(1), test.WithPrevEvents(parent.EventID()))

	test.WithAllDatabases(t, func(t *testing.T, backend test.DBType) {
		db, cleanup := mustCreateDatabase(t, backend)
		defer cleanup()
		_, err := db.StoreNotificationEvent(t.Context(), room.ID, parent.EventID(), "main", 1, 2000, 0)
		require.NoError(t, err)
		consumer := OutputRoomEventConsumer{db: db, rsAPI: &parentDepthRoomserver{parent: parent}}
		depth, err := consumer.notificationRoomDepth(t.Context(), child)
		require.NoError(t, err)
		require.Equal(t, int64(2001), depth, "the child must sort after its parent's effective depth")
	})
}
