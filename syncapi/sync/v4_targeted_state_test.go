package sync

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"

	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

type targetedStateSnapshot struct {
	*mockSnapshot
}

func (s *targetedStateSnapshot) GetStateEventsForRoom(_ context.Context, roomID string, filter *synctypes.StateFilter) ([]*rstypes.HeaderedEvent, error) {
	var events []*rstypes.HeaderedEvent
	for _, event := range s.stateEvents[roomID] {
		if filter.Types == nil || hasString(*filter.Types, event.Type()) {
			events = append(events, event)
		}
	}
	return events, nil
}

type targetedStateRoomserver struct {
	mockRoomserverAPI
	request *roomserverAPI.QueryCurrentStateRequest
	missing *rstypes.HeaderedEvent
}

func (r *targetedStateRoomserver) QueryCurrentState(_ context.Context, req *roomserverAPI.QueryCurrentStateRequest, res *roomserverAPI.QueryCurrentStateResponse) error {
	r.request = req
	res.StateEvents = map[gomatrixserverlib.StateKeyTuple]*rstypes.HeaderedEvent{
		{EventType: "m.room.topic", StateKey: ""}: r.missing,
	}
	return nil
}

func TestFetchTargetedStateOnlyFallsBackForMissingTuples(t *testing.T) {
	roomID := "!test:localhost"
	snapshot := &targetedStateSnapshot{mockSnapshot: newMockSnapshot()}
	name := createMockStateEvent("m.room.name", "", `{"name":"room"}`)
	topic := createMockStateEvent("m.room.topic", "", `{"topic":"fallback"}`)
	snapshot.SetStateEvent(roomID, "m.room.name", "", name)
	rs := &targetedStateRoomserver{missing: topic}
	rp := &RequestPool{rsAPI: rs}

	got, err := rp.fetchTargetedState(context.Background(), snapshot, roomID, "@user:localhost", &types.RequiredStateConfig{
		Include: [][]string{{"m.room.name", ""}, {"m.room.topic", ""}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rs.request == nil {
		t.Fatal("expected roomserver fallback for the missing topic")
	}
	if len(rs.request.StateTuples) != 1 || rs.request.StateTuples[0] != (gomatrixserverlib.StateKeyTuple{EventType: "m.room.topic", StateKey: ""}) {
		t.Fatalf("fallback tuples = %#v, want only missing topic", rs.request.StateTuples)
	}
	if len(got) != 2 {
		t.Fatalf("got %d state events, want name plus fallback topic", len(got))
	}
}

func hasString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
