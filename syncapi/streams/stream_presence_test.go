// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package streams

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type presenceSnapshot struct {
	storage.DatabaseTransaction
	updates map[string]*types.PresenceInternal
	current map[string]*types.PresenceInternal
	joined  map[string][]string
}

func (s presenceSnapshot) AllJoinedUsersInRoom(context.Context, []string) (map[string][]string, error) {
	return s.joined, nil
}

func (s presenceSnapshot) ActivePresenceForUser(context.Context, spec.Timestamp, string, []string) (map[string]*types.PresenceInternal, error) {
	return s.updates, nil
}

func TestCompletePresenceUsesSnapshotMembership(t *testing.T) {
	const local, remote, room = "@local:test", "@remote:example.org", "!room:test"
	n := notifier.NewNotifier(nil)
	provider := &PresenceStreamProvider{notifier: n}
	req := &types.SyncRequest{Device: &userapi.Device{UserID: local}, Response: types.NewResponse()}
	req.Filter.Presence.Limit = 10
	joined := types.NewJoinResponse()
	stateKey := local
	joined.State.Events = append(joined.State.Events, synctypes.ClientEvent{
		Type: spec.MRoomMember, StateKey: &stateKey, Content: spec.RawJSON(`{"membership":"join"}`),
	})
	req.Response.Rooms.Join[room] = joined
	page := presenceSnapshot{
		updates: map[string]*types.PresenceInternal{remote: {UserID: remote, ClientFields: types.PresenceClientResponse{Presence: "online"}}},
		joined:  map[string][]string{room: {local, remote}},
	}
	provider.CompleteSync(t.Context(), page, req)
	require.Len(t, req.Response.Presence.Events, 1)
	require.Equal(t, remote, req.Response.Presence.Events[0].Sender)
}

// The query for a complete sync already checks sharing in the snapshot, so a
// stale notifier must not drop its results, even if the response does not show
// our own join as new.
func TestCompletePresenceTrustsSnapshotQuery(t *testing.T) {
	const local, remote = "@local:test", "@remote:example.org"
	provider := &PresenceStreamProvider{notifier: notifier.NewNotifier(nil)}
	req := &types.SyncRequest{Device: &userapi.Device{UserID: local}, Response: types.NewResponse()}
	req.Filter.Presence.Limit = 10
	page := presenceSnapshot{
		updates: map[string]*types.PresenceInternal{remote: {UserID: remote, StreamPos: 1, ClientFields: types.PresenceClientResponse{Presence: "online"}}},
	}
	provider.CompleteSync(t.Context(), page, req)
	require.Len(t, req.Response.Presence.Events, 1)
	require.Equal(t, remote, req.Response.Presence.Events[0].Sender)
}

func TestIncrementalPresenceSkipsMembersAfterLeave(t *testing.T) {
	const local, remote, room = "@local:test", "@remote:example.org", "!room:test"
	provider := &PresenceStreamProvider{notifier: notifier.NewNotifier(nil)}
	req := &types.SyncRequest{Device: &userapi.Device{UserID: local}, Response: types.NewResponse()}
	joined := types.NewJoinResponse()
	stateKey := local
	joined.State.Events = append(joined.State.Events, synctypes.ClientEvent{
		Type: spec.MRoomMember, StateKey: &stateKey, Content: spec.RawJSON(`{"membership":"join"}`),
	})
	req.Response.Rooms.Join[room] = joined
	page := presenceSnapshot{
		updates: map[string]*types.PresenceInternal{},
		current: map[string]*types.PresenceInternal{
			remote: {UserID: remote, ClientFields: types.PresenceClientResponse{Presence: "online"}},
		},
		// The presence snapshot was taken after the requester left.
		joined: map[string][]string{room: {remote}},
	}
	provider.IncrementalSync(t.Context(), page, req, 1, 2)
	require.Empty(t, req.Response.Presence.Events)
}

func (s presenceSnapshot) PresenceAfter(context.Context, types.StreamPosition, synctypes.EventFilter) (map[string]*types.PresenceInternal, error) {
	return s.updates, nil
}

func (s presenceSnapshot) GetPresences(_ context.Context, userIDs []string) ([]*types.PresenceInternal, error) {
	presences := make([]*types.PresenceInternal, 0, len(userIDs))
	for _, userID := range userIDs {
		if presence := s.current[userID]; presence != nil {
			presences = append(presences, presence)
		}
	}
	return presences, nil
}

func TestIncrementalPresenceClearAcrossPages(t *testing.T) {
	const local, remote = "@local:test", "@remote:example.org"
	n := notifier.NewNotifier(nil)
	n.OnStateRewrite("!room:test", []string{local, remote}, types.StreamingToken{})
	provider := &PresenceStreamProvider{notifier: n}
	req := &types.SyncRequest{Device: &userapi.Device{UserID: local}, Response: types.NewResponse()}
	req.Filter.Presence.Limit = 1
	page := presenceSnapshot{updates: make(map[string]*types.PresenceInternal)}
	for i := 0; i < 1000; i++ {
		id := fmt.Sprintf("@other%d:test", i)
		page.updates[id] = &types.PresenceInternal{UserID: id, StreamPos: types.StreamPosition(i + 2)}
	}
	pos := provider.IncrementalSync(t.Context(), page, req, 1, 1003)
	require.Equal(t, types.StreamPosition(1001), pos)
	require.Empty(t, req.Response.Presence.Events)

	clear := ""
	page.updates = map[string]*types.PresenceInternal{
		remote: {
			UserID: remote, StreamPos: 1002, LastActiveTS: spec.AsTimestamp(time.Now().Add(-time.Hour)),
			ClientFields: types.PresenceClientResponse{Presence: "offline", StatusMsg: &clear},
		},
		local: {UserID: local, StreamPos: 1003},
	}
	require.Equal(t, types.StreamPosition(1002), provider.IncrementalSync(t.Context(), page, req, pos, 1003))
	require.Len(t, req.Response.Presence.Events, 1)
	event := req.Response.Presence.Events[0]
	require.Equal(t, remote, event.Sender)
	var content types.PresenceClientResponse
	require.NoError(t, json.Unmarshal(event.Content, &content))
	require.Equal(t, &clear, content.StatusMsg)
}

func TestIncrementalPresencePendingClearBeforeJoinFillsLimit(t *testing.T) {
	const local, remote = "@local:test", "@remote:example.org"
	const roomID = "!room:test"
	n := notifier.NewNotifier(nil)
	members := []string{local, remote}
	current := make(map[string]*types.PresenceInternal, 10)
	req := &types.SyncRequest{
		Device:            &userapi.Device{UserID: local, ID: "DEVICE"},
		Response:          types.NewResponse(),
		MembershipChanges: make(map[string]struct{}),
	}
	req.Filter.Presence.Limit = 10
	for i := 0; i < 10; i++ {
		userID := fmt.Sprintf("@joined%d:test", i)
		members = append(members, userID)
		req.MembershipChanges[userID] = struct{}{}
		current[userID] = &types.PresenceInternal{
			UserID:       userID,
			ClientFields: types.PresenceClientResponse{Presence: "online"},
		}
	}
	n.OnStateRewrite(roomID, members, types.StreamingToken{})
	provider := &PresenceStreamProvider{notifier: n}
	clear := ""
	page := presenceSnapshot{
		updates: map[string]*types.PresenceInternal{
			remote: {
				UserID: remote, StreamPos: 50, LastActiveTS: spec.AsTimestamp(time.Now().Add(-time.Hour)),
				ClientFields: types.PresenceClientResponse{Presence: "offline", StatusMsg: &clear},
			},
		},
		current: current,
	}

	pos := provider.IncrementalSync(t.Context(), page, req, 40, 60)
	require.Equal(t, types.StreamPosition(50), pos)
	require.Len(t, req.Response.Presence.Events, 10)
	require.Equal(t, remote, req.Response.Presence.Events[0].Sender)
	require.True(t, provider.HasPending(local, "DEVICE"))
	seen := make(map[string]bool)
	for _, event := range req.Response.Presence.Events {
		seen[event.Sender] = true
	}
	req.Response = types.NewResponse()
	req.MembershipChanges = nil
	page.updates = make(map[string]*types.PresenceInternal)
	provider.IncrementalSync(t.Context(), page, req, pos, 60)
	require.Len(t, req.Response.Presence.Events, 1)
	require.False(t, seen[req.Response.Presence.Events[0].Sender])
	require.False(t, provider.HasPending(local, "DEVICE"))
}
