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
}

func (s presenceSnapshot) PresenceAfter(context.Context, types.StreamPosition, synctypes.EventFilter) (map[string]*types.PresenceInternal, error) {
	return s.updates, nil
}

func (s presenceSnapshot) GetPresences(context.Context, []string) ([]*types.PresenceInternal, error) {
	return nil, nil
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
