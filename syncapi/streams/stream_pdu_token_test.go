// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package streams

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type committedSnapshot struct {
	storage.DatabaseTransaction
	committed types.StreamPosition
}

func (s committedSnapshot) MaxStreamPositionForPDUs(context.Context) (types.StreamPosition, error) {
	return s.committed, nil
}

func (committedSnapshot) GetStateDeltas(context.Context, *userapi.Device, types.Range, string, *synctypes.StateFilter, roomserverAPI.SyncRoomserverAPI) ([]types.StateDelta, []string, error) {
	return nil, nil, nil
}

func (committedSnapshot) UnPartialStatedRoomsInRange(context.Context, string, types.Range) ([]string, error) {
	return nil, nil
}

// Backfill stores events without telling the notifier, so a token that covers
// them is ahead of it. The next sync must not move the token back.
func TestIncrementalSyncTokenDoesNotMoveBackwards(t *testing.T) {
	const notifier = types.StreamPosition(20)
	for _, tc := range []struct {
		name                  string
		from, committed, want types.StreamPosition
	}{
		{name: "token behind the notifier", from: 10, committed: 20, want: 20},
		{name: "backfill since the token", from: 10, committed: 30, want: 30},
		{name: "token already covers the backfill", from: 30, committed: 30, want: 30},
		{name: "more backfill after the token", from: 30, committed: 40, want: 40},
		{name: "position lost in a failover", from: 30, committed: 20, want: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &types.SyncRequest{
				Context: t.Context(), Device: &userapi.Device{UserID: "@alice:test"},
				Rooms: map[string]string{}, Response: types.NewResponse(), Filter: synctypes.DefaultFilter(),
				Log: logrus.NewEntry(logrus.StandardLogger()), MembershipChanges: map[string]struct{}{},
			}
			provider := &PDUStreamProvider{rsAPI: noPartialStateRooms{}}
			got := provider.IncrementalSync(t.Context(), committedSnapshot{committed: tc.committed}, req, tc.from, notifier)
			require.Equal(t, tc.want, got)
		})
	}
}
