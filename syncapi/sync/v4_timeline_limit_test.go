// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package sync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/syncapi/types"
)

func TestEffectiveTimelineLimit(t *testing.T) {
	previous := &types.SlidingSyncRoomConfig{TimelineLimit: 20}
	for _, tc := range []struct {
		name     string
		previous *types.SlidingSyncRoomConfig
		limit    int
		sent     types.SlidingRoomData
		want     int
	}{
		{name: "first time sent", limit: 3, want: 3},
		{name: "raised", previous: previous, limit: 50, want: 50},
		{name: "lowered with nothing left out", previous: previous, limit: 3, want: 20},
		{name: "lowered with events left out", previous: previous, limit: 3, sent: types.SlidingRoomData{Limited: true}, want: 3},
		{name: "lowered as the room is sent anew", previous: previous, limit: 3, sent: types.SlidingRoomData{Initial: true}, want: 3},
		{name: "no timeline requested", previous: previous, limit: 0, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, effectiveTimelineLimit(tc.previous, tc.limit, &tc.sent))
		})
	}
}
