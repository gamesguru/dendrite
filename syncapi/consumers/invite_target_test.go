// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/streams"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// ignoredStream is a stream whose position doesn't matter.
type ignoredStream struct{ streams.StreamProvider }

func (ignoredStream) Advance(types.StreamPosition) {}

type pendingInviteDatabase struct {
	storage.Database
	event *rstypes.HeaderedEvent
}

func (d *pendingInviteDatabase) AddInviteEvent(_ context.Context, event *rstypes.HeaderedEvent) (types.StreamPosition, bool, error) {
	d.event = event
	return 8, true, nil
}

type resolvedInviteTarget struct {
	api.SyncRoomserverAPI
	target *spec.UserID
}

func (r *resolvedInviteTarget) QueryUserIDForSender(context.Context, spec.RoomID, spec.SenderID) (*spec.UserID, error) {
	return r.target, nil
}

func TestInviteWakesResolvedUserID(t *testing.T) {
	alice, target := test.NewUser(t), test.NewUser(t)
	room := test.NewRoom(t, alice)
	const pseudoIDStateKey = "opaque-target"
	event := room.CreateEvent(t, alice, spec.MRoomMember, map[string]any{"membership": spec.Invite}, test.WithStateKey(pseudoIDStateKey))
	resolvedTarget, err := spec.NewUserID(target.ID, true)
	require.NoError(t, err)
	rsAPI := &resolvedInviteTarget{target: resolvedTarget}
	n := notifier.NewNotifier(rsAPI)
	listener := n.GetListener(types.SyncRequest{
		Context: t.Context(), Device: &userapi.Device{UserID: target.ID, ID: "DEVICE"},
	})
	defer listener.Close()
	ready := listener.GetNotifyChannel(types.StreamingToken{})

	db := &pendingInviteDatabase{}
	consumer := &OutputRoomEventConsumer{
		db: db, rsAPI: rsAPI, notifier: n, inviteStream: ignoredStream{},
		cfg: &config.SyncAPI{Matrix: &config.Global{SigningIdentity: fclient.SigningIdentity{ServerName: "test"}}},
	}
	active, err := consumer.onNewInviteEvent(t.Context(), api.OutputNewInviteEvent{Event: event})
	require.NoError(t, err)
	require.True(t, active)
	require.Equal(t, target.ID, db.event.UserID.String())
	select {
	case <-ready:
	default:
		t.Fatal("the active sync for the resolved invite target was not woken")
	}
}
