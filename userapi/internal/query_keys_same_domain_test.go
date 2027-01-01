// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/storage"
	"codefloe.com/pat-s/zendrite/userapi/types"
)

// trackedUsersDB holds one device and the cross-signing keys of every user,
// and reports every device list as fresh.
type trackedUsersDB struct {
	storage.KeyDatabase
}

func (trackedUsersDB) FreshDeviceLists(_ context.Context, userIDs []string) ([]string, error) {
	return userIDs, nil
}

func (trackedUsersDB) DeviceKeysForUser(_ context.Context, userID string, _ []string, _ bool) ([]api.DeviceMessage, error) {
	return []api.DeviceMessage{{
		Type:       api.TypeDeviceKeyUpdate,
		DeviceKeys: &api.DeviceKeys{UserID: userID, DeviceID: "DEVICE", KeyJSON: []byte(`{}`)},
	}}, nil
}

func (trackedUsersDB) CrossSigningKeysForUser(context.Context, string) (map[fclient.CrossSigningKeyPurpose]fclient.CrossSigningKey, error) {
	return map[fclient.CrossSigningKeyPurpose]fclient.CrossSigningKey{
		fclient.CrossSigningKeyPurposeMaster:      {},
		fclient.CrossSigningKeyPurposeSelfSigning: {},
	}, nil
}

func (trackedUsersDB) CrossSigningSigsForTarget(context.Context, string, string, gomatrixserverlib.KeyID) (types.CrossSigningSigMap, error) {
	return nil, nil
}

type allUsersSharedRSAPI struct {
	rsapi.UserRoomserverAPI
}

func (allUsersSharedRSAPI) QueryUsersSharingRoomWithLocal(
	_ context.Context, req *rsapi.QueryUsersSharingRoomWithLocalRequest, res *rsapi.QueryUsersSharingRoomWithLocalResponse,
) error {
	res.UserIDs = req.UserIDs
	return nil
}

// A query for several users of one remote server must return the devices of all
// of them, not only of the user which happens to be visited last.
func TestQueryKeysSeveralUsersOnOneRemoteServer(t *testing.T) {
	a := &UserInternalAPI{
		KeyDatabase: trackedUsersDB{},
		RSAPI:       allUsersSharedRSAPI{},
		Config: &config.UserAPI{Matrix: &config.Global{
			SigningIdentity: fclient.SigningIdentity{ServerName: spec.ServerName("local")},
		}},
	}
	res := &api.QueryKeysResponse{}
	a.QueryKeys(t.Context(), &api.QueryKeysRequest{
		UserID: "@me:local",
		UserToDevices: map[string][]string{
			"@alice:remote": nil,
			"@bob:remote":   nil,
			"@carol:other":  nil,
		},
	}, res)

	require.Nil(t, res.Error)
	for _, userID := range []string{"@alice:remote", "@bob:remote", "@carol:other"} {
		require.Contains(t, res.DeviceKeys[userID], "DEVICE", "no devices for %s", userID)
	}
}
