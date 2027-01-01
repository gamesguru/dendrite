// Copyright 2026 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package userapi_test

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/federationapi/routing"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/internal"
	"codefloe.com/pat-s/zendrite/userapi/storage"
)

// keyChangeRecorder keeps the messages published to the key change topic, which
// the federation sender turns into EDUs without looking anything else up.
type keyChangeRecorder struct {
	mu   sync.Mutex
	msgs []api.DeviceMessage
}

func (r *keyChangeRecorder) PublishMsg(msg *nats.Msg, _ ...nats.PubOpt) (*nats.PubAck, error) {
	if msg.Subject == "keychange" {
		var m api.DeviceMessage
		if err := json.Unmarshal(msg.Data, &m); err != nil {
			return nil, err
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.msgs = append(r.msgs, m)
	}
	return &nats.PubAck{}, nil
}

// takeDeviceUpdates returns the device updates published since the last call.
func (r *keyChangeRecorder) takeDeviceUpdates() []api.DeviceMessage {
	r.mu.Lock()
	defer r.mu.Unlock()
	var updates []api.DeviceMessage
	for _, m := range r.msgs {
		if m.Type == api.TypeDeviceKeyUpdate {
			updates = append(updates, m)
		}
	}
	r.msgs = nil
	return updates
}

// deviceSigner is a user with a self-signing key and some devices.
type deviceSigner struct {
	t         *testing.T
	userAPI   api.UserInternalAPI
	userID    string
	selfKeyID gomatrixserverlib.KeyID
	selfPub   ed25519.PublicKey
	selfPriv  ed25519.PrivateKey
}

func newDeviceSigner(t *testing.T, userAPI api.UserInternalAPI, deviceIDs ...string) *deviceSigner {
	t.Helper()
	return newDeviceSignerNamed(t, userAPI, "alice", deviceIDs...)
}

func newDeviceSignerNamed(t *testing.T, userAPI api.UserInternalAPI, localpart string, deviceIDs ...string) *deviceSigner {
	t.Helper()
	var account api.PerformAccountCreationResponse
	require.NoError(t, userAPI.PerformAccountCreation(t.Context(), &api.PerformAccountCreationRequest{
		AccountType: api.AccountTypeUser, Localpart: localpart, ServerName: serverName, Password: "password",
	}, &account))
	for _, deviceID := range deviceIDs {
		require.NoError(t, userAPI.PerformDeviceCreation(t.Context(), &api.PerformDeviceCreationRequest{
			Localpart: localpart, ServerName: serverName, DeviceID: &deviceID,
			AccessToken: "token-" + localpart + "-" + deviceID, NoDeviceListUpdate: true,
		}, &api.PerformDeviceCreationResponse{}))
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	return &deviceSigner{
		t: t, userAPI: userAPI, userID: account.Account.UserID, selfPub: pub, selfPriv: priv,
		selfKeyID: gomatrixserverlib.KeyID("ed25519:" + base64.RawStdEncoding.EncodeToString(pub)),
	}
}

// deviceKeys returns the keys a client would upload for the device. "dehydrated"
// stands for any field Dendrite does not know: it is covered by the signatures.
func (s *deviceSigner) deviceKeys(deviceID string) []byte {
	s.t.Helper()
	keys, err := json.Marshal(map[string]any{
		"user_id": s.userID, "device_id": deviceID, "dehydrated": true,
		"algorithms": []string{"m.olm.v1.curve25519-aes-sha2"},
		"keys":       map[string]string{"ed25519:" + deviceID: "MKkClRdltZlOHyCzxiDrm7MsDAsohXmAyeu2cYO6how"},
		"signatures": map[string]any{s.userID: map[string]string{"ed25519:" + deviceID: "c2lnbmF0dXJl"}},
	})
	require.NoError(s.t, err)
	return keys
}

func (s *deviceSigner) uploadKeys(deviceID string) {
	s.t.Helper()
	var res api.PerformUploadKeysResponse
	require.NoError(s.t, s.userAPI.PerformUploadKeys(s.t.Context(), &api.PerformUploadKeysRequest{
		UserID: s.userID, DeviceID: deviceID,
		DeviceKeys: []api.DeviceKeys{{UserID: s.userID, DeviceID: deviceID, KeyJSON: s.deviceKeys(deviceID)}},
	}, &res))
	require.Nil(s.t, res.Error)
	require.Empty(s.t, res.KeyErrors)
}

// uploadSignatures does what /keys/signatures/upload does with the body.
func (s *deviceSigner) uploadSignatures(targetKeyID string, body []byte) {
	s.t.Helper()
	var signed fclient.CrossSigningForKeyOrDevice
	require.NoError(s.t, json.Unmarshal(body, &signed))
	var res api.PerformUploadDeviceSignaturesResponse
	s.userAPI.PerformUploadDeviceSignatures(s.t.Context(), &api.PerformUploadDeviceSignaturesRequest{
		UserID: s.userID,
		Signatures: map[string]map[gomatrixserverlib.KeyID]fclient.CrossSigningForKeyOrDevice{
			s.userID: {gomatrixserverlib.KeyID(targetKeyID): signed},
		},
	}, &res)
	require.Nil(s.t, res.Error)
}

func (s *deviceSigner) signDevice(deviceID string) {
	s.t.Helper()
	signed, err := gomatrixserverlib.SignJSON(s.userID, s.selfKeyID, s.selfPriv, s.deviceKeys(deviceID))
	require.NoError(s.t, err)
	s.uploadSignatures(deviceID, signed)
}

func (s *deviceSigner) requireSigned(keyJSON []byte) {
	s.t.Helper()
	require.NoError(s.t, gomatrixserverlib.VerifyJSON(s.userID, s.selfKeyID, s.selfPub, keyJSON),
		"the self-signing key's signature must be present and valid: %s", keyJSON)
	require.True(s.t, gjson.GetBytes(keyJSON, "signatures."+gjson.Escape(s.userID)+".ed25519:"+gjson.GetBytes(keyJSON, "device_id").Str).Exists(),
		"the device's own signature must be kept: %s", keyJSON)
}

func (s *deviceSigner) queryDevice(deviceID string) []byte {
	s.t.Helper()
	var res api.QueryDeviceMessagesResponse
	require.NoError(s.t, s.userAPI.QueryDeviceMessages(s.t.Context(), &api.QueryDeviceMessagesRequest{UserID: s.userID}, &res))
	for _, device := range res.Devices {
		if device.DeviceID == deviceID {
			return append([]byte(nil), device.KeyJSON...)
		}
	}
	s.t.Fatalf("device %q not found for %s", deviceID, s.userID)
	return nil
}

func withDeviceSigner(t *testing.T, deviceIDs []string, f func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder)) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		changes := &keyChangeRecorder{}
		userAPI, _, closeDB := MustMakeInternalAPI(t, apiTestOpts{}, dbType, changes)
		defer closeDB()
		s := newDeviceSigner(t, userAPI, deviceIDs...)
		for _, deviceID := range deviceIDs {
			s.uploadKeys(deviceID)
		}
		f(t, s, changes)
	})
}

// Other servers keep a copy of our users' device keys and only replace it when
// told to, so signing a device must be announced with the signature in the keys.
func TestSigningDeviceAnnouncesSignedKeys(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST", "SECOND"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		before := changes.takeDeviceUpdates()
		require.Len(t, before, 2)

		s.signDevice("FIRST")

		after := changes.takeDeviceUpdates()
		require.Len(t, after, 1, "only the signed device is announced")
		require.Equal(t, "FIRST", after[0].DeviceID)
		s.requireSigned(after[0].KeyJSON)
		require.Equal(t, before[1].StreamID+1, after[0].StreamID,
			"the update must follow the last one, or other servers cannot tell it is new")

		// The signature is kept apart from the keys, so that uploading the same
		// keys again is still recognized as no change.
		s.uploadKeys("FIRST")
		require.Empty(t, changes.takeDeviceUpdates())
	})
}

// Only the owner of a device may upload its cross-signing signature.
func TestCannotOverwriteAnotherUsersDeviceSignature(t *testing.T) {
	withDeviceSigner(t, []string{"TARGET"}, func(t *testing.T, alice *deviceSigner, changes *keyChangeRecorder) {
		alice.signDevice("TARGET")
		changes.takeDeviceUpdates()
		alice.requireSigned(alice.queryDevice("TARGET"))

		bob := newDeviceSignerNamed(t, alice.userAPI, "bob")
		body, err := json.Marshal(map[string]any{
			"user_id": bob.userID, "device_id": "TARGET",
			"algorithms": []string{"m.olm.v1.curve25519-aes-sha2"},
			"keys":       map[string]string{"ed25519:TARGET": "MKkClRdltZlOHyCzxiDrm7MsDAsohXmAyeu2cYO6how"},
			"signatures": map[string]any{
				alice.userID: map[string]string{
					string(alice.selfKeyID): base64.RawStdEncoding.EncodeToString([]byte("garbage")),
				},
			},
		})
		require.NoError(t, err)
		var malicious fclient.CrossSigningForKeyOrDevice
		require.NoError(t, json.Unmarshal(body, &malicious))

		var res api.PerformUploadDeviceSignaturesResponse
		bob.userAPI.PerformUploadDeviceSignatures(t.Context(), &api.PerformUploadDeviceSignaturesRequest{
			UserID: bob.userID,
			Signatures: map[string]map[gomatrixserverlib.KeyID]fclient.CrossSigningForKeyOrDevice{
				alice.userID: {gomatrixserverlib.KeyID("TARGET"): malicious},
			},
		}, &res)
		require.NotNil(t, res.Error, "uploading a signature for another user's device must fail")

		alice.requireSigned(alice.queryDevice("TARGET"))
	})
}

// A device signing the user's master key changes none of the devices.
func TestSigningMasterKeyAnnouncesNoDevices(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		changes.takeDeviceUpdates()
		const masterKey = "nqOvzeuGWT/sRx3h7+MHoInYj3Uk2LD/unI9kDYcHwk"
		body, err := json.Marshal(map[string]any{
			"user_id": s.userID, "usage": []string{"master"},
			"keys":       map[string]string{"ed25519:" + masterKey: masterKey},
			"signatures": map[string]any{s.userID: map[string]string{"ed25519:FIRST": "c2lnbmF0dXJl"}},
		})
		require.NoError(t, err)
		s.uploadSignatures(masterKey, body)
		require.Empty(t, changes.takeDeviceUpdates())
	})
}

// Renaming a device announces all of the user's devices. Sending them without
// their signatures would undo the verification on every other server.
func TestRenamingDeviceKeepsSignatures(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST", "SECOND"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		s.signDevice("FIRST")
		s.signDevice("SECOND")
		changes.takeDeviceUpdates()

		name := "renamed"
		require.NoError(t, s.userAPI.PerformDeviceUpdate(t.Context(), &api.PerformDeviceUpdateRequest{
			RequestingUserID: s.userID, DeviceID: "SECOND", DisplayName: &name,
		}, &api.PerformDeviceUpdateResponse{}))

		updates := changes.takeDeviceUpdates()
		require.Len(t, updates, 2)
		for _, update := range updates {
			s.requireSigned(update.KeyJSON)
		}
	})
}

// Every way other servers learn of a device must agree about its signatures.
func TestFederationDeviceListsIncludeSignatures(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, _ *keyChangeRecorder) {
		s.signDevice("FIRST")

		// Sent to the servers of a room the user joins.
		var messages api.QueryDeviceMessagesResponse
		require.NoError(t, s.userAPI.QueryDeviceMessages(t.Context(), &api.QueryDeviceMessagesRequest{UserID: s.userID}, &messages))
		require.Len(t, messages.Devices, 1)
		s.requireSigned(messages.Devices[0].KeyJSON)

		// GET /_matrix/federation/v1/user/devices/{userID}
		res := routing.GetUserDevices(httptest.NewRequest(http.MethodGet, "/", nil), s.userAPI, s.userID)
		require.Equal(t, http.StatusOK, res.Code)
		devices, ok := res.JSON.(fclient.RespUserDevices)
		require.True(t, ok)
		require.Equal(t, messages.StreamID, devices.StreamID)
		require.Len(t, devices.Devices, 1)
		require.Contains(t, devices.Devices[0].Keys.Signatures[s.userID], s.selfKeyID)
	})
}

// interruptedKeyDB runs a function once, just before device keys are written.
type interruptedKeyDB struct {
	storage.KeyDatabase
	interrupted atomic.Bool
	interrupt   func()
}

func (d *interruptedKeyDB) interruptOnce() {
	if d.interrupted.CompareAndSwap(false, true) {
		d.interrupt()
	}
}

func (d *interruptedKeyDB) StoreLocalDeviceKeys(ctx context.Context, keys []api.DeviceMessage) error {
	d.interruptOnce()
	return d.KeyDatabase.StoreLocalDeviceKeys(ctx, keys)
}

func (d *interruptedKeyDB) RefreshLocalDeviceKeys(ctx context.Context, userID string, deviceIDs []string) ([]api.DeviceMessage, error) {
	d.interruptOnce()
	return d.KeyDatabase.RefreshLocalDeviceKeys(ctx, userID, deviceIDs)
}

// Signing and renaming write the keys of existing devices again. A device deleted
// meanwhile must stay deleted, here and on other servers.
func TestDeviceDeletedDuringUpdateStaysDeleted(t *testing.T) {
	for name, update := range map[string]func(t *testing.T, s *deviceSigner){
		"signing": func(_ *testing.T, s *deviceSigner) { s.signDevice("FIRST") },
		"renaming": func(t *testing.T, s *deviceSigner) {
			name := "renamed"
			require.NoError(t, s.userAPI.PerformDeviceUpdate(t.Context(), &api.PerformDeviceUpdateRequest{
				RequestingUserID: s.userID, DeviceID: "FIRST", DisplayName: &name,
			}, &api.PerformDeviceUpdateResponse{}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
				changes.takeDeviceUpdates()
				userAPI, ok := s.userAPI.(*internal.UserInternalAPI)
				require.True(t, ok)
				deleted := make(chan error, 1)
				userAPI.KeyDatabase = &interruptedKeyDB{KeyDatabase: userAPI.KeyDatabase, interrupt: func() {
					finished := make(chan struct{})
					go func() {
						defer close(finished)
						deleted <- userAPI.PerformDeviceDeletion(context.WithoutCancel(t.Context()), &api.PerformDeviceDeletionRequest{
							UserID: s.userID, DeviceIDs: []string{"FIRST"},
						}, &api.PerformDeviceDeletionResponse{})
					}()
					// The deletion may have to wait for the update to finish.
					select {
					case <-finished:
					case <-time.After(500 * time.Millisecond):
					}
				}}

				update(t, s)
				require.NoError(t, <-deleted)

				var messages api.QueryDeviceMessagesResponse
				require.NoError(t, userAPI.QueryDeviceMessages(t.Context(), &api.QueryDeviceMessagesRequest{UserID: s.userID}, &messages))
				require.Empty(t, messages.Devices, "the deleted device must not come back")
				updates := changes.takeDeviceUpdates()
				require.NotEmpty(t, updates)
				require.Empty(t, updates[len(updates)-1].KeyJSON, "other servers must hear of the deletion last")
			})
		})
	}
}

type unavailableSignaturesDB struct{ storage.KeyDatabase }

func (d unavailableSignaturesDB) WithDeviceSignatures(context.Context, []api.DeviceMessage) ([]api.DeviceMessage, error) {
	return nil, context.DeadlineExceeded
}

func TestDeviceUploadRetriesSignatureLookup(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		s.signDevice("FIRST")
		before := changes.takeDeviceUpdates()
		userAPI, ok := s.userAPI.(*internal.UserInternalAPI)
		require.True(t, ok)
		db := userAPI.KeyDatabase
		req := &api.PerformUploadKeysRequest{
			UserID: s.userID, DeviceID: "FIRST",
			DeviceKeys: []api.DeviceKeys{{UserID: s.userID, DeviceID: "FIRST", DisplayName: "new", KeyJSON: s.deviceKeys("FIRST")}},
		}
		userAPI.KeyDatabase = unavailableSignaturesDB{db}
		var failed api.PerformUploadKeysResponse
		require.NoError(t, userAPI.PerformUploadKeys(t.Context(), req, &failed))
		require.NotNil(t, failed.Error)
		require.Empty(t, changes.takeDeviceUpdates())

		userAPI.KeyDatabase = db
		var retried api.PerformUploadKeysResponse
		require.NoError(t, userAPI.PerformUploadKeys(t.Context(), req, &retried))
		require.Nil(t, retried.Error)
		updates := changes.takeDeviceUpdates()
		require.Len(t, updates, 1)
		require.Equal(t, before[len(before)-1].StreamID+1, updates[0].StreamID)
		s.requireSigned(updates[0].KeyJSON)
	})
}

func TestDeviceRenameRetriesSignatureLookup(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		s.signDevice("FIRST")
		before := changes.takeDeviceUpdates()
		userAPI, ok := s.userAPI.(*internal.UserInternalAPI)
		require.True(t, ok)
		db := userAPI.KeyDatabase
		name := "renamed"
		req := &api.PerformDeviceUpdateRequest{RequestingUserID: s.userID, DeviceID: "FIRST", DisplayName: &name}
		userAPI.KeyDatabase = unavailableSignaturesDB{db}
		var failed api.PerformDeviceUpdateResponse
		require.Error(t, userAPI.PerformDeviceUpdate(t.Context(), req, &failed))
		require.Empty(t, changes.takeDeviceUpdates())

		// The device name must not have changed, or retrying the same rename
		// would believe the key update was already done.
		var devices api.QueryDevicesResponse
		require.NoError(t, userAPI.QueryDevices(t.Context(), &api.QueryDevicesRequest{UserID: s.userID}, &devices))
		require.Len(t, devices.Devices, 1)
		require.Empty(t, devices.Devices[0].DisplayName)

		userAPI.KeyDatabase = db
		var retried api.PerformDeviceUpdateResponse
		require.NoError(t, userAPI.PerformDeviceUpdate(t.Context(), req, &retried))
		updates := changes.takeDeviceUpdates()
		require.Len(t, updates, 1)
		require.Equal(t, before[len(before)-1].StreamID+1, updates[0].StreamID)
		require.Equal(t, name, updates[0].DisplayName)
		s.requireSigned(updates[0].KeyJSON)
	})
}

type cancelAfterStoreKeysDB struct {
	storage.KeyDatabase
	cancel context.CancelCauseFunc
}

func (d *cancelAfterStoreKeysDB) StoreLocalDeviceKeys(ctx context.Context, keys []api.DeviceMessage) error {
	err := d.KeyDatabase.StoreLocalDeviceKeys(ctx, keys)
	if err == nil {
		d.cancel(nil)
	}
	return err
}

func TestDeviceKeyChangeAnnouncedWhenClientDisconnects(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		s.signDevice("FIRST")
		changes.takeDeviceUpdates()
		userAPI, ok := s.userAPI.(*internal.UserInternalAPI)
		require.True(t, ok)
		db := userAPI.KeyDatabase
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		userAPI.KeyDatabase = &cancelAfterStoreKeysDB{KeyDatabase: db, cancel: cancel}
		req := &api.PerformUploadKeysRequest{
			UserID: s.userID, DeviceID: "FIRST",
			DeviceKeys: []api.DeviceKeys{{UserID: s.userID, DeviceID: "FIRST", DisplayName: "renamed", KeyJSON: s.deviceKeys("FIRST")}},
		}
		var res api.PerformUploadKeysResponse
		_ = userAPI.PerformUploadKeys(ctx, req, &res)
		updates := changes.takeDeviceUpdates()
		require.Len(t, updates, 1)
		require.Equal(t, "renamed", updates[0].DisplayName)
		s.requireSigned(updates[0].KeyJSON)
	})
}

func TestDeviceRenameFinishesWhenClientDisconnects(t *testing.T) {
	withDeviceSigner(t, []string{"FIRST"}, func(t *testing.T, s *deviceSigner, changes *keyChangeRecorder) {
		s.signDevice("FIRST")
		changes.takeDeviceUpdates()
		userAPI, ok := s.userAPI.(*internal.UserInternalAPI)
		require.True(t, ok)
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		userAPI.KeyDatabase = &cancelAfterStoreKeysDB{KeyDatabase: userAPI.KeyDatabase, cancel: cancel}
		name := "renamed"
		var res api.PerformDeviceUpdateResponse
		require.NoError(t, userAPI.PerformDeviceUpdate(ctx, &api.PerformDeviceUpdateRequest{
			RequestingUserID: s.userID, DeviceID: "FIRST", DisplayName: &name,
		}, &res))
		require.Error(t, ctx.Err())

		// Other servers and our own device list must agree on the name.
		updates := changes.takeDeviceUpdates()
		require.Len(t, updates, 1)
		require.Equal(t, name, updates[0].DisplayName)
		var devices api.QueryDevicesResponse
		require.NoError(t, userAPI.QueryDevices(t.Context(), &api.QueryDevicesRequest{UserID: s.userID}, &devices))
		require.Len(t, devices.Devices, 1)
		require.Equal(t, name, devices.Devices[0].DisplayName)
	})
}
