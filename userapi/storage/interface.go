// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package storage

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"

	clientapi "codefloe.com/pat-s/zendrite/clientapi/api"
	"codefloe.com/pat-s/zendrite/clientapi/auth/authtypes"
	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/pushrules"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/storage/shared"
	"codefloe.com/pat-s/zendrite/userapi/storage/tables"
	"codefloe.com/pat-s/zendrite/userapi/types"
)

type RegistrationTokens interface {
	RegistrationTokenExists(ctx context.Context, token string) (bool, error)
	InsertRegistrationToken(ctx context.Context, registrationToken *clientapi.RegistrationToken) (bool, error)
	ListRegistrationTokens(ctx context.Context, returnAll bool, valid bool) ([]clientapi.RegistrationToken, error)
	GetRegistrationToken(ctx context.Context, tokenString string) (*clientapi.RegistrationToken, error)
	DeleteRegistrationToken(ctx context.Context, tokenString string) error
	UpdateRegistrationToken(ctx context.Context, tokenString string, newAttributes map[string]any) (*clientapi.RegistrationToken, error)
}

type Profile interface {
	GetProfileByLocalpart(ctx context.Context, localpart string, serverName spec.ServerName) (*authtypes.Profile, error)
	SearchProfiles(ctx context.Context, searchString string, limit int) ([]authtypes.Profile, error)
	SetAvatarURL(ctx context.Context, localpart string, serverName spec.ServerName, avatarURL string) (*authtypes.Profile, bool, error)
	SetDisplayName(ctx context.Context, localpart string, serverName spec.ServerName, displayName string) (*authtypes.Profile, bool, error)
	SetProfileField(ctx context.Context, localpart string, serverName spec.ServerName, fieldName string, value json.RawMessage) error
	DeleteProfileField(ctx context.Context, localpart string, serverName spec.ServerName, fieldName string) error
}

// DelayedEvents stores MSC4140 delayed events.
type DelayedEvents interface {
	AddDelayedEvent(ctx context.Context, event *api.DelayedEvent, maxScheduled int) error
	RestartDelayedEvent(ctx context.Context, delayID string, now spec.Timestamp) (bool, error)
	CancelDelayedEvent(ctx context.Context, delayID string, now spec.Timestamp) (bool, error)
	ClaimDelayedEvent(ctx context.Context, delayID string) (*api.DelayedEvent, error)
	ClaimDueDelayedEvents(ctx context.Context, now spec.Timestamp, reclaim bool) ([]api.DelayedEvent, error)
	UnclaimDelayedEvent(ctx context.Context, delayID string) error
	FinalizeDelayedEvent(ctx context.Context, delayID, eventID string, sendErr json.RawMessage, now spec.Timestamp) error
	CancelDelayedStateEvents(ctx context.Context, roomID, eventType, stateKey, exceptLocalpart string, exceptServerName spec.ServerName, publishedAt, now spec.Timestamp) error
	PurgeDelayedEvents(ctx context.Context, before spec.Timestamp) error
	GetDelayedEvent(ctx context.Context, delayID string) (*api.DelayedEvent, error)
	GetDelayedEventsForUser(ctx context.Context, localpart string, serverName spec.ServerName, finalized bool) ([]api.DelayedEvent, error)
	NextDelayedEventSendTS(ctx context.Context) (spec.Timestamp, bool, error)
}

type Account interface {
	// CreateAccount makes a new account with the given login name and password, and creates an empty profile
	// for this account. If no password is supplied, the account will be a passwordless account. If the
	// account already exists, it will return nil, ErrUserExists.
	CreateAccount(ctx context.Context, localpart string, serverName spec.ServerName, plaintextPassword string, appserviceID string, accountType api.AccountType) (*api.Account, error)
	CountAccounts(ctx context.Context) (int64, error)
	GetAccountByPassword(ctx context.Context, localpart string, serverName spec.ServerName, plaintextPassword string) (*api.Account, error)
	GetNewNumericLocalpart(ctx context.Context, serverName spec.ServerName) (int64, error)
	CheckAccountAvailability(ctx context.Context, localpart string, serverName spec.ServerName) (bool, error)
	GetAccountByLocalpart(ctx context.Context, localpart string, serverName spec.ServerName) (*api.Account, error)
	IsAccountDeactivated(ctx context.Context, localpart string, serverName spec.ServerName) (bool, error)
	DeactivateAccount(ctx context.Context, localpart string, serverName spec.ServerName) (err error)
	ReactivateAccount(ctx context.Context, localpart string, serverName spec.ServerName) (err error)
	SetAccountLocked(ctx context.Context, localpart string, serverName spec.ServerName, locked bool) error
	SetAccountSuspended(ctx context.Context, localpart string, serverName spec.ServerName, suspended bool) error
	// GetActiveAccountsCreatedBefore returns up to limit accounts of the given
	// type that are not deactivated and were created before the given time,
	// oldest first.
	GetActiveAccountsCreatedBefore(ctx context.Context, accountType api.AccountType, before time.Time, limit int) ([]api.Account, error)
	SetPassword(ctx context.Context, localpart string, serverName spec.ServerName, plaintextPassword string) error
}

type AccountData interface {
	SaveAccountData(ctx context.Context, localpart string, serverName spec.ServerName, roomID, dataType string, content json.RawMessage) error
	// SaveAccountDataIfUnchanged saves account data only if the stored value
	// still matches expected. An empty expected value requires that no account
	// data is currently stored. It reports whether the write was applied.
	// JSON null content is rejected with an error.
	SaveAccountDataIfUnchanged(ctx context.Context, localpart string, serverName spec.ServerName, roomID, dataType string, expected, content json.RawMessage) (bool, error)
	// DeleteAccountDataByType removes the account data for the given user,
	// room and type. It succeeds when no matching row exists.
	DeleteAccountDataByType(ctx context.Context, localpart string, serverName spec.ServerName, roomID, dataType string) error
	GetAccountData(ctx context.Context, localpart string, serverName spec.ServerName) (global map[string]json.RawMessage, rooms map[string]map[string]json.RawMessage, err error)
	// GetAccountDataByType returns account data matching a given
	// localpart, room ID and type.
	// If no account data could be found, returns nil
	// Returns an error if there was an issue with the retrieval
	GetAccountDataByType(ctx context.Context, localpart string, serverName spec.ServerName, roomID, dataType string) (data json.RawMessage, err error)
	// RemoveAllAccountData deletes all global and room account data of a
	// user, such as when the user is erased (MSC4025).
	RemoveAllAccountData(ctx context.Context, localpart string, serverName spec.ServerName) error
	QueryPushRules(ctx context.Context, localpart string, serverName spec.ServerName) (*pushrules.AccountRuleSets, error)
}

type Device interface {
	GetDeviceByAccessToken(ctx context.Context, token string) (*api.Device, error)
	GetDeviceByID(ctx context.Context, localpart string, serverName spec.ServerName, deviceID string) (*api.Device, error)
	GetDevicesByLocalpart(ctx context.Context, localpart string, serverName spec.ServerName) ([]api.Device, error)
	GetDevicesByID(ctx context.Context, deviceIDs []string) ([]api.Device, error)
	// CreateDevice makes a new device associated with the given user ID localpart.
	// If there is already a device with the same device ID for this user, that access token will be revoked
	// and replaced with the given accessToken. If the given accessToken is already in use for another device,
	// an error will be returned.
	// If no device ID is given one is generated.
	// Returns the device on success.
	CreateDevice(ctx context.Context, localpart string, serverName spec.ServerName, deviceID *string, accessToken string, displayName *string, ipAddr, userAgent string) (dev *api.Device, returnErr error)
	UpdateDevice(ctx context.Context, localpart string, serverName spec.ServerName, deviceID string, displayName *string) error
	// UpdateDeviceAccessToken replaces the access token of an existing device without
	// recreating it, so the session ID and display name are preserved. Used for OIDC
	// access token rotation, where the device is unchanged but the token is not.
	UpdateDeviceAccessToken(ctx context.Context, localpart string, serverName spec.ServerName, deviceID, accessToken string) error
	UpdateDeviceLastSeen(ctx context.Context, localpart string, serverName spec.ServerName, deviceID, ipAddr, userAgent string) error
	// SetDeviceRefreshToken makes the device's access token expire at expiresTS
	// and stores the hash of its refresh token (MSC2918).
	SetDeviceRefreshToken(ctx context.Context, localpart string, serverName spec.ServerName, deviceID string, expiresTS int64, refreshTokenHash string) error
	// RefreshDeviceTokens replaces the access and refresh tokens of the device
	// holding the refresh token. Returns sql.ErrNoRows for an unknown or revoked token.
	RefreshDeviceTokens(ctx context.Context, refreshTokenHash, accessToken string, expiresTS int64, newRefreshTokenHash string) (*api.Device, error)
	// ClearPrevRefreshToken revokes the refresh token that was used to obtain
	// the given access token, once that access token has been used.
	ClearPrevRefreshToken(ctx context.Context, accessToken string) error
	// GetRefreshTokenOwner returns the user of the device holding the given
	// current or previous refresh token hash, or sql.ErrNoRows.
	GetRefreshTokenOwner(ctx context.Context, refreshTokenHash string) (localpart string, serverName spec.ServerName, err error)
	RemoveDevices(ctx context.Context, localpart string, serverName spec.ServerName, devices []string) error
	// RemoveAllDevices deleted all devices for this user. Returns the devices deleted.
	RemoveAllDevices(ctx context.Context, localpart string, serverName spec.ServerName, exceptDeviceID string) (devices []api.Device, err error)
}

type KeyBackup interface {
	CreateKeyBackup(ctx context.Context, userID, algorithm string, authData json.RawMessage) (version string, err error)
	UpdateKeyBackupAuthData(ctx context.Context, userID, version string, authData json.RawMessage) (err error)
	DeleteKeyBackup(ctx context.Context, userID, version string) (exists bool, err error)
	GetKeyBackup(ctx context.Context, userID, version string) (versionResult, algorithm string, authData json.RawMessage, etag string, deleted bool, err error)
	UpsertBackupKeys(ctx context.Context, version, userID string, uploads []api.InternalKeyBackupSession) (count int64, etag string, err error)
	GetBackupKeys(ctx context.Context, version, userID, filterRoomID, filterSessionID string) (result map[string]map[string]api.KeyBackupSession, err error)
	CountBackupKeys(ctx context.Context, version, userID string) (count int64, err error)
	// DeleteBackupKeys deletes the keys of a backup version, only those of
	// filterRoomID if it is set, and only the session filterSessionID of that
	// room if that is set too. It returns sql.ErrNoRows if the version does
	// not exist or was deleted.
	DeleteBackupKeys(ctx context.Context, version, userID, filterRoomID, filterSessionID string) (count int64, etag string, err error)
}

type LoginToken interface {
	// CreateLoginToken generates a token, stores and returns it. The lifetime is
	// determined by the loginTokenLifetime given to the UserDatabase constructor.
	CreateLoginToken(ctx context.Context, data *api.LoginTokenData) (*api.LoginTokenMetadata, error)

	// RemoveLoginToken removes the named token (and may clean up other expired tokens).
	// It reports whether the token existed and had not expired, which is true for
	// only one of several concurrent callers.
	RemoveLoginToken(ctx context.Context, token string) (bool, error)

	// GetLoginTokenDataByToken returns the data associated with the given token.
	// May return sql.ErrNoRows.
	GetLoginTokenDataByToken(ctx context.Context, token string) (*api.LoginTokenData, error)
}

type OpenID interface {
	CreateOpenIDToken(ctx context.Context, token, userID string) (exp int64, err error)
	GetOpenIDTokenAttributes(ctx context.Context, token string) (*api.OpenIDTokenAttributes, error)
}

type Pusher interface {
	UpsertPusher(ctx context.Context, p api.Pusher, localpart string, serverName spec.ServerName) error
	GetPushers(ctx context.Context, localpart string, serverName spec.ServerName) ([]api.Pusher, error)
	RemovePusher(ctx context.Context, appid, pushkey, localpart string, serverName spec.ServerName) error
	RemovePushers(ctx context.Context, appid, pushkey string) error
}

type ThreePID interface {
	SaveThreePIDAssociation(ctx context.Context, threepid, localpart string, serverName spec.ServerName, medium string) (err error)
	RemoveThreePIDAssociation(ctx context.Context, threepid string, medium string, localpart string, serverName spec.ServerName) (err error)
	GetLocalpartForThreePID(ctx context.Context, threepid string, medium string) (localpart string, serverName spec.ServerName, err error)
	GetThreePIDsForLocalpart(ctx context.Context, localpart string, serverName spec.ServerName) (threepids []authtypes.ThreePID, err error)
}

type ExternalID interface {
	GetLocalpartByExternalID(ctx context.Context, providerID, externalID string) (localpart string, serverName spec.ServerName, err error)
	CreateExternalIDMapping(ctx context.Context, localpart string, serverName spec.ServerName, providerID, externalID string) error
}

type Notification interface {
	InsertNotification(ctx context.Context, localpart string, serverName spec.ServerName, eventID string, pos uint64, tweaks map[string]any, n *api.Notification) error
	// DeleteNotificationsForEvent removes notifications for one event and returns
	// the local user IDs that had notifications for it.
	DeleteNotificationsForEvent(ctx context.Context, roomID, eventID string) ([]string, error)
	// PendingNotificationRefreshes returns user IDs whose updated room counts
	// still need to be published to the sync API.
	PendingNotificationRefreshes(ctx context.Context, roomID string) ([]string, error)
	// CompleteNotificationRefresh removes a pending count refresh after publish.
	CompleteNotificationRefresh(ctx context.Context, roomID, userID string) error
	DeleteNotificationsUpTo(ctx context.Context, localpart string, serverName spec.ServerName, roomID string, pos uint64) (affected bool, err error)
	// StoreNotificationEvent records the event's stream position, thread, room
	// depth (<= 0 means unknown) and origin server timestamp in milliseconds.
	StoreNotificationEvent(ctx context.Context, roomID, eventID, threadID string, pos uint64, roomDepth, originTS int64) (users []string, err error)
	NotificationEventDepths(ctx context.Context, roomID string, eventIDs []string) (map[string]int64, error)
	StoreNotificationDepthCheckpoints(ctx context.Context, roomID string, depths map[string]int64) error
	NotificationDepthWalkProgress(ctx context.Context, roomID, eventID string) ([]byte, error)
	StoreNotificationDepthWalkProgress(ctx context.Context, roomID, eventID string, progress []byte) error
	DeleteNotificationDepthWalkProgress(ctx context.Context, roomID, eventID string) error
	SetNotificationsReadForReceipt(ctx context.Context, localpart string, serverName spec.ServerName, roomID, eventID, threadID string) (affected bool, err error)
	SetNotificationsRead(ctx context.Context, localpart string, serverName spec.ServerName, roomID string, pos uint64, read bool) (affected bool, err error)
	GetNotifications(ctx context.Context, localpart string, serverName spec.ServerName, fromID int64, limit int, filter tables.NotificationFilter) ([]*api.Notification, int64, error)
	GetNotificationCount(ctx context.Context, localpart string, serverName spec.ServerName, filter tables.NotificationFilter) (int64, error)
	GetRoomNotificationCounts(ctx context.Context, localpart string, serverName spec.ServerName, roomID string) (total int64, highlight int64, _ error)
	// GetRoomThreadNotificationCounts counts a user's unread notifications in a room by thread.
	GetRoomThreadNotificationCounts(ctx context.Context, localpart string, serverName spec.ServerName, roomID string) (map[string]eventutil.ThreadNotificationCounts, error)
	DeleteOldNotifications(ctx context.Context) error
}

type DehydratedDevice interface {
	StoreDehydratedDevice(ctx context.Context, userID, deviceID string, deviceData json.RawMessage) error
	GetDehydratedDevice(ctx context.Context, userID string) (deviceID string, deviceData json.RawMessage, err error)
	DeleteDehydratedDevice(ctx context.Context, userID string) (deviceID string, err error)
}

type UserDatabase interface {
	Account
	AccountData
	DehydratedDevice
	DelayedEvents
	Device
	ExternalID
	KeyBackup
	LoginToken
	Notification
	OpenID
	Profile
	Pusher
	Statistics
	ThreePID
	RegistrationTokens
}

type KeyChangeDatabase interface {
	// StoreKeyChange stores key change metadata and returns the device change ID which represents the position in the /sync stream for this device change.
	// `userID` is the the user who has changed their keys in some way.
	StoreKeyChange(ctx context.Context, userID string) (int64, error)

	// WithDeviceSignatures returns the device keys with the signatures their owners uploaded for them with
	// /keys/signatures/upload, which are stored apart from the keys. Use it for keys that leave this server, and
	// do not store the result: uploaded keys are compared with the stored ones to find out if they changed.
	WithDeviceSignatures(ctx context.Context, keys []api.DeviceMessage) ([]api.DeviceMessage, error)
}

type KeyDatabase interface {
	KeyChangeDatabase
	// ExistingOneTimeKeys returns a map of keyIDWithAlgorithm to key JSON for the given parameters. If no keys exist with this combination
	// of user/device/key/algorithm 4-uple then it is omitted from the map. Returns an error when failing to communicate with the database.
	ExistingOneTimeKeys(ctx context.Context, userID, deviceID string, keyIDsWithAlgorithms []string) (map[string]json.RawMessage, error)

	// StoreOneTimeKeys persists the given one-time keys.
	StoreOneTimeKeys(ctx context.Context, keys api.OneTimeKeys) (*api.OneTimeKeysCount, error)

	// OneTimeKeysCount returns a count of all OTKs for this device.
	OneTimeKeysCount(ctx context.Context, userID, deviceID string) (*api.OneTimeKeysCount, error)

	// StoreFallbackKeys persists the given fallback keys.
	StoreFallbackKeys(ctx context.Context, keys api.FallbackKeys) ([]string, error)

	// UnusedFallbackKeyAlgorithms returns unused fallback algorithms for this user/device.
	UnusedFallbackKeyAlgorithms(ctx context.Context, userID, deviceID string) ([]string, error)

	// DeleteFallbackKeys deletes all fallback keys for the user.
	DeleteFallbackKeys(ctx context.Context, userID, deviceID string) error

	// DeviceKeysJSON populates the KeyJSON for the given keys. If any proided `keys` have a `KeyJSON` or `StreamID` already then it will be replaced.
	DeviceKeysJSON(ctx context.Context, keys []api.DeviceMessage) error

	// StoreLocalDeviceKeys persists the given keys. Keys with the same user ID and device ID will be replaced. An empty KeyJSON removes the key
	// for this (user, device).
	// The `StreamID` for each message is set on successful insertion. In the event the key already exists, the existing StreamID is set.
	// Returns an error if there was a problem storing the keys.
	StoreLocalDeviceKeys(ctx context.Context, keys []api.DeviceMessage) error

	// RefreshLocalDeviceKeys gives the existing device keys for the given device IDs new
	// stream IDs without changing their keys, and returns them. Deleted or unknown devices
	// are skipped. The keys are read and updated in one transaction, so a concurrent
	// deletion or key replacement is not overwritten by an older snapshot.
	RefreshLocalDeviceKeys(ctx context.Context, userID string, deviceIDs []string) ([]api.DeviceMessage, error)

	// StoreRemoteDeviceKeys persists the given keys. Keys with the same user ID and device ID will be replaced. An empty KeyJSON removes the key
	// for this (user, device). Does not modify the stream ID for keys. User IDs in `clearUserIDs` will have all their device keys deleted prior
	// to insertion - use this when you have a complete snapshot of a user's keys in order to track device deletions correctly.
	StoreRemoteDeviceKeys(ctx context.Context, keys []api.DeviceMessage, clearUserIDs []string) error

	// PrevIDsExists returns true if all prev IDs exist for this user.
	PrevIDsExists(ctx context.Context, userID string, prevIDs []int64) (bool, error)

	// DeviceKeysForUser returns the device keys for the device IDs given. If the length of deviceIDs is 0, all devices are selected.
	// If there are some missing keys, they are omitted from the returned slice. There is no ordering on the returned slice.
	DeviceKeysForUser(ctx context.Context, userID string, deviceIDs []string, includeEmpty bool) ([]api.DeviceMessage, error)

	// DeleteDeviceKeys removes the device keys for a given user/device, and any accompanying
	// cross-signing signatures relating to that device.
	DeleteDeviceKeys(ctx context.Context, userID string, deviceIDs []gomatrixserverlib.KeyID) error

	// ClaimKeys based on the 3-uple of user_id, device_id and algorithm name. Returns the keys claimed. Returns no error if a key
	// cannot be claimed or if none exist for this (user, device, algorithm), instead it is omitted from the returned slice.
	ClaimKeys(ctx context.Context, userToDeviceToAlgorithm map[string]map[string]string) ([]api.OneTimeKeys, error)

	// KeyChanges returns a list of user IDs who have modified their keys from the offset given (exclusive) to the offset given (inclusive).
	// A to offset of types.OffsetNewest means no upper limit.
	// Returns the offset of the latest key change.
	KeyChanges(ctx context.Context, fromOffset, toOffset int64) (userIDs []string, latestOffset int64, err error)

	// StaleDeviceLists returns a list of user IDs ending with the domains provided who have stale device lists.
	// If no domains are given, all user IDs with stale device lists are returned.
	StaleDeviceLists(ctx context.Context, domains []spec.ServerName) ([]string, error)

	// FreshDeviceLists returns those of the users whose device list was fetched in full and has not been marked stale since.
	FreshDeviceLists(ctx context.Context, userIDs []string) ([]string, error)

	// MarkDeviceListStale sets the stale bit for this user to isStale.
	MarkDeviceListStale(ctx context.Context, userID string, isStale bool) error

	CrossSigningKeysForUser(ctx context.Context, userID string) (map[fclient.CrossSigningKeyPurpose]fclient.CrossSigningKey, error)
	CrossSigningKeysDataForUser(ctx context.Context, userID string) (types.CrossSigningKeyMap, error)
	CrossSigningSigsForTarget(ctx context.Context, originUserID, targetUserID string, targetKeyID gomatrixserverlib.KeyID) (types.CrossSigningSigMap, error)

	StoreCrossSigningKeysForUser(ctx context.Context, userID string, keyMap types.CrossSigningKeyMap) error
	StoreCrossSigningSigsForTarget(ctx context.Context, originUserID string, originKeyID gomatrixserverlib.KeyID, targetUserID string, targetKeyID gomatrixserverlib.KeyID, signature spec.Base64Bytes) error

	DeleteStaleDeviceLists(
		ctx context.Context,
		userIDs []string,
	) error
}

type Statistics interface {
	UserStatistics(ctx context.Context) (*types.UserStatistics, *types.DatabaseEngine, error)
	DailyRoomsMessages(ctx context.Context, serverName spec.ServerName) (stats types.MessageStats, activeRooms, activeE2EERooms int64, err error)
	UpsertDailyRoomsMessages(ctx context.Context, serverName spec.ServerName, stats types.MessageStats, activeRooms, activeE2EERooms int64) error
}

// Err3PIDInUse is the error returned when trying to save an association involving
// a third-party identifier which is already associated to a local user.
var Err3PIDInUse = shared.Err3PIDInUse
