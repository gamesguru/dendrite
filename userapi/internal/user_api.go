// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"golang.org/x/crypto/bcrypt"

	appserviceAPI "codefloe.com/pat-s/zendrite/appservice/api"
	clientapi "codefloe.com/pat-s/zendrite/clientapi/api"
	"codefloe.com/pat-s/zendrite/clientapi/auth/authtypes"
	"codefloe.com/pat-s/zendrite/clientapi/userutil"
	fedsenderapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/pushgateway"
	"codefloe.com/pat-s/zendrite/internal/pushrules"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	synctypes "codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/producers"
	"codefloe.com/pat-s/zendrite/userapi/storage"
	"codefloe.com/pat-s/zendrite/userapi/storage/tables"
	userapiUtil "codefloe.com/pat-s/zendrite/userapi/util"
)

// notificationRefreshTimeout bounds the detached publish that clears a room's
// unread badge after the client marks it read.
const notificationRefreshTimeout = 10 * time.Second

const deviceRenameTimeout = 30 * time.Second

type UserInternalAPI struct {
	DB                storage.UserDatabase
	KeyDatabase       storage.KeyDatabase
	SyncProducer      *producers.SyncAPI
	KeyChangeProducer *producers.KeyChange
	Config            *config.UserAPI
	HTTPClient        *http.Client

	DisableTLSValidation bool
	// AppServices is the list of all registered AS
	AppServices []config.ApplicationService
	RSAPI       rsapi.UserRoomserverAPI
	PgClient    pushgateway.Client
	FedClient   fedsenderapi.KeyserverFederationAPI
	Updater     *DeviceListUpdater

	keyQueryBackoff remoteKeyBackoff

	// localDeviceKeys has a lock for each local user, see lockLocalDeviceKeys.
	localDeviceKeys sync.Map

	postCommitRetryMu sync.Mutex
	postCommitRetries map[string]uint64

	RegisteredUsersGauge prometheus.Gauge
}

func (a *UserInternalAPI) PerformAdminCreateRegistrationToken(ctx context.Context, registrationToken *clientapi.RegistrationToken) (bool, error) {
	exists, err := a.DB.RegistrationTokenExists(ctx, *registrationToken.Token)
	if err != nil {
		return false, err
	}
	if exists {
		return false, fmt.Errorf("token: %s already exists", *registrationToken.Token)
	}
	_, err = a.DB.InsertRegistrationToken(ctx, registrationToken)
	if err != nil {
		return false, fmt.Errorf("Error creating token: %s"+err.Error(), *registrationToken.Token)
	}
	return true, nil
}

func (a *UserInternalAPI) PerformAdminListRegistrationTokens(ctx context.Context, returnAll bool, valid bool) ([]clientapi.RegistrationToken, error) {
	return a.DB.ListRegistrationTokens(ctx, returnAll, valid)
}

func (a *UserInternalAPI) PerformAdminGetRegistrationToken(ctx context.Context, tokenString string) (*clientapi.RegistrationToken, error) {
	return a.DB.GetRegistrationToken(ctx, tokenString)
}

func (a *UserInternalAPI) PerformAdminDeleteRegistrationToken(ctx context.Context, tokenString string) error {
	return a.DB.DeleteRegistrationToken(ctx, tokenString)
}

func (a *UserInternalAPI) PerformAdminUpdateRegistrationToken(ctx context.Context, tokenString string, newAttributes map[string]any) (*clientapi.RegistrationToken, error) {
	return a.DB.UpdateRegistrationToken(ctx, tokenString, newAttributes)
}

// InputAccountData stores account data for a local user and publishes an update.
// CompareAccountData makes the write conditional on ExpectedAccountData; a
// mismatch returns without an error or notification and sets res.Updated to false.
// Invalid user IDs, remote users, empty types, JSON null content, and storage
// failures return errors. Successful writes set res.Updated before fully-read
// processing and publication, whose errors propagate even though data is stored.
// Malformed ignored-user data does not prevent publication.
func (a *UserInternalAPI) InputAccountData(ctx context.Context, req *api.InputAccountDataRequest, res *api.InputAccountDataResponse) error {
	local, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		return err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return fmt.Errorf("cannot update account data of remote users (server name %s)", domain)
	}
	if req.DataType == "" {
		return fmt.Errorf("data type must not be empty")
	}
	if req.CompareAccountData {
		updated, saveErr := a.DB.SaveAccountDataIfUnchanged(ctx, local, domain, req.RoomID, req.DataType, req.ExpectedAccountData, req.AccountData)
		if saveErr != nil {
			util.GetLogger(ctx).WithError(saveErr).Error("a.DB.SaveAccountDataIfUnchanged failed")
			return fmt.Errorf("failed to save account data: %w", saveErr)
		}
		res.Updated = updated
		if !updated {
			return nil
		}
	} else if err := a.DB.SaveAccountData(ctx, local, domain, req.RoomID, req.DataType, req.AccountData); err != nil {
		util.GetLogger(ctx).WithError(err).Error("a.DB.SaveAccountData failed")
		return fmt.Errorf("failed to save account data: %w", err)
	} else {
		res.Updated = true
	}
	var ignoredUsers *synctypes.IgnoredUsers
	if req.DataType == "m.ignored_user_list" {
		ignoredUsers = &synctypes.IgnoredUsers{}
		if err := json.Unmarshal(req.AccountData, ignoredUsers); err != nil {
			util.GetLogger(ctx).WithError(err).Warn("failed to unmarshal ignored users account data")
		}
	}
	if req.DataType == "m.fully_read" {
		if err := a.setFullyRead(ctx, req); err != nil {
			return err
		}
	}
	if err := a.SyncProducer.SendAccountData(req.UserID, eventutil.AccountData{
		RoomID:       req.RoomID,
		Type:         req.DataType,
		IgnoredUsers: ignoredUsers,
	}); err != nil {
		util.GetLogger(ctx).WithError(err).Error("a.SyncProducer.SendAccountData failed")
		return fmt.Errorf("failed to send account data to output: %w", err)
	}
	return nil
}

func (a *UserInternalAPI) setFullyRead(ctx context.Context, req *api.InputAccountDataRequest) error {
	var output eventutil.ReadMarkerJSON

	if err := json.Unmarshal(req.AccountData, &output); err != nil {
		return err
	}
	localpart, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		logrus.WithError(err).Error("UserInternalAPI.setFullyRead: SplitID failure")
		return nil
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return nil
	}

	deleted, err := a.DB.DeleteNotificationsUpTo(ctx, localpart, domain, req.RoomID, uint64(spec.AsTimestamp(time.Now())))
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"user_id": req.UserID,
			"room_id": req.RoomID,
		}).Error("UserInternalAPI.setFullyRead: DeleteNotificationsUpTo failed")
		return err
	}

	// The notifications are already deleted. Publishing their new count is what
	// clears the badge in the sync API, so it must not be abandoned just
	// because the client disconnected after sending the read marker. Otherwise
	// the sync API keeps the old count until some later event for the room
	// happens to refresh it.
	publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), notificationRefreshTimeout)
	defer cancel()

	if err = a.SyncProducer.GetAndSendNotificationData(publishCtx, req.UserID, req.RoomID); err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"user_id": req.UserID,
			"room_id": req.RoomID,
			"deleted": deleted,
		}).Error("UserInternalAPI.setFullyRead: GetAndSendNotificationData failed")
		return err
	}

	// nothing changed, no need to notify the push gateway
	if !deleted {
		return nil
	}

	if err = userapiUtil.NotifyUserCountsAsync(publishCtx, a.PgClient, localpart, domain, a.DB); err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"user_id": req.UserID,
			"room_id": req.RoomID,
		}).Error("UserInternalAPI.setFullyRead: NotifyUserCounts failed")
		return err
	}
	return nil
}

func postRegisterJoinRooms(cfg *config.UserAPI, acc *api.Account, rsAPI rsapi.UserRoomserverAPI) {
	// POST register behavior: check if the user is a normal user.
	// If the user is a normal user, add user to room specified in the configuration "auto_join_rooms".
	// Call guests only join the rooms of the calls they are given links to.
	if acc.AccountType != api.AccountTypeAppService && acc.AccountType != api.AccountTypeCallGuest && acc.AppServiceID == "" {
		for room := range cfg.AutoJoinRooms {
			userID := userutil.MakeUserID(acc.Localpart, cfg.Matrix.ServerName)
			err := addUserToRoom(context.Background(), rsAPI, cfg.AutoJoinRooms[room], acc.Localpart, userID)
			if err != nil {
				logrus.WithFields(logrus.Fields{
					"user_id": userID,
					"room":    cfg.AutoJoinRooms[room],
				}).WithError(err).Errorf("user failed to auto-join room")
			}
		}
	}
}

// Add user to a room. This function currently working for auto_join_rooms config,
// which can add a newly registered user to a specified room.
func addUserToRoom(
	ctx context.Context,
	rsAPI rsapi.UserRoomserverAPI,
	roomID string,
	username string,
	userID string,
) error {
	addGroupContent := make(map[string]any)
	// This make sure the user's username can be displayed correctly.
	// Because the newly-registered user doesn't have an avatar, the avatar_url is not needed.
	addGroupContent["displayname"] = username
	joinReq := rsapi.PerformJoinRequest{
		RoomIDOrAlias: roomID,
		UserID:        userID,
		Content:       addGroupContent,
	}
	_, _, err := rsAPI.PerformJoin(ctx, &joinReq)
	return err
}

func (a *UserInternalAPI) PerformAccountCreation(ctx context.Context, req *api.PerformAccountCreationRequest, res *api.PerformAccountCreationResponse) error {
	serverName := req.ServerName
	if serverName == "" {
		serverName = a.Config.Matrix.ServerName
	}
	if !a.Config.Matrix.IsLocalServerName(serverName) {
		return fmt.Errorf("server name %s is not local", serverName)
	}
	acc, err := a.DB.CreateAccount(ctx, req.Localpart, serverName, req.Password, req.AppServiceID, req.AccountType)
	if err != nil {
		if errors.Is(err, sqlutil.ErrUserExists) { // This account already exists
			switch req.OnConflict {
			case api.ConflictUpdate:
				break
			case api.ConflictAbort:
				return &api.ErrorConflict{
					Message: err.Error(),
				}
			}
		}
		// account already exists
		res.AccountCreated = false
		res.Account = &api.Account{
			AppServiceID: req.AppServiceID,
			Localpart:    req.Localpart,
			ServerName:   serverName,
			UserID:       fmt.Sprintf("@%s:%s", req.Localpart, serverName),
			AccountType:  req.AccountType,
		}
		return nil
	}
	if a.RegisteredUsersGauge != nil {
		count, countErr := a.DB.CountAccounts(ctx)
		if countErr != nil {
			util.GetLogger(ctx).WithError(countErr).Error("failed to update registered users Prometheus metric")
		} else {
			a.RegisteredUsersGauge.Set(float64(count))
		}
	}

	// Inform the SyncAPI about the newly created push_rules
	if err = a.SyncProducer.SendAccountData(acc.UserID, eventutil.AccountData{
		Type: "m.push_rules",
	}); err != nil {
		util.GetLogger(ctx).WithFields(logrus.Fields{
			"user_id": acc.UserID,
		}).WithError(err).Warn("failed to send account data to the SyncAPI")
	}

	if req.AccountType == api.AccountTypeGuest {
		res.AccountCreated = true
		res.Account = acc
		return nil
	}

	if _, _, err = a.DB.SetDisplayName(ctx, req.Localpart, serverName, req.Localpart); err != nil {
		return fmt.Errorf("a.DB.SetDisplayName: %w", err)
	}

	postRegisterJoinRooms(a.Config, acc, a.RSAPI) //nolint:contextcheck

	res.AccountCreated = true
	res.Account = acc
	return nil
}

func (a *UserInternalAPI) PerformPasswordUpdate(ctx context.Context, req *api.PerformPasswordUpdateRequest, res *api.PerformPasswordUpdateResponse) error {
	if !a.Config.Matrix.IsLocalServerName(req.ServerName) {
		return fmt.Errorf("server name %s is not local", req.ServerName)
	}
	if err := a.DB.SetPassword(ctx, req.Localpart, req.ServerName, req.Password); err != nil {
		return err
	}
	if req.LogoutDevices {
		if _, err := a.DB.RemoveAllDevices(context.Background(), req.Localpart, req.ServerName, ""); err != nil { //nolint:contextcheck
			return err
		}
	}
	res.PasswordUpdated = true
	return nil
}

func (a *UserInternalAPI) PerformDeviceCreation(ctx context.Context, req *api.PerformDeviceCreationRequest, res *api.PerformDeviceCreationResponse) error {
	serverName := req.ServerName
	if serverName == "" {
		serverName = a.Config.Matrix.ServerName
	}
	if !a.Config.Matrix.IsLocalServerName(serverName) {
		return fmt.Errorf("server name %s is not local", serverName)
	}
	// If a device ID was specified, check if it already exists and
	// avoid sending an empty device list update which would remove
	// existing device keys.
	isExisting := false
	if req.DeviceID != nil && *req.DeviceID != "" {
		existingDev, err := a.DB.GetDeviceByID(ctx, req.Localpart, req.ServerName, *req.DeviceID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		isExisting = existingDev.ID == *req.DeviceID
	}
	util.GetLogger(ctx).WithFields(logrus.Fields{
		"localpart":    req.Localpart,
		"device_id":    req.DeviceID,
		"display_name": req.DeviceDisplayName,
	}).Info("PerformDeviceCreation")
	dev, err := a.DB.CreateDevice(ctx, req.Localpart, serverName, req.DeviceID, req.AccessToken, req.DeviceDisplayName, req.IPAddr, req.UserAgent)
	if err != nil {
		return err
	}
	if req.RefreshToken != "" {
		if err = a.DB.SetDeviceRefreshToken(ctx, req.Localpart, serverName, dev.ID, req.AccessTokenExpiresTS, hashRefreshToken(req.RefreshToken)); err != nil {
			return err
		}
		dev.AccessTokenExpiresTS = req.AccessTokenExpiresTS
	}
	res.DeviceCreated = true
	res.Device = dev
	if req.NoDeviceListUpdate || isExisting {
		return nil
	}
	// create empty device keys and upload them to trigger device list changes
	return a.deviceListUpdate(dev.UserID, []string{dev.ID}, req.FromRegistration) //nolint:contextcheck
}

// PerformRefreshToken replaces the access and refresh tokens of the device
// that holds the given refresh token (MSC2918).
func (a *UserInternalAPI) PerformRefreshToken(ctx context.Context, req *api.PerformRefreshTokenRequest, res *api.PerformRefreshTokenResponse) error {
	refreshTokenHash := hashRefreshToken(req.RefreshToken)
	// A locked account cannot obtain new access tokens (MSC3939). Check
	// before rotating, so the client keeps its current tokens.
	localpart, domain, err := a.DB.GetRefreshTokenOwner(ctx, refreshTokenHash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	acc, err := a.DB.GetAccountByLocalpart(ctx, localpart, domain)
	if err != nil {
		return err
	}
	if acc.Locked {
		res.Locked = true
		return nil
	}
	dev, err := a.DB.RefreshDeviceTokens(ctx, refreshTokenHash, req.AccessToken, req.AccessTokenExpiresTS, hashRefreshToken(req.NewRefreshToken))
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	res.Device = dev
	return err
}

// hashRefreshToken returns the form of a refresh token that is stored, so a
// database leak does not reveal usable refresh tokens.
func hashRefreshToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// PerformDeviceDeletion removes a local user's requested devices, their local
// notification settings, and keys, then publishes device-list updates. An empty
// DeviceIDs removes all devices except ExceptDeviceID. Invalid user IDs, remote
// users, and device-removal errors stop processing. Notification-setting cleanup
// errors are combined with later errors and do not prevent key cleanup; key
// cleanup errors prevent the final device-list update. Completed deletions are
// not rolled back by later failures.
func (a *UserInternalAPI) PerformDeviceDeletion(ctx context.Context, req *api.PerformDeviceDeletionRequest, res *api.PerformDeviceDeletionResponse) error {
	util.GetLogger(ctx).WithField("user_id", req.UserID).WithField("devices", req.DeviceIDs).Info("PerformDeviceDeletion")
	local, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		return err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return fmt.Errorf("cannot PerformDeviceDeletion of remote users (server name %s)", domain)
	}
	deletedDeviceIDs := req.DeviceIDs
	if len(req.DeviceIDs) == 0 {
		var devices []api.Device
		devices, err = a.DB.RemoveAllDevices(ctx, local, domain, req.ExceptDeviceID)
		for _, d := range devices {
			deletedDeviceIDs = append(deletedDeviceIDs, d.ID)
		}
	} else {
		err = a.DB.RemoveDevices(ctx, local, domain, req.DeviceIDs)
	}
	if err != nil {
		return err
	}
	// MSC3890: local notification settings are keyed by device ID and must
	// disappear with the device.
	// A failure here must not skip the key cleanup below; report it after.
	var accountDataErrs []error
	for _, deviceID := range deletedDeviceIDs {
		dataType := "org.matrix.msc3890.local_notification_settings." + deviceID
		if err = a.DB.DeleteAccountDataByType(ctx, local, domain, "", dataType); err != nil {
			accountDataErrs = append(accountDataErrs, fmt.Errorf("a.DB.DeleteAccountDataByType(%s): %w", dataType, err))
		}
	}
	// Ask the keyserver to delete device keys and signatures for those devices
	deleteReq := &api.PerformDeleteKeysRequest{
		UserID: req.UserID,
	}
	for _, keyID := range deletedDeviceIDs {
		deleteReq.KeyIDs = append(deleteReq.KeyIDs, gomatrixserverlib.KeyID(keyID))
	}
	deleteRes := &api.PerformDeleteKeysResponse{}
	if err := a.PerformDeleteKeys(ctx, deleteReq, deleteRes); err != nil {
		return errors.Join(append(accountDataErrs, err)...)
	}
	if err := deleteRes.Error; err != nil {
		return errors.Join(append(accountDataErrs, fmt.Errorf("a.KeyAPI.PerformDeleteKeys: %w", err))...)
	}
	// create empty device keys and upload them to delete what was once there and trigger device list changes
	err = a.deviceListUpdate(req.UserID, deletedDeviceIDs, false) //nolint:contextcheck
	return errors.Join(append(accountDataErrs, err)...)
}

func (a *UserInternalAPI) deviceListUpdate(userID string, deviceIDs []string, fromRegistration bool) error {
	deviceKeys := make([]api.DeviceKeys, len(deviceIDs))
	for i, did := range deviceIDs {
		deviceKeys[i] = api.DeviceKeys{
			UserID:   userID,
			DeviceID: did,
			KeyJSON:  nil,
		}
	}

	var uploadRes api.PerformUploadKeysResponse
	if err := a.PerformUploadKeys(context.Background(), &api.PerformUploadKeysRequest{
		UserID:           userID,
		DeviceKeys:       deviceKeys,
		FromRegistration: fromRegistration,
	}, &uploadRes); err != nil {
		return err
	}
	if uploadRes.Error != nil {
		return fmt.Errorf("failed to delete device keys: %w", uploadRes.Error)
	}
	if len(uploadRes.KeyErrors) > 0 {
		return fmt.Errorf("failed to delete device keys, key errors: %+v", uploadRes.KeyErrors)
	}
	return nil
}

func (a *UserInternalAPI) PerformLastSeenUpdate(
	ctx context.Context,
	req *api.PerformLastSeenUpdateRequest,
	res *api.PerformLastSeenUpdateResponse,
) error {
	localpart, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		return fmt.Errorf("gomatrixserverlib.SplitID: %w", err)
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return fmt.Errorf("server name %s is not local", domain)
	}
	if err := a.DB.UpdateDeviceLastSeen(ctx, localpart, domain, req.DeviceID, req.RemoteAddr, req.UserAgent); err != nil {
		return fmt.Errorf("a.DeviceDB.UpdateDeviceLastSeen: %w", err)
	}
	return nil
}

func (a *UserInternalAPI) PerformDeviceUpdate(ctx context.Context, req *api.PerformDeviceUpdateRequest, res *api.PerformDeviceUpdateResponse) error {
	localpart, domain, err := gomatrixserverlib.SplitID('@', req.RequestingUserID)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Error("gomatrixserverlib.SplitID failed")
		return err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return fmt.Errorf("server name %s is not local", domain)
	}
	dev, err := a.DB.GetDeviceByID(ctx, localpart, domain, req.DeviceID)
	if errors.Is(err, sql.ErrNoRows) {
		res.DeviceExists = false
		return nil
	} else if err != nil {
		util.GetLogger(ctx).WithError(err).Error("deviceDB.GetDeviceByID failed")
		return err
	}
	res.DeviceExists = true

	if req.DisplayName != nil {
		updateKeys := dev.DisplayName != *req.DisplayName
		if !updateKeys {
			// The key database may already lag behind the device row after a
			// partial rename. Check the stored key names too, so retrying the
			// same rename completes that update rather than skipping it.
			keys, keyErr := a.KeyDatabase.DeviceKeysForUser(ctx, req.RequestingUserID, []string{req.DeviceID}, true)
			if keyErr != nil {
				return fmt.Errorf("querying device keys for rename: %w", keyErr)
			}
			for _, key := range keys {
				if key.DeviceID == req.DeviceID && key.DisplayName != *req.DisplayName {
					updateKeys = true
					break
				}
			}
		}
		if updateKeys {
			// Display name has changed: update the device key before the device row,
			// so a failed key lookup leaves the old name and the rename can be retried.
			var uploadRes api.PerformUploadKeysResponse
			if err := a.PerformUploadKeys(context.Background(), &api.PerformUploadKeysRequest{ //nolint:contextcheck
				UserID: req.RequestingUserID,
				DeviceKeys: []api.DeviceKeys{
					{
						DeviceID:    dev.ID,
						DisplayName: *req.DisplayName,
						KeyJSON:     nil,
						UserID:      dev.UserID,
					},
				},
				OnlyDisplayNameUpdates: true,
			}, &uploadRes); err != nil {
				return err
			}
			if uploadRes.Error != nil {
				return fmt.Errorf("failed to update device key display name: %w", uploadRes.Error)
			}
			if len(uploadRes.KeyErrors) > 0 {
				return fmt.Errorf("failed to update device key display name, key errors: %+v", uploadRes.KeyErrors)
			}
		}
	}
	// Other servers may already have been told the new name, so finish the rename
	// even if the client disconnected.
	updateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deviceRenameTimeout)
	defer cancel()
	if err = a.DB.UpdateDevice(updateCtx, localpart, domain, req.DeviceID, req.DisplayName); err != nil {
		util.GetLogger(ctx).WithError(err).Error("deviceDB.UpdateDevice failed")
		return err
	}
	return nil
}

var ErrIsRemoteServer = errors.New("cannot query profile of remote users")

func (a *UserInternalAPI) QueryProfile(ctx context.Context, userID string) (*authtypes.Profile, error) {
	local, domain, err := gomatrixserverlib.SplitID('@', userID)
	if err != nil {
		return nil, err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return nil, ErrIsRemoteServer
	}
	prof, err := a.DB.GetProfileByLocalpart(ctx, local, domain)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, appserviceAPI.ErrProfileNotExists
		}
		return nil, err
	}
	return prof, nil
}

func (a *UserInternalAPI) QuerySearchProfiles(ctx context.Context, req *api.QuerySearchProfilesRequest, res *api.QuerySearchProfilesResponse) error {
	profiles, err := a.DB.SearchProfiles(ctx, req.SearchString, req.Limit)
	if err != nil {
		return err
	}
	res.Profiles = profiles
	return nil
}

func (a *UserInternalAPI) QueryDeviceInfos(ctx context.Context, req *api.QueryDeviceInfosRequest, res *api.QueryDeviceInfosResponse) error {
	devices, err := a.DB.GetDevicesByID(ctx, req.DeviceIDs)
	if err != nil {
		return err
	}
	res.DeviceInfo = make(map[string]struct {
		DisplayName string
		UserID      string
	})
	for _, d := range devices {
		res.DeviceInfo[d.ID] = struct {
			DisplayName string
			UserID      string
		}{
			DisplayName: d.DisplayName,
			UserID:      d.UserID,
		}
	}
	return nil
}

func (a *UserInternalAPI) QueryDevices(ctx context.Context, req *api.QueryDevicesRequest, res *api.QueryDevicesResponse) error {
	local, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		return err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return fmt.Errorf("cannot query devices of remote users (server name %s)", domain)
	}
	devs, err := a.DB.GetDevicesByLocalpart(ctx, local, domain)
	if err != nil {
		return err
	}
	res.UserExists = true
	res.Devices = devs
	return nil
}

func (a *UserInternalAPI) QueryAccountData(ctx context.Context, req *api.QueryAccountDataRequest, res *api.QueryAccountDataResponse) error {
	local, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		return err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return fmt.Errorf("cannot query account data of remote users (server name %s)", domain)
	}
	if req.DataType != "" {
		var data json.RawMessage
		data, err = a.DB.GetAccountDataByType(ctx, local, domain, req.RoomID, req.DataType)
		if err != nil {
			return err
		}
		res.RoomAccountData = make(map[string]map[string]json.RawMessage)
		res.GlobalAccountData = make(map[string]json.RawMessage)
		if data != nil {
			if req.RoomID != "" {
				if _, ok := res.RoomAccountData[req.RoomID]; !ok {
					res.RoomAccountData[req.RoomID] = make(map[string]json.RawMessage)
				}
				res.RoomAccountData[req.RoomID][req.DataType] = data
			} else {
				res.GlobalAccountData[req.DataType] = data
			}
		}
		return nil
	}
	global, rooms, err := a.DB.GetAccountData(ctx, local, domain)
	if err != nil {
		return err
	}
	res.RoomAccountData = rooms
	res.GlobalAccountData = global
	return nil
}

func (a *UserInternalAPI) QueryAccessToken(ctx context.Context, req *api.QueryAccessTokenRequest, res *api.QueryAccessTokenResponse) error {
	if a.Config.MSCs != nil && a.Config.MSCs.Enabled("msc3861") {
		return a.queryAccessTokenMSC3861(ctx, req, res)
	}
	appServiceDevice, err := a.queryAppServiceToken(ctx, req.AccessToken, req.AppServiceUserID)
	if err != nil || appServiceDevice != nil {
		if err != nil {
			res.Err = err.Error()
		}
		res.Device = appServiceDevice

		return nil
	}
	// If the provided token wasn't an as_token (both err and appServiceDevice are nil), continue with normal auth.
	device, err := a.DB.GetDeviceByAccessToken(ctx, req.AccessToken)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	if device.AccessTokenExpiresTS != 0 && time.Now().UnixMilli() >= device.AccessTokenExpiresTS {
		// The client must use its refresh token to get a new access token.
		res.SoftLogout = true
		return nil
	}
	if device.PrevRefreshTokenValid {
		// The client received its new tokens, so the refresh token it used
		// to obtain them can no longer be repeated.
		if err = a.DB.ClearPrevRefreshToken(ctx, req.AccessToken); err != nil {
			return err
		}
		device.PrevRefreshTokenValid = false
	}
	localPart, domain, err := gomatrixserverlib.SplitID('@', device.UserID)
	if err != nil {
		return err
	}
	if !a.Config.Matrix.IsLocalServerName(domain) {
		return nil
	}
	acc, err := a.DB.GetAccountByLocalpart(ctx, localPart, domain)
	if err != nil {
		return err
	}
	device.AccountType = acc.AccountType
	device.Locked = acc.Locked
	device.Suspended = acc.Suspended
	res.Device = device
	return nil
}

func (a *UserInternalAPI) QueryAccountByLocalpart(ctx context.Context, req *api.QueryAccountByLocalpartRequest, res *api.QueryAccountByLocalpartResponse) (err error) {
	res.Account, err = a.DB.GetAccountByLocalpart(ctx, req.Localpart, req.ServerName)
	return
}

// PerformAccountLock locks or unlocks a local account (MSC3939). Sessions are
// kept either way, so an unlocked user carries on without logging in again.
func (a *UserInternalAPI) PerformAccountLock(ctx context.Context, localpart string, serverName spec.ServerName, locked bool) error {
	return a.DB.SetAccountLocked(ctx, localpart, serverName, locked)
}

// PerformAccountSuspension suspends or unsuspends a local account (MSC3823).
func (a *UserInternalAPI) PerformAccountSuspension(ctx context.Context, localpart string, serverName spec.ServerName, suspended bool) error {
	return a.DB.SetAccountSuspended(ctx, localpart, serverName, suspended)
}

// IsAccountDeactivated reports whether the given local account is deactivated.
func (a *UserInternalAPI) IsAccountDeactivated(ctx context.Context, localpart string, serverName spec.ServerName) (bool, error) {
	return a.DB.IsAccountDeactivated(ctx, localpart, serverName)
}

// Return the appservice 'device' or nil if the token is not an appservice. Returns an error if there was a problem
// creating a 'device'.
func (a *UserInternalAPI) queryAppServiceToken(ctx context.Context, token, appServiceUserID string) (*api.Device, error) {
	// Search for app service with given access_token
	var appService *config.ApplicationService
	for _, as := range a.AppServices {
		if as.ASToken == token {
			appService = &as
			break
		}
	}
	if appService == nil {
		return nil, nil
	}

	// Create a dummy device for AS user
	dev := api.Device{
		// Use AS dummy device ID
		ID: "AS_Device",
		// AS dummy device has AS's token.
		AccessToken:  token,
		AppserviceID: appService.ID,
		AccountType:  api.AccountTypeAppService,
	}

	if appServiceUserID == "" {
		// No user_id was supplied, so the token acts as the sender_localpart.
		dev.UserID = fmt.Sprintf("@%s:%s", appService.SenderLocalpart, a.Config.Matrix.ServerName)
		return &dev, nil
	}

	localpart, domain, err := userutil.ParseUsernameParam(appServiceUserID, a.Config.Matrix)
	if err != nil {
		return nil, err
	}

	if localpart != "" { // AS is masquerading as another user
		// Verify that the user is registered
		account, err := a.DB.GetAccountByLocalpart(ctx, localpart, domain)
		// Verify that the account exists and either appServiceID matches or
		// it belongs to the appservice user namespaces
		if err == nil && (account.AppServiceID == appService.ID || appService.IsInterestedInUserID(appServiceUserID)) {
			// Set the userID of dummy device
			dev.UserID = appServiceUserID
			return &dev, nil
		}
		return nil, &api.ErrorForbidden{Message: "appservice has not registered this user"}
	}

	// AS is not masquerading as any user, so use AS's sender_localpart
	dev.UserID = appService.SenderLocalpart
	return &dev, nil
}

// PerformAccountDeactivation deactivates the user's account, removing all ability for the user to login again.
func (a *UserInternalAPI) PerformAccountDeactivation(ctx context.Context, req *api.PerformAccountDeactivationRequest, res *api.PerformAccountDeactivationResponse) error {
	serverName := req.ServerName
	if serverName == "" {
		serverName = a.Config.Matrix.ServerName
	}
	if !a.Config.Matrix.IsLocalServerName(serverName) {
		return fmt.Errorf("server name %q not locally configured", serverName)
	}

	userID := fmt.Sprintf("@%s:%s", req.Localpart, serverName)
	_, err := a.RSAPI.PerformAdminEvacuateUser(ctx, userID)
	if err != nil {
		logrus.WithError(err).WithField("userID", userID).Errorf("Failed to evacuate user after account deactivation")
	}

	deviceReq := &api.PerformDeviceDeletionRequest{
		UserID: fmt.Sprintf("@%s:%s", req.Localpart, serverName),
	}
	deviceRes := &api.PerformDeviceDeletionResponse{}
	if err = a.PerformDeviceDeletion(ctx, deviceReq, deviceRes); err != nil {
		return err
	}

	pusherReq := &api.PerformPusherDeletionRequest{
		Localpart: req.Localpart,
	}
	if err = a.PerformPusherDeletion(ctx, pusherReq, &struct{}{}); err != nil {
		return err
	}

	if req.Erase {
		if err = a.eraseAccount(ctx, req.Localpart, serverName); err != nil {
			return err
		}
	}

	err = a.DB.DeactivateAccount(ctx, req.Localpart, serverName)
	res.AccountDeactivated = err == nil
	return err
}

// eraseAccount handles an erasure request (MSC4025). The roomserver serves
// the user's events redacted from now on to anyone who was not in the room
// when they were sent; no redaction events are sent. The user's account data
// and 3PIDs are deleted.
func (a *UserInternalAPI) eraseAccount(ctx context.Context, localpart string, serverName spec.ServerName) error {
	userID, err := spec.NewUserID(fmt.Sprintf("@%s:%s", localpart, serverName), true)
	if err != nil {
		return err
	}
	if err = a.RSAPI.PerformUserErasure(ctx, *userID, true); err != nil {
		return fmt.Errorf("a.RSAPI.PerformUserErasure: %w", err)
	}
	if err = a.DB.RemoveAllAccountData(ctx, localpart, serverName); err != nil {
		return fmt.Errorf("a.DB.RemoveAllAccountData: %w", err)
	}
	threepids, err := a.DB.GetThreePIDsForLocalpart(ctx, localpart, serverName)
	if err != nil {
		return fmt.Errorf("a.DB.GetThreePIDsForLocalpart: %w", err)
	}
	for _, threepid := range threepids {
		if err = a.DB.RemoveThreePIDAssociation(ctx, threepid.Address, threepid.Medium, localpart, serverName); err != nil {
			return fmt.Errorf("a.DB.RemoveThreePIDAssociation: %w", err)
		}
	}
	return nil
}

// PerformAccountReactivation re-enables login for a previously deactivated
// account. It fails with sql.ErrNoRows when the account does not exist so
// callers can distinguish "unknown user" from a failed update.
func (a *UserInternalAPI) PerformAccountReactivation(ctx context.Context, req *api.PerformAccountReactivationRequest, res *api.PerformAccountReactivationResponse) error {
	serverName := req.ServerName
	if serverName == "" {
		serverName = a.Config.Matrix.ServerName
	}
	if !a.Config.Matrix.IsLocalServerName(serverName) {
		return fmt.Errorf("server name %q not locally configured", serverName)
	}

	if err := a.DB.ReactivateAccount(ctx, req.Localpart, serverName); err != nil {
		return err
	}
	// A reactivated user is no longer erased, as in Synapse.
	userID, err := spec.NewUserID(fmt.Sprintf("@%s:%s", req.Localpart, serverName), true)
	if err != nil {
		return err
	}
	if err = a.RSAPI.PerformUserErasure(ctx, *userID, false); err != nil {
		return fmt.Errorf("a.RSAPI.PerformUserErasure: %w", err)
	}
	res.AccountReactivated = true
	return nil
}

// PerformOpenIDTokenCreation creates a new token that a relying party uses to authenticate a user.
func (a *UserInternalAPI) PerformOpenIDTokenCreation(ctx context.Context, req *api.PerformOpenIDTokenCreationRequest, res *api.PerformOpenIDTokenCreationResponse) error {
	token := util.RandomString(24) //nolint:mnd

	exp, err := a.DB.CreateOpenIDToken(ctx, token, req.UserID)

	res.Token = api.OpenIDToken{
		Token:       token,
		UserID:      req.UserID,
		ExpiresAtMS: exp,
	}

	return err
}

// QueryOpenIDToken validates that the OpenID token was issued for the user, the replying party uses this for validation.
func (a *UserInternalAPI) QueryOpenIDToken(ctx context.Context, req *api.QueryOpenIDTokenRequest, res *api.QueryOpenIDTokenResponse) error {
	openIDTokenAttrs, err := a.DB.GetOpenIDTokenAttributes(ctx, req.Token)
	if err != nil {
		return err
	}

	res.Sub = openIDTokenAttrs.UserID
	res.ExpiresAtMS = openIDTokenAttrs.ExpiresAtMS

	return nil
}

func (a *UserInternalAPI) DeleteKeyBackup(ctx context.Context, userID, version string) (bool, error) {
	return a.DB.DeleteKeyBackup(ctx, userID, version)
}

func (a *UserInternalAPI) PerformKeyBackup(ctx context.Context, req *api.PerformKeyBackupRequest) (string, error) {
	// Create metadata
	return a.DB.CreateKeyBackup(ctx, req.UserID, req.Algorithm, req.AuthData)
}

func (a *UserInternalAPI) UpdateBackupKeyAuthData(ctx context.Context, req *api.PerformKeyBackupRequest) (*api.PerformKeyBackupResponse, error) {
	res := &api.PerformKeyBackupResponse{}
	// Update metadata
	if len(req.Keys.Rooms) == 0 {
		err := a.DB.UpdateKeyBackupAuthData(ctx, req.UserID, req.Version, req.AuthData)
		res.Exists = err == nil
		res.Version = req.Version
		if err != nil {
			return res, fmt.Errorf("failed to update backup: %w", err)
		}
		return res, nil
	}
	// Upload Keys for a specific version metadata
	return a.uploadBackupKeys(ctx, req)
}

func (a *UserInternalAPI) uploadBackupKeys(ctx context.Context, req *api.PerformKeyBackupRequest) (*api.PerformKeyBackupResponse, error) {
	res := &api.PerformKeyBackupResponse{}
	// you can only upload keys for the CURRENT version
	version, algorithm, _, etag, deleted, err := a.DB.GetKeyBackup(ctx, req.UserID, "")
	_, _ = algorithm, etag
	if err != nil {
		return res, fmt.Errorf("failed to query version: %w", err)
	}
	if deleted {
		return res, fmt.Errorf("backup was deleted")
	}
	if version != req.Version {
		return res, spec.WrongBackupVersionError(version)
	}
	res.Exists = true
	res.Version = version

	// map keys to a form we can upload more easily - the map ensures we have no duplicates.
	var uploads []api.InternalKeyBackupSession
	for roomID, data := range req.Keys.Rooms {
		for sessionID, sessionData := range data.Sessions {
			uploads = append(uploads, api.InternalKeyBackupSession{
				RoomID:           roomID,
				SessionID:        sessionID,
				KeyBackupSession: sessionData,
			})
		}
	}
	count, etag, err := a.DB.UpsertBackupKeys(ctx, version, req.UserID, uploads)
	if err != nil {
		return res, fmt.Errorf("failed to upsert keys: %w", err)
	}
	res.KeyCount = count
	res.KeyETag = etag
	return res, nil
}

func (a *UserInternalAPI) DeleteBackupKeys(ctx context.Context, req *api.DeleteBackupKeysRequest) (*api.PerformKeyBackupResponse, error) {
	res := &api.PerformKeyBackupResponse{Version: req.Version}
	count, etag, err := a.DB.DeleteBackupKeys(ctx, req.Version, req.UserID, req.RoomID, req.SessionID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) || errors.Is(err, strconv.ErrSyntax) || errors.Is(err, strconv.ErrRange) {
			return res, nil
		}
		return res, fmt.Errorf("failed to delete keys: %w", err)
	}
	res.Exists = true
	res.KeyCount = count
	res.KeyETag = etag
	return res, nil
}

func (a *UserInternalAPI) QueryKeyBackup(ctx context.Context, req *api.QueryKeyBackupRequest) (*api.QueryKeyBackupResponse, error) {
	res := &api.QueryKeyBackupResponse{}
	version, algorithm, authData, etag, deleted, err := a.DB.GetKeyBackup(ctx, req.UserID, req.Version)
	res.Version = version
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return res, nil
		}
		if errors.Is(err, strconv.ErrSyntax) {
			return res, nil
		}
		return res, fmt.Errorf("failed to query key backup: %w", err)
	}
	res.Algorithm = algorithm
	res.AuthData = authData
	res.ETag = etag
	res.Exists = !deleted

	if !req.ReturnKeys {
		res.Count, err = a.DB.CountBackupKeys(ctx, version, req.UserID)
		if err != nil {
			return res, fmt.Errorf("failed to count keys: %w", err)
		}
		return res, nil
	}

	result, err := a.DB.GetBackupKeys(ctx, version, req.UserID, req.KeysForRoomID, req.KeysForSessionID)
	if err != nil {
		return res, fmt.Errorf("failed to query keys: %w", err)
	}
	res.Keys = result
	return res, nil
}

func (a *UserInternalAPI) QueryNotifications(ctx context.Context, req *api.QueryNotificationsRequest, res *api.QueryNotificationsResponse) error {
	if req.Limit <= 0 || req.Limit > 1000 {
		req.Limit = 1000
	}

	var fromID int64
	var err error
	if req.From != "" {
		fromID, err = strconv.ParseInt(req.From, 10, 64)
		if err != nil {
			return fmt.Errorf("QueryNotifications: parsing 'from': %w", err)
		}
	}
	filter := tables.AllNotifications
	if req.Only == "highlight" {
		filter = tables.HighlightNotifications
	}
	notifs, lastID, err := a.DB.GetNotifications(ctx, req.Localpart, req.ServerName, fromID, req.Limit, filter)
	if err != nil {
		return err
	}
	if notifs == nil {
		// This ensures empty is JSON-encoded as [] instead of null.
		notifs = []*api.Notification{}
	}
	res.Notifications = notifs
	res.NextToken = ""
	if lastID >= 0 {
		res.NextToken = strconv.FormatInt(lastID, 10)
	}
	return nil
}

func (a *UserInternalAPI) PerformPusherSet(ctx context.Context, req *api.PerformPusherSetRequest, res *struct{}) error {
	util.GetLogger(ctx).WithFields(logrus.Fields{
		"localpart":    req.Localpart,
		"pushkey":      req.PushKey,
		"display_name": req.AppDisplayName,
	}).Info("PerformPusherCreation")
	if !req.Append {
		err := a.DB.RemovePushers(ctx, req.AppID, req.PushKey)
		if err != nil {
			return err
		}
	}
	if req.Kind == "" {
		return a.DB.RemovePusher(ctx, req.AppID, req.PushKey, req.Localpart, req.ServerName)
	}
	if req.PushKeyTS == 0 {
		req.PushKeyTS = time.Now().Unix()
	}
	return a.DB.UpsertPusher(ctx, req.Pusher, req.Localpart, req.ServerName)
}

func (a *UserInternalAPI) PerformPusherDeletion(ctx context.Context, req *api.PerformPusherDeletionRequest, res *struct{}) error {
	pushers, err := a.DB.GetPushers(ctx, req.Localpart, req.ServerName)
	if err != nil {
		return err
	}
	for i := range pushers {
		logrus.Warnf("pusher session: %d, req session: %d", pushers[i].SessionID, req.SessionID)
		if pushers[i].SessionID != req.SessionID {
			err := a.DB.RemovePusher(ctx, pushers[i].AppID, pushers[i].PushKey, req.Localpart, req.ServerName)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *UserInternalAPI) QueryPushers(ctx context.Context, req *api.QueryPushersRequest, res *api.QueryPushersResponse) error {
	var err error
	res.Pushers, err = a.DB.GetPushers(ctx, req.Localpart, req.ServerName)
	return err
}

func (a *UserInternalAPI) PerformPushRulesPut(
	ctx context.Context,
	userID string,
	ruleSets *pushrules.AccountRuleSets,
) error {
	bs, err := json.Marshal(ruleSets)
	if err != nil {
		return err
	}
	userReq := api.InputAccountDataRequest{
		UserID:      userID,
		DataType:    pushRulesAccountDataType,
		AccountData: json.RawMessage(bs),
	}
	var userRes api.InputAccountDataResponse // empty
	return a.InputAccountData(ctx, &userReq, &userRes)
}

func (a *UserInternalAPI) QueryPushRules(ctx context.Context, userID string) (*pushrules.AccountRuleSets, error) {
	localpart, domain, err := gomatrixserverlib.SplitID('@', userID)
	if err != nil {
		return nil, fmt.Errorf("failed to split user ID %q for push rules", userID)
	}
	return a.DB.QueryPushRules(ctx, localpart, domain)
}

func (a *UserInternalAPI) SetAvatarURL(ctx context.Context, localpart string, serverName spec.ServerName, avatarURL string) (*authtypes.Profile, bool, error) {
	return a.DB.SetAvatarURL(ctx, localpart, serverName, avatarURL)
}

func (a *UserInternalAPI) QueryNumericLocalpart(ctx context.Context, req *api.QueryNumericLocalpartRequest, res *api.QueryNumericLocalpartResponse) error {
	id, err := a.DB.GetNewNumericLocalpart(ctx, req.ServerName)
	if err != nil {
		return err
	}
	res.ID = id
	return nil
}

func (a *UserInternalAPI) QueryAccountAvailability(ctx context.Context, req *api.QueryAccountAvailabilityRequest, res *api.QueryAccountAvailabilityResponse) error {
	var err error
	res.Available, err = a.DB.CheckAccountAvailability(ctx, req.Localpart, req.ServerName)
	return err
}

func (a *UserInternalAPI) QueryAccountByPassword(ctx context.Context, req *api.QueryAccountByPasswordRequest, res *api.QueryAccountByPasswordResponse) error {
	acc, err := a.DB.GetAccountByPassword(ctx, req.Localpart, req.ServerName, req.PlaintextPassword)
	switch {
	case errors.Is(err, sql.ErrNoRows): // user does not exist
		return nil
	case errors.Is(err, bcrypt.ErrMismatchedHashAndPassword): // user exists, but password doesn't match
		return nil
	case errors.Is(err, bcrypt.ErrHashTooShort): // user exists, but probably a passwordless account
		return nil
	case err == nil:
		res.Exists = true
		res.Account = acc
		return nil
	}
	return err
}

func (a *UserInternalAPI) SetDisplayName(ctx context.Context, localpart string, serverName spec.ServerName, displayName string) (*authtypes.Profile, bool, error) {
	return a.DB.SetDisplayName(ctx, localpart, serverName, displayName)
}

func (a *UserInternalAPI) SetProfileField(ctx context.Context, localpart string, serverName spec.ServerName, fieldName string, value json.RawMessage) error {
	return a.DB.SetProfileField(ctx, localpart, serverName, fieldName, value)
}

func (a *UserInternalAPI) DeleteProfileField(ctx context.Context, localpart string, serverName spec.ServerName, fieldName string) error {
	return a.DB.DeleteProfileField(ctx, localpart, serverName, fieldName)
}

func (a *UserInternalAPI) QueryLocalpartForThreePID(ctx context.Context, req *api.QueryLocalpartForThreePIDRequest, res *api.QueryLocalpartForThreePIDResponse) error {
	localpart, domain, err := a.DB.GetLocalpartForThreePID(ctx, req.ThreePID, req.Medium)
	if err != nil {
		return err
	}
	res.Localpart = localpart
	res.ServerName = domain
	return nil
}

func (a *UserInternalAPI) QueryThreePIDsForLocalpart(ctx context.Context, req *api.QueryThreePIDsForLocalpartRequest, res *api.QueryThreePIDsForLocalpartResponse) error {
	r, err := a.DB.GetThreePIDsForLocalpart(ctx, req.Localpart, req.ServerName)
	if err != nil {
		return err
	}
	res.ThreePIDs = r
	return nil
}

func (a *UserInternalAPI) PerformForgetThreePID(ctx context.Context, req *api.PerformForgetThreePIDRequest, res *struct{}) error {
	return a.DB.RemoveThreePIDAssociation(ctx, req.ThreePID, req.Medium, req.Localpart, req.ServerName)
}

func (a *UserInternalAPI) PerformSaveThreePIDAssociation(ctx context.Context, req *api.PerformSaveThreePIDAssociationRequest, res *struct{}) error {
	return a.DB.SaveThreePIDAssociation(ctx, req.ThreePID, req.Localpart, req.ServerName, req.Medium)
}

// PerformStoreDehydratedDevice atomically stores a dehydrated device: it deletes any existing
// dehydrated device, creates a new real device, uploads keys, and stores the dehydrated metadata.
func (a *UserInternalAPI) PerformStoreDehydratedDevice(ctx context.Context, req *api.PerformStoreDehydratedDeviceRequest, res *api.PerformStoreDehydratedDeviceResponse) error {
	// Delete existing dehydrated device if any.
	oldDeviceID, _, err := a.DB.GetDehydratedDevice(ctx, req.UserID)
	if err == nil && oldDeviceID != "" {
		delReq := &api.PerformDeviceDeletionRequest{UserID: req.UserID, DeviceIDs: []string{oldDeviceID}}
		if err = a.PerformDeviceDeletion(ctx, delReq, &api.PerformDeviceDeletionResponse{}); err != nil {
			util.GetLogger(ctx).WithError(err).Warn("Failed to delete old dehydrated device")
		}
	}

	local, domain, err := gomatrixserverlib.SplitID('@', req.UserID)
	if err != nil {
		return err
	}

	// Create the new device (without an access token — dehydrated devices don't have sessions).
	deviceID := req.DeviceID
	createReq := &api.PerformDeviceCreationRequest{
		Localpart:          local,
		ServerName:         domain,
		DeviceID:           &deviceID,
		NoDeviceListUpdate: true,
	}
	createRes := &api.PerformDeviceCreationResponse{}
	if err = a.PerformDeviceCreation(ctx, createReq, createRes); err != nil {
		return fmt.Errorf("failed to create dehydrated device: %w", err)
	}

	// Upload device keys if provided.
	uploadReq := &api.PerformUploadKeysRequest{
		UserID:   req.UserID,
		DeviceID: deviceID,
	}
	if req.DeviceKeys != nil {
		uploadReq.DeviceKeys = []api.DeviceKeys{*req.DeviceKeys}
	}
	if req.OneTimeKeys != nil {
		uploadReq.OneTimeKeys = []api.OneTimeKeys{*req.OneTimeKeys}
	}
	if req.FallbackKeys != nil {
		uploadReq.FallbackKeys = []api.FallbackKeys{*req.FallbackKeys}
	}
	uploadRes := &api.PerformUploadKeysResponse{}
	if err = a.PerformUploadKeys(ctx, uploadReq, uploadRes); err != nil {
		return fmt.Errorf("failed to upload keys for dehydrated device: %w", err)
	}
	if uploadRes.Error != nil {
		return fmt.Errorf("key upload error: %s", uploadRes.Error.Err)
	}

	// Store the dehydrated device metadata.
	if err = a.DB.StoreDehydratedDevice(ctx, req.UserID, deviceID, req.DeviceData); err != nil {
		return fmt.Errorf("failed to store dehydrated device: %w", err)
	}

	res.DeviceID = deviceID
	return nil
}

// QueryDehydratedDevice returns the dehydrated device for the given user.
func (a *UserInternalAPI) QueryDehydratedDevice(ctx context.Context, req *api.QueryDehydratedDeviceRequest, res *api.QueryDehydratedDeviceResponse) error {
	deviceID, deviceData, err := a.DB.GetDehydratedDevice(ctx, req.UserID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			res.Found = false
			return nil
		}
		return err
	}
	res.Found = true
	res.DeviceID = deviceID
	res.DeviceData = deviceData
	return nil
}

// PerformDeleteDehydratedDevice removes the dehydrated device for the given user.
func (a *UserInternalAPI) PerformDeleteDehydratedDevice(ctx context.Context, req *api.PerformDeleteDehydratedDeviceRequest, res *api.PerformDeleteDehydratedDeviceResponse) error {
	deviceID, err := a.DB.DeleteDehydratedDevice(ctx, req.UserID)
	if err != nil {
		return err
	}
	res.DeviceID = deviceID
	if deviceID != "" {
		delReq := &api.PerformDeviceDeletionRequest{UserID: req.UserID, DeviceIDs: []string{deviceID}}
		if err = a.PerformDeviceDeletion(ctx, delReq, &api.PerformDeviceDeletionResponse{}); err != nil {
			util.GetLogger(ctx).WithError(err).Warn("Failed to delete dehydrated device")
		}
	}
	return nil
}

const pushRulesAccountDataType = "m.push_rules"
