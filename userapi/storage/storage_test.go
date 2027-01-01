package storage_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/stretchr/testify/assert"
	"golang.org/x/crypto/bcrypt"

	"codefloe.com/pat-s/zendrite/clientapi/auth/authtypes"
	"codefloe.com/pat-s/zendrite/internal/pushrules"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/storage"
	"codefloe.com/pat-s/zendrite/userapi/storage/tables"
	"codefloe.com/pat-s/zendrite/userapi/types"
)

const loginTokenLifetime = time.Minute

var (
	openIDLifetimeMS = time.Minute.Milliseconds()
	ctx              = context.Background()
)

func mustCreateUserDatabase(t *testing.T, dbType test.DBType) (storage.UserDatabase, func()) {
	connStr, close := test.PrepareDBConnectionString(t, dbType)
	cm := sqlutil.NewConnectionManager(nil, config.DatabaseOptions{})
	db, err := storage.NewUserDatabase(context.Background(), cm, &config.DatabaseOptions{
		ConnectionString: config.DataSource(connStr),
	}, "localhost", bcrypt.MinCost, openIDLifetimeMS, loginTokenLifetime, "_server")
	if err != nil {
		t.Fatalf("NewUserDatabase returned %s", err)
	}
	return db, func() {
		close()
	}
}

// Tests storing and getting account data.
func Test_AccountData(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		alice := test.NewUser(t)
		localpart, domain, err := gomatrixserverlib.SplitID('@', alice.ID)
		assert.NoError(t, err)

		room := test.NewRoom(t, alice)
		events := room.Events()

		contentRoom := json.RawMessage(fmt.Sprintf(`{"event_id":"%s"}`, events[len(events)-1].EventID()))
		err = db.SaveAccountData(ctx, localpart, domain, room.ID, "m.fully_read", contentRoom)
		assert.NoError(t, err, "unable to save account data")

		contentGlobal := json.RawMessage(fmt.Sprintf(`{"recent_rooms":["%s"]}`, room.ID))
		err = db.SaveAccountData(ctx, localpart, domain, "", "im.vector.setting.breadcrumbs", contentGlobal)
		assert.NoError(t, err, "unable to save account data")

		accountData, err := db.GetAccountDataByType(ctx, localpart, domain, room.ID, "m.fully_read")
		assert.NoError(t, err, "unable to get account data by type")
		assert.Equal(t, contentRoom, accountData)

		globalData, roomData, err := db.GetAccountData(ctx, localpart, domain)
		assert.NoError(t, err)
		assert.Equal(t, contentRoom, roomData[room.ID]["m.fully_read"])
		assert.Equal(t, contentGlobal, globalData["im.vector.setting.breadcrumbs"])
	})
}

// Tests conditional account data writes and explicit deletion.
func Test_AccountDataConditionalWrites(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, cleanup := mustCreateUserDatabase(t, dbType)
		defer cleanup()
		alice := test.NewUser(t)
		localpart, domain, err := gomatrixserverlib.SplitID('@', alice.ID)
		assert.NoError(t, err)

		first := json.RawMessage(`{"value":"first"}`)
		updated, err := db.SaveAccountDataIfUnchanged(ctx, localpart, domain, "", "test.type", nil, first)
		assert.NoError(t, err)
		assert.True(t, updated)

		// A second writer that saw no existing value must lose the race.
		updated, err = db.SaveAccountDataIfUnchanged(ctx, localpart, domain, "", "test.type", nil, json.RawMessage(`{"value":"other"}`))
		assert.NoError(t, err)
		assert.False(t, updated)

		second := json.RawMessage(`{"value":"second"}`)
		updated, err = db.SaveAccountDataIfUnchanged(ctx, localpart, domain, "", "test.type", first, second)
		assert.NoError(t, err)
		assert.True(t, updated)

		// The old value is stale now.
		updated, err = db.SaveAccountDataIfUnchanged(ctx, localpart, domain, "", "test.type", first, json.RawMessage(`{"value":"third"}`))
		assert.NoError(t, err)
		assert.False(t, updated)

		stored, err := db.GetAccountDataByType(ctx, localpart, domain, "", "test.type")
		assert.NoError(t, err)
		assert.Equal(t, second, stored)

		assert.NoError(t, db.DeleteAccountDataByType(ctx, localpart, domain, "", "test.type"))
		stored, err = db.GetAccountDataByType(ctx, localpart, domain, "", "test.type")
		assert.NoError(t, err)
		assert.Nil(t, stored)
	})
}

// Tests that concurrent conditional writers do not lose updates.
func Test_AccountDataConditionalWritesConcurrent(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, cleanup := mustCreateUserDatabase(t, dbType)
		defer cleanup()
		alice := test.NewUser(t)
		localpart, domain, err := gomatrixserverlib.SplitID('@', alice.ID)
		assert.NoError(t, err)

		initial := json.RawMessage(`{"n":0}`)
		updated, err := db.SaveAccountDataIfUnchanged(ctx, localpart, domain, "", "test.concurrent", nil, initial)
		assert.NoError(t, err)
		assert.True(t, updated)

		const workers = 8
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		start := make(chan struct{})
		var firstRead sync.WaitGroup
		firstRead.Add(workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for attempt := 0; attempt < 100; attempt++ {
					stored, err := db.GetAccountDataByType(ctx, localpart, domain, "", "test.concurrent")
					if attempt == 0 {
						// Every worker reads before any writes, so the first writes carry stale values.
						firstRead.Done()
						firstRead.Wait()
					}
					if err != nil {
						errs <- err
						return
					}
					var doc map[string]int
					if err = json.Unmarshal(stored, &doc); err != nil {
						errs <- err
						return
					}
					doc["n"]++
					next, err := json.Marshal(doc)
					if err != nil {
						errs <- err
						return
					}
					ok, err := db.SaveAccountDataIfUnchanged(ctx, localpart, domain, "", "test.concurrent", stored, next)
					if err != nil {
						errs <- err
						return
					}
					if ok {
						return
					}
				}
				errs <- errors.New("conditional write did not succeed after retries")
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			assert.NoError(t, err)
		}

		stored, err := db.GetAccountDataByType(ctx, localpart, domain, "", "test.concurrent")
		assert.NoError(t, err)
		var doc map[string]int
		assert.NoError(t, json.Unmarshal(stored, &doc))
		assert.Equal(t, workers, doc["n"])
	})
}

// Tests the creation of accounts.
func Test_Accounts(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		count, err := db.CountAccounts(ctx)
		assert.NoError(t, err)
		assert.Equal(t, int64(0), count)

		alice := test.NewUser(t)
		aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
		assert.NoError(t, err)

		accAlice, err := db.CreateAccount(ctx, aliceLocalpart, aliceDomain, "testing", "", api.AccountTypeAdmin)
		assert.NoError(t, err, "failed to create account")
		count, err = db.CountAccounts(ctx)
		assert.NoError(t, err)
		assert.Equal(t, int64(1), count)
		// verify the newly create account is the same as returned by CreateAccount
		var accGet *api.Account
		accGet, err = db.GetAccountByPassword(ctx, aliceLocalpart, aliceDomain, "testing")
		assert.NoError(t, err, "failed to get account by password")
		assert.Equal(t, accAlice, accGet)
		accGet, err = db.GetAccountByLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "failed to get account by localpart")
		assert.Equal(t, accAlice, accGet)

		// check account availability
		available, err := db.CheckAccountAvailability(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "failed to checkout account availability")
		assert.Equal(t, false, available)

		available, err = db.CheckAccountAvailability(ctx, "unusedname", aliceDomain)
		assert.NoError(t, err, "failed to checkout account availability")
		assert.Equal(t, true, available)

		// get guest account numeric aliceLocalpart
		first, err := db.GetNewNumericLocalpart(ctx, aliceDomain)
		assert.NoError(t, err, "failed to get new numeric localpart")
		// Create a new account to verify the numeric localpart is updated
		_, err = db.CreateAccount(ctx, "", aliceDomain, "testing", "", api.AccountTypeGuest)
		assert.NoError(t, err, "failed to create account")
		second, err := db.GetNewNumericLocalpart(ctx, aliceDomain)
		assert.NoError(t, err)
		assert.Greater(t, second, first)

		// update password for alice
		err = db.SetPassword(ctx, aliceLocalpart, aliceDomain, "newPassword")
		assert.NoError(t, err, "failed to update password")
		accGet, err = db.GetAccountByPassword(ctx, aliceLocalpart, aliceDomain, "newPassword")
		assert.NoError(t, err, "failed to get account by new password")
		assert.Equal(t, accAlice, accGet)

		// deactivate account
		err = db.DeactivateAccount(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "failed to deactivate account")
		// This should fail now, as the account is deactivated
		_, err = db.GetAccountByPassword(ctx, aliceLocalpart, aliceDomain, "newPassword")
		assert.Error(t, err, "expected an error, got none")

		_, err = db.GetAccountByLocalpart(ctx, "unusename", aliceDomain)
		assert.Error(t, err, "expected an error for non existent localpart")

		// create an empty localpart; this should never happen, but is required to test getting a numeric localpart
		// if there's already a user without a localpart in the database
		_, err = db.CreateAccount(ctx, "", aliceDomain, "", "", api.AccountTypeUser)
		assert.NoError(t, err)

		// test getting a numeric localpart, with an existing user without a localpart
		_, err = db.CreateAccount(ctx, "", aliceDomain, "", "", api.AccountTypeGuest)
		assert.NoError(t, err)

		// Create a user with a high numeric localpart, out of range for the Postgres integer (2147483647) type
		_, err = db.CreateAccount(ctx, "2147483650", aliceDomain, "", "", api.AccountTypeUser)
		assert.NoError(t, err)

		// Now try to create a new guest user
		_, err = db.CreateAccount(ctx, "", aliceDomain, "", "", api.AccountTypeGuest)
		assert.NoError(t, err)
	})
}

func Test_Devices(t *testing.T) {
	alice := test.NewUser(t)
	localpart, domain, err := gomatrixserverlib.SplitID('@', alice.ID)
	assert.NoError(t, err)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		// Declared per subtest: the database subtests run in parallel and
		// must not share mutable variables.
		deviceID := util.RandomString(8)
		accessToken := util.RandomString(16)

		deviceWithID, err := db.CreateDevice(ctx, localpart, domain, &deviceID, accessToken, nil, "", "")
		assert.NoError(t, err, "unable to create deviceWithoutID")

		gotDevice, err := db.GetDeviceByID(ctx, localpart, domain, deviceID)
		assert.NoError(t, err, "unable to get device by id")
		assert.Equal(t, deviceWithID.ID, gotDevice.ID) // GetDeviceByID doesn't populate all fields

		gotDeviceAccessToken, err := db.GetDeviceByAccessToken(ctx, accessToken)
		assert.NoError(t, err, "unable to get device by access token")
		assert.Equal(t, deviceWithID.ID, gotDeviceAccessToken.ID) // GetDeviceByAccessToken doesn't populate all fields

		// create a device without existing device ID
		accessToken = util.RandomString(16)
		deviceWithoutID, err := db.CreateDevice(ctx, localpart, domain, nil, accessToken, nil, "", "")
		assert.NoError(t, err, "unable to create deviceWithoutID")
		gotDeviceWithoutID, err := db.GetDeviceByID(ctx, localpart, domain, deviceWithoutID.ID)
		assert.NoError(t, err, "unable to get device by id")
		assert.Equal(t, deviceWithoutID.ID, gotDeviceWithoutID.ID) // GetDeviceByID doesn't populate all fields

		// Get devices
		devices, err := db.GetDevicesByLocalpart(ctx, localpart, domain)
		assert.NoError(t, err, "unable to get devices by localpart")
		assert.Equal(t, 2, len(devices))
		deviceIDs := make([]string, 0, len(devices))
		for _, dev := range devices {
			deviceIDs = append(deviceIDs, dev.ID)
		}

		devices2, err := db.GetDevicesByID(ctx, deviceIDs)
		assert.NoError(t, err, "unable to get devices by id")
		assert.ElementsMatch(t, devices, devices2)

		// Update device
		newName := "new display name"
		err = db.UpdateDevice(ctx, localpart, domain, deviceWithID.ID, &newName)
		assert.NoError(t, err, "unable to update device displayname")
		updatedAfterTimestamp := time.Now().Unix()
		err = db.UpdateDeviceLastSeen(ctx, localpart, domain, deviceWithID.ID, "127.0.0.1", "Element Web")
		assert.NoError(t, err, "unable to update device last seen")

		deviceWithID.DisplayName = newName
		deviceWithID.LastSeenIP = "127.0.0.1"
		gotDevice, err = db.GetDeviceByID(ctx, localpart, domain, deviceWithID.ID)
		assert.NoError(t, err, "unable to get device by id")
		assert.Equal(t, 2, len(devices))
		assert.Equal(t, deviceWithID.DisplayName, gotDevice.DisplayName)
		assert.Equal(t, deviceWithID.LastSeenIP, gotDevice.LastSeenIP)
		assert.Greater(t, gotDevice.LastSeenTS, updatedAfterTimestamp)

		// create one more device and remove the devices step by step
		newDeviceID := util.RandomString(16)
		accessToken = util.RandomString(16)
		_, err = db.CreateDevice(ctx, localpart, domain, &newDeviceID, accessToken, nil, "", "")
		assert.NoError(t, err, "unable to create new device")

		devices, err = db.GetDevicesByLocalpart(ctx, localpart, domain)
		assert.NoError(t, err, "unable to get device by id")
		assert.Equal(t, 3, len(devices))

		err = db.RemoveDevices(ctx, localpart, domain, deviceIDs)
		assert.NoError(t, err, "unable to remove devices")
		devices, err = db.GetDevicesByLocalpart(ctx, localpart, domain)
		assert.NoError(t, err, "unable to get device by id")
		assert.Equal(t, 1, len(devices))

		deleted, err := db.RemoveAllDevices(ctx, localpart, domain, "")
		assert.NoError(t, err, "unable to remove all devices")
		assert.Equal(t, 1, len(deleted))
		assert.Equal(t, newDeviceID, deleted[0].ID)
	})
}

func Test_KeyBackup(t *testing.T) {
	alice := test.NewUser(t)
	room := test.NewRoom(t, alice)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		wantAuthData := json.RawMessage("my auth data")
		wantVersion, err := db.CreateKeyBackup(ctx, alice.ID, "dummyAlgo", wantAuthData)
		assert.NoError(t, err, "unable to create key backup")
		// get key backup by version
		gotVersion, gotAlgo, gotAuthData, _, _, err := db.GetKeyBackup(ctx, alice.ID, wantVersion)
		assert.NoError(t, err, "unable to get key backup")
		assert.Equal(t, wantVersion, gotVersion, "backup version mismatch")
		assert.Equal(t, "dummyAlgo", gotAlgo, "backup algorithm mismatch")
		assert.Equal(t, wantAuthData, gotAuthData, "backup auth data mismatch")

		// get any key backup
		gotVersion, gotAlgo, gotAuthData, _, _, err = db.GetKeyBackup(ctx, alice.ID, "")
		assert.NoError(t, err, "unable to get key backup")
		assert.Equal(t, wantVersion, gotVersion, "backup version mismatch")
		assert.Equal(t, "dummyAlgo", gotAlgo, "backup algorithm mismatch")
		assert.Equal(t, wantAuthData, gotAuthData, "backup auth data mismatch")

		err = db.UpdateKeyBackupAuthData(ctx, alice.ID, wantVersion, json.RawMessage("my updated auth data"))
		assert.NoError(t, err, "unable to update key backup auth data")

		uploads := []api.InternalKeyBackupSession{
			{
				KeyBackupSession: api.KeyBackupSession{
					IsVerified:  true,
					SessionData: wantAuthData,
				},
				RoomID:    room.ID,
				SessionID: "1",
			},
			{
				KeyBackupSession: api.KeyBackupSession{},
				RoomID:           room.ID,
				SessionID:        "2",
			},
		}
		count, _, err := db.UpsertBackupKeys(ctx, wantVersion, alice.ID, uploads)
		assert.NoError(t, err, "unable to upsert backup keys")
		assert.Equal(t, int64(len(uploads)), count, "unexpected backup count")

		// do it again to update a key
		uploads[1].IsVerified = true
		count, _, err = db.UpsertBackupKeys(ctx, wantVersion, alice.ID, uploads[1:])
		assert.NoError(t, err, "unable to upsert backup keys")
		assert.Equal(t, int64(len(uploads)), count, "unexpected backup count")

		// get backup keys by session id
		gotBackupKeys, err := db.GetBackupKeys(ctx, wantVersion, alice.ID, room.ID, "1")
		assert.NoError(t, err, "unable to get backup keys")
		assert.Equal(t, uploads[0].KeyBackupSession, gotBackupKeys[room.ID]["1"])

		// get backup keys by room id
		gotBackupKeys, err = db.GetBackupKeys(ctx, wantVersion, alice.ID, room.ID, "")
		assert.NoError(t, err, "unable to get backup keys")
		assert.Equal(t, uploads[0].KeyBackupSession, gotBackupKeys[room.ID]["1"])

		gotCount, err := db.CountBackupKeys(ctx, wantVersion, alice.ID)
		assert.NoError(t, err, "unable to get backup keys count")
		assert.Equal(t, count, gotCount, "unexpected backup count")

		// finally delete a key
		exists, err := db.DeleteKeyBackup(ctx, alice.ID, wantVersion)
		assert.NoError(t, err, "unable to delete key backup")
		assert.True(t, exists)

		// this key should not exist
		exists, err = db.DeleteKeyBackup(ctx, alice.ID, "3")
		assert.NoError(t, err, "unable to delete key backup")
		assert.False(t, exists)
	})
}

func Test_LoginToken(t *testing.T) {
	alice := test.NewUser(t)
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		// create a new token
		wantLoginToken := &api.LoginTokenData{UserID: alice.ID}

		gotMetadata, err := db.CreateLoginToken(ctx, wantLoginToken)
		assert.NoError(t, err, "unable to create login token")
		assert.NotNil(t, gotMetadata)
		assert.Equal(t, time.Now().Add(loginTokenLifetime).Truncate(loginTokenLifetime), gotMetadata.Expiration.Truncate(loginTokenLifetime))

		// get the new token
		gotLoginToken, err := db.GetLoginTokenDataByToken(ctx, gotMetadata.Token)
		assert.NoError(t, err, "unable to get login token")
		assert.NotNil(t, gotLoginToken)
		assert.Equal(t, wantLoginToken, gotLoginToken, "unexpected login token")

		// remove the login token again
		consumed, err := db.RemoveLoginToken(ctx, gotMetadata.Token)
		assert.NoError(t, err, "unable to remove login token")
		assert.True(t, consumed, "first removal did not consume the token")

		// a second removal finds nothing to consume
		consumed, err = db.RemoveLoginToken(ctx, gotMetadata.Token)
		assert.NoError(t, err, "unable to remove login token")
		assert.False(t, consumed, "second removal consumed the token again")

		// check if the token was actually deleted
		_, err = db.GetLoginTokenDataByToken(ctx, gotMetadata.Token)
		assert.Error(t, err, "expected an error, but got none")
	})
}

func Test_OpenID(t *testing.T) {
	alice := test.NewUser(t)
	token := util.RandomString(24)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		expiresAtMS := time.Now().UnixNano()/int64(time.Millisecond) + openIDLifetimeMS
		expires, err := db.CreateOpenIDToken(ctx, token, alice.ID)
		assert.NoError(t, err, "unable to create OpenID token")
		assert.InDelta(t, expiresAtMS, expires, 2) // 2ms leeway

		attributes, err := db.GetOpenIDTokenAttributes(ctx, token)
		assert.NoError(t, err, "unable to get OpenID token attributes")
		assert.Equal(t, alice.ID, attributes.UserID)
		assert.InDelta(t, expiresAtMS, attributes.ExpiresAtMS, 2) // 2ms leeway
	})
}

func Test_Profile(t *testing.T) {
	alice := test.NewUser(t)
	aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
	assert.NoError(t, err)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		// create account, which also creates a profile
		_, err := db.CreateAccount(ctx, aliceLocalpart, aliceDomain, "testing", "", api.AccountTypeAdmin)
		assert.NoError(t, err, "failed to create account")

		gotProfile, err := db.GetProfileByLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unable to get profile by localpart")
		wantProfile := &authtypes.Profile{
			Localpart:  aliceLocalpart,
			ServerName: string(aliceDomain),
		}
		assert.Equal(t, wantProfile, gotProfile)

		// set avatar & displayname
		wantProfile.DisplayName = "Alice"
		gotProfile, changed, err := db.SetDisplayName(ctx, aliceLocalpart, aliceDomain, "Alice")
		assert.Equal(t, wantProfile, gotProfile)
		assert.NoError(t, err, "unable to set displayname")
		assert.True(t, changed)

		wantProfile.AvatarURL = "mxc://aliceAvatar"
		gotProfile, changed, err = db.SetAvatarURL(ctx, aliceLocalpart, aliceDomain, "mxc://aliceAvatar")
		assert.NoError(t, err, "unable to set avatar url")
		assert.Equal(t, wantProfile, gotProfile)
		assert.True(t, changed)

		// Setting the same avatar again doesn't change anything
		wantProfile.AvatarURL = "mxc://aliceAvatar"
		gotProfile, changed, err = db.SetAvatarURL(ctx, aliceLocalpart, aliceDomain, "mxc://aliceAvatar")
		assert.NoError(t, err, "unable to set avatar url")
		assert.Equal(t, wantProfile, gotProfile)
		assert.False(t, changed)

		// search profiles
		searchRes, err := db.SearchProfiles(ctx, "Alice", 2)
		assert.NoError(t, err, "unable to search profiles")
		assert.Equal(t, 1, len(searchRes))
		assert.Equal(t, *wantProfile, searchRes[0])
	})
}

func Test_ProfileFields(t *testing.T) {
	alice := test.NewUser(t)
	aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
	assert.NoError(t, err)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		_, err := db.CreateAccount(ctx, aliceLocalpart, aliceDomain, "testing", "", api.AccountTypeUser)
		assert.NoError(t, err, "failed to create account")

		assert.NoError(t, db.SetProfileField(ctx, aliceLocalpart, aliceDomain, "m.tz", json.RawMessage(`"Europe/Berlin"`)))
		assert.NoError(t, db.SetProfileField(ctx, aliceLocalpart, aliceDomain, "org.example.job", json.RawMessage(`{"title":"Engineer"}`)))
		// Setting a field again replaces its value.
		assert.NoError(t, db.SetProfileField(ctx, aliceLocalpart, aliceDomain, "m.tz", json.RawMessage(`"Europe/London"`)))
		profile, err := db.GetProfileByLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err)
		assert.Equal(t, map[string]json.RawMessage{
			"m.tz":            json.RawMessage(`"Europe/London"`),
			"org.example.job": json.RawMessage(`{"title":"Engineer"}`),
		}, profile.Fields)

		// Deleting a field that is not set is not an error.
		assert.NoError(t, db.DeleteProfileField(ctx, aliceLocalpart, aliceDomain, "org.example.unset"))
		assert.NoError(t, db.DeleteProfileField(ctx, aliceLocalpart, aliceDomain, "m.tz"))
		profile, err = db.GetProfileByLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err)
		assert.Equal(t, map[string]json.RawMessage{"org.example.job": json.RawMessage(`{"title":"Engineer"}`)}, profile.Fields)

		// Deactivation clears the custom fields.
		assert.NoError(t, db.DeactivateAccount(ctx, aliceLocalpart, aliceDomain))
		profile, err = db.GetProfileByLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err)
		assert.Nil(t, profile.Fields)
	})
}

func Test_DelayedEvents(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		localpart, domain := "delayer", spec.ServerName("localhost")
		_, err := db.CreateAccount(ctx, localpart, domain, "testing", "", api.AccountTypeUser)
		assert.NoError(t, err, "failed to create account")

		newEvent := func(delayID string, sendTS spec.Timestamp) *api.DelayedEvent {
			return &api.DelayedEvent{
				DelayID: delayID, Localpart: localpart, ServerName: domain,
				RoomID: "!room:localhost", Type: "m.room.message", Content: json.RawMessage(`{}`),
				DelayMS: 1000, DelayedSince: sendTS - 1000, SendTS: sendTS,
			}
		}

		// The limit counts pending events, and reports when the next is due.
		assert.NoError(t, db.AddDelayedEvent(ctx, newEvent("first", 5000), 2))
		assert.NoError(t, db.AddDelayedEvent(ctx, newEvent("second", 3000), 2))
		err = db.AddDelayedEvent(ctx, newEvent("third", 4000), 2)
		var limitErr *api.DelayedEventLimitError
		if assert.ErrorAs(t, err, &limitErr) {
			assert.Equal(t, spec.Timestamp(3000), limitErr.NextSendTS)
		}
		event, err := db.GetDelayedEvent(ctx, "third")
		assert.NoError(t, err)
		assert.Nil(t, event, "an event over the limit is not stored")

		// A claimed event still counts; a finalized one does not.
		claimed, err := db.ClaimDelayedEvent(ctx, "second")
		assert.NoError(t, err)
		assert.NotNil(t, claimed)
		assert.Error(t, db.AddDelayedEvent(ctx, newEvent("third", 4000), 2))
		assert.NoError(t, db.FinalizeDelayedEvent(ctx, "second", "$event", nil, 3100))
		assert.NoError(t, db.AddDelayedEvent(ctx, newEvent("third", 4000), 2))
		canceled, err := db.CancelDelayedEvent(ctx, "third", 3200)
		assert.NoError(t, err)
		assert.True(t, canceled)
		canceled, err = db.CancelDelayedEvent(ctx, "third", 3300)
		assert.NoError(t, err)
		assert.False(t, canceled, "a finalized event cannot be canceled again")

		finalized, err := db.GetDelayedEventsForUser(ctx, localpart, domain, true)
		assert.NoError(t, err)
		assert.Len(t, finalized, 2)
		assert.NoError(t, db.PurgeDelayedEvents(ctx, 3150))
		finalized, err = db.GetDelayedEventsForUser(ctx, localpart, domain, true)
		assert.NoError(t, err)
		if assert.Len(t, finalized, 1) {
			assert.Equal(t, "third", finalized[0].DelayID)
		}

		// Deactivation forgets every delayed event of the account.
		assert.NoError(t, db.DeactivateAccount(ctx, localpart, domain))
		for _, delayID := range []string{"first", "third"} {
			event, err = db.GetDelayedEvent(ctx, delayID)
			assert.NoError(t, err)
			assert.Nil(t, event)
		}
		_, ok, err := db.NextDelayedEventSendTS(ctx)
		assert.NoError(t, err)
		assert.False(t, ok)
	})
}

func Test_ProfileSizeLimit(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		t.Run("boundary", func(t *testing.T) {
			localpart, domain := "sizelimit", spec.ServerName("localhost")
			_, err := db.CreateAccount(ctx, localpart, domain, "testing", "", api.AccountTypeUser)
			assert.NoError(t, err, "failed to create account")

			// A string field that brings the profile to exactly the limit fits.
			empty := &authtypes.Profile{Fields: map[string]json.RawMessage{"org.example.big": json.RawMessage(`""`)}}
			base, err := empty.Size()
			assert.NoError(t, err)
			fill := json.RawMessage(`"` + strings.Repeat("a", authtypes.MaxProfileSize-base) + `"`)
			assert.NoError(t, db.SetProfileField(ctx, localpart, domain, "org.example.big", fill))
			profile, err := db.GetProfileByLocalpart(ctx, localpart, domain)
			assert.NoError(t, err)
			size, err := profile.Size()
			assert.NoError(t, err)
			assert.Equal(t, authtypes.MaxProfileSize, size)

			// One more byte, in a field or the display name, does not.
			over := json.RawMessage(`"` + strings.Repeat("a", authtypes.MaxProfileSize-base+1) + `"`)
			assert.ErrorIs(t, db.SetProfileField(ctx, localpart, domain, "org.example.big", over), api.ErrProfileTooLarge)
			_, _, err = db.SetDisplayName(ctx, localpart, domain, "x")
			assert.ErrorIs(t, err, api.ErrProfileTooLarge)
			_, _, err = db.SetAvatarURL(ctx, localpart, domain, "mxc://x")
			assert.ErrorIs(t, err, api.ErrProfileTooLarge)
		})

		t.Run("concurrent writes", func(t *testing.T) {
			localpart, domain := "concurrent", spec.ServerName("localhost")
			_, err := db.CreateAccount(ctx, localpart, domain, "testing", "", api.AccountTypeUser)
			assert.NoError(t, err, "failed to create account")

			// Each write fits on its own, but together they exceed the limit.
			value := json.RawMessage(`"` + strings.Repeat("a", authtypes.MaxProfileSize/8) + `"`)
			var wg sync.WaitGroup
			for i := range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := db.SetProfileField(ctx, localpart, domain, fmt.Sprintf("org.example.f%d", i), value)
					if err != nil && !errors.Is(err, api.ErrProfileTooLarge) {
						t.Errorf("SetProfileField: %v", err)
					}
				}()
			}
			wg.Wait()
			profile, err := db.GetProfileByLocalpart(ctx, localpart, domain)
			assert.NoError(t, err)
			size, err := profile.Size()
			assert.NoError(t, err)
			assert.LessOrEqual(t, size, authtypes.MaxProfileSize)
			assert.Equal(t, 7, len(profile.Fields))
		})
	})
}

func Test_Pusher(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		alice := test.NewUser(t)
		aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
		assert.NoError(t, err)
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()

		appID := util.RandomString(8)
		var pushKeys []string
		var gotPushers []api.Pusher
		for i := 0; i < 2; i++ {
			pushKey := util.RandomString(8)

			wantPusher := api.Pusher{
				PushKey:           pushKey,
				Kind:              api.HTTPKind,
				AppID:             appID,
				AppDisplayName:    util.RandomString(8),
				DeviceDisplayName: util.RandomString(8),
				ProfileTag:        util.RandomString(8),
				Language:          util.RandomString(2),
			}
			err = db.UpsertPusher(ctx, wantPusher, aliceLocalpart, aliceDomain)
			assert.NoError(t, err, "unable to upsert pusher")

			// check it was actually persisted
			gotPushers, err = db.GetPushers(ctx, aliceLocalpart, aliceDomain)
			assert.NoError(t, err, "unable to get pushers")
			assert.Equal(t, i+1, len(gotPushers))
			assert.Equal(t, wantPusher, gotPushers[i])
			pushKeys = append(pushKeys, pushKey)
		}

		// remove single pusher
		err = db.RemovePusher(ctx, appID, pushKeys[0], aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unable to remove pusher")
		gotPushers, err = db.GetPushers(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unable to get pushers")
		assert.Equal(t, 1, len(gotPushers))

		// remove last pusher
		err = db.RemovePushers(ctx, appID, pushKeys[1])
		assert.NoError(t, err, "unable to remove pusher")
		gotPushers, err = db.GetPushers(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unable to get pushers")
		assert.Equal(t, 0, len(gotPushers))
	})
}

func Test_ThreePID(t *testing.T) {
	alice := test.NewUser(t)
	aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
	assert.NoError(t, err)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		threePID := util.RandomString(8)
		medium := util.RandomString(8)
		err = db.SaveThreePIDAssociation(ctx, threePID, aliceLocalpart, aliceDomain, medium)
		assert.NoError(t, err, "unable to save threepid association")

		// Repeating an association for its owner is idempotent.
		err = db.SaveThreePIDAssociation(ctx, threePID, aliceLocalpart, aliceDomain, medium)
		assert.NoError(t, err)

		// get the stored threepid
		gotLocalpart, gotDomain, err := db.GetLocalpartForThreePID(ctx, threePID, medium)
		assert.NoError(t, err, "unable to get localpart for threepid")
		assert.Equal(t, aliceLocalpart, gotLocalpart)
		assert.Equal(t, aliceDomain, gotDomain)

		threepids, err := db.GetThreePIDsForLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unable to get threepids for localpart")
		assert.Equal(t, 1, len(threepids))
		assert.Equal(t, authtypes.ThreePID{
			Address: threePID,
			Medium:  medium,
		}, threepids[0])

		// remove threepid association
		for _, owner := range []struct {
			localpart string
			domain    spec.ServerName
		}{{"someone_else", aliceDomain}, {aliceLocalpart, "another.example"}} {
			err = db.RemoveThreePIDAssociation(ctx, threePID, medium, owner.localpart, owner.domain)
			assert.NoError(t, err)
			retained, retainedDomain, queryErr := db.GetLocalpartForThreePID(ctx, threePID, medium)
			assert.NoError(t, queryErr)
			assert.Equal(t, aliceLocalpart, retained)
			assert.Equal(t, aliceDomain, retainedDomain)
		}
		err = db.SaveThreePIDAssociation(ctx, threePID, "someone_else", aliceDomain, medium)
		assert.ErrorIs(t, err, storage.Err3PIDInUse)
		err = db.RemoveThreePIDAssociation(ctx, threePID, medium, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unexpected error")

		// verify it was deleted
		threepids, err = db.GetThreePIDsForLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err, "unable to get threepids for localpart")
		assert.Equal(t, 0, len(threepids))
	})
}

// Test_ThreePIDCaseFolding covers MSC2265: email addresses match whatever
// their case, while other media are compared as given.
func Test_ThreePIDCaseFolding(t *testing.T) {
	alice := test.NewUser(t)
	aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
	assert.NoError(t, err)

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := mustCreateUserDatabase(t, dbType)
		defer closeDB()

		assert.NoError(t, db.SaveThreePIDAssociation(ctx, "Strauß@Example.com", aliceLocalpart, aliceDomain, "email"))
		threepids, err := db.GetThreePIDsForLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err)
		assert.Equal(t, []authtypes.ThreePID{{Address: "strauss@example.com", Medium: "email"}}, threepids)

		for _, address := range []string{"strauss@example.com", "STRAUSS@EXAMPLE.COM", "Strauß@example.com"} {
			gotLocalpart, _, err := db.GetLocalpartForThreePID(ctx, address, "email")
			assert.NoError(t, err)
			assert.Equal(t, aliceLocalpart, gotLocalpart, address)
		}
		err = db.SaveThreePIDAssociation(ctx, "STRAUSS@example.com", "someone_else", aliceDomain, "email")
		assert.ErrorIs(t, err, storage.Err3PIDInUse)

		assert.NoError(t, db.SaveThreePIDAssociation(ctx, "Bob", aliceLocalpart, aliceDomain, "msisdn"))
		gotLocalpart, _, err := db.GetLocalpartForThreePID(ctx, "bob", "msisdn")
		assert.NoError(t, err)
		assert.Empty(t, gotLocalpart, "only email addresses are case-folded")

		assert.NoError(t, db.RemoveThreePIDAssociation(ctx, "STRAUSS@EXAMPLE.COM", "email", aliceLocalpart, aliceDomain))
		threepids, err = db.GetThreePIDsForLocalpart(ctx, aliceLocalpart, aliceDomain)
		assert.NoError(t, err)
		assert.Equal(t, []authtypes.ThreePID{{Address: "Bob", Medium: "msisdn"}}, threepids)
	})
}

func Test_Notification(t *testing.T) {
	alice := test.NewUser(t)
	aliceLocalpart, aliceDomain, err := gomatrixserverlib.SplitID('@', alice.ID)
	assert.NoError(t, err)
	room := test.NewRoom(t, alice)
	room2 := test.NewRoom(t, alice)
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		// generate some dummy notifications
		for i := 0; i < 10; i++ {
			eventID := util.RandomString(16)
			roomID := room.ID
			ts := time.Now()
			if i > 5 {
				roomID = room2.ID
				// create some old notifications to test DeleteOldNotifications
				ts = ts.AddDate(0, -2, 0)
			}
			notification := &api.Notification{
				Actions: []*pushrules.Action{
					{},
				},
				Event: synctypes.ClientEvent{
					Content: spec.RawJSON("{}"),
				},
				Read:   false,
				RoomID: roomID,
				TS:     spec.AsTimestamp(ts),
			}
			insertErr := db.InsertNotification(ctx, aliceLocalpart, aliceDomain, eventID, uint64(i+1), nil, notification)
			assert.NoError(t, insertErr, "unable to insert notification")
		}

		// get notifications
		count, err := db.GetNotificationCount(ctx, aliceLocalpart, aliceDomain, tables.AllNotifications)
		assert.NoError(t, err, "unable to get notification count")
		assert.Equal(t, int64(10), count)
		notifs, count, err := db.GetNotifications(ctx, aliceLocalpart, aliceDomain, 0, 15, tables.AllNotifications)
		assert.NoError(t, err, "unable to get notifications")
		assert.Equal(t, int64(10), count)
		assert.Equal(t, 10, len(notifs))
		// ... for a specific room
		total, _, err := db.GetRoomNotificationCounts(ctx, aliceLocalpart, aliceDomain, room2.ID)
		assert.NoError(t, err, "unable to get notifications for room")
		assert.Equal(t, int64(4), total)

		// mark notification as read
		affected, err := db.SetNotificationsRead(ctx, aliceLocalpart, aliceDomain, room2.ID, 7, true)
		assert.NoError(t, err, "unable to set notifications read")
		assert.True(t, affected)

		// this should delete 2 notifications
		affected, err = db.DeleteNotificationsUpTo(ctx, aliceLocalpart, aliceDomain, room2.ID, 8)
		assert.NoError(t, err, "unable to set notifications read")
		assert.True(t, affected)

		total, _, err = db.GetRoomNotificationCounts(ctx, aliceLocalpart, aliceDomain, room2.ID)
		assert.NoError(t, err, "unable to get notifications for room")
		assert.Equal(t, int64(2), total)

		// delete old notifications
		err = db.DeleteOldNotifications(ctx)
		assert.NoError(t, err)

		// this should now return 0 notifications
		total, _, err = db.GetRoomNotificationCounts(ctx, aliceLocalpart, aliceDomain, room2.ID)
		assert.NoError(t, err, "unable to get notifications for room")
		assert.Equal(t, int64(0), total)
	})
}

func mustCreateKeyDatabase(t *testing.T, dbType test.DBType) (storage.KeyDatabase, func()) {
	cfg, processCtx, close := testrig.CreateConfig(t, dbType)
	cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
	db, err := storage.NewKeyDatabase(cm, &cfg.KeyServer.Database)
	if err != nil {
		t.Fatalf("failed to create new database: %v", err)
	}
	return db, close
}

func MustNotError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	t.Fatalf("operation failed: %s", err)
}

func TestKeyChanges(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		_, err := db.StoreKeyChange(ctx, "@alice:localhost")
		MustNotError(t, err)
		deviceChangeIDB, err := db.StoreKeyChange(ctx, "@bob:localhost")
		MustNotError(t, err)
		deviceChangeIDC, err := db.StoreKeyChange(ctx, "@charlie:localhost")
		MustNotError(t, err)
		userIDs, latest, err := db.KeyChanges(ctx, deviceChangeIDB, types.OffsetNewest)
		if err != nil {
			t.Fatalf("Failed to KeyChanges: %s", err)
		}
		if latest != deviceChangeIDC {
			t.Fatalf("KeyChanges: got latest=%d want %d", latest, deviceChangeIDC)
		}
		if !reflect.DeepEqual(userIDs, []string{"@charlie:localhost"}) {
			t.Fatalf("KeyChanges: wrong user_ids: %v", userIDs)
		}
	})
}

func TestKeyChangesNoDupes(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		deviceChangeIDA, err := db.StoreKeyChange(ctx, "@alice:localhost")
		MustNotError(t, err)
		deviceChangeIDB, err := db.StoreKeyChange(ctx, "@alice:localhost")
		MustNotError(t, err)
		if deviceChangeIDA == deviceChangeIDB {
			t.Fatalf("Expected change ID to be different even when inserting key change for the same user, got %d for both changes", deviceChangeIDA)
		}
		deviceChangeID, err := db.StoreKeyChange(ctx, "@alice:localhost")
		MustNotError(t, err)
		userIDs, latest, err := db.KeyChanges(ctx, 0, types.OffsetNewest)
		if err != nil {
			t.Fatalf("Failed to KeyChanges: %s", err)
		}
		if latest != deviceChangeID {
			t.Fatalf("KeyChanges: got latest=%d want %d", latest, deviceChangeID)
		}
		if !reflect.DeepEqual(userIDs, []string{"@alice:localhost"}) {
			t.Fatalf("KeyChanges: wrong user_ids: %v", userIDs)
		}
	})
}

func TestKeyChangesUpperLimit(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		deviceChangeIDA, err := db.StoreKeyChange(ctx, "@alice:localhost")
		MustNotError(t, err)
		deviceChangeIDB, err := db.StoreKeyChange(ctx, "@bob:localhost")
		MustNotError(t, err)
		_, err = db.StoreKeyChange(ctx, "@charlie:localhost")
		MustNotError(t, err)
		userIDs, latest, err := db.KeyChanges(ctx, deviceChangeIDA, deviceChangeIDB)
		if err != nil {
			t.Fatalf("Failed to KeyChanges: %s", err)
		}
		if latest != deviceChangeIDB {
			t.Fatalf("KeyChanges: got latest=%d want %d", latest, deviceChangeIDB)
		}
		if !reflect.DeepEqual(userIDs, []string{"@bob:localhost"}) {
			t.Fatalf("KeyChanges: wrong user_ids: %v", userIDs)
		}
	})
}

var (
	dbLock      sync.Mutex
	deviceArray = []string{"AAA", "another_device"}
)

// The purpose of this test is to make sure that the storage layer is generating sequential stream IDs per user,
// and that they are returned correctly when querying for device keys.
func TestDeviceKeysStreamIDGeneration(t *testing.T) {
	var err error
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		alice := "@alice:TestDeviceKeysStreamIDGeneration"
		bob := "@bob:TestDeviceKeysStreamIDGeneration"
		msgs := []api.DeviceMessage{
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID: "AAA",
					UserID:   alice,
					KeyJSON:  []byte(`{"key":"v1"}`),
				},
				// StreamID: 1
			},
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID: "AAA",
					UserID:   bob,
					KeyJSON:  []byte(`{"key":"v1"}`),
				},
				// StreamID: 1 as this is a different user
			},
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID: "another_device",
					UserID:   alice,
					KeyJSON:  []byte(`{"key":"v1"}`),
				},
				// StreamID: 2 as this is a 2nd device key
			},
		}
		MustNotError(t, db.StoreLocalDeviceKeys(ctx, msgs))
		if msgs[0].StreamID != 1 {
			t.Fatalf("Expected StoreLocalDeviceKeys to set StreamID=1 but got %d", msgs[0].StreamID)
		}
		if msgs[1].StreamID != 1 {
			t.Fatalf("Expected StoreLocalDeviceKeys to set StreamID=1 (different user) but got %d", msgs[1].StreamID)
		}
		if msgs[2].StreamID != 2 {
			t.Fatalf("Expected StoreLocalDeviceKeys to set StreamID=2 (another device) but got %d", msgs[2].StreamID)
		}

		// updating a device sets the next stream ID for that user
		msgs = []api.DeviceMessage{
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID: "AAA",
					UserID:   alice,
					KeyJSON:  []byte(`{"key":"v2"}`),
				},
				// StreamID: 3
			},
		}
		MustNotError(t, db.StoreLocalDeviceKeys(ctx, msgs))
		if msgs[0].StreamID != 3 {
			t.Fatalf("Expected StoreLocalDeviceKeys to set StreamID=3 (new key same device) but got %d", msgs[0].StreamID)
		}

		dbLock.Lock()
		defer dbLock.Unlock()
		// Querying for device keys returns the latest stream IDs
		msgs, err = db.DeviceKeysForUser(ctx, alice, deviceArray, false)
		if err != nil {
			t.Fatalf("DeviceKeysForUser returned error: %s", err)
		}
		wantStreamIDs := map[string]int64{
			"AAA":            3,
			"another_device": 2,
		}
		if len(msgs) != len(wantStreamIDs) {
			t.Fatalf("DeviceKeysForUser: wrong number of devices, got %d want %d", len(msgs), len(wantStreamIDs))
		}
		for _, m := range msgs {
			if m.StreamID != wantStreamIDs[m.DeviceID] {
				t.Errorf("DeviceKeysForUser: wrong returned stream ID for key, got %d want %d", m.StreamID, wantStreamIDs[m.DeviceID])
			}
		}
	})
}

func TestRefreshLocalDeviceKeys(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		alice := "@alice:TestRefreshLocalDeviceKeys"

		msgs := []api.DeviceMessage{
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID: "AAA", UserID: alice, DisplayName: "phone", KeyJSON: []byte(`{"key":"old"}`),
				},
			},
			{
				Type: api.TypeDeviceKeyUpdate,
				DeviceKeys: &api.DeviceKeys{
					DeviceID: "BBB", UserID: alice, DisplayName: "tablet", KeyJSON: []byte(`{"key":"tablet"}`),
				},
			},
		}
		MustNotError(t, db.StoreLocalDeviceKeys(ctx, msgs))

		// Replace AAA's keys and delete BBB, leaving stale state which a later
		// refresh must neither overwrite nor bring back.
		replacement := []api.DeviceMessage{{
			Type: api.TypeDeviceKeyUpdate,
			DeviceKeys: &api.DeviceKeys{
				DeviceID: "AAA", UserID: alice, DisplayName: "new phone", KeyJSON: []byte(`{"key":"new"}`),
			},
		}}
		MustNotError(t, db.StoreLocalDeviceKeys(ctx, replacement))
		MustNotError(t, db.DeleteDeviceKeys(ctx, alice, []gomatrixserverlib.KeyID{"BBB"}))

		keys, err := db.RefreshLocalDeviceKeys(ctx, alice, []string{"AAA", "BBB", "MISSING"})
		MustNotError(t, err)
		if len(keys) != 1 {
			t.Fatalf("RefreshLocalDeviceKeys: got %d keys, want 1", len(keys))
		}
		got := keys[0]
		if got.DeviceID != "AAA" || string(got.KeyJSON) != `{"key":"new"}` || got.DisplayName != "new phone" {
			t.Fatalf("RefreshLocalDeviceKeys: got device %q, display name %q, keys %s", got.DeviceID, got.DisplayName, got.KeyJSON)
		}
		if got.StreamID != 4 {
			t.Fatalf("RefreshLocalDeviceKeys: got stream ID %d, want 4", got.StreamID)
		}

		allKeys, err := db.DeviceKeysForUser(ctx, alice, nil, true)
		MustNotError(t, err)
		if len(allKeys) != 1 || allKeys[0].DeviceID != "AAA" || allKeys[0].StreamID != 4 || string(allKeys[0].KeyJSON) != `{"key":"new"}` {
			t.Fatalf("deleted device was restored or current keys changed: %+v", allKeys)
		}

		keys, err = db.RefreshLocalDeviceKeys(ctx, alice, nil)
		MustNotError(t, err)
		if len(keys) != 0 {
			t.Fatalf("RefreshLocalDeviceKeys with no device IDs returned %d keys, want 0", len(keys))
		}
	})
}

func TestOneTimeKeys(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		userID := "@alice:localhost"
		deviceID := "alice_device"
		otk := api.OneTimeKeys{
			UserID:   userID,
			DeviceID: deviceID,
			KeyJSON:  map[string]json.RawMessage{"curve25519:KEY1": []byte(`{"key":"v1"}`)},
		}

		// Add a one time key to the DB
		_, err := db.StoreOneTimeKeys(ctx, otk)
		MustNotError(t, err)

		// Check the count of one time keys is correct
		count, err := db.OneTimeKeysCount(ctx, userID, deviceID)
		MustNotError(t, err)
		if count.KeyCount["curve25519"] != 1 {
			t.Fatalf("Expected 1 key, got %d", count.KeyCount["curve25519"])
		}

		// Check the actual key contents are correct
		keysJSON, err := db.ExistingOneTimeKeys(ctx, userID, deviceID, []string{"curve25519:KEY1"})
		MustNotError(t, err)
		keyJSON, err := keysJSON["curve25519:KEY1"].MarshalJSON()
		MustNotError(t, err)
		if !bytes.Equal(keyJSON, []byte(`{"key":"v1"}`)) {
			t.Fatalf("Existing keys do not match expected. Got %v", keysJSON["curve25519:KEY1"])
		}

		// Claim a one time key from the database. This should remove it from the database.
		claimedKeys, err := db.ClaimKeys(ctx, map[string]map[string]string{userID: {deviceID: "curve25519"}})
		MustNotError(t, err)

		// Check the claimed key contents are correct
		if !reflect.DeepEqual(claimedKeys[0], otk) {
			t.Fatalf("Expected to claim stored key %v. Got %v", otk, claimedKeys[0])
		}

		// Check the count of one time keys is now zero
		count, err = db.OneTimeKeysCount(ctx, userID, deviceID)
		MustNotError(t, err)
		if count.KeyCount["curve25519"] != 0 {
			t.Fatalf("Expected 0 keys, got %d", count.KeyCount["curve25519"])
		}
	})
}

func TestFallbackKeys(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clean := mustCreateKeyDatabase(t, dbType)
		defer clean()
		userID := "@alice:localhost"
		deviceID := "alice_device"
		fk := api.FallbackKeys{
			UserID:   userID,
			DeviceID: deviceID,
			KeyJSON:  map[string]json.RawMessage{"curve25519:KEY1": []byte(`{"key":"v1"}`)},
		}

		_, err := db.StoreFallbackKeys(ctx, fk)
		MustNotError(t, err)

		unused, err := db.UnusedFallbackKeyAlgorithms(ctx, userID, deviceID)
		MustNotError(t, err)
		if c := len(unused); c != 1 {
			t.Fatalf("Expected 1 unused key algorithm, got %d", c)
		}
		if unused[0] != "curve25519" {
			t.Fatalf("Expected unused key algorithm to be 'curve25519', got '%s'", unused[0])
		}

		// No other one-time keys have been uploaded so we expect to get the fallback key instead.
		claimed, err := db.ClaimKeys(ctx, map[string]map[string]string{userID: {deviceID: "curve25519"}})
		MustNotError(t, err)

		switch {
		case claimed[0].UserID != fk.UserID:
			t.Fatalf("Claimed user ID ID doesn't match, got %q, want %q", claimed[0].UserID, fk.DeviceID)
		case claimed[0].DeviceID != fk.DeviceID:
			t.Fatalf("Claimed device ID doesn't match, got %q, want %q", claimed[0].DeviceID, fk.DeviceID)
		case claimed[0].KeyJSON["curve25519:KEY1"] == nil:
			t.Fatalf("Claimed key JSON for curve25519:KEY1 not found")
		}
	})
}

func TestPushRulesMentionUpgrade(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		rules := pushrules.DefaultAccountRuleSets("alice", "localhost")
		var legacy []*pushrules.Rule
		for _, rule := range rules.Global.Override {
			if rule.RuleID != pushrules.MRuleIsUserMention && rule.RuleID != pushrules.MRuleIsRoomMention {
				legacy = append(legacy, rule)
			}
		}
		rules.Global.Override = legacy
		data, err := json.Marshal(rules)
		assert.NoError(t, err)
		assert.NoError(t, db.SaveAccountData(ctx, "alice", "localhost", "", "m.push_rules", data))
		upgraded, err := db.QueryPushRules(ctx, "alice", "localhost")
		assert.NoError(t, err)
		assert.Len(t, upgraded.Global.Override, len(legacy)+2)
		expected, err := json.Marshal(upgraded)
		assert.NoError(t, err)
		byType, err := db.GetAccountDataByType(ctx, "alice", "localhost", "", "m.push_rules")
		assert.NoError(t, err)
		assert.JSONEq(t, string(expected), string(byType))
		global, _, err := db.GetAccountData(ctx, "alice", "localhost")
		assert.NoError(t, err)
		assert.JSONEq(t, string(expected), string(global["m.push_rules"]))
		// Persist a preference on the new default and ensure subsequent reads keep it.
		for _, rule := range upgraded.Global.Override {
			if rule.RuleID == pushrules.MRuleIsUserMention {
				rule.Enabled = false
			}
		}
		data, err = json.Marshal(upgraded)
		assert.NoError(t, err)
		assert.NoError(t, db.SaveAccountData(ctx, "alice", "localhost", "", "m.push_rules", data))
		again, err := db.QueryPushRules(ctx, "alice", "localhost")
		assert.NoError(t, err)
		assert.Equal(t, upgraded, again)
	})
}

func TestPushRulesAccountDataReadCompatibility(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, close := mustCreateUserDatabase(t, dbType)
		defer close()
		data, err := db.GetAccountDataByType(ctx, "alice", "localhost", "", "m.push_rules")
		assert.NoError(t, err)
		assert.Empty(t, data)
		global, _, err := db.GetAccountData(ctx, "alice", "localhost")
		assert.NoError(t, err)
		_, exists := global["m.push_rules"]
		assert.False(t, exists, "reading absent push rules must not create account data")

		for _, payload := range []string{`{}`, `{"global":null}`, `{"custom":true}`} {
			assert.NoError(t, db.SaveAccountData(ctx, "alice", "localhost", "", "m.push_rules", json.RawMessage(payload)))
			data, err = db.GetAccountDataByType(ctx, "alice", "localhost", "", "m.push_rules")
			assert.NoError(t, err)
			assert.Equal(t, payload, string(data))
			global, _, err = db.GetAccountData(ctx, "alice", "localhost")
			assert.NoError(t, err)
			assert.Equal(t, payload, string(global["m.push_rules"]))
		}
		// JSON null is not a deletion request and must not replace stored data.
		assert.Error(t, db.SaveAccountData(ctx, "alice", "localhost", "", "m.push_rules", json.RawMessage(`null`)))
		data, err = db.GetAccountDataByType(ctx, "alice", "localhost", "", "m.push_rules")
		assert.NoError(t, err)
		assert.Equal(t, `{"custom":true}`, string(data))
	})
}

func Test_GetActiveAccountsCreatedBefore(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, closeDB := mustCreateUserDatabase(t, dbType)
		defer closeDB()

		for _, acc := range []struct {
			localpart   string
			accountType api.AccountType
		}{
			{"guest1", api.AccountTypeCallGuest},
			{"guest2", api.AccountTypeCallGuest},
			{"gone", api.AccountTypeCallGuest},
			{"normal", api.AccountTypeUser},
			{"admin", api.AccountTypeAdmin},
		} {
			_, err := db.CreateAccount(ctx, acc.localpart, "localhost", "password", "", acc.accountType)
			assert.NoError(t, err)
		}
		_, err := db.CreateAccount(ctx, "", "localhost", "", "", api.AccountTypeGuest)
		assert.NoError(t, err)
		assert.NoError(t, db.DeactivateAccount(ctx, "gone", "localhost"))

		localparts := func(accounts []api.Account) []string {
			out := make([]string, 0, len(accounts))
			for _, acc := range accounts {
				assert.Equal(t, api.AccountTypeCallGuest, acc.AccountType)
				assert.Equal(t, "@"+acc.Localpart+":localhost", acc.UserID)
				out = append(out, acc.Localpart)
			}
			return out
		}

		// Every account was created before an hour from now, but only the
		// active call guests are returned.
		later := time.Now().Add(time.Hour)
		accounts, err := db.GetActiveAccountsCreatedBefore(ctx, api.AccountTypeCallGuest, later, 10)
		assert.NoError(t, err)
		assert.ElementsMatch(t, []string{"guest1", "guest2"}, localparts(accounts))

		accounts, err = db.GetActiveAccountsCreatedBefore(ctx, api.AccountTypeCallGuest, later, 1)
		assert.NoError(t, err)
		assert.Len(t, accounts, 1)

		// No account is older than an hour.
		accounts, err = db.GetActiveAccountsCreatedBefore(ctx, api.AccountTypeCallGuest, time.Now().Add(-time.Hour), 10)
		assert.NoError(t, err)
		assert.Empty(t, accounts)
	})
}
