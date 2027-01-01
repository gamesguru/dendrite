// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api2 "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/federationapi/statistics"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	roomserver "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/process"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/storage"
)

var ctx = context.Background()

type mockKeyChangeProducer struct {
	events []api.DeviceMessage
}

func (p *mockKeyChangeProducer) ProduceKeyChanges(keys []api.DeviceMessage) error {
	p.events = append(p.events, keys...)
	return nil
}

type mockDeviceListUpdaterDatabase struct {
	staleUsers   map[string]bool
	localKeys    map[string][]api.DeviceMessage
	prevIDsExist func(string, []int64) bool
	markStale    func(context.Context, string, bool) error
	storedKeys   []api.DeviceMessage
	mu           sync.Mutex // protect staleUsers
}

func (d *mockDeviceListUpdaterDatabase) DeviceKeysForUser(_ context.Context, userID string, _ []string, _ bool) ([]api.DeviceMessage, error) {
	return d.localKeys[userID], nil
}

func (d *mockDeviceListUpdaterDatabase) FreshDeviceLists(_ context.Context, userIDs []string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var fresh []string
	for _, userID := range userIDs {
		if isStale, known := d.staleUsers[userID]; known && !isStale {
			fresh = append(fresh, userID)
		}
	}
	return fresh, nil
}

func (d *mockDeviceListUpdaterDatabase) DeleteStaleDeviceLists(ctx context.Context, userIDs []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, userID := range userIDs {
		delete(d.staleUsers, userID)
	}
	return nil
}

// StaleDeviceLists returns a list of user IDs ending with the domains provided who have stale device lists.
// If no domains are given, all user IDs with stale device lists are returned.
func (d *mockDeviceListUpdaterDatabase) StaleDeviceLists(ctx context.Context, domains []spec.ServerName) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var result []string
	for userID, isStale := range d.staleUsers {
		if !isStale {
			continue
		}
		_, remoteServer, err := gomatrixserverlib.SplitID('@', userID)
		if err != nil {
			return nil, err
		}
		if len(domains) == 0 {
			result = append(result, userID)
			continue
		}
		for _, d := range domains {
			if remoteServer == d {
				result = append(result, userID)
				break
			}
		}
	}
	return result, nil
}

// MarkDeviceListStale sets the stale bit for this user to isStale.
func (d *mockDeviceListUpdaterDatabase) MarkDeviceListStale(ctx context.Context, userID string, isStale bool) error {
	if d.markStale != nil {
		if err := d.markStale(ctx, userID, isStale); err != nil {
			return err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.staleUsers[userID] = isStale
	return nil
}

func TestManualUpdateCanReturnWhileStaleWriteIsBlocked(t *testing.T) {
	const userID = "@elsie:remote.test"
	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	db := &mockDeviceListUpdaterDatabase{
		staleUsers: make(map[string]bool),
		markStale: func(context.Context, string, bool) error {
			close(writeStarted)
			<-releaseWrite
			return nil
		},
	}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	updater.workerChans[0] = make(chan spec.ServerName, 1)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- updater.ManualUpdate(ctx, "remote.test", userID) }()
	<-writeStarted
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("ManualUpdate did not return when its context expired")
	}

	mu := updater.mutex(userID)
	require.True(t, mu.TryLock(), "a blocked stale write must not hold the per-user mutex")
	mu.Unlock()
	close(releaseWrite)
	require.Eventually(t, func() bool { return db.isStale(userID) }, 5*time.Second, 10*time.Millisecond,
		"the abandoned stale write must still finish in the background")
	select {
	case serverName := <-updater.workerChans[0]:
		require.EqualValues(t, "remote.test", serverName)
	case <-time.After(5 * time.Second):
		t.Fatal("the abandoned update did not wake a worker")
	}
	updater.clearChannel(userID)
}

func (d *mockDeviceListUpdaterDatabase) isStale(userID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.staleUsers[userID]
}

// StoreRemoteDeviceKeys persists the given keys. Keys with the same user ID and device ID will be replaced. An empty KeyJSON removes the key
// for this (user, device). Does not modify the stream ID for keys.
func (d *mockDeviceListUpdaterDatabase) StoreRemoteDeviceKeys(ctx context.Context, keys []api.DeviceMessage, clear []string) error {
	for _, userID := range clear {
		delete(d.localKeys, userID)
	}
	d.storedKeys = append(d.storedKeys, keys...)
	return nil
}

// PrevIDsExists returns true if all prev IDs exist for this user.
func (d *mockDeviceListUpdaterDatabase) PrevIDsExists(ctx context.Context, userID string, prevIDs []int64) (bool, error) {
	return d.prevIDsExist(userID, prevIDs), nil
}

func (d *mockDeviceListUpdaterDatabase) DeviceKeysJSON(ctx context.Context, keys []api.DeviceMessage) error {
	return nil
}

type mockDeviceListUpdaterAPI struct{}

func (d *mockDeviceListUpdaterAPI) PerformUploadDeviceKeys(ctx context.Context, req *api.PerformUploadDeviceKeysRequest, res *api.PerformUploadDeviceKeysResponse) {
}

var testIsBlacklistedOrBackingOff = func(s spec.ServerName) (*statistics.ServerStatistics, error) {
	return &statistics.ServerStatistics{}, nil
}

type roundTripper struct {
	fn func(*http.Request) (*http.Response, error)
}

func (t *roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.fn(req)
}

func newFedClient(tripper func(*http.Request) (*http.Response, error)) fclient.FederationClient {
	_, pkey, _ := ed25519.GenerateKey(nil)
	fedClient := fclient.NewFederationClient(
		[]*fclient.SigningIdentity{
			{
				ServerName: spec.ServerName("example.test"),
				KeyID:      gomatrixserverlib.KeyID("ed25519:test"),
				PrivateKey: pkey,
			},
		},
		fclient.WithTransport(&roundTripper{tripper}),
	)
	return fedClient
}

// Test that the device keys get persisted and emitted if we have the previous IDs.
func TestUpdateHavePrevID(t *testing.T) {
	db := &mockDeviceListUpdaterDatabase{
		staleUsers: make(map[string]bool),
		prevIDsExist: func(string, []int64) bool {
			return true
		},
	}
	ap := &mockDeviceListUpdaterAPI{}
	producer := &mockKeyChangeProducer{}
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, ap, producer, nil, 1, nil, "localhost", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	event := gomatrixserverlib.DeviceListUpdateEvent{
		DeviceDisplayName: "Foo Bar",
		Deleted:           false,
		DeviceID:          "FOO",
		Keys:              []byte(`{"key":"value"}`),
		PrevID:            []int64{0},
		StreamID:          1,
		UserID:            "@alice:localhost",
	}
	err := updater.Update(ctx, event)
	if err != nil {
		t.Fatalf("Update returned an error: %s", err)
	}
	want := api.DeviceMessage{
		Type:     api.TypeDeviceKeyUpdate,
		StreamID: event.StreamID,
		DeviceKeys: &api.DeviceKeys{
			DeviceID:    event.DeviceID,
			DisplayName: event.DeviceDisplayName,
			KeyJSON:     event.Keys,
			UserID:      event.UserID,
		},
	}
	if !reflect.DeepEqual(producer.events, []api.DeviceMessage{want}) {
		t.Errorf("Update didn't produce correct event, got %v want %v", producer.events, want)
	}
	if !reflect.DeepEqual(db.storedKeys, []api.DeviceMessage{want}) {
		t.Errorf("DB didn't store correct event, got %v want %v", db.storedKeys, want)
	}
	if db.isStale(event.UserID) {
		t.Errorf("%s incorrectly marked as stale", event.UserID)
	}
}

// Test that device keys are fetched from the remote server if we are missing prev IDs
// and that the user's devices are marked as stale until it succeeds.
func TestUpdateNoPrevID(t *testing.T) {
	db := &mockDeviceListUpdaterDatabase{
		staleUsers: make(map[string]bool),
		prevIDsExist: func(string, []int64) bool {
			return false
		},
	}
	ap := &mockDeviceListUpdaterAPI{}
	producer := &mockKeyChangeProducer{}
	remoteUserID := "@alice:example.somewhere"
	var wg sync.WaitGroup
	wg.Add(1)
	keyJSON := `{"user_id":"` + remoteUserID + `","device_id":"JLAFKJWSCS","algorithms":["m.olm.v1.curve25519-aes-sha2","m.megolm.v1.aes-sha2"],"keys":{"curve25519:JLAFKJWSCS":"3C5BFWi2Y8MaVvjM8M22DBmh24PmgR0nPvJOIArzgyI","ed25519:JLAFKJWSCS":"lEuiRJBit0IG6nUf5pUzWTUEsRVVe/HJkoKuEww9ULI"},"signatures":{"` + remoteUserID + `":{"ed25519:JLAFKJWSCS":"dSO80A01XiigH3uBiDVx/EjzaoycHcjq9lfQX0uWsqxl2giMIiSPR8a4d291W1ihKJL/a+myXS367WT6NAIcBA"}}}`
	fedClient := newFedClient(func(req *http.Request) (*http.Response, error) {
		defer wg.Done()
		if req.URL.Path != "/_matrix/federation/v1/user/devices/"+url.PathEscape(remoteUserID) {
			return nil, fmt.Errorf("test: invalid path: %s", req.URL.Path)
		}
		return &http.Response{
			StatusCode: 200,
			Body: io.NopCloser(strings.NewReader(`
			{
				"user_id": "` + remoteUserID + `",
				"stream_id": 5,
				"devices": [
				  {
					"device_id": "JLAFKJWSCS",
					"keys": ` + keyJSON + `,
					"device_display_name": "Mobile Phone"
				  }
				]
			  }
			`)),
		}, nil
	})
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, ap, producer, fedClient, 2, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	if err := updater.Start(); err != nil {
		t.Fatalf("failed to start updater: %s", err)
	}
	event := gomatrixserverlib.DeviceListUpdateEvent{
		DeviceDisplayName: "Mobile Phone",
		Deleted:           false,
		DeviceID:          "another_device_id",
		Keys:              []byte(`{"key":"value"}`),
		PrevID:            []int64{3},
		StreamID:          4,
		UserID:            remoteUserID,
	}
	err := updater.Update(ctx, event)
	if err != nil {
		t.Fatalf("Update returned an error: %s", err)
	}
	t.Log("waiting for /users/devices to be called...")
	wg.Wait()
	// wait a bit for db to be updated...
	time.Sleep(100 * time.Millisecond)
	want := api.DeviceMessage{
		Type:     api.TypeDeviceKeyUpdate,
		StreamID: 5,
		DeviceKeys: &api.DeviceKeys{
			DeviceID:    "JLAFKJWSCS",
			DisplayName: "Mobile Phone",
			UserID:      remoteUserID,
			KeyJSON:     []byte(keyJSON),
		},
	}
	// Now we should have a fresh list and the keys and emitted something
	if db.isStale(event.UserID) {
		t.Errorf("%s still marked as stale", event.UserID)
	}
	if !reflect.DeepEqual(producer.events, []api.DeviceMessage{want}) {
		t.Logf("len got %d len want %d", len(producer.events[0].KeyJSON), len(want.KeyJSON))
		t.Errorf("Update didn't produce correct event, got %v want %v", producer.events, want)
	}
	if !reflect.DeepEqual(db.storedKeys, []api.DeviceMessage{want}) {
		t.Errorf("DB didn't store correct event, got %v want %v", db.storedKeys, want)
	}
}

func TestDeviceListUpdateDiscardsFetchSupersededByNewerUpdate(t *testing.T) {
	const userID = "@elsie:remote.test"
	db := &mockDeviceListUpdaterDatabase{
		staleUsers:   make(map[string]bool),
		prevIDsExist: func(string, []int64) bool { return false },
	}
	producer := &mockKeyChangeProducer{}
	requestStarted := make(chan struct{})
	finishRequest := make(chan struct{})
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		close(requestStarted)
		<-finishRequest
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"user_id":"` + userID + `","stream_id":2,"devices":[{"device_id":"OLD","keys":{}}]}`)),
		}, nil
	})
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, producer, fedClient, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	updater.workerChans[0] = make(chan spec.ServerName, 1)
	result := make(chan error, 1)
	go func() {
		_, err := updater.processServerUser(context.Background(), "remote.test", userID)
		result <- err
	}()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the device list fetch did not start")
	}

	workerWake := make(chan struct{})
	go func() {
		<-updater.workerChans[0]
		updater.clearChannel(userID)
		close(workerWake)
	}()
	event := gomatrixserverlib.DeviceListUpdateEvent{UserID: userID, DeviceID: "NEW", StreamID: 2}
	require.NoError(t, updater.Update(context.Background(), event))
	<-workerWake

	close(finishRequest)
	select {
	case err := <-result:
		require.ErrorIs(t, err, errDeviceListFetchSuperseded)
	case <-time.After(5 * time.Second):
		t.Fatal("the superseded fetch did not return")
	}
	assert.True(t, db.isStale(userID), "the newer invalidation must remain in effect")
	assert.Empty(t, db.storedKeys, "the older snapshot must not replace device keys")
	assert.Empty(t, producer.events, "the older snapshot must not emit a key change")
}

// Seeing an unknown device is newer information than a fetch in flight.
func TestInvalidateAndUpdateDiscardsInFlightFetch(t *testing.T) {
	const userID = "@elsie:remote.test"
	db := &mockDeviceListUpdaterDatabase{
		staleUsers:   make(map[string]bool),
		prevIDsExist: func(string, []int64) bool { return false },
	}
	producer := &mockKeyChangeProducer{}
	requestStarted := make(chan struct{})
	finishRequest := make(chan struct{})
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		close(requestStarted)
		<-finishRequest
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"user_id":"` + userID + `","stream_id":2,"devices":[{"device_id":"OLD","keys":{}}]}`)),
		}, nil
	})
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, producer, fedClient, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	updater.workerChans[0] = make(chan spec.ServerName, 1)
	result := make(chan error, 1)
	go func() {
		_, err := updater.processServerUser(context.Background(), "remote.test", userID)
		result <- err
	}()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the device list fetch did not start")
	}

	workerWake := make(chan struct{})
	go func() {
		<-updater.workerChans[0]
		updater.clearChannel(userID)
		close(workerWake)
	}()
	require.NoError(t, updater.InvalidateAndUpdate(context.Background(), "remote.test", userID))
	<-workerWake

	close(finishRequest)
	select {
	case err := <-result:
		require.ErrorIs(t, err, errDeviceListFetchSuperseded)
	case <-time.After(5 * time.Second):
		t.Fatal("the superseded fetch did not return")
	}
	assert.True(t, db.isStale(userID), "the newer invalidation must remain in effect")
	assert.Empty(t, db.storedKeys, "the older snapshot must not replace device keys")
	assert.Empty(t, producer.events, "the older snapshot must not emit a key change")
}

// A second fetch for a user whose list is already being fetched must join the
// first instead of asking the remote server again for the same answer.
func TestDeviceListUpdaterCoalescesConcurrentFetches(t *testing.T) {
	const userID = "@elsie:remote.test"
	var requests atomic.Int32
	requestStarted := make(chan struct{})
	finishRequest := make(chan struct{})
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		close(requestStarted)
		<-finishRequest
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"user_id":"` + userID + `","stream_id":2,"devices":[{"device_id":"NEW","keys":{}}]}`)),
		}, nil
	})
	updater := NewDeviceListUpdater(process.NewProcessContext(), &mockDeviceListUpdaterDatabase{staleUsers: make(map[string]bool)}, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, fedClient, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	result := make(chan error, 1)
	go func() {
		_, err := updater.processServerUser(context.Background(), "remote.test", userID)
		result <- err
	}()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the device list fetch did not start")
	}

	secondDone := make(chan error, 1)
	go func() {
		_, err := updater.processServerUser(context.Background(), "remote.test", userID)
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("a concurrent fetch for the same user did not return")
	}

	close(finishRequest)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the fetch did not return")
	}
	assert.EqualValues(t, 1, requests.Load(), "the user's server is asked once")
}

// A refresh request carries no newer device information, so it must not discard
// a fetch that is already in flight. Otherwise QueryKeys starts a second fetch
// for the same answer.
func TestManualUpdateKeepsInFlightFetch(t *testing.T) {
	const userID = "@elsie:remote.test"
	db := &mockDeviceListUpdaterDatabase{staleUsers: make(map[string]bool)}
	producer := &mockKeyChangeProducer{}
	requestStarted := make(chan struct{})
	finishRequest := make(chan struct{})
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		close(requestStarted)
		<-finishRequest
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"user_id":"` + userID + `","stream_id":2,"devices":[{"device_id":"NEW","keys":{}}]}`)),
		}, nil
	})
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, producer, fedClient, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	updater.workerChans[0] = make(chan spec.ServerName, 1)
	result := make(chan error, 1)
	go func() {
		_, err := updater.processServerUser(context.Background(), "remote.test", userID)
		result <- err
	}()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the device list fetch did not start")
	}

	workerWake := make(chan struct{})
	go func() {
		<-updater.workerChans[0]
		updater.clearChannel(userID)
		close(workerWake)
	}()
	require.NoError(t, updater.ManualUpdate(context.Background(), "remote.test", userID))
	<-workerWake

	close(finishRequest)
	select {
	case err := <-result:
		require.NoError(t, err, "the in-flight fetch must not be discarded")
	case <-time.After(5 * time.Second):
		t.Fatal("the fetch did not return")
	}
	assert.False(t, db.isStale(userID), "the completed fetch marks the list fresh")
	assert.NotEmpty(t, db.storedKeys, "the fetched snapshot is stored")
}

// Clients only hear of a device change once the list was fetched, so a caller that
// runs out of time while the queue is full must not lose the wake-up for it.
func TestDeviceChangeWakesWorkerDespiteFullQueueAndExpiredCaller(t *testing.T) {
	const userID = "@elsie:remote.test"
	for name, change := range map[string]func(context.Context, *DeviceListUpdater) error{
		"InvalidateAndUpdate": func(ctx context.Context, u *DeviceListUpdater) error {
			return u.InvalidateAndUpdate(ctx, "remote.test", userID)
		},
		"Update": func(ctx context.Context, u *DeviceListUpdater) error {
			return u.Update(ctx, gomatrixserverlib.DeviceListUpdateEvent{UserID: userID, DeviceID: "NEW", StreamID: 2, PrevID: []int64{1}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			db := &mockDeviceListUpdaterDatabase{
				staleUsers:   make(map[string]bool),
				prevIDsExist: func(string, []int64) bool { return false },
			}
			updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
			queue := make(chan spec.ServerName, 1)
			queue <- "busy.test"
			updater.workerChans[0] = queue
			expired, cancel := context.WithCancelCause(t.Context())
			cancel(errors.New("the caller ran out of time"))

			result := make(chan error, 1)
			go func() { result <- change(expired, updater) }()
			select {
			case err := <-result:
				t.Fatalf("returned before the worker was woken: %v", err)
			case <-time.After(200 * time.Millisecond):
			}
			assert.EqualValues(t, "busy.test", <-queue)
			select {
			case serverName := <-queue:
				assert.EqualValues(t, "remote.test", serverName)
			case <-time.After(5 * time.Second):
				t.Fatal("the worker was not woken")
			}
			updater.clearChannel(userID)
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("the caller was not released")
			}
			assert.True(t, db.isStale(userID))
		})
	}
}

// After a server failed, it is left alone until its retry is due. Nobody should
// wait out the full timeout for a device list which is not going to be fetched.
func TestManualUpdateDoesNotWaitForServerAwaitingRetry(t *testing.T) {
	const userID = "@elsie:remote.test"
	var requests atomic.Int32
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})
	db := &mockDeviceListUpdaterDatabase{staleUsers: make(map[string]bool)}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, fedClient, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	require.NoError(t, updater.Start())

	require.NoError(t, updater.ManualUpdate(t.Context(), "remote.test", userID))
	start := time.Now()
	require.NoError(t, updater.ManualUpdate(t.Context(), "remote.test", userID))
	assert.Less(t, time.Since(start), 5*time.Second, "the second caller waited for a fetch that was never going to happen")
	assert.EqualValues(t, 1, requests.Load(), "the server is left alone until its retry is due")
	assert.True(t, db.isStale(userID), "the list is still to be fetched by the retry")
}

// The first failure ends the round for a server, so the callers waiting for its
// other users have to be released as well, but not those waiting for other servers.
func TestFailedFetchReleasesWaitersOfTheWholeServer(t *testing.T) {
	const alice, bob, other = "@alice:remote.test", "@bob:remote.test", "@carol:other.test"
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})
	db := &mockDeviceListUpdaterDatabase{staleUsers: make(map[string]bool)}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, fedClient, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	require.NoError(t, updater.Start())
	require.NoError(t, db.MarkDeviceListStale(t.Context(), alice, true))
	require.NoError(t, db.MarkDeviceListStale(t.Context(), bob, true))
	aliceCh, bobCh, otherCh := updater.assignChannel(alice), updater.assignChannel(bob), updater.assignChannel(other)

	updater.workerChans[0] <- "remote.test"
	for name, ch := range map[string]chan bool{alice: aliceCh, bob: bobCh} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Errorf("the caller waiting for %s was not released", name)
		}
	}
	select {
	case <-otherCh:
		t.Error("a caller waiting for another server was released")
	default:
	}
}

// Test that if we make N calls to ManualUpdate for the same user, we only do it once, assuming the
// update is still ongoing.
func TestDebounce(t *testing.T) {
	t.Skipf("panic on closed channel on GHA")
	db := &mockDeviceListUpdaterDatabase{
		staleUsers: make(map[string]bool),
		prevIDsExist: func(string, []int64) bool {
			return true
		},
	}
	ap := &mockDeviceListUpdaterAPI{}
	producer := &mockKeyChangeProducer{}
	fedCh := make(chan *http.Response, 1)
	srv := spec.ServerName("example.com")
	userID := "@alice:example.com"
	keyJSON := `{"user_id":"` + userID + `","device_id":"JLAFKJWSCS","algorithms":["m.olm.v1.curve25519-aes-sha2","m.megolm.v1.aes-sha2"],"keys":{"curve25519:JLAFKJWSCS":"3C5BFWi2Y8MaVvjM8M22DBmh24PmgR0nPvJOIArzgyI","ed25519:JLAFKJWSCS":"lEuiRJBit0IG6nUf5pUzWTUEsRVVe/HJkoKuEww9ULI"},"signatures":{"` + userID + `":{"ed25519:JLAFKJWSCS":"dSO80A01XiigH3uBiDVx/EjzaoycHcjq9lfQX0uWsqxl2giMIiSPR8a4d291W1ihKJL/a+myXS367WT6NAIcBA"}}}`
	incomingFedReq := make(chan struct{})
	fedClient := newFedClient(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/_matrix/federation/v1/user/devices/"+url.PathEscape(userID) {
			return nil, fmt.Errorf("test: invalid path: %s", req.URL.Path)
		}
		close(incomingFedReq)
		return <-fedCh, nil
	})
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, ap, producer, fedClient, 1, nil, "localhost", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	if err := updater.Start(); err != nil {
		t.Fatalf("failed to start updater: %s", err)
	}

	// hit this 5 times
	var wg sync.WaitGroup
	wg.Add(5)
	for i := 0; i < 5; i++ {
		go func() {
			defer wg.Done()
			if err := updater.ManualUpdate(context.Background(), srv, userID); err != nil {
				t.Errorf("ManualUpdate: %s", err)
			}
		}()
	}

	// wait until the updater hits federation
	select {
	case <-incomingFedReq:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for updater to hit federation")
	}

	// user should be marked as stale
	if !db.isStale(userID) {
		t.Errorf("user %s not marked as stale", userID)
	}
	// now send the response over federation
	fedCh <- &http.Response{
		StatusCode: 200,
		Body: io.NopCloser(strings.NewReader(`
		{
			"user_id": "` + userID + `",
			"stream_id": 5,
			"devices": [
			  {
				"device_id": "JLAFKJWSCS",
				"keys": ` + keyJSON + `,
				"device_display_name": "Mobile Phone"
			  }
			]
		  }
		`)),
	}
	close(fedCh)
	// wait until all 5 ManualUpdates return. If we hit federation again we won't send a response
	// and should panic with read on a closed channel
	wg.Wait()

	// user is no longer stale now
	if db.isStale(userID) {
		t.Errorf("user %s is marked as stale", userID)
	}
}

func mustCreateKeyserverDB(t *testing.T, dbType test.DBType) (storage.KeyDatabase, func()) {
	t.Helper()

	connStr, clearDB := test.PrepareDBConnectionString(t, dbType)
	cm := sqlutil.NewConnectionManager(nil, config.DatabaseOptions{})
	db, err := storage.NewKeyDatabase(cm, &config.DatabaseOptions{ConnectionString: config.DataSource(connStr)})
	if err != nil {
		t.Fatal(err)
	}

	return db, clearDB
}

type mockKeyserverRoomserverAPI struct {
	leftUsers    []string
	partialRooms []string
	members      map[string][]string
	roomsForUser map[string][]spec.RoomID
	// joinedDuringPartialState says who was joined before the resync state was applied; nil if unknown.
	joinedDuringPartialState *roomserver.PartialStateMembers
	// joinedAfterPartialJoin lists, per partial state room, who joined after we did.
	joinedAfterPartialJoin map[string][]string
}

func (m *mockKeyserverRoomserverAPI) QueryMembersJoinedAfterPartialJoin(_ context.Context, roomID string) ([]string, error) {
	return m.joinedAfterPartialJoin[roomID], nil
}

func (m *mockKeyserverRoomserverAPI) GetPartialStateRoomIDs(context.Context) ([]string, error) {
	return m.partialRooms, nil
}

func (m *mockKeyserverRoomserverAPI) QueryMembershipsForRoom(_ context.Context, req *roomserver.QueryMembershipsForRoomRequest, res *roomserver.QueryMembershipsForRoomResponse) error {
	for _, userID := range m.members[req.RoomID] {
		res.JoinEvents = append(res.JoinEvents, synctypes.ClientEvent{StateKey: &userID})
	}
	return nil
}

func (m *mockKeyserverRoomserverAPI) QueryRoomsForUser(_ context.Context, userID spec.UserID, _ string) ([]spec.RoomID, error) {
	return m.roomsForUser[userID.String()], nil
}

func (m *mockKeyserverRoomserverAPI) RegisterUnPartialStatedHook(func(context.Context, string)) {}

func (m *mockKeyserverRoomserverAPI) TakeMembersJoinedDuringPartialState(string) (roomserver.PartialStateMembers, bool) {
	if m.joinedDuringPartialState == nil {
		return roomserver.PartialStateMembers{}, false
	}
	return *m.joinedDuringPartialState, true
}

func (m *mockKeyserverRoomserverAPI) QueryLeftUsers(ctx context.Context, req *roomserver.QueryLeftUsersRequest, res *roomserver.QueryLeftUsersResponse) error {
	res.LeftUsers = m.leftUsers
	return nil
}

func (m *mockKeyserverRoomserverAPI) QueryUsersSharingRoomWithLocal(_ context.Context, req *roomserver.QueryUsersSharingRoomWithLocalRequest, res *roomserver.QueryUsersSharingRoomWithLocalResponse) error {
	res.UserIDs = req.UserIDs
	return nil
}

func TestDeviceListUpdater_CleanUp(t *testing.T) {
	processCtx := process.NewProcessContext()

	alice := test.NewUser(t)
	bob := test.NewUser(t)

	// Bob is not joined to any of our rooms
	rsAPI := &mockKeyserverRoomserverAPI{leftUsers: []string{bob.ID}}

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		db, clearDB := mustCreateKeyserverDB(t, dbType)
		defer clearDB()

		// This should not get deleted
		if err := db.MarkDeviceListStale(processCtx.Context(), alice.ID, true); err != nil {
			t.Error(err)
		}

		// this one should get deleted
		if err := db.MarkDeviceListStale(processCtx.Context(), bob.ID, true); err != nil {
			t.Error(err)
		}

		updater := NewDeviceListUpdater(processCtx, db, nil,
			nil, nil,
			0, rsAPI, "test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
		if err := updater.CleanUp(); err != nil {
			t.Error(err)
		}

		// check that we still have Alice in our stale list
		staleUsers, err := db.StaleDeviceLists(ctx, []spec.ServerName{"test"})
		if err != nil {
			t.Error(err)
		}

		// There should only be Alice
		wantCount := 1
		if count := len(staleUsers); count != wantCount {
			t.Fatalf("expected there to be %d stale device lists, got %d", wantCount, count)
		}

		if staleUsers[0] != alice.ID {
			t.Fatalf("unexpected stale device list user: %s, want %s", staleUsers[0], alice.ID)
		}
	})
}

func Test_dedupeStateList(t *testing.T) {
	alice := "@alice:localhost"
	bob := "@bob:localhost"
	charlie := "@charlie:notlocalhost"
	invalidUserID := "iaminvalid:localhost"

	tests := []struct {
		name       string
		staleLists []string
		want       []string
	}{
		{
			name:       "empty stateLists",
			staleLists: []string{},
			want:       []string{},
		},
		{
			name:       "single entry",
			staleLists: []string{alice},
			want:       []string{alice},
		},
		{
			name:       "multiple entries without dupe servers",
			staleLists: []string{alice, charlie},
			want:       []string{alice, charlie},
		},
		{
			name:       "multiple entries with dupe servers",
			staleLists: []string{alice, bob, charlie},
			want:       []string{alice, charlie},
		},
		{
			name:       "list with invalid userID",
			staleLists: []string{alice, bob, invalidUserID},
			want:       []string{alice},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := dedupeStaleLists(tt.staleLists); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("dedupeStaleLists() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDeviceListUpdaterIgnoreBlacklisted(t *testing.T) {
	unreachableServer := spec.ServerName("notlocalhost")

	updater := DeviceListUpdater{
		process:     process.NewProcessContextWithParent(t.Context()),
		workerChans: make([]chan spec.ServerName, 1),
		isBlacklistedOrBackingOffFn: func(s spec.ServerName) (*statistics.ServerStatistics, error) {
			if s == unreachableServer {
				return nil, &api2.FederationClientError{Blacklisted: true}
			}
			return nil, nil
		},
		mu:             &sync.Mutex{},
		userIDToChanMu: &sync.Mutex{},
		userIDToChan:   make(map[string]chan bool),
		userIDToMutex:  make(map[string]*sync.Mutex),
	}
	workerCh := make(chan spec.ServerName)
	defer close(workerCh)
	updater.workerChans[0] = workerCh

	// happy case
	alice := "@alice:localhost"
	aliceCh := updater.assignChannel(alice)
	defer updater.clearChannel(alice)

	// failing case
	bob := "@bob:" + unreachableServer
	bobCh := updater.assignChannel(string(bob))
	defer updater.clearChannel(string(bob))

	expectedServers := map[spec.ServerName]struct{}{
		"localhost": {},
	}
	unexpectedServers := make(map[spec.ServerName]struct{})

	go func() {
		for serverName := range workerCh {
			switch serverName {
			case "localhost":
				delete(expectedServers, serverName)
				aliceCh <- true // unblock notifyWorkers
			case unreachableServer: // this should not happen as it is "filtered" away by the blacklist
				unexpectedServers[serverName] = struct{}{}
				bobCh <- true
			default:
				unexpectedServers[serverName] = struct{}{}
			}
		}
	}()

	// alice is not blacklisted
	updater.notifyWorkers(t.Context(), alice)
	// bob is blacklisted
	updater.notifyWorkers(t.Context(), string(bob))

	for server := range expectedServers {
		t.Errorf("Server still in expectedServers map: %s", server)
	}

	for server := range unexpectedServers {
		t.Errorf("unexpected server in result: %s", server)
	}
}

func TestNotifyWorkersCancellationReleasesOnlyItsWaiter(t *testing.T) {
	const userID = "@alice:remote.test"
	newUpdater := func() *DeviceListUpdater {
		updater := &DeviceListUpdater{
			process:     process.NewProcessContextWithParent(t.Context()),
			workerChans: []chan spec.ServerName{make(chan spec.ServerName, 1)},
			isBlacklistedOrBackingOffFn: func(spec.ServerName) (*statistics.ServerStatistics, error) {
				return nil, nil
			},
			userIDToChanMu: &sync.Mutex{},
			userIDToChan:   make(map[string]chan bool),
		}
		updater.workerChans[0] <- "already-queued.test"
		return updater
	}

	t.Run("last canceled caller removes the registration", func(t *testing.T) {
		updater := newUpdater()
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(errors.New("the caller ran out of time"))
		updater.notifyWorkers(ctx, userID)
		assert.Empty(t, updater.userIDToChan)
		assert.Empty(t, updater.userIDToChanRefs)
	})

	t.Run("shared registration remains for the other caller", func(t *testing.T) {
		updater := newUpdater()
		shared := updater.assignChannel(userID)
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(errors.New("the caller ran out of time"))
		updater.notifyWorkers(ctx, userID)
		assert.Equal(t, shared, updater.userIDToChan[userID])
		assert.Equal(t, 1, updater.userIDToChanRefs[userID])
		select {
		case <-shared:
			t.Fatal("the other caller's waiter was released")
		default:
		}
		updater.clearChannel(userID)
	})
}

// While a room has partial state the updater cannot tell who shares a room with the
// user, so an update it would otherwise ask the user's server about is held back.
// Once the room's members are known, those who are in it are marked stale, to be
// fetched when next needed, and their key change is announced.
func TestDeviceListUpdaterHoldsUpdatesWhileARoomHasPartialState(t *testing.T) {
	const (
		partialRoom = "!partial:test"
		userID      = "@derek:remote.test"
	)
	db := &mockDeviceListUpdaterDatabase{
		staleUsers:   map[string]bool{},
		prevIDsExist: func(string, []int64) bool { return false },
	}
	producer := &mockKeyChangeProducer{}
	var requests atomic.Int32
	fedClient := newFedClient(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		return nil, fmt.Errorf("test: the user's server must not be asked")
	})
	rsAPI := &mockKeyserverRoomserverAPI{
		partialRooms: []string{partialRoom},
		members:      map[string][]string{partialRoom: {userID}},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, producer, fedClient, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	require.NoError(t, updater.Start())

	event := gomatrixserverlib.DeviceListUpdateEvent{DeviceID: "QBUAZIFURK", StreamID: 1, UserID: userID}
	require.NoError(t, updater.Update(ctx, event))
	assert.Zero(t, requests.Load(), "no request while the room has partial state")
	assert.False(t, db.isStale(userID), "the user is not marked stale yet")
	assert.Empty(t, producer.events, "nobody is told yet")

	// A room that finishes without the user leaves the update waiting.
	rsAPI.members["!other:test"] = []string{"@someone-else:remote.test"}
	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, "!other:test"))
	assert.False(t, db.isStale(userID))
	assert.Empty(t, producer.events)

	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, partialRoom))
	assert.True(t, db.isStale(userID), "the device list is refreshed when next needed")
	require.Len(t, producer.events, 1, "the key change is announced")
	assert.Equal(t, userID, producer.events[0].UserID)
	assert.Zero(t, requests.Load(), "still no request")

	// The update is not announced a second time.
	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, partialRoom))
	assert.Len(t, producer.events, 1)
}

// A user already known to be in a fully stated room is handled as usual: no
// resync will ever say more about them, so holding the update back would lose it.
func TestDeviceListUpdaterDoesNotHoldUpdatesForKnownUsers(t *testing.T) {
	const userID = "@derek:remote.test"
	rsAPI := &mockKeyserverRoomserverAPI{
		partialRooms: []string{"!partial:test"},
		roomsForUser: map[string][]spec.RoomID{userID: {{}}},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), &mockDeviceListUpdaterDatabase{}, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	assert.False(t, updater.deferWhilePartialState(ctx, userID))

	rsAPI.roomsForUser = nil
	assert.True(t, updater.deferWhilePartialState(ctx, userID), "an unknown user's update waits")

	rsAPI.partialRooms = nil
	assert.False(t, updater.deferWhilePartialState(ctx, "@another:remote.test"), "with no partial room nothing waits")
}

// A user who joined a partial state room after we did is followed from their join,
// which reached us directly, so their updates are not held back for the resync.
func TestDeviceListUpdaterDoesNotHoldUpdatesForLaterJoiners(t *testing.T) {
	const userID = "@elsie:remote.test"
	partialRoom, err := spec.NewRoomID("!partial:test")
	require.NoError(t, err)
	rsAPI := &mockKeyserverRoomserverAPI{
		partialRooms: []string{partialRoom.String()},
		roomsForUser: map[string][]spec.RoomID{userID: {*partialRoom}},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), &mockDeviceListUpdaterDatabase{}, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	assert.True(t, updater.deferWhilePartialState(ctx, userID), "a member from the partial state waits")

	rsAPI.joinedAfterPartialJoin = map[string][]string{partialRoom.String(): {userID}}
	assert.False(t, updater.deferWhilePartialState(ctx, userID))
}

// The servers of a room are only partly known while it has partial state, so a
// device list change of a local user reaches only some of them. Once the room is
// fully stated the change is announced again, and only that one.
func TestDeviceListUpdaterAnnouncesLocalDeviceListsAfterResync(t *testing.T) {
	const (
		room    = "!partial:test"
		changed = "@alice:local.test"
		quiet   = "@bob:local.test"
		remote  = "@derek:remote.test"
	)
	db := &mockDeviceListUpdaterDatabase{
		localKeys: map[string][]api.DeviceMessage{
			changed: {{Type: api.TypeDeviceKeyUpdate, DeviceKeys: &api.DeviceKeys{UserID: changed, DeviceID: "A"}, StreamID: 3}},
			quiet:   {{Type: api.TypeDeviceKeyUpdate, DeviceKeys: &api.DeviceKeys{UserID: quiet, DeviceID: "B"}, StreamID: 4}},
			remote:  {{Type: api.TypeDeviceKeyUpdate, DeviceKeys: &api.DeviceKeys{UserID: remote, DeviceID: "C"}, StreamID: 5}},
		},
	}
	producer := &mockKeyChangeProducer{}
	rsAPI := &mockKeyserverRoomserverAPI{
		partialRooms: []string{room},
		members:      map[string][]string{room: {changed, quiet, remote}},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, producer, nil, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)

	require.NoError(t, updater.NoteLocalDeviceChange(ctx, changed))
	rsAPI.partialRooms = nil
	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, room))
	require.Len(t, producer.events, 1, "only the local user whose list changed is announced")
	assert.Equal(t, changed, producer.events[0].UserID)
	assert.EqualValues(t, 3, producer.events[0].StreamID)

	// It is announced once.
	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, room))
	assert.Len(t, producer.events, 1)

	// A change made while no room has partial state is not noted.
	require.NoError(t, updater.NoteLocalDeviceChange(ctx, quiet))
	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, room))
	assert.Len(t, producer.events, 1)
}

func TestDeviceListUpdater_UnPartialStatedRefetchesFetchedLists(t *testing.T) {
	ctx := context.Background()
	const (
		room    = "!partial:test"
		fetched = "@derek:remote.test"
		unknown = "@elsie:remote.test"
	)
	db := &mockDeviceListUpdaterDatabase{staleUsers: map[string]bool{fetched: false}}
	rsAPI := &mockKeyserverRoomserverAPI{
		members: map[string][]string{room: {fetched, unknown}},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)

	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, room))
	_, stillFetched := db.staleUsers[fetched]
	assert.False(t, stillFetched, "a list fetched during partial state is fetched again, when next asked for")
	_, known := db.staleUsers[unknown]
	assert.False(t, known, "a list that was never fetched is left alone")
}

func TestDeviceListUpdater_UnPartialStatedKeepsListsOfLaterMembers(t *testing.T) {
	ctx := context.Background()
	const (
		room     = "!partial:test"
		earlier  = "@derek:remote.test"
		joinedAt = "@elsie:remote.test"
	)
	db := &mockDeviceListUpdaterDatabase{staleUsers: map[string]bool{earlier: false, joinedAt: false}}
	rsAPI := &mockKeyserverRoomserverAPI{
		members:                  map[string][]string{room: {earlier, joinedAt}},
		joinedDuringPartialState: &roomserver.PartialStateMembers{Later: []string{joinedAt}, Joined: []string{earlier, joinedAt}},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)

	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, room))
	_, stillFetched := db.staleUsers[earlier]
	assert.False(t, stillFetched, "a member from the joined state is fetched again")
	assert.False(t, db.staleUsers[joinedAt], "a member who joined later stays current")
}

func TestDeviceListUpdater_UnPartialStatedDropsListsOfThoseNoLongerJoined(t *testing.T) {
	ctx := context.Background()
	const (
		room     = "!partial:test"
		stayer   = "@derek:remote.test"
		believed = "@elsie:remote.test"
	)
	db := &mockDeviceListUpdaterDatabase{staleUsers: map[string]bool{stayer: false, believed: false}}
	rsAPI := &mockKeyserverRoomserverAPI{
		members: map[string][]string{room: {stayer}},
		joinedDuringPartialState: &roomserver.PartialStateMembers{
			Later:  []string{stayer, believed},
			Joined: []string{stayer, believed},
		},
	}
	updater := NewDeviceListUpdater(process.NewProcessContext(), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, nil, 2, rsAPI, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)

	require.NoError(t, updater.HandleRoomUnPartialStated(ctx, room))
	_, dropped := db.staleUsers[believed]
	assert.False(t, dropped, "a user who turned out not to be in the room is fetched again")
	assert.False(t, db.staleUsers[stayer], "a later joiner who is still joined stays current")
}

func TestDeviceListUpdaterEmptyRemoteListAnnouncesDeletion(t *testing.T) {
	const userID = "@derek:remote.test"
	db := &mockDeviceListUpdaterDatabase{
		staleUsers: map[string]bool{userID: true},
		localKeys:  map[string][]api.DeviceMessage{userID: {{DeviceKeys: &api.DeviceKeys{UserID: userID, DeviceID: "old", KeyJSON: []byte(`{}`)}}}},
	}
	producer := &mockKeyChangeProducer{}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, producer, nil, 1, nil, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)

	require.NoError(t, updater.updateDeviceList(&fclient.RespUserDevices{UserID: userID, StreamID: 3}))
	require.Len(t, producer.events, 1, "an empty remote device list must still announce the change")
	event := producer.events[0]
	require.Equal(t, userID, event.UserID)
	require.NotNil(t, event.DeviceKeys)
	require.Equal(t, userID, event.UserID)
	require.Equal(t, "old", event.DeviceID)
	require.Empty(t, event.KeyJSON)
	require.EqualValues(t, 3, event.StreamID)
	require.False(t, db.isStale(userID))
	require.Empty(t, db.localKeys[userID], "the old cached devices must be cleared")
	require.Len(t, db.storedKeys, 1, "the deletion is kept in case announcing it has to be retried")
	require.Equal(t, "old", db.storedKeys[0].DeviceID)
	require.Empty(t, db.storedKeys[0].KeyJSON)
}

// A user who never uploaded device keys has an empty device list. Fetching it
// changes nothing, so clients are not told again after the user's join.
func TestDeviceListUpdaterEmptyRemoteListWithoutCachedDevicesIsNotAnnounced(t *testing.T) {
	const userID = "@derek:remote.test"
	db := &mockDeviceListUpdaterDatabase{staleUsers: map[string]bool{userID: true}}
	producer := &mockKeyChangeProducer{}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, producer, nil, 1, nil, "local.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)

	require.NoError(t, updater.updateDeviceList(&fclient.RespUserDevices{UserID: userID, StreamID: 0}))
	require.Empty(t, producer.events)
	require.False(t, db.isStale(userID))
}
