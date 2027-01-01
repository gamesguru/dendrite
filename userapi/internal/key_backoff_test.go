// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fedsenderapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/process"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/storage"
)

func TestRemoteKeyBackoff(t *testing.T) {
	now := time.Unix(1000, 0)
	b := &remoteKeyBackoff{now: func() time.Time { return now }}

	assert.Zero(t, b.remaining("dead"), "an unknown server is not backing off")

	b.failure("dead")
	assert.Equal(t, keyQueryBackoffBase, b.remaining("dead"))
	assert.Zero(t, b.remaining("other"), "backoff is per server")

	now = now.Add(keyQueryBackoffBase)
	assert.Zero(t, b.remaining("dead"), "backoff expires")

	b.failure("dead")
	assert.Equal(t, 2*keyQueryBackoffBase, b.remaining("dead"), "each failure doubles the wait")

	for range 20 {
		now = now.Add(keyQueryBackoffMax)
		b.failure("dead")
	}
	assert.Equal(t, keyQueryBackoffMax, b.remaining("dead"), "the wait is capped")

	b.success("dead")
	assert.Zero(t, b.remaining("dead"), "a success clears the backoff")
}

func TestRemoteKeyBackoffCountsAConcurrentBurstOnce(t *testing.T) {
	now := time.Unix(1000, 0)
	b := &remoteKeyBackoff{now: func() time.Time { return now }}

	// Several queries were in flight when the server stopped answering.
	for range 5 {
		b.failure("dead")
	}
	assert.Equal(t, keyQueryBackoffBase, b.remaining("dead"), "a burst is one failure")

	now = now.Add(keyQueryBackoffBase)
	b.failure("dead")
	assert.Equal(t, 2*keyQueryBackoffBase, b.remaining("dead"), "a failure after the wait doubles it")
}

func TestRemoteKeyBackoffForgetsQuietServers(t *testing.T) {
	now := time.Unix(1000, 0)
	b := &remoteKeyBackoff{now: func() time.Time { return now }}
	b.failure("gone")

	now = now.Add(keyQueryBackoffBase + keyQueryBackoffMax + time.Second)
	b.failure("other")
	assert.NotContains(t, b.servers, "gone")
	assert.Contains(t, b.servers, "other")
}

func TestIsTransientKeyQueryError(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"timeout":             {context.DeadlineExceeded, true},
		"connection error":    {errors.New("dial tcp: i/o timeout"), true},
		"unreachable":         {&fedsenderapi.FederationClientError{Err: "unreachable"}, true},
		"blacklisted":         {&fedsenderapi.FederationClientError{Blacklisted: true, Code: http.StatusForbidden}, true},
		"bad gateway":         {&fedsenderapi.FederationClientError{Code: http.StatusBadGateway}, true},
		"rate limited":        {&fedsenderapi.FederationClientError{Code: http.StatusTooManyRequests}, true},
		"refused request":     {&fedsenderapi.FederationClientError{Code: http.StatusForbidden}, false},
		"not found":           {&fedsenderapi.FederationClientError{Code: http.StatusNotFound}, false},
		"http 502":            {spec.HTTPError{Code: http.StatusBadGateway}, true},
		"http 400":            {spec.HTTPError{Code: http.StatusBadRequest}, false},
		"wrapped bad request": {errors.Join(errors.New("ctx"), spec.HTTPError{Code: http.StatusBadRequest}), false},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, isTransientKeyQueryError(tc.err))
		})
	}
}

type countingKeyClient struct {
	fedsenderapi.KeyserverFederationAPI
	calls atomic.Int32
	err   error
}

func (c *countingKeyClient) QueryKeys(context.Context, spec.ServerName, spec.ServerName, map[string][]string) (fclient.RespQueryKeys, error) {
	c.calls.Add(1)
	return fclient.RespQueryKeys{}, c.err
}

func newKeyQueryAPI(client *countingKeyClient) *UserInternalAPI {
	return &UserInternalAPI{
		FedClient: client,
		Config:    &config.UserAPI{Matrix: &config.Global{}},
	}
}

func TestQueryKeysFromServerBacksOffAfterTimeout(t *testing.T) {
	client := &countingKeyClient{err: context.DeadlineExceeded}
	api := newKeyQueryAPI(client)
	ctx := context.Background()

	_, err := api.queryKeysFromServer(ctx, ctx, "dead", nil)
	require.Error(t, err)
	assert.EqualValues(t, 1, client.calls.Load())

	_, err = api.queryKeysFromServer(ctx, ctx, "dead", nil)
	require.ErrorContains(t, err, "backing off")
	assert.EqualValues(t, 1, client.calls.Load(), "the second query must not reach the server")

	_, err = api.queryKeysFromServer(ctx, ctx, "alive", nil)
	require.Error(t, err)
	assert.EqualValues(t, 2, client.calls.Load(), "backoff is per server")
}

func TestQueryKeysFromServerIgnoresCallerCancellationAndRefusals(t *testing.T) {
	client := &countingKeyClient{err: context.Canceled}
	api := newKeyQueryAPI(client)

	gaveUp, giveUp := context.WithCancelCause(context.Background())
	giveUp(errors.New("client gave up"))
	_, err := api.queryKeysFromServer(gaveUp, gaveUp, "server", nil)
	require.Error(t, err)
	assert.Zero(t, api.keyQueryBackoff.remaining("server"), "a client that gave up says nothing about the server")

	client.err = &fedsenderapi.FederationClientError{Code: http.StatusForbidden}
	_, err = api.queryKeysFromServer(context.Background(), context.Background(), "server", nil)
	require.Error(t, err)
	assert.Zero(t, api.keyQueryBackoff.remaining("server"), "a refused request must not silence the server")

	client.err = nil
	_, err = api.queryKeysFromServer(context.Background(), context.Background(), "server", nil)
	require.NoError(t, err)
}

func TestQueryKeysFromServerConcurrentFailuresBackOffOnce(t *testing.T) {
	client := &countingKeyClient{err: context.DeadlineExceeded}
	api := newKeyQueryAPI(client)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = api.queryKeysFromServer(context.Background(), context.Background(), "dead", nil)
		}()
	}
	wg.Wait()
	assert.LessOrEqual(t, api.keyQueryBackoff.remaining("dead"), keyQueryBackoffBase, "one burst of failures is one backoff step")
}

type blockingKeyClient struct {
	fedsenderapi.KeyserverFederationAPI
	calls   atomic.Int32
	release chan struct{}
	err     error
}

func (c *blockingKeyClient) QueryKeys(context.Context, spec.ServerName, spec.ServerName, map[string][]string) (fclient.RespQueryKeys, error) {
	c.calls.Add(1)
	<-c.release
	return fclient.RespQueryKeys{}, c.err
}

// Once the wait is over, a crowd of syncs must not all go back to a server that
// may still be down: one query probes it and the rest use the cache.
func TestQueryKeysFromServerSendsOneProbeAfterBackoff(t *testing.T) {
	now := time.Unix(1000, 0)
	client := &blockingKeyClient{release: make(chan struct{}), err: context.DeadlineExceeded}
	api := &UserInternalAPI{
		FedClient:       client,
		Config:          &config.UserAPI{Matrix: &config.Global{}},
		keyQueryBackoff: remoteKeyBackoff{now: func() time.Time { return now }},
	}
	api.keyQueryBackoff.failure("dead")
	now = now.Add(keyQueryBackoffBase + time.Second)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = api.queryKeysFromServer(context.Background(), context.Background(), "dead", nil)
		}()
	}
	// Wait for the probe to be in flight and the others to have been turned away.
	require.Eventually(t, func() bool { return client.calls.Load() == 1 }, time.Second, time.Millisecond)
	_, ok := api.keyQueryBackoff.acquire("dead")
	assert.False(t, ok, "a second query must not probe while the first is in flight")
	close(client.release)
	wg.Wait()

	assert.EqualValues(t, 1, client.calls.Load(), "only one of the concurrent queries may reach the server")
	assert.Greater(t, api.keyQueryBackoff.remaining("dead"), keyQueryBackoffBase, "a failed probe lengthens the wait")
}

// A query that starts without any time left never reaches the server, so it must
// not make later queries stay away from it.
func TestQueryKeysFromServerWithoutTimeLeftIsNotAFailure(t *testing.T) {
	client := &countingKeyClient{err: context.DeadlineExceeded}
	api := newKeyQueryAPI(client)
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	_, err := api.queryKeysFromServer(context.Background(), expired, "server", nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Zero(t, client.calls.Load())
	assert.Zero(t, api.keyQueryBackoff.remaining("server"))
}

type noDeviceKeysDatabase struct {
	storage.KeyDatabase
}

func (noDeviceKeysDatabase) DeviceKeysForUser(context.Context, string, []string, bool) ([]userapi.DeviceMessage, error) {
	return nil, nil
}

type deadlineKeyClient struct {
	fedsenderapi.KeyserverFederationAPI
	users    []string
	timeLeft time.Duration
}

func (c *deadlineKeyClient) QueryKeys(ctx context.Context, _, _ spec.ServerName, keys map[string][]string) (fclient.RespQueryKeys, error) {
	for userID := range keys {
		c.users = append(c.users, userID)
	}
	if deadline, ok := ctx.Deadline(); ok {
		c.timeLeft = time.Until(deadline)
	}
	return fclient.RespQueryKeys{}, ctx.Err()
}

// The device list worker may be busy with a server that hangs. Waiting for it must
// not use up the time of the /keys/query that is sent instead, however many users
// are asked for.
func TestDeviceListWaitLeavesTimeForKeyQuery(t *testing.T) {
	const timeout = 2 * time.Second
	client := &deadlineKeyClient{}
	db := &mockDeviceListUpdaterDatabase{staleUsers: make(map[string]bool)}
	updater := NewDeviceListUpdater(process.NewProcessContextWithParent(t.Context()), db, &mockDeviceListUpdaterAPI{}, &mockKeyChangeProducer{}, client, 1, nil, "example.test", caching.DisableMetrics, testIsBlacklistedOrBackingOff)
	// Nothing reads from this queue, like a worker that is stuck on a request.
	updater.workerChans[0] = make(chan spec.ServerName, 1)
	api := &UserInternalAPI{
		FedClient:   client,
		Config:      &config.UserAPI{Matrix: &config.Global{}},
		KeyDatabase: noDeviceKeysDatabase{},
		Updater:     updater,
	}
	res := &userapi.QueryKeysResponse{
		DeviceKeys: make(map[string]map[string]json.RawMessage),
		Failures:   make(map[string]any),
	}

	start := time.Now()
	api.queryRemoteKeys(t.Context(), timeout, res, map[string]map[string][]string{
		"remote.test": {"@alice:remote.test": {}, "@bob:remote.test": {}, "@carol:remote.test": {}},
	}, nil)

	assert.Less(t, time.Since(start), timeout, "the wait is shared by all users")
	assert.ElementsMatch(t, []string{"@alice:remote.test", "@bob:remote.test", "@carol:remote.test"}, client.users)
	assert.Greater(t, client.timeLeft, timeout/4, "the query needs time to be answered")
	assert.Empty(t, res.Failures)
	assert.Zero(t, api.keyQueryBackoff.remaining("remote.test"))
	for _, userID := range client.users {
		assert.Eventually(t, func() bool { return db.isStale(userID) }, time.Second, 10*time.Millisecond,
			"the list is still to be fetched by the worker")
	}
}
