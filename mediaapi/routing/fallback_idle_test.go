// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/stretchr/testify/require"

	fsAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/mediaapi/types"
	rsAPI "codefloe.com/pat-s/zendrite/roomserver/api"
)

type blockingFallbackBody struct {
	ctx  context.Context
	sent bool
}

func (b *blockingFallbackBody) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		n := copy(p, "first")
		return n, nil
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *blockingFallbackBody) Close() error { return nil }

// A peer which sends headers and then stops sending body bytes must be cut
// off by the idle bound instead of holding the download open forever.
func TestRoomMediaFallbackStalledBodyTimesOut(t *testing.T) {
	oldTimeout := mediaFallbackBodyIdleTimeout
	mediaFallbackBodyIdleTimeout = 50 * time.Millisecond
	defer func() { mediaFallbackBodyIdleTimeout = oldTimeout }()

	roomserver := mediaReferenceRoomserver{query: func(_ context.Context, _ *rsAPI.QueryMediaReferencesRequest, res *rsAPI.QueryMediaReferencesResponse) error {
		res.RoomIDs = []string{"!one:local"}
		return nil
	}}
	federation := mediaReferenceFederation{query: func(_ context.Context, _ *fsAPI.QueryJoinedHostServerNamesInRoomRequest, res *fsAPI.QueryJoinedHostServerNamesInRoomResponse) error {
		res.ServerNames = []spec.ServerName{"local", "peer"}
		return nil
	}}
	client := fclient.NewClient(fclient.WithTransport(mediaFallbackTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"image/png"}},
			Body:       &blockingFallbackBody{ctx: req.Context()},
		}, nil
	})))
	request := httptest.NewRequest(http.MethodGet, "/_matrix/client/v1/media/download/remote/media", nil)
	request.Header.Set("Authorization", "Bearer token")
	response := httptest.NewRecorder()
	r := &downloadRequest{
		MediaMetadata: &types.MediaMetadata{Origin: "remote", MediaID: "media"},
		Logger:        util.GetLogger(request.Context()),
		origin:        "local",
	}
	ctx, cancel := context.WithCancel(request.Context()) //nolint:forbidigo // The test explicitly cancels a stalled request.
	defer cancel()
	request = request.WithContext(ctx)
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		r.tryRoomMediaFallback(request, response, nil, client, roomserver, federation, callGuestTokenAPI{})
	}()
	select {
	case recovered := <-done:
		require.Equal(t, http.ErrAbortHandler, recovered)
	case <-time.After(time.Second):
		cancel()
		t.Fatal("the stalled body held the request open")
	}
	// The first chunk was streamed before the stall.
	data, err := io.ReadAll(response.Result().Body)
	require.NoError(t, err)
	require.Equal(t, "first", string(data))
}
