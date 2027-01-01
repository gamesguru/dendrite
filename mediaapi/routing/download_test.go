package routing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fsAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/mediaapi/storage"
	"codefloe.com/pat-s/zendrite/mediaapi/storage/filestore"
	"codefloe.com/pat-s/zendrite/mediaapi/types"
	rsAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

func Test_dispositionFor(t *testing.T) {
	assert.Equal(t, "attachment", contentDispositionFor(""), "empty content type")
	assert.Equal(t, "attachment", contentDispositionFor("image/svg"), "image/svg")
	assert.Equal(t, "inline", contentDispositionFor("image/jpeg"), "image/jpg")
}

type mediaReferenceRoomserver struct {
	rsAPI.ClientRoomserverAPI
	query func(context.Context, *rsAPI.QueryMediaReferencesRequest, *rsAPI.QueryMediaReferencesResponse) error
}

func (r mediaReferenceRoomserver) QueryMediaReferences(ctx context.Context, req *rsAPI.QueryMediaReferencesRequest, res *rsAPI.QueryMediaReferencesResponse) error {
	return r.query(ctx, req, res)
}

type mediaReferenceFederation struct {
	fsAPI.FederationInternalAPI
	query func(context.Context, *fsAPI.QueryJoinedHostServerNamesInRoomRequest, *fsAPI.QueryJoinedHostServerNamesInRoomResponse) error
}

func (f mediaReferenceFederation) QueryJoinedHostServerNamesInRoom(ctx context.Context, req *fsAPI.QueryJoinedHostServerNamesInRoomRequest, res *fsAPI.QueryJoinedHostServerNamesInRoomResponse) error {
	return f.query(ctx, req, res)
}

type mediaFallbackTransport func(*http.Request) (*http.Response, error)

func (f mediaFallbackTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestRoomMediaFallbackFindsPeersInLaterRooms(t *testing.T) {
	rooms := []string{"!one:local", "!two:local", "!three:local", "!four:local"}
	var lookupCtx context.Context
	roomserver := mediaReferenceRoomserver{query: func(ctx context.Context, req *rsAPI.QueryMediaReferencesRequest, res *rsAPI.QueryMediaReferencesResponse) error {
		lookupCtx = ctx
		require.Equal(t, &rsAPI.QueryMediaReferencesRequest{MediaURI: "mxc://remote/media", UserID: "@guest:test"}, req)
		res.RoomIDs = rooms
		return nil
	}}
	var queriedRooms []string
	federation := mediaReferenceFederation{query: func(ctx context.Context, req *fsAPI.QueryJoinedHostServerNamesInRoomRequest, res *fsAPI.QueryJoinedHostServerNamesInRoomResponse) error {
		// Host discovery must work independently of the finished reference scan.
		require.ErrorIs(t, lookupCtx.Err(), context.Canceled)
		require.NoError(t, ctx.Err())
		queriedRooms = append(queriedRooms, req.RoomID)
		res.ServerNames = []spec.ServerName{"local", "remote", "unavailable"}
		if req.RoomID == rooms[3] {
			res.ServerNames = append(res.ServerNames, "available")
		}
		return nil
	}}
	var attemptedPeers []string
	client := fclient.NewClient(fclient.WithTransport(mediaFallbackTransport(func(req *http.Request) (*http.Response, error) {
		attemptedPeers = append(attemptedPeers, req.URL.Host)
		if req.URL.Host == "unavailable" {
			// A hanging peer must leave time for the remaining candidates.
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"image/png"}},
			Body:       io.NopCloser(strings.NewReader("media bytes")),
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
	require.True(t, r.tryRoomMediaFallback(request, response, nil, client, roomserver, federation, callGuestTokenAPI{}))
	require.Equal(t, rooms, queriedRooms)
	require.Equal(t, []string{"unavailable", "available"}, attemptedPeers)
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "media bytes", response.Body.String())
}

// TestWriteFallbackHeaders checks that media relayed from a room peer is not
// trusted to choose how a browser treats it: unsafe types are attachments, the
// caller's requested filename wins, the CSP is always present, and the
// response cannot be reused by a shared cache.
func TestWriteFallbackHeaders(t *testing.T) {
	tests := []struct {
		name         string
		filename     string
		contentType  string
		disposition  string
		wantType     string
		wantDisposit string
	}{
		{
			name:         "unsafe peer inline response becomes an attachment",
			contentType:  "text/html; charset=utf-8",
			disposition:  `inline; filename="page.html"`,
			wantType:     "text/html",
			wantDisposit: "attachment; filename=page.html",
		},
		{
			name:         "caller filename overrides the peer filename",
			filename:     "report.bin",
			contentType:  "image/png",
			disposition:  `inline; filename="peer.png"`,
			wantType:     "image/png",
			wantDisposit: "inline; filename=report.bin",
		},
		{
			name:         "missing content type defaults to octet-stream",
			wantType:     "application/octet-stream",
			wantDisposit: "attachment",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &downloadRequest{DownloadFilename: tt.filename}
			resp := &http.Response{Header: http.Header{}}
			if tt.contentType != "" {
				resp.Header.Set("Content-Type", tt.contentType)
			}
			if tt.disposition != "" {
				resp.Header.Set("Content-Disposition", tt.disposition)
			}
			rec := httptest.NewRecorder()
			r.writeFallbackHeaders(rec, resp)

			assert.Equal(t, tt.wantType, rec.Header().Get("Content-Type"))
			assert.Equal(t, tt.wantDisposit, rec.Header().Get("Content-Disposition"))
			assert.Equal(t, mediaContentSecurityPolicy, rec.Header().Get("Content-Security-Policy"))
			assert.Equal(t, "private, no-store", rec.Header().Get("Cache-Control"))
		})
	}
}

func Test_Multipart(t *testing.T) {
	r := &downloadRequest{
		MediaMetadata: &types.MediaMetadata{},
	}
	data := bytes.Buffer{}
	responseBody := "This media is plain text. Maybe somebody used it as a paste bin."
	data.WriteString(responseBody)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, err := multipartResponse(w, "text/plain", &data)
		assert.NoError(t, err)
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL)
	assert.NoError(t, err)
	defer resp.Body.Close()
	// contentLength is always 0, since there's no Content-Length header on the multipart part.
	part, err := parseMultipartResponse(context.Background(), r, resp, 1000)
	assert.NoError(t, err)
	defer part.Close()
	gotResponse, err := io.ReadAll(part.reader)
	assert.NoError(t, err)
	assert.Equal(t, responseBody, string(gotResponse))
}

func Test_MultipartDoesNotCloseAfterInterruptedMedia(t *testing.T) {
	rec := httptest.NewRecorder()
	reader := io.MultiReader(strings.NewReader("partial media"), iotest.ErrReader(errors.New("interrupted")))

	_, err := multipartResponse(rec, "application/octet-stream", reader)
	require.Error(t, err)
	boundary := strings.TrimPrefix(rec.Header().Get("Content-Type"), "multipart/mixed; boundary=")
	require.Contains(t, rec.Body.String(), "partial media")
	require.NotContains(t, rec.Body.String(), "--"+boundary+"--")
}

type lockedTokenAPI struct{}

func (lockedTokenAPI) QueryAccessToken(_ context.Context, _ *userapi.QueryAccessTokenRequest, res *userapi.QueryAccessTokenResponse) error {
	res.Device = &userapi.Device{UserID: "@locked:test", ID: "DEVICE", Locked: true}
	return nil
}

type failingMediaDatabase struct{ storage.Database }

func (failingMediaDatabase) GetMediaMetadata(context.Context, types.MediaID, spec.ServerName) (*types.MediaMetadata, error) {
	return nil, errors.New("unavailable")
}

// A failed download must not be cached for users the room fallback could serve,
// and a locked account must not reach the fallback through the legacy route.
func TestFailedMediaFallback(t *testing.T) {
	for name, tc := range map[string]struct {
		userAPI     userapi.MediaUserAPI
		wantLookups int
	}{
		"locked":        {lockedTokenAPI{}, 0},
		"no references": {callGuestTokenAPI{}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			lookups := 0
			roomserver := mediaReferenceRoomserver{query: func(context.Context, *rsAPI.QueryMediaReferencesRequest, *rsAPI.QueryMediaReferencesResponse) error {
				lookups++
				return nil
			}}
			cfg := &config.MediaAPI{Matrix: &config.Global{}}
			cfg.Matrix.ServerName = "local"
			req := httptest.NewRequest(http.MethodGet, "/_matrix/media/v3/download/remote/media", nil)
			req.Header.Set("Authorization", "Bearer token")
			rec := httptest.NewRecorder()
			rec.Header().Set("Cache-Control", "public,max-age=86400,s-maxage=86400")
			Download(
				rec, req, "remote", "media", cfg, failingMediaDatabase{}, nil, DownloadClients{Peer: fclient.NewClient()}, nil,
				nil, nil, nil, false, "", false, roomserver, mediaReferenceFederation{}, tc.userAPI,
			)
			require.Equal(t, http.StatusNotFound, rec.Code)
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			require.Equal(t, tc.wantLookups, lookups)
		})
	}
}

type cachedMediaDatabase struct{ storage.Database }

func (cachedMediaDatabase) GetMediaMetadata(context.Context, types.MediaID, spec.ServerName) (*types.MediaMetadata, error) {
	return &types.MediaMetadata{Origin: "remote", MediaID: "media", FileSizeBytes: 10}, nil
}

type interruptedMediaStore struct{ filestore.FileStore }

func (interruptedMediaStore) Stat(context.Context, types.Base64Hash) (types.FileSizeBytes, bool, error) {
	return 10, true, nil
}

func (interruptedMediaStore) Open(context.Context, types.Base64Hash) (io.ReadCloser, types.FileSizeBytes, error) {
	body := io.MultiReader(strings.NewReader("first"), iotest.ErrReader(io.ErrUnexpectedEOF))
	return io.NopCloser(body), 10, nil
}

func TestInterruptedMediaResponseDoesNotStartFallback(t *testing.T) {
	cfg := &config.MediaAPI{Matrix: &config.Global{ServerName: "local"}}
	req := httptest.NewRequest(http.MethodGet, "/_matrix/media/v3/download/remote/media", nil)
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()
	roomserver := mediaReferenceRoomserver{query: func(context.Context, *rsAPI.QueryMediaReferencesRequest, *rsAPI.QueryMediaReferencesResponse) error {
		t.Fatal("fallback attempted after the response started")
		return nil
	}}
	Download(rec, req, "remote", "media", cfg, cachedMediaDatabase{}, interruptedMediaStore{},
		DownloadClients{Peer: fclient.NewClient()}, nil, nil, nil, nil, false, "", false,
		roomserver, mediaReferenceFederation{}, callGuestTokenAPI{})
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "first", rec.Body.String())
}

type unreadableMediaStore struct{ interruptedMediaStore }

func (unreadableMediaStore) Open(context.Context, types.Base64Hash) (io.ReadCloser, types.FileSizeBytes, error) {
	return io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF)), 10, nil
}

type emptyMediaStore struct{ interruptedMediaStore }

func (emptyMediaStore) Open(context.Context, types.Base64Hash) (io.ReadCloser, types.FileSizeBytes, error) {
	return io.NopCloser(strings.NewReader("")), 0, nil
}

// A file which fails on its first read has sent nothing yet, so the client gets
// an error response without the headers of the file.
func TestUnreadableMediaRespondsWithError(t *testing.T) {
	cfg := &config.MediaAPI{Matrix: &config.Global{ServerName: "local"}}
	for _, federation := range []bool{false, true} {
		req := httptest.NewRequest(http.MethodGet, "/_matrix/media/v3/download/remote/media", nil)
		rec := httptest.NewRecorder()
		Download(rec, req, "remote", "media", cfg, cachedMediaDatabase{}, unreadableMediaStore{},
			DownloadClients{}, nil, nil, nil, nil, false, "", federation, nil, nil, nil)
		require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
		require.Empty(t, rec.Header().Get("Content-Length"))
		require.Empty(t, rec.Header().Get("Content-Disposition"))
		require.True(t, json.Valid(rec.Body.Bytes()))
	}
}

func TestEmptyTruncatedMediaRespondsWithError(t *testing.T) {
	cfg := &config.MediaAPI{Matrix: &config.Global{ServerName: "local"}}
	req := httptest.NewRequest(http.MethodGet, "/_matrix/media/v3/download/remote/media", nil)
	rec := httptest.NewRecorder()
	Download(rec, req, "remote", "media", cfg, cachedMediaDatabase{}, emptyMediaStore{},
		DownloadClients{}, nil, nil, nil, nil, false, "", false, nil, nil, nil)
	require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
	require.Empty(t, rec.Header().Get("Content-Length"))
	require.True(t, json.Valid(rec.Body.Bytes()))
}

func TestInterruptedFederationMediaAbortsConnection(t *testing.T) {
	cfg := &config.MediaAPI{Matrix: &config.Global{ServerName: "local"}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		Download(w, req, "", "media", cfg, cachedMediaDatabase{}, interruptedMediaStore{},
			DownloadClients{}, nil, nil, nil, nil, false, "", true, nil, nil, nil)
	}))
	defer srv.Close()

	// Not every server checks for the closing boundary, so the transfer itself
	// has to fail, either before or after the headers were sent.
	resp, err := srv.Client().Get(srv.URL)
	if err == nil {
		defer func() { _ = resp.Body.Close() }()
		_, err = io.ReadAll(resp.Body)
	}
	require.Error(t, err)
}
