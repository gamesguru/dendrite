// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	log "github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/clientapi/auth"
	fsAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/mediaapi/storage"
	"codefloe.com/pat-s/zendrite/mediaapi/storage/filestore"
	"codefloe.com/pat-s/zendrite/mediaapi/thumbnailer"
	"codefloe.com/pat-s/zendrite/mediaapi/types"
	rsAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/process"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

const (
	mediaIDCharacters = "A-Za-z0-9_=-"

	// The number of room peers a failed origin fetch may consult is capped by
	// mediaFallbackMaxCandidates.
	mediaFallbackMaxCandidates = 5
	// The shared time allowed to receive response headers across all peers.
	mediaFallbackTimeout = 10 * time.Second
	// The time allowed to find which rooms reference the media.
	mediaFallbackLookupTimeout = 20 * time.Second
	// The time allowed to find the joined servers in the referencing rooms.
	mediaFallbackHostLookupTimeout = 5 * time.Second
)

// The time a fallback peer body may stall without delivering any bytes. A
// transfer that keeps making progress may run longer than the header budget.
var mediaFallbackBodyIdleTimeout = 30 * time.Second

var errFallbackBodyIdle = errors.New("fallback media body idle timeout")

// fallbackIdleReader only counts time waiting for the peer, excluding downstream writes.
type fallbackIdleReader struct {
	reader  io.Reader
	timeout time.Duration
	cancel  context.CancelCauseFunc

	mu         sync.Mutex
	generation uint64
	active     bool
}

func (r *fallbackIdleReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.generation++
	gen := r.generation
	r.active = true
	timer := time.AfterFunc(r.timeout, func() {
		r.mu.Lock()
		if !r.active || r.generation != gen {
			r.mu.Unlock()
			return
		}
		r.active = false
		r.cancel(errFallbackBodyIdle)
		r.mu.Unlock()
	})
	r.mu.Unlock()

	n, err := r.reader.Read(p)

	r.mu.Lock()
	if r.generation == gen {
		r.active = false
	}
	r.mu.Unlock()
	timer.Stop()
	return n, err
}

// Note: unfortunately regex.MustCompile() cannot be assigned to a const.
var mediaIDRegex = regexp.MustCompile("^[" + mediaIDCharacters + "]+$")

// Regular expressions to help us cope with Content-Disposition parsing.
var (
	rfc2183 = regexp.MustCompile(`filename\=utf-8\"(.*)\"`)
	rfc6266 = regexp.MustCompile(`filename\*\=utf-8\'\'(.*)`)
)

// downloadRequest metadata included in or derivable from a download or thumbnail request
// https://matrix.org/docs/spec/client_server/r0.2.0.html#get-matrix-media-r0-download-servername-mediaid
// http://matrix.org/docs/spec/client_server/r0.2.0.html#get-matrix-media-r0-thumbnail-servername-mediaid
type downloadRequest struct {
	MediaMetadata      *types.MediaMetadata
	IsThumbnailRequest bool
	ThumbnailSize      types.ThumbnailSize
	// Animated is the animated parameter of a thumbnail request (MSC2705).
	Animated          bool
	Logger            *log.Entry
	DownloadFilename  string
	multipartResponse bool // whether we need to return a multipart/mixed response (for requests coming in over federation)
	responseStarted   bool
	fedClient         fclient.FederationClient
	origin            spec.ServerName
	// pendingTimeout is how long to wait for media created with POST /create
	// to be uploaded (timeout_ms).
	pendingTimeout time.Duration
	pendingUploads *PendingUploads
}

// Taken from: https://github.com/matrix-org/synapse/blob/c3627d0f99ed5a23479305dc2bd0e71ca25ce2b1/synapse/media/_base.py#L53C1-L84
// A list of all content types that are "safe" to be rendered inline in a browser.
var allowInlineTypes = map[types.ContentType]struct{}{
	"text/css":            {},
	"text/plain":          {},
	"text/csv":            {},
	"application/json":    {},
	"application/ld+json": {},
	// We allow some media files deemed as safe, which comes from the matrix-react-sdk.
	// https://github.com/matrix-org/matrix-react-sdk/blob/a70fcfd0bcf7f8c85986da18001ea11597989a7c/src/utils/blobs.ts#L51
	// SVGs are *intentionally* omitted.
	"image/jpeg":      {},
	"image/gif":       {},
	"image/png":       {},
	"image/apng":      {},
	"image/webp":      {},
	"image/avif":      {},
	"video/mp4":       {},
	"video/webm":      {},
	"video/ogg":       {},
	"video/quicktime": {},
	"audio/mp4":       {},
	"audio/webm":      {},
	"audio/aac":       {},
	"audio/mpeg":      {},
	"audio/ogg":       {},
	"audio/wave":      {},
	"audio/wav":       {},
	"audio/x-wav":     {},
	"audio/x-pn-wav":  {},
	"audio/flac":      {},
	"audio/x-flac":    {},
}

// defaultContentType is the type of media that was stored without one, as
// uploads before spec v1.12 and non-compliant remote servers did (MSC2701).
const defaultContentType types.ContentType = "application/octet-stream"

// DownloadClients keeps origin fetches bounded while peer transfers use the
// incoming request's lifetime after the peer has returned its headers.
type DownloadClients struct {
	Origin *fclient.Client
	Peer   *fclient.Client
}

// Download implements GET /download and GET /thumbnail
// Files from this server (i.e. origin == cfg.ServerName) are served directly
// Files from remote servers (i.e. origin != cfg.ServerName) are cached locally.
// If they are present in the cache, they are served directly.
// If they are not present in the cache, they are obtained from the remote server and
// simultaneously served back to the client and written into the cache.
func Download(
	w http.ResponseWriter,
	req *http.Request,
	origin spec.ServerName,
	mediaID types.MediaID,
	cfg *config.MediaAPI,
	db storage.Database,
	fileStore filestore.FileStore,
	clients DownloadClients,
	fedClient fclient.FederationClient,
	activeRemoteRequests *types.ActiveRemoteRequests,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	pendingUploads *PendingUploads,
	isThumbnailRequest bool,
	customFilename string,
	federationRequest bool,
	roomserverAPI rsAPI.ClientRoomserverAPI,
	federationAPI fsAPI.FederationInternalAPI,
	userAPI userapi.MediaUserAPI,
) {
	// This happens if we call Download for a federation request
	if federationRequest && origin == "" {
		origin = cfg.Matrix.ServerName
	}
	dReq := &downloadRequest{
		MediaMetadata: &types.MediaMetadata{
			MediaID: mediaID,
			Origin:  origin,
		},
		IsThumbnailRequest: isThumbnailRequest,
		Logger: util.GetLogger(req.Context()).WithFields(log.Fields{
			"Origin":  origin,
			"MediaID": mediaID,
		}),
		DownloadFilename:  customFilename,
		multipartResponse: federationRequest,
		origin:            cfg.Matrix.ServerName,
		fedClient:         fedClient,
		pendingTimeout:    pendingTimeout(req, cfg),
		pendingUploads:    pendingUploads,
	}

	if dReq.IsThumbnailRequest {
		width, err := strconv.Atoi(req.FormValue("width"))
		if err != nil {
			width = -1
		}
		height, err := strconv.Atoi(req.FormValue("height"))
		if err != nil {
			height = -1
		}
		dReq.ThumbnailSize = types.ThumbnailSize{
			Width:        width,
			Height:       height,
			ResizeMethod: strings.ToLower(req.FormValue("method")),
		}
		dReq.Animated = req.FormValue("animated") == "true"
		dReq.Logger.WithFields(log.Fields{
			"RequestedWidth":        dReq.ThumbnailSize.Width,
			"RequestedHeight":       dReq.ThumbnailSize.Height,
			"RequestedResizeMethod": dReq.ThumbnailSize.ResizeMethod,
		})
	}

	// request validation
	if resErr := dReq.Validate(); resErr != nil {
		dReq.jsonErrorResponse(w, *resErr)
		return
	}

	allowRemote := !strings.EqualFold(req.URL.Query().Get("allow_remote"), "false")
	metadata, err := dReq.doDownload(
		req.Context(), w, cfg, db, fileStore,
		clients.Origin, activeRemoteRequests, activeThumbnailGeneration, allowRemote,
	)
	if err != nil {
		if dReq.responseStarted {
			// A failed copy may already have committed headers and media bytes.
			// The response is already committed, so do not attempt a fallback
			// or append a JSON error to the partial body.
			dReq.Logger.WithError(err).Warn("Media response interrupted")
			if dReq.multipartResponse {
				// Multipart responses have no Content-Length, so returning would
				// end a truncated one like a complete one: abort the connection.
				panic(http.ErrAbortHandler)
			}
			return
		}
		if errors.Is(err, errNotYetUploaded) {
			// The content may still arrive, so this must not be cached.
			w.Header().Set("Cache-Control", "no-store")
			dReq.jsonErrorResponse(w, util.JSONResponse{
				Code: http.StatusGatewayTimeout,
				JSON: spec.MatrixError{ErrCode: "M_NOT_YET_UPLOADED", Err: "Content has not yet been uploaded"},
			})
			return
		}
		if errors.Is(err, errThumbnailBusy) {
			dReq.jsonErrorResponse(w, httputil.LimitExceededResponse("Too many thumbnails are being generated", time.Second))
			return
		}
		if dReq.tryRoomMediaFallback(req, w, cfg, clients.Peer, roomserverAPI, federationAPI, userAPI) {
			return
		}
		// Whether the fallback can help depends on who asks, so this failure must
		// not be cached for others.
		w.Header().Set("Cache-Control", "no-store")
		// If the file is not found, don't send the details to the client, be more generic.
		if errors.Is(err, filestore.ErrNotFound) {
			dReq.Logger.WithError(err).Error("failed to open file")
			dReq.jsonErrorResponse(w, util.JSONResponse{
				Code: http.StatusNotFound,
				JSON: spec.NotFound("File not found"),
			})
			return
		}
		dReq.jsonErrorResponse(w, util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound("Failed to download: " + err.Error()),
		})
		return
	}

	if metadata == nil {
		dReq.jsonErrorResponse(w, util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound("File not found"),
		})
		return
	}
}

// mediaContentSecurityPolicy is sent with every media response so that
// uploaded content cannot run script on the homeserver origin.
const mediaContentSecurityPolicy = "default-src 'none';" +
	" script-src 'none';" +
	" plugin-types application/pdf;" +
	" style-src 'unsafe-inline';" +
	" object-src 'self';"

// tryRoomMediaFallback tries to serve a failed remote download from a server
// which was in a room where the requesting user can see the exact mxc URI.
// It returns true when the response has been written.
func (r *downloadRequest) tryRoomMediaFallback(
	req *http.Request,
	w http.ResponseWriter,
	cfg *config.MediaAPI,
	client *fclient.Client,
	roomserverAPI rsAPI.ClientRoomserverAPI,
	federationAPI fsAPI.FederationInternalAPI,
	userAPI userapi.MediaUserAPI,
) bool {
	if r.IsThumbnailRequest || roomserverAPI == nil || federationAPI == nil || userAPI == nil || client == nil {
		return false
	}
	if r.origin == r.MediaMetadata.Origin {
		return false
	}
	if strings.EqualFold(req.URL.Query().Get("allow_remote"), "false") {
		return false
	}

	// Fallback is only authorized for a user who can see a room containing
	// the reference; an unauthenticated request has no such user. The legacy
	// route doesn't check for locked accounts, which have no access to rooms.
	device, jsonErr := auth.VerifyUserFromRequest(req, userAPI)
	if jsonErr != nil || device == nil || device.Locked {
		return false
	}

	// Finding the referencing rooms scans local history and can be slow on a
	// busy server, so it gets its own budget. The peer deadline below starts
	// only once there are candidates to ask.
	lookupCtx, cancelLookup := context.WithTimeout(req.Context(), mediaFallbackLookupTimeout)
	mediaURI := fmt.Sprintf("mxc://%s/%s", r.MediaMetadata.Origin, r.MediaMetadata.MediaID)
	var references rsAPI.QueryMediaReferencesResponse
	err := roomserverAPI.QueryMediaReferences(lookupCtx, &rsAPI.QueryMediaReferencesRequest{
		MediaURI: mediaURI,
		UserID:   device.UserID,
	}, &references)
	cancelLookup()
	if err != nil {
		r.Logger.WithError(err).Warn("Failed to query rooms referencing media")
		return false
	}

	// The reference scan can return partial results when its budget expires.
	// Allow those rooms' joined hosts to be looked up under a fresh deadline.
	hostCtx, cancelHosts := context.WithTimeout(req.Context(), mediaFallbackHostLookupTimeout)
	candidates := make([]spec.ServerName, 0, mediaFallbackMaxCandidates)
	seen := make(map[spec.ServerName]struct{})
	for _, roomID := range references.RoomIDs {
		if hostCtx.Err() != nil {
			break
		}
		var joined fsAPI.QueryJoinedHostServerNamesInRoomResponse
		if err := federationAPI.QueryJoinedHostServerNamesInRoom(hostCtx, &fsAPI.QueryJoinedHostServerNamesInRoomRequest{
			RoomID: roomID,
		}, &joined); err != nil {
			continue
		}
		for _, candidate := range joined.ServerNames {
			if candidate == r.origin || candidate == r.MediaMetadata.Origin {
				continue
			}
			if _, ok := seen[candidate]; ok {
				continue
			}
			seen[candidate] = struct{}{}
			candidates = append(candidates, candidate)
			if len(candidates) >= mediaFallbackMaxCandidates {
				break
			}
		}
		if len(candidates) >= mediaFallbackMaxCandidates {
			break
		}
	}
	cancelHosts()

	// The deadline bounds finding a peer that answers, not the transfer.
	ctx, cancel := context.WithTimeout(req.Context(), mediaFallbackTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for i, candidate := range candidates {
		if ctx.Err() != nil {
			break
		}
		downloadURL := fmt.Sprintf(
			"matrix://%s/_matrix/media/v3/download/%s/%s?allow_remote=false",
			candidate,
			url.PathEscape(string(r.MediaMetadata.Origin)),
			url.PathEscape(string(r.MediaMetadata.MediaID)),
		)
		// The fallback deadline bounds finding a peer that answers, not the
		// transfer: once headers arrive the body streams under the request's
		// own context, so a slow but healthy copy is not truncated.
		peerCtx, peerCancelCause := context.WithCancelCause(req.Context())
		peerCancel := func() { peerCancelCause(nil) }
		// Give each remaining peer a share of the remaining header budget.
		// A peer that fails quickly leaves more time for the next attempt.
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(candidates)-i))
		stopAttempt := context.AfterFunc(attemptCtx, peerCancel)
		stopDeadline := func() bool {
			stopped := stopAttempt()
			cancelAttempt()
			return stopped
		}
		peerReq, err := http.NewRequestWithContext(peerCtx, http.MethodGet, downloadURL, nil)
		if err != nil {
			stopDeadline()
			peerCancel()
			continue
		}
		resp, err := client.DoHTTPRequest(peerCtx, peerReq)
		if err != nil || resp == nil {
			if resp != nil {
				_ = resp.Body.Close()
			}
			stopDeadline()
			peerCancel()
			continue
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			stopDeadline()
			peerCancel()
			continue
		}
		maxSize := int64(0)
		if cfg != nil {
			maxSize = int64(cfg.MaxFileSizeBytes)
			if maxSize > 0 && maxSize+1 <= 0 {
				// Leave room for the extra byte used to detect an overrun.
				maxSize = int64(config.DefaultMaxFileSizeBytes)
			}
		}
		if maxSize > 0 && resp.ContentLength > maxSize {
			r.Logger.Warnf("Fallback media from %s is %d bytes, over the %d byte limit", candidate, resp.ContentLength, maxSize)
			_ = resp.Body.Close()
			stopDeadline()
			peerCancel()
			continue
		}
		if !stopDeadline() {
			// The peer deadline expired as the headers arrived, so the
			// body is already canceled. Don't start a truncated response.
			_ = resp.Body.Close()
			peerCancel()
			continue
		}

		r.writeFallbackHeaders(w, resp)
		w.WriteHeader(http.StatusOK)
		var body io.Reader = resp.Body
		if maxSize > 0 {
			// Read one byte past the limit so an overrun is detectable.
			body = io.LimitReader(resp.Body, maxSize+1)
		}
		idleTimeout := mediaFallbackBodyIdleTimeout
		body = &fallbackIdleReader{reader: body, timeout: idleTimeout, cancel: peerCancelCause}
		n, err := io.Copy(w, body)
		_ = resp.Body.Close()
		peerCancel()
		if err != nil {
			if errors.Is(context.Cause(peerCtx), errFallbackBodyIdle) {
				r.Logger.WithError(err).WithField("idle_timeout", idleTimeout).
					Warn("Fallback media body stalled")
			} else {
				r.Logger.WithError(err).Warn("Failed to copy fallback media to client")
			}
			// Headers are already sent, so a mid-transfer failure must not
			// look like a complete 200 response: abort the connection.
			panic(http.ErrAbortHandler)
		}
		if maxSize > 0 && n > maxSize {
			// Headers are already sent; abort the connection so the client
			// sees a failed transfer instead of an oversized "success".
			r.Logger.Warnf("Fallback media from %s exceeded the %d byte limit", candidate, maxSize)
			panic(http.ErrAbortHandler)
		}
		return true
	}
	return false
}

// writeFallbackHeaders sets the response headers for media relayed from a
// room peer. The peer is not trusted to choose how a browser treats the
// bytes, so this applies the same policy as media served from our own store:
// a default content type, a disposition derived from that type, the caller's
// requested filename, and the restrictive Content-Security-Policy. The
// response is private because it was authorized by the requester's room
// membership and must not be reused by a shared cache for other users.
func (r *downloadRequest) writeFallbackHeaders(w http.ResponseWriter, resp *http.Response) {
	contentType := defaultContentType
	if parsed, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err == nil {
		contentType = types.ContentType(parsed)
	}
	metadata := &types.MediaMetadata{ContentType: contentType}
	if _, params, err := mime.ParseMediaType(resp.Header.Get("Content-Disposition")); err == nil {
		metadata.UploadName = types.Filename(params["filename"])
	}
	w.Header().Set("Content-Type", string(responseContentType(metadata)))
	if err := r.addDownloadFilenameToHeaders(w, metadata); err != nil {
		w.Header().Set("Content-Disposition", contentDispositionFor(metadata.ContentType))
	}
	w.Header().Set("Content-Security-Policy", mediaContentSecurityPolicy)
	w.Header().Set("Cache-Control", "private, no-store")
}

func (r *downloadRequest) jsonErrorResponse(w http.ResponseWriter, res util.JSONResponse) {
	// Marshal JSON response into raw bytes to send as the HTTP body
	resBytes, err := json.Marshal(res.JSON)
	if err != nil {
		r.Logger.WithError(err).Error("Failed to marshal JSONResponse")
		// this should never fail to be marshaled so drop err to the floor
		res = util.MessageResponse(http.StatusNotFound, "Download request failed: "+err.Error())
		resBytes, err = json.Marshal(res.JSON)
		if err != nil {
			r.Logger.WithError(err).Error("Failed to marshal fallback JSONResponse")
			return
		}
	}

	for name, value := range res.Headers {
		w.Header().Set(name, value)
	}
	// Set status code and write the body
	w.WriteHeader(res.Code)
	r.Logger.WithField("code", res.Code).Tracef("Responding (%d bytes)", len(resBytes))

	// we don't really care that much if we fail to write the error response
	w.Write(resBytes) //nolint:errcheck
}

// Validate validates the downloadRequest fields.
func (r *downloadRequest) Validate() *util.JSONResponse {
	if !mediaIDRegex.MatchString(string(r.MediaMetadata.MediaID)) {
		return &util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound(fmt.Sprintf("mediaId must be a non-empty string using only characters in %v", mediaIDCharacters)),
		}
	}
	// Note: the origin will be validated either by comparison to the configured server name of this homeserver
	// or by a DNS SRV record lookup when creating a request for remote files
	if r.MediaMetadata.Origin == "" {
		return &util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound("serverName must be a non-empty string"),
		}
	}

	if r.IsThumbnailRequest {
		if r.ThumbnailSize.Width <= 0 || r.ThumbnailSize.Height <= 0 {
			return &util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("width and height must be greater than 0"),
			}
		}
		// Default method to scale if not set
		if r.ThumbnailSize.ResizeMethod == "" {
			r.ThumbnailSize.ResizeMethod = types.Scale
		}
		if r.ThumbnailSize.ResizeMethod != types.Crop && r.ThumbnailSize.ResizeMethod != types.Scale {
			return &util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("method must be one of crop or scale"),
			}
		}
	}
	return nil
}

func (r *downloadRequest) doDownload(
	ctx context.Context,
	w http.ResponseWriter,
	cfg *config.MediaAPI,
	db storage.Database,
	fileStore filestore.FileStore,
	client *fclient.Client,
	activeRemoteRequests *types.ActiveRemoteRequests,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	allowRemote bool,
) (*types.MediaMetadata, error) {
	// check if we have a record of the media in our database
	mediaMetadata, err := db.GetMediaMetadata(
		ctx, r.MediaMetadata.MediaID, r.MediaMetadata.Origin,
	)
	if err != nil {
		return nil, fmt.Errorf("db.GetMediaMetadata: %w", err)
	}
	if mediaMetadata != nil && mediaMetadata.IsPending() {
		// The media ID was created with POST /create but its content hasn't
		// been uploaded yet, so wait for it up to timeout_ms.
		mediaMetadata, err = r.waitForPendingUpload(ctx, db, mediaMetadata)
		if err != nil {
			return nil, err
		}
		if mediaMetadata == nil {
			// The media ID expired, so treat it as unknown.
			return nil, nil
		}
	}
	if mediaMetadata == nil {
		if r.MediaMetadata.Origin == cfg.Matrix.ServerName || !allowRemote {
			// Unknown locally, or a cache-only request: never fetch the origin.
			return nil, nil
		}
		// If we do not have a record and the origin is remote, we need to fetch it and respond with that file
		resErr := r.getRemoteFile(
			ctx, client, cfg, db, fileStore, activeRemoteRequests, activeThumbnailGeneration,
		)
		if resErr != nil {
			return nil, resErr
		}
	} else {
		// If we have a record, we can respond from the file store
		r.MediaMetadata = mediaMetadata
	}
	metadata, err := r.respondFromStore(
		ctx, w, fileStore, activeThumbnailGeneration,
		cfg.MaxThumbnailGenerators, db,
		cfg.DynamicThumbnails, cfg.ThumbnailSizes,
	)
	// If the file is missing but we have DB metadata for a remote origin,
	// delete the stale DB record and re-fetch from the remote server.
	// This handles the case where the media storage was wiped but the database
	// still has stale records.
	if !r.responseStarted && errors.Is(err, filestore.ErrNotFound) && r.MediaMetadata.Origin != cfg.Matrix.ServerName {
		if !allowRemote {
			return nil, err
		}
		r.Logger.WithError(err).Warn("Media file missing for remote media, re-fetching from remote server")
		if delErr := db.DeleteMediaMetadata(ctx, r.MediaMetadata.MediaID, r.MediaMetadata.Origin); delErr != nil {
			r.Logger.WithError(delErr).Error("Failed to delete stale media metadata")
			return nil, delErr
		}
		if resErr := r.getRemoteFile(
			ctx, client, cfg, db, fileStore, activeRemoteRequests, activeThumbnailGeneration,
		); resErr != nil {
			return nil, resErr
		}
		return r.respondFromStore(
			ctx, w, fileStore, activeThumbnailGeneration,
			cfg.MaxThumbnailGenerators, db,
			cfg.DynamicThumbnails, cfg.ThumbnailSizes,
		)
	}
	return metadata, err
}

// respondFromStore reads a file from the file store and writes it to the http.ResponseWriter.
func (r *downloadRequest) respondFromStore(
	ctx context.Context,
	w http.ResponseWriter,
	fileStore filestore.FileStore,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	maxThumbnailGenerators int,
	db storage.Database,
	dynamicThumbnails bool,
	thumbnailSizes []config.ThumbnailSize,
) (*types.MediaMetadata, error) {
	fileSize, exists, err := fileStore.Stat(ctx, r.MediaMetadata.Base64Hash)
	if err != nil {
		return nil, fmt.Errorf("fileStore.Stat: %w", err)
	}
	if !exists {
		return nil, filestore.ErrNotFound
	}

	if r.MediaMetadata.FileSizeBytes > 0 && fileSize != r.MediaMetadata.FileSizeBytes {
		r.Logger.WithFields(log.Fields{
			"fileSizeDatabase": r.MediaMetadata.FileSizeBytes,
			"fileSizeStore":    fileSize,
		}).Warn("File size in database and in store differ.")
		return nil, errors.New("file size in database and in store differ")
	}

	var responseFile io.ReadCloser
	var responseMetadata *types.MediaMetadata
	if r.IsThumbnailRequest {
		var thumbFile io.ReadCloser
		var thumbMetadata *types.ThumbnailMetadata
		// An animated image that fits the requested size answers a request
		// for an animated thumbnail itself (MSC2705).
		servesOriginal, resErr := r.animatedOriginalFits(ctx, fileStore)
		if resErr != nil {
			return nil, resErr
		}
		if !servesOriginal {
			thumbFile, thumbMetadata, resErr = r.getThumbnailFile(
				ctx, r.MediaMetadata.Base64Hash, activeThumbnailGeneration, maxThumbnailGenerators,
				db, dynamicThumbnails, thumbnailSizes, fileStore,
			)
			if resErr != nil {
				return nil, resErr
			}
		}
		if thumbFile == nil && !servesOriginal && !r.Animated {
			// An animated original must not answer a thumbnail request that
			// did not ask for animation, so serve a still rendition (MSC2705).
			thumbFile, thumbMetadata, resErr = r.getStaticThumbnailFile(
				ctx, activeThumbnailGeneration, maxThumbnailGenerators, db, fileStore,
			)
			if resErr != nil {
				return nil, resErr
			}
		}
		if thumbFile == nil {
			r.Logger.WithFields(log.Fields{
				"UploadName":    r.MediaMetadata.UploadName,
				"Base64Hash":    r.MediaMetadata.Base64Hash,
				"FileSizeBytes": r.MediaMetadata.FileSizeBytes,
				"ContentType":   r.MediaMetadata.ContentType,
			}).Trace("No good thumbnail found. Responding with original file.")
			responseFile, _, err = fileStore.Open(ctx, r.MediaMetadata.Base64Hash)
			if err != nil {
				return nil, fmt.Errorf("fileStore.Open: %w", err)
			}
			responseMetadata = r.MediaMetadata
		} else {
			r.Logger.Trace("Responding with thumbnail")
			responseFile = thumbFile
			responseMetadata = thumbMetadata.MediaMetadata
		}
		w.Header().Set("Content-Disposition", thumbnailDisposition(responseContentType(responseMetadata)))
	} else {
		r.Logger.WithFields(log.Fields{
			"UploadName":    r.MediaMetadata.UploadName,
			"Base64Hash":    r.MediaMetadata.Base64Hash,
			"FileSizeBytes": r.MediaMetadata.FileSizeBytes,
			"ContentType":   r.MediaMetadata.ContentType,
		}).Trace("Responding with file")
		responseFile, _, err = fileStore.Open(ctx, r.MediaMetadata.Base64Hash)
		if err != nil {
			return nil, fmt.Errorf("fileStore.Open: %w", err)
		}
		responseMetadata = r.MediaMetadata
		if err = r.addDownloadFilenameToHeaders(w, responseMetadata); err != nil {
			responseFile.Close()
			return nil, err
		}
	}
	defer responseFile.Close()

	// Read the start of the file before describing it in the headers, so that an
	// unreadable file can still be answered with a fallback or a JSON error.
	body := bufio.NewReader(responseFile)
	if _, err = body.Peek(1); err != nil && (!errors.Is(err, io.EOF) || responseMetadata.FileSizeBytes != 0) {
		w.Header().Del("Content-Disposition")
		return nil, fmt.Errorf("read media file: %w", err)
	}

	contentType := responseContentType(responseMetadata)
	w.Header().Set("Content-Type", string(contentType))
	w.Header().Set("Content-Length", strconv.FormatInt(int64(responseMetadata.FileSizeBytes), 10))
	contentSecurityPolicy := mediaContentSecurityPolicy
	r.responseStarted = true

	if !r.multipartResponse {
		w.Header().Set("Content-Security-Policy", contentSecurityPolicy)
		if _, err = io.Copy(w, body); err != nil {
			return nil, fmt.Errorf("io.Copy: %w", err)
		}
	} else {
		var written int64
		written, err = multipartResponse(w, string(contentType), body)
		if err != nil {
			return nil, err
		}
		responseMetadata.FileSizeBytes = types.FileSizeBytes(written)
	}
	return responseMetadata, nil
}

func multipartResponse(w http.ResponseWriter, contentType string, responseFile io.Reader) (int64, error) {
	mw := multipart.NewWriter(w)
	// Update the header to be multipart/mixed; boundary=$randomBoundary
	w.Header().Set("Content-Type", "multipart/mixed; boundary="+mw.Boundary())
	w.Header().Del("Content-Length") // let Go handle the content length

	// JSON object part
	jsonWriter, err := mw.CreatePart(textproto.MIMEHeader{
		"Content-Type": {"application/json"},
	})
	if err != nil {
		return 0, fmt.Errorf("failed to create json writer: %w", err)
	}
	if _, err = jsonWriter.Write([]byte("{}")); err != nil {
		return 0, fmt.Errorf("failed to write to json writer: %w", err)
	}

	// media part
	mediaWriter, err := mw.CreatePart(textproto.MIMEHeader{
		"Content-Type": {contentType},
	})
	if err != nil {
		return 0, fmt.Errorf("failed to create media writer: %w", err)
	}
	written, err := io.Copy(mediaWriter, responseFile)
	if err != nil {
		// Do not close the multipart writer: that would add a valid ending
		// boundary to a response whose media part was truncated.
		return written, err
	}
	if err = mw.Close(); err != nil {
		return written, fmt.Errorf("failed to close multipart writer: %w", err)
	}
	return written, nil
}

func (r *downloadRequest) addDownloadFilenameToHeaders(
	w http.ResponseWriter,
	responseMetadata *types.MediaMetadata,
) error {
	// If the requestor supplied a filename to name the download then
	// use that, otherwise use the filename from the response metadata.
	filename := string(responseMetadata.UploadName)
	if r.DownloadFilename != "" {
		filename = r.DownloadFilename
	}

	if len(filename) == 0 {
		w.Header().Set("Content-Disposition", contentDispositionFor(""))
		return nil
	}

	unescaped, err := url.PathUnescape(filename)
	if err != nil {
		return fmt.Errorf("url.PathUnescape: %w", err)
	}

	isASCII := true // Is the string ASCII or UTF-8?
	quote := ``     // Encloses the string (ASCII only)
	for i := 0; i < len(unescaped); i++ {
		if unescaped[i] > unicode.MaxASCII {
			isASCII = false
		}
		if unescaped[i] == 0x20 || unescaped[i] == 0x3B {
			// If the filename contains a space or a semicolon, which
			// are special characters in Content-Disposition
			quote = `"`
		}
	}

	// We don't necessarily want a full escape as the Content-Disposition
	// can take many of the characters that PathEscape would otherwise and
	// browser support for encoding is a bit wild, so we'll escape only
	// the characters that we know will mess up the parsing of the
	// Content-Disposition header elements themselves
	unescaped = strings.ReplaceAll(unescaped, `\`, `\\"`)
	unescaped = strings.ReplaceAll(unescaped, `"`, `\"`)

	disposition := contentDispositionFor(responseMetadata.ContentType)
	if isASCII {
		// For ASCII filenames, we should only quote the filename if
		// it needs to be done, e.g. it contains a space or a character
		// that would otherwise be parsed as a control character in the
		// Content-Disposition header
		w.Header().Set("Content-Disposition", fmt.Sprintf(
			`%s; filename=%s%s%s`,
			disposition, quote, unescaped, quote,
		))
	} else {
		// For UTF-8 filenames, we quote always, as that's the standard
		w.Header().Set("Content-Disposition", fmt.Sprintf(
			`%s; filename*=utf-8''%s`,
			disposition, url.QueryEscape(unescaped),
		))
	}

	return nil
}

// Note: Thumbnail generation may be ongoing asynchronously.
// If no thumbnail was found then returns nil, nil, nil.
func (r *downloadRequest) getThumbnailFile(
	ctx context.Context,
	mediaHash types.Base64Hash,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	maxThumbnailGenerators int,
	db storage.Database,
	dynamicThumbnails bool,
	thumbnailSizes []config.ThumbnailSize,
	fileStore filestore.FileStore,
) (io.ReadCloser, *types.ThumbnailMetadata, error) {
	var thumbnail *types.ThumbnailMetadata
	var err error

	if dynamicThumbnails {
		thumbnail, err = r.generateThumbnail(
			ctx, mediaHash, r.ThumbnailSize, activeThumbnailGeneration,
			maxThumbnailGenerators, db, fileStore,
		)
		if err != nil {
			return nil, nil, err
		}
	}
	// If dynamicThumbnails is true but there are too many thumbnails being actively generated, we can fall back
	// to trying to use a pre-generated thumbnail
	if thumbnail == nil {
		var thumbnails []*types.ThumbnailMetadata
		thumbnails, err = db.GetThumbnails(
			ctx, r.MediaMetadata.MediaID, r.MediaMetadata.Origin,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("db.GetThumbnails: %w", err)
		}

		// If we get a thumbnailSize, a pre-generated thumbnail would be best but it is not yet generated.
		// If we get a thumbnail, we're done.
		var thumbnailSize *types.ThumbnailSize
		thumbnail, thumbnailSize = thumbnailer.SelectThumbnail(r.ThumbnailSize, thumbnails, thumbnailSizes)
		// If dynamicThumbnails is true and we are not over-loaded then we would have generated what was requested above.
		// So we don't try to generate a pre-generated thumbnail here.
		if thumbnailSize != nil && !dynamicThumbnails {
			r.Logger.WithFields(log.Fields{
				"Width":        thumbnailSize.Width,
				"Height":       thumbnailSize.Height,
				"ResizeMethod": thumbnailSize.ResizeMethod,
			}).Debug("Pre-generating thumbnail for immediate response.")
			thumbnail, err = r.generateThumbnail(
				ctx, mediaHash, *thumbnailSize, activeThumbnailGeneration,
				maxThumbnailGenerators, db, fileStore,
			)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	if thumbnail == nil {
		return nil, nil, nil
	}
	r.Logger = r.Logger.WithFields(log.Fields{
		"Width":         thumbnail.ThumbnailSize.Width,
		"Height":        thumbnail.ThumbnailSize.Height,
		"ResizeMethod":  thumbnail.ThumbnailSize.ResizeMethod,
		"FileSizeBytes": thumbnail.MediaMetadata.FileSizeBytes,
		"ContentType":   thumbnail.MediaMetadata.ContentType,
	})
	thumbFile, thumbSize, err := fileStore.OpenThumbnail(ctx, mediaHash, thumbnail.ThumbnailSize)
	if err != nil {
		// If the thumbnail file is missing (e.g. media storage was wiped),
		// try to regenerate it from the base file.
		if errors.Is(err, filestore.ErrNotFound) {
			r.Logger.WithError(err).Warn("Thumbnail file missing in store, attempting to regenerate")
			regenerated, genErr := r.generateThumbnail(
				ctx, mediaHash, thumbnail.ThumbnailSize, activeThumbnailGeneration,
				maxThumbnailGenerators, db, fileStore,
			)
			if genErr != nil {
				return nil, nil, fmt.Errorf("failed to regenerate thumbnail: %w", genErr)
			}
			if regenerated == nil {
				// Could not regenerate (e.g. too busy), fall back to original file
				return nil, nil, nil
			}
			thumbnail = regenerated
			thumbFile, thumbSize, err = fileStore.OpenThumbnail(ctx, mediaHash, thumbnail.ThumbnailSize)
			if err != nil {
				return nil, nil, fmt.Errorf("fileStore.OpenThumbnail after regeneration: %w", err)
			}
		} else {
			return nil, nil, fmt.Errorf("fileStore.OpenThumbnail: %w", err)
		}
	}
	if thumbSize != thumbnail.MediaMetadata.FileSizeBytes {
		thumbFile.Close()
		return nil, nil, errors.New("thumbnail file sizes in store and in database differ")
	}
	return thumbFile, thumbnail, nil
}

// animatedOriginalFits reports whether the request asks for an animated
// thumbnail of an animated image no larger than the requested size.
func (r *downloadRequest) animatedOriginalFits(ctx context.Context, fileStore filestore.FileStore) (bool, error) {
	if !r.Animated {
		return false, nil
	}
	animated, width, height, err := r.animatedOriginal(ctx, fileStore)
	if err != nil {
		return false, err
	}
	return animated && width <= r.ThumbnailSize.Width && height <= r.ThumbnailSize.Height, nil
}

// animatedOriginal reports whether the original file is an animated image,
// and its size if so.
func (r *downloadRequest) animatedOriginal(ctx context.Context, fileStore filestore.FileStore) (animated bool, width, height int, err error) {
	if !thumbnailer.MayAnimate(string(r.MediaMetadata.ContentType)) {
		return false, 0, 0, nil
	}
	file, _, err := fileStore.Open(ctx, r.MediaMetadata.Base64Hash)
	if err != nil {
		return false, 0, 0, fmt.Errorf("fileStore.Open: %w", err)
	}
	defer file.Close()
	animated, width, height = thumbnailer.AnimatedImage(file)
	return animated, width, height, nil
}

// errThumbnailBusy reports that a still thumbnail of an animated image could
// not be generated because too many thumbnails are being generated.
var errThumbnailBusy = errors.New("too many thumbnails are being generated")

// getStaticThumbnailFile returns a still rendition of the original file at its
// own size if the original is animated, or nil if it is not.
func (r *downloadRequest) getStaticThumbnailFile(
	ctx context.Context,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	maxThumbnailGenerators int,
	db storage.Database,
	fileStore filestore.FileStore,
) (io.ReadCloser, *types.ThumbnailMetadata, error) {
	animated, _, _, err := r.animatedOriginal(ctx, fileStore)
	if err != nil {
		return nil, nil, err
	}
	if !animated {
		return nil, nil, nil
	}
	size, busy, err := thumbnailer.GenerateStaticThumbnail(
		ctx, r.MediaMetadata.Base64Hash, r.MediaMetadata,
		activeThumbnailGeneration, maxThumbnailGenerators, fileStore, db, r.Logger,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("thumbnailer.GenerateStaticThumbnail: %w", err)
	}
	if busy {
		return nil, nil, errThumbnailBusy
	}
	thumbnail, err := db.GetThumbnail(ctx, r.MediaMetadata.MediaID, r.MediaMetadata.Origin, size.Width, size.Height, size.ResizeMethod)
	if err != nil {
		return nil, nil, fmt.Errorf("db.GetThumbnail: %w", err)
	}
	if thumbnail == nil {
		return nil, nil, errors.New("static thumbnail was not stored")
	}
	thumbFile, thumbSize, err := fileStore.OpenThumbnail(ctx, r.MediaMetadata.Base64Hash, size)
	if err != nil {
		return nil, nil, fmt.Errorf("fileStore.OpenThumbnail: %w", err)
	}
	if thumbSize != thumbnail.MediaMetadata.FileSizeBytes {
		thumbFile.Close()
		return nil, nil, errors.New("thumbnail file sizes in store and in database differ")
	}
	return thumbFile, thumbnail, nil
}

func (r *downloadRequest) generateThumbnail(
	ctx context.Context,
	mediaHash types.Base64Hash,
	thumbnailSize types.ThumbnailSize,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	maxThumbnailGenerators int,
	db storage.Database,
	fileStore filestore.FileStore,
) (*types.ThumbnailMetadata, error) {
	r.Logger.WithFields(log.Fields{
		"Width":        thumbnailSize.Width,
		"Height":       thumbnailSize.Height,
		"ResizeMethod": thumbnailSize.ResizeMethod,
	})
	busy, err := thumbnailer.GenerateThumbnail(
		ctx, mediaHash, thumbnailSize, r.MediaMetadata,
		activeThumbnailGeneration, maxThumbnailGenerators, fileStore, db, r.Logger,
	)
	if err != nil {
		return nil, fmt.Errorf("thumbnailer.GenerateThumbnail: %w", err)
	}
	if busy {
		return nil, nil
	}
	var thumbnail *types.ThumbnailMetadata
	thumbnail, err = db.GetThumbnail(
		ctx, r.MediaMetadata.MediaID, r.MediaMetadata.Origin,
		thumbnailSize.Width, thumbnailSize.Height, thumbnailSize.ResizeMethod,
	)
	if err != nil {
		return nil, fmt.Errorf("db.GetThumbnail: %w", err)
	}
	return thumbnail, nil
}

// getRemoteFile fetches the remote file and caches it
// A hash map of active remote requests to a struct containing a sync.Cond is used to only download remote files once,
// regardless of how many download requests are received.
// Note: The named errorResponse return variable is used in a deferred broadcast of the metadata and error response to waiting goroutines.
func (r *downloadRequest) getRemoteFile(
	ctx context.Context,
	client *fclient.Client,
	cfg *config.MediaAPI,
	db storage.Database,
	fileStore filestore.FileStore,
	activeRemoteRequests *types.ActiveRemoteRequests,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
) (errorResponse error) {
	// Note: getMediaMetadataFromActiveRequest uses mutexes and conditions from activeRemoteRequests
	mediaMetadata, resErr := r.getMediaMetadataFromActiveRequest(activeRemoteRequests)
	switch {
	case resErr != nil:
		return resErr
	case mediaMetadata != nil:
		// If we got metadata from an active request, we can respond from the file store
		r.MediaMetadata = mediaMetadata
	default:
		// Note: This is an active request that MUST broadcastMediaMetadata to wake up waiting goroutines!
		// Note: broadcastMediaMetadata uses mutexes and conditions from activeRemoteRequests
		defer func() {
			// Note: errorResponse is the named return variable so we wrap this in a closure to re-evaluate the arguments at defer-time
			if err := recover(); err != nil {
				r.broadcastMediaMetadata(activeRemoteRequests, errors.New("paniced"))
				panic(err)
			}
			r.broadcastMediaMetadata(activeRemoteRequests, errorResponse)
		}()

		// check if we have a record of the media in our database
		mediaMetadata, err := db.GetMediaMetadata(
			ctx, r.MediaMetadata.MediaID, r.MediaMetadata.Origin,
		)
		if err != nil {
			return fmt.Errorf("db.GetMediaMetadata: %w", err)
		}

		if mediaMetadata == nil {
			// If we do not have a record, we need to fetch the remote file first and then respond from the file store
			err := r.fetchRemoteFileAndStoreMetadata(
				ctx, client,
				cfg.MaxFileSizeBytes, db, fileStore,
				cfg.ThumbnailSizes, activeThumbnailGeneration,
				cfg.MaxThumbnailGenerators,
			)
			if err != nil {
				r.Logger.WithError(err).Errorf("r.fetchRemoteFileAndStoreMetadata: failed to fetch remote file")
				return err
			}
		} else {
			// If we have a record, we can respond from the file store
			r.MediaMetadata = mediaMetadata
		}
	}
	return nil
}

func (r *downloadRequest) getMediaMetadataFromActiveRequest(activeRemoteRequests *types.ActiveRemoteRequests) (*types.MediaMetadata, error) {
	// Check if there is an active remote request for the file
	mxcURL := "mxc://" + string(r.MediaMetadata.Origin) + "/" + string(r.MediaMetadata.MediaID)

	activeRemoteRequests.Lock()
	defer activeRemoteRequests.Unlock()

	if activeRemoteRequestResult, ok := activeRemoteRequests.MXCToResult[mxcURL]; ok {
		r.Logger.Trace("Waiting for another goroutine to fetch the remote file.")

		// NOTE: Wait unlocks and locks again internally. There is still a deferred Unlock() that will unlock this.
		activeRemoteRequestResult.Cond.Wait()
		if activeRemoteRequestResult.Error != nil {
			return nil, activeRemoteRequestResult.Error
		}

		if activeRemoteRequestResult.MediaMetadata == nil {
			return nil, nil
		}

		return activeRemoteRequestResult.MediaMetadata, nil
	}

	// No active remote request so create one
	activeRemoteRequests.MXCToResult[mxcURL] = &types.RemoteRequestResult{
		Cond: &sync.Cond{L: activeRemoteRequests},
	}

	return nil, nil
}

// broadcastMediaMetadata broadcasts the media metadata and error response to waiting goroutines
// Only the owner of the activeRemoteRequestResult for this origin and media ID should call this function.
func (r *downloadRequest) broadcastMediaMetadata(activeRemoteRequests *types.ActiveRemoteRequests, err error) {
	activeRemoteRequests.Lock()
	defer activeRemoteRequests.Unlock()
	mxcURL := "mxc://" + string(r.MediaMetadata.Origin) + "/" + string(r.MediaMetadata.MediaID)
	if activeRemoteRequestResult, ok := activeRemoteRequests.MXCToResult[mxcURL]; ok {
		r.Logger.Trace("Signaling other goroutines waiting for this goroutine to fetch the file.")
		// Note: errorReturn is a named return value error that is signaled from here to waiting goroutines
		activeRemoteRequestResult.MediaMetadata = r.MediaMetadata
		activeRemoteRequestResult.Error = err
		activeRemoteRequestResult.Cond.Broadcast()
	}
	delete(activeRemoteRequests.MXCToResult, mxcURL)
}

// fetchRemoteFileAndStoreMetadata fetches the file from the remote server and stores its metadata in the database.
func (r *downloadRequest) fetchRemoteFileAndStoreMetadata(
	ctx context.Context,
	client *fclient.Client,
	maxFileSizeBytes config.FileSizeBytes,
	db storage.Database,
	fileStore filestore.FileStore,
	thumbnailSizes []config.ThumbnailSize,
	activeThumbnailGeneration *types.ActiveThumbnailGeneration,
	maxThumbnailGenerators int,
) error {
	duplicate, err := r.fetchRemoteFile(
		ctx, client, fileStore, maxFileSizeBytes,
	)
	if err != nil {
		return err
	}

	r.Logger.WithFields(log.Fields{
		"Base64Hash":    r.MediaMetadata.Base64Hash,
		"UploadName":    r.MediaMetadata.UploadName,
		"FileSizeBytes": r.MediaMetadata.FileSizeBytes,
		"ContentType":   r.MediaMetadata.ContentType,
	}).Debug("Storing file metadata to media repository database")

	// FIXME: timeout db request
	if err := db.StoreMediaMetadata(ctx, r.MediaMetadata); err != nil {
		// If the file is a duplicate (has the same hash as an existing file) then
		// there is valid metadata in the database for that file. As such we only
		// remove the file if it is not a duplicate.
		if !duplicate {
			if delErr := fileStore.Delete(ctx, r.MediaMetadata.Base64Hash); delErr != nil {
				r.Logger.WithError(delErr).Warn("Failed to delete stored file after metadata failure")
			}
		}
		// NOTE: It should really not be possible to fail the uniqueness test here so
		// there is no need to handle that separately
		return errors.New("failed to store file metadata in DB")
	}

	process.Go(process.Lifetime(ctx), func() {
		busy, err := thumbnailer.GenerateThumbnails(
			process.Lifetime(ctx), r.MediaMetadata.Base64Hash, thumbnailSizes, r.MediaMetadata,
			activeThumbnailGeneration, maxThumbnailGenerators, fileStore, db, r.Logger,
		)
		if err != nil {
			r.Logger.WithError(err).Warn("Error generating thumbnails")
		}
		if busy {
			r.Logger.Warn("Maximum number of active thumbnail generators reached. Skipping pre-generation.")
		}
	})
	r.Logger.WithFields(log.Fields{
		"UploadName":    r.MediaMetadata.UploadName,
		"Base64Hash":    r.MediaMetadata.Base64Hash,
		"FileSizeBytes": r.MediaMetadata.FileSizeBytes,
		"ContentType":   r.MediaMetadata.ContentType,
	}).Debug("Remote file cached")

	return nil
}

func (r *downloadRequest) GetContentLengthAndReader(contentLengthHeader string, reader io.ReadCloser, maxFileSizeBytes config.FileSizeBytes) (int64, io.Reader, error) {
	var contentLength int64

	if contentLengthHeader != "" {
		// A Content-Length header is provided. Let's try to parse it.
		parsedLength, parseErr := strconv.ParseInt(contentLengthHeader, 10, 64)
		if parseErr != nil {
			r.Logger.WithError(parseErr).Warn("Failed to parse content length")
			return 0, nil, fmt.Errorf("strconv.ParseInt: %w", parseErr)
		}
		if maxFileSizeBytes > 0 && parsedLength > int64(maxFileSizeBytes) {
			return 0, nil, fmt.Errorf(
				"remote file size (%d bytes) exceeds locally configured max media size (%d bytes)",
				parsedLength, maxFileSizeBytes,
			)
		}

		// We successfully parsed the Content-Length, so we'll return a limited
		// reader that restricts us to reading only up to this size.
		reader = io.NopCloser(io.LimitReader(reader, parsedLength))
		contentLength = parsedLength
	} else {
		// Content-Length header is missing. If we have a maximum file size
		// configured then we'll just make sure that the reader is limited to
		// that size. We'll return a zero content length, but that's OK, since
		// ultimately it will get rewritten later when the temp file is written
		// to disk.
		if maxFileSizeBytes > 0 {
			reader = io.NopCloser(io.LimitReader(reader, int64(maxFileSizeBytes)))
		}
		contentLength = 0
	}

	return contentLength, reader, nil
}

// mediaMeta contains information about a multipart media response.
// TODO: extend once something is defined.
type mediaMeta struct{}

//nolint:gocyclo
func (r *downloadRequest) fetchRemoteFile(
	ctx context.Context,
	client *fclient.Client,
	fileStore filestore.FileStore,
	maxFileSizeBytes config.FileSizeBytes,
) (bool, error) {
	r.Logger.Debug("Fetching remote file")

	// Attempt to download via authenticated media endpoint
	isAuthed := true
	resp, err := r.fedClient.DownloadMedia(ctx, r.origin, r.MediaMetadata.Origin, string(r.MediaMetadata.MediaID))
	if err != nil || (resp != nil && resp.StatusCode != http.StatusOK) {
		// The remote created the media ID but hasn't received its content yet.
		// Don't treat that as missing, so a later request tries again.
		notYetUploaded := resp != nil && resp.StatusCode == http.StatusGatewayTimeout
		if resp != nil {
			resp.Body.Close()
		}
		isAuthed = false
		// try again on the unauthed endpoint
		// create request for remote file
		resp, err = client.CreateMediaDownloadRequest(ctx, r.MediaMetadata.Origin, string(r.MediaMetadata.MediaID))
		if err != nil || (resp != nil && resp.StatusCode != http.StatusOK) {
			if resp != nil {
				resp.Body.Close()
				notYetUploaded = notYetUploaded || resp.StatusCode == http.StatusGatewayTimeout
			}
			if notYetUploaded {
				return false, fmt.Errorf("file with media ID %q on %s: %w", r.MediaMetadata.MediaID, r.MediaMetadata.Origin, errNotYetUploaded)
			}
			if resp != nil && resp.StatusCode == http.StatusNotFound {
				return false, fmt.Errorf("file with media ID %q does not exist on %s", r.MediaMetadata.MediaID, r.MediaMetadata.Origin)
			}
			return false, fmt.Errorf("file with media ID %q could not be downloaded from %s: %w", r.MediaMetadata.MediaID, r.MediaMetadata.Origin, err)
		}
	}
	defer resp.Body.Close()

	// If this wasn't a multipart response, set the Content-Type now. Will be overwritten
	// by the multipart Content-Type below.
	r.MediaMetadata.ContentType = types.ContentType(resp.Header.Get("Content-Type"))

	var contentLength int64
	var reader io.Reader
	var parseErr error
	dispositionHeader := resp.Header.Get("Content-Disposition")
	if isAuthed {
		var part *mediaPart
		part, parseErr = parseMultipartResponse(ctx, r, resp, maxFileSizeBytes)
		if part != nil {
			defer part.Close()
			contentLength, reader = part.contentLength, part.reader
			if part.disposition != "" {
				dispositionHeader = part.disposition
			}
		}
	} else {
		// The reader returned here will be limited either by the Content-Length
		// and/or the configured maximum media size.
		contentLength, reader, parseErr = r.GetContentLengthAndReader(resp.Header.Get("Content-Length"), resp.Body, maxFileSizeBytes)
	}

	if parseErr != nil {
		return false, parseErr
	}

	if maxFileSizeBytes > 0 && contentLength > int64(maxFileSizeBytes) {
		// TODO: Bubble up this as a 413
		return false, fmt.Errorf("remote file is too large (%v > %v bytes)", contentLength, maxFileSizeBytes)
	}

	r.MediaMetadata.FileSizeBytes = types.FileSizeBytes(contentLength)

	if _, params, e := mime.ParseMediaType(dispositionHeader); e == nil {
		if params["filename"] != "" {
			r.MediaMetadata.UploadName = types.Filename(params["filename"])
		} else if params["filename*"] != "" {
			r.MediaMetadata.UploadName = types.Filename(params["filename*"])
		}
	} else {
		if matches := rfc6266.FindStringSubmatch(dispositionHeader); len(matches) > 1 {
			// Always prefer the RFC6266 UTF-8 name if possible
			r.MediaMetadata.UploadName = types.Filename(matches[1])
		} else if matches := rfc2183.FindStringSubmatch(dispositionHeader); len(matches) > 1 {
			// Otherwise, see if an RFC2183 name was provided (ASCII only)
			r.MediaMetadata.UploadName = types.Filename(matches[1])
		}
	}

	r.Logger.Trace("Transferring remote file")

	// The file data is hashed but is NOT used as the MediaID, unlike in Upload. The hash is useful as a
	// method of deduplicating files to save storage, as well as a way to conduct
	// integrity checks on the file data in the repository.
	// Data is truncated to maxFileSizeBytes. Content-Length was reported as 0 < Content-Length <= maxFileSizeBytes so this is OK.
	hash, bytesWritten, tmpDir, cleanup, err := fileStore.WriteTemp(ctx, reader)
	if err != nil {
		r.Logger.WithError(err).WithFields(log.Fields{
			"MaxFileSizeBytes": maxFileSizeBytes,
		}).Warn("Error while downloading file from remote server")
		return false, errors.New("file could not be downloaded from remote server")
	}
	defer cleanup()

	r.Logger.Trace("Remote file transferred")

	// It's possible the bytesWritten to the temporary file is different to the reported Content-Length from the remote
	// request's response. bytesWritten is therefore used as it is what would be sent to clients when reading from the local
	// file.
	r.MediaMetadata.FileSizeBytes = bytesWritten
	r.MediaMetadata.Base64Hash = hash

	// The database is the source of truth so we need to have stored the file first
	duplicate, err := fileStore.Store(ctx, tmpDir, r.MediaMetadata.Base64Hash, r.MediaMetadata.FileSizeBytes)
	if err != nil {
		return false, fmt.Errorf("fileStore.Store: %w", err)
	}
	if duplicate {
		r.Logger.Trace("File was stored previously - discarding duplicate")
		// Continue on to store the metadata in the database
	}

	return duplicate, nil
}

// mediaPart is the media of a multipart federation media response.
type mediaPart struct {
	contentLength int64
	reader        io.Reader
	// disposition is the Content-Disposition of the media, if any.
	disposition string
	// body is the response body of a followed redirect, closed by Close.
	body io.Closer
}

// Close releases the response body of a followed redirect.
func (p *mediaPart) Close() {
	if p.body != nil {
		p.body.Close()
	}
}

func parseMultipartResponse(ctx context.Context, r *downloadRequest, resp *http.Response, maxFileSizeBytes config.FileSizeBytes) (*mediaPart, error) {
	_, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil {
		return nil, err
	}
	if params["boundary"] == "" {
		return nil, fmt.Errorf("no boundary header found on media %s from %s", r.MediaMetadata.MediaID, r.MediaMetadata.Origin)
	}
	mr := multipart.NewReader(resp.Body, params["boundary"])

	// Get the first, JSON, part
	p, err := mr.NextPart()
	if err != nil {
		return nil, err
	}
	defer p.Close()

	if p.Header.Get("Content-Type") != "application/json" {
		return nil, fmt.Errorf("first part of the response must be application/json")
	}
	// Try to parse media meta information
	meta := mediaMeta{}
	if err = json.NewDecoder(p).Decode(&meta); err != nil {
		return nil, err
	}
	defer p.Close()

	// Get the actual media content
	p, err = mr.NextPart()
	if err != nil {
		return nil, err
	}

	// The remote may point at the media instead of including it (MSC3860).
	if location := p.Header.Get("Location"); location != "" {
		return r.fetchMediaRedirect(ctx, location, maxFileSizeBytes)
	}

	contentLength, reader, err := r.GetContentLengthAndReader(p.Header.Get("Content-Length"), p, maxFileSizeBytes)
	// For multipart requests, we need to get the Content-Type of the second part, which is the actual media
	r.MediaMetadata.ContentType = types.ContentType(p.Header.Get("Content-Type"))
	if err != nil {
		return nil, err
	}
	return &mediaPart{
		contentLength: contentLength,
		reader:        reader,
		disposition:   p.Header.Get("Content-Disposition"),
	}, nil
}

// responseContentType is the Content-Type to serve media with, which spec
// v1.12 requires even for media that was stored without one (MSC2701).
func responseContentType(metadata *types.MediaMetadata) types.ContentType {
	if metadata.ContentType == "" {
		return defaultContentType
	}
	return metadata.ContentType
}

// thumbnailDisposition returns the Content-Disposition of a thumbnail, which
// must be inline and should name a file (MSC2702). An original served as its
// own thumbnail stays an attachment unless its type is safe to show inline.
func thumbnailDisposition(contentType types.ContentType) string {
	filename := "thumbnail"
	if ext, ok := thumbnailExtensions[contentType]; ok {
		filename += ext
	}
	return fmt.Sprintf(`%s; filename="%s"`, contentDispositionFor(contentType), filename)
}

// thumbnailExtensions maps the image types thumbnails are served as to the
// extension of their file name.
var thumbnailExtensions = map[types.ContentType]string{
	"image/jpeg": ".jpg",
	"image/png":  ".png",
	"image/gif":  ".gif",
	"image/apng": ".apng",
	"image/webp": ".webp",
	"image/avif": ".avif",
}

// contentDispositionFor returns the Content-Disposition for a given
// content type.
func contentDispositionFor(contentType types.ContentType) string {
	if _, ok := allowInlineTypes[contentType]; ok {
		return "inline"
	}
	return "attachment"
}
