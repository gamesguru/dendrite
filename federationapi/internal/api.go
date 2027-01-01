package internal

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/gomatrix"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"

	"codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/federationapi/consumers"
	"codefloe.com/pat-s/zendrite/federationapi/queue"
	"codefloe.com/pat-s/zendrite/federationapi/statistics"
	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/federationapi/storage/cache"
	"codefloe.com/pat-s/zendrite/internal/caching"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
)

// FederationInternalAPI is an implementation of api.FederationInternalAPI.
type FederationInternalAPI struct {
	deviceLister       consumers.DeviceListerHolder
	db                 storage.Database
	cfg                *config.FederationAPI
	statistics         *statistics.Statistics
	rsAPI              roomserverAPI.FederationRoomserverAPI
	federation         fclient.FederationClient
	keyRing            *gomatrixserverlib.KeyRing
	queues             *queue.OutgoingQueues
	joins              sync.Map            // joins currently in progress
	partialStateWorker *PartialStateWorker // MSC3706: worker for background state resync
	rateLimitMutex     sync.Mutex
	rateLimits         map[spec.ServerName]time.Time
	serverKeyFetches   singleflight.Group

	serverKeyFetchBackoffMu sync.Mutex
	serverKeyFetchBackoff   map[spec.ServerName]time.Time

	reconciler           *MSC4521Reconciler
	outputStreamSnapshot func(context.Context) (string, uint64, error)
}

// SetOutputStreamSnapshot installs the read-only OutputRoomEvent stream
// snapshot used to protect locally restored joined hosts.
func (a *FederationInternalAPI) SetOutputStreamSnapshot(snapshot func(context.Context) (string, uint64, error)) {
	a.outputStreamSnapshot = snapshot
}

func (a *FederationInternalAPI) outputStreamState(ctx context.Context) (string, uint64, error) {
	if a == nil || a.outputStreamSnapshot == nil {
		return "", 0, nil
	}
	return a.outputStreamSnapshot(ctx)
}

// SetMSC4521Reconciler installs the outbound reconciliation worker.
func (a *FederationInternalAPI) SetMSC4521Reconciler(reconciler *MSC4521Reconciler) {
	a.reconciler = reconciler
}

// ObserveRoom records a room seen by the federation consumer so the outbound
// MSC4521 worker can reconcile it. It is a no-op when reconciliation is off.
func (a *FederationInternalAPI) ObserveRoom(roomID string) {
	if a != nil && a.reconciler != nil {
		a.reconciler.ObserveRoom(roomID)
	}
}

func NewFederationInternalAPI(
	db storage.Database, cfg *config.FederationAPI,
	rsAPI roomserverAPI.FederationRoomserverAPI,
	federation fclient.FederationClient,
	statistics *statistics.Statistics,
	caches *caching.Caches,
	queues *queue.OutgoingQueues,
	keyRing *gomatrixserverlib.KeyRing,
) *FederationInternalAPI {
	serverKeyDB, err := cache.NewKeyDatabase(db, caches)
	if err != nil {
		logrus.WithError(err).Panicf("failed to set up caching wrapper for server key database")
	}

	if keyRing == nil {
		keyRing = &gomatrixserverlib.KeyRing{
			KeyFetchers: []gomatrixserverlib.KeyFetcher{},
			KeyDatabase: serverKeyDB,
		}

		pubKey, ok := cfg.Matrix.PrivateKey.Public().(ed25519.PublicKey)
		if !ok {
			logrus.Panicf("failed to cast public key to ed25519.PublicKey")
		}
		addDirectFetcher := func() {
			keyRing.KeyFetchers = append(
				keyRing.KeyFetchers,
				&gomatrixserverlib.DirectKeyFetcher{
					Client:            federation,
					IsLocalServerName: cfg.Matrix.IsLocalServerName,
					LocalPublicKey:    []byte(pubKey),
				},
			)
		}

		if cfg.PreferDirectFetch {
			addDirectFetcher()
		} else {
			defer addDirectFetcher()
		}

		b64e := base64.StdEncoding.WithPadding(base64.NoPadding)
		for _, ps := range cfg.KeyPerspectives {
			perspective := &gomatrixserverlib.PerspectiveKeyFetcher{
				PerspectiveServerName: ps.ServerName,
				PerspectiveServerKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{},
				Client:                federation,
			}

			for _, key := range ps.Keys {
				rawkey, err := b64e.DecodeString(key.PublicKey)
				if err != nil {
					logrus.WithError(err).WithFields(logrus.Fields{
						"server_name": ps.ServerName,
						"public_key":  key.PublicKey,
					}).Warn("Couldn't parse perspective key")
					continue
				}
				perspective.PerspectiveServerKeys[key.KeyID] = rawkey
			}

			keyRing.KeyFetchers = append(keyRing.KeyFetchers, perspective)

			logrus.WithFields(logrus.Fields{
				"server_name":     ps.ServerName,
				"num_public_keys": len(ps.Keys),
			}).Info("Enabled perspective key fetcher")
		}
	}

	return &FederationInternalAPI{
		db:         db,
		cfg:        cfg,
		rsAPI:      rsAPI,
		keyRing:    keyRing,
		federation: federation,
		statistics: statistics,
		queues:     queues,
	}
}

// SetUserAPI gives the federation API the user API, which it needs to send the
// device lists of users who join a room.
func (a *FederationInternalAPI) SetUserAPI(userAPI consumers.DeviceLister) {
	a.deviceLister.Set(userAPI)
}

// DeviceLister returns the holder SetUserAPI fills in.
func (a *FederationInternalAPI) DeviceLister() *consumers.DeviceListerHolder {
	return &a.deviceLister
}

// SetPartialStateWorker sets the partial state worker for MSC3706 background state resync.
func (a *FederationInternalAPI) SetPartialStateWorker(worker *PartialStateWorker) {
	a.partialStateWorker = worker
}

// IsServerBackingOff returns true if the server is blacklisted or currently in a backoff period.
func (a *FederationInternalAPI) IsServerBackingOff(s spec.ServerName) bool {
	_, err := a.IsBlacklistedOrBackingOff(s)
	return err != nil
}

func (a *FederationInternalAPI) IsBlacklistedOrBackingOff(s spec.ServerName) (*statistics.ServerStatistics, error) {
	stats := a.statistics.ForServer(s)
	if stats.Blacklisted() {
		return stats, &api.FederationClientError{
			Blacklisted: true,
		}
	}

	if err := a.rateLimitError(s); err != nil {
		return stats, err
	}

	now := time.Now()
	until := stats.BackoffInfo()
	if until != nil && now.Before(*until) {
		return stats, &api.FederationClientError{
			RetryAfter: time.Until(*until),
		}
	}

	return stats, nil
}

// federationHTTPCode returns the HTTP status code carried by err, or 0 if err
// is not an HTTP error. The federation client returns spec.HTTPError, while
// some lower-level paths surface gomatrix.HTTPError, so both are checked.
func federationHTTPCode(err error) int {
	var specErr spec.HTTPError
	if errors.As(err, &specErr) {
		return specErr.Code
	}
	var mxErr gomatrix.HTTPError
	if errors.As(err, &mxErr) {
		return mxErr.Code
	}
	return 0
}

// isMalformedJSONError reports whether err came from decoding a response body
// that was not valid JSON. A truncated body is a bad response, not evidence
// that the destination is offline, so it is worth retrying immediately.
func isMalformedJSONError(err error) bool {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	return errors.As(err, &syntaxErr) || errors.As(err, &typeErr) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

func failBlacklistableError(err error, stats *statistics.ServerStatistics) (until time.Time, blacklisted bool) {
	if err == nil {
		return
	}
	code := federationHTTPCode(err)
	switch {
	case code == 0:
		// Not an HTTP error: a transport-level failure (connection refused,
		// timeout, malformed response). These count toward backoff.
		return stats.Failure()
	case code == 401: //nolint:mnd // invalid signature in X-Matrix header
		return stats.Failure()
	case code >= 500 && code < 600: // remote internal server errors
		return stats.Failure()
	}
	// A well-formed 4xx (e.g. 403 M_FORBIDDEN "Host not in room") means the
	// request reached the remote and was answered. It must not penalize the
	// destination's transport backoff state.
	return
}

// doFederationRequest makes a federation request, refusing if the server is blacklisted.
// Remote rate limits are always respected, independently of transport backoff.
// When checkBackoff is true, also refuses if the server is currently in a backoff period.
// Set checkBackoff to false for read-only, user-triggered queries (like room hierarchy)
// where blocking on backoff from unrelated failures is counterproductive.
// Failures still contribute to backoff/blacklist statistics via failBlacklistableError.
func (a *FederationInternalAPI) doFederationRequest(
	s spec.ServerName, request func() (any, error), checkBackoff bool,
) (any, error) {
	stats := a.statistics.ForServer(s)
	if stats.Blacklisted() {
		return nil, &api.FederationClientError{
			Err:         fmt.Sprintf("server %q is blacklisted", s),
			Blacklisted: true,
		}
	}
	if err := a.rateLimitError(s); err != nil {
		return nil, err
	}
	if checkBackoff {
		now := time.Now()
		until := stats.BackoffInfo()
		if until != nil && now.Before(*until) {
			return nil, &api.FederationClientError{
				Err:        fmt.Sprintf("server %q is backing off", s),
				RetryAfter: time.Until(*until),
			}
		}
	}

	res, err := request()
	if err != nil {
		if limited := a.recordRateLimit(s, err); limited != nil {
			return res, limited
		}
		failUntil, blacklisted := failBlacklistableError(err, stats)
		now := time.Now()
		var retryAfter time.Duration
		if failUntil.After(now) {
			retryAfter = time.Until(failUntil)
		}
		httpCode := federationHTTPCode(err)
		return res, &api.FederationClientError{
			Err:         err.Error(),
			Blacklisted: blacklisted,
			RetryAfter:  retryAfter,
			Code:        httpCode,
			Cause:       err,
		}
	}
	stats.Success(statistics.SendDirect)
	return res, nil
}

// doFederationRequestNoStats makes a federation request that neither checks nor
// updates the destination's backoff statistics (it still honors the blacklist
// and records and respects remote rate limits).
//
// It is for background bulk operations — notably the partial-state resync, which
// fetches thousands of events one-by-one from the join server. Under that load
// the remote is often slow, so individual requests time out. If those transient
// failures were recorded, a single background resync would back off the server
// for ALL traffic, blocking unrelated foreground requests (client backfill, key
// queries) to the same destination. Decoupling bulk-resync requests from the
// shared backoff accounting keeps that contained.
func (a *FederationInternalAPI) doFederationRequestNoStats(
	s spec.ServerName, request func() (any, error),
) (any, error) {
	stats := a.statistics.ForServer(s)
	if stats.Blacklisted() {
		return nil, &api.FederationClientError{
			Err:         fmt.Sprintf("server %q is blacklisted", s),
			Blacklisted: true,
		}
	}

	if err := a.rateLimitError(s); err != nil {
		return nil, err
	}

	res, err := request()
	if err != nil {
		if limited := a.recordRateLimit(s, err); limited != nil {
			return res, limited
		}
		return res, &api.FederationClientError{
			Err:   err.Error(),
			Code:  federationHTTPCode(err),
			Cause: err,
		}
	}
	return res, nil
}
