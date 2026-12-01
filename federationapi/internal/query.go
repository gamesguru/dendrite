package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"

	"codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/setup/config"
)

const (
	// The maxVerifyKeys constant is the MSC4499 per-response ceiling on active keys.
	maxVerifyKeys = 50
	// The maxServerKeyFetchBackoffEntries constant bounds memory used by servers which
	// failed once and were never asked about again.
	maxServerKeyFetchBackoffEntries = 4096
	// The maxKeyValidity constant is the longest a fetched key is trusted for.
	maxKeyValidity = 7 * 24 * time.Hour
)

// QueryJoinedHostServerNamesInRoom implements api.FederationInternalAPI.
func (f *FederationInternalAPI) QueryJoinedHostServerNamesInRoom(
	ctx context.Context,
	request *api.QueryJoinedHostServerNamesInRoomRequest,
	response *api.QueryJoinedHostServerNamesInRoomResponse,
) (err error) {
	joinedHosts, err := f.db.GetJoinedHostsForRooms(ctx, []string{request.RoomID}, request.ExcludeSelf, request.ExcludeBlacklisted)
	if err != nil {
		return
	}
	response.ServerNames = joinedHosts

	return
}

func (a *FederationInternalAPI) fetchServerKeysDirectly(ctx context.Context, serverName spec.ServerName) (*gomatrixserverlib.ServerKeys, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second*30) //nolint:mnd
	defer cancel()

	// Do not hammer a server which has just failed: notary clients retry
	// immediately, and a failed key fetch is not useful to repeat (MSC4499 §3).
	if until, ok := a.serverKeyFetchBackoffUntil(serverName); ok && time.Now().Before(until) {
		return nil, fmt.Errorf("server key fetch for %s is backing off until %s", serverName, until.Format(time.RFC3339))
	}

	// Coalesce concurrent direct fetches for the same server. Every request
	// fetches the full key document anyway, so a single upstream request can
	// satisfy all of them (MSC4499 §3).
	resultCh := a.serverKeyFetches.DoChan(string(serverName), func() (any, error) {
		fetchCtx, fetchCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second*30) //nolint:mnd
		defer fetchCancel()
		return a.doFederationRequest(serverName, func() (any, error) { //nolint:contextcheck
			return a.fetchServerKeysDirectlyUncoalesced(fetchCtx, serverName)
		}, true)
	})
	var res any
	var err error
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-resultCh:
		res = result.Val
		err = result.Err
	}
	if err != nil {
		a.recordServerKeyFetchFailure(serverName)
		return nil, err
	}
	sks, ok := res.(*gomatrixserverlib.ServerKeys)
	if !ok {
		return nil, fmt.Errorf("unexpected response type for GetServerKeys")
	}
	if sks.ValidUntilTS.Time().After(time.Now()) {
		a.clearServerKeyFetchFailure(serverName)
	} else {
		// An expired response is returned and stored, but it never satisfies
		// the cache, so every later request would fetch again. Back off as
		// for a failed fetch.
		a.recordServerKeyFetchFailure(serverName)
	}
	return sks, nil
}

func (a *FederationInternalAPI) serverKeyFetchBackoffUntil(serverName spec.ServerName) (time.Time, bool) {
	a.serverKeyFetchBackoffMu.Lock()
	defer a.serverKeyFetchBackoffMu.Unlock()
	until, ok := a.serverKeyFetchBackoff[serverName]
	return until, ok
}

func (a *FederationInternalAPI) recordServerKeyFetchFailure(serverName spec.ServerName) {
	a.serverKeyFetchBackoffMu.Lock()
	defer a.serverKeyFetchBackoffMu.Unlock()
	if a.serverKeyFetchBackoff == nil {
		a.serverKeyFetchBackoff = make(map[spec.ServerName]time.Time)
	}
	backoff := config.DefaultServerKeyFetchBackoff
	if a.cfg != nil && a.cfg.ServerKeyFetchBackoff > 0 {
		backoff = a.cfg.ServerKeyFetchBackoff
	}
	now := time.Now()
	if _, exists := a.serverKeyFetchBackoff[serverName]; !exists && len(a.serverKeyFetchBackoff) >= maxServerKeyFetchBackoffEntries {
		for name, until := range a.serverKeyFetchBackoff {
			if !now.Before(until) {
				delete(a.serverKeyFetchBackoff, name)
			}
		}
		// If all entries are still active, replace the one closest to expiry.
		if len(a.serverKeyFetchBackoff) >= maxServerKeyFetchBackoffEntries {
			var earliestServer spec.ServerName
			var earliest time.Time
			for name, until := range a.serverKeyFetchBackoff {
				if earliest.IsZero() || until.Before(earliest) {
					earliestServer, earliest = name, until
				}
			}
			delete(a.serverKeyFetchBackoff, earliestServer)
		}
	}
	a.serverKeyFetchBackoff[serverName] = now.Add(backoff)
}

func (a *FederationInternalAPI) clearServerKeyFetchFailure(serverName spec.ServerName) {
	a.serverKeyFetchBackoffMu.Lock()
	defer a.serverKeyFetchBackoffMu.Unlock()
	delete(a.serverKeyFetchBackoff, serverName)
}

func (a *FederationInternalAPI) fetchServerKeysDirectlyUncoalesced(
	ctx context.Context, serverName spec.ServerName,
) (*gomatrixserverlib.ServerKeys, error) {
	// Fetch the raw document so that duplicate JSON keys can be rejected
	// before the decoder silently collapses them.
	url := "matrix://" + string(serverName) + "/_matrix/key/v2/server"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	var raw json.RawMessage
	if err = a.federation.DoRequestAndParseResponse(ctx, req, &raw); err != nil {
		return nil, err
	}
	keys, err := validateServerKeyJSON(raw)
	if err != nil {
		return nil, err
	}
	// The response is only evidence about the server we asked: it must name
	// that server, and every ed25519 verify key must have signed it. Without
	// this, any server could publish keys under another server's name. An
	// expired response is acceptable, so check validity against the epoch.
	if checks, _ := gomatrixserverlib.CheckKeys(serverName, time.Unix(0, 0), keys); !checks.AllChecksOK {
		return nil, fmt.Errorf("server key response from %q failed server name or self-signature checks", serverName)
	}
	return &keys, nil
}

// validateServerKeyJSON applies the MSC4499 structural constraints that
// encoding/json cannot express: duplicate object keys and malformed key maps.
func validateServerKeyJSON(raw json.RawMessage) (gomatrixserverlib.ServerKeys, error) {
	var keys gomatrixserverlib.ServerKeys
	if err := checkDuplicateJSONKeys(raw); err != nil {
		return keys, err
	}
	if err := json.Unmarshal(raw, &keys); err != nil {
		return keys, err
	}
	if len(keys.VerifyKeys) > maxVerifyKeys {
		return keys, fmt.Errorf("server key response has %d verify_keys, exceeding the %d-key ceiling", len(keys.VerifyKeys), maxVerifyKeys)
	}
	// A missing or null valid_until_ts decodes as zero. Such a response makes
	// no validity claim at all and must not be stored.
	if keys.ValidUntilTS <= 0 {
		return keys, fmt.Errorf("server key response has no valid_until_ts")
	}
	// An expired valid_until_ts is not a fetch failure. The response is stored
	// with its validity, and each notary request applies its own
	// minimum_valid_until_ts when deciding whether the stored copy will do.

	// A key ID is a permanent identity. It must not be bound to different key
	// material in verify_keys and old_verify_keys in the same response.
	for keyID, verifyKey := range keys.VerifyKeys {
		if oldKey, ok := keys.OldVerifyKeys[keyID]; ok && !bytes.Equal(verifyKey.Key, oldKey.Key) {
			return keys, fmt.Errorf("server key response binds key ID %q to conflicting key material", keyID)
		}
	}

	// A future expired_ts is unusual but still origin-signed. MSC4499 says to
	// keep it: the retirement bound applies to the event timestamp, so a key
	// retired in the future can still verify events signed before then.
	return keys, nil
}

// checkDuplicateJSONKeys walks a JSON document and rejects duplicate keys in
// any object, at any nesting depth.
func checkDuplicateJSONKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	return walkJSONValue(dec)
}

func walkJSONValue(dec *json.Decoder) error {
	token, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]struct{}{}
		for dec.More() {
			keyToken, keyErr := dec.Token()
			if keyErr != nil {
				return keyErr
			}
			key, ok := keyToken.(string)
			if !ok {
				return fmt.Errorf("invalid JSON object key")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("duplicate JSON key %q", key)
			}
			seen[key] = struct{}{}
			if err = walkJSONValue(dec); err != nil {
				return err
			}
		}
		_, err = dec.Token()
		return err
	case '[':
		for dec.More() {
			if err = walkJSONValue(dec); err != nil {
				return err
			}
		}
		_, err = dec.Token()
		return err
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}

// storedNotaryKeys returns stored responses after a direct fetch attempt. A key
// whose criterion sets no minimum_valid_until_ts accepts an expired response;
// every other requested key needs a currently valid response. The requested
// minimum triggers a refresh in fetchServerKeysFromCache; after that attempt,
// return the best available response even if it falls short of the minimum.
// Keys are considered separately, so a request that mixes an explicit zero
// minimum with an omitted one can still be answered.
func (a *FederationInternalAPI) storedNotaryKeys(
	ctx context.Context, req *api.QueryServerKeysRequest,
) ([]gomatrixserverlib.ServerKeys, error) {
	if len(req.KeyIDToCriteria) == 0 {
		return a.db.GetNotaryKeys(ctx, req.ServerName, req.KeyIDs())
	}
	stored, err := a.db.GetNotaryKeysIncludingExpired(ctx, req.ServerName, req.KeyIDs())
	if err != nil {
		return nil, err
	}
	now := time.Now()
	results := make([]gomatrixserverlib.ServerKeys, 0, len(stored))
	for _, serverKeys := range stored {
		if notaryResponseAnswersRequest(serverKeys, req.KeyIDToCriteria, now) {
			results = append(results, serverKeys)
		}
	}
	return results, nil
}

// notaryResponseAnswersRequest reports whether a stored response satisfies the
// criterion of at least one requested key it contains. A response that contains
// such a key can answer the request, even though its validity is a property of
// the whole response rather than of one key.
func notaryResponseAnswersRequest(
	serverKeys gomatrixserverlib.ServerKeys,
	criteria map[gomatrixserverlib.KeyID]gomatrixserverlib.PublicKeyNotaryQueryCriteria,
	now time.Time,
) bool {
	for keyID, criterion := range criteria {
		_, current := serverKeys.VerifyKeys[keyID]
		_, old := serverKeys.OldVerifyKeys[keyID]
		if !current && !old {
			continue
		}
		if criterion.MinimumValidUntilTS == 0 {
			return true
		}
		if serverKeys.ValidUntilTS.Time().After(now) {
			return true
		}
	}
	return false
}

func (a *FederationInternalAPI) fetchServerKeysFromCache(
	ctx context.Context, req *api.QueryServerKeysRequest,
) ([]gomatrixserverlib.ServerKeys, error) {
	var results []gomatrixserverlib.ServerKeys

	// We got a request for _all_ server keys, return them.
	if len(req.KeyIDToCriteria) == 0 {
		serverKeysResponses, _ := a.db.GetNotaryKeys(ctx, req.ServerName, []gomatrixserverlib.KeyID{})
		if len(serverKeysResponses) == 0 {
			return nil, fmt.Errorf("failed to find server key response for server %s", req.ServerName)
		}
		return serverKeysResponses, nil
	}
	for keyID, criteria := range req.KeyIDToCriteria {
		serverKeysResponses, _ := a.db.GetNotaryKeys(ctx, req.ServerName, []gomatrixserverlib.KeyID{keyID})
		if len(serverKeysResponses) == 0 {
			return nil, fmt.Errorf("failed to find server key response for key ID %s", keyID)
		}
		// we should only get 1 result as we only gave 1 key ID
		sk := serverKeysResponses[0]
		util.GetLogger(ctx).Infof("fetchServerKeysFromCache: minvalid:%v  keys: %+v", criteria.MinimumValidUntilTS, sk)
		if criteria.MinimumValidUntilTS != 0 {
			// check if it's still valid. if they have the same value that's also valid
			if sk.ValidUntilTS < criteria.MinimumValidUntilTS {
				return nil, fmt.Errorf(
					"found server response for key ID %s but it is no longer valid, min: %v valid_until: %v",
					keyID, criteria.MinimumValidUntilTS, sk.ValidUntilTS,
				)
			}
		}
		results = append(results, sk)
	}
	return results, nil
}

// storeFetchedKeys copies an admitted notary payload into the key cache.
func (a *FederationInternalAPI) storeFetchedKeys(ctx context.Context, serverKeys *gomatrixserverlib.ServerKeys) {
	if serverKeys == nil {
		return
	}
	results := make(map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult,
		len(serverKeys.VerifyKeys)+len(serverKeys.OldVerifyKeys))
	// As in UpdateNotaryKeys, never trust a key for more than 7 days.
	validUntil := min(serverKeys.ValidUntilTS, spec.AsTimestamp(time.Now().Add(maxKeyValidity)))
	for keyID, key := range serverKeys.VerifyKeys {
		results[gomatrixserverlib.PublicKeyLookupRequest{ServerName: serverKeys.ServerName, KeyID: keyID}] = gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    key,
			ExpiredTS:    gomatrixserverlib.PublicKeyNotExpired,
			ValidUntilTS: validUntil,
		}
	}
	// A body listed in both maps is retired (MSC4499), so this loop
	// deliberately overwrites the active entry.
	for keyID, key := range serverKeys.OldVerifyKeys {
		// An expired_ts of 0 would read back as an active key.
		expiredTS := key.ExpiredTS
		if expiredTS <= 0 {
			expiredTS = 1
		}
		results[gomatrixserverlib.PublicKeyLookupRequest{ServerName: serverKeys.ServerName, KeyID: keyID}] = gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    key.VerifyKey,
			ExpiredTS:    expiredTS,
			ValidUntilTS: gomatrixserverlib.PublicKeyNotValid,
		}
	}
	if err := a.StoreKeys(ctx, results); err != nil {
		util.GetLogger(ctx).WithError(err).Warn("failed to cache notary-admitted keys in the key database")
	}
}

func (a *FederationInternalAPI) QueryServerKeys(
	ctx context.Context, req *api.QueryServerKeysRequest, res *api.QueryServerKeysResponse,
) error {
	if req.IncludeHistorical {
		if serverKeys, err := a.fetchServerKeysDirectly(ctx, req.ServerName); err == nil {
			a.storeFetchedKeys(ctx, serverKeys)
			if updateErr := a.db.UpdateNotaryKeys(context.Background(), req.ServerName, *serverKeys); updateErr != nil { //nolint:contextcheck
				util.GetLogger(ctx).WithError(updateErr).Warn("failed to UpdateNotaryKeys for historical query")
			}
		}
		limit := req.HistoricalLimit
		if limit <= 0 {
			limit = api.DefaultNotaryHistoricalLimit
		}
		if limit > api.DefaultNotaryHistoricalLimit {
			limit = api.DefaultNotaryHistoricalLimit
		}
		history, next, err := a.db.GetNotaryKeyHistory(ctx, req.ServerName, req.KeyIDs(), limit, req.HistoricalFrom)
		if err != nil {
			return fmt.Errorf("failed to read retained notary history: %w", err)
		}
		res.ServerKeys = history
		res.NextHistoricalFrom = next
		return nil
	}
	// attempt to satisfy the entire request from the cache first
	results, err := a.fetchServerKeysFromCache(ctx, req)
	if err == nil {
		// satisfied entirely from cache, return it
		res.ServerKeys = results
		return nil
	}
	util.GetLogger(ctx).WithField("server", req.ServerName).WithError(err).Warn("notary: failed to satisfy keys request entirely from cache, hitting direct")

	serverKeys, err := a.fetchServerKeysDirectly(ctx, req.ServerName)
	if err != nil {
		// try to load as much as we can from the cache in a best effort basis
		util.GetLogger(ctx).WithField("server", req.ServerName).WithError(err).Warn("notary: failed to ask server for keys, returning best effort keys")
		serverKeysResponses, dbErr := a.storedNotaryKeys(ctx, req)
		if dbErr != nil {
			return fmt.Errorf("notary: server returned %w, and db returned %w", err, dbErr)
		}
		res.ServerKeys = serverKeysResponses
		return nil
	}
	// A notary fetch is also authenticated key evidence for this server. Put
	// the admitted bodies in the key cache so event verification can use a
	// newer body immediately, even when it has not queried the notary itself.
	a.storeFetchedKeys(ctx, serverKeys)

	// cache it!
	if err = a.db.UpdateNotaryKeys(context.Background(), req.ServerName, *serverKeys); err != nil { //nolint:contextcheck
		// non-fatal, still return the response
		util.GetLogger(ctx).WithError(err).Warn("failed to UpdateNotaryKeys")
		if len(req.KeyIDToCriteria) == 0 {
			// A request for all of a server's keys only gets a response
			// that is currently valid, as it does from storage.
			if serverKeys.ValidUntilTS.Time().After(time.Now()) {
				res.ServerKeys = []gomatrixserverlib.ServerKeys{*serverKeys}
			}
			return nil
		}
		for keyID := range req.KeyIDToCriteria {
			if _, ok := serverKeys.VerifyKeys[keyID]; !ok {
				if _, ok = serverKeys.OldVerifyKeys[keyID]; !ok {
					return fmt.Errorf("fetched server key response does not contain requested key ID %s", keyID)
				}
			}
		}
		if notaryResponseAnswersRequest(*serverKeys, req.KeyIDToCriteria, time.Now()) {
			res.ServerKeys = []gomatrixserverlib.ServerKeys{*serverKeys}
		}
		return nil
	}
	// Return the database's selected responses: for each key ID, the retained
	// payload with the greatest valid_until_ts (MSC4499).
	res.ServerKeys, err = a.storedNotaryKeys(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to read selected notary keys: %w", err)
	}
	return nil
}
