// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"

	clienthttputil "codefloe.com/pat-s/zendrite/clientapi/httputil"
	federationAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/userapi/api"
)

type queryKeysRequest struct {
	DeviceKeys map[string][]string `json:"device_keys"`
}

// QueryDeviceKeys returns device keys for users on this server.
// https://matrix.org/docs/spec/server_server/latest#post-matrix-federation-v1-user-keys-query
func QueryDeviceKeys(
	httpReq *http.Request, request *fclient.FederationRequest, keyAPI api.FederationKeyAPI, thisServer spec.ServerName,
) util.JSONResponse {
	var qkr queryKeysRequest
	err := json.Unmarshal(request.Content(), &qkr)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("The request body could not be decoded into valid JSON. " + err.Error()),
		}
	}
	// make sure we only query users on our domain
	for userID := range qkr.DeviceKeys {
		_, serverName, err := gomatrixserverlib.SplitID('@', userID)
		if err != nil {
			delete(qkr.DeviceKeys, userID)
			continue // ignore invalid users
		}
		if serverName != thisServer {
			delete(qkr.DeviceKeys, userID)
			continue
		}
	}

	var queryRes api.QueryKeysResponse
	keyAPI.QueryKeys(httpReq.Context(), &api.QueryKeysRequest{
		UserToDevices: qkr.DeviceKeys,
	}, &queryRes)
	if queryRes.Error != nil {
		util.GetLogger(httpReq.Context()).WithError(queryRes.Error).Error("Failed to QueryKeys")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: struct {
			DeviceKeys      any `json:"device_keys"`
			MasterKeys      any `json:"master_keys"`
			SelfSigningKeys any `json:"self_signing_keys"`
		}{
			queryRes.DeviceKeys,
			queryRes.MasterKeys,
			queryRes.SelfSigningKeys,
		},
	}
}

type claimOTKsRequest struct {
	OneTimeKeys map[string]map[string]string `json:"one_time_keys"`
}

// ClaimOneTimeKeys claims OTKs for users on this server.
// https://matrix.org/docs/spec/server_server/latest#post-matrix-federation-v1-user-keys-claim
func ClaimOneTimeKeys(
	httpReq *http.Request, request *fclient.FederationRequest, keyAPI api.FederationKeyAPI, thisServer spec.ServerName,
) util.JSONResponse {
	var cor claimOTKsRequest
	err := json.Unmarshal(request.Content(), &cor)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("The request body could not be decoded into valid JSON. " + err.Error()),
		}
	}
	// make sure we only claim users on our domain
	for userID := range cor.OneTimeKeys {
		_, serverName, err := gomatrixserverlib.SplitID('@', userID)
		if err != nil {
			delete(cor.OneTimeKeys, userID)
			continue // ignore invalid users
		}
		if serverName != thisServer {
			delete(cor.OneTimeKeys, userID)
			continue
		}
	}

	var claimRes api.PerformClaimKeysResponse
	keyAPI.PerformClaimKeys(httpReq.Context(), &api.PerformClaimKeysRequest{
		OneTimeKeys: cor.OneTimeKeys,
	}, &claimRes)
	if claimRes.Error != nil {
		util.GetLogger(httpReq.Context()).WithError(claimRes.Error).Error("Failed to PerformClaimKeys")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: struct {
			OneTimeKeys any `json:"one_time_keys"`
		}{claimRes.OneTimeKeys},
	}
}

// LocalKeys returns the local keys for the server.
// See https://matrix.org/docs/spec/server_server/unstable.html#publishing-keys
func LocalKeys(cfg *config.FederationAPI, serverName spec.ServerName) util.JSONResponse {
	keys, err := localKeys(cfg, serverName)
	if err != nil {
		return util.MessageResponse(http.StatusNotFound, err.Error())
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: keys}
}

func localKeys(cfg *config.FederationAPI, serverName spec.ServerName) (*gomatrixserverlib.ServerKeys, error) {
	var keys gomatrixserverlib.ServerKeys
	var identity *fclient.SigningIdentity
	var err error
	if virtualHost := cfg.Matrix.VirtualHostForHTTPHost(serverName); virtualHost == nil {
		if identity, err = cfg.Matrix.SigningIdentityFor(cfg.Matrix.ServerName); err != nil {
			return nil, err
		}
		publicKey, ok := cfg.Matrix.PrivateKey.Public().(ed25519.PublicKey)
		if !ok {
			panic("unexpected key type for matrix private key")
		}
		keys.ServerName = cfg.Matrix.ServerName
		keys.ValidUntilTS = spec.AsTimestamp(time.Now().Add(cfg.Matrix.KeyValidityPeriod))
		keys.VerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.VerifyKey{
			cfg.Matrix.KeyID: {
				Key: spec.Base64Bytes(publicKey),
			},
		}
		keys.OldVerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{}
		for _, oldVerifyKey := range cfg.Matrix.OldVerifyKeys {
			keys.OldVerifyKeys[oldVerifyKey.KeyID] = gomatrixserverlib.OldVerifyKey{
				VerifyKey: gomatrixserverlib.VerifyKey{
					Key: oldVerifyKey.PublicKey,
				},
				ExpiredTS: oldVerifyKey.ExpiredAt,
			}
		}
	} else {
		if identity, err = cfg.Matrix.SigningIdentityFor(virtualHost.ServerName); err != nil {
			return nil, err
		}
		publicKey, ok := virtualHost.PrivateKey.Public().(ed25519.PublicKey)
		if !ok {
			panic("unexpected key type for virtual host private key")
		}
		keys.ServerName = virtualHost.ServerName
		keys.ValidUntilTS = spec.AsTimestamp(time.Now().Add(virtualHost.KeyValidityPeriod))
		keys.VerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.VerifyKey{
			virtualHost.KeyID: {
				Key: spec.Base64Bytes(publicKey),
			},
		}
		// TODO: Virtual hosts probably want to be able to specify old signing
		// keys too, just in case
	}

	toSign, err := json.Marshal(keys.ServerKeyFields)
	if err != nil {
		return nil, err
	}

	keys.Raw, err = gomatrixserverlib.SignJSON(
		string(identity.ServerName), identity.KeyID, identity.PrivateKey, toSign,
	)
	return &keys, err
}

type NotaryKeysResponse struct {
	ServerKeys []json.RawMessage `json:"server_keys"`
	NextBatch  map[string]string `json:"next_batch,omitempty"`
}

func historicalFlag(criteria map[string]json.RawMessage) (bool, bool) {
	value, found := false, false
	for _, name := range []string{"include_historical", "tk.nutra.msc4499.include_historical"} {
		raw, ok := criteria[name]
		if !ok {
			continue
		}
		var parsed bool
		if json.Unmarshal(raw, &parsed) != nil {
			continue
		}
		value, found = parsed, true
	}
	return value, found
}

// malformedHistoricalFlag reports whether either include_historical name is set
// to something other than a boolean.
func malformedHistoricalFlag(criteria map[string]json.RawMessage) bool {
	for _, name := range []string{"include_historical", "tk.nutra.msc4499.include_historical"} {
		if raw, ok := criteria[name]; ok {
			var value *bool
			if json.Unmarshal(raw, &value) != nil || value == nil {
				return true
			}
		}
	}
	return false
}

// conflictingHistoricalFlags reports whether a criteria object sets both the
// stable and unstable include_historical names to different booleans.
func conflictingHistoricalFlags(criteria map[string]json.RawMessage) bool {
	stable, stableOK := criteria["include_historical"]
	unstable, unstableOK := criteria["tk.nutra.msc4499.include_historical"]
	if !stableOK || !unstableOK {
		return false
	}
	var stableValue, unstableValue bool
	if json.Unmarshal(stable, &stableValue) != nil || json.Unmarshal(unstable, &unstableValue) != nil {
		return false
	}
	return stableValue != unstableValue
}

// historicalLimit reads the single overall page size for a server. Both the
// stable and unstable field names are accepted, and they must agree if both
// are present.
func historicalLimit(criteria map[string]json.RawMessage) (int, bool, error) {
	limit, found := 0, false
	for _, name := range []string{"historical_limit", "tk.nutra.msc4499.historical_limit"} {
		raw, ok := criteria[name]
		if !ok {
			continue
		}
		var value int
		if err := json.Unmarshal(raw, &value); err != nil || value <= 0 {
			return 0, true, fmt.Errorf("historical_limit must be a positive integer")
		}
		if found && value != limit {
			return 0, true, fmt.Errorf("conflicting historical_limit values")
		}
		limit, found = value, true
	}
	return limit, found, nil
}

// historicalFrom reads the pagination cursor for a server.
func historicalFrom(criteria map[string]json.RawMessage) (string, bool, error) {
	cursor, found := "", false
	for _, name := range []string{"historical_from", "tk.nutra.msc4499.historical_from"} {
		raw, ok := criteria[name]
		if !ok {
			continue
		}
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return "", true, fmt.Errorf("historical_from must be a string")
		}
		if found && value != cursor {
			return "", true, fmt.Errorf("conflicting historical_from values")
		}
		cursor, found = value, true
	}
	return cursor, found, nil
}

func NotaryKeys(
	httpReq *http.Request, cfg *config.FederationAPI,
	fsAPI federationAPI.FederationInternalAPI,
	req *gomatrixserverlib.PublicKeyNotaryLookupRequest,
) util.JSONResponse {
	serverName := spec.ServerName(httpReq.Host) // TODO: this is not ideal
	if !cfg.Matrix.IsLocalServerName(serverName) {
		return util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound("Server name not known"),
		}
	}

	// An omitted minimum_valid_until_ts means the current time. Fill it in
	// here, so that a zero reaching the federation API is one the requester
	// sent explicitly.
	now := spec.AsTimestamp(time.Now())
	includeHistorical := make(map[spec.ServerName]bool)
	historicalFlagSeen := make(map[spec.ServerName]bool)
	historicalLimits := make(map[spec.ServerName]int)
	historicalFroms := make(map[spec.ServerName]string)
	if req == nil {
		body, readErr := io.ReadAll(httpReq.Body)
		if readErr != nil {
			util.GetLogger(httpReq.Context()).WithError(readErr).Error("io.ReadAll failed")
			return util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
		}
		req = &gomatrixserverlib.PublicKeyNotaryLookupRequest{}
		if reqErr := clienthttputil.UnmarshalJSON(body, &req); reqErr != nil {
			return *reqErr
		}
		var sent struct {
			ServerKeys map[spec.ServerName]map[gomatrixserverlib.KeyID]map[string]json.RawMessage `json:"server_keys"`
		}
		// The body decoded above, so a failure here only means a criteria
		// value that is not an object; treat its minimum as omitted.
		_ = json.Unmarshal(body, &sent)
		for serverName, criteria := range sent.ServerKeys {
			for _, rawCriteria := range criteria {
				if malformedHistoricalFlag(rawCriteria) {
					return util.JSONResponse{
						Code: http.StatusBadRequest,
						JSON: spec.InvalidParam("include_historical must be a boolean"),
					}
				}
				if conflictingHistoricalFlags(rawCriteria) {
					return util.JSONResponse{
						Code: http.StatusBadRequest,
						JSON: spec.InvalidParam("conflicting historical query flags"),
					}
				}
				if value, found := historicalFlag(rawCriteria); found {
					if historicalFlagSeen[serverName] && includeHistorical[serverName] != value {
						return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("conflicting include_historical values")}
					}
					includeHistorical[serverName] = value
					historicalFlagSeen[serverName] = true
				}
				limit, hasLimit, err := historicalLimit(rawCriteria)
				if err != nil {
					return util.JSONResponse{
						Code: http.StatusBadRequest,
						JSON: spec.InvalidParam(err.Error()),
					}
				}
				if hasLimit {
					if existing, ok := historicalLimits[serverName]; !ok || limit < existing {
						historicalLimits[serverName] = limit
					}
				}
				from, hasFrom, err := historicalFrom(rawCriteria)
				if err != nil {
					return util.JSONResponse{
						Code: http.StatusBadRequest,
						JSON: spec.InvalidParam(err.Error()),
					}
				}
				if hasFrom {
					if existing, ok := historicalFroms[serverName]; ok && existing != from {
						return util.JSONResponse{
							Code: http.StatusBadRequest,
							JSON: spec.InvalidParam("conflicting historical_from values"),
						}
					}
					historicalFroms[serverName] = from
				}
			}
		}
		for serverName, criteria := range req.ServerKeys {
			for keyID, criterion := range criteria {
				if raw, ok := sent.ServerKeys[serverName][keyID]["minimum_valid_until_ts"]; !ok || string(raw) == "null" {
					criterion.MinimumValidUntilTS = now
					criteria[keyID] = criterion
				}
			}
		}
	} else {
		// The path form of the request carries no criteria.
		for _, criteria := range req.ServerKeys {
			for keyID, criterion := range criteria {
				criterion.MinimumValidUntilTS = now
				criteria[keyID] = criterion
			}
		}
	}

	response := NotaryKeysResponse{
		ServerKeys: []json.RawMessage{},
	}

	for serverName, kidToCriteria := range req.ServerKeys {
		var keyList []gomatrixserverlib.ServerKeys
		if serverName == cfg.Matrix.ServerName {
			if k, err := localKeys(cfg, serverName); err == nil {
				keyList = append(keyList, *k)
			} else {
				return util.ErrorResponse(err)
			}
		} else {
			var resp federationAPI.QueryServerKeysResponse
			limit := historicalLimits[serverName]
			if limit == 0 {
				limit = federationAPI.DefaultNotaryHistoricalLimit
			}
			err := fsAPI.QueryServerKeys(httpReq.Context(), &federationAPI.QueryServerKeysRequest{
				ServerName:        serverName,
				KeyIDToCriteria:   kidToCriteria,
				IncludeHistorical: includeHistorical[serverName],
				HistoricalLimit:   limit,
				HistoricalFrom:    historicalFroms[serverName],
			}, &resp)
			if err != nil {
				if errors.Is(err, federationAPI.ErrUnknownHistoricalCursor) {
					return util.JSONResponse{
						Code: http.StatusBadRequest,
						JSON: spec.InvalidParam("unknown historical_from cursor"),
					}
				}
				return util.ErrorResponse(err)
			}
			if resp.NextHistoricalFrom != "" {
				if response.NextBatch == nil {
					response.NextBatch = make(map[string]string)
				}
				response.NextBatch[string(serverName)] = resp.NextHistoricalFrom
			}
			keyList = append(keyList, resp.ServerKeys...)
		}
		if len(keyList) == 0 {
			continue
		}

		for _, keys := range keyList {
			j, err := json.Marshal(keys)
			if err != nil {
				logrus.WithError(err).Errorf("Failed to marshal %q response", serverName)
				return util.JSONResponse{
					Code: http.StatusInternalServerError,
					JSON: spec.InternalServerError{},
				}
			}

			js, err := gomatrixserverlib.SignJSON(
				string(cfg.Matrix.ServerName), cfg.Matrix.KeyID, cfg.Matrix.PrivateKey, j,
			)
			if err != nil {
				logrus.WithError(err).Errorf("Failed to sign %q response", serverName)
				return util.JSONResponse{
					Code: http.StatusInternalServerError,
					JSON: spec.InternalServerError{},
				}
			}

			response.ServerKeys = append(response.ServerKeys, js)
		}
	}

	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: response,
	}
}
