// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	rsapi "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/userapi/api"
)

func (a *UserInternalAPI) QueryKeyChanges(ctx context.Context, req *api.QueryKeyChangesRequest, res *api.QueryKeyChangesResponse) error {
	userIDs, latest, err := a.KeyDatabase.KeyChanges(ctx, req.Offset, req.ToOffset)
	if err != nil {
		res.Error = &api.KeyError{
			Err: err.Error(),
		}
		return nil
	}
	res.Offset = latest
	res.UserIDs = userIDs
	util.GetLogger(ctx).WithFields(logrus.Fields{
		"from":            req.Offset,
		"to":              req.ToOffset,
		"response_offset": latest,
		"user_count":      len(userIDs),
		"user_ids":        userIDs,
	}).Trace("Read key changes")
	return nil
}

func (a *UserInternalAPI) PerformUploadKeys(ctx context.Context, req *api.PerformUploadKeysRequest, res *api.PerformUploadKeysResponse) error {
	res.KeyErrors = make(map[string]map[string]*api.KeyError)
	if len(req.DeviceKeys) > 0 {
		a.uploadLocalDeviceKeys(ctx, req, res)
	}
	if len(req.OneTimeKeys) > 0 || len(req.FallbackKeys) > 0 {
		a.uploadOneTimeAndFallbackKeys(ctx, req, res)
	}
	otks, err := a.KeyDatabase.OneTimeKeysCount(ctx, req.UserID, req.DeviceID)
	if err != nil {
		return err
	}
	algos, err := a.KeyDatabase.UnusedFallbackKeyAlgorithms(ctx, req.UserID, req.DeviceID)
	if err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("Failed to query unused fallback algorithms: %s", err),
		}
		return nil
	}
	res.OneTimeKeyCounts = []api.OneTimeKeysCount{*otks}
	res.FallbackKeysUnusedAlgorithms = algos
	return nil
}

func (a *UserInternalAPI) PerformClaimKeys(ctx context.Context, req *api.PerformClaimKeysRequest, res *api.PerformClaimKeysResponse) {
	res.OneTimeKeys = make(map[string]map[string]map[string]json.RawMessage)
	res.Failures = make(map[string]any)
	// wrap request map in a top-level by-domain map
	domainToDeviceKeys := make(map[string]map[string]map[string]string)
	for userID, val := range req.OneTimeKeys {
		_, serverName, err := gomatrixserverlib.SplitID('@', userID)
		if err != nil {
			continue // ignore invalid users
		}
		nested, ok := domainToDeviceKeys[string(serverName)]
		if !ok {
			nested = make(map[string]map[string]string)
		}
		nested[userID] = val
		domainToDeviceKeys[string(serverName)] = nested
	}
	for domain, local := range domainToDeviceKeys {
		if !a.Config.Matrix.IsLocalServerName(spec.ServerName(domain)) {
			continue
		}
		// claim local keys
		keys, err := a.KeyDatabase.ClaimKeys(ctx, local)
		if err != nil {
			res.Error = &api.KeyError{
				Err: fmt.Sprintf("failed to ClaimKeys locally: %s", err),
			}
		}
		util.GetLogger(ctx).WithField("keys_claimed", len(keys)).WithField("num_users", len(local)).Info("Claimed local keys")
		for _, key := range keys {
			_, ok := res.OneTimeKeys[key.UserID]
			if !ok {
				res.OneTimeKeys[key.UserID] = make(map[string]map[string]json.RawMessage)
			}
			_, ok = res.OneTimeKeys[key.UserID][key.DeviceID]
			if !ok {
				res.OneTimeKeys[key.UserID][key.DeviceID] = make(map[string]json.RawMessage)
			}
			for keyID, keyJSON := range key.KeyJSON {
				res.OneTimeKeys[key.UserID][key.DeviceID][keyID] = keyJSON
			}
		}
		delete(domainToDeviceKeys, domain)
	}
	if len(domainToDeviceKeys) > 0 {
		a.claimRemoteKeys(ctx, req.Timeout, res, domainToDeviceKeys)
	}
}

func (a *UserInternalAPI) claimRemoteKeys(
	ctx context.Context, timeout time.Duration, res *api.PerformClaimKeysResponse, domainToDeviceKeys map[string]map[string]map[string]string,
) {
	var wg sync.WaitGroup // Wait for fan-out goroutines to finish
	var mu sync.Mutex     // Protects the response struct
	var claimed int       // Number of keys claimed in total
	var failures int      // Number of servers we failed to ask

	util.GetLogger(ctx).Infof("Claiming remote keys from %d server(s)", len(domainToDeviceKeys))
	wg.Add(len(domainToDeviceKeys))

	for d, k := range domainToDeviceKeys {
		go func(domain string, keysToClaim map[string]map[string]string) {
			fedCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			defer wg.Done()

			claimKeyRes, err := a.FedClient.ClaimKeys(fedCtx, a.Config.Matrix.ServerName, spec.ServerName(domain), keysToClaim)

			mu.Lock()
			defer mu.Unlock()

			if err != nil {
				util.GetLogger(ctx).WithError(err).WithField("server", domain).Error("ClaimKeys failed")
				res.Failures[domain] = map[string]any{
					"message": err.Error(),
				}
				failures++
				return
			}

			for userID, deviceIDToKeys := range claimKeyRes.OneTimeKeys {
				res.OneTimeKeys[userID] = make(map[string]map[string]json.RawMessage)
				for deviceID, keys := range deviceIDToKeys {
					res.OneTimeKeys[userID][deviceID] = keys
					claimed += len(keys)
				}
			}
		}(d, k)
	}

	wg.Wait()
	util.GetLogger(ctx).WithFields(logrus.Fields{
		"num_keys":     claimed,
		"num_failures": failures,
	}).Infof("Claimed remote keys from %d server(s)", len(domainToDeviceKeys))
}

func (a *UserInternalAPI) PerformDeleteKeys(ctx context.Context, req *api.PerformDeleteKeysRequest, res *api.PerformDeleteKeysResponse) error {
	defer a.lockLocalDeviceKeys(req.UserID)()
	if err := a.KeyDatabase.DeleteDeviceKeys(ctx, req.UserID, req.KeyIDs); err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("Failed to delete device keys: %s", err),
		}
	}
	return nil
}

func (a *UserInternalAPI) QueryOneTimeKeys(ctx context.Context, req *api.QueryOneTimeKeysRequest, res *api.QueryOneTimeKeysResponse) error {
	count, err := a.KeyDatabase.OneTimeKeysCount(ctx, req.UserID, req.DeviceID)
	if err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("Failed to query OTK counts: %s", err),
		}
		return nil
	}
	algos, err := a.KeyDatabase.UnusedFallbackKeyAlgorithms(ctx, req.UserID, req.DeviceID)
	if err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("Failed to query unused fallback algorithms: %s", err),
		}
		return nil
	}
	res.Count = *count
	res.UnusedFallbackAlgorithms = algos
	return nil
}

func (a *UserInternalAPI) QueryDeviceMessages(ctx context.Context, req *api.QueryDeviceMessagesRequest, res *api.QueryDeviceMessagesResponse) error {
	msgs, err := a.KeyDatabase.DeviceKeysForUser(ctx, req.UserID, nil, false)
	if err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("failed to query DB for device keys: %s", err),
		}
		return nil
	}
	maxStreamID := int64(0)
	// remove deleted devices
	var result []api.DeviceMessage
	for _, m := range msgs {
		if m.StreamID > maxStreamID {
			maxStreamID = m.StreamID
		}
		if len(m.KeyJSON) == 0 {
			continue
		}
		result = append(result, m)
	}
	// Both callers send these to other servers.
	if result, err = a.KeyDatabase.WithDeviceSignatures(ctx, result); err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("failed to query DB for device signatures: %s", err),
		}
		return nil
	}
	res.Devices = result
	res.StreamID = maxStreamID
	return nil
}

// PerformMarkAsStaleIfNeeded marks the users device list as stale, if the given deviceID is not present
// in our database.
func (a *UserInternalAPI) PerformMarkAsStaleIfNeeded(ctx context.Context, req *api.PerformMarkAsStaleRequest, res *struct{}) error {
	knownDevices, err := a.KeyDatabase.DeviceKeysForUser(ctx, req.UserID, []string{}, true)
	if err != nil {
		return err
	}
	if len(knownDevices) == 0 {
		return nil // fmt.Errorf("unknown user %s", req.UserID)
	}

	for i := range knownDevices {
		if knownDevices[i].DeviceID == req.DeviceID {
			return nil // we already know about this device
		}
	}

	// Unlike a plain refresh request, an unknown device is newer information
	// than any fetch which is already in flight.
	return a.Updater.InvalidateAndUpdate(ctx, req.Domain, req.UserID)
}

//nolint:gocyclo
func (a *UserInternalAPI) QueryKeys(ctx context.Context, req *api.QueryKeysRequest, res *api.QueryKeysResponse) {
	var respMu sync.Mutex
	res.DeviceKeys = make(map[string]map[string]json.RawMessage)
	res.MasterKeys = make(map[string]fclient.CrossSigningKey)
	res.SelfSigningKeys = make(map[string]fclient.CrossSigningKey)
	res.UserSigningKeys = make(map[string]fclient.CrossSigningKey)
	res.Failures = make(map[string]any)
	if ctx.Err() != nil {
		return
	}
	// Prefer cross-signing keys already in the local database. Only ask remote
	// servers for key types that are still missing.
	a.crossSigningKeysFromDatabase(ctx, req, res, nil)
	if ctx.Err() != nil {
		return
	}
	// Remember which entries that first database read supplied. Only those may
	// be replaced after federation: a cross-signing key federation supplied for
	// a type the database still lacks is newer than the database copy.
	dbLoaded := crossSigningEntries(res)

	// make a map from domain to device keys
	domainToDeviceKeys := make(map[string]map[string][]string)
	domainToCrossSigningKeys := make(map[string]map[string]struct{})
	for userID, deviceIDs := range req.UserToDevices {
		_, serverName, err := gomatrixserverlib.SplitID('@', userID)
		if err != nil {
			continue // ignore invalid users
		}
		domain := string(serverName)
		// query local devices
		if a.Config.Matrix.IsLocalServerName(serverName) {
			deviceKeys, err := a.KeyDatabase.DeviceKeysForUser(ctx, userID, deviceIDs, false)
			if err != nil {
				res.Error = &api.KeyError{
					Err: fmt.Sprintf("failed to query local device keys: %s", err),
				}
				return
			}

			// pull out display names after we have the keys so we handle wildcards correctly
			var dids []string
			for _, dk := range deviceKeys {
				dids = append(dids, dk.DeviceID)
			}
			var queryRes api.QueryDeviceInfosResponse
			err = a.QueryDeviceInfos(ctx, &api.QueryDeviceInfosRequest{
				DeviceIDs: dids,
			}, &queryRes)
			if err != nil {
				util.GetLogger(ctx).Warnf("Failed to QueryDeviceInfos for device IDs, display names will be missing")
			}

			if res.DeviceKeys[userID] == nil {
				res.DeviceKeys[userID] = make(map[string]json.RawMessage)
			}
			for _, dk := range deviceKeys {
				if len(dk.KeyJSON) == 0 {
					continue // don't include blank keys
				}
				// inject display name if known (either locally or remotely)
				displayName := dk.DisplayName
				if queryRes.DeviceInfo[dk.DeviceID].DisplayName != "" {
					displayName = queryRes.DeviceInfo[dk.DeviceID].DisplayName
				}
				var sjsonErr error
				dk.KeyJSON, sjsonErr = sjson.SetBytes(dk.KeyJSON, "unsigned", struct {
					DisplayName string `json:"device_display_name,omitempty"`
				}{displayName})
				if sjsonErr != nil {
					logrus.WithError(sjsonErr).WithField("device_id", dk.DeviceID).Warn("failed to inject display name into device key JSON")
				}
				res.DeviceKeys[userID][dk.DeviceID] = dk.KeyJSON
			}
		} else {
			// keep the users of this domain which were added before
			if _, ok := domainToDeviceKeys[domain]; !ok {
				domainToDeviceKeys[domain] = make(map[string][]string)
			}
			domainToDeviceKeys[domain][userID] = append(domainToDeviceKeys[domain][userID], deviceIDs...)
		}
		// work out if our cross-signing request for this user was
		// satisfied, if not add them to the list of things to fetch
		if _, ok := res.MasterKeys[userID]; !ok {
			if _, ok := domainToCrossSigningKeys[domain]; !ok {
				domainToCrossSigningKeys[domain] = make(map[string]struct{})
			}
			domainToCrossSigningKeys[domain][userID] = struct{}{}
		}
		if _, ok := res.SelfSigningKeys[userID]; !ok {
			if _, ok := domainToCrossSigningKeys[domain]; !ok {
				domainToCrossSigningKeys[domain] = make(map[string]struct{})
			}
			domainToCrossSigningKeys[domain][userID] = struct{}{}
		}
	}

	// attempt to satisfy key queries from the local database first as we should get device updates pushed to us
	domainToDeviceKeys = a.remoteKeysFromDatabase(ctx, res, &respMu, domainToDeviceKeys, domainToCrossSigningKeys)
	if len(domainToDeviceKeys) > 0 || len(domainToCrossSigningKeys) > 0 {
		// perform key queries for remote devices
		federationKeys, refreshedDeviceLists := a.queryRemoteKeys(ctx, req.Timeout, res, domainToDeviceKeys, domainToCrossSigningKeys)
		// A full device-list fetch also returns the user's cross-signing keys,
		// which the updater stores. Pick those up rather than asking the remote
		// server again with /keys/query for them. Replace the entries from the
		// first pass so the response does not pair an old master key with a
		// refreshed self-signing key.
		// Only re-read users this pass can change: those whose device list was
		// refreshed, and those still missing a key.
		refreshedReq := *req
		refreshedReq.UserToDevices = make(map[string][]string)
		for userID, deviceIDs := range req.UserToDevices {
			_, refreshed := refreshedDeviceLists[userID]
			_, hasMaster := res.MasterKeys[userID]
			_, hasSelfSigning := res.SelfSigningKeys[userID]
			_, hasUserSigning := res.UserSigningKeys[userID]
			if refreshed || !hasMaster || !hasSelfSigning || !hasUserSigning {
				refreshedReq.UserToDevices[userID] = deviceIDs
			}
		}
		outdated := func(targetUserID string, keyType fclient.CrossSigningKeyPurpose) bool {
			_, ok := dbLoaded[targetUserID][keyType]
			_, suppliedByFederation := federationKeys[targetUserID][keyType]
			_, refreshed := refreshedDeviceLists[targetUserID]
			return ok && refreshed && !suppliedByFederation
		}
		a.crossSigningKeysFromDatabase(ctx, &refreshedReq, res, outdated, outdated)
	}

	// Finally, append signatures that we know about
	// TODO: This is horrible because we need to round-trip the signature from
	// JSON, add the signatures and marshal it again, for some reason?

	for targetUserID, masterKey := range res.MasterKeys {
		if masterKey.Signatures == nil {
			masterKey.Signatures = map[string]map[gomatrixserverlib.KeyID]spec.Base64Bytes{}
		}
		for targetKeyID := range masterKey.Keys {
			sigMap, err := a.KeyDatabase.CrossSigningSigsForTarget(ctx, req.UserID, targetUserID, targetKeyID)
			if err != nil {
				// Stop executing the function if the context was canceled/the deadline was exceeded,
				// as we can't continue without a valid context.
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return
				}
				logrus.WithError(err).Errorf("a.KeyDatabase.CrossSigningSigsForTarget failed")
				continue
			}
			if len(sigMap) == 0 {
				continue
			}
			for sourceUserID, forSourceUser := range sigMap {
				for sourceKeyID, sourceSig := range forSourceUser {
					if _, ok := masterKey.Signatures[sourceUserID]; !ok {
						masterKey.Signatures[sourceUserID] = map[gomatrixserverlib.KeyID]spec.Base64Bytes{}
					}
					masterKey.Signatures[sourceUserID][sourceKeyID] = sourceSig
				}
			}
		}
	}

	for targetUserID, forUserID := range res.DeviceKeys {
		for targetKeyID, key := range forUserID {
			sigMap, err := a.KeyDatabase.CrossSigningSigsForTarget(ctx, req.UserID, targetUserID, gomatrixserverlib.KeyID(targetKeyID))
			if err != nil {
				// Stop executing the function if the context was canceled/the deadline was exceeded,
				// as we can't continue without a valid context.
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return
				}
				logrus.WithError(err).Errorf("a.KeyDatabase.CrossSigningSigsForTarget failed")
				continue
			}
			if len(sigMap) == 0 {
				continue
			}
			var deviceKey fclient.DeviceKeys
			if err = json.Unmarshal(key, &deviceKey); err != nil {
				continue
			}
			if deviceKey.Signatures == nil {
				deviceKey.Signatures = map[string]map[gomatrixserverlib.KeyID]spec.Base64Bytes{}
			}
			for sourceUserID, forSourceUser := range sigMap {
				for sourceKeyID, sourceSig := range forSourceUser {
					if _, ok := deviceKey.Signatures[sourceUserID]; !ok {
						deviceKey.Signatures[sourceUserID] = map[gomatrixserverlib.KeyID]spec.Base64Bytes{}
					}
					deviceKey.Signatures[sourceUserID][sourceKeyID] = sourceSig
				}
			}
			if js, err := json.Marshal(deviceKey); err == nil {
				res.DeviceKeys[targetUserID][targetKeyID] = js
			}
		}
	}
}

func (a *UserInternalAPI) remoteKeysFromDatabase(
	ctx context.Context, res *api.QueryKeysResponse, respMu *sync.Mutex,
	domainToDeviceKeys map[string]map[string][]string,
	domainToCrossSigningKeys map[string]map[string]struct{},
) map[string]map[string][]string {
	tracked := a.trackedDeviceLists(ctx, domainToDeviceKeys)
	// A device list fetched in full also carries the user's cross-signing keys
	// (or proves they have none), so a fresh, tracked list is authoritative for
	// them too. Do not hit /keys/query just because the database has none.
	for userID := range tracked {
		for domain := range domainToCrossSigningKeys {
			delete(domainToCrossSigningKeys[domain], userID)
		}
	}
	fetchRemote := make(map[string]map[string][]string)
	for domain, userToDeviceMap := range domainToDeviceKeys {
		for userID, deviceIDs := range userToDeviceMap {
			// Keys for specific devices can come from the db when we hold them all. When all
			// devices are requested we can only do so for users whose device list we track,
			// as otherwise we don't know if a device has just been added.
			_, isTracked := tracked[userID]
			if len(deviceIDs) > 0 || isTracked {
				err := a.populateResponseWithDeviceKeysFromDatabase(ctx, res, respMu, userID, deviceIDs)
				if err == nil {
					continue
				}
				if errors.Is(err, errDeviceKeysNotLocal) {
					util.GetLogger(ctx).WithError(err).Debug("No device keys stored locally, falling back to /keys/query")
				} else {
					util.GetLogger(ctx).WithError(err).Error("populateResponseWithDeviceKeysFromDatabase")
				}
			}
			// fetch device lists from remote
			util.GetLogger(ctx).WithFields(logrus.Fields{
				"user_id":             userID,
				"tracked_device_list": isTracked,
			}).Trace("Fetching device list from the remote server")
			if _, ok := fetchRemote[domain]; !ok {
				fetchRemote[domain] = make(map[string][]string)
			}
			fetchRemote[domain][userID] = append(fetchRemote[domain][userID], deviceIDs...)
		}
	}
	return fetchRemote
}

// trackedDeviceLists returns those of the users whose all devices are asked for whose
// stored device list is complete and current. It was fetched in full and not marked
// stale since, and the user is still in a room with a local user, so that changes to
// it reach us. Any error counts as not tracked.
func (a *UserInternalAPI) trackedDeviceLists(
	ctx context.Context, domainToDeviceKeys map[string]map[string][]string,
) map[string]struct{} {
	var candidates []string
	for _, userToDeviceMap := range domainToDeviceKeys {
		for userID, deviceIDs := range userToDeviceMap {
			if len(deviceIDs) == 0 {
				candidates = append(candidates, userID)
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	fresh, err := a.KeyDatabase.FreshDeviceLists(ctx, candidates)
	if err != nil {
		util.GetLogger(ctx).WithError(err).Warn("Failed to query fresh device lists")
		return nil
	}
	if len(fresh) == 0 {
		return nil
	}
	var shared rsapi.QueryUsersSharingRoomWithLocalResponse
	if err = a.RSAPI.QueryUsersSharingRoomWithLocal(ctx, &rsapi.QueryUsersSharingRoomWithLocalRequest{UserIDs: fresh}, &shared); err != nil {
		util.GetLogger(ctx).WithError(err).Warn("Failed to query which users share a room with a local user")
		return nil
	}
	tracked := make(map[string]struct{}, len(shared.UserIDs))
	for _, userID := range shared.UserIDs {
		tracked[userID] = struct{}{}
	}
	return tracked
}

func (a *UserInternalAPI) queryRemoteKeys(
	ctx context.Context, timeout time.Duration, res *api.QueryKeysResponse,
	domainToDeviceKeys map[string]map[string][]string, domainToCrossSigningKeys map[string]map[string]struct{},
) (map[string]map[fclient.CrossSigningKeyPurpose]struct{}, map[string]struct{}) {
	resultCh := make(chan *fclient.RespQueryKeys, len(domainToDeviceKeys)+len(domainToCrossSigningKeys))
	federationCrossSigningKeys := make(map[string]map[fclient.CrossSigningKeyPurpose]struct{})
	refreshedDeviceLists := make(map[string]struct{})
	// allows us to wait until all federation servers have been poked
	var wg sync.WaitGroup
	// mutex for writing directly to res (e.g failures)
	var respMu sync.Mutex

	domains := map[string]struct{}{}
	for domain := range domainToDeviceKeys {
		if a.Config.Matrix.IsLocalServerName(spec.ServerName(domain)) {
			continue
		}
		domains[domain] = struct{}{}
	}
	for domain := range domainToCrossSigningKeys {
		if a.Config.Matrix.IsLocalServerName(spec.ServerName(domain)) {
			continue
		}
		domains[domain] = struct{}{}
	}
	wg.Add(len(domains))

	// fan out
	for domain := range domains {
		go a.queryRemoteKeysOnServer(
			ctx, domain, domainToDeviceKeys[domain], domainToCrossSigningKeys[domain],
			&wg, &respMu, timeout, resultCh, res, refreshedDeviceLists,
		)
	}

	// Close the result channel when the goroutines have quit so the for .. range exits
	go func() {
		wg.Wait()
		close(resultCh)
	}()

	processResult := func(result *fclient.RespQueryKeys) {
		respMu.Lock()
		defer respMu.Unlock()
		for userID, nest := range result.DeviceKeys {
			res.DeviceKeys[userID] = make(map[string]json.RawMessage)
			for deviceID, deviceKey := range nest {
				keyJSON, err := json.Marshal(deviceKey)
				if err != nil {
					continue
				}
				res.DeviceKeys[userID][deviceID] = keyJSON
			}
		}

		for userID, body := range result.MasterKeys {
			res.MasterKeys[userID] = body
			if federationCrossSigningKeys[userID] == nil {
				federationCrossSigningKeys[userID] = make(map[fclient.CrossSigningKeyPurpose]struct{})
			}
			federationCrossSigningKeys[userID][fclient.CrossSigningKeyPurposeMaster] = struct{}{}
		}

		for userID, body := range result.SelfSigningKeys {
			res.SelfSigningKeys[userID] = body
			if federationCrossSigningKeys[userID] == nil {
				federationCrossSigningKeys[userID] = make(map[fclient.CrossSigningKeyPurpose]struct{})
			}
			federationCrossSigningKeys[userID][fclient.CrossSigningKeyPurposeSelfSigning] = struct{}{}
		}
		// TODO: do we want to persist these somewhere now
		// that we have fetched them?
	}

	for result := range resultCh {
		processResult(result)
	}
	return federationCrossSigningKeys, refreshedDeviceLists
}

// queryKeysFromServer sends /keys/query unless the server failed recently.
// In that case it returns an error at once, so the caller falls back to cached
// keys and the client does not wait out the timeout again. The request context
// is the caller's, and its cancellation says nothing about the server. The
// federation context adds the timeout.
func (a *UserInternalAPI) queryKeysFromServer(
	ctx, fedCtx context.Context, serverName string, devKeys map[string][]string,
) (fclient.RespQueryKeys, error) {
	// Without time left the query cannot reach the server, so its failure would say
	// nothing about the server either.
	if err := fedCtx.Err(); err != nil {
		return fclient.RespQueryKeys{}, fmt.Errorf("no time left to query keys from %s: %w", serverName, err)
	}
	wait, ok := a.keyQueryBackoff.acquire(serverName)
	if !ok {
		return fclient.RespQueryKeys{}, fmt.Errorf("remote key queries to %s are backing off for another %s", serverName, wait.Round(time.Second))
	}
	resp, err := a.FedClient.QueryKeys(fedCtx, a.Config.Matrix.ServerName, spec.ServerName(serverName), devKeys)
	switch {
	case err == nil:
		a.keyQueryBackoff.success(serverName)
	case ctx.Err() == nil && isTransientKeyQueryError(err):
		a.keyQueryBackoff.failure(serverName)
	default:
		a.keyQueryBackoff.release(serverName)
	}
	return resp, err
}

// deviceListIsFresh reports whether the database holds a complete, current
// device list for the user. A refresh that is still in flight or failed is not
// fresh, so callers must keep the federation fallback for it.
func (a *UserInternalAPI) deviceListIsFresh(ctx context.Context, userID string) bool {
	fresh, err := a.KeyDatabase.FreshDeviceLists(ctx, []string{userID})
	if err != nil {
		logrus.WithError(err).WithField("user_id", userID).
			Warn("Failed to check whether the device list refresh completed")
		return false
	}
	return len(fresh) == 1
}

func (a *UserInternalAPI) queryRemoteKeysOnServer(
	ctx context.Context, serverName string, devKeys map[string][]string, crossSigningKeys map[string]struct{},
	wg *sync.WaitGroup, respMu *sync.Mutex, timeout time.Duration, resultCh chan<- *fclient.RespQueryKeys,
	res *api.QueryKeysResponse, refreshedDeviceLists map[string]struct{},
) {
	defer wg.Done()
	fedCtx, refreshCtx := ctx, ctx
	if timeout > 0 {
		var cancel, cancelRefresh context.CancelFunc
		fedCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
		// Waiting for device lists may take at most half of the time, for all users
		// together, so that the /keys/query fallback below can still be answered.
		refreshCtx, cancelRefresh = context.WithTimeout(ctx, timeout/2) //nolint:mnd
		defer cancelRefresh()
	}
	// for users who we do not have any knowledge about, try to start doing device list updates for them
	// by hitting /users/devices - otherwise fallback to /keys/query which has nicer bulk properties but
	// lack a stream ID.
	userIDsForAllDevices := map[string]struct{}{}
	crossSigningOnly := map[string]struct{}{}
	if devKeys == nil {
		// A domain may only be asked for cross-signing keys.
		devKeys = make(map[string][]string)
	}
	for userID, deviceIDs := range devKeys {
		if len(deviceIDs) == 0 {
			userIDsForAllDevices[userID] = struct{}{}
		}
	}
	for userID := range crossSigningKeys {
		if _, ok := devKeys[userID]; !ok {
			devKeys[userID] = []string{}
			crossSigningOnly[userID] = struct{}{}
		}
	}
	// for cross-signing keys, it's probably easier just to hit /keys/query if we aren't already doing
	// a device list update, so we'll populate those back into the /keys/query list if not
	for userID := range crossSigningKeys {
		if _, ok := devKeys[userID]; ok {
			if _, ok := userIDsForAllDevices[userID]; !ok {
				devKeys[userID] = []string{}
			}
		}
	}
	for userID := range userIDsForAllDevices {
		if _, ok := crossSigningOnly[userID]; ok {
			continue
		}
		err := a.Updater.ManualUpdate(refreshCtx, spec.ServerName(serverName), userID)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			entry := logrus.WithFields(logrus.Fields{
				logrus.ErrorKey: err,
				"user_id":       userID,
				"server":        serverName,
			})
			if errors.Is(err, context.DeadlineExceeded) {
				entry.Debug("No time left to update device lists for user, falling back to /keys/query")
			} else {
				entry.Error("Failed to manually update device lists for user, falling back to /keys/query")
			}
			// try to do it via /keys/query
			devKeys[userID] = []string{}
			continue
		}
		// refresh entries from DB: unlike remoteKeysFromDatabase we know we previously had no device info for this
		// user so the fact that we're populating all devices here isn't a problem so long as we have devices.
		err = a.populateResponseWithDeviceKeysFromDatabase(ctx, res, respMu, userID, nil)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			entry := logrus.WithFields(logrus.Fields{
				logrus.ErrorKey: err,
				"user_id":       userID,
				"server":        serverName,
			})
			if errors.Is(err, errDeviceKeysNotLocal) {
				entry.Debug("No device keys stored locally, falling back to /keys/query")
			} else {
				entry.Error("Failed to read device keys from the database after a manual update, falling back to /keys/query")
			}
			// try to do it via /keys/query
			devKeys[userID] = []string{}
			continue
		}
		// ManualUpdate only marks the list stale and wakes a worker; it does not
		// prove the fetch completed. Keep the /keys/query request unless the
		// database now reports the list fresh. In particular, keep the
		// cross-signing request so a stale copy is not treated as authoritative.
		if a.deviceListIsFresh(ctx, userID) {
			respMu.Lock()
			refreshedDeviceLists[userID] = struct{}{}
			respMu.Unlock()
			// The completed device-list fetch also returns the user's
			// cross-signing keys. The caller re-reads them from the database
			// after this query completes.
			delete(crossSigningKeys, userID)
			delete(devKeys, userID)
		}
	}
	if len(devKeys) == 0 {
		return
	}
	queryKeysResp, err := a.queryKeysFromServer(ctx, fedCtx, serverName, devKeys)
	if err == nil {
		resultCh <- &queryKeysResp
		return
	}
	respMu.Lock()
	res.Failures[serverName] = map[string]any{
		"message": err.Error(),
	}
	respMu.Unlock()

	// last ditch, use the cache only. This is good for when clients hit /keys/query and the remote server
	// is down, better to return something than nothing at all. Clients can know about the failure by
	// inspecting the failures map though so they can know it's a cached response.
	for userID, dkeys := range devKeys {
		// drop the error as it's already a failure at this point
		_ = a.populateResponseWithDeviceKeysFromDatabase(ctx, res, respMu, userID, dkeys)
	}

	// Sytest expects no failures, if we still could retrieve keys, e.g. from local cache
	respMu.Lock()
	if len(res.DeviceKeys) > 0 {
		delete(res.Failures, serverName)
	}
	respMu.Unlock()
}

// errDeviceKeysNotLocal reports that the database has no, or fewer than the
// requested, device keys, so the caller has to fall back to the remote server.
// It is an expected result rather than a database failure.
var errDeviceKeysNotLocal = errors.New("device keys not available locally")

func (a *UserInternalAPI) populateResponseWithDeviceKeysFromDatabase(
	ctx context.Context, res *api.QueryKeysResponse, respMu *sync.Mutex, userID string, deviceIDs []string,
) error {
	keys, err := a.KeyDatabase.DeviceKeysForUser(ctx, userID, deviceIDs, false)
	// if we can't query the db or there are fewer keys than requested, fetch from remote.
	if err != nil {
		return fmt.Errorf("DeviceKeysForUser %s %v failed: %w", userID, deviceIDs, err)
	}
	if len(keys) < len(deviceIDs) {
		return fmt.Errorf("DeviceKeysForUser %s returned fewer devices than requested, falling back to remote: %w", userID, errDeviceKeysNotLocal)
	}
	if len(deviceIDs) == 0 && len(keys) == 0 {
		return fmt.Errorf("DeviceKeysForUser %s returned no keys but wanted all keys, falling back to remote: %w", userID, errDeviceKeysNotLocal)
	}
	respMu.Lock()
	if res.DeviceKeys[userID] == nil {
		res.DeviceKeys[userID] = make(map[string]json.RawMessage)
	}
	respMu.Unlock()

	for _, key := range keys {
		if len(key.KeyJSON) == 0 {
			continue // ignore deleted keys
		}
		// inject the display name
		var sjsonErr error
		key.KeyJSON, sjsonErr = sjson.SetBytes(key.KeyJSON, "unsigned", struct {
			DisplayName string `json:"device_display_name,omitempty"`
		}{key.DisplayName})
		if sjsonErr != nil {
			logrus.WithError(sjsonErr).WithField("device_id", key.DeviceID).Warn("failed to inject display name into device key JSON")
		}
		respMu.Lock()
		res.DeviceKeys[userID][key.DeviceID] = key.KeyJSON
		respMu.Unlock()
	}
	return nil
}

// lockLocalDeviceKeys locks the device keys of a local user until the returned
// function is called. Hold it from reading keys to announcing them if they are stored
// again in between: otherwise a device which is deleted meanwhile comes back, and other
// servers can be told of the changes in the wrong order.
func (a *UserInternalAPI) lockLocalDeviceKeys(userID string) (unlock func()) {
	value, _ := a.localDeviceKeys.LoadOrStore(userID, &sync.Mutex{})
	mu, ok := value.(*sync.Mutex)
	if !ok {
		panic(fmt.Sprintf("unexpected type %T", value))
	}
	mu.Lock()
	return mu.Unlock
}

func (a *UserInternalAPI) uploadLocalDeviceKeys(ctx context.Context, req *api.PerformUploadKeysRequest, res *api.PerformUploadKeysResponse) {
	defer a.lockLocalDeviceKeys(req.UserID)()

	// get a list of devices from the user API that actually exist, as
	// we won't store keys for devices that don't exist
	uapidevices := &api.QueryDevicesResponse{}
	if err := a.QueryDevices(ctx, &api.QueryDevicesRequest{UserID: req.UserID}, uapidevices); err != nil {
		res.Error = &api.KeyError{
			Err: err.Error(),
		}
		return
	}
	if !uapidevices.UserExists {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("user %q does not exist", req.UserID),
		}
		return
	}
	existingDeviceMap := make(map[string]struct{}, len(uapidevices.Devices))
	for _, key := range uapidevices.Devices {
		existingDeviceMap[key.ID] = struct{}{}
	}

	// Get all of the user existing device keys so we can check for changes.
	existingKeys, err := a.KeyDatabase.DeviceKeysForUser(ctx, req.UserID, nil, true)
	if err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("failed to query existing device keys: %s", err.Error()),
		}
		return
	}

	// Work out whether we have device keys in the keyserver for devices that
	// no longer exist in the user API. This is mostly an exercise to ensure
	// that we keep some integrity between the two.
	var toClean []gomatrixserverlib.KeyID
	for _, k := range existingKeys {
		if _, ok := existingDeviceMap[k.DeviceID]; !ok {
			toClean = append(toClean, gomatrixserverlib.KeyID(k.DeviceID))
		}
	}

	if len(toClean) > 0 {
		if err = a.KeyDatabase.DeleteDeviceKeys(ctx, req.UserID, toClean); err != nil {
			logrus.WithField("user_id", req.UserID).WithError(err).Errorf("Failed to clean up %d stale keyserver device key entries", len(toClean))
		} else {
			logrus.WithField("user_id", req.UserID).Debugf("Cleaned up %d stale keyserver device key entries", len(toClean))
		}
	}

	var keysToStore []api.DeviceMessage

	if req.OnlyDisplayNameUpdates {
		for _, existingKey := range existingKeys {
			for _, newKey := range req.DeviceKeys {
				switch {
				case existingKey.UserID != newKey.UserID:
					continue
				case existingKey.DeviceID != newKey.DeviceID:
					continue
				case existingKey.DisplayName != newKey.DisplayName:
					existingKey.DisplayName = newKey.DisplayName
				}
			}
			keysToStore = append(keysToStore, existingKey)
		}
	} else {
		// assert that the user ID / device ID are not lying for each key
		for _, key := range req.DeviceKeys {
			var serverName spec.ServerName
			_, serverName, err = gomatrixserverlib.SplitID('@', key.UserID)
			if err != nil {
				continue // ignore invalid users
			}
			if !a.Config.Matrix.IsLocalServerName(serverName) {
				continue // ignore remote users
			}
			if len(key.KeyJSON) == 0 {
				keysToStore = append(keysToStore, key.WithStreamID(0))
				continue // deleted keys don't need sanity checking
			}
			// check that the device in question actually exists in the user
			// API before we try and store a key for it
			if _, ok := existingDeviceMap[key.DeviceID]; !ok {
				continue
			}
			gotUserID := gjson.GetBytes(key.KeyJSON, "user_id").Str
			gotDeviceID := gjson.GetBytes(key.KeyJSON, "device_id").Str
			if gotUserID == key.UserID && gotDeviceID == key.DeviceID {
				keysToStore = append(keysToStore, key.WithStreamID(0))
				continue
			}

			res.KeyError(key.UserID, key.DeviceID, &api.KeyError{
				Err: fmt.Sprintf(
					"user_id or device_id mismatch: users: %s - %s, devices: %s - %s",
					gotUserID, key.UserID, gotDeviceID, key.DeviceID,
				),
			})
		}
	}

	// Prepare announcements before committing. Otherwise an identical retry
	// after a lookup failure would see no change and skip the announcement.
	var indices []int
	var announcements []api.DeviceMessage
	if !req.FromRegistration {
		indices = changedDeviceKeyIndices(existingKeys, keysToStore, req.OnlyDisplayNameUpdates)
		announcements, err = a.KeyDatabase.WithDeviceSignatures(ctx, deviceKeysAt(keysToStore, indices))
		if err != nil {
			res.Error = &api.KeyError{Err: fmt.Sprintf("failed to load device signatures: %s", err)}
			return
		}
	}

	err = a.KeyDatabase.StoreLocalDeviceKeys(ctx, keysToStore)
	if err != nil {
		res.Error = &api.KeyError{
			Err: fmt.Sprintf("failed to store device keys: %s", err.Error()),
		}
		return
	}

	// If the request does _not_ come right after registering an account
	// inform downstream components. However, we're fine with just creating the
	// database entries above in other cases. The keys are already committed, so
	// don't let a client disconnect suppress the announcement to other servers.
	if !req.FromRegistration {
		if updater := a.Updater; updater != nil {
			noteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitAnnouncementTimeout)
			noteErr := updater.NoteLocalDeviceChange(noteCtx, req.UserID)
			cancel()
			if noteErr != nil {
				util.GetLogger(ctx).WithError(noteErr).Warn("Failed to note local device change; retrying")
				a.retryPostCommitAnnouncement(ctx, req.UserID, "note local device change", func(retryCtx context.Context) error {
					if err := updater.NoteLocalDeviceChange(retryCtx, req.UserID); err != nil {
						return err
					}
					// A room may have finished resync before the retry could
					// record it. Publish again to its now-known servers.
					return a.announceCurrentDeviceKeys(retryCtx, req.UserID)
				})
			}
		}
		for i, index := range indices {
			announcements[i].StreamID = keysToStore[index].StreamID
		}
		err = a.KeyChangeProducer.ProduceSignedKeyChanges(ctx, announcements)
		if err != nil {
			util.GetLogger(ctx).Errorf("Failed to emitDeviceKeyChanges: %s", err)
			a.retryPostCommitAnnouncement(ctx, req.UserID, "announce device key changes", func(retryCtx context.Context) error {
				return a.announceCurrentDeviceKeys(retryCtx, req.UserID)
			})
		}
	}
}

// Bounds and backoff for detached post-commit announcements, so a stalled
// backend releases the upload's device-key lock and the device-list updater's
// locks within a finite time.
const (
	postCommitAnnouncementTimeout = 10 * time.Second
	postCommitRetryInitialDelay   = 100 * time.Millisecond
	postCommitRetryMaxDelay       = 5 * time.Second
	postCommitRetryBackoff        = 2
	maxPostCommitRetriesNoProcess = 5
)

// retryPostCommitAnnouncement retries an announcement that failed after the
// key change committed. The keys are already stored, so an identical client
// retry is a no-op and cannot recreate the announcement; keep retrying with
// bounded per-attempt contexts until it succeeds or the process stops.
func (a *UserInternalAPI) retryPostCommitAnnouncement(callerCtx context.Context, userID, name string, announce func(context.Context) error) {
	key := userID + "\x00" + name
	a.postCommitRetryMu.Lock()
	if a.postCommitRetries == nil {
		a.postCommitRetries = make(map[string]uint64)
	}
	generation, running := a.postCommitRetries[key]
	a.postCommitRetries[key] = generation + 1
	a.postCommitRetryMu.Unlock()
	if running {
		return
	}
	parent := context.WithoutCancel(callerCtx)
	hasProcess := false
	if a.Updater != nil && a.Updater.process != nil {
		parent = a.Updater.process.Context() //nolint:contextcheck // must outlive the request
		hasProcess = true
	}
	logger := util.GetLogger(parent)
	go func() {
		delay := postCommitRetryInitialDelay
		for attempt := 0; ; attempt++ {
			if !hasProcess && attempt >= maxPostCommitRetriesNoProcess {
				a.postCommitRetryMu.Lock()
				if a.postCommitRetries[key] != generation {
					// A newer committed change arrived during this retry run.
					// Give it its own attempts before giving up.
					a.postCommitRetryMu.Unlock()
					attempt = -1
					delay = postCommitRetryInitialDelay
					continue
				}
				delete(a.postCommitRetries, key)
				a.postCommitRetryMu.Unlock()
				logger.Errorf("Failed to %s after %d attempts", name, attempt)
				return
			}
			if attempt > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-parent.Done():
					timer.Stop()
					a.postCommitRetryMu.Lock()
					delete(a.postCommitRetries, key)
					a.postCommitRetryMu.Unlock()
					return
				case <-timer.C:
				}
				delay = min(delay*postCommitRetryBackoff, postCommitRetryMaxDelay)
			}
			if parent.Err() != nil {
				a.postCommitRetryMu.Lock()
				delete(a.postCommitRetries, key)
				a.postCommitRetryMu.Unlock()
				return
			}
			a.postCommitRetryMu.Lock()
			generation = a.postCommitRetries[key]
			a.postCommitRetryMu.Unlock()
			ctx, cancel := context.WithTimeout(parent, postCommitAnnouncementTimeout)
			err := announce(ctx)
			cancel()
			if err == nil {
				a.postCommitRetryMu.Lock()
				if a.postCommitRetries[key] == generation {
					delete(a.postCommitRetries, key)
					a.postCommitRetryMu.Unlock()
					return
				}
				a.postCommitRetryMu.Unlock()
				continue
			}
			logger.WithError(err).Warnf("Failed to %s; retrying", name)
		}
	}()
}

// announceCurrentDeviceKeys announces the user's current device keys, so a
// retry after a failed post-commit announcement does not publish stale keys
// when a newer upload for the same user has already committed.
func (a *UserInternalAPI) announceCurrentDeviceKeys(ctx context.Context, userID string) error {
	unlock := a.lockLocalDeviceKeys(userID)
	defer unlock()
	keys, err := a.KeyDatabase.DeviceKeysForUser(ctx, userID, nil, true)
	if err != nil {
		return fmt.Errorf("querying device keys for announcement: %w", err)
	}
	if len(keys) == 0 {
		return nil
	}
	signed, err := a.KeyDatabase.WithDeviceSignatures(ctx, keys)
	if err != nil {
		return fmt.Errorf("loading device signatures for announcement: %w", err)
	}
	return a.KeyChangeProducer.ProduceSignedKeyChanges(ctx, signed)
}

func (a *UserInternalAPI) uploadOneTimeAndFallbackKeys(ctx context.Context, req *api.PerformUploadKeysRequest, res *api.PerformUploadKeysResponse) {
	if req.UserID == "" {
		res.Error = &api.KeyError{
			Err: "user ID  missing",
		}
	}

	for _, key := range req.OneTimeKeys {
		// grab existing keys based on (user/device/algorithm/key ID)
		keyIDsWithAlgorithms := make([]string, len(key.KeyJSON))
		i := 0
		for keyIDWithAlgo := range key.KeyJSON {
			keyIDsWithAlgorithms[i] = keyIDWithAlgo
			i++
		}
		existingKeys, err := a.KeyDatabase.ExistingOneTimeKeys(ctx, req.UserID, req.DeviceID, keyIDsWithAlgorithms)
		if err != nil {
			res.KeyError(req.UserID, req.DeviceID, &api.KeyError{
				Err: "failed to query existing one-time keys: " + err.Error(),
			})
			continue
		}
		for keyIDWithAlgo := range existingKeys {
			// if keys exist and the JSON doesn't match, error out as the key already exists
			if !bytes.Equal(existingKeys[keyIDWithAlgo], key.KeyJSON[keyIDWithAlgo]) {
				res.KeyError(req.UserID, req.DeviceID, &api.KeyError{
					Err: fmt.Sprintf("%s device %s: algorithm / key ID %s one-time key already exists", req.UserID, req.DeviceID, keyIDWithAlgo),
				})
				continue
			}
		}
		// store one-time keys
		counts, err := a.KeyDatabase.StoreOneTimeKeys(ctx, key)
		if err != nil {
			res.KeyError(req.UserID, req.DeviceID, &api.KeyError{
				Err: fmt.Sprintf("%s device %s : failed to store one-time keys: %s", req.UserID, req.DeviceID, err.Error()),
			})
			continue
		}
		// collect counts
		res.OneTimeKeyCounts = append(res.OneTimeKeyCounts, *counts)
	}
	if len(req.FallbackKeys) > 0 {
		for _, key := range req.FallbackKeys {
			unused, err := a.KeyDatabase.StoreFallbackKeys(ctx, key)
			if err != nil {
				res.KeyError(req.UserID, req.DeviceID, &api.KeyError{
					Err: fmt.Sprintf("%s device %s : failed to store fallback keys: %s", req.UserID, req.DeviceID, err.Error()),
				})
				continue
			}
			// collect counts
			res.FallbackKeysUnusedAlgorithms = unused
		}
	}
}

func emitDeviceKeyChanges(producer KeyChangeProducer, existing, new []api.DeviceMessage, onlyUpdateDisplayName bool) error {
	return producer.ProduceKeyChanges(deviceKeysAt(new, changedDeviceKeyIndices(existing, new, onlyUpdateDisplayName)))
}

func deviceKeysAt(keys []api.DeviceMessage, indices []int) []api.DeviceMessage {
	result := make([]api.DeviceMessage, len(indices))
	for i, index := range indices {
		result[i] = keys[index]
	}
	return result
}

func changedDeviceKeyIndices(existing, new []api.DeviceMessage, onlyUpdateDisplayName bool) []int {
	var indices []int
	for i, newKey := range new {
		if onlyUpdateDisplayName {
			indices = append(indices, i)
			continue
		}
		exists := false
		for _, existingKey := range existing {
			// Do not treat the absence of keys as equal, or else we will not emit key changes
			// when users delete devices which never had a key to begin with as both KeyJSONs are nil.
			if existingKey.DeviceKeysEqual(&newKey) {
				exists = true
				break
			}
		}
		if !exists {
			indices = append(indices, i)
		}
	}
	return indices
}
