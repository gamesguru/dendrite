// Copyright 2024 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared

import (
	"bytes"
	"context"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
)

// FetchKeyCandidates implements gomatrixserverlib.KeyCandidateFetcher. It
// returns every retained body for each requested key ID so the key ring can
// trial-verify an event signature after the current body fails.
func (d *Database) FetchKeyCandidates(
	ctx context.Context, requests map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp,
) (map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult, error) {
	byServer := make(map[spec.ServerName][]gomatrixserverlib.KeyID)
	for request := range requests {
		found := false
		for _, id := range byServer[request.ServerName] {
			if id == request.KeyID {
				found = true
				break
			}
		}
		if !found {
			byServer[request.ServerName] = append(byServer[request.ServerName], request.KeyID)
		}
	}

	candidates := make(map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult)
	for serverName, keyIDs := range byServer {
		payloads, _, err := d.GetNotaryKeyHistory(ctx, serverName, keyIDs, 0, "")
		if err != nil {
			return nil, err
		}
		for _, payload := range payloads {
			for _, keyID := range keyIDs {
				lookup := gomatrixserverlib.PublicKeyLookupRequest{ServerName: serverName, KeyID: keyID}
				if key, ok := payload.VerifyKeys[keyID]; ok {
					appendKeyCandidate(candidates, lookup, gomatrixserverlib.PublicKeyLookupResult{
						VerifyKey:    key,
						ExpiredTS:    gomatrixserverlib.PublicKeyNotExpired,
						ValidUntilTS: payload.ValidUntilTS,
					})
				}
				if key, ok := payload.OldVerifyKeys[keyID]; ok {
					appendKeyCandidate(candidates, lookup, gomatrixserverlib.PublicKeyLookupResult{
						VerifyKey:    key.VerifyKey,
						ExpiredTS:    key.ExpiredTS,
						ValidUntilTS: gomatrixserverlib.PublicKeyNotValid,
					})
				}
			}
		}
		serverRequests := requestsForServer(requests, serverName)
		// Bodies learned directly from the origin are retained here even when
		// the notary tables never saw their complete payload.
		bodies, err := d.ServerSigningKeys.BulkSelectServerKeyBodies(ctx, nil, serverRequests)
		if err != nil {
			return nil, err
		}
		for lookup, results := range bodies {
			for _, result := range results {
				appendKeyCandidate(candidates, lookup, result)
			}
		}
		// The key cache may also hold the current directly fetched body.
		current, err := d.FetchKeys(ctx, serverRequests)
		if err != nil {
			return nil, err
		}
		for lookup, result := range current {
			appendKeyCandidate(candidates, lookup, result)
		}
	}
	return candidates, nil
}

func requestsForServer(
	requests map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp, serverName spec.ServerName,
) map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp {
	filtered := make(map[gomatrixserverlib.PublicKeyLookupRequest]spec.Timestamp)
	for request, atTS := range requests {
		if request.ServerName == serverName {
			filtered[request] = atTS
		}
	}
	return filtered
}

func appendKeyCandidate(
	candidates map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult,
	lookup gomatrixserverlib.PublicKeyLookupRequest,
	result gomatrixserverlib.PublicKeyLookupResult,
) {
	existing := candidates[lookup]
	for i := range existing {
		if !bytes.Equal(existing[i].Key, result.Key) {
			continue
		}
		// Merge same-material bodies into the union of their eligibility so
		// the result does not depend on append order. ExpiredTS == 0 marks an
		// active body; otherwise ValidUntilTS is the body's expiry bound.
		incomingExpired := result.ExpiredTS != gomatrixserverlib.PublicKeyNotExpired
		existingExpired := existing[i].ExpiredTS != gomatrixserverlib.PublicKeyNotExpired
		switch {
		case !incomingExpired && !existingExpired:
			if result.ValidUntilTS > existing[i].ValidUntilTS {
				existing[i].ValidUntilTS = result.ValidUntilTS
			}
		case !incomingExpired:
			// Existing body is retired but the incoming document still makes
			// it active; keep whichever bound reaches further.
			if result.ValidUntilTS > existing[i].ExpiredTS {
				existing[i].ValidUntilTS = result.ValidUntilTS
			} else {
				existing[i].ValidUntilTS = existing[i].ExpiredTS
			}
			existing[i].ExpiredTS = gomatrixserverlib.PublicKeyNotExpired
		case !existingExpired:
			// Existing body is active; extend its bound to the incoming expiry
			// instead of discarding the eligibility it already grants.
			if result.ExpiredTS > existing[i].ValidUntilTS {
				existing[i].ValidUntilTS = result.ExpiredTS
			}
		default:
			// Both documents retire the body; the later expiry is the more
			// permissive bound.
			if result.ExpiredTS > existing[i].ExpiredTS {
				existing[i].ExpiredTS = result.ExpiredTS
			}
			existing[i].ValidUntilTS = gomatrixserverlib.PublicKeyNotValid
		}
		candidates[lookup] = existing
		return
	}
	candidates[lookup] = append(existing, result)
}
