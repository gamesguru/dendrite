package internal

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
)

type keyDocumentClient struct {
	fclient.FederationClient
	document []byte
}

func (c keyDocumentClient) DoRequestAndParseResponse(_ context.Context, _ *http.Request, result any) error {
	return json.Unmarshal(c.document, result)
}

// Fetched keys enter the event verification cache, so a response must name the
// requested server and be signed by the keys it publishes.
func TestDirectKeyFetchRequiresServerNameAndSelfSignature(t *testing.T) {
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	_, otherPrivate, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	document := func(server spec.ServerName, signer ed25519.PrivateKey) []byte {
		unsigned, err := json.Marshal(gomatrixserverlib.ServerKeyFields{
			ServerName:   server,
			ValidUntilTS: spec.AsTimestamp(time.Now().Add(-time.Hour)),
			VerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.VerifyKey{
				"ed25519:1": {Key: spec.Base64Bytes(public)},
			},
		})
		require.NoError(t, err)
		if signer == nil {
			return unsigned
		}
		signed, err := gomatrixserverlib.SignJSON(string(server), "ed25519:1", signer, unsigned)
		require.NoError(t, err)
		return signed
	}
	for name, tc := range map[string]struct {
		document []byte
		ok       bool
	}{
		"self-signed, even if expired": {document("remote.test", private), true},
		"another server's name":        {document("victim.test", private), false},
		"unsigned":                     {document("remote.test", nil), false},
		"signed with another key":      {document("remote.test", otherPrivate), false},
	} {
		t.Run(name, func(t *testing.T) {
			a := FederationInternalAPI{federation: keyDocumentClient{document: tc.document}}
			_, err := a.fetchServerKeysDirectlyUncoalesced(t.Context(), "remote.test")
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestServerKeyFetchBackoffIsBounded(t *testing.T) {
	a := FederationInternalAPI{}
	for i := range maxServerKeyFetchBackoffEntries + 10 {
		a.recordServerKeyFetchFailure(spec.ServerName(fmt.Sprintf("s%d.test", i)))
	}
	require.Len(t, a.serverKeyFetchBackoff, maxServerKeyFetchBackoffEntries)
}

func TestServerKeyFetchBackoffEvictsEarliestAndRefreshesInPlace(t *testing.T) {
	a := FederationInternalAPI{serverKeyFetchBackoff: make(map[spec.ServerName]time.Time, maxServerKeyFetchBackoffEntries)}
	now := time.Now()
	for i := 0; i < maxServerKeyFetchBackoffEntries; i++ {
		a.serverKeyFetchBackoff[spec.ServerName(fmt.Sprintf("s%d.test", i))] = now.Add(time.Hour + time.Duration(i)*time.Second)
	}
	existing := spec.ServerName("s1.test")
	previousDeadline := a.serverKeyFetchBackoff[existing]
	a.recordServerKeyFetchFailure(existing)
	require.Len(t, a.serverKeyFetchBackoff, maxServerKeyFetchBackoffEntries)
	require.NotEqual(t, previousDeadline, a.serverKeyFetchBackoff[existing])
	require.Contains(t, a.serverKeyFetchBackoff, spec.ServerName("s2.test"))

	delete(a.serverKeyFetchBackoff, existing)
	earliest := spec.ServerName("earliest.test")
	latest := spec.ServerName("latest.test")
	a.serverKeyFetchBackoff[earliest] = now.Add(time.Minute)
	a.serverKeyFetchBackoff[latest] = now.Add(2 * time.Hour)
	a.recordServerKeyFetchFailure("new.test")
	require.NotContains(t, a.serverKeyFetchBackoff, earliest)
	require.Contains(t, a.serverKeyFetchBackoff, latest)
}

type recordingKeyDatabase struct {
	gomatrixserverlib.KeyDatabase
	stored map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult
}

func (d *recordingKeyDatabase) StoreKeys(_ context.Context, keys map[gomatrixserverlib.PublicKeyLookupRequest]gomatrixserverlib.PublicKeyLookupResult) error {
	d.stored = keys
	return nil
}

func TestStoreFetchedKeysClampsValidityAndKeepsRetiredKeysRetired(t *testing.T) {
	db := &recordingKeyDatabase{}
	a := FederationInternalAPI{keyRing: &gomatrixserverlib.KeyRing{KeyDatabase: db}}
	a.storeFetchedKeys(t.Context(), &gomatrixserverlib.ServerKeys{ServerKeyFields: gomatrixserverlib.ServerKeyFields{
		ServerName:    "remote.test",
		ValidUntilTS:  spec.AsTimestamp(time.Now().Add(30 * 24 * time.Hour)),
		VerifyKeys:    map[gomatrixserverlib.KeyID]gomatrixserverlib.VerifyKey{"ed25519:new": {}, "ed25519:both": {}},
		OldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{"ed25519:both": {}},
	}})
	get := func(id gomatrixserverlib.KeyID) gomatrixserverlib.PublicKeyLookupResult {
		return db.stored[gomatrixserverlib.PublicKeyLookupRequest{ServerName: "remote.test", KeyID: id}]
	}
	require.LessOrEqual(t, get("ed25519:new").ValidUntilTS, spec.AsTimestamp(time.Now().Add(maxKeyValidity)))
	require.Equal(t, spec.Timestamp(1), get("ed25519:both").ExpiredTS)
}
