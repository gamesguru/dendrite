package shared

import (
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
)

func TestAppendKeyCandidateExpiryMergeIsOrderIndependent(t *testing.T) {
	lookup := gomatrixserverlib.PublicKeyLookupRequest{ServerName: "example.org", KeyID: "ed25519:test"}
	active := gomatrixserverlib.PublicKeyLookupResult{
		VerifyKey:    gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes{1, 2, 3}},
		ValidUntilTS: 100,
	}
	retired := gomatrixserverlib.PublicKeyLookupResult{
		VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes{1, 2, 3}},
		ExpiredTS: spec.Timestamp(200),
	}

	for _, order := range [][]gomatrixserverlib.PublicKeyLookupResult{
		{active, retired}, {retired, active},
	} {
		candidates := make(map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult)
		for _, candidate := range order {
			appendKeyCandidate(candidates, lookup, candidate)
		}
		require.Len(t, candidates[lookup], 1)
		require.Equal(t, gomatrixserverlib.PublicKeyNotExpired, candidates[lookup][0].ExpiredTS)
		require.Equal(t, spec.Timestamp(200), candidates[lookup][0].ValidUntilTS)
	}
}

func TestAppendKeyCandidateKeepsDifferentBodiesSeparate(t *testing.T) {
	lookup := gomatrixserverlib.PublicKeyLookupRequest{ServerName: "example.org", KeyID: "ed25519:test"}
	candidates := make(map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult)
	appendKeyCandidate(candidates, lookup, gomatrixserverlib.PublicKeyLookupResult{
		VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes{1}},
	})
	appendKeyCandidate(candidates, lookup, gomatrixserverlib.PublicKeyLookupResult{
		VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes{2}},
	})
	require.Len(t, candidates[lookup], 2)
}
