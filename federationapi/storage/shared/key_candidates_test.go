package shared

import (
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
)

func TestAppendKeyCandidateRetirementIsOrderIndependent(t *testing.T) {
	lookup := gomatrixserverlib.PublicKeyLookupRequest{ServerName: "example.org", KeyID: "ed25519:test"}
	retired := gomatrixserverlib.PublicKeyLookupResult{
		VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes{1, 2, 3}},
		ExpiredTS: spec.Timestamp(200),
	}

	// An active body may have been retained before the retirement was known.
	// It must not extend eligibility past the retirement, even when its own
	// validity reaches further.
	for _, activeValidUntil := range []spec.Timestamp{100, 300} {
		active := gomatrixserverlib.PublicKeyLookupResult{
			VerifyKey:    gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes{1, 2, 3}},
			ValidUntilTS: activeValidUntil,
		}
		for _, order := range [][]gomatrixserverlib.PublicKeyLookupResult{
			{active, retired}, {retired, active},
		} {
			candidates := make(map[gomatrixserverlib.PublicKeyLookupRequest][]gomatrixserverlib.PublicKeyLookupResult)
			for _, candidate := range order {
				appendKeyCandidate(candidates, lookup, candidate)
			}
			require.Len(t, candidates[lookup], 1)
			require.Equal(t, spec.Timestamp(200), candidates[lookup][0].ExpiredTS)
			require.Equal(t, gomatrixserverlib.PublicKeyNotValid, candidates[lookup][0].ValidUntilTS)
			require.False(t, candidates[lookup][0].WasValidAt(spec.Timestamp(250), gomatrixserverlib.NoStrictValidityCheck),
				"an active copy must not reactivate a retired key")
		}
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
