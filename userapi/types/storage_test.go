// Copyright 2026 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package types

import (
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
)

func TestCrossSigningSigMapAddToJSON(t *testing.T) {
	sigs := CrossSigningSigMap{"@a:test": map[gomatrixserverlib.KeyID]spec.Base64Bytes{"ed25519:self": []byte("new")}}
	for name, tc := range map[string]struct{ in, want string }{
		"keeps other signatures and unknown fields": {
			in:   `{"dehydrated":true,"signatures":{"@a:test":{"ed25519:DEV":"b2xk"},"@b:test":{"ed25519:X":"b2xk"}}}`,
			want: `{"dehydrated":true,"signatures":{"@a:test":{"ed25519:DEV":"b2xk","ed25519:self":"bmV3"},"@b:test":{"ed25519:X":"b2xk"}}}`,
		},
		"no signatures":   {in: `{"device_id":"DEV"}`, want: `{"device_id":"DEV","signatures":{"@a:test":{"ed25519:self":"bmV3"}}}`},
		"null signatures": {in: `{"signatures":null}`, want: `{"signatures":{"@a:test":{"ed25519:self":"bmV3"}}}`},
		"null user":       {in: `{"signatures":{"@a:test":null}}`, want: `{"signatures":{"@a:test":{"ed25519:self":"bmV3"}}}`},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := sigs.AddToJSON([]byte(tc.in))
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(got))
		})
	}
	for _, malformed := range []string{``, `null`, `[]`, `{"signatures":"text"}`, `{"signatures":{"@a:test":[]}}`} {
		_, err := sigs.AddToJSON([]byte(malformed))
		require.Error(t, err, malformed)
	}
}
