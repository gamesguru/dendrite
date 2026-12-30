// Copyright 2024 New Vector Ltd.
// Copyright 2021 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package types

import (
	"encoding/json"
	"errors"
	"math"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
)

const (
	// OffsetNewest tells e.g. the database to get the most current data.
	OffsetNewest int64 = math.MaxInt64
	// OffsetOldest tells e.g. the database to get the oldest data.
	OffsetOldest int64 = 0
)

// KeyTypePurposeToInt maps a purpose to an integer, which is used in the
// database to reduce the amount of space taken up by this column.
var KeyTypePurposeToInt = map[fclient.CrossSigningKeyPurpose]int16{
	fclient.CrossSigningKeyPurposeMaster:      1,
	fclient.CrossSigningKeyPurposeSelfSigning: 2, //nolint:mnd
	fclient.CrossSigningKeyPurposeUserSigning: 3, //nolint:mnd
}

// KeyTypeIntToPurpose maps an integer to a purpose, which is used in the
// database to reduce the amount of space taken up by this column.
var KeyTypeIntToPurpose = map[int16]fclient.CrossSigningKeyPurpose{
	1: fclient.CrossSigningKeyPurposeMaster,
	2: fclient.CrossSigningKeyPurposeSelfSigning,
	3: fclient.CrossSigningKeyPurposeUserSigning,
}

// Map of purpose -> public key.
type CrossSigningKeyMap map[fclient.CrossSigningKeyPurpose]spec.Base64Bytes

// Map of user ID -> key ID -> signature.
type CrossSigningSigMap map[string]map[gomatrixserverlib.KeyID]spec.Base64Bytes

// AddToJSON returns the signed JSON object with these signatures added to it. All
// other fields are kept, known or not, as the signatures cover them too.
func (m CrossSigningSigMap) AddToJSON(object []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(object, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("not a JSON object")
	}
	var signatures map[string]map[gomatrixserverlib.KeyID]json.RawMessage
	if existing, ok := fields["signatures"]; ok {
		if err := json.Unmarshal(existing, &signatures); err != nil {
			return nil, err
		}
	}
	if signatures == nil { // absent or null
		signatures = make(map[string]map[gomatrixserverlib.KeyID]json.RawMessage, len(m))
	}
	for userID, forUser := range m {
		if signatures[userID] == nil {
			signatures[userID] = make(map[gomatrixserverlib.KeyID]json.RawMessage, len(forUser))
		}
		for keyID, sig := range forUser {
			encoded, err := json.Marshal(sig)
			if err != nil {
				return nil, err
			}
			signatures[userID][keyID] = encoded
		}
	}
	var err error
	if fields["signatures"], err = json.Marshal(signatures); err != nil {
		return nil, err
	}
	return json.Marshal(fields)
}
