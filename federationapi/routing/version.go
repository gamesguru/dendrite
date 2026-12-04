// Copyright 2017-2024 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"net/http"

	"github.com/matrix-org/util"

	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/reconciliation"
)

type version struct {
	Server           server          `json:"server"`
	UnstableFeatures map[string]bool `json:"unstable_features,omitempty"`
}

type server struct {
	Version string `json:"version"`
	Name    string `json:"name"`
}

// Version returns the server version and the unstable federation features
// this server supports. MSC4499 historical key bodies are always served; the
// MSC4521 digest profile is advertised only when the deployment enabled it.
func Version(msc4521 bool) util.JSONResponse {
	v := &version{
		Server: server{
			Name:    "Dendrite",
			Version: internal.VersionString(),
		},
		UnstableFeatures: map[string]bool{
			"tk.nutra.msc4499": true,
		},
	}
	if msc4521 {
		v.UnstableFeatures["tk.nutra.msc4521.digest."+reconciliation.DigestType] = true
		v.UnstableFeatures["tk.nutra.msc0501.reconciliation"] = true
		// The MSC4521 name the reconciliation endpoints will move to.
		v.UnstableFeatures["tk.nutra.msc4521.reconciliation"] = true
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: v,
	}
}
