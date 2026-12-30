// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package mediaapi

import (
	"context"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/sirupsen/logrus"

	fsAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/ownership"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/mediaapi/routing"
	"codefloe.com/pat-s/zendrite/mediaapi/storage"
	"codefloe.com/pat-s/zendrite/mediaapi/storage/filestore"
	rsAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// AddPublicRoutes sets up and registers HTTP handlers for the MediaAPI component.
func AddPublicRoutes(
	routers httputil.Routers,
	cm *sqlutil.Connections,
	cfg *config.Zendrite,
	userAPI userapi.MediaUserAPI,
	client, peerClient *fclient.Client,
	fedClient fclient.FederationClient,
	keyRing gomatrixserverlib.JSONVerifier,
	owner ownership.Owner,
	rsAPI rsAPI.ClientRoomserverAPI,
	fsAPI fsAPI.FederationInternalAPI,
	contexts ...context.Context,
) {
	ctx := context.Background()
	if len(contexts) > 0 {
		ctx = contexts[0]
	}
	mediaDB, err := storage.NewMediaAPIDatasource(cm, &cfg.MediaAPI.Database)
	if err != nil {
		logrus.WithError(err).Panicf("failed to connect to media db")
	}

	fileStore, err := filestore.NewFileStore(ctx, &cfg.MediaAPI)
	if err != nil {
		logrus.WithError(err).Panicf("failed to create media file store")
	}
	// In HA a retired owner must not replace or delete media, which no media
	// backend can reject on its own.
	if owner != nil {
		fileStore = filestore.Guarded(fileStore, owner)
	}

	// Every replica may sweep: the delete only matches expired rows.
	go routing.SweepExpiredPendingMedia(ctx, mediaDB)

	routing.Setup(
		routers, cfg, mediaDB, fileStore, userAPI, routing.DownloadClients{Origin: client, Peer: peerClient}, fedClient, keyRing, rsAPI, fsAPI, ctx,
	)
}
