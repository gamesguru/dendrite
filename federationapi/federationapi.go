// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package federationapi

import (
	"context"
	"errors"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	natsclient "github.com/nats-io/nats.go"
	"github.com/sirupsen/logrus"

	federationAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/federationapi/consumers"
	"codefloe.com/pat-s/zendrite/federationapi/internal"
	"codefloe.com/pat-s/zendrite/federationapi/producers"
	"codefloe.com/pat-s/zendrite/federationapi/queue"
	"codefloe.com/pat-s/zendrite/federationapi/routing"
	"codefloe.com/pat-s/zendrite/federationapi/statistics"
	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/reconciliation"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// AddPublicRoutes sets up and registers HTTP handlers on the base API muxes for the FederationAPI component.
func AddPublicRoutes(
	processContext *process.ProcessContext,
	routers httputil.Routers,
	zendriteConfig *config.Zendrite,
	natsInstance *jetstream.NATSInstance,
	userAPI userapi.FederationUserAPI,
	federation fclient.FederationClient,
	keyRing gomatrixserverlib.JSONVerifier,
	rsAPI roomserverAPI.FederationRoomserverAPI,
	fedAPI federationAPI.FederationInternalAPI,
	enableMetrics bool,
) {
	cfg := &zendriteConfig.FederationAPI
	mscCfg := &zendriteConfig.MSCs
	js, natsClient := natsInstance.Prepare(processContext, &cfg.Matrix.JetStream)
	producer := &producers.SyncAPIProducer{
		JetStream:              js,
		NATS:                   natsClient,
		TopicReceiptEvent:      cfg.Matrix.JetStream.Prefixed(jetstream.OutputReceiptEvent),
		TopicSendToDeviceEvent: cfg.Matrix.JetStream.Prefixed(jetstream.OutputSendToDeviceEvent),
		TopicTypingEvent:       cfg.Matrix.JetStream.Prefixed(jetstream.OutputTypingEvent),
		TopicPresenceEvent:     cfg.Matrix.JetStream.Prefixed(jetstream.OutputPresenceEvent),
		TopicEventVisibility:   cfg.Matrix.JetStream.Prefixed(jetstream.RequestEventVisibility),
		TopicDeviceListUpdate:  cfg.Matrix.JetStream.Prefixed(jetstream.InputDeviceListUpdate),
		TopicSigningKeyUpdate:  cfg.Matrix.JetStream.Prefixed(jetstream.InputSigningKeyUpdate),
		Config:                 cfg,
		UserAPI:                userAPI,
	}

	// the federationapi component is a bit unique in that it attaches public routes AND serves
	// internal APIs (because it used to be 2 components: the 2nd being fedsender). As a result,
	// the constructor shape is a bit wonky in that it is not valid to AddPublicRoutes without a
	// concrete impl of FederationInternalAPI as the public routes and the internal API _should_
	// be the same thing now.
	f, ok := fedAPI.(*internal.FederationInternalAPI)
	if !ok {
		panic("federationapi.AddPublicRoutes called with a FederationInternalAPI impl which was not " +
			"FederationInternalAPI. This is a programming error.")
	}

	routing.Setup(
		routers,
		zendriteConfig,
		rsAPI, f, keyRing,
		federation, userAPI, mscCfg,
		producer, enableMetrics,
	)
}

// NewInternalAPI returns a concerete implementation of the internal API. Callers
// can call functions directly on the returned API or via an HTTP interface using AddInternalRoutes.
// Its consumers start immediately; use NewUnstartedInternalAPI when rsAPI is
// not yet wired to the returned API.
func NewInternalAPI(
	processContext *process.ProcessContext,
	zendriteCfg *config.Zendrite,
	cm *sqlutil.Connections,
	natsInstance *jetstream.NATSInstance,
	federation fclient.FederationClient,
	rsAPI roomserverAPI.FederationRoomserverAPI,
	caches *caching.Caches,
	keyRing *gomatrixserverlib.KeyRing,
	resetBlacklist bool,
) *internal.FederationInternalAPI {
	fedAPI, start := NewUnstartedInternalAPI(processContext, zendriteCfg, cm, natsInstance, federation, rsAPI, caches, keyRing, resetBlacklist)
	start()
	return fedAPI
}

// NewUnstartedInternalAPI is NewInternalAPI without starting the consumers and
// the partial state worker, all of which call into rsAPI. Call the returned
// function once the roomserver has been given the federation API with
// SetFederationAPI. A promoted HA candidate finds a backlog on the output
// streams, and processing it before then dereferences the roomserver's
// not yet created queryer and inputer.
func NewUnstartedInternalAPI(
	processContext *process.ProcessContext,
	zendriteCfg *config.Zendrite,
	cm *sqlutil.Connections,
	natsInstance *jetstream.NATSInstance,
	federation fclient.FederationClient,
	rsAPI roomserverAPI.FederationRoomserverAPI,
	caches *caching.Caches,
	keyRing *gomatrixserverlib.KeyRing,
	resetBlacklist bool,
) (*internal.FederationInternalAPI, func()) {
	cfg := &zendriteCfg.FederationAPI

	federationDB, err := storage.NewDatabase(processContext.Context(), cm, &cfg.Database, caches, zendriteCfg.Global.IsLocalServerName)
	if err != nil {
		logrus.WithError(err).Panic("failed to connect to federation sender db")
	}

	if resetBlacklist {
		_ = federationDB.RemoveAllServersFromBlacklist()
	}

	stats := statistics.NewStatistics(federationDB, cfg.FederationMaxRetries+1, cfg.P2PFederationRetriesUntilAssumedOffline+1, cfg.EnableRelays)
	stats.MinBackoffExponent = cfg.FederationMinRetryExponent

	processContext.Defer(stats.Close)
	js, nats := natsInstance.Prepare(processContext, &cfg.Matrix.JetStream)

	signingInfo := zendriteCfg.Global.SigningIdentities()

	queues := queue.NewOutgoingQueues(
		federationDB, processContext,
		cfg.Matrix.DisableFederation,
		cfg.Matrix.ServerName, federation, &stats,
		signingInfo,
	)
	if zendriteCfg.Global.HA.Enabled && queues.RecoveryError() != nil {
		logrus.WithError(queues.RecoveryError()).Panic("failed to recover federation destinations")
	}

	fedAPI := internal.NewFederationInternalAPI(federationDB, cfg, rsAPI, federation, &stats, caches, queues, keyRing)
	fedAPI.SetOutputStreamSnapshot(func(ctx context.Context) (string, uint64, error) {
		for {
			info, err := js.StreamInfo(cfg.Matrix.JetStream.Prefixed(jetstream.OutputRoomEvent), natsclient.Context(ctx))
			if err == nil {
				return info.Created.UTC().Format(time.RFC3339Nano), info.State.LastSeq, nil
			}
			if !errors.Is(err, natsclient.ErrNoResponders) && !errors.Is(err, natsclient.ErrConnectionClosed) {
				return "", 0, err
			}
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "", 0, ctx.Err()
			case <-timer.C:
			}
		}
	})

	// The partial state worker handles MSC3706 faster joins.
	partialStateWorker := internal.NewPartialStateWorker(processContext, rsAPI, fedAPI)
	fedAPI.SetPartialStateWorker(partialStateWorker)

	start := func() {
		rsConsumer := consumers.NewOutputRoomEventConsumer(
			processContext, cfg, js, nats, queues,
			federationDB, rsAPI, fedAPI.DeviceLister(),
		)
		if cfg.MSC4521Enabled && reconciliation.Enabled && !cfg.Matrix.DisableFederation {
			reconciler := internal.NewMSC4521Reconciler(processContext, zendriteCfg, federationDB, rsAPI, federation)
			fedAPI.SetMSC4521Reconciler(reconciler)
			reconciler.Start()
			rsConsumer.SetRoomObserver(fedAPI.ObserveRoom)
		}
		if err := rsConsumer.Start(); err != nil {
			logrus.WithError(err).Panic("failed to start room server consumer")
		}
		tsConsumer := consumers.NewOutputSendToDeviceConsumer(
			processContext, cfg, js, queues, federationDB,
		)
		if err := tsConsumer.Start(); err != nil {
			logrus.WithError(err).Panic("failed to start send-to-device consumer")
		}
		receiptConsumer := consumers.NewOutputReceiptConsumer(
			processContext, cfg, js, queues, federationDB,
		)
		if err := receiptConsumer.Start(); err != nil {
			logrus.WithError(err).Panic("failed to start receipt consumer")
		}
		typingConsumer := consumers.NewOutputTypingConsumer(
			processContext, cfg, js, queues, federationDB,
		)
		if err := typingConsumer.Start(); err != nil {
			logrus.WithError(err).Panic("failed to start typing consumer")
		}
		keyConsumer := consumers.NewKeyChangeConsumer(
			processContext, &zendriteCfg.KeyServer, js, queues, federationDB, rsAPI,
		)
		if err := keyConsumer.Start(); err != nil {
			logrus.WithError(err).Panic("failed to start key server consumer")
		}

		presenceConsumer := consumers.NewOutputPresenceConsumer(
			processContext, cfg, js, queues, federationDB, rsAPI,
		)
		if err := presenceConsumer.Start(); err != nil {
			logrus.WithError(err).Panic("failed to start presence consumer")
		}

		cleanExpiredEDUs := func() {
			logrus.Infof("Cleaning expired EDUs")
			if err := federationDB.DeleteExpiredEDUs(processContext.Context()); err != nil {
				logrus.WithError(err).Error("Failed to clean expired EDUs")
			}
		}
		process.Repeat(processContext.Context(), time.Minute, time.Hour, cleanExpiredEDUs)

		if err := partialStateWorker.Start(); err != nil {
			logrus.WithError(err).Warn("failed to start partial state worker")
		}
	}
	return fedAPI, start
}
