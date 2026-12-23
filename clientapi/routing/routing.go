// Copyright 2026 The Zendrite Authors
// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"context"
	"net/http"
	"strings"

	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"

	appserviceAPI "codefloe.com/pat-s/zendrite/appservice/api"
	"codefloe.com/pat-s/zendrite/clientapi/api"
	"codefloe.com/pat-s/zendrite/clientapi/auth"
	clientutil "codefloe.com/pat-s/zendrite/clientapi/httputil"
	"codefloe.com/pat-s/zendrite/clientapi/producers"
	federationAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/transactions"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/base"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type WellKnownClientHomeserver struct {
	BaseUrl string `json:"base_url"`
}

type WellKnownSlidingSyncProxy struct {
	Url string `json:"url"`
}

type WellKnownAuthentication struct {
	Issuer  string `json:"issuer"`
	Account string `json:"account,omitempty"`
}

type WellKnownClientResponse struct {
	Homeserver       WellKnownClientHomeserver  `json:"m.homeserver"`
	SlidingSyncProxy *WellKnownSlidingSyncProxy `json:"org.matrix.msc3575.proxy,omitempty"`
	Authentication   *WellKnownAuthentication   `json:"m.authentication,omitempty"`
	RTCFoci          []config.RTCFocus          `json:"org.matrix.msc4143.rtc_foci,omitempty"`
}

// Setup registers HTTP handlers with the supplied routers and returns their
// shared delayed-event manager. The first optional context controls background
// work; when omitted, context.Background is used.
//
// Due to Setup being used to call many other functions, a gocyclo nolint is
// applied:
//
//nolint:gocyclo
func Setup(
	routers httputil.Routers,
	zendriteCfg *config.Zendrite,
	rsAPI roomserverAPI.ClientRoomserverAPI,
	asAPI appserviceAPI.AppServiceInternalAPI,
	userAPI userapi.ClientUserAPI,
	userDirectoryProvider userapi.QuerySearchProfilesAPI,
	federation fclient.FederationClient,
	syncProducer *producers.SyncAPIProducer,
	transactionsCache *transactions.Cache,
	federationSender federationAPI.ClientFederationAPI,
	extRoomsProvider api.ExtraPublicRoomsProvider,
	caches *caching.Caches,
	natsClient *nats.Conn, enableMetrics bool, contexts ...context.Context,
) *DelayedEvents {
	ctx := context.Background()
	if len(contexts) > 0 {
		ctx = contexts[0]
	}
	cfg := &zendriteCfg.ClientAPI
	mscCfg := &zendriteCfg.MSCs
	publicAPIMux := routers.Client
	wkMux := routers.WellKnown
	synapseAdminRouter := routers.SynapseAdmin
	zendriteAdminRouter := routers.ZendriteAdmin

	if enableMetrics {
		prometheus.MustRegister(sendEventDuration)
	}

	oidcEnabled := mscCfg.Enabled("msc3861")

	rateLimits := httputil.NewRateLimits(&cfg.RateLimiting, ctx)
	userInteractiveAuth := auth.NewUserInteractive(userAPI, cfg)

	// Synapse-compatible room purge endpoint used by partial-state resync
	// tooling. Keep the Zendrite-specific POST endpoint as an alias.
	synapseAdminRouter.Handle("/admin/v1/rooms/{roomID}",
		httputil.MakeAdminAPI("admin_purge_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminPurgeRoom(req, rsAPI)
		}),
	).Methods(http.MethodDelete, http.MethodOptions)

	unstableFeatures := map[string]bool{
		"org.matrix.e2e_cross_signing":  true,
		"org.matrix.msc2285.stable":     true,
		"org.matrix.msc3916.stable":     true,
		"org.matrix.simplified_msc3575": true, // MSC4186: Simplified Sliding Sync
		"org.matrix.msc4140":            cfg.DelayedEvents.Enabled(),
		"org.matrix.msc4140.stable":     cfg.DelayedEvents.Enabled(), // MSC4140: stable delayed event endpoints
		"org.matrix.msc4143":            len(cfg.Matrix.RTCFoci) > 0,
		"org.matrix.msc4354":            true, // MSC4354: sticky events
		"org.matrix.msc4222":            true, // MSC4222: state_after in /sync
		"org.matrix.msc4306":            true, // MSC4306: thread subscriptions
		"uk.tcpip.msc4133":              true, // MSC4133: custom profile fields, unstable path
		"uk.tcpip.msc4133.stable":       true, // MSC4133: custom profile fields, v3 path
		"com.beeper.msc4169":            true, // MSC4169: redactions through /send in every room version
	}
	// Configuration entries alone do not establish implementation support.
	// Keep this list aligned with setup/mscs.EnableMSC and the discovery audit.
	for _, msc := range mscCfg.MSCs {
		switch msc {
		case "msc2444", "msc2753", "msc2836", "msc3814", "msc3861":
			unstableFeatures["org.matrix."+msc] = true
		}
	}
	if oidcEnabled {
		// MSC3861 implies the MSC2965 auth_metadata / MSC2967 scopes family.
		unstableFeatures["org.matrix.msc2965"] = true
		unstableFeatures["org.matrix.msc2967"] = true
	}

	// singleflight protects /join endpoints from being invoked
	// multiple times from the same user and room, otherwise
	// a state reset can occur. This also avoids unneeded
	// state calculations.
	// TODO: actually fix this in the roomserver, as there are
	// 		 possibly other ways that can result in a stat reset.
	sf := singleflight.Group{}

	if cfg.Matrix.WellKnownClientName != "" || oidcEnabled || len(cfg.Matrix.RTCFoci) > 0 {
		if cfg.Matrix.WellKnownClientName != "" {
			logrus.Infof("Setting m.homeserver base_url as %s at /.well-known/matrix/client", cfg.Matrix.WellKnownClientName)
		}
		if cfg.Matrix.WellKnownSlidingSyncProxy != "" {
			logrus.Infof("Setting org.matrix.msc3575.proxy url as %s at /.well-known/matrix/client", cfg.Matrix.WellKnownSlidingSyncProxy)
		}
		if oidcEnabled {
			logrus.Infof("Setting m.authentication issuer as %s at /.well-known/matrix/client", mscCfg.MSC3861.Issuer)
		}
		if len(cfg.Matrix.RTCFoci) > 0 {
			logrus.Infof("Setting org.matrix.msc4143.rtc_foci at /.well-known/matrix/client with %d focus server(s)", len(cfg.Matrix.RTCFoci))
		}
		wkMux.Handle("/client", httputil.MakeExternalAPI("wellknown", func(r *http.Request) util.JSONResponse {
			response := WellKnownClientResponse{
				Homeserver: WellKnownClientHomeserver{cfg.Matrix.WellKnownClientName},
			}
			if cfg.Matrix.WellKnownSlidingSyncProxy != "" {
				response.SlidingSyncProxy = &WellKnownSlidingSyncProxy{
					Url: cfg.Matrix.WellKnownSlidingSyncProxy,
				}
			}
			if oidcEnabled {
				response.Authentication = &WellKnownAuthentication{
					Issuer:  mscCfg.MSC3861.Issuer,
					Account: mscCfg.MSC3861.AccountManagementURL,
				}
			}
			if len(cfg.Matrix.RTCFoci) > 0 {
				response.RTCFoci = cfg.Matrix.RTCFoci
			}

			return util.JSONResponse{
				Code: http.StatusOK,
				JSON: response,
			}
		})).Methods(http.MethodGet, http.MethodHead, http.MethodOptions)
	}

	// MSC1929: without configured contacts or support page the route stays
	// unregistered, so the well-known router answers 404 as the spec asks.
	if support := cfg.Matrix.Support; support.Enabled() {
		wkMux.Handle("/support", httputil.MakeExternalAPI("wellknown_support", func(r *http.Request) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusOK,
				JSON: support,
			}
		})).Methods(http.MethodGet, http.MethodHead, http.MethodOptions)
	}

	// Advertise versions through v1.15 based on the conformance audit. See
	// development/client-api-conformance for the implementation evidence and
	// remaining blockers for newer versions.
	publicAPIMux.Handle("/versions",
		httputil.MakeExternalAPI("versions", func(req *http.Request) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusOK,
				JSON: struct {
					Versions         []string        `json:"versions"`
					UnstableFeatures map[string]bool `json:"unstable_features"`
				}{Versions: []string{
					"r0.0.1",
					"r0.1.0",
					"r0.2.0",
					"r0.3.0",
					"r0.4.0",
					"r0.5.0",
					"r0.6.1",
					"v1.0",
					"v1.1",
					"v1.2",
					"v1.3",
					"v1.4",
					"v1.5",
					"v1.6",
					"v1.7",
					"v1.8",
					"v1.9",
					"v1.10",
					"v1.11",
					"v1.12",
					"v1.13",
					"v1.14",
					"v1.15",
				}, UnstableFeatures: unstableFeatures},
			}
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	if cfg.RegistrationSharedSecret != "" {
		logrus.Info("Enabling shared secret registration at /_synapse/admin/v1/register")
		sr := NewSharedSecretRegistration(cfg.RegistrationSharedSecret, ctx)
		synapseAdminRouter.Handle("/admin/v1/register",
			httputil.MakeExternalAPI("shared_secret_registration", func(req *http.Request) util.JSONResponse {
				if req.Method == http.MethodGet {
					return util.JSONResponse{
						Code: http.StatusOK,
						JSON: struct {
							Nonce string `json:"nonce"`
						}{
							Nonce: sr.GenerateNonce(),
						},
					}
				}
				if req.Method == http.MethodPost {
					return handleSharedSecretRegistration(cfg, userAPI, sr, req)
				}
				return util.JSONResponse{
					Code: http.StatusMethodNotAllowed,
					JSON: spec.NotFound("unknown method"),
				}
			}),
		).Methods(http.MethodGet, http.MethodPost, http.MethodOptions)
	}
	zendriteAdminRouter.Handle("/admin/registrationTokens/new",
		httputil.MakeAdminAPI("admin_registration_tokens_new", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminCreateNewRegistrationToken(req, cfg, userAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/registrationTokens",
		httputil.MakeAdminAPI("admin_list_registration_tokens", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminListRegistrationTokens(req, cfg, userAPI)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/registrationTokens/{token}",
		httputil.MakeAdminAPI("admin_get_registration_token", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			switch req.Method {
			case http.MethodGet:
				return AdminGetRegistrationToken(req, cfg, userAPI)
			case http.MethodPut:
				return AdminUpdateRegistrationToken(req, cfg, userAPI)
			case http.MethodDelete:
				return AdminDeleteRegistrationToken(req, cfg, userAPI)
			default:
				return util.MatrixErrorResponse(
					404, //nolint:mnd
					string(spec.ErrorNotFound),
					"unknown method",
				)
			}
		}),
	).Methods(http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/evacuateRoom/{roomID}",
		httputil.MakeAdminAPI("admin_evacuate_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminEvacuateRoom(req, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/evacuateUser/{userID}",
		httputil.MakeAdminAPI("admin_evacuate_user", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminEvacuateUser(req, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/purgeRoom/{roomID}",
		httputil.MakeAdminAPI("admin_purge_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminPurgeRoom(req, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	if oidcEnabled {
		zendriteAdminRouter.Handle("/admin/resetPassword/{userID}",
			msc3861ForbiddenHandler("admin_reset_password"),
		).Methods(http.MethodPost, http.MethodOptions)
	} else {
		zendriteAdminRouter.Handle("/admin/resetPassword/{userID}",
			httputil.MakeAdminAPI("admin_reset_password", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				return AdminResetPassword(req, cfg, device, userAPI)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	zendriteAdminRouter.Handle("/admin/downloadState/{serverName}/{roomID}",
		httputil.MakeAdminAPI("admin_download_state", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminDownloadState(req, device, rsAPI)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/repairState/{roomID}/{eventID}",
		httputil.MakeAdminAPI("admin_repair_state", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminRepairState(req, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/fetchEvent/{serverName}/{roomID}/{eventID}",
		httputil.MakeAdminAPI("admin_fetch_event", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminFetchEvent(req, device, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/reconcile/{serverName}/{roomID}",
		httputil.MakeAdminAPI("admin_reconcile_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminReconcileRoom(req, device, rsAPI, federation, zendriteCfg)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/fetchEvents/{serverName}/{roomID}",
		httputil.MakeAdminAPI("admin_fetch_events", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminFetchEvents(req, device, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/refetchPruned",
		httputil.MakeAdminAPI("admin_refetch_pruned", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminRefetchPruned(req, device, rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/importEvents/{roomID}",
		httputil.MakeAdminAPI("admin_import_events", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminImportEvents(req, device, rsAPI, zendriteCfg.Global.ServerName)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/fulltext/reindex",
		httputil.MakeAdminAPI("admin_fultext_reindex", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminReindex(req, cfg, device, natsClient)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/refreshDevices/{userID}",
		httputil.MakeAdminAPI("admin_refresh_devices", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return AdminMarkAsStale(req, cfg, userAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	zendriteAdminRouter.Handle("/admin/emptyRooms",
		httputil.MakeAdminAPI("admin_empty_rooms", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return QueryEmptyRooms(req, rsAPI)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	// server notifications
	if cfg.Matrix.ServerNotices.Enabled {
		logrus.Info("Enabling server notices at /_synapse/admin/v1/send_server_notice")
		serverNotificationSender, err := getSenderDevice(ctx, rsAPI, userAPI, cfg)
		if err != nil {
			logrus.WithError(err).Fatal("unable to get account for sending server notices")
		}

		synapseAdminRouter.Handle("/admin/v1/send_server_notice/{txnID}",
			httputil.MakeAuthAPI("send_server_notice", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				// not specced, but ensure we're rate limiting requests to this endpoint
				if r := rateLimits.Limit(req, device); r != nil {
					return *r
				}
				var vars map[string]string
				vars, err = httputil.URLDecodeMapValues(httputil.Vars(req))
				if err != nil {
					return util.ErrorResponse(err)
				}
				txnID := vars["txnID"]
				return SendServerNotice(
					req, &cfg.Matrix.ServerNotices,
					cfg, userAPI, rsAPI, asAPI,
					device, serverNotificationSender,
					&txnID, transactionsCache,
				)
			}),
		).Methods(http.MethodPut, http.MethodOptions)

		synapseAdminRouter.Handle("/admin/v1/send_server_notice",
			httputil.MakeAuthAPI("send_server_notice", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				// not specced, but ensure we're rate limiting requests to this endpoint
				if r := rateLimits.Limit(req, device); r != nil {
					return *r
				}
				return SendServerNotice(
					req, &cfg.Matrix.ServerNotices,
					cfg, userAPI, rsAPI, asAPI,
					device, serverNotificationSender,
					nil, transactionsCache,
				)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	if oidcEnabled && mscCfg.MSC3861.AdminToken != "" {
		setupMASAdminRoutes(synapseAdminRouter, mscCfg, cfg, userAPI, rateLimits)
	}

	// You can't just do PathPrefix("/(r0|v3)") because regexps only apply when inside named path variables.
	// So make a named path variable called 'apiversion' (which we will never read in handlers) and then do
	// (r0|v3) - BUT this is a captured group, which makes no sense because you cannot extract this group
	// from a match (gorilla/mux exposes no way to do this) so it demands you make it a non-capturing group
	// using ?: so the final regexp becomes what is below. We also need a trailing slash to stop 'v33333' matching.
	// Note that 'apiversion' is chosen because it must not collide with a variable used in any of the routing!
	v3mux := publicAPIMux.PathPrefix("/{apiversion:(?:r0|v3)}/").Subrouter()

	// Restricted call guests (client_api.call_guests) are refused every
	// authenticated endpoint that does not opt in with
	// httputil.WithAllowCallGuests. Only endpoints a call client such as
	// Element Call needs opt in: syncing, joining and leaving, sending events
	// and state into joined rooms, end-to-end encryption, delayed events,
	// MatrixRTC transports and OpenID tokens, and the caller's own devices,
	// account data, push rules, display name and read-only key backup
	// version. Creating rooms, inviting, knocking, moderation, the user
	// directory, media upload, room directory changes and admin endpoints
	// stay denied.

	v1mux := publicAPIMux.PathPrefix("/v1/").Subrouter()
	v1mux.Handle("/register/m.login.registration_token/validity", httputil.MakeExternalAPI("registration_token_validity", func(req *http.Request) util.JSONResponse {
		if r := rateLimits.Limit(req, nil); r != nil {
			return *r
		}
		if mscCfg.Enabled("msc3861") {
			return util.JSONResponse{Code: http.StatusForbidden, JSON: spec.Forbidden("Registration is delegated to the authentication service.")}
		}
		return RegistrationTokenValidity(req, userAPI, cfg)
	})).Methods(http.MethodGet, http.MethodOptions)

	// MSC2659: the as_token authenticates the request, so it does not go
	// through MakeAuthAPI, which only accepts an as_token together with user_id.
	v1mux.Handle("/appservice/{appserviceId}/ping", httputil.MakeExternalAPI("appservice_ping", func(req *http.Request) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return AppservicePing(req, &zendriteCfg.AppServiceAPI, vars["appserviceId"])
	})).Methods(http.MethodPost, http.MethodOptions)

	// MSC3882: login tokens need password re-authentication, which is not
	// available when authentication is delegated.
	if oidcEnabled {
		v1mux.Handle("/login/get_token", msc3861ForbiddenHandler("login_get_token")).Methods(http.MethodPost, http.MethodOptions)
	} else {
		v1mux.Handle("/login/get_token",
			httputil.MakeAuthAPI("login_get_token", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				if r := rateLimits.Limit(req, device); r != nil {
					return *r
				}
				return GetLoginToken(req, userInteractiveAuth, userAPI, device)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	// MSC4323 account locking (MSC3939) and suspension (MSC3823). With
	// delegated authentication the OIDC provider locks accounts, and its
	// tokens stop introspecting, but suspension is still local.
	moderationHandler := func(name string, m accountModeration) http.Handler {
		return httputil.MakeAdminAPI(name, userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			if req.Method == http.MethodPut {
				return AdminSetModeration(req, cfg, device, userAPI, m, vars["userID"])
			}
			return AdminGetModeration(req, cfg, userAPI, m, vars["userID"])
		})
	}
	if oidcEnabled {
		v1mux.Handle("/admin/lock/{userID}", msc3861ForbiddenHandler("admin_lock")).Methods(http.MethodGet, http.MethodPut, http.MethodOptions)
	} else {
		v1mux.Handle("/admin/lock/{userID}", moderationHandler("admin_lock", lockModeration)).
			Methods(http.MethodGet, http.MethodPut, http.MethodOptions)
	}
	v1mux.Handle("/admin/suspend/{userID}", moderationHandler("admin_suspend", suspendModeration)).
		Methods(http.MethodGet, http.MethodPut, http.MethodOptions)

	unstableMux := publicAPIMux.PathPrefix("/unstable").Subrouter()

	// MSC3391 allows account data to be removed by type.
	unstableMux.Handle("/org.matrix.msc3391/user/{userID}/account_data/{type}",
		httputil.MakeAuthAPI("delete_account_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return DeleteAccountData(req, userAPI, device, vars["userID"], "", vars["type"])
		}),
	).Methods(http.MethodDelete, http.MethodOptions)
	unstableMux.Handle("/org.matrix.msc3391/user/{userID}/rooms/{roomID}/account_data/{type}",
		httputil.MakeAuthAPI("delete_room_account_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return DeleteAccountData(req, userAPI, device, vars["userID"], vars["roomID"], vars["type"])
		}),
	).Methods(http.MethodDelete, http.MethodOptions)

	// MSC4306: thread subscriptions.
	unstableMux.Handle("/io.element.msc4306/rooms/{roomID}/thread/{threadID}/subscription",
		httputil.MakeAuthAPI("thread_subscription", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			switch req.Method {
			case http.MethodGet:
				return getThreadSubscription(req, device, vars["roomID"], vars["threadID"], userAPI, rsAPI)
			case http.MethodPut:
				return putThreadSubscription(req, device, vars["roomID"], vars["threadID"], req.Body, userAPI, rsAPI)
			case http.MethodDelete:
				return deleteThreadSubscription(req, device, vars["roomID"], vars["threadID"], userAPI, rsAPI)
			default:
				return util.JSONResponse{Code: http.StatusMethodNotAllowed, JSON: spec.NotFound("Unsupported method")}
			}
		}),
	).Methods(http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodOptions)

	// MSC4140: delayed events. Scheduling goes through the send and state
	// endpoints below; these manage and look up scheduled events.
	delayedEvents := newDelayedEvents(
		cfg, rsAPI, userAPI, federation, transactionsCache,
		rateLimits, httputil.NewRateLimits(&cfg.DelayedEvents.ManagementRateLimiting, ctx),
	)
	unstableMux.Handle("/org.matrix.msc4140/rooms/{roomID}/delayed_event/{eventType}/{txnID}",
		httputil.MakeAuthAPI("delayed_event_schedule", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.ScheduleWithBody(req, device, vars["roomID"], vars["eventType"], vars["txnID"], false)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)
	unstableMux.Handle("/org.matrix.msc4140/delayed_events",
		httputil.MakeAuthAPI("delayed_events", userAPI, delayedEvents.List, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/org.matrix.msc4140/delayed_events/{delayID}",
		httputil.MakeAuthAPI("delayed_event", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.Get(req, device, vars["delayID"])
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/org.matrix.msc4140/delayed_events/{delayID}",
		delayedEvents.managementAPI("delayed_event_update", func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.UpdateWithActionInBody(req, device, vars["delayID"])
		}),
	).Methods(http.MethodPost)
	unstableMux.Handle("/org.matrix.msc4140/delayed_events/{delayID}/{action:cancel|restart|send}",
		delayedEvents.managementAPI("delayed_event_update", func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.Update(req, device, vars["delayID"], delayedEventAction(vars["action"]), false)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	// MSC4140 in its stable form. Unlike the unstable management endpoints,
	// these need an access token, and there is no list endpoint (MSC4486).
	v3mux.Handle("/rooms/{roomID}/delayed_event/{eventType}/{txnID}",
		httputil.MakeAuthAPI("delayed_event_schedule", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.ScheduleWithBody(req, device, vars["roomID"], vars["eventType"], vars["txnID"], true)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)
	v1mux.Handle("/delayed_events/{delayID}",
		httputil.MakeAuthAPI("delayed_event", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.Get(req, device, vars["delayID"])
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)
	v1mux.Handle("/delayed_events/{delayID}/{action:cancel|restart|send}",
		httputil.MakeAuthAPI("delayed_event_update", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return delayedEvents.Update(req, device, vars["delayID"], delayedEventAction(vars["action"]), true)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)

	// MSC4143: MatrixRTC transports
	unstableMux.Handle("/org.matrix.msc4143/rtc/transports",
		httputil.MakeAuthAPI("rtc_transports", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetRTCTransports(cfg.Matrix.RTCFoci)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	// Room Summary API (Matrix v1.15, previously MSC3266).
	// Supports both authenticated and unauthenticated requests.
	// Unauthenticated requests can only access public, knockable or world-readable rooms.
	// The federation sender may not implement the internal API (e.g. in tests), in which
	// case remote rooms simply cannot be summarized.
	roomSummaryFSAPI, _ := federationSender.(federationAPI.FederationInternalAPI)
	// A nil *Caches must not be wrapped in the interface, or the handler would panic on use.
	var roomSummaryCache caching.RoomSummaryCache
	if caches != nil {
		roomSummaryCache = caches
	}
	roomSummaryHandler := func(
		handler func(*http.Request, *userapi.Device, string, roomserverAPI.ClientRoomserverAPI, federationAPI.FederationInternalAPI, spec.ServerName, caching.RoomSummaryCache) util.JSONResponse,
	) http.Handler {
		return httputil.MakeOptionalAuthAPI("room_summary", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return handler(req, device, vars["roomIDOrAlias"], rsAPI, roomSummaryFSAPI, zendriteCfg.Global.ServerName, roomSummaryCache)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests())
	}
	// Stable endpoint
	v1mux.Handle("/room_summary/{roomIDOrAlias}", roomSummaryHandler(GetRoomSummary)).
		Methods(http.MethodGet, http.MethodOptions)
	// Experimental MSC3266 endpoint (aliases shouldn't be under /rooms)
	unstableMux.Handle("/im.nheko.summary/summary/{roomIDOrAlias}", roomSummaryHandler(GetRoomSummaryUnstable)).
		Methods(http.MethodGet, http.MethodOptions)
	// Legacy MSC3266 path for compatibility with Element X and other existing implementations
	unstableMux.Handle("/im.nheko.summary/rooms/{roomIDOrAlias}/summary", roomSummaryHandler(GetRoomSummaryUnstable)).
		Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/createRoom",
		httputil.MakeAuthAPI("createRoom", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return CreateRoom(req, device, cfg, userAPI, rsAPI, asAPI)
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/join/{roomIDOrAlias}",
		httputil.MakeAuthAPI(spec.Join, userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			// Only execute a join for roomIDOrAlias and UserID once. If there is a join in progress
			// it waits for it to complete and returns that result for subsequent requests.
			resp, _, _ := sf.Do(vars["roomIDOrAlias"]+device.UserID, func() (any, error) {
				return JoinRoomByIDOrAlias(
					req, device, rsAPI, userAPI, vars["roomIDOrAlias"],
				), nil
			})
			// once all joins are processed, drop them from the cache. Further requests
			// will be processed as usual.
			sf.Forget(vars["roomIDOrAlias"] + device.UserID)
			jsonResp, ok := resp.(util.JSONResponse)
			if !ok {
				return util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
			}
			return jsonResp
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests(), httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/knock/{roomIDOrAlias}",
		httputil.MakeAuthAPI("knock", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return KnockRoomByIDOrAlias(req, device, rsAPI, userAPI, vars["roomIDOrAlias"])
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)

	if mscCfg.Enabled("msc2753") {
		v3mux.Handle("/peek/{roomIDOrAlias}",
			httputil.MakeAuthAPI(spec.Peek, userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				if r := rateLimits.Limit(req, device); r != nil {
					return *r
				}
				vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
				if err != nil {
					return util.ErrorResponse(err)
				}
				return PeekRoomByIDOrAlias(
					req, device, rsAPI, vars["roomIDOrAlias"],
				)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}
	mutualRooms := newMutualRoomsHandler(rsAPI)
	v1mux.Handle("/mutual_rooms",
		httputil.MakeAuthAPI("mutual_rooms", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			return mutualRooms.get(req, device)
		}),
	).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/joined_rooms",
		httputil.MakeAuthAPI("joined_rooms", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetJoinedRooms(req, device, rsAPI)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/join",
		httputil.MakeAuthAPI(spec.Join, userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			// Only execute a join for roomID and UserID once. If there is a join in progress
			// it waits for it to complete and returns that result for subsequent requests.
			resp, _, _ := sf.Do(vars["roomID"]+device.UserID, func() (any, error) {
				return JoinRoomByIDOrAlias(
					req, device, rsAPI, userAPI, vars["roomID"],
				), nil
			})
			// once all joins are processed, drop them from the cache. Further requests
			// will be processed as usual.
			sf.Forget(vars["roomID"] + device.UserID)
			jsonResp, ok := resp.(util.JSONResponse)
			if !ok {
				return util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
			}
			return jsonResp
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests(), httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/leave",
		httputil.MakeAuthAPI("membership", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return LeaveRoomByID(
				req, device, rsAPI, vars["roomID"],
			)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/unpeek",
		httputil.MakeAuthAPI("unpeek", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return UnpeekRoomByID(
				req, device, rsAPI, vars["roomID"],
			)
		}),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/ban",
		httputil.MakeAuthAPI("membership", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendBan(req, userAPI, device, vars["roomID"], cfg, rsAPI, asAPI)
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)
	threePIDClient := base.CreateIdentityClient(zendriteCfg)
	v3mux.Handle("/rooms/{roomID}/invite",
		httputil.MakeAuthAPI("membership", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendInvite(req, userAPI, device, vars["roomID"], cfg, rsAPI, asAPI, threePIDClient)
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/kick",
		httputil.MakeAuthAPI("membership", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendKick(req, userAPI, device, vars["roomID"], cfg, rsAPI, asAPI)
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/unban",
		httputil.MakeAuthAPI("membership", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendUnban(req, userAPI, device, vars["roomID"], cfg, rsAPI, asAPI)
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/send/{eventType}",
		httputil.MakeAuthAPI("send_message", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			if delayedEvents.Requested(req) {
				return delayedEvents.Schedule(req, device, vars["roomID"], vars["eventType"], nil, nil)
			}
			return SendEvent(req, device, vars["roomID"], vars["eventType"], nil, nil, cfg, rsAPI, nil, federation)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/send/{eventType}/{txnID}",
		httputil.MakeAuthAPI("send_message", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			txnID := vars["txnID"]
			if delayedEvents.Requested(req) {
				return delayedEvents.Schedule(req, device, vars["roomID"], vars["eventType"], &txnID, nil)
			}
			return SendEvent(req, device, vars["roomID"], vars["eventType"], &txnID,
				nil, cfg, rsAPI, transactionsCache, federation)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/state", httputil.MakeAuthAPI("room_state", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return OnIncomingStateRequest(req.Context(), device, rsAPI, vars["roomID"])
	}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests())).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/aliases", httputil.MakeAuthAPI("aliases", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return GetAliases(req, rsAPI, device, vars["roomID"])
	})).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/state/{eventType:[^/]+/?}", httputil.MakeAuthAPI("room_state", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		// If there's a trailing slash, remove it
		eventType := strings.TrimSuffix(vars["eventType"], "/")
		eventFormat := req.URL.Query().Get("format") == "event"
		return OnIncomingStateTypeRequest(req.Context(), device, rsAPI, vars["roomID"], eventType, "", eventFormat)
	}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests())).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/state/{eventType}/{stateKey}", httputil.MakeAuthAPI("room_state", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		eventFormat := req.URL.Query().Get("format") == "event"
		return OnIncomingStateTypeRequest(req.Context(), device, rsAPI, vars["roomID"], vars["eventType"], vars["stateKey"], eventFormat)
	}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests())).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/state/{eventType:[^/]+/?}",
		httputil.MakeAuthAPI("send_message", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			emptyString := ""
			eventType := strings.TrimSuffix(vars["eventType"], "/")
			if delayedEvents.Requested(req) {
				return delayedEvents.Schedule(req, device, vars["roomID"], eventType, nil, &emptyString)
			}
			return SendEvent(req, device, vars["roomID"], eventType, nil, &emptyString, cfg, rsAPI, nil, federation)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/state/{eventType}/{stateKey}",
		httputil.MakeAuthAPI("send_message", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			stateKey := vars["stateKey"]
			if delayedEvents.Requested(req) {
				return delayedEvents.Schedule(req, device, vars["roomID"], vars["eventType"], nil, &stateKey)
			}
			return SendEvent(req, device, vars["roomID"], vars["eventType"], nil, &stateKey, cfg, rsAPI, nil, federation)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)

	// Defined outside of handler to persist between calls
	// Entries expire after 5 minutes (hierarchyPaginationTTL)
	roomHierarchyPaginationCache := NewRoomHierarchyPaginationCache()
	v1mux.Handle("/rooms/{roomID}/hierarchy",
		httputil.MakeAuthAPI("spaces", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return QueryRoomHierarchy(req, device, vars["roomID"], rsAPI, &roomHierarchyPaginationCache)
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	if oidcEnabled {
		v3mux.Handle("/register", msc3861RegisterHandler(cfg, userAPI, rateLimits)).Methods(http.MethodPost, http.MethodOptions)
	} else {
		v3mux.Handle("/register", httputil.MakeExternalAPI("register", func(req *http.Request) util.JSONResponse {
			if r := rateLimits.Limit(req, nil); r != nil {
				return *r
			}
			return Register(req, userAPI, cfg)
		})).Methods(http.MethodPost, http.MethodOptions)
	}

	if oidcEnabled {
		v3mux.Handle("/register/available", msc3861ForbiddenHandler("register_available")).Methods(http.MethodGet, http.MethodOptions)
	} else {
		v3mux.Handle("/register/available", httputil.MakeExternalAPI("registerAvailable", func(req *http.Request) util.JSONResponse {
			if r := rateLimits.Limit(req, nil); r != nil {
				return *r
			}
			return RegisterAvailable(req, cfg, userAPI)
		})).Methods(http.MethodGet, http.MethodOptions)
	}

	v3mux.Handle("/directory/room/{roomAlias}",
		httputil.MakeExternalAPI("directory_room", func(req *http.Request) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return DirectoryRoom(req, vars["roomAlias"], federation, cfg, rsAPI, federationSender)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/directory/room/{roomAlias}",
		httputil.MakeAuthAPI("directory_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SetLocalAlias(req, device, vars["roomAlias"], cfg, rsAPI)
		}),
	).Methods(http.MethodPut, http.MethodOptions)

	v3mux.Handle("/directory/room/{roomAlias}",
		httputil.MakeAuthAPI("directory_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return RemoveLocalAlias(req, device, vars["roomAlias"], rsAPI)
		}),
	).Methods(http.MethodDelete, http.MethodOptions)
	v3mux.Handle("/directory/list/room/{roomID}",
		httputil.MakeExternalAPI("directory_list", func(req *http.Request) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetVisibility(req, rsAPI, vars["roomID"])
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/directory/list/room/{roomID}",
		httputil.MakeAuthAPI("directory_list", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SetVisibility(req, rsAPI, device, vars["roomID"])
		}),
	).Methods(http.MethodPut, http.MethodOptions)
	v3mux.Handle("/directory/list/appservice/{networkID}/{roomID}",
		httputil.MakeAuthAPI("directory_list", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SetVisibilityAS(req, rsAPI, device, vars["networkID"], vars["roomID"])
		}),
	).Methods(http.MethodPut, http.MethodOptions)

	// Undocumented endpoint
	v3mux.Handle("/directory/list/appservice/{networkID}/{roomID}",
		httputil.MakeAuthAPI("directory_list", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SetVisibilityAS(req, rsAPI, device, vars["networkID"], vars["roomID"])
		}),
	).Methods(http.MethodDelete, http.MethodOptions)

	v3mux.Handle("/publicRooms",
		httputil.MakeExternalAPI("public_rooms", func(req *http.Request) util.JSONResponse {
			return GetPostPublicRooms(req, rsAPI, extRoomsProvider, federation, cfg)
		}),
	).Methods(http.MethodGet, http.MethodPost, http.MethodOptions)

	if oidcEnabled {
		v3mux.Handle("/logout", msc3861ForbiddenHandler("logout")).Methods(http.MethodPost, http.MethodOptions)
		v3mux.Handle("/logout/all", msc3861ForbiddenHandler("logout")).Methods(http.MethodPost, http.MethodOptions)
	} else {
		v3mux.Handle("/logout",
			httputil.MakeAuthAPI("logout", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				return Logout(req, userAPI, device)
			}, httputil.WithAllowCallGuests(), httputil.WithAllowLocked()),
		).Methods(http.MethodPost, http.MethodOptions)

		v3mux.Handle("/logout/all",
			httputil.MakeAuthAPI("logout", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				return LogoutAll(req, userAPI, device)
			}, httputil.WithAllowCallGuests(), httputil.WithAllowLocked()),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	v3mux.Handle("/rooms/{roomID}/typing/{userID}",
		httputil.MakeAuthAPI("rooms_typing", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendTyping(req, device, vars["roomID"], vars["userID"], rsAPI, syncProducer)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/redact/{eventID}",
		httputil.MakeAuthAPI("rooms_redact", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendRedaction(req, device, vars["roomID"], vars["eventID"], cfg, rsAPI, nil, nil)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomID}/redact/{eventID}/{txnId}",
		httputil.MakeAuthAPI("rooms_redact", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			txnID := vars["txnId"]
			return SendRedaction(req, device, vars["roomID"], vars["eventID"], cfg, rsAPI, &txnID, transactionsCache)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)

	v3mux.Handle("/sendToDevice/{eventType}/{txnID}",
		httputil.MakeAuthAPI("send_to_device", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			txnID := vars["txnID"]
			return SendToDevice(req, device, syncProducer, transactionsCache, vars["eventType"], &txnID)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)

	// This is only here because sytest refers to /unstable for this endpoint
	// rather than r0. It's an exact duplicate of the above handler.
	// TODO: Remove this if/when sytest is fixed!
	unstableMux.Handle("/sendToDevice/{eventType}/{txnID}",
		httputil.MakeAuthAPI("send_to_device", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			txnID := vars["txnID"]
			return SendToDevice(req, device, syncProducer, transactionsCache, vars["eventType"], &txnID)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodOptions)

	v3mux.Handle("/account/whoami",
		httputil.MakeAuthAPI("whoami", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			return Whoami(req, device)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	if oidcEnabled {
		v3mux.Handle("/account/password", msc3861ForbiddenHandler("password")).Methods(http.MethodPost, http.MethodOptions)
		v3mux.Handle("/account/password/{medium:(?:email|msisdn)}/requestToken",
			msc3861ForbiddenHandler("password_request_token")).Methods(http.MethodPost, http.MethodOptions)
	} else {
		changePassword := httputil.MakeAuthAPI("password", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			return Password(req, userAPI, device, cfg)
		})
		// Without an access token, a user who forgot their password resets
		// it by proving control of an email address on the account.
		resetPassword := httputil.MakeExternalAPI("password_reset", func(req *http.Request) util.JSONResponse {
			if r := rateLimits.Limit(req, nil); r != nil {
				return *r
			}
			return PasswordReset(req, userAPI, cfg, threePIDClient)
		})
		v3mux.Handle("/account/password", http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if _, err := auth.ExtractAccessToken(req); err != nil && req.Method == http.MethodPost {
				resetPassword.ServeHTTP(w, req)
				return
			}
			changePassword.ServeHTTP(w, req)
		})).Methods(http.MethodPost, http.MethodOptions)

		v3mux.Handle("/account/password/email/requestToken",
			httputil.MakeExternalAPI("password_request_token", func(req *http.Request) util.JSONResponse {
				if r := rateLimits.Limit(req, nil); r != nil {
					return *r
				}
				return RequestPasswordResetEmailToken(req, userAPI, cfg, threePIDClient)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
		v3mux.Handle("/account/password/msisdn/requestToken",
			httputil.MakeExternalAPI("password_request_token", func(req *http.Request) util.JSONResponse {
				return RequestMSISDNToken()
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	if oidcEnabled {
		v3mux.Handle("/account/deactivate", msc3861ForbiddenHandler("deactivate")).Methods(http.MethodPost, http.MethodOptions)
	} else {
		// Call guests may end their own account early.
		v3mux.Handle("/account/deactivate",
			httputil.MakeAuthAPI("deactivate", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				if r := rateLimits.Limit(req, device); r != nil {
					return *r
				}
				return Deactivate(req, userInteractiveAuth, userAPI, device, cfg, threePIDClient)
			}, httputil.WithAllowCallGuests()),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	// Stub endpoints required by Element

	if oidcEnabled {
		ssoHandler := newSSOCompatHandler(&mscCfg.MSC3861, userAPI, http.DefaultClient, rateLimits, ctx)

		v3mux.Handle("/login",
			ssoHandler.serveLogin(),
		).Methods(http.MethodGet, http.MethodPost, http.MethodOptions)

		v3mux.Handle(
			"/refresh",
			httputil.MakeExternalAPI("refresh", ssoHandler.serveRefresh),
		).Methods(http.MethodPost, http.MethodOptions)

		v3mux.Handle(
			"/login/sso/redirect",
			httputil.MakeExternalAPI("sso_redirect", ssoHandler.serveRedirect),
		).Methods(http.MethodGet, http.MethodOptions)

		v3mux.Handle(
			"/login/sso/redirect/{idpId}",
			httputil.MakeExternalAPI("sso_redirect_idp", ssoHandler.serveRedirect),
		).Methods(http.MethodGet, http.MethodOptions)

		v3mux.Handle(
			"/login/sso/callback",
			httputil.MakeExternalAPI("sso_callback", ssoHandler.serveCallback),
		).Methods(http.MethodGet, http.MethodOptions)

		v1mux.Handle(
			"/auth_metadata",
			httputil.MakeExternalAPI("auth_metadata", func(req *http.Request) util.JSONResponse {
				return msc3861AuthMetadata(req, mscCfg)
			}),
		).Methods(http.MethodGet, http.MethodOptions)

		v1mux.Handle(
			"/auth_metadata/jwks",
			httputil.MakeExternalAPI("auth_metadata_jwks", func(req *http.Request) util.JSONResponse {
				return msc3861JWKSProxy(req, mscCfg)
			}),
		).Methods(http.MethodGet, http.MethodOptions)

		v1mux.Handle(
			"/auth_issuer",
			httputil.MakeExternalAPI("auth_issuer", func(req *http.Request) util.JSONResponse {
				return msc3861AuthIssuer(mscCfg)
			}),
		).Methods(http.MethodGet, http.MethodOptions)

		unstableMux.Handle(
			"/org.matrix.msc2965/auth_metadata",
			httputil.MakeExternalAPI("auth_metadata_unstable", func(req *http.Request) util.JSONResponse {
				return msc3861AuthMetadata(req, mscCfg)
			}),
		).Methods(http.MethodGet, http.MethodOptions)

		unstableMux.Handle(
			"/org.matrix.msc2965/auth_metadata/jwks",
			httputil.MakeExternalAPI("auth_metadata_jwks_unstable", func(req *http.Request) util.JSONResponse {
				return msc3861JWKSProxy(req, mscCfg)
			}),
		).Methods(http.MethodGet, http.MethodOptions)

		unstableMux.Handle(
			"/org.matrix.msc2965/auth_issuer",
			httputil.MakeExternalAPI("auth_issuer_unstable", func(req *http.Request) util.JSONResponse {
				return msc3861AuthIssuer(mscCfg)
			}),
		).Methods(http.MethodGet, http.MethodOptions)
	} else {
		v3mux.Handle("/login",
			httputil.MakeExternalAPI("login", func(req *http.Request) util.JSONResponse {
				if r := rateLimits.Limit(req, nil); r != nil {
					return *r
				}
				return Login(req, userAPI, cfg)
			}),
		).Methods(http.MethodGet, http.MethodPost, http.MethodOptions)

		v3mux.Handle("/refresh",
			httputil.MakeExternalAPI("refresh", func(req *http.Request) util.JSONResponse {
				if r := rateLimits.Limit(req, nil); r != nil {
					return *r
				}
				return Refresh(req, userAPI, cfg)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	if oidcEnabled {
		v3mux.Handle(
			"/auth/{authType}/fallback/web",
			msc3861ForbiddenHandler("auth_fallback"),
		).Methods(http.MethodGet, http.MethodPost, http.MethodOptions)
	} else {
		v3mux.Handle(
			"/auth/{authType}/fallback/web",
			httputil.MakeHTTPAPI("auth_fallback", userAPI, enableMetrics, func(w http.ResponseWriter, req *http.Request) {
				vars := httputil.Vars(req)
				AuthFallback(w, req, vars["authType"], cfg)
			}),
		).Methods(http.MethodGet, http.MethodPost, http.MethodOptions)
	}

	// ALTCHA challenge endpoint (unauthenticated, vendor-prefixed).
	zendriteAdminRouter.Handle("/altcha/challenge",
		httputil.MakeHTTPAPI("altcha_challenge", userAPI, enableMetrics, func(w http.ResponseWriter, req *http.Request) {
			ServeAltchaChallenge(w, req, cfg)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	// Push rules

	v3mux.Handle("/pushrules",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("missing trailing slash"),
			}
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetAllPushRules(req.Context(), device, userAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("scope, kind and rule ID must be specified"),
			}
		}),
	).Methods(http.MethodPut)

	v3mux.Handle("/pushrules/{scope}/",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetPushRulesByScope(req.Context(), vars["scope"], device, userAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/{scope}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("missing trailing slash after scope"),
			}
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/{scope:[^/]+/?}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("kind and rule ID must be specified"),
			}
		}),
	).Methods(http.MethodPut)

	v3mux.Handle("/pushrules/{scope}/{kind}/",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetPushRulesByKind(req.Context(), vars["scope"], vars["kind"], device, userAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/{scope}/{kind}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("missing trailing slash after kind"),
			}
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/{scope}/{kind:[^/]+/?}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.InvalidParam("rule ID must be specified"),
			}
		}),
	).Methods(http.MethodPut)

	v3mux.Handle("/pushrules/{scope}/{kind}/{ruleID}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetPushRuleByRuleID(req.Context(), vars["scope"], vars["kind"], vars["ruleID"], device, userAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/{scope}/{kind}/{ruleID}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			query := req.URL.Query()
			return PutPushRuleByRuleID(req.Context(), vars["scope"], vars["kind"], vars["ruleID"], query.Get("after"), query.Get("before"), req.Body, device, userAPI)
		}),
	).Methods(http.MethodPut)

	v3mux.Handle("/pushrules/{scope}/{kind}/{ruleID}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return DeletePushRuleByRuleID(req.Context(), vars["scope"], vars["kind"], vars["ruleID"], device, userAPI)
		}),
	).Methods(http.MethodDelete)

	v3mux.Handle("/pushrules/{scope}/{kind}/{ruleID}/{attr}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetPushRuleAttrByRuleID(req.Context(), vars["scope"], vars["kind"], vars["ruleID"], vars["attr"], device, userAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushrules/{scope}/{kind}/{ruleID}/{attr}",
		httputil.MakeAuthAPI("push_rules", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return PutPushRuleAttrByRuleID(req.Context(), vars["scope"], vars["kind"], vars["ruleID"], vars["attr"], req.Body, device, userAPI)
		}),
	).Methods(http.MethodPut)

	// Element user settings

	v3mux.Handle("/profile/{userID}",
		httputil.MakeExternalAPI("profile", func(req *http.Request) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetProfile(req, userAPI, cfg, vars["userID"], asAPI, federation)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	// Profile fields (MSC4133), served at both the stable and the unstable path.
	getProfileField := httputil.MakeExternalAPI("profile_field", func(req *http.Request) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return GetProfileField(req, userAPI, cfg, vars["userID"], vars["keyName"], asAPI, federation)
	})
	// Guests may set their display name, which SetProfileField and
	// DeleteProfileField check.
	changeProfileField := httputil.MakeAuthAPI("profile_field", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		if r := rateLimits.Limit(req, device); r != nil {
			return *r
		}
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		if req.Method == http.MethodDelete {
			return DeleteProfileField(req, userAPI, device, vars["userID"], vars["keyName"], cfg, rsAPI)
		}
		return SetProfileField(req, userAPI, device, vars["userID"], vars["keyName"], cfg, rsAPI)
	}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests(), httputil.WithDenySuspended())
	v3mux.Handle("/profile/{userID}/{keyName}", getProfileField).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/profile/{userID}/{keyName}", changeProfileField).Methods(http.MethodPut, http.MethodDelete, http.MethodOptions)
	unstableMux.Handle("/uk.tcpip.msc4133/profile/{userID}/{keyName}", getProfileField).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/uk.tcpip.msc4133/profile/{userID}/{keyName}", changeProfileField).Methods(http.MethodPut, http.MethodDelete, http.MethodOptions)
	// Browsers use the OPTIONS HTTP method to check if the CORS policy allows
	// PUT requests, so we need to allow this method

	v3mux.Handle("/account/3pid",
		httputil.MakeAuthAPI("account_3pid", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetAssociated3PIDs(req, userAPI, device)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	for _, operation := range []string{"add", "bind", "unbind"} {
		if oidcEnabled {
			v3mux.Handle("/account/3pid/"+operation, msc3861ForbiddenHandler("account_3pid_"+operation)).Methods(http.MethodPost, http.MethodOptions)
			continue
		}
		v3mux.Handle("/account/3pid/"+operation, httputil.MakeAuthAPI("account_3pid_"+operation, userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if operation != "unbind" {
				if res := rateLimits.Limit(req, device); res != nil {
					return *res
				}
			}
			switch operation {
			case "add":
				return Add3PID(req, userAPI, device, cfg, threePIDClient, userInteractiveAuth)
			case "bind":
				return Bind3PID(req, userAPI, device, cfg, threePIDClient)
			default:
				return Unbind3PID(req, userAPI, device, cfg, threePIDClient)
			}
		})).Methods(http.MethodPost, http.MethodOptions)
	}

	if oidcEnabled {
		v3mux.Handle("/account/3pid",
			msc3861ForbiddenHandler("account_3pid"),
		).Methods(http.MethodPost, http.MethodOptions)
	} else {
		v3mux.Handle("/account/3pid",
			httputil.MakeAuthAPI("account_3pid", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				return CheckAndSave3PIDAssociation(req, userAPI, device, cfg, threePIDClient)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	if oidcEnabled {
		v3mux.Handle(
			"/account/3pid/delete",
			msc3861ForbiddenHandler("account_3pid_delete"),
		).Methods(http.MethodPost, http.MethodOptions)

		for _, medium := range []string{"email", "msisdn"} {
			v3mux.Handle(
				"/{path:(?:account/3pid|register)}/"+medium+"/requestToken",
				msc3861ForbiddenHandler("account_3pid_request_token"),
			).Methods(http.MethodPost, http.MethodOptions)
		}
	} else {
		v3mux.Handle(
			"/account/3pid/delete",
			httputil.MakeAuthAPI("account_3pid", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				return Forget3PID(req, userAPI, device, cfg, threePIDClient)
			}),
		).Methods(http.MethodPost, http.MethodOptions)

		v3mux.Handle(
			"/{path:(?:account/3pid|register)}/email/requestToken",
			httputil.MakeExternalAPI("account_3pid_request_token", func(req *http.Request) util.JSONResponse {
				return RequestEmailToken(req, userAPI, cfg, threePIDClient)
			}),
		).Methods(http.MethodPost, http.MethodOptions)
		v3mux.Handle(
			"/{path:(?:account/3pid|register)}/msisdn/requestToken",
			httputil.MakeExternalAPI("account_3pid_request_token", func(req *http.Request) util.JSONResponse {
				return RequestMSISDNToken()
			}),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	v3mux.Handle("/voip/turnServer",
		httputil.MakeAuthAPI("turn_server", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			return RequestTurnServer(req, device, cfg)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/thirdparty/protocols",
		httputil.MakeAuthAPI("thirdparty_protocols", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return Protocols(req, asAPI, device, "")
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/thirdparty/protocol/{protocolID}",
		httputil.MakeAuthAPI("thirdparty_protocols", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return Protocols(req, asAPI, device, vars["protocolID"])
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/thirdparty/user/{protocolID}",
		httputil.MakeAuthAPI("thirdparty_user", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return User(req, asAPI, device, vars["protocolID"], req.URL.Query())
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/thirdparty/user",
		httputil.MakeAuthAPI("thirdparty_user", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return User(req, asAPI, device, "", req.URL.Query())
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/thirdparty/location/{protocolID}",
		httputil.MakeAuthAPI("thirdparty_location", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return Location(req, asAPI, device, vars["protocolID"], req.URL.Query())
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/thirdparty/location",
		httputil.MakeAuthAPI("thirdparty_location", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return Location(req, asAPI, device, "", req.URL.Query())
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/initialSync",
		httputil.MakeExternalAPI("rooms_initial_sync", func(req *http.Request) util.JSONResponse {
			// TODO: Allow people to peek into rooms.
			return util.JSONResponse{
				Code: http.StatusForbidden,
				JSON: spec.GuestAccessForbidden("Guest access not implemented"),
			}
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/user/{userID}/account_data/{type}",
		httputil.MakeAuthAPI("user_account_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			if req.Method == http.MethodDelete {
				return DeleteAccountData(req, userAPI, device, vars["userID"], "", vars["type"])
			}
			return SaveAccountData(req, userAPI, device, vars["userID"], "", vars["type"], syncProducer)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodDelete, http.MethodOptions)

	v3mux.Handle("/user/{userID}/rooms/{roomID}/account_data/{type}",
		httputil.MakeAuthAPI("user_account_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			if req.Method == http.MethodDelete {
				return DeleteAccountData(req, userAPI, device, vars["userID"], vars["roomID"], vars["type"])
			}
			return SaveAccountData(req, userAPI, device, vars["userID"], vars["roomID"], vars["type"], syncProducer)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPut, http.MethodDelete, http.MethodOptions)

	v3mux.Handle("/user/{userID}/account_data/{type}",
		httputil.MakeAuthAPI("user_account_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetAccountData(req, userAPI, device, vars["userID"], "", vars["type"])
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet)

	v3mux.Handle("/user/{userID}/rooms/{roomID}/account_data/{type}",
		httputil.MakeAuthAPI("user_account_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetAccountData(req, userAPI, device, vars["userID"], vars["roomID"], vars["type"])
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet)

	v3mux.Handle("/admin/whois/{userID}",
		httputil.MakeAuthAPI("admin_whois", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetAdminWhois(req, userAPI, device, vars["userID"])
		}),
	).Methods(http.MethodGet)

	v3mux.Handle("/user/{userID}/openid/request_token",
		httputil.MakeAuthAPI("openid_request_token", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return CreateOpenIDToken(req, userAPI, device, vars["userID"], cfg)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/user_directory/search",
		httputil.MakeAuthAPI("userdirectory_search", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			postContent := struct {
				SearchString string `json:"search_term"`
				Limit        int    `json:"limit"`
			}{}

			if resErr := clientutil.UnmarshalJSONRequest(req, &postContent); resErr != nil {
				return *resErr
			}
			return SearchUserDirectory(
				req.Context(),
				device,
				rsAPI,
				userDirectoryProvider,
				postContent.SearchString,
				postContent.Limit,
				cfg.Matrix.ServerName,
			)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/read_markers",
		httputil.MakeAuthAPI("rooms_read_markers", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SaveReadMarker(req, userAPI, rsAPI, syncProducer, device, vars["roomID"])
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/forget",
		httputil.MakeAuthAPI("rooms_forget", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SendForget(req, device, vars["roomID"], rsAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/upgrade",
		httputil.MakeAuthAPI("rooms_upgrade", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return UpgradeRoom(req, device, cfg, vars["roomID"], userAPI, rsAPI, asAPI)
		}, httputil.WithDenySuspended()),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/devices",
		httputil.MakeAuthAPI("get_devices", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetDevicesByLocalpart(req, userAPI, device)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/devices/{deviceID}",
		httputil.MakeAuthAPI("get_device", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetDeviceByID(req, userAPI, device, vars["deviceID"])
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	if oidcEnabled {
		v3mux.Handle("/devices/{deviceID}", msc3861ForbiddenHandler("device_data")).Methods(http.MethodPut, http.MethodOptions)
		v3mux.Handle("/devices/{deviceID}", msc3861ForbiddenHandler("delete_device")).Methods(http.MethodDelete, http.MethodOptions)
		v3mux.Handle("/delete_devices", msc3861ForbiddenHandler("delete_devices")).Methods(http.MethodPost, http.MethodOptions)
	} else {
		v3mux.Handle("/devices/{deviceID}",
			httputil.MakeAuthAPI("device_data", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
				if err != nil {
					return util.ErrorResponse(err)
				}
				return UpdateDeviceByID(req, userAPI, device, vars["deviceID"])
			}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
		).Methods(http.MethodPut, http.MethodOptions)

		v3mux.Handle("/devices/{deviceID}",
			httputil.MakeAuthAPI("delete_device", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
				if err != nil {
					return util.ErrorResponse(err)
				}
				return DeleteDeviceById(req, userInteractiveAuth, userAPI, device, vars["deviceID"])
			}, httputil.WithAllowCallGuests()),
		).Methods(http.MethodDelete, http.MethodOptions)

		v3mux.Handle("/delete_devices",
			httputil.MakeAuthAPI("delete_devices", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
				return DeleteDevices(req, userInteractiveAuth, userAPI, device)
			}, httputil.WithAllowCallGuests()),
		).Methods(http.MethodPost, http.MethodOptions)
	}

	v3mux.Handle("/notifications",
		httputil.MakeAuthAPI("get_notifications", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetNotifications(req, device, userAPI)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushers",
		httputil.MakeAuthAPI("get_pushers", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return GetPushers(req, device, userAPI)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/pushers/set",
		httputil.MakeAuthAPI("set_pushers", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			return SetPusher(req, device, userAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	// Stub implementations for sytest
	v3mux.Handle("/events",
		httputil.MakeAuthAPI("events", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{Code: http.StatusOK, JSON: map[string]any{
				"chunk": []any{},
				"start": "",
				"end":   "",
			}}
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/initialSync",
		httputil.MakeAuthAPI("initial_sync", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return util.JSONResponse{Code: http.StatusOK, JSON: map[string]any{
				"end": "",
			}}
		}, httputil.WithAllowGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/user/{userId}/rooms/{roomId}/tags",
		httputil.MakeAuthAPI("get_tags", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetTags(req, userAPI, device, vars["userId"], vars["roomId"], syncProducer)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/user/{userId}/rooms/{roomId}/tags/{tag}",
		httputil.MakeAuthAPI("put_tag", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return PutTag(req, userAPI, device, vars["userId"], vars["roomId"], vars["tag"], syncProducer)
		}),
	).Methods(http.MethodPut, http.MethodOptions)

	v3mux.Handle("/user/{userId}/rooms/{roomId}/tags/{tag}",
		httputil.MakeAuthAPI("delete_tag", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return DeleteTag(req, userAPI, device, vars["userId"], vars["roomId"], vars["tag"], syncProducer)
		}),
	).Methods(http.MethodDelete, http.MethodOptions)

	v3mux.Handle("/capabilities",
		httputil.MakeAuthAPI("capabilities", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			return GetCapabilities(rsAPI, oidcEnabled, &cfg.DelayedEvents, device)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	// Key Backup Versions (Metadata)
	//
	// Call guests may look up the backup version, which clients do at start
	// and which reports that there is none, but may not create or use one:
	// their keys die with the account.

	getBackupKeysVersion := httputil.MakeAuthAPI("get_backup_keys_version", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return KeyBackupVersion(req, userAPI, device, vars["version"])
	}, httputil.WithAllowCallGuests())

	getLatestBackupKeysVersion := httputil.MakeAuthAPI("get_latest_backup_keys_version", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		return KeyBackupVersion(req, userAPI, device, "")
	}, httputil.WithAllowCallGuests())

	putBackupKeysVersion := httputil.MakeAuthAPI("put_backup_keys_version", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return ModifyKeyBackupVersionAuthData(req, userAPI, device, vars["version"])
	})

	deleteBackupKeysVersion := httputil.MakeAuthAPI("delete_backup_keys_version", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return DeleteKeyBackupVersion(req, userAPI, device, vars["version"])
	})

	postNewBackupKeysVersion := httputil.MakeAuthAPI("post_new_backup_keys_version", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		return CreateKeyBackupVersion(req, userAPI, device)
	})

	v3mux.Handle("/room_keys/version/{version}", getBackupKeysVersion).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/room_keys/version", getLatestBackupKeysVersion).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/room_keys/version/{version}", putBackupKeysVersion).Methods(http.MethodPut, http.MethodOptions)
	v3mux.Handle("/room_keys/version/{version}", deleteBackupKeysVersion).Methods(http.MethodDelete, http.MethodOptions)
	v3mux.Handle("/room_keys/version", postNewBackupKeysVersion).Methods(http.MethodPost, http.MethodOptions)

	unstableMux.Handle("/room_keys/version/{version}", getBackupKeysVersion).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/room_keys/version", getLatestBackupKeysVersion).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/room_keys/version/{version}", putBackupKeysVersion).Methods(http.MethodPut, http.MethodOptions)
	unstableMux.Handle("/room_keys/version/{version}", deleteBackupKeysVersion).Methods(http.MethodDelete, http.MethodOptions)
	unstableMux.Handle("/room_keys/version", postNewBackupKeysVersion).Methods(http.MethodPost, http.MethodOptions)

	// Inserting E2E Backup Keys

	// Bulk room and session
	putBackupKeys := httputil.MakeAuthAPI("put_backup_keys", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		version := req.URL.Query().Get("version")
		if version == "" {
			return util.JSONResponse{
				Code: 400, //nolint:mnd
				JSON: spec.InvalidParam("version must be specified"),
			}
		}
		var reqBody keyBackupSessionRequest
		resErr := clientutil.UnmarshalJSONRequest(req, &reqBody)
		if resErr != nil {
			return *resErr
		}
		return UploadBackupKeys(req, userAPI, device, version, &reqBody)
	})

	// Single room bulk session
	putBackupKeysRoom := httputil.MakeAuthAPI("put_backup_keys_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		version := req.URL.Query().Get("version")
		if version == "" {
			return util.JSONResponse{
				Code: 400, //nolint:mnd
				JSON: spec.InvalidParam("version must be specified"),
			}
		}
		roomID := vars["roomID"]
		var reqBody keyBackupSessionRequest
		reqBody.Rooms = make(map[string]struct {
			Sessions map[string]userapi.KeyBackupSession `json:"sessions"`
		})
		reqBody.Rooms[roomID] = struct {
			Sessions map[string]userapi.KeyBackupSession `json:"sessions"`
		}{
			Sessions: map[string]userapi.KeyBackupSession{},
		}
		body := reqBody.Rooms[roomID]
		resErr := clientutil.UnmarshalJSONRequest(req, &body)
		if resErr != nil {
			return *resErr
		}
		reqBody.Rooms[roomID] = body
		return UploadBackupKeys(req, userAPI, device, version, &reqBody)
	})

	// Single room, single session
	putBackupKeysRoomSession := httputil.MakeAuthAPI("put_backup_keys_room_session", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		version := req.URL.Query().Get("version")
		if version == "" {
			return util.JSONResponse{
				Code: 400, //nolint:mnd
				JSON: spec.InvalidParam("version must be specified"),
			}
		}
		var reqBody userapi.KeyBackupSession
		resErr := clientutil.UnmarshalJSONRequest(req, &reqBody)
		if resErr != nil {
			return *resErr
		}
		roomID := vars["roomID"]
		sessionID := vars["sessionID"]
		var keyReq keyBackupSessionRequest
		keyReq.Rooms = make(map[string]struct {
			Sessions map[string]userapi.KeyBackupSession `json:"sessions"`
		})
		keyReq.Rooms[roomID] = struct {
			Sessions map[string]userapi.KeyBackupSession `json:"sessions"`
		}{
			Sessions: make(map[string]userapi.KeyBackupSession),
		}
		keyReq.Rooms[roomID].Sessions[sessionID] = reqBody
		return UploadBackupKeys(req, userAPI, device, version, &keyReq)
	})

	v3mux.Handle("/room_keys/keys", putBackupKeys).Methods(http.MethodPut, http.MethodOptions)
	v3mux.Handle("/room_keys/keys/{roomID}", putBackupKeysRoom).Methods(http.MethodPut, http.MethodOptions)
	v3mux.Handle("/room_keys/keys/{roomID}/{sessionID}", putBackupKeysRoomSession).Methods(http.MethodPut, http.MethodOptions)

	unstableMux.Handle("/room_keys/keys", putBackupKeys).Methods(http.MethodPut, http.MethodOptions)
	unstableMux.Handle("/room_keys/keys/{roomID}", putBackupKeysRoom).Methods(http.MethodPut, http.MethodOptions)
	unstableMux.Handle("/room_keys/keys/{roomID}/{sessionID}", putBackupKeysRoomSession).Methods(http.MethodPut, http.MethodOptions)

	// Querying E2E Backup Keys

	getBackupKeys := httputil.MakeAuthAPI("get_backup_keys", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		return GetBackupKeys(req, userAPI, device, req.URL.Query().Get("version"), "", "")
	})

	getBackupKeysRoom := httputil.MakeAuthAPI("get_backup_keys_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return GetBackupKeys(req, userAPI, device, req.URL.Query().Get("version"), vars["roomID"], "")
	})

	getBackupKeysRoomSession := httputil.MakeAuthAPI("get_backup_keys_room_session", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return GetBackupKeys(req, userAPI, device, req.URL.Query().Get("version"), vars["roomID"], vars["sessionID"])
	})

	v3mux.Handle("/room_keys/keys", getBackupKeys).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/room_keys/keys/{roomID}", getBackupKeysRoom).Methods(http.MethodGet, http.MethodOptions)
	v3mux.Handle("/room_keys/keys/{roomID}/{sessionID}", getBackupKeysRoomSession).Methods(http.MethodGet, http.MethodOptions)

	unstableMux.Handle("/room_keys/keys", getBackupKeys).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/room_keys/keys/{roomID}", getBackupKeysRoom).Methods(http.MethodGet, http.MethodOptions)
	unstableMux.Handle("/room_keys/keys/{roomID}/{sessionID}", getBackupKeysRoomSession).Methods(http.MethodGet, http.MethodOptions)

	// Deleting E2E Backup Keys

	deleteBackupKeys := httputil.MakeAuthAPI("delete_backup_keys", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		return DeleteBackupKeys(req, userAPI, device, req.URL.Query().Get("version"), "", "")
	})

	deleteBackupKeysRoom := httputil.MakeAuthAPI("delete_backup_keys_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return DeleteBackupKeys(req, userAPI, device, req.URL.Query().Get("version"), vars["roomID"], "")
	})

	deleteBackupKeysRoomSession := httputil.MakeAuthAPI("delete_backup_keys_room_session", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
		if err != nil {
			return util.ErrorResponse(err)
		}
		return DeleteBackupKeys(req, userAPI, device, req.URL.Query().Get("version"), vars["roomID"], vars["sessionID"])
	})

	v3mux.Handle("/room_keys/keys", deleteBackupKeys).Methods(http.MethodDelete, http.MethodOptions)
	v3mux.Handle("/room_keys/keys/{roomID}", deleteBackupKeysRoom).Methods(http.MethodDelete, http.MethodOptions)
	v3mux.Handle("/room_keys/keys/{roomID}/{sessionID}", deleteBackupKeysRoomSession).Methods(http.MethodDelete, http.MethodOptions)

	unstableMux.Handle("/room_keys/keys", deleteBackupKeys).Methods(http.MethodDelete, http.MethodOptions)
	unstableMux.Handle("/room_keys/keys/{roomID}", deleteBackupKeysRoom).Methods(http.MethodDelete, http.MethodOptions)
	unstableMux.Handle("/room_keys/keys/{roomID}/{sessionID}", deleteBackupKeysRoomSession).Methods(http.MethodDelete, http.MethodOptions)

	// Cross-signing device keys

	postDeviceSigningKeys := httputil.MakeAuthAPI("post_device_signing_keys", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		return UploadCrossSigningDeviceKeys(req, userAPI, device, userAPI.QueryAccountByPassword, cfg, mscCfg)
	})

	postDeviceSigningSignatures := httputil.MakeAuthAPI("post_device_signing_signatures", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
		return UploadCrossSigningDeviceSignatures(req, userAPI, device)
	}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests())

	v3mux.Handle("/keys/device_signing/upload", postDeviceSigningKeys).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/keys/signatures/upload", postDeviceSigningSignatures).Methods(http.MethodPost, http.MethodOptions)

	unstableMux.Handle("/keys/device_signing/upload", postDeviceSigningKeys).Methods(http.MethodPost, http.MethodOptions)
	unstableMux.Handle("/keys/signatures/upload", postDeviceSigningSignatures).Methods(http.MethodPost, http.MethodOptions)

	// Supplying a device ID is deprecated.
	v3mux.Handle("/keys/upload/{deviceID}",
		httputil.MakeAuthAPI("keys_upload", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return UploadKeys(req, userAPI, device)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/keys/upload",
		httputil.MakeAuthAPI("keys_upload", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return UploadKeys(req, userAPI, device)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/keys/query",
		httputil.MakeAuthAPI("keys_query", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return QueryKeys(req, userAPI, device)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/keys/claim",
		httputil.MakeAuthAPI("keys_claim", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			return ClaimKeys(req, userAPI)
		}, httputil.WithAllowGuests(), httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/rooms/{roomId}/receipt/{receiptType}/{eventId}",
		httputil.MakeAuthAPI(spec.Join, userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}

			return SetReceipt(req, rsAPI, userAPI, syncProducer, device, vars["roomId"], vars["receiptType"], vars["eventId"])
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodPost, http.MethodOptions)
	v3mux.Handle("/presence/{userId}/status",
		httputil.MakeAuthAPI("set_presence", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return SetPresence(req, cfg, device, syncProducer, vars["userId"])
		}),
	).Methods(http.MethodPut, http.MethodOptions)
	v3mux.Handle("/presence/{userId}/status",
		httputil.MakeAuthAPI("get_presence", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetPresence(req, device, natsClient, cfg.Matrix.JetStream.Prefixed(jetstream.RequestPresence), vars["userId"])
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/joined_members",
		httputil.MakeAuthAPI("rooms_members", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetJoinedMembers(req, device, vars["roomID"], rsAPI)
		}, httputil.WithAllowCallGuests()),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/report/{eventID}",
		httputil.MakeAuthAPI("report_event", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return ReportEvent(req, device, vars["roomID"], vars["eventID"], rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	v3mux.Handle("/rooms/{roomID}/report",
		httputil.MakeAuthAPI("report_room", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return ReportRoom(req, device, vars["roomID"], rsAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	synapseAdminRouter.Handle("/admin/v1/room_reports",
		httputil.MakeAdminAPI("admin_room_reports", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			from := parseUint64OrDefault(req.URL.Query().Get("from"), 0)
			limit := parseUint64OrDefault(req.URL.Query().Get("limit"), 100) //nolint:mnd
			dir := req.URL.Query().Get("dir")
			// Newest first unless dir=f, as for event reports.
			backwards := dir == "" || dir == "b"
			return GetRoomReports(req, rsAPI, from, limit, backwards, req.URL.Query().Get("user_id"), req.URL.Query().Get("room_id"))
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	v3mux.Handle("/users/{userID}/report",
		httputil.MakeAuthAPI("report_user", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			if r := rateLimits.Limit(req, device); r != nil {
				return *r
			}
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return ReportUser(req, cfg, device, vars["userID"], rsAPI, userAPI)
		}),
	).Methods(http.MethodPost, http.MethodOptions)

	synapseAdminRouter.Handle("/admin/v1/user_reports",
		httputil.MakeAdminAPI("admin_user_reports", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			from := parseUint64OrDefault(req.URL.Query().Get("from"), 0)
			limit := parseUint64OrDefault(req.URL.Query().Get("limit"), 100) //nolint:mnd
			dir := req.URL.Query().Get("dir")
			// Newest first unless dir=f, as for event reports.
			backwards := dir == "" || dir == "b"
			return GetUserReports(req, rsAPI, from, limit, backwards, req.URL.Query().Get("user_id"), req.URL.Query().Get("target_user_id"))
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	synapseAdminRouter.Handle("/admin/v1/event_reports",
		httputil.MakeAdminAPI("admin_report_events", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			from := parseUint64OrDefault(req.URL.Query().Get("from"), 0)
			limit := parseUint64OrDefault(req.URL.Query().Get("limit"), 100) //nolint:mnd
			dir := req.URL.Query().Get("dir")
			userID := req.URL.Query().Get("user_id")
			roomID := req.URL.Query().Get("room_id")

			// Go backwards if direction is empty or "b"
			backwards := dir == "" || dir == "b"
			return GetEventReports(req, rsAPI, from, limit, backwards, userID, roomID)
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	synapseAdminRouter.Handle("/admin/v1/event_reports/{reportID}",
		httputil.MakeAdminAPI("admin_report_event", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return GetEventReport(req, rsAPI, vars["reportID"])
		}),
	).Methods(http.MethodGet, http.MethodOptions)

	synapseAdminRouter.Handle("/admin/v1/event_reports/{reportID}",
		httputil.MakeAdminAPI("admin_report_event_delete", userAPI, func(req *http.Request, device *userapi.Device) util.JSONResponse {
			vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
			if err != nil {
				return util.ErrorResponse(err)
			}
			return DeleteEventReport(req, rsAPI, vars["reportID"])
		}),
	).Methods(http.MethodDelete, http.MethodOptions)

	return delayedEvents
}
