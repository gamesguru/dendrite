package main

import (
	"flag"
	"fmt"
	"path/filepath"
	"time"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/goccy/go-yaml"
	"golang.org/x/crypto/bcrypt"

	"codefloe.com/pat-s/zendrite/setup/config"
)

func main() {
	defaultsForCI := flag.Bool("ci", false, "Populate the configuration with sane defaults for use in CI")
	serverName := flag.String("server", "", "The domain name of the server if not 'localhost'")
	dbURI := flag.String("db", "", "The DB URI to use for all components (PostgreSQL only)")
	dirPath := flag.String("dir", "./", "The folder to use for paths (like SQLite databases, media storage)")
	normalise := flag.String("normalise", "", "Normalise an existing configuration file by adding new/missing options and defaults")
	flag.Parse()

	var cfg *config.Zendrite
	if *normalise == "" {
		cfg = &config.Zendrite{
			Version: config.Version,
		}
		cfg.Defaults(config.DefaultOpts{
			Generate:       true,
			SingleDatabase: true,
		})
		if *serverName != "" {
			cfg.Global.ServerName = spec.ServerName(*serverName)
		}
		uri := config.DataSource(*dbURI)
		if uri.IsSQLite() || uri == "" {
			for name, db := range map[string]*config.DatabaseOptions{
				"federationapi": &cfg.FederationAPI.Database,
				"keyserver":     &cfg.KeyServer.Database,
				"mscs":          &cfg.MSCs.Database,
				"mediaapi":      &cfg.MediaAPI.Database,
				"roomserver":    &cfg.RoomServer.Database,
				"syncapi":       &cfg.SyncAPI.Database,
				"userapi":       &cfg.UserAPI.AccountDatabase,
				"relayapi":      &cfg.RelayAPI.Database,
			} {
				if uri == "" {
					path := filepath.Join(*dirPath, fmt.Sprintf("zendrite_%s.db", name))
					db.ConnectionString = config.DataSource(fmt.Sprintf("file:%s", path))
				} else {
					db.ConnectionString = uri
				}
				// A CI server's disk is shared and busy, where a commit that
				// fsyncs several times makes request timeouts a gamble.
				db.SQLiteWAL = *defaultsForCI
			}
		} else {
			cfg.Global.DatabaseOptions.ConnectionString = uri
		}
		cfg.MediaAPI.Storage.Type = "local"
		cfg.MediaAPI.Storage.Local.BasePath = config.Path(filepath.Join(*dirPath, "media"))
		cfg.Global.JetStream.StoragePath = config.Path(*dirPath)
		cfg.SyncAPI.Fulltext.IndexPath = config.Path(filepath.Join(*dirPath, "searchindex"))
		cfg.Logging = []config.LogrusHook{
			{
				Type:  "file",
				Level: "info",
				Params: map[string]any{
					"path": filepath.Join(*dirPath, "log"),
				},
			},
		}
		if *defaultsForCI {
			// Exercise MSC4140 in Complement. The default zero delay disables
			// scheduling, while the suite schedules events up to one hour ahead.
			cfg.ClientAPI.DelayedEvents.MaxDelay = 24 * time.Hour //nolint:mnd
			// Complement exercises the media URL preview endpoint.
			cfg.MediaAPI.URLPreview.Enabled = true
			// Complement's preview fixture is served from the Docker bridge
			// network. Keep this exception limited to the generated test config.
			cfg.MediaAPI.URLPreview.IPRangeWhitelist = []string{"172.16.0.0/12"}
			// Complement covers federation presence and sliding-sync set_presence.
			cfg.Global.Presence.EnableInbound = true
			cfg.Global.Presence.EnableOutbound = true
			cfg.AppServiceAPI.DisableTLSValidation = true
			// Complement mounts one registration file per application service
			// into this directory.
			cfg.AppServiceAPI.ConfigFiles = []string{"/complement/appservice/"}
			cfg.ClientAPI.RateLimiting.Enabled = false
			// The delayed-event management endpoints have their own limiter. The
			// MSC4140 Complement suite deliberately makes bursts of lookup and
			// management requests, so it must be disabled alongside the general
			// client rate limiter.
			cfg.ClientAPI.DelayedEvents.ManagementRateLimiting.Enabled = false
			// Test suites register users with passwords such as "secret".
			cfg.ClientAPI.MinPasswordLength = 1
			cfg.FederationAPI.DisableTLSValidation = false
			cfg.FederationAPI.DisableHTTPKeepalives = true
			// Complement restarts servers and expects delivery to resume
			// within seconds, as Synapse's Complement config does.
			cfg.FederationAPI.FederationMinRetryExponent = 0
			// Complement waits out a failed key fetch before checking that a
			// success clears it. The transport backoff still spaces retries.
			cfg.FederationAPI.ServerKeyFetchBackoff = time.Second
			// Complement joins rooms whose servers all fail to give state, and expects the
			// join to be abandoned within seconds.
			cfg.FederationAPI.PartialStateResyncGiveUpAfter = 5 * time.Second //nolint:mnd
			// Exercise MSC4521 reconciliation. The rezzy build enables the
			// endpoints; a non-rezzy build does not register them.
			cfg.FederationAPI.MSC4521Enabled = true
			// Complement expects a server which was paused or cut off to catch up
			// within seconds.
			cfg.FederationAPI.MSC4521CatchUpInterval = time.Second
			// Allow allow networks when running in CI, as otherwise connections
			// to other servers might be blocked when running Complement/Sytest.
			cfg.FederationAPI.DenyNetworkCIDRs = []string{}
			cfg.FederationAPI.AllowNetworkCIDRs = []string{}
			// don't hit matrix.org when running tests!!!
			cfg.FederationAPI.KeyPerspectives = config.KeyPerspectives{}
			cfg.MediaAPI.Storage.Type = "local"
			cfg.MediaAPI.Storage.Local.BasePath = config.Path(filepath.Join(*dirPath, "media"))
			cfg.MSCs.MSCs = []string{"msc2836", "msc2444", "msc2753"}
			cfg.Logging[0].Level = "trace"
			cfg.Logging[0].Type = "std"
			cfg.UserAPI.BCryptCost = bcrypt.MinCost
			// Complement restarts servers mid-test and expects queued work (device
			// list and to-device EDUs) to survive, which in-memory streams lose.
			cfg.Global.JetStream.InMemory = false
			cfg.Global.JetStream.StoragePath = config.Path(*dirPath)
			cfg.ClientAPI.RegistrationDisabled = false
			cfg.ClientAPI.OpenRegistrationWithoutVerificationEnabled = true
			cfg.ClientAPI.RegistrationSharedSecret = "complement"
			// Set the flags only: replacing the struct would zero
			// federation_interval, which the loader rejects.
			cfg.Global.Presence.EnableInbound = true
			cfg.Global.Presence.EnableOutbound = true
			cfg.SyncAPI.Fulltext = config.Fulltext{
				Enabled:   true,
				IndexPath: config.Path(filepath.Join(*dirPath, "searchindex")),
				InMemory:  true,
				Language:  "en",
			}
		}
	} else {
		var err error
		if cfg, err = config.Load(*normalise); err != nil {
			panic(err)
		}
	}

	j, err := yaml.Marshal(cfg)
	if err != nil {
		panic(err)
	}

	fmt.Println(string(j))
}
