// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package ha

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

// The table of the legacy repair outbox makes an upgrade need the offline
// procedure, both for a standby and at activation. Without the table, builds of
// the same level roll forward.
func TestLegacyRepairOutboxRefusesRollingUpgrade(t *testing.T) {
	for _, tc := range []struct {
		name         string
		level, floor int
		outbox       bool
		refused      bool
	}{
		{name: "main", level: 33, floor: 27, refused: true},
		{name: "upstream level 38", level: 38, floor: 1, refused: true},
		{name: "repair build", level: 39, floor: 38, outbox: true, refused: true},
		{name: "rolled back below the repair builds", level: 33, floor: 27, outbox: true, refused: true},
		{name: "earlier level 40 build", level: 40, floor: 38, outbox: true, refused: true},
		{name: "already reconciled", level: 40, floor: 40, outbox: true, refused: true},
		{name: "earlier level 41 build", level: 41, floor: 41, refused: true},
		{name: "record reset before draining the outbox", outbox: true, refused: true},
		{name: "offline procedure removed the drained outbox"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn, cleanup := test.PrepareDBConnectionString(t, test.DBTypePostgres)
			defer cleanup()
			conn, err := pgx.Connect(t.Context(), dsn)
			require.NoError(t, err)
			defer func() { _ = conn.Close(context.WithoutCancel(t.Context())) }()
			_, err = conn.Exec(t.Context(), compatibilitySchema)
			require.NoError(t, err)
			if tc.level > 0 {
				_, err = conn.Exec(t.Context(), "INSERT INTO zendrite_ha_compatibility (id, fingerprint, protocol, level, floor, version) VALUES (1, 'deployment', 1, $1, $2, 'old')", tc.level, tc.floor)
				require.NoError(t, err)
			}
			if tc.outbox {
				_, err = conn.Exec(t.Context(), "CREATE TABLE roomserver_repair_output (room_id TEXT PRIMARY KEY NOT NULL, output_json TEXT NOT NULL)")
				require.NoError(t, err)
			}

			haCfg := testHAConfig(time.Hour, time.Hour)
			haCfg.Compatibility = "deployment"
			cfg := &config.Zendrite{}
			cfg.Global.HA = config.HA{Enabled: true, Compatibility: "deployment", Version: "new"}
			cfg.Global.DatabaseOptions.ConnectionString = config.DataSource(dsn)
			gate := NewPostgresGate(dsn, haCfg)
			_, standbyErr := gate.Prepare(t.Context())
			require.NoError(t, gate.Acquire(t.Context(), Candidate{Identity: "a", LeaseName: "matrix", LeaseNamespace: "example"}))
			release, activateErr := PrepareStorage(t.Context(), cfg, gate)
			var level, floor int
			if tc.refused {
				require.ErrorIs(t, standbyErr, ErrIncompatibleBuild)
				require.ErrorIs(t, activateErr, ErrIncompatibleBuild)
				if tc.level > 0 {
					require.NoError(t, conn.QueryRow(t.Context(), "SELECT level, floor FROM zendrite_ha_compatibility").Scan(&level, &floor))
					require.Equal(t, []int{tc.level, tc.floor}, []int{level, floor}, "a refused activation must not rewrite the record")
				}
				return
			}
			require.NoError(t, standbyErr)
			require.NoError(t, activateErr)
			release()
			require.NoError(t, conn.QueryRow(t.Context(), "SELECT level, floor FROM zendrite_ha_compatibility").Scan(&level, &floor))
			require.Equal(t, []int{Release().Level, Release().RollbackTo}, []int{level, floor})
		})
	}
}
