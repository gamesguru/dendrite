// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/stretchr/testify/require"

	fedapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// roomRig is a roomserver with what is needed to run other components on it.
type roomRig struct {
	t          *testing.T
	cfg        *config.Zendrite
	processCtx *process.ProcessContext
	cm         *sqlutil.Connections
	nats       *jetstream.NATSInstance
	caches     *caching.Caches
	rsAPI      *internal.RoomserverInternalAPI
	db         storage.Database
}

func newRoomRig(t *testing.T, dbType test.DBType, remote fedapi.RoomserverFederationAPI) *roomRig {
	t.Helper()
	cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
	t.Cleanup(closeDB)
	rig := &roomRig{
		t: t, cfg: cfg, processCtx: processCtx,
		cm:     sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions),
		nats:   &jetstream.NATSInstance{},
		caches: caching.NewRistrettoCache(8*1024*1024, time.Hour, caching.DisableMetrics),
	}
	rsAPI, ok := roomserver.NewInternalAPI(processCtx, cfg, rig.cm, rig.nats, rig.caches, caching.DisableMetrics).(*internal.RoomserverInternalAPI)
	require.True(t, ok)
	rsAPI.SetFederationAPI(remote, &gomatrixserverlib.KeyRing{KeyDatabase: sharedKey{}})
	rig.rsAPI, rig.db = rsAPI, rsAPI.DB
	return rig
}

func (r *roomRig) send(events ...*types.HeaderedEvent) {
	r.t.Helper()
	require.NoError(r.t, api.SendEvents(context.Background(), r.rsAPI, api.KindNew, cloneEvents(events), "test", "test", "test", nil, false))
}

func (r *roomRig) current(roomID, evType, stateKey string) string {
	r.t.Helper()
	ev, err := r.db.GetStateEvent(context.Background(), roomID, evType, stateKey)
	require.NoError(r.t, err)
	if ev == nil {
		return ""
	}
	return ev.EventID()
}

// cloneEvents copies the events' mutable wrappers, which the database subtests
// would otherwise share while running in parallel.
func cloneEvents(events []*types.HeaderedEvent) []*types.HeaderedEvent {
	clones := make([]*types.HeaderedEvent, len(events))
	for i, ev := range events {
		clone := *ev
		clones[i] = &clone
	}
	return clones
}
