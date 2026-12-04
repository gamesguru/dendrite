// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package roomserver_test

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"

	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rsinternal "codefloe.com/pat-s/zendrite/roomserver/internal"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/test"
	"codefloe.com/pat-s/zendrite/test/testrig"
)

// countingFederationAPI counts the requests made to fill gaps in a room.
type countingFederationAPI struct {
	fetchEventFederationAPI
	requests *atomic.Int32
}

func (f countingFederationAPI) GetEvent(
	ctx context.Context, origin, s spec.ServerName, eventID string,
) (gomatrixserverlib.Transaction, error) {
	f.requests.Add(1)
	return f.fetchEventFederationAPI.GetEvent(ctx, origin, s, eventID)
}

func (f countingFederationAPI) LookupMissingEvents(
	ctx context.Context, origin, s spec.ServerName, roomID string,
	missing fclient.MissingEvents, version gomatrixserverlib.RoomVersion,
) (fclient.RespMissingEvents, error) {
	f.requests.Add(1)
	return f.fetchEventFederationAPI.LookupMissingEvents(ctx, origin, s, roomID, missing, version)
}

// An event whose parent in the same batch fails to import must not be
// submitted, or input would ask the origin for the parent again.
func TestPerformAdminImportEventsSkipsChildOfFailedEvent(t *testing.T) {
	alice := test.NewUser(t)
	bob := test.NewUser(t, test.WithSigningServer(remoteServer, "ed25519:remote", test.PrivateKeyA))
	ctx := context.Background()

	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		room := test.NewRoom(t, alice, test.RoomPreset(test.PresetPublicChat))
		room.CreateAndInsert(t, bob, spec.MRoomMember, map[string]any{"membership": spec.Join}, test.WithStateKey(bob.ID))
		known := len(room.Events())
		parent := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "parent"})
		child := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "child"})
		grandchild := room.CreateAndInsert(t, bob, "m.room.message", map[string]any{"body": "grandchild"})

		// Signatures are not part of the event ID.
		badParent, err := sjson.SetBytes(parent.JSON(), `signatures.remote\.test.ed25519:remote`,
			spec.Base64Bytes(make([]byte, ed25519.SignatureSize)).Encode())
		require.NoError(t, err)

		cfg, processCtx, closeDB := testrig.CreateConfig(t, dbType)
		defer closeDB()
		cm := sqlutil.NewConnectionManager(processCtx, cfg.Global.DatabaseOptions)
		caches := caching.NewRistrettoCache(128*1024*1024, time.Hour, caching.DisableMetrics)
		natsInstance := jetstream.NATSInstance{}
		rsAPI := roomserver.NewInternalAPI(processCtx, cfg, cm, &natsInstance, caches, caching.DisableMetrics)
		public, ok := test.PrivateKeyA.Public().(ed25519.PublicKey)
		require.True(t, ok)
		keyRing := &gomatrixserverlib.KeyRing{KeyDatabase: remoteKeys{public: public}}
		requests := &atomic.Int32{}
		rsAPI.SetFederationAPI(countingFederationAPI{requests: requests}, keyRing)
		require.NoError(t, api.SendEvents(ctx, rsAPI, api.KindNew, room.Events()[:known], "test", "test", "test", nil, false))
		internalAPI, ok := rsAPI.(*rsinternal.RoomserverInternalAPI)
		require.True(t, ok)

		results, err := internalAPI.PerformAdminImportEvents(ctx, room.ID, []json.RawMessage{
			badParent, child.JSON(), grandchild.JSON(),
		}, remoteServer)
		require.NoError(t, err)
		require.Len(t, results, 3)
		require.Contains(t, results[0].Outcome, "signature check failed")
		require.Contains(t, results[1].Outcome, "depends on event "+parent.EventID())
		require.Contains(t, results[2].Outcome, "depends on event "+child.EventID())
		require.Zero(t, requests.Load())

		// A good copy lets the whole chain in, and afterwards a bad copy of a
		// stored event blocks nothing.
		results, err = internalAPI.PerformAdminImportEvents(ctx, room.ID, []json.RawMessage{
			badParent, parent.JSON(), child.JSON(),
		}, remoteServer)
		require.NoError(t, err)
		require.Equal(t, "accepted", results[1].Outcome)
		require.Equal(t, "accepted", results[2].Outcome)

		results, err = internalAPI.PerformAdminImportEvents(ctx, room.ID, []json.RawMessage{
			badParent, grandchild.JSON(),
		}, remoteServer)
		require.NoError(t, err)
		require.Equal(t, "accepted", results[1].Outcome)
		require.Zero(t, requests.Load())
	})
}
