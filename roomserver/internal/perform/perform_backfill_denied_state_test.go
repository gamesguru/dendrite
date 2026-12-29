// Copyright 2026 Shane Jaroch
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package perform

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	federationAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
)

type stateIDsFedClient struct {
	federationAPI.RoomserverFederationAPI
	stateIDs []string
	err      error
	lookups  int
}

func (c *stateIDsFedClient) LookupStateIDs(
	context.Context, spec.ServerName, spec.ServerName, string, string,
) (gomatrixserverlib.StateIDResponse, error) {
	c.lookups++
	if c.err != nil {
		return nil, c.err
	}
	return &fclient.RespStateIDs{StateEventIDs: c.stateIDs}, nil
}

type mxidQuerier struct{ api.QuerySenderIDAPI }

func (mxidQuerier) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

// An event's stored snapshot can lack state without the event itself citing
// what is missing, here a topic that was stored with the state from before a
// join. The next event from the joined user is then denied by the state rolled
// forward from it, and must be checked against the remote's state before it is
// dropped.
func TestStateIDsBeforeEventAsksFederationWhenLocalStateDeniesEvent(t *testing.T) {
	verImpl := gomatrixserverlib.MustGetRoomVersion(gomatrixserverlib.RoomVersionV10)
	newEvent := func(format string, args ...any) gomatrixserverlib.PDU {
		ev, err := verImpl.NewEventFromTrustedJSON(fmt.Appendf(nil, format, args...), false)
		require.NoError(t, err)
		return ev
	}
	create := newEvent(`{"type":"m.room.create","room_id":"!r:test","sender":"@a:test","state_key":"",` +
		`"content":{"creator":"@a:test","room_version":"10"},"origin_server_ts":1,"depth":1,"prev_events":[],"auth_events":[]}`)
	aliceJoin := newEvent(`{"type":"m.room.member","room_id":"!r:test","sender":"@a:test","state_key":"@a:test",`+
		`"content":{"membership":"join"},"origin_server_ts":2,"depth":2,"prev_events":[%q],"auth_events":[%q]}`, create.EventID(), create.EventID())
	bobJoin := newEvent(`{"type":"m.room.member","room_id":"!r:test","sender":"@b:test","state_key":"@b:test",`+
		`"content":{"membership":"join"},"origin_server_ts":3,"depth":3,"prev_events":[%q],"auth_events":[%q]}`, aliceJoin.EventID(), create.EventID())
	topic := newEvent(`{"type":"m.room.topic","room_id":"!r:test","sender":"@a:test","state_key":"",`+
		`"content":{"topic":"x"},"origin_server_ts":4,"depth":4,"prev_events":[%q],"auth_events":[%q,%q]}`,
		bobJoin.EventID(), create.EventID(), aliceJoin.EventID())
	message := func(ts int, prev gomatrixserverlib.PDU) gomatrixserverlib.PDU {
		return newEvent(`{"type":"m.room.message","room_id":"!r:test","sender":"@b:test","content":{},`+
			`"origin_server_ts":%d,"depth":%d,"prev_events":[%q],"auth_events":[%q,%q]}`,
			ts, ts, prev.EventID(), create.EventID(), bobJoin.EventID())
	}
	first := message(5, topic)
	second := message(6, first)

	setup := func(remoteState ...string) (*backfillRequester, *stateIDsFedClient) {
		db := newStoredEventsDB(create, aliceJoin, bobJoin, topic)
		db.beforeState = map[string]types.StateSnapshotNID{topic.EventID(): 7}
		db.snapshots = map[types.StateSnapshotNID][]types.EventNID{7: {1, 2}} // lacks bobJoin
		fed := &stateIDsFedClient{stateIDs: remoteState}
		return &backfillRequester{
			fsAPI: fed, servers: []spec.ServerName{"remote.test"}, db: db, querier: mxidQuerier{},
			roomVersion:             gomatrixserverlib.RoomVersionV10,
			eventIDToBeforeStateIDs: map[string][]string{},
			eventIDMap:              map[string]gomatrixserverlib.PDU{},
		}, fed
	}
	verify := func(b *backfillRequester, ev gomatrixserverlib.PDU) error {
		return gomatrixserverlib.VerifyAuthRulesAtState(context.Background(), b, ev, true,
			func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
				return b.querier.QueryUserIDForSender(context.Background(), roomID, senderID)
			})
	}

	t.Run("remote state allows the event and its descendants", func(t *testing.T) {
		b, fed := setup(create.EventID(), aliceJoin.EventID(), bobJoin.EventID(), topic.EventID())
		require.NoError(t, verify(b, first))
		require.NoError(t, verify(b, second))
		require.Equal(t, 1, fed.lookups, "descendants must roll forward from the first answer")
	})
	t.Run("event denied by the remote state too stays denied", func(t *testing.T) {
		b, fed := setup(create.EventID(), aliceJoin.EventID(), topic.EventID())
		require.Error(t, verify(b, first))
		require.Error(t, verify(b, first))
		require.Equal(t, 1, fed.lookups, "the same event must not be asked for again")
	})
	t.Run("number of requests is bounded", func(t *testing.T) {
		b, fed := setup(create.EventID(), aliceJoin.EventID(), topic.EventID())
		for i := range maxDeniedStateLookups + 5 {
			require.Error(t, verify(b, message(10+i, topic)))
		}
		require.Equal(t, maxDeniedStateLookups, fed.lookups)
	})
	t.Run("empty remote state does not replace the local fallback", func(t *testing.T) {
		b, fed := setup()
		want, err := b.stateIDsBeforeEvent(context.Background(), first, 0)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{create.EventID(), aliceJoin.EventID(), topic.EventID()}, want)
		got, err := b.StateIDsBeforeEvent(context.Background(), first)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, want, b.eventIDToBeforeStateIDs[first.EventID()],
			"the local fallback must remain cached")
		got, err = b.StateIDsBeforeEvent(context.Background(), first)
		require.NoError(t, err)
		require.Equal(t, want, got, "cached empty federation state must not replace the local fallback")
		require.Equal(t, 1, fed.lookups)
	})
	t.Run("failed remote state keeps the local fallback cached", func(t *testing.T) {
		b, fed := setup()
		fed.err = errors.New("state ids unavailable")
		want, err := b.stateIDsBeforeEvent(context.Background(), first, 0)
		require.NoError(t, err)
		got, err := b.StateIDsBeforeEvent(context.Background(), first)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, want, b.eventIDToBeforeStateIDs[first.EventID()],
			"the local fallback must remain cached after a remote error")
		require.Equal(t, 1, fed.lookups)
	})
}
