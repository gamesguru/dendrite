// Copyright 2026 New Vector Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/internal/reconciliation"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/test"
)

var rejectedEvent *types.HeaderedEvent

type reconcileRoomserver struct {
	roomserverAPI.FederationRoomserverAPI
}

func (reconcileRoomserver) QueryServerBannedFromRoom(
	context.Context, *roomserverAPI.QueryServerBannedFromRoomRequest, *roomserverAPI.QueryServerBannedFromRoomResponse,
) error {
	return nil
}

// stallingFederation serves one event and then never answers.
type stallingFederation struct {
	fclient.FederationClient
	eventID string
	pdu     json.RawMessage
	asked   *[]string
}

func (f stallingFederation) GetEvent(
	ctx context.Context, _, _ spec.ServerName, eventID string,
) (gomatrixserverlib.Transaction, error) {
	*f.asked = append(*f.asked, eventID)
	if eventID == f.eventID {
		return gomatrixserverlib.Transaction{PDUs: []json.RawMessage{f.pdu}}, nil
	}
	<-ctx.Done()
	return gomatrixserverlib.Transaction{}, ctx.Err()
}

func TestReconcileFetchKeepsEventsWhenOutOfTime(t *testing.T) {
	room := test.NewRoom(t, test.NewUser(t))
	event := room.Events()[0]
	var asked []string
	r := &MSC4521Reconciler{
		rsAPI:      reconcileRoomserver{},
		federation: stallingFederation{eventID: event.EventID(), pdu: event.JSON(), asked: &asked},
		unusable:   map[string]time.Time{},
	}
	ctx, cancel := context.WithTimeout(context.Background(), reconcileImportReserve+500*time.Millisecond)
	defer cancel()

	events, failures, err := r.fetchEvents(ctx, room.ID, "remote", room.Version,
		[]string{event.EventID(), "$slow", "$unasked"})
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Zero(t, failures)
	require.NoError(t, ctx.Err(), "time must be left to import")
	require.Equal(t, []string{event.EventID(), "$slow"}, asked)
	require.False(t, r.isUnusable(room.ID, "remote", "$slow"))

	cancel()
	_, _, err = r.fetchEvents(ctx, room.ID, "remote", room.Version, []string{"$slow"})
	require.ErrorIs(t, err, context.Canceled)
}

// QueryEventsByID treats every requested event as stored but rejected.
func (reconcileRoomserver) QueryEventsByID(
	_ context.Context, req *roomserverAPI.QueryEventsByIDRequest, res *roomserverAPI.QueryEventsByIDResponse,
) error {
	if !req.ExcludeRejected {
		event := rejectedEvent
		res.Events = append(res.Events, event)
	}
	return nil
}

func TestReconcileWantsLocallyRejectedEvents(t *testing.T) {
	rejectedEvent = test.NewRoom(t, test.NewUser(t)).Events()[0]
	r := &MSC4521Reconciler{rsAPI: reconcileRoomserver{}, unusable: map[string]time.Time{}}

	wanted, truncated, err := r.wantedEvents(context.Background(), rejectedEvent.RoomID().String(), "remote",
		[]string{rejectedEvent.EventID()})
	require.NoError(t, err)
	require.False(t, truncated)
	require.Equal(t, []string{rejectedEvent.EventID()}, wanted)
}

// diffFederation answers room_diff from a fixed event set.
type diffFederation struct {
	fclient.FederationClient
	eventIDs []string
}

func (f diffFederation) DoRequestAndParseResponse(_ context.Context, req *http.Request, result any) error {
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return err
	}
	var body struct {
		Requests      []reconcileBucket `json:"requests"`
		LocalSketches []string          `json:"local_sketches"`
		LocalDigest   string            `json:"local_digest"`
		LocalCount    uint64            `json:"local_known_event_count"`
	}
	if err = json.Unmarshal(raw, &body); err != nil {
		return err
	}
	requests := make([]reconciliation.BucketRequest, len(body.Requests))
	for i, bucket := range body.Requests {
		prefix, parseErr := strconv.ParseUint(bucket.Prefix, 10, 64)
		if parseErr != nil {
			return parseErr
		}
		requests[i] = reconciliation.BucketRequest{
			Depth: uint8(bucket.Depth), Prefix: prefix, Capacity: int(bucket.Capacity),
		}
	}
	diff, err := reconciliation.BucketDiff(f.eventIDs, "v4plus", requests,
		body.LocalSketches, body.LocalDigest, body.LocalCount)
	if err != nil {
		return err
	}
	out, ok := result.(*reconcileDiff)
	if !ok {
		return fmt.Errorf("unexpected result type %T", result)
	}
	out.SketchStatus, out.MissingEventIDs = diff.Status, diff.MissingEventIDs
	return nil
}

func TestReconcileDifferenceLargerThanOneRoundMakesProgress(t *testing.T) {
	// More than the 128 buckets of 32 which cover the whole hash space.
	remoteIDs := make([]string, 6000)
	for i := range remoteIDs {
		sum := sha256.Sum256([]byte(strconv.Itoa(i)))
		remoteIDs[i] = "$" + base64.RawURLEncoding.EncodeToString(sum[:])
	}
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	r := &MSC4521Reconciler{
		rsAPI:      reconcileRoomserver{},
		federation: diffFederation{eventIDs: remoteIDs},
		origin:     "local",
		identity:   fclient.SigningIdentity{ServerName: "local", KeyID: "ed25519:test", PrivateKey: key},
	}
	remote, err := reconciliation.Snapshot(remoteIDs, "v4plus")
	require.NoError(t, err)
	snapshot, err := reconciliation.Snapshot([]string{}, "v4plus")
	require.NoError(t, err)

	missing, err := r.difference(context.Background(), "!room:remote", "remote", []string{}, "v4plus", snapshot,
		&reconcileDigest{Digest: remote.Digest, KnownEventCount: remote.Count})
	require.NoError(t, err)
	require.NotEmpty(t, missing)
	for _, eventID := range missing {
		require.True(t, slices.Contains(remoteIDs, eventID))
	}
}

type pagedRoomsDB struct {
	storage.Database
	rooms []string
}

func (d pagedRoomsDB) GetRoomsWithJoinedHosts(_ context.Context, after string, limit int) ([]string, error) {
	var page []string
	for _, room := range d.rooms {
		if room > after && len(page) < limit {
			page = append(page, room)
		}
	}
	return page, nil
}

func TestReconcileSweepPageRotates(t *testing.T) {
	r := &MSC4521Reconciler{db: pagedRoomsDB{rooms: []string{"a", "b", "c", "d", "e"}}}
	cursor := ""
	for _, want := range [][]string{{"a", "b"}, {"c", "d"}, {"e", "a"}, {"b", "c"}} {
		page, next, err := r.sweepPage(context.Background(), cursor, 2)
		require.NoError(t, err)
		require.Equal(t, want, page)
		cursor = next
	}

	r.db = pagedRoomsDB{}
	page, next, err := r.sweepPage(context.Background(), cursor, 2)
	require.NoError(t, err)
	require.Empty(t, page)
	require.Empty(t, next)
}
