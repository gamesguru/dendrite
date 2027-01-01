// Copyright 2024 New Vector Ltd.
// Copyright 2022 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package streams

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

type PresenceStreamProvider struct {
	DefaultStreamProvider
	// cache contains previously sent presence updates to avoid unneeded updates
	cache sync.Map
	// Overflow snapshots have no incremental cursor. Retain only user IDs
	// and recheck both current presence and room sharing on the next sync.
	locksMu      sync.Mutex
	pendingLocks map[[2]string]*presenceDeviceLock
	pending      sync.Map // [2]string{user, device} -> []string
	notifier     *notifier.Notifier
}

func (p *PresenceStreamProvider) Setup(
	ctx context.Context, snapshot storage.DatabaseTransaction,
) {
	p.DefaultStreamProvider.Setup(ctx, snapshot)

	p.latestMutex.Lock()
	defer p.latestMutex.Unlock()

	id, err := snapshot.MaxStreamPositionForPresence(ctx)
	if err != nil {
		panic(err)
	}
	p.latest = id
}

// HasPending reports whether this device still has presence snapshots that
// did not fit in an earlier response and are waiting to be sent.
func (p *PresenceStreamProvider) HasPending(userID, deviceID string) bool {
	_, ok := p.pending.Load([2]string{userID, deviceID})
	return ok
}

type presenceDeviceLock struct {
	semaphore chan struct{}
	users     int
}

// Serialize each device independently and discard idle locks.
//
//nolint:contextcheck // The request context controls cancellation when it is available.
func (p *PresenceStreamProvider) lockDevice(ctx context.Context, req *types.SyncRequest) (func(), bool) {
	if req.Context != nil {
		ctx = req.Context
	}
	key := [2]string{req.Device.UserID, req.Device.ID}
	p.locksMu.Lock()
	if p.pendingLocks == nil {
		p.pendingLocks = make(map[[2]string]*presenceDeviceLock)
	}
	lock := p.pendingLocks[key]
	if lock == nil {
		lock = &presenceDeviceLock{semaphore: make(chan struct{}, 1)}
		p.pendingLocks[key] = lock
	}
	lock.users++
	p.locksMu.Unlock()
	release := func() {
		p.locksMu.Lock()
		lock.users--
		if lock.users == 0 {
			delete(p.pendingLocks, key)
		}
		p.locksMu.Unlock()
	}
	select {
	case lock.semaphore <- struct{}{}:
		return func() { <-lock.semaphore; release() }, true
	case <-ctx.Done():
		release()
		return nil, false
	}
}

func (p *PresenceStreamProvider) CompleteSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
) types.StreamPosition {
	unlock, ok := p.lockDevice(ctx, req)
	if !ok {
		return 0
	}
	defer unlock()
	to := p.LatestPosition(ctx)
	const activeWindow = 5 * time.Minute
	since := spec.AsTimestamp(time.Now().Add(-activeWindow))
	partialServers := p.notifier.PartialStateServersForUser(ctx, req.Device.UserID)
	presences, err := snapshot.ActivePresenceForUser(ctx, since, req.Device.UserID, partialServers)
	if err != nil {
		req.Log.WithError(err).Error("loading active presence failed")
		return 0
	}
	return p.sendPresence(ctx, snapshot, req, presences, 0, to, true, partialServers)
}

func (p *PresenceStreamProvider) IncrementalSync(
	ctx context.Context,
	snapshot storage.DatabaseTransaction,
	req *types.SyncRequest,
	from, to types.StreamPosition,
) types.StreamPosition {
	unlock, ok := p.lockDevice(ctx, req)
	if !ok {
		return from
	}
	defer unlock()
	// We pull out a larger number than the filter asks for, since we're filtering out events later
	const pageSize = 1000
	presences, err := snapshot.PresenceAfter(ctx, from, synctypes.EventFilter{Limit: pageSize})
	if err != nil {
		req.Log.WithError(err).Error("p.DB.PresenceAfter failed")
		return from
	}

	// Even a page containing only unrelated users must not advance past
	// the last row read. More changes may be waiting on the next page.
	if len(presences) == pageSize {
		lastRead := from
		for _, presence := range presences {
			lastRead = max(lastRead, presence.StreamPos)
		}
		to = min(to, lastRead)
	}

	return p.sendPresence(ctx, snapshot, req, presences, from, to, false, nil)
}

func (p *PresenceStreamProvider) sendPresence(ctx context.Context, snapshot storage.DatabaseTransaction, req *types.SyncRequest, presences map[string]*types.PresenceInternal, from, to types.StreamPosition, complete bool, partialServers []string) types.StreamPosition {
	device := [2]string{req.Device.UserID, req.Device.ID}
	getPresenceForUsers, snapshotShared, err := p.getNeededUsersFromRequest(ctx, snapshot, req, presences)
	if err != nil {
		req.Log.WithError(err).Error("getNeededUsersFromRequest failed")
		return from
	}
	deferred := make(map[string]bool)
	if complete {
		// The complete-sync query checked room sharing in this same snapshot,
		// which the notifier may lag behind.
		for userID := range presences {
			snapshotShared[userID] = struct{}{}
		}
	} else {
		var pendingIDs []string
		if ids, ok := p.pending.Load(device); ok {
			pendingIDs, _ = ids.([]string)
		}
		for _, id := range pendingIDs {
			deferred[id] = true
			if _, exists := presences[id]; !exists {
				getPresenceForUsers = append(getPresenceForUsers, id)
			}
		}
	}

	// Got no presence between range and no presence to get from the database
	if len(getPresenceForUsers) == 0 && len(presences) == 0 {
		p.pending.Delete(device)
		return to
	}

	if len(getPresenceForUsers) > 0 {
		dbPresences, err := snapshot.GetPresences(ctx, getPresenceForUsers)
		if err != nil {
			req.Log.WithError(err).Error("unable to query presence for user")
			_ = snapshot.Rollback()
			return from
		}
		for _, presence := range dbPresences {
			presences[presence.UserID] = presence
		}
	}
	presenceUsers := make([]string, 0, len(presences))
	ordered := make([]*types.PresenceInternal, 0, len(presences))
	for _, presence := range presences {
		if presence == nil {
			continue
		}
		ordered = append(ordered, presence)
		if presence.UserID != req.Device.UserID {
			presenceUsers = append(presenceUsers, presence.UserID)
		}
	}
	// Apply the client limit in stream order so a later update cannot
	// advance the token past a clear that has yet to be sent. Membership
	// snapshots have no stream position; keep them after real updates so a
	// room join cannot fill the limit before a pending clear is delivered.
	slices.SortFunc(ordered, func(a, b *types.PresenceInternal) int {
		switch {
		case a.StreamPos == 0 && b.StreamPos == 0:
			return cmp.Compare(a.UserID, b.UserID)
		case a.StreamPos == 0:
			return 1
		case b.StreamPos == 0:
			return -1
		default:
			return cmp.Compare(a.StreamPos, b.StreamPos)
		}
	})
	sharedUsers := p.notifier.SharedUsersForCandidates(req.Device.UserID, presenceUsers)
	var partialStateSharedUsers map[string]struct{}
	if complete {
		partialStateSharedUsers = make(map[string]struct{})
		for _, userID := range presenceUsers {
			_, domain, err := gomatrixserverlib.SplitID('@', userID)
			if err == nil && slices.Contains(partialServers, string(domain)) {
				partialStateSharedUsers[userID] = struct{}{}
			}
		}
	} else {
		partialStateSharedUsers = p.notifier.PartialStateSharedUsersForCandidates(ctx, req.Device.UserID, presenceUsers)
	}

	var pending []string
	lastPos := from
	for _, presence := range ordered {
		// Ignore users we don't share a room with
		if req.Device.UserID != presence.UserID {
			_, snapshotJoined := snapshotShared[presence.UserID]
			if _, shared := sharedUsers[presence.UserID]; !shared && !snapshotJoined {
				if _, partialStateShared := partialStateSharedUsers[presence.UserID]; !partialStateShared {
					continue
				}
			}
		}
		cacheKey := req.Device.UserID + req.Device.ID + presence.UserID
		pres, ok := p.cache.Load(cacheKey)
		if ok {
			// skip already sent presence
			prevPresence, presOk := pres.(*types.PresenceInternal)
			if !presOk {
				continue
			}
			currentlyActive := prevPresence.CurrentlyActive()
			// A complete sync starts the client over, so it gets every presence again.
			skip := from > 0 && prevPresence.StreamPos <= from && prevPresence.Equals(presence) && currentlyActive && req.Device.UserID != presence.UserID
			_, membershipChange := req.MembershipChanges[presence.UserID]
			if skip && !membershipChange && !deferred[presence.UserID] {
				req.Log.Tracef("Skipping presence, no change (%s)", presence.UserID)
				continue
			}
		}

		if limit := req.Filter.Presence.Limit; limit > 0 && len(req.Response.Presence.Events) >= limit {
			if presence.StreamPos == 0 {
				pending = append(pending, presence.UserID)
			} else if complete {
				// Leave unsent stream rows after the token, even across restarts.
				to = min(to, presence.StreamPos-1)
			}
			continue
		}
		if _, known := types.PresenceFromString(presence.ClientFields.Presence); known {
			presence.ClientFields.LastActiveAgo = presence.LastActiveAgo()
			if presence.ClientFields.Presence == "online" {
				currentlyActive := presence.CurrentlyActive()
				presence.ClientFields.CurrentlyActive = &currentlyActive
			}
		} else {
			presence.ClientFields.Presence = "offline"
		}

		content, err := json.Marshal(presence.ClientFields)
		if err != nil {
			return from
		}

		req.Response.Presence.Events = append(req.Response.Presence.Events, synctypes.ClientEvent{
			Content: content,
			Sender:  presence.UserID,
			Type:    spec.MPresence,
		})
		if presence.StreamPos > lastPos {
			lastPos = presence.StreamPos
		}
		p.cache.Store(cacheKey, presence)
	}

	if len(pending) > 0 {
		p.pending.Store(device, pending)
		if p.notifier != nil {
			p.notifier.OnPendingPresence(device[0], device[1])
		}
	} else {
		p.pending.Delete(device)
	}
	// Complete sync can advance through inactive rows up to the first overflow.
	if complete || lastPos == from {
		return to
	}

	return lastPos
}

func (p *PresenceStreamProvider) getNeededUsersFromRequest(ctx context.Context, snapshot storage.DatabaseTransaction, req *types.SyncRequest, presences map[string]*types.PresenceInternal) ([]string, map[string]struct{}, error) {
	getPresenceForUsers := []string{}
	joinedUsers := make(map[string]struct{})
	// Add presence for users which newly joined a room
	for userID := range req.MembershipChanges {
		if _, ok := presences[userID]; ok {
			continue
		}
		getPresenceForUsers = append(getPresenceForUsers, userID)
	}

	// add newly joined rooms user presences
	newlyJoined := joinedRooms(req.Response, req.Device.UserID)
	if len(newlyJoined) == 0 {
		return getPresenceForUsers, joinedUsers, nil
	}

	roomUsers, err := snapshot.AllJoinedUsersInRoom(ctx, newlyJoined)
	if err != nil {
		return getPresenceForUsers, nil, fmt.Errorf("unable to load joined users: %w", err)
	}
	for _, roomID := range newlyJoined {
		users := roomUsers[roomID]
		// Room events and presence are read through separate snapshots. A room
		// may have been left after its join event was selected for this response.
		// Do not disclose the room's member presence unless the current snapshot
		// still shows the requester as joined.
		if !slices.Contains(users, req.Device.UserID) {
			continue
		}
		for i := range users {
			joinedUsers[users[i]] = struct{}{}
			// we already got a presence from this user
			if _, ok := presences[users[i]]; ok {
				continue
			}
			getPresenceForUsers = append(getPresenceForUsers, users[i])
		}
	}
	return getPresenceForUsers, joinedUsers, nil
}

func joinedRooms(res *types.Response, userID string) []string {
	var roomIDs []string
	for roomID, join := range res.Rooms.Join {
		// we would expect to see our join event somewhere if we newly joined the room.
		// Normal events get put in the join section so it's not enough to know the room ID is present in 'join'.
		newlyJoined := membershipEventPresent(join.State.Events, userID)
		if newlyJoined {
			roomIDs = append(roomIDs, roomID)
			continue
		}
		newlyJoined = membershipEventPresent(join.Timeline.Events, userID)
		if newlyJoined {
			roomIDs = append(roomIDs, roomID)
		}
	}
	return roomIDs
}

func membershipEventPresent(events []synctypes.ClientEvent, userID string) bool {
	for _, ev := range events {
		// it's enough to know that we have our member event here, don't need to check membership content
		// as it's implied by being in the respective section of the sync response.
		if ev.Type == spec.MRoomMember && ev.StateKey != nil && *ev.StateKey == userID {
			// ignore e.g. join -> join changes
			if gjson.GetBytes(ev.Unsigned, "prev_content.membership").Str == gjson.GetBytes(ev.Content, "membership").Str {
				continue
			}
			return true
		}
	}
	return false
}
