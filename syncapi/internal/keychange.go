// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package internal

import (
	"context"
	"errors"
	"fmt"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"

	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	"codefloe.com/pat-s/zendrite/userapi/api"
	keytypes "codefloe.com/pat-s/zendrite/userapi/types"
)

// ErrKeyChangeQueryIncomplete marks a failed query for users' changed device
// keys. Callers must retain the old device-list position and may still use
// membership-derived results collected before the query.
var ErrKeyChangeQueryIncomplete = errors.New("key-change query incomplete")

// DeviceOTKCounts adds one-time key counts to the /sync response.
func DeviceOTKCounts(ctx context.Context, keyAPI api.SyncKeyAPI, userID, deviceID string, res *types.Response) error {
	var queryRes api.QueryOneTimeKeysResponse
	if err := keyAPI.QueryOneTimeKeys(ctx, &api.QueryOneTimeKeysRequest{
		UserID:   userID,
		DeviceID: deviceID,
	}, &queryRes); err != nil {
		return fmt.Errorf("keyAPI.QueryOneTimeKeys: %w", err)
	}
	if queryRes.Error != nil {
		return queryRes.Error
	}
	res.DeviceListsOTKCount = queryRes.Count.KeyCount
	res.DeviceListsUnusedFallbackAlgorithms = queryRes.UnusedFallbackAlgorithms
	return nil
}

// DeviceListCatchup fills in the given response for the given user ID to bring it up-to-date with device lists. The response MUST
// be already filled in with join/leave information. It returns the key-change
// position and whether room tracking found changes or device_lists.changed grew.
// Room-tracking errors propagate. A key-change query failure returns `from` with
// the error, so the caller does not advance past key changes it never read; the
// membership results already added to res are kept, and a retry of the window
// can only repeat them. A filterSharedUsers failure likewise returns `from`
// with the error.
func DeviceListCatchup(
	ctx context.Context, db storage.SharedUsers, userAPI api.SyncKeyAPI, rsAPI roomserverAPI.SyncRoomserverAPI,
	userID string, res *types.Response, from, to types.StreamPosition,
) (newPos types.StreamPosition, hasNew bool, err error) {
	// Track users who we didn't track before but now do by virtue of sharing a room with them, or not.
	newlyJoinedRooms := joinedRooms(res, userID)
	newlyLeftRooms := leftRooms(res)
	if len(newlyJoinedRooms) > 0 || len(newlyLeftRooms) > 0 {
		changed, left, err := TrackChangedUsers(ctx, rsAPI, userID, newlyJoinedRooms, newlyLeftRooms)
		if err != nil {
			return to, false, err
		}
		res.DeviceLists.Changed = changed
		res.DeviceLists.Left = left
		hasNew = len(changed) > 0 || len(left) > 0
		util.GetLogger(ctx).WithFields(logrus.Fields{
			"user_id":             userID,
			"from":                from,
			"to":                  to,
			"newly_joined_count":  len(newlyJoinedRooms),
			"newly_left_count":    len(newlyLeftRooms),
			"tracked_users_count": len(changed),
			"left_users_count":    len(left),
			"changed_users":       logSample(changed),
			"left_users":          logSample(left),
		}).Debug("Device lists changed by newly joined or left rooms")
	}

	// now also track users who we already share rooms with but who have updated their devices between the two tokens
	offset := keytypes.OffsetOldest
	toOffset := keytypes.OffsetNewest
	if to > 0 && to > from {
		toOffset = int64(to)
	}
	if from > 0 {
		offset = int64(from)
	}
	var queryRes api.QueryKeyChangesResponse
	if err := userAPI.QueryKeyChanges(ctx, &api.QueryKeyChangesRequest{
		Offset:   offset,
		ToOffset: toOffset,
	}, &queryRes); err != nil {
		return from, hasNew, fmt.Errorf("%w: userAPI.QueryKeyChanges: %w", ErrKeyChangeQueryIncomplete, err)
	}
	if queryRes.Error != nil {
		return from, hasNew, fmt.Errorf("%w: QueryKeyChanges: %w", ErrKeyChangeQueryIncomplete, queryRes.Error)
	}

	util.GetLogger(ctx).WithFields(logrus.Fields{
		"user_id":          userID,
		"from":             offset,
		"to":               toOffset,
		"response_offset":  queryRes.Offset,
		"key_change_count": len(queryRes.UserIDs),
	}).Debug("Raw key changes read for device list catch-up")

	// Work out which user IDs we care about — that includes those in the original request,
	// the response from QueryKeyChanges (which includes ALL users who have changed keys)
	// as well as every user who has a join or leave event in the current sync response. We
	// will request information about which rooms these users are joined to, so that we can
	// see if we still share any rooms with them.
	joinUserIDs, leaveUserIDs := membershipEvents(res)
	queryRes.UserIDs = append(queryRes.UserIDs, joinUserIDs...)
	queryRes.UserIDs = append(queryRes.UserIDs, leaveUserIDs...)
	queryRes.UserIDs = util.UniqueStrings(queryRes.UserIDs)
	// Leave users must stay at zero even if the same user also appears in a
	// join event in this response.
	leaveSet := make(map[string]struct{}, len(leaveUserIDs))
	for _, leaveUserID := range leaveUserIDs {
		leaveSet[leaveUserID] = struct{}{}
	}
	failOpenUserIDs := make([]string, 0, len(queryRes.UserIDs))
	for _, changedUserID := range queryRes.UserIDs {
		if _, left := leaveSet[changedUserID]; !left {
			failOpenUserIDs = append(failOpenUserIDs, changedUserID)
		}
	}
	sharedUsersMap, err := filterSharedUsers(ctx, db, rsAPI, userID, queryRes.UserIDs, failOpenUserIDs)
	if err != nil {
		return from, false, err
	}
	userSet := make(map[string]bool)
	for _, userID := range res.DeviceLists.Changed {
		userSet[userID] = true
	}
	for userID, count := range sharedUsersMap {
		if !userSet[userID] && count > 0 {
			res.DeviceLists.Changed = append(res.DeviceLists.Changed, userID)
			hasNew = true
			userSet[userID] = true
		}
	}
	// Finally, add in users who have joined or left.
	// TODO: This is sub-optimal because we will add users to `changed` even if we already shared a room with them.
	for _, userID := range joinUserIDs {
		if !userSet[userID] && sharedUsersMap[userID] > 0 {
			res.DeviceLists.Changed = append(res.DeviceLists.Changed, userID)
			hasNew = true
			userSet[userID] = true
		}
	}
	for _, userID := range leaveUserIDs {
		if sharedUsersMap[userID] == 0 {
			// we no longer share a room with this user when they left, so add to left list.
			res.DeviceLists.Left = append(res.DeviceLists.Left, userID)
		}
	}

	util.GetLogger(ctx).WithFields(logrus.Fields{
		"user_id":         userID,
		"from":            offset,
		"to":              toOffset,
		"response_offset": queryRes.Offset,
		"changed_count":   len(res.DeviceLists.Changed),
		"left_count":      len(res.DeviceLists.Left),
		"changed_users":   logSample(res.DeviceLists.Changed),
		"left_users":      logSample(res.DeviceLists.Left),
	}).Trace("QueryKeyChanges request result")

	return types.StreamPosition(queryRes.Offset), hasNew, nil
}

// TrackChangedUsers calculates the values of device_lists.changed|left in the /sync response.
func TrackChangedUsers(
	ctx context.Context, rsAPI roomserverAPI.SyncRoomserverAPI, userID string, newlyJoinedRooms, newlyLeftRooms []string,
) (changed, left []string, err error) {
	// process leaves first, then joins afterwards so if we join/leave/join/leave we err on the side of including users.

	// Leave algorithm:
	// - Get set of users and number of times they appear in rooms prior to leave. - QuerySharedUsersRequest with 'IncludeRoomID'.
	// - Get users in newly left room. - QueryCurrentState
	// - Loop set of users and decrement by 1 for each user in newly left room.
	// - If count=0 then they share no more rooms so inform BOTH parties of this via 'left'=[...] in /sync.
	var queryRes roomserverAPI.QuerySharedUsersResponse
	var stateRes roomserverAPI.QueryBulkStateContentResponse
	if len(newlyLeftRooms) > 0 {
		err = rsAPI.QuerySharedUsers(ctx, &roomserverAPI.QuerySharedUsersRequest{
			UserID:         userID,
			IncludeRoomIDs: newlyLeftRooms,
		}, &queryRes)
		if err != nil {
			return nil, nil, err
		}

		err = rsAPI.QueryBulkStateContent(ctx, &roomserverAPI.QueryBulkStateContentRequest{
			RoomIDs: newlyLeftRooms,
			StateTuples: []gomatrixserverlib.StateKeyTuple{
				{
					EventType: spec.MRoomMember,
					StateKey:  "*",
				},
			},
			AllowWildcards: true,
		}, &stateRes)
		if err != nil {
			return nil, nil, err
		}
		for roomID, state := range stateRes.Rooms {
			validRoomID, roomErr := spec.NewRoomID(roomID)
			if roomErr != nil {
				continue
			}
			for tuple, membership := range state {
				if membership != spec.Join {
					continue
				}
				user, queryErr := rsAPI.QueryUserIDForSender(ctx, *validRoomID, spec.SenderID(tuple.StateKey))
				if queryErr != nil || user == nil {
					continue
				}
				queryRes.UserIDsToCount[user.String()]--
			}
		}

		for userID, count := range queryRes.UserIDsToCount {
			if count <= 0 {
				left = append(left, userID) // left is returned
			}
		}
	}

	// Join algorithm:
	// - Get the set of all joined users prior to joining room - QuerySharedUsersRequest with 'ExcludeRoomID'.
	// - Get users in newly joined room - QueryCurrentState
	// - Loop set of users in newly joined room, do they appear in the set of users prior to joining?
	// - If yes: then they already shared a room in common, do nothing.
	// - If no: then they are a brand new user so inform BOTH parties of this via 'changed=[...]'
	err = rsAPI.QuerySharedUsers(ctx, &roomserverAPI.QuerySharedUsersRequest{
		UserID:         userID,
		ExcludeRoomIDs: newlyJoinedRooms,
	}, &queryRes)
	if err != nil {
		return nil, left, err
	}
	err = rsAPI.QueryBulkStateContent(ctx, &roomserverAPI.QueryBulkStateContentRequest{
		RoomIDs: newlyJoinedRooms,
		StateTuples: []gomatrixserverlib.StateKeyTuple{
			{
				EventType: spec.MRoomMember,
				StateKey:  "*",
			},
		},
		AllowWildcards: true,
	}, &stateRes)
	if err != nil {
		return nil, left, err
	}
	for roomID, state := range stateRes.Rooms {
		validRoomID, err := spec.NewRoomID(roomID)
		if err != nil {
			continue
		}
		for tuple, membership := range state {
			if membership != spec.Join {
				continue
			}
			// new user who we weren't previously sharing rooms with
			if _, ok := queryRes.UserIDsToCount[tuple.StateKey]; !ok {
				user, err := rsAPI.QueryUserIDForSender(ctx, *validRoomID, spec.SenderID(tuple.StateKey))
				if err != nil || user == nil {
					continue
				}
				changed = append(changed, user.String()) // changed is returned
			}
		}
	}
	return changed, left, nil
}

// filterSharedUsers returns shared-room counts for usersWithChangedKeys,
// retaining zero-count entries and treating the requesting user as shared with
// itself. Every zero-count user is checked against the roomserver. If that
// query fails, users in failOpenUserIDs are counted as shared (one); for any
// other user the answer is unknown, so the call returns an error instead of
// reporting a false leave. Database lookup failures fall through to the same
// roomserver check.
func filterSharedUsers(
	ctx context.Context, db storage.SharedUsers, rsAPI roomserverAPI.SyncRoomserverAPI,
	userID string, usersWithChangedKeys, failOpenUserIDs []string,
) (map[string]int, error) {
	sharedUsersMap := make(map[string]int, len(usersWithChangedKeys))
	for _, changedUserID := range usersWithChangedKeys {
		sharedUsersMap[changedUserID] = 0
		if changedUserID == userID {
			// We forcibly put ourselves in this list because we should be notified about our own device updates
			// and if we are in 0 rooms then we don't technically share any room with ourselves so we wouldn't
			// be notified about key changes.
			sharedUsersMap[userID] = 1
		}
	}
	sharedUsers, err := db.SharedUsers(ctx, userID, usersWithChangedKeys)
	if err != nil {
		// A canceled request rolls back the sync snapshot, so the failure is
		// routine once the client has gone away.
		if ctx.Err() == nil {
			util.GetLogger(ctx).WithError(err).Errorf("db.SharedUsers failed: %s", err)
		}
	} else {
		for _, userID := range sharedUsers {
			sharedUsersMap[userID]++
		}
	}
	// The sync API's current_room_state table can lag behind the roomserver,
	// notably just after a partial-state resync has completed. A device list
	// update for a user who has just become visible would otherwise be
	// discarded and its key-change position advanced past. Ask the authoritative
	// roomserver about every user we believe we share no room with.
	var missing []string
	missingSet := make(map[string]struct{}, len(sharedUsersMap))
	for changedUserID, count := range sharedUsersMap {
		if count == 0 && changedUserID != userID {
			missing = append(missing, changedUserID)
			missingSet[changedUserID] = struct{}{}
		}
	}
	failOpenSet := make(map[string]struct{}, len(failOpenUserIDs))
	for _, changedUserID := range failOpenUserIDs {
		failOpenSet[changedUserID] = struct{}{}
	}
	if len(missing) > 0 {
		// This live roomserver view may be ahead of the sync snapshot. Prefer a
		// harmless extra device-list notification over dropping a key change and
		// advancing the catch-up position past it.
		var sharedRes roomserverAPI.QuerySharedUsersResponse
		if err := rsAPI.QuerySharedUsers(ctx, &roomserverAPI.QuerySharedUsersRequest{
			UserID:       userID,
			OtherUserIDs: missing,
		}, &sharedRes); err != nil {
			util.GetLogger(ctx).WithError(err).Warn("QuerySharedUsers fallback failed")
			// Keep key changes by failing open for users who have not just left;
			// an extra notification is safer than advancing past a change. For
			// a user who left in this response the count decides whether they
			// go into device_lists.left, so an unknown count must not become
			// zero: report the error and let the caller retry.
			for _, changedUserID := range missing {
				if _, shouldFailOpen := failOpenSet[changedUserID]; shouldFailOpen {
					sharedUsersMap[changedUserID] = 1
					continue
				}
				return nil, fmt.Errorf("QuerySharedUsers for %s: %w", changedUserID, err)
			}
		} else {
			for changedUserID, count := range sharedRes.UserIDsToCount {
				if count > 0 {
					if _, requested := missingSet[changedUserID]; !requested {
						continue
					}
					sharedUsersMap[changedUserID] = count
				}
			}
		}
	}
	return sharedUsersMap, nil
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

func leftRooms(res *types.Response) []string {
	roomIDs := make([]string, len(res.Rooms.Leave))
	i := 0
	for roomID := range res.Rooms.Leave {
		roomIDs[i] = roomID
		i++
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

// Returns the user IDs of anyone joining or leaving a room in this response. These users will be added to
// the 'changed' property because of https://matrix.org/docs/spec/client_server/r0.6.1#id84
// "For optimal performance, Alice should be added to changed in Bob's sync only when she adds a new device,
// or when Alice and Bob now share a room but didn't share any room previously. However, for the sake of simpler
// logic, a server may add Alice to changed when Alice and Bob share a new room, even if they previously already shared a room.".
func membershipEvents(res *types.Response) (joinUserIDs, leaveUserIDs []string) {
	for _, room := range res.Rooms.Join {
		for _, ev := range room.Timeline.Events {
			if ev.Type == spec.MRoomMember && ev.StateKey != nil {
				membership := gjson.GetBytes(ev.Content, "membership").Str
				switch membership {
				case spec.Join, spec.Invite:
					joinUserIDs = append(joinUserIDs, *ev.StateKey)
				case spec.Leave, spec.Ban:
					leaveUserIDs = append(leaveUserIDs, *ev.StateKey)
				}
			}
		}
	}
	return
}

// logSample bounds a list of user IDs for logging, as a large room would
// otherwise produce an oversized log entry.
func logSample(userIDs []string) []string {
	const maxLogged = 10
	return userIDs[:min(len(userIDs), maxLogged)]
}
