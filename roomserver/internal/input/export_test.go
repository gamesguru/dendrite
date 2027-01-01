// Copyright 2026 The Zendrite Authors
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package input

import (
	"context"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/roomserver/types"
)

// ExpireMissingStateCooldowns ends every room's missing-state cooldown, as if
// its duration had passed.
func (r *Inputer) ExpireMissingStateCooldowns() {
	r.missingStateCooldown.Clear()
}

// SetSyncInputReplyOverdue changes how long synchronous input waits before it
// reports unanswered inputs, returning a function that restores it.
func SetSyncInputReplyOverdue(d time.Duration) func() {
	old := syncInputReplyOverdue
	syncInputReplyOverdue = d
	return func() { syncInputReplyOverdue = old }
}

// LookupEventLocalFirstForTest invokes the missing-event lookup with its local-first path enabled.
func LookupEventLocalFirstForTest(
	ctx context.Context, inputer *Inputer, roomInfo *types.RoomInfo, eventID string, servers []spec.ServerName,
) (gomatrixserverlib.PDU, error) {
	lookup := missingStateReq{
		log:              logrus.NewEntry(logrus.New()),
		virtualHost:      inputer.ServerName,
		inputer:          inputer,
		db:               inputer.DB,
		roomInfo:         roomInfo,
		federation:       inputer.FSAPI,
		keys:             inputer.KeyRing,
		servers:          servers,
		hadEvents:        make(map[string]bool),
		haveEvents:       make(map[string]gomatrixserverlib.PDU),
		unfindableEvents: make(map[string]error),
	}
	return lookup.lookupEvent(ctx, roomInfo.RoomVersion, "", eventID, true)
}

// LookupStateAfterEventLocallyForTest returns the state after eventID, and the
// auth events gathered for it, as the missing-state path loads them.
func LookupStateAfterEventLocallyForTest(
	ctx context.Context, inputer *Inputer, roomInfo *types.RoomInfo, eventID string,
) (stateEvents, authEvents []gomatrixserverlib.PDU, ok bool) {
	lookup := missingStateReq{
		log:        logrus.NewEntry(logrus.New()),
		inputer:    inputer,
		db:         inputer.DB,
		roomInfo:   roomInfo,
		hadEvents:  make(map[string]bool),
		haveEvents: make(map[string]gomatrixserverlib.PDU),
	}
	res := lookup.lookupStateAfterEventLocally(ctx, eventID)
	if res == nil {
		return nil, nil, false
	}
	return res.StateEvents, res.AuthEvents, true
}

// LookupStateWithCachedAuthForTest exposes which events the lookup knows are stored.
func LookupStateWithCachedAuthForTest(
	ctx context.Context, inputer *Inputer, roomInfo *types.RoomInfo, eventID string, cached gomatrixserverlib.PDU,
) (bool, bool) {
	lookup := missingStateReq{
		log: logrus.NewEntry(logrus.New()), inputer: inputer, db: inputer.DB, roomInfo: roomInfo,
		hadEvents: make(map[string]bool), haveEvents: map[string]gomatrixserverlib.PDU{cached.EventID(): cached},
	}
	res := lookup.lookupStateAfterEventLocally(ctx, eventID)
	return res != nil, lookup.hadEvents[cached.EventID()]
}
