package input

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/sirupsen/logrus"

	fedapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/roomserver/state"
	"codefloe.com/pat-s/zendrite/roomserver/storage"
	"codefloe.com/pat-s/zendrite/roomserver/types"
)

type parsedRespState struct {
	AuthEvents  []gomatrixserverlib.PDU
	StateEvents []gomatrixserverlib.PDU
	// When OutliersStored is true, the state events have already been
	// stored in the database as outliers during a chunked fetch. The
	// StateEvents and AuthEvents slices will be empty to keep memory
	// bounded; only the StateEventIDs are populated.
	OutliersStored bool
	StateEventIDs  []string
}

// errNoValidMissingEvents indicates that a /get_missing_events response had
// events, but none could be decoded and verified. This is a bad remote
// response, rather than a state-resolution failure for the room, so it should
// not put the room on the missing-state cooldown.
var errNoValidMissingEvents = errors.New("/get_missing_events returned no valid events")

// errNoPrevEventsReturned says that a server answered /get_missing_events but
// the response held none of the event's prev_events, for instance because it
// was empty. The server is reachable, so the state before the event can still
// be had from /state_ids and /event. Any other events the response held are not
// used: without a prev_event of e they do not connect it to our history.
var errNoPrevEventsReturned = errors.New("/get_missing_events returned none of the prev_events")

// errStateDefinitivelyUnavailable marks a state lookup that cannot start
// working by retrying: the remote answered that the event does not exist, or
// the copy it returned cannot be verified. Other prev_event branches can still
// authorize the event. Transient failures do not carry this marker.
var errStateDefinitivelyUnavailable = errors.New("state before the event is definitively unavailable")

// isDefinitiveStateFetchError reports whether a /state_ids or event fetch
// failure means the branch can never be resolved, rather than a temporary
// failure worth retrying.
func isDefinitiveStateFetchError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errStateDefinitivelyUnavailable) {
		return true
	}
	var fedErr fedapi.FederationClientError
	if errors.As(err, &fedErr) {
		if fedErr.Blacklisted || fedErr.RetryAfter > 0 {
			return false
		}
		if fedErr.Code == http.StatusNotFound {
			return true
		}
	}
	var fedErrPtr *fedapi.FederationClientError
	if errors.As(err, &fedErrPtr) && fedErrPtr != nil {
		if fedErrPtr.Blacklisted || fedErrPtr.RetryAfter > 0 {
			return false
		}
		if fedErrPtr.Code == http.StatusNotFound {
			return true
		}
	}
	var httpErr spec.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Code == http.StatusNotFound
	}
	var respErr spec.RespError
	if errors.As(err, &respErr) {
		return respErr.ErrCode == string(spec.ErrorNotFound)
	}
	var matrixErr spec.MatrixError
	if errors.As(err, &matrixErr) {
		return matrixErr.ErrCode == spec.ErrorNotFound
	}
	return false
}

// isMalformedJSONError reports whether err came from decoding a response body
// that was empty or not valid JSON. Those responses are worth retrying once,
// unlike a connection failure or an HTTP error status.
func isMalformedJSONError(err error) bool {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	return errors.As(err, &syntaxErr) || errors.As(err, &typeErr) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

func (p *parsedRespState) Events() []gomatrixserverlib.PDU {
	eventsByID := make(map[string]gomatrixserverlib.PDU, len(p.AuthEvents)+len(p.StateEvents))
	for i, event := range p.AuthEvents {
		eventsByID[event.EventID()] = p.AuthEvents[i]
	}
	for i, event := range p.StateEvents {
		eventsByID[event.EventID()] = p.StateEvents[i]
	}
	allEvents := make([]gomatrixserverlib.PDU, 0, len(eventsByID))
	for _, event := range eventsByID {
		allEvents = append(allEvents, event)
	}
	return gomatrixserverlib.ReverseTopologicalOrdering(
		gomatrixserverlib.ToPDUs(allEvents), gomatrixserverlib.TopologicalOrderByAuthEvents)
}

// maxServersPerEvent is the maximum number of servers to try when fetching
// a single missing event via /event. The origin and sender servers are
// prioritized first in the server list, so this cap mostly limits the
// number of random servers tried after those.
const maxServersPerEvent = 5

type missingStateReq struct {
	log             *logrus.Entry
	virtualHost     spec.ServerName
	origin          spec.ServerName
	db              storage.RoomDatabase
	roomInfo        *types.RoomInfo
	inputer         *Inputer
	keys            gomatrixserverlib.JSONVerifier
	federation      fedapi.RoomserverFederationAPI
	roomsMu         *internal.MutexByRoom
	servers         []spec.ServerName
	hadEvents       map[string]bool
	hadEventsMutex  sync.Mutex
	haveEvents      map[string]gomatrixserverlib.PDU
	haveEventsMutex sync.Mutex
	// unfindableEvents tracks event IDs that could not be found from any
	// server during this request, so we don't waste time retrying them.
	unfindableEvents   map[string]error
	unfindableEventsMu sync.Mutex
}

// errGapNotFilled says that /get_missing_events did not close the gap before an event.
var errGapNotFilled = errors.New("the gap before the event was not filled by /get_missing_events")

// fillGapDuringPartialState closes the gap before e with /get_missing_events and
// nothing more, for a room whose state is still being fetched. It returns
// errGapNotFilled if the gap cannot be closed that way.
func (t *missingStateReq) fillGapDuringPartialState(ctx context.Context, e gomatrixserverlib.PDU, roomVersion gomatrixserverlib.RoomVersion) error {
	t.log = util.GetLogger(ctx).WithFields(map[string]any{
		"txn_event":       e.EventID(),
		"room_id":         e.RoomID().String(),
		"txn_prev_events": e.PrevEventIDs(),
	})
	newEvents, isGapFilled, _, err := t.getMissingEvents(ctx, e, roomVersion)
	if err != nil {
		return fmt.Errorf("t.getMissingEvents: %w", err)
	}
	if !isGapFilled && !t.reachesKnownEvents(ctx, newEvents) {
		return errGapNotFilled
	}
	t.log.Infof("Gap filled by /get_missing_events during partial state, injecting %d new events", len(newEvents))
	for _, newEvent := range newEvents {
		err = t.inputer.processRoomEvent(ctx, t.virtualHost, &api.InputRoomEvent{
			Kind:         api.KindOld,
			GapFill:      true,
			Event:        &types.HeaderedEvent{PDU: newEvent},
			Origin:       t.origin,
			SendAsServer: api.DoNotSendToOtherServers,
		})
		if err != nil {
			var rejErr types.RejectedError
			if errors.Is(err, errStateUnavailable) || !errors.As(err, &rejErr) {
				return fmt.Errorf("t.inputer.processRoomEvent (filling gap): %w", err)
			}
		}
	}
	return nil
}

// reachesKnownEvents reports whether the earliest of the events, which are in
// topological order, builds on events that we already know the state at. The
// events then close the gap, even though we don't know the state at the earliest
// one itself yet.
func (t *missingStateReq) reachesKnownEvents(ctx context.Context, newEvents []gomatrixserverlib.PDU) bool {
	if len(newEvents) == 0 {
		return false
	}
	prevIDs := newEvents[0].PrevEventIDs()
	state, err := t.db.StateAtEventIDs(ctx, prevIDs)
	if err != nil || len(prevIDs) == 0 || len(state) != len(prevIDs) {
		return false
	}
	for _, stateAtEvent := range state {
		if stateAtEvent.BeforeStateSnapshotNID == 0 {
			return false
		}
	}
	return true
}

// processEventWithMissingState is the entrypoint for a missingStateReq
// request, as called from processRoomEvent.
//
//nolint:gocyclo
func (t *missingStateReq) processEventWithMissingState(
	ctx context.Context, e gomatrixserverlib.PDU, roomVersion gomatrixserverlib.RoomVersion,
) (*parsedRespState, error) {
	trace, ctx := internal.StartRegion(ctx, "processEventWithMissingState")
	defer trace.EndRegion()

	// We are missing the previous events for this events.
	// This means that there is a gap in our view of the history of the
	// room. There two ways that we can handle such a gap:
	//   1) We can fill in the gap using /get_missing_events
	//   2) We can leave the gap and request the state of the room at
	//      this event from the remote server using either /state_ids
	//      or /state.
	// Synapse will attempt to do 1 and if that fails or if the gap is
	// too large then it will attempt 2.
	// Synapse will use /state_ids if possible since usually the state
	// is largely unchanged and it is more efficient to fetch a list of
	// event ids and then use /event to fetch the individual events.
	// However not all version of synapse support /state_ids so you may
	// need to fallback to /state.
	t.log = util.GetLogger(ctx).WithFields(map[string]any{
		"txn_event":       e.EventID(),
		"room_id":         e.RoomID().String(),
		"txn_prev_events": e.PrevEventIDs(),
	})

	// A live event can name both an event we already have and one we do not.
	// The missing branch is a gap to backfill, not a reason to hold the event
	// back: when another prev event has a state snapshot, accept it against
	// that state and leave the gap open. Trying federation for every such
	// branch turns a long chain of gaps into one state lookup per event and
	// rejects the lot when one parent cannot be served.
	if t.anyPrevStateKnown(ctx, e) {
		t.log.Debug("Missing prev event has a known sibling; keeping the gap open and resolving state from the known branch")
		return t.stateBeforeNewEvent(ctx, e, roomVersion, t.copyHadEvents())
	}

	// Attempt to fill in the gap using /get_missing_events. This will either:
	//   - fill the gap: inject the events and process e normally;
	//   - return none of e's prev_events: leave the gap and resolve the state
	//     before e from its prev_events;
	//   - partly fill the gap: resolve the state at the new backward extremity,
	//     roll it forward, then process e;
	//   - fail outright (e.g. no server answers): reject the event.
	newEvents, isGapFilled, prevStatesKnown, err := t.getMissingEvents(ctx, e, roomVersion)
	if err == nil && !isGapFilled && len(newEvents) >= maxMissingEventsPerRequest {
		// A capped /get_missing_events answer may stop before reaching history
		// we know. Asking again from its oldest event continues the walk; a
		// single truncated answer must not be treated as having closed the gap.
		newEvents, isGapFilled = t.extendMissingEvents(ctx, e, roomVersion, newEvents)
	}
	if errors.Is(err, errNoPrevEventsReturned) {
		// The server answered but gave us nothing to close the gap with, as
		// Synapse may for history it only serves via /backfill. Leave the gap
		// and look up the state before the event from its prev_events, fetching
		// unknown ones via /state_ids and /event, as Synapse does. The missing
		// history becomes a backward extremity for /messages to backfill.
		t.log.WithError(err).Debug("Leaving the gap before the event and looking up the state at its prev_events instead")
		return t.stateBeforeNewEvent(ctx, e, roomVersion, t.copyHadEvents())
	}
	if err != nil {
		return nil, fmt.Errorf("t.getMissingEvents: %w", err)
	}
	if len(newEvents) == 0 {
		return nil, fmt.Errorf("expected to find missing events but didn't")
	}
	if isGapFilled && prevStatesKnown {
		t.log.Infof("Gap filled by /get_missing_events, injecting %d new events", len(newEvents))
		// we can just inject all the newEvents as new as we may have only missed 1 or 2 events and have filled
		// in the gap in the DAG
		for _, newEvent := range newEvents {
			err = t.inputer.processRoomEvent(ctx, t.virtualHost, &api.InputRoomEvent{
				Kind:         api.KindOld,
				GapFill:      true,
				Event:        &types.HeaderedEvent{PDU: newEvent},
				Origin:       t.origin,
				SendAsServer: api.DoNotSendToOtherServers,
			})
			if err != nil {
				var rejErr types.RejectedError
				if errors.Is(err, errStateUnavailable) || !errors.As(err, &rejErr) {
					return nil, fmt.Errorf("t.inputer.processRoomEvent (filling gap): %w", err)
				}
			}
		}
	}

	// If we filled the gap *and* we know the state before the prev events
	// then there's nothing else to do, we have everything we need to deal
	// with the new event.
	if isGapFilled && prevStatesKnown {
		t.log.Infof("Gap filled and state found for all prev events")
		return nil, nil
	}

	// Otherwise, if we've reached this point, it's possible that we've
	// either not closed the gap, or we did but we still don't seem to
	// know the events before the new event. Start by looking up the
	// state at the event at the back of the gap and we'll try to roll
	// forward the state first.
	backwardsExtremity := newEvents[0]
	newEvents = newEvents[1:]

	resolvedState, err := t.lookupResolvedStateBeforeEvent(ctx, backwardsExtremity, roomVersion)
	var notAllowed *gomatrixserverlib.NotAllowed
	switch {
	case err == nil:
	case resolvedState != nil && errors.As(err, &notAllowed):
		// The state is known, but does not allow the extremity. That is no
		// reason to reject e, which only follows it: processing the extremity
		// with this state below rejects and stores just that event.
		t.log.WithError(err).Warnf("Backwards extremity %s is not allowed by the state before it", backwardsExtremity.EventID())
	default:
		return nil, fmt.Errorf("t.lookupState (backwards extremity): %w", err)
	}

	hadEvents := t.copyHadEvents()

	// stateEventIDs extracts the state event IDs from the resolved state.
	// When OutliersStored is set, returns the pre-computed IDs.
	stateEventIDs := func(rs *parsedRespState) []string {
		if rs.OutliersStored {
			return rs.StateEventIDs
		}
		ids := make([]string, 0, len(rs.StateEvents))
		for _, event := range rs.StateEvents {
			ids = append(ids, event.EventID())
		}
		return ids
	}

	// Send outliers first so we can send the state along with the new backwards
	// extremity without any missing auth events.
	if err = t.sendOutliers(ctx, resolvedState, hadEvents); err != nil {
		return nil, fmt.Errorf("sendOutliers: %w", err)
	}

	stateIDs := stateEventIDs(resolvedState)

	err = t.inputer.processRoomEvent(ctx, t.virtualHost, &api.InputRoomEvent{
		Kind:          api.KindOld,
		GapFill:       true,
		Event:         &types.HeaderedEvent{PDU: backwardsExtremity},
		Origin:        t.origin,
		HasState:      true,
		StateEventIDs: stateIDs,
		SendAsServer:  api.DoNotSendToOtherServers,
	})
	if err != nil {
		var rejErr types.RejectedError
		if !errors.As(err, &rejErr) {
			return nil, fmt.Errorf("t.inputer.processRoomEvent (backward extremity): %w", err)
		}
	}

	// Then send all of the newer backfilled events, of which will all be newer
	// than the backward extremity, into the roomserver without state. This way
	// they will automatically fast-forward based on the room state at the
	// extremity in the last step.
	for _, newEvent := range newEvents {
		err = t.inputer.processRoomEvent(ctx, t.virtualHost, &api.InputRoomEvent{
			Kind:         api.KindOld,
			GapFill:      true,
			Event:        &types.HeaderedEvent{PDU: newEvent},
			Origin:       t.origin,
			SendAsServer: api.DoNotSendToOtherServers,
		})
		if err != nil {
			var rejErr types.RejectedError
			if errors.Is(err, errStateUnavailable) || !errors.As(err, &rejErr) {
				return nil, fmt.Errorf("t.inputer.processRoomEvent (fast forward): %w", err)
			}
		}
	}

	// Finally, check again if we know everything we need to know in order to
	// make forward progress. If the prev state is known then we consider the
	// rolled forward state to be sufficient — we now know all of the state
	// before the prev events. If we don't then we need to look up the state
	// before the new event as well, otherwise we will never make any progress.
	if t.isPrevStateKnown(ctx, e) {
		return nil, nil
	}

	// If we still haven't got the state for the prev events then we'll go and
	// ask the federation for it if needed.
	return t.stateBeforeNewEvent(ctx, e, roomVersion, hadEvents)
}

// stateBeforeNewEvent resolves the state before e from the state after each of
// its prev_events, asking federation for prev_events we don't know, and stores
// that state's events as outliers, skipping those in hadEvents. The caller
// processes e with the returned state. Lookup and storage errors propagate.
func (t *missingStateReq) stateBeforeNewEvent(
	ctx context.Context, e gomatrixserverlib.PDU, roomVersion gomatrixserverlib.RoomVersion, hadEvents map[string]bool,
) (*parsedRespState, error) {
	resolvedState, err := t.lookupResolvedStateBeforeEvent(ctx, e, roomVersion)
	if err != nil {
		return nil, fmt.Errorf("t.lookupState (new event): %w", err)
	}

	// Send the outliers for the retrieved state.
	if err = t.sendOutliers(ctx, resolvedState, hadEvents); err != nil {
		return nil, fmt.Errorf("sendOutliers: %w", err)
	}

	// Then return the resolved state, for which the caller can replace the
	// HasState with the event IDs to create a new state snapshot when we
	// process the new event.
	return resolvedState, nil
}

// copyHadEvents returns a copy of the events this request already had.
func (t *missingStateReq) copyHadEvents() map[string]bool {
	t.hadEventsMutex.Lock()
	defer t.hadEventsMutex.Unlock()
	hadEvents := make(map[string]bool, len(t.hadEvents))
	for k, v := range t.hadEvents {
		hadEvents[k] = v
	}
	return hadEvents
}

// sendOutliers stores rs's events in the database as outliers, skipping those
// in hadEvents. When OutliersStored is set, the events were already stored
// during a chunked fetch, so this is a no-op. Rejections are ignored; other
// errors propagate.
func (t *missingStateReq) sendOutliers(ctx context.Context, rs *parsedRespState, hadEvents map[string]bool) error {
	if rs.OutliersStored {
		return nil
	}
	for _, outlier := range rs.Events() {
		if hadEvents[outlier.EventID()] {
			continue
		}
		if err := t.inputer.processRoomEvent(ctx, t.virtualHost, &api.InputRoomEvent{
			Kind:   api.KindOutlier,
			Event:  &types.HeaderedEvent{PDU: outlier},
			Origin: t.origin,
		}); err != nil {
			var rejErr types.RejectedError
			if !errors.As(err, &rejErr) {
				return fmt.Errorf("t.inputer.processRoomEvent (outlier): %w", err)
			}
		}
	}
	return nil
}

// lookupResolvedStateBeforeEvent returns the resolved state before e. If that
// state does not allow e, it is returned together with a NotAllowed error.
func (t *missingStateReq) lookupResolvedStateBeforeEvent(ctx context.Context, e gomatrixserverlib.PDU, roomVersion gomatrixserverlib.RoomVersion) (*parsedRespState, error) {
	trace, ctx := internal.StartRegion(ctx, "lookupResolvedStateBeforeEvent")
	defer trace.EndRegion()

	type respState struct {
		// A snapshot is considered trustworthy if it came from our own roomserver.
		// That's because the state will have been through state resolution once
		// already in QueryStateAfterEvent.
		trustworthy bool
		*parsedRespState
	}

	// at this point we know we're going to have a gap: we need to work out the room state at the new backwards extremity.
	// Therefore, we cannot just query /state_ids with this event to get the state before. Instead, we need to query
	// the state AFTER all the prev_events for this event, then apply state resolution to that to get the state before the event.
	var states []*respState
	var validationError error
	var unavailableErr error
	for _, prevEventID := range e.PrevEventIDs() {
		// Skip prev_events that are already rejected in the DB. There is no
		// point asking federation for state after a rejected event — the
		// event will stay rejected and the federation round-trip is wasted.
		isRejected, rejErr := t.db.IsEventRejected(ctx, t.roomInfo.RoomNID, prevEventID)
		if rejErr == nil && isRejected {
			t.log.Infof("Skipping state lookup for already-rejected prev_event %s", prevEventID)
			continue
		}

		// Look up what the state is after the backward extremity. This will either
		// come from the roomserver, if we know all the required events, or it will
		// come from a remote server via /state_ids if not.
		prevState, trustworthy, err := t.lookupStateAfterEvent(ctx, roomVersion, e.RoomID().String(), prevEventID)
		var err2 gomatrixserverlib.EventValidationError
		switch {
		case err == nil:
		case errors.Is(err, errStateDefinitivelyUnavailable):
			// The remote says this branch's state does not exist, or the copy it
			// returned cannot be verified. No retry can change that, so use the
			// other prev_event branches rather than blocking the event forever.
			unavailableErr = err
			t.log.WithError(err).WithField("prev_event", prevEventID).Warn("State for a prev event is definitively unavailable; using the remaining branches")
			continue
		case errors.As(err, &err2):
			if !err2.Persistable {
				return nil, err2
			}
			validationError = err2
		default:
			// A transient failure may resolve on retry. Resolving only the
			// branches we could fetch could omit authorization changes and
			// persist an incomplete before-state for this event.
			return nil, fmt.Errorf("state for prev_event %s: %w: %w", prevEventID, errStateUnavailable, err)
		}
		// Append the state onto the collected state. We'll run this through the
		// state resolution next.
		states = append(states, &respState{trustworthy, prevState})
	}

	if len(states) == 0 && unavailableErr != nil {
		return nil, fmt.Errorf("t.lookupStateAfterEvent: %w: %w", errStateUnavailable, unavailableErr)
	}

	// If all prev_events were rejected, we have no state to work with.
	// Rather than rejecting this event too (which creates an unbounded
	// rejection chain), fall back to fetching state before this event
	// directly from federation via /state_ids. This breaks the cycle by
	// getting fresh state that doesn't depend on the broken local chain.
	// We use lookupStateBeforeEvent (not lookupStateAfterEvent) because
	// the latter also tries to fetch the event via /event, which may fail
	// if servers are backing off. We already have the event itself.
	if len(states) == 0 && len(e.PrevEventIDs()) > 0 {
		t.log.Warnf("All %d prev_events were rejected, falling back to federation /state_ids for event %s", len(e.PrevEventIDs()), e.EventID())
		fallbackState, err := t.lookupStateBeforeEvent(ctx, roomVersion, e.RoomID().String(), e.EventID())
		if err == nil {
			states = append(states, &respState{false, fallbackState})
		} else {
			t.log.WithError(err).Warnf("Federation state fallback also failed for event %s", e.EventID())
			// Without any state the event cannot be authorized. A fetch
			// failure says nothing about the event, so leave it unstored for
			// a later event to fetch again rather than rejecting it.
			var validationErr gomatrixserverlib.EventValidationError
			if !errors.As(err, &validationErr) {
				return nil, fmt.Errorf("federation state fallback: %w: %w", errStateUnavailable, err)
			}
			return nil, err
		}
	}

	// Now that we have collected all of the state from the prev_events, we'll
	// run the state through the appropriate state resolution algorithm for the
	// room if needed. This does a couple of things:
	// 1. Ensures that the state is deduplicated fully for each state-key tuple
	// 2. Ensures that we pick the latest events from both sets, in the case that
	//    one of the prev_events is quite a bit older than the others
	resolvedState := &parsedRespState{}
	switch len(states) {
	case 0:
		extremityIsCreate := e.Type() == spec.MRoomCreate && e.StateKeyEquals("")
		if !extremityIsCreate {
			// There are no previous states and this isn't the beginning of the
			// room - this is an error condition!
			return nil, fmt.Errorf("expected %d states but got %d", len(e.PrevEventIDs()), len(states))
		}
	case 1:
		// If outliers were already stored in chunks, skip state resolution
		// entirely. The state came from a single /state_ids response and
		// has already been persisted — there's nothing to resolve.
		if states[0].OutliersStored {
			resolvedState = states[0].parsedRespState
			break
		}
		// There's only one previous state - if it's trustworthy (came from a
		// local state snapshot which will already have been through state res),
		// use it as-is. There's no point in resolving it again. Only trust a
		// trustworthy state snapshot if it actually contains some state for all
		// non-create events, otherwise we need to resolve what came from federation.
		isCreate := e.Type() == spec.MRoomCreate && e.StateKeyEquals("")
		if states[0].trustworthy && (isCreate || len(states[0].StateEvents) > 0) {
			resolvedState = states[0].parsedRespState
			break
		}
		// Otherwise, if it isn't trustworthy (came from federation), run it through
		// state resolution anyway for safety, in case there are duplicates.
		fallthrough
	default:
		respStates := make([]*parsedRespState, len(states))
		for i := range states {
			respStates[i] = states[i].parsedRespState
		}
		// There's more than one previous state - run them all through state res
		var err error
		t.roomsMu.Lock(e.RoomID().String())
		resolvedState, err = t.resolveStatesAndCheck(ctx, roomVersion, respStates, e)
		t.roomsMu.Unlock(e.RoomID().String())
		var err2 gomatrixserverlib.EventValidationError
		var notAllowed *gomatrixserverlib.NotAllowed
		switch {
		case err == nil:
		case errors.As(err, &err2):
			if !err2.Persistable {
				return nil, err2
			}
			validationError = err2
		case errors.As(err, &notAllowed):
			return resolvedState, fmt.Errorf("t.resolveStatesAndCheck: %w", err)
		default:
			return nil, fmt.Errorf("t.resolveStatesAndCheck: %w", err)
		}
	}

	return resolvedState, validationError
}

// lookupStateAfterEvent returns the room state after `eventID`, which is the state before eventID with the state of `eventID` (if it's a state event)
// added into the mix.
func (t *missingStateReq) lookupStateAfterEvent(ctx context.Context, roomVersion gomatrixserverlib.RoomVersion, roomID, eventID string) (*parsedRespState, bool, error) {
	trace, ctx := internal.StartRegion(ctx, "lookupStateAfterEvent")
	defer trace.EndRegion()

	// try doing all this locally before we resort to querying federation
	respState := t.lookupStateAfterEventLocally(ctx, eventID)
	if respState != nil {
		return respState, true, nil
	}

	logrus.WithContext(ctx).Warnf("State for event %s not available locally, falling back to federation (via %d servers)", eventID, len(t.servers))
	respState, err := t.lookupStateBeforeEvent(ctx, roomVersion, roomID, eventID)
	if err != nil {
		logrus.WithContext(ctx).WithError(err).Errorf("Failed to look up state before event %s", eventID)
		return nil, false, fmt.Errorf("t.lookupStateBeforeEvent: %w", err)
	}

	// fetch the event we're missing and add it to the pile
	var validationError error
	h, err := t.lookupEvent(ctx, roomVersion, roomID, eventID, false)
	var evtValErr gomatrixserverlib.EventValidationError
	var sigErr verifySigError
	switch {
	case errors.As(err, &evtValErr):
		if !evtValErr.Persistable {
			logrus.WithContext(ctx).WithError(err).Errorf("Failed to look up event %s", eventID)
			if ctx.Err() == nil {
				t.inputer.recordFailedState(roomID, eventID, true)
			}
			return nil, false, fmt.Errorf("%w: %w", errStateDefinitivelyUnavailable, evtValErr)
		}
		validationError = evtValErr
	case errors.As(err, &sigErr):
		if ctx.Err() == nil {
			t.inputer.recordFailedState(roomID, eventID, true)
		}
		return nil, false, fmt.Errorf("%w: invalid prev_event signature: %w", errStateDefinitivelyUnavailable, err)
	case err == nil:
		// do nothing
	default:
		if isDefinitiveStateFetchError(err) {
			if ctx.Err() == nil {
				t.inputer.recordFailedState(roomID, eventID, true)
			}
			return nil, false, fmt.Errorf("%w: prev_event is definitively unavailable: %w", errStateDefinitivelyUnavailable, err)
		}
		logrus.WithContext(ctx).WithError(err).Errorf("Failed to look up event %s", eventID)
		return nil, false, fmt.Errorf("t.lookupEvent: %w", err)
	}
	h = t.cacheAndReturn(h)
	if h.StateKey() != nil {
		if respState.OutliersStored {
			respState.StateEventIDs = append(respState.StateEventIDs, h.EventID())
		} else {
			addedToState := false
			for i := range respState.StateEvents {
				se := respState.StateEvents[i]
				if se.Type() == h.Type() && se.StateKeyEquals(*h.StateKey()) {
					respState.StateEvents[i] = h
					// Keep the replaced state event in AuthEvents so it remains in the
					// outlier set for authentication and state resolution.
					respState.AuthEvents = append(respState.AuthEvents, se)
					addedToState = true
					break
				}
			}
			if !addedToState {
				respState.StateEvents = append(respState.StateEvents, h)
			}
		}
	}

	return respState, false, validationError
}

func (t *missingStateReq) cacheAndReturn(ev gomatrixserverlib.PDU) gomatrixserverlib.PDU {
	t.haveEventsMutex.Lock()
	defer t.haveEventsMutex.Unlock()
	if cached, exists := t.haveEvents[ev.EventID()]; exists {
		return cached
	}
	t.haveEvents[ev.EventID()] = ev
	return ev
}

func (t *missingStateReq) lookupStateAfterEventLocally(ctx context.Context, eventID string) *parsedRespState {
	trace, ctx := internal.StartRegion(ctx, "lookupStateAfterEventLocally")
	defer trace.EndRegion()

	var res parsedRespState
	roomState := state.NewStateResolution(t.db, t.roomInfo, t.inputer.Queryer)
	stateAtEvents, err := t.db.StateAtEventIDs(ctx, []string{eventID})
	if err != nil {
		t.log.WithError(err).Warnf("failed to get state after %s locally", eventID)
		return nil
	}
	stateEntries, err := roomState.LoadCombinedStateAfterEvents(ctx, stateAtEvents)
	if err != nil {
		t.log.WithError(err).Warnf("failed to load combined state after %s locally", eventID)
		return nil
	}
	stateEventNIDs := make([]types.EventNID, 0, len(stateEntries))
	for _, entry := range stateEntries {
		stateEventNIDs = append(stateEventNIDs, entry.EventNID)
	}
	if t.roomInfo == nil {
		return nil
	}
	stateEvents, err := t.db.Events(ctx, t.roomInfo.RoomVersion, stateEventNIDs)
	if err != nil {
		t.log.WithError(err).Warnf("failed to load state events locally")
		return nil
	}
	res.StateEvents = make([]gomatrixserverlib.PDU, 0, len(stateEvents))
	roomVersion, err := gomatrixserverlib.GetRoomVersion(t.roomInfo.RoomVersion)
	if err != nil {
		return nil
	}
	for _, ev := range stateEvents {
		// set the event from the haveEvents cache - this means we will share pointers with other prev_event branches for this
		// processEvent request, which is better for memory.
		res.StateEvents = append(res.StateEvents, t.cacheAndReturn(ev.PDU))
		if !eventutil.StoredCopyLooksHashPruned(roomVersion, ev.JSON()) {
			t.hadEvent(ev.EventID())
		}
	}

	res.AuthEvents = make([]gomatrixserverlib.PDU, 0, len(stateEvents)*3)
	seenAuthEvents := make(map[string]struct{}, len(stateEvents)*3)
	collectAuthIDs := func(authIDs [][]string) []string {
		missing := make([]string, 0, len(authIDs)*3)
		for _, eventAuthIDs := range authIDs {
			for _, ae := range eventAuthIDs {
				if _, ok := seenAuthEvents[ae]; ok {
					continue
				}
				seenAuthEvents[ae] = struct{}{}
				missing = append(missing, ae)
			}
		}
		return missing
	}
	// QueryStateAfterEvents does not return the auth events, so collect the full
	// transitive auth chain now. We know the roomserver has them else it
	// wouldn't have stored the event. State resolution needs the whole chain,
	// not just the direct auth events of these state events.
	initialAuthIDs := make([][]string, 0, len(stateEvents))
	for _, ev := range stateEvents {
		initialAuthIDs = append(initialAuthIDs, ev.AuthEventIDs())
	}
	pendingAuthEvents := collectAuthIDs(initialAuthIDs)
	for len(pendingAuthEvents) > 0 {
		var missingEventList []string
		found := make([]gomatrixserverlib.PDU, 0, len(pendingAuthEvents))
		t.haveEventsMutex.Lock()
		for _, evID := range pendingAuthEvents {
			if aev, ok := t.haveEvents[evID]; ok {
				found = append(found, aev)
			} else {
				missingEventList = append(missingEventList, evID)
			}
		}
		t.haveEventsMutex.Unlock()
		if len(missingEventList) > 0 {
			t.log.WithField("count", len(missingEventList)).Debugf("Fetching missing auth events")
			events, err := t.db.EventsFromIDs(ctx, t.roomInfo, missingEventList)
			if err != nil {
				return nil
			}
			for i := range events {
				found = append(found, t.cacheAndReturn(events[i].PDU))
				if !eventutil.StoredCopyLooksHashPruned(roomVersion, events[i].JSON()) {
					t.hadEvent(events[i].EventID())
				}
			}
		}
		if len(found) == 0 {
			break
		}
		res.AuthEvents = append(res.AuthEvents, found...)
		nextAuthIDs := make([][]string, 0, len(found))
		for _, ev := range found {
			nextAuthIDs = append(nextAuthIDs, ev.AuthEventIDs())
		}
		pendingAuthEvents = collectAuthIDs(nextAuthIDs)
	}

	return &res
}

// lookuptStateBeforeEvent returns the room state before the event e, which is just /state_ids and/or /state depending on what
// the server supports.
func (t *missingStateReq) lookupStateBeforeEvent(ctx context.Context, roomVersion gomatrixserverlib.RoomVersion, roomID, eventID string) (
	*parsedRespState, error,
) {
	trace, ctx := internal.StartRegion(ctx, "lookupStateBeforeEvent")
	defer trace.EndRegion()

	// A state lookup that could not complete for a given event will not start
	// working just because another event shares the same missing parent. The
	// failure is remembered briefly so a batch does not repeat /state_ids and
	// the same event fetches for every event.
	if failed, definitive := t.inputer.recentlyFailedState(roomID, eventID); failed {
		if definitive {
			return nil, fmt.Errorf("state before %s recently could not be resolved: %w", eventID, errStateDefinitivelyUnavailable)
		}
		return nil, fmt.Errorf("state before %s recently could not be resolved", eventID)
	}

	// Attempt to fetch the missing state using /state_ids and /events
	resp, err := t.lookupMissingStateViaStateIDs(ctx, roomID, eventID, roomVersion)
	if err != nil {
		definitive := isDefinitiveStateFetchError(err)
		if definitive {
			err = fmt.Errorf("%w: %w", errStateDefinitivelyUnavailable, err)
		}
		// A lookup our caller gave up on says nothing about whether it can succeed.
		if ctx.Err() == nil {
			t.inputer.recordFailedState(roomID, eventID, definitive)
		}
	}
	return resp, err
}

// resolveStatesAndCheck resolves the given states and checks that the result
// allows backwardsExtremity. If it does not, the resolved state is returned
// together with a NotAllowed error.
func (t *missingStateReq) resolveStatesAndCheck(ctx context.Context, roomVersion gomatrixserverlib.RoomVersion, states []*parsedRespState, backwardsExtremity gomatrixserverlib.PDU) (*parsedRespState, error) {
	trace, ctx := internal.StartRegion(ctx, "resolveStatesAndCheck")
	defer trace.EndRegion()

	var authEventList []gomatrixserverlib.PDU
	stateSets := make([][]gomatrixserverlib.PDU, 0, len(states))
	for _, state := range states {
		authEventList = append(authEventList, state.AuthEvents...)
		stateSets = append(stateSets, state.StateEvents)
	}
	// ResolveConflictsNew requires ≥2 state sets. When there's only one state
	// (e.g. untrusted federation state), duplicate it so internal conflicts
	// (duplicate state key tuples) are still detected correctly.
	if len(stateSets) == 1 {
		stateSets = append(stateSets, stateSets[0])
	}
	resolvedStateEvents, err := gomatrixserverlib.ResolveConflictsNew(
		roomVersion, stateSets, gomatrixserverlib.ToPDUs(authEventList), func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return t.inputer.Queryer.QueryUserIDForSender(ctx, roomID, senderID)
		},
		func(eventID string) bool {
			isRejected, err := t.db.IsEventRejected(ctx, t.roomInfo.RoomNID, eventID)
			if err != nil {
				return true
			}
			return isRejected
		},
	)
	if err != nil {
		return nil, err
	}
	// apply the current event
	var validationError error
retryAllowedState:
	if err = checkAllowedByState(backwardsExtremity, resolvedStateEvents, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return t.inputer.Queryer.QueryUserIDForSender(ctx, roomID, senderID)
	}); err != nil {
		var missing gomatrixserverlib.MissingAuthEventError
		var notAllowed *gomatrixserverlib.NotAllowed
		switch {
		case errors.As(err, &missing):
			h, err2 := t.lookupEvent(ctx, roomVersion, backwardsExtremity.RoomID().String(), missing.AuthEventID, true)
			var evtValErr2 gomatrixserverlib.EventValidationError
			var sigErr2 verifySigError
			switch {
			case errors.As(err2, &evtValErr2):
				if !evtValErr2.Persistable {
					return nil, evtValErr2
				}
				validationError = evtValErr2
			case errors.As(err2, &sigErr2):
				return &parsedRespState{
					AuthEvents:  authEventList,
					StateEvents: resolvedStateEvents,
				}, nil
			case err2 == nil:
				// do nothing
			default:
				return nil, fmt.Errorf("missing auth event %s and failed to look it up: %w", missing.AuthEventID, err2)
			}
			t.log.Tracef("fetched event %s", missing.AuthEventID)
			resolvedStateEvents = append(resolvedStateEvents, h)
			goto retryAllowedState
		case errors.As(err, &notAllowed):
			return &parsedRespState{
				AuthEvents:  authEventList,
				StateEvents: resolvedStateEvents,
			}, err
		default:
		}
		return nil, err
	}
	return &parsedRespState{
		AuthEvents:  authEventList,
		StateEvents: resolvedStateEvents,
	}, validationError
}

// anyPrevStateKnown reports whether at least one of e's prev events already has
// a state snapshot. When it does, that branch can authorize e even though
// another branch remains an open gap.
func (t *missingStateReq) anyPrevStateKnown(ctx context.Context, e gomatrixserverlib.PDU) bool {
	// Ask for each prev event separately: StateAtEventIDs fails the whole
	// lookup when any one of them is unknown, which is exactly the case here.
	for _, prevEventID := range e.PrevEventIDs() {
		state, err := t.db.StateAtEventIDs(ctx, []string{prevEventID})
		if err != nil || len(state) == 0 {
			continue
		}
		if state[0].BeforeStateSnapshotNID != 0 {
			return true
		}
	}
	return false
}

// maxMissingEventsPerRequest is the limit the roomserver asks the remote for.
// An answer shorter than this reached the end of the remote's history.
const maxMissingEventsPerRequest = 20

// maxMissingEventExtensions bounds how many further /get_missing_events
// requests one event may make to walk past a capped answer.
const maxMissingEventExtensions = 10

// maxMissingEventExtensionTime bounds the time those further requests may take
// together, as the live event waits for them.
const maxMissingEventExtensionTime = 30 * time.Second

// extendMissingEvents keeps asking /get_missing_events from the oldest event in
// the previous answer until it reaches history whose state we know. A server
// caps its answer, so a gap longer than the cap needs more than one request.
func (t *missingStateReq) extendMissingEvents(
	ctx context.Context, _ gomatrixserverlib.PDU, roomVersion gomatrixserverlib.RoomVersion,
	newEvents []gomatrixserverlib.PDU,
) ([]gomatrixserverlib.PDU, bool) {
	ctx, cancel := context.WithTimeout(ctx, maxMissingEventExtensionTime)
	defer cancel()
	for round := 0; round < maxMissingEventExtensions && ctx.Err() == nil; round++ {
		if len(newEvents) == 0 {
			return newEvents, false
		}
		earliest := newEvents[0]
		more, filled, prevStatesKnown, err := t.getMissingEvents(ctx, earliest, roomVersion)
		if err != nil || len(more) == 0 {
			return newEvents, false
		}
		newEvents = mergeMissingEvents(more, newEvents)
		if filled || prevStatesKnown {
			return newEvents, true
		}
	}
	return newEvents, false
}

// mergeMissingEvents prepends older events to newer ones, dropping duplicates.
func mergeMissingEvents(older, newer []gomatrixserverlib.PDU) []gomatrixserverlib.PDU {
	seen := make(map[string]struct{}, len(older)+len(newer))
	merged := make([]gomatrixserverlib.PDU, 0, len(older)+len(newer))
	for _, list := range [][]gomatrixserverlib.PDU{older, newer} {
		for _, ev := range list {
			id := ev.EventID()
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			merged = append(merged, ev)
		}
	}
	return merged
}

// get missing events for `e`. If `isGapFilled`=true then `newEvents` contains all the events to inject,
// without `e`. If `isGapFilled=false` then `newEvents` contains the response to /get_missing_events.
func (t *missingStateReq) getMissingEvents(ctx context.Context, e gomatrixserverlib.PDU, roomVersion gomatrixserverlib.RoomVersion) (newEvents []gomatrixserverlib.PDU, isGapFilled, prevStateKnown bool, err error) {
	trace, ctx := internal.StartRegion(ctx, "getMissingEvents")
	defer trace.EndRegion()

	logger := t.log.WithField("event_id", e.EventID()).WithField("room_id", e.RoomID().String())
	latest, _, _, err := t.db.LatestEventIDs(ctx, t.roomInfo.RoomNID)
	if err != nil {
		return nil, false, false, fmt.Errorf("t.DB.LatestEventIDs: %w", err)
	}
	latestEvents := make([]string, len(latest))
	for i := range latest {
		latestEvents[i] = latest[i]
		t.hadEvent(latest[i])
	}

	var missingResp *fclient.RespMissingEvents
	for _, server := range t.servers {
		// A malformed /get_missing_events response is not evidence that the
		// remote server is down: the connection succeeded, it just sent
		// something we could not parse. Retry that server once before trying
		// the next one, so a single truncated response cannot reject the
		// event and force the sender to resend it.
		for attempt := 0; attempt < 2; attempt++ {
			var m fclient.RespMissingEvents
			if m, err = t.federation.LookupMissingEvents(ctx, t.virtualHost, server, e.RoomID().String(), fclient.MissingEvents{
				Limit: maxMissingEventsPerRequest,
				// The latest event IDs that the sender already has. These are skipped when retrieving the previous events of latest_events.
				EarliestEvents: latestEvents,
				// The event IDs to retrieve the previous events for.
				LatestEvents: []string{e.EventID()},
			}, roomVersion); err == nil {
				missingResp = &m
				break
			}
			logger.WithError(err).Warnf("%s pushed us an event but %q did not respond to /get_missing_events", t.origin, server)
			if attempt == 0 && isMalformedJSONError(err) {
				logger.Warnf("%q returned malformed JSON from /get_missing_events; retrying once", server)
				continue
			}
			if errors.Is(err, context.DeadlineExceeded) {
				select {
				case <-ctx.Done(): // the parent request context timed out
					return nil, false, false, context.DeadlineExceeded
				default: // this request exceed its own timeout
					break
				}
			}
			break
		}
		if missingResp != nil {
			break
		}
	}

	if missingResp == nil {
		logger.WithError(err).Warnf(
			"%s pushed us an event but %d server(s) couldn't give us details about prev_events via /get_missing_events - dropping this event until it can",
			t.origin, len(t.servers),
		)
		return nil, false, false, missingPrevEventsError{
			eventID: e.EventID(),
			err:     err,
		}
	}

	// Make sure events from the missingResp are using the cache - missing events
	// will be added and duplicates will be removed.
	missingEvents := make([]gomatrixserverlib.PDU, 0, len(missingResp.Events))
	for _, ev := range missingResp.Events.UntrustedEvents(roomVersion) {
		if err = gomatrixserverlib.VerifyEventSignatures(ctx, ev, t.keys, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
			return t.inputer.Queryer.QueryUserIDForSender(ctx, roomID, senderID)
		}); err != nil {
			continue
		}
		missingEvents = append(missingEvents, t.cacheAndReturn(ev))
	}
	logger.Debugf("get_missing_events returned %d events (%d passed signature checks)", len(missingResp.Events), len(missingEvents))
	if len(missingResp.Events) > 0 && len(missingEvents) == 0 {
		return nil, false, false, errNoValidMissingEvents
	}

	// topologically sort and sanity check that we are making forward progress
	newEvents = gomatrixserverlib.ReverseTopologicalOrdering(
		gomatrixserverlib.ToPDUs(missingEvents), gomatrixserverlib.TopologicalOrderByPrevEvents)
	shouldHaveSomeEventIDs := e.PrevEventIDs()
	hasPrevEvent := false
Event:
	for _, pe := range shouldHaveSomeEventIDs {
		for _, ev := range newEvents {
			if ev.EventID() == pe {
				hasPrevEvent = true
				break Event
			}
		}
	}
	if !hasPrevEvent {
		err = fmt.Errorf("called /get_missing_events but server %s didn't return any prev_events with IDs %v: %w", t.origin, shouldHaveSomeEventIDs, errNoPrevEventsReturned)
		logger.WithError(err).Warnf(
			"%s pushed us an event but /get_missing_events returned no prev_events; will resolve state from the prev_events instead",
			t.origin,
		)
		return nil, false, false, missingPrevEventsError{
			eventID: e.EventID(),
			err:     err,
		}
	}
	if len(newEvents) == 0 {
		return nil, false, false, nil // TODO: error instead?
	}

	earliestNewEvent := newEvents[0]

	// If we retrieved back to the beginning of the room then there's nothing else
	// to do - we closed the gap.
	if len(earliestNewEvent.PrevEventIDs()) == 0 && earliestNewEvent.Type() == spec.MRoomCreate && earliestNewEvent.StateKeyEquals("") {
		return newEvents, true, t.isPrevStateKnown(ctx, e), nil
	}

	// If our backward extremity was not a known event to us then we obviously didn't
	// close the gap.
	if state, err := t.db.StateAtEventIDs(ctx, []string{earliestNewEvent.EventID()}); err != nil || len(state) == 0 || state[0].BeforeStateSnapshotNID == 0 {
		return newEvents, false, false, nil
	}

	// At this point we are satisfied that we know the state both at the earliest
	// retrieved event and at the prev events of the new event.
	return newEvents, true, t.isPrevStateKnown(ctx, e), nil
}

func (t *missingStateReq) isPrevStateKnown(ctx context.Context, e gomatrixserverlib.PDU) bool {
	expected := len(e.PrevEventIDs())
	state, err := t.db.StateAtEventIDs(ctx, e.PrevEventIDs())
	if err != nil || len(state) != expected {
		// We didn't get as many state snapshots as we expected, or there was an error,
		// so we haven't completely solved the problem for the new event.
		return false
	}
	// Check to see if we have a populated state snapshot for all of the prev events.
	for _, stateAtEvent := range state {
		if stateAtEvent.BeforeStateSnapshotNID == 0 {
			// One of the prev events still has unknown state, so we haven't really
			// solved the problem.
			return false
		}
	}
	return true
}

func (t *missingStateReq) lookupMissingStateViaState(
	ctx context.Context, roomID, eventID string, roomVersion gomatrixserverlib.RoomVersion,
) (respState *parsedRespState, err error) {
	trace, ctx := internal.StartRegion(ctx, "lookupMissingStateViaState")
	defer trace.EndRegion()

	state, err := t.federation.LookupState(ctx, t.virtualHost, t.origin, roomID, eventID, roomVersion)
	if err != nil {
		return nil, err
	}

	// Drop events with bad signatures, but keep those that are merely not
	// allowed by their auth events. They may only be valid in the resolved
	// state (MSC4297), and the roomserver stores them as rejected outliers.
	authEvents := state.GetAuthEvents().UntrustedEvents(roomVersion)
	stateEvents := state.GetStateEvents().UntrustedEvents(roomVersion)
	all := make([]gomatrixserverlib.PDU, 0, len(authEvents)+len(stateEvents))
	stateTuples := map[gomatrixserverlib.StateKeyTuple]bool{}
	for _, event := range authEvents {
		if event.StateKey() == nil {
			return nil, fmt.Errorf("event %q does not have a state key", event.EventID())
		}
		all = append(all, event)
	}
	for _, event := range stateEvents {
		if event.StateKey() == nil {
			return nil, fmt.Errorf("event %q does not have a state key", event.EventID())
		}
		tuple := gomatrixserverlib.StateKeyTuple{EventType: event.Type(), StateKey: *event.StateKey()}
		if stateTuples[tuple] {
			return nil, fmt.Errorf("duplicate state key tuple (%q, %q)", event.Type(), *event.StateKey())
		}
		stateTuples[tuple] = true
		all = append(all, event)
	}
	sigErrs := gomatrixserverlib.VerifyAllEventSignatures(ctx, all, t.keys, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return t.inputer.Queryer.QueryUserIDForSender(ctx, roomID, senderID)
	})
	if len(sigErrs) != len(all) {
		return nil, fmt.Errorf("expected %d signature results but got %d", len(all), len(sigErrs))
	}
	badSig := map[string]bool{}
	for i, e := range all {
		if sigErrs[i] != nil {
			t.log.WithError(sigErrs[i]).Warnf("Signature validation failed for event %q", e.EventID())
			badSig[e.EventID()] = true
		}
	}
	// Omit bad-signature events from this parsed response. The /state_ids path
	// below rejects its branch when a named state event cannot be verified.
	keep := func(events []gomatrixserverlib.PDU) []gomatrixserverlib.PDU {
		kept := events[:0:0]
		for _, e := range events {
			if !badSig[e.EventID()] {
				kept = append(kept, e)
			}
		}
		return kept
	}
	return &parsedRespState{
		AuthEvents:  keep(authEvents),
		StateEvents: keep(stateEvents),
	}, nil
}

// fetchAndStoreStateInChunks fetches missing state events in batches via
// /event, storing each batch as outliers before moving to the next. This
// keeps peak memory bounded regardless of the total number of state events
// in the room, avoiding OOM for very large rooms (e.g. 30K+ state events).
func (t *missingStateReq) fetchAndStoreStateInChunks(
	ctx context.Context,
	roomID, eventID string,
	roomVersion gomatrixserverlib.RoomVersion,
	stateIDs gomatrixserverlib.StateIDResponse,
	missing map[string]bool,
) (*parsedRespState, error) {
	const batchSize = 1000
	concurrentRequests := 8

	missingList := make([]string, 0, len(missing))
	for id := range missing {
		missingList = append(missingList, id)
	}

	t.log.Infof("Fetching and storing %d missing state events in chunks of %d (total state: %d)",
		len(missingList), batchSize, len(stateIDs.GetStateEventIDs()))

	for start := 0; start < len(missingList); start += batchSize {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("context canceled during chunked state fetch: %w", err)
		}
		end := start + batchSize
		if end > len(missingList) {
			end = len(missingList)
		}
		batch := missingList[start:end]

		t.log.Infof("Fetching state chunk %d-%d of %d", start+1, end, len(missingList))

		// Fetch this batch concurrently.
		workers := concurrentRequests
		if len(batch) < workers {
			workers = len(batch)
		}
		pending := make(chan string, len(batch))
		for _, id := range batch {
			pending <- id
		}
		close(pending)

		var batchEvents []gomatrixserverlib.PDU
		var fetchErr error
		var unverifiableState bool
		var mu sync.Mutex
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				for id := range pending {
					h, herr := t.lookupEvent(ctx, roomVersion, roomID, id, false)
					if herr != nil {
						var validationErr gomatrixserverlib.EventValidationError
						var sigErr verifySigError
						switch {
						case errors.As(herr, &validationErr) && validationErr.Persistable:
							// A persistable auth failure still carries an event that
							// may be valid after state resolution. Keep it for the
							// same outlier processing used by the non-chunked path.
						case errors.As(herr, &validationErr), errors.As(herr, &sigErr):
							mu.Lock()
							unverifiableState = true
							mu.Unlock()
							continue
						default:
							if isDefinitiveStateFetchError(herr) {
								mu.Lock()
								unverifiableState = true
								mu.Unlock()
								continue
							}
							mu.Lock()
							if fetchErr == nil {
								fetchErr = fmt.Errorf("fetching state event %s: %w: %w", id, errStateUnavailable, herr)
							}
							mu.Unlock()
							continue
						}
					}
					if h == nil {
						mu.Lock()
						if fetchErr == nil {
							fetchErr = fmt.Errorf("fetching state event %s: %w: lookup returned no event", id, errStateUnavailable)
						}
						mu.Unlock()
						continue
					}
					mu.Lock()
					batchEvents = append(batchEvents, h)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		if fetchErr != nil {
			if ctx.Err() == nil {
				t.inputer.recordFailedState(roomID, eventID, false)
			}
			return nil, fetchErr
		}
		if unverifiableState {
			if ctx.Err() == nil {
				t.inputer.recordFailedState(roomID, eventID, true)
			}
			return nil, fmt.Errorf("%w: state response contains an invalid or missing event", errStateDefinitivelyUnavailable)
		}

		// Store this batch as outliers immediately.
		for _, ev := range batchEvents {
			if serr := t.inputer.processRoomEvent(ctx, t.virtualHost, &api.InputRoomEvent{
				Kind:   api.KindOutlier,
				Event:  &types.HeaderedEvent{PDU: ev},
				Origin: t.origin,
			}); serr != nil {
				var rejErr types.RejectedError
				if !errors.As(serr, &rejErr) {
					t.log.WithError(serr).Warnf("Failed to store outlier %s", ev.EventID())
				}
			}
		}

		// Release this batch from the in-memory cache to free memory
		// before the next batch. The events are now in the database.
		t.haveEventsMutex.Lock()
		for _, ev := range batchEvents {
			delete(t.haveEvents, ev.EventID())
		}
		t.haveEventsMutex.Unlock()
		batchEvents = nil
	}

	return &parsedRespState{
		OutliersStored: true,
		StateEventIDs:  stateIDs.GetStateEventIDs(),
	}, nil
}

func (t *missingStateReq) lookupMissingStateViaStateIDs(ctx context.Context, roomID, eventID string, roomVersion gomatrixserverlib.RoomVersion) (
	*parsedRespState, error,
) {
	trace, ctx := internal.StartRegion(ctx, "lookupMissingStateViaStateIDs")
	defer trace.EndRegion()

	t.log.Infof("lookupMissingStateViaStateIDs %s", eventID)
	// fetch the state event IDs at the time of the event
	var stateIDs gomatrixserverlib.StateIDResponse
	var err error
	count := 0
	allDefinitive := true
	totalctx, totalcancel := context.WithTimeout(ctx, time.Minute*5) //nolint:mnd
	for _, serverName := range t.servers {
		reqctx, reqcancel := context.WithTimeout(totalctx, time.Second*20) //nolint:mnd
		stateIDs, err = t.federation.LookupStateIDs(reqctx, t.virtualHost, serverName, roomID, eventID)
		reqcancel()
		if err == nil {
			break
		}
		count++
		if !isDefinitiveStateFetchError(err) {
			allDefinitive = false
		}
	}
	totalcancel()
	if err != nil {
		if !allDefinitive {
			// At least one server failed transiently, so this branch is worth
			// retrying even if another server answered "not found".
			t.log.WithError(err).Warnf("LookupStateIDs tried %d server(s) without a definitive answer", count)
			return nil, fmt.Errorf("t.federation.LookupStateIDs tried %d server(s) without a definitive answer: %w", count, err)
		}
		return nil, fmt.Errorf("%w: t.federation.LookupStateIDs tried %d server(s), last error: %w", errStateDefinitivelyUnavailable, count, err)
	}
	// work out which auth/state IDs are missing
	wantIDs := append(stateIDs.GetStateEventIDs(), stateIDs.GetAuthEventIDs()...)
	missing := make(map[string]bool)
	var missingEventList []string
	t.haveEventsMutex.Lock()
	for _, sid := range wantIDs {
		if _, ok := t.haveEvents[sid]; !ok {
			if !missing[sid] {
				missing[sid] = true
				missingEventList = append(missingEventList, sid)
			}
		}
	}
	t.haveEventsMutex.Unlock()

	events, err := t.db.EventsFromIDs(ctx, t.roomInfo, missingEventList)
	if err != nil {
		return nil, fmt.Errorf("t.db.EventsFromIDs: %w", err)
	}

	for i, ev := range events {
		events[i].PDU = t.cacheAndReturn(events[i].PDU)
		t.hadEvent(ev.EventID())
		evID := events[i].EventID()
		if missing[evID] {
			delete(missing, evID)
		}
	}

	concurrentRequests := 8
	missingCount := len(missing)
	t.log.WithField("event_id", eventID).Debugf("lookupMissingStateViaStateIDs missing %d/%d events", missingCount, len(wantIDs))

	// If over 50% of the auth/state events from /state_ids are missing
	// then we need to fetch them from federation. For rooms with a large
	// number of state events, downloading everything at once via /state
	// would consume too much memory and risk OOM. Instead, fetch and store
	// the events in chunks via /event, keeping memory bounded.
	if missingCount > concurrentRequests && missingCount > len(wantIDs)/2 {
		totalState := len(stateIDs.GetStateEventIDs())
		t.log.WithFields(logrus.Fields{
			"missing":           missingCount,
			"event_id":          eventID,
			"total_state":       totalState,
			"total_auth_events": len(stateIDs.GetAuthEventIDs()),
		}).Debug("Fetching missing state at event")
		const chunkedStateThreshold = 10_000
		if totalState > chunkedStateThreshold {
			return t.fetchAndStoreStateInChunks(ctx, roomID, eventID, roomVersion, stateIDs, missing)
		}
		return t.lookupMissingStateViaState(ctx, roomID, eventID, roomVersion)
	}

	if missingCount > 0 {
		t.log.WithFields(logrus.Fields{
			"missing":             missingCount,
			"event_id":            eventID,
			"total_state":         len(stateIDs.GetStateEventIDs()),
			"total_auth_events":   len(stateIDs.GetAuthEventIDs()),
			"concurrent_requests": concurrentRequests,
		}).Debug("Fetching missing state at event")

		// Create a queue containing all of the missing event IDs that we want
		// to retrieve.
		pending := make(chan string, missingCount)
		for missingEventID := range missing {
			pending <- missingEventID
		}
		close(pending)

		// Define how many workers we should start to do this.
		if missingCount < concurrentRequests {
			concurrentRequests = missingCount
		}

		// Create the wait group.
		var fetchgroup sync.WaitGroup
		fetchgroup.Add(concurrentRequests)

		// This is the only place where we'll write to t.haveEvents from
		// multiple goroutines, and everywhere else is blocked on this
		// synchronous function anyway.
		var haveEventsMutex sync.Mutex
		var fetchErr error
		var unverifiableState bool

		// Define what we'll do in order to fetch the missing event ID.
		fetch := func(missingEventID string) {
			h, herr := t.lookupEvent(ctx, roomVersion, roomID, missingEventID, false)
			{
				var e gomatrixserverlib.EventValidationError
				var e1 verifySigError
				switch {
				case errors.As(herr, &e):
					if !e.Persistable {
						haveEventsMutex.Lock()
						unverifiableState = true
						haveEventsMutex.Unlock()
						return
					}
				case errors.As(herr, &e1):
					haveEventsMutex.Lock()
					unverifiableState = true
					haveEventsMutex.Unlock()
					return
				case herr == nil:
					break
				default:
					if isDefinitiveStateFetchError(herr) {
						haveEventsMutex.Lock()
						unverifiableState = true
						haveEventsMutex.Unlock()
						return
					}
					t.log.WithFields(logrus.Fields{"missing_event_id": missingEventID}).WithError(herr).Warn("Failed to fetch missing event")
					// A transient failure says nothing about the event. Retry
					// rather than authorizing against incomplete state.
					haveEventsMutex.Lock()
					if fetchErr == nil {
						fetchErr = fmt.Errorf("fetching state event %s: %w: %w", missingEventID, errStateUnavailable, herr)
					}
					haveEventsMutex.Unlock()
					return
				}
			}
			haveEventsMutex.Lock()
			t.cacheAndReturn(h)
			haveEventsMutex.Unlock()
		}

		// Create the worker.
		worker := func(ch <-chan string) {
			defer fetchgroup.Done()
			for missingEventID := range ch {
				fetch(missingEventID)
			}
		}

		// Start the workers.
		for i := 0; i < concurrentRequests; i++ {
			go worker(pending)
		}

		// Wait for the workers to finish.
		fetchgroup.Wait()
		if fetchErr != nil {
			if ctx.Err() == nil {
				t.inputer.recordFailedState(roomID, eventID, false)
			}
			return nil, fetchErr
		}
		if unverifiableState {
			if ctx.Err() == nil {
				t.inputer.recordFailedState(roomID, eventID, true)
			}
			return nil, fmt.Errorf("%w: state response contains an invalid or missing event", errStateDefinitivelyUnavailable)
		}
	}

	resp, err := t.createRespStateFromStateIDs(stateIDs)
	return resp, err
}

func (t *missingStateReq) createRespStateFromStateIDs(
	stateIDs gomatrixserverlib.StateIDResponse,
) (*parsedRespState, error) {
	t.haveEventsMutex.Lock()
	defer t.haveEventsMutex.Unlock()

	// create a RespState response using the response to /state_ids as a guide
	respState := parsedRespState{}

	stateEventIDs := stateIDs.GetStateEventIDs()
	authEventIDs := stateIDs.GetAuthEventIDs()
	for i := range stateEventIDs {
		ev, ok := t.haveEvents[stateEventIDs[i]]
		if !ok {
			logrus.Tracef("Missing state event in createRespStateFromStateIDs: %s", stateEventIDs[i])
			continue
		}
		respState.StateEvents = append(respState.StateEvents, ev)
	}
	for i := range authEventIDs {
		ev, ok := t.haveEvents[authEventIDs[i]]
		if !ok {
			logrus.Tracef("Missing auth event in createRespStateFromStateIDs: %s", authEventIDs[i])
			continue
		}
		respState.AuthEvents = append(respState.AuthEvents, ev)
	}
	// We purposefully do not do auth checks on the returned events, as they will still
	// be processed in the exact same way, just as a 'rejected' event
	// TODO: Add a field to HeaderedEvent to indicate if the event is rejected.
	return &respState, nil
}

func (t *missingStateReq) lookupEvent(ctx context.Context, roomVersion gomatrixserverlib.RoomVersion, _, missingEventID string, localFirst bool) (gomatrixserverlib.PDU, error) {
	trace, ctx := internal.StartRegion(ctx, "lookupEvent")
	defer trace.EndRegion()

	// Check if we already know this event can't be found.
	t.unfindableEventsMu.Lock()
	if previous := t.unfindableEvents[missingEventID]; previous != nil {
		t.unfindableEventsMu.Unlock()
		// Wrap the first error so a repeat lookup is classified the same way.
		return nil, fmt.Errorf("event %s previously unfindable, skipping: %w", missingEventID, previous)
	}
	t.unfindableEventsMu.Unlock()

	verImpl, err := gomatrixserverlib.GetRoomVersion(roomVersion)
	if err != nil {
		return nil, err
	}
	var storedPrunedFallback gomatrixserverlib.PDU
	if localFirst {
		// fetch from the roomserver
		events, err := t.db.EventsFromIDs(ctx, t.roomInfo, []string{missingEventID})
		if err != nil {
			t.log.Warnf("Failed to query roomserver for missing event %s: %s - falling back to remote", missingEventID, err)
		} else if len(events) == 1 {
			if eventutil.StoredCopyLooksHashPruned(verImpl, events[0].JSON()) {
				// The database reconstructs hash-pruned rows as Redacted()==false,
				// so verify the stored JSON itself and keep it only as a last resort.
				storedPrunedFallback = events[0].PDU
			} else {
				// A pruned copy is not marked, so that a full one fetched
				// below is still stored.
				t.hadEvent(missingEventID)
				return events[0].PDU, nil
			}
		}
	}
	var event gomatrixserverlib.PDU
	found := false
	var validationError error
	var eventServer spec.ServerName
	allDefinitive := true
	// A copy that looks hash-pruned is only used if no server has a full one.
	var prunedEvent gomatrixserverlib.PDU
	var prunedValidationError error
	var prunedServer spec.ServerName
	// Cap the number of servers to try per event to avoid exhaustively
	// iterating hundreds of servers that don't have the event.
	serversToTry := t.servers
	if len(serversToTry) > maxServersPerEvent {
		serversToTry = serversToTry[:maxServersPerEvent]
	}
serverLoop:
	for _, serverName := range serversToTry {
		// A bad copy from one server must not suppress the event for every
		// server. Remember the failure per server instead.
		if t.inputer.recentlyFailedEvent(missingEventID, serverName) {
			continue
		}
		reqctx, cancel := context.WithTimeout(ctx, time.Second*30) //nolint:mnd
		defer cancel()
		txn, err := t.federation.GetEvent(reqctx, t.virtualHost, serverName, missingEventID)
		if err != nil || len(txn.PDUs) == 0 {
			if !isDefinitiveStateFetchError(err) {
				allDefinitive = false
			}
			t.log.WithError(err).WithField("missing_event_id", missingEventID).Warn("Failed to get missing /event for event ID")
			if errors.Is(err, context.DeadlineExceeded) {
				select {
				case <-reqctx.Done(): // this server took too long
					continue
				case <-ctx.Done(): // the input request timed out
					return nil, context.DeadlineExceeded
				}
			}
			continue
		}
		event, err = verImpl.NewEventFromUntrustedJSON(txn.PDUs[0])
		{
			var e gomatrixserverlib.EventValidationError
			switch {
			case errors.As(err, &e):
				if e.Persistable {
					validationError = e
					found = true
					eventServer = serverName
					break serverLoop
				}
				break serverLoop
			case err == nil:
				if eventutil.LooksHashPruned(txn.PDUs[0], event) {
					// Prefer another server's copy; keep this one as a fallback.
					t.log.WithFields(logrus.Fields{
						"missing_event_id": missingEventID,
						"server_name":      serverName,
					}).Debug("Event from /event looks hash-pruned (redacted with no redaction metadata); preferring a full copy if one is available")
					if prunedEvent == nil {
						prunedEvent = event
						prunedServer = serverName
					}
					continue
				}
				found = true
				eventServer = serverName
				break serverLoop
			default:
				allDefinitive = false
				t.log.WithError(err).WithField("missing_event_id", missingEventID).Warnf("Failed to parse event JSON of event returned from /event")
				continue
			}
		}
	}
	if !found && prunedEvent != nil {
		// Every server returned a pruned copy: store it rather than leave a hole in the DAG.
		event, validationError = prunedEvent, prunedValidationError
		eventServer = prunedServer
		found = true
	}
	if !found && storedPrunedFallback != nil {
		// A local copy is already stored and previously accepted. Preserve the old
		// local-first trust behavior if federation has no better copy.
		return t.cacheAndReturn(storedPrunedFallback), nil
	}
	if !found {
		// Remember that this event is unfindable so we don't retry it
		// within this request.
		t.log.WithField("missing_event_id", missingEventID).Warnf("Failed to get missing /event for event ID from %d server(s)", len(serversToTry))
		notFound := fmt.Errorf("wasn't able to find event via %d server(s)", len(serversToTry))
		if allDefinitive && len(serversToTry) > 0 {
			notFound = fmt.Errorf("%w: %w", errStateDefinitivelyUnavailable, notFound)
		}
		t.unfindableEventsMu.Lock()
		t.unfindableEvents[missingEventID] = notFound
		t.unfindableEventsMu.Unlock()
		return nil, notFound
	}
	if err := verifyFetchedEventSignatures(ctx, event, missingEventID, t.keys, func(roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
		return t.inputer.Queryer.QueryUserIDForSender(ctx, roomID, senderID)
	}); err != nil {
		if storedPrunedFallback != nil {
			// Do not turn an already-stored event into a gap solely because this
			// retry could not fetch signature keys for the remote fallback.
			return t.cacheAndReturn(storedPrunedFallback), nil
		}
		t.log.WithError(err).Warnf("Couldn't validate signature of event %q from /event", missingEventID)
		if ctx.Err() == nil {
			t.inputer.recordFailedEvent(missingEventID, eventServer)
		}
		return nil, err
	}
	return t.cacheAndReturn(event), validationError
}

func verifyFetchedEventSignatures(
	ctx context.Context,
	event gomatrixserverlib.PDU,
	expectedEventID string,
	keys gomatrixserverlib.JSONVerifier,
	userIDForSender spec.UserIDForSender,
) error {
	if err := gomatrixserverlib.VerifyEventSignatures(ctx, event, keys, userIDForSender); err != nil {
		// Do not call event.EventID() here. Signature verification can fail because
		// malformed event JSON cannot be redacted, and EventID() redacts the same
		// JSON when calculating reference-hash event IDs.
		return verifySigError{expectedEventID, err}
	}
	return nil
}

func checkAllowedByState(e gomatrixserverlib.PDU, stateEvents []gomatrixserverlib.PDU, userIDForSender spec.UserIDForSender) error {
	authUsingState, _ := gomatrixserverlib.NewAuthEvents(nil)
	for i := range stateEvents {
		err := authUsingState.AddEvent(stateEvents[i])
		if err != nil {
			return err
		}
	}
	return gomatrixserverlib.Allowed(e, authUsingState, userIDForSender)
}

func (t *missingStateReq) hadEvent(eventID string) {
	t.hadEventsMutex.Lock()
	defer t.hadEventsMutex.Unlock()
	t.hadEvents[eventID] = true
}

type verifySigError struct {
	eventID string
	err     error
}
type missingPrevEventsError struct {
	eventID string
	err     error
}

func (e verifySigError) Error() string {
	return fmt.Sprintf("unable to verify signature of event %q: %s", e.eventID, e.err)
}

func (e missingPrevEventsError) Error() string {
	return fmt.Sprintf("unable to get prev_events for event %q: %s", e.eventID, e.err)
}

func (e missingPrevEventsError) Unwrap() error {
	return e.err
}
