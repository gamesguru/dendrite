// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/getsentry/sentry-go"
	"github.com/nats-io/nats.go"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"

	zendriteInternal "codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/fulltext"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
	"codefloe.com/pat-s/zendrite/syncapi/internal"
	"codefloe.com/pat-s/zendrite/syncapi/notifier"
	"codefloe.com/pat-s/zendrite/syncapi/producers"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/syncapi/storage/tables"
	"codefloe.com/pat-s/zendrite/syncapi/streams"
	"codefloe.com/pat-s/zendrite/syncapi/synctypes"
	"codefloe.com/pat-s/zendrite/syncapi/types"
)

// largeStateUpdate is the number of state changes from which a room event's
// processing is logged with its timings. The consumer is serial, so such an
// event holds up every later event, including those of unrelated rooms.
const largeStateUpdate = 1000

// OutputRoomEventConsumer consumes events that originated in the room server.
type OutputRoomEventConsumer struct {
	ctx             context.Context
	process         *process.ProcessContext
	cfg             *config.SyncAPI
	rsAPI           api.SyncRoomserverAPI
	jetstream       nats.JetStreamContext
	nats            *nats.Conn
	durable         string
	topic           string
	visibilityTopic string
	db              storage.Database
	pduStream       streams.StreamProvider
	inviteStream    streams.StreamProvider
	stickyStream    streams.StreamProvider
	notifier        *notifier.Notifier
	fts             fulltext.Indexer
	asProducer      *producers.AppserviceEventProducer
	pushProducer    *producers.PushEventProducer
	metadataQueuer  internal.RoomMetadataQueuer
}

// NewOutputRoomEventConsumer creates a new OutputRoomEventConsumer. Call Start() to begin consuming from room servers.
func NewOutputRoomEventConsumer(
	process *process.ProcessContext,
	cfg *config.SyncAPI,
	js nats.JetStreamContext,
	natsClient *nats.Conn,
	store storage.Database,
	notifier *notifier.Notifier,
	pduStream streams.StreamProvider,
	inviteStream streams.StreamProvider,
	stickyStream streams.StreamProvider,
	rsAPI api.SyncRoomserverAPI,
	fts fulltext.Indexer,
	asProducer *producers.AppserviceEventProducer,
	pushProducer *producers.PushEventProducer,
) *OutputRoomEventConsumer {
	return &OutputRoomEventConsumer{
		ctx:             process.Context(),
		process:         process,
		cfg:             cfg,
		jetstream:       js,
		nats:            natsClient,
		topic:           cfg.Matrix.JetStream.Prefixed(jetstream.OutputRoomEvent),
		visibilityTopic: cfg.Matrix.JetStream.Prefixed(jetstream.RequestEventVisibility),
		durable:         cfg.Matrix.JetStream.Durable("SyncAPIRoomServerConsumer"),
		db:              store,
		notifier:        notifier,
		pduStream:       pduStream,
		inviteStream:    inviteStream,
		stickyStream:    stickyStream,
		rsAPI:           rsAPI,
		fts:             fts,
		asProducer:      asProducer,
		pushProducer:    pushProducer,
	}
}

// Start consuming from room servers.
func (s *OutputRoomEventConsumer) Start() error {
	if s.nats != nil && s.visibilityTopic != "" {
		if _, err := s.nats.Subscribe(s.visibilityTopic, s.onWaitForEvent); err != nil {
			return err
		}
	}
	return jetstream.JetStreamConsumer(
		s.ctx, s.jetstream, s.topic, s.durable, 1,
		s.onMessage, nats.DeliverAll(), nats.ManualAck(),
	)
}

// onWaitForEvent answers a federation join that is waiting for the sync API to
// project its accepted event. The join itself is already committed, so a
// timeout is reported to the caller as a warning rather than as a failed join.
func (s *OutputRoomEventConsumer) onWaitForEvent(msg *nats.Msg) {
	if s.process == nil {
		return
	}
	s.process.Go(func() {
		response := &nats.Msg{Header: nats.Header{}}
		eventID := msg.Header.Get(jetstream.EventID)
		if eventID == "" {
			response.Header.Set("error", "missing event ID")
		} else if !internal.WaitForTopologyEvent(s.ctx, eventID, s.eventPositionInTopology) {
			response.Header.Set("error", "event not visible before timeout")
		}
		if err := msg.RespondMsg(response); err != nil {
			log.WithError(err).WithField("event_id", eventID).Warn("failed to answer event-visibility request")
		}
	})
}

func (s *OutputRoomEventConsumer) eventPositionInTopology(ctx context.Context, eventID string) error {
	snapshot, err := s.db.NewDatabaseSnapshot(ctx)
	if err != nil {
		return err
	}
	defer snapshot.Rollback() //nolint:errcheck
	position, err := snapshot.EventPositionInTopology(ctx, eventID)
	if err != nil {
		return err
	}
	// Incremental sync reads only up to the notifier's position, which
	// advances after the event is written.
	if position.PDUPosition > s.notifier.CurrentPosition().PDUPosition {
		return sql.ErrNoRows
	}
	return nil
}

// SetMetadataQueuer sets the room metadata queuer for notifying the worker of state changes.
// This is called after construction to set up the optional Phase 12 optimization.
func (s *OutputRoomEventConsumer) SetMetadataQueuer(queuer internal.RoomMetadataQueuer) {
	s.metadataQueuer = queuer
}

// onMessage is called when the sync server receives a new event from the room server output log.
// It is not safe for this function to be called from multiple goroutines, or else the
// sync stream position may race and be incorrectly calculated.
// It expects a nonempty batch and processes its first message. The return value
// tells the consumer whether to acknowledge it; false requests redelivery,
// including after an invite write, push publication, or retirement fails.
func (s *OutputRoomEventConsumer) onMessage(ctx context.Context, msgs []*nats.Msg) bool {
	msg := msgs[0] // Guaranteed to exist if onMessage is called
	// Parse out the event JSON
	var err error
	var output api.OutputEvent
	if err = json.Unmarshal(msg.Data, &output); err != nil {
		// If the message was invalid, log it and move on to the next message in the stream
		log.WithError(err).Errorf("roomserver output log: message parse failure")
		return true
	}

	switch output.Type {
	case api.OutputTypeNewRoomEvent:
		// Ignore redaction events. We will add them to the database when they are
		// validated (when we receive OutputTypeRedactedEvent)
		event := output.NewRoomEvent.Event
		if event.Type() == spec.MRoomRedaction && event.StateKey() == nil {
			// in the special case where the event redacts itself, just pass the message through because
			// we will never see the other part of the pair
			if event.Redacts() != event.EventID() {
				// Application services receive redactions as they arrive,
				// like any other event. NAK on failure, or the redaction is
				// never delivered.
				if s.asProducer != nil {
					if err = s.asProducer.ProduceRoomEvents(msg); err != nil {
						log.WithError(err).Warn("failed to produce OutputAppserviceEvent")
						return false
					}
				}
				// syncapi stores the redaction only once it is validated, but
				// userapi still needs it now: it keeps a notification-less
				// record so that read receipts pointing at a redaction resolve.
				if s.producePushEvent(msg) != nil {
					return false
				}
				return true
			}
		}
		err = s.onNewRoomEvent(s.ctx, *output.NewRoomEvent) //nolint:contextcheck
		if err == nil {
			// Assign publish failures to err so that the roomserver message is
			// NAKed and redelivered. Acking here would drop the appservice
			// event or the push notification permanently.
			if s.asProducer != nil {
				if prodErr := s.asProducer.ProduceRoomEvents(msg); prodErr != nil {
					log.WithError(prodErr).Warn("failed to produce OutputAppserviceEvent")
					err = prodErr
				}
			}
			// WriteEvent has committed the event's topology position. Carry it
			// to userapi so notification ordering doesn't have to reconstruct
			// the position by walking the event's entire ancestry. Do this after
			// publishing to appservices, which should receive the original event.
			if s.pushProducer != nil {
				s.setNotificationDepthHeader(ctx, msg, output.NewRoomEvent.Event.EventID())
			}
			if prodErr := s.producePushEvent(msg); prodErr != nil {
				err = prodErr
			}
		}
	case api.OutputTypeOldRoomEvent:
		err = s.onOldRoomEvent(s.ctx, *output.OldRoomEvent) //nolint:contextcheck
	case api.OutputTypeNewInviteEvent:
		// Publish only once the invite is persisted, so the device is never
		// woken for an invite that /sync cannot yet return. AddInviteEvent is
		// idempotent, so NAKing a failed write or publish and redelivering it
		// cannot insert a duplicate invite.
		active, inviteErr := s.onNewInviteEvent(s.ctx, *output.NewInviteEvent) //nolint:contextcheck
		err = inviteErr
		if err == nil && active {
			err = s.producePushEvent(msg)
		}
	case api.OutputTypeRetireInviteEvent:
		err = s.onRetireInviteEvent(s.ctx, *output.RetireInviteEvent) //nolint:contextcheck
	case api.OutputTypeNewKnockEvent:
		// Knocks are stored like invites but never pushed: the user sent it.
		_, err = s.addPendingMembershipEvent(s.ctx, output.NewKnockEvent.Event) //nolint:contextcheck
	case api.OutputTypeNewPeek:
		s.onNewPeek(s.ctx, *output.NewPeek) //nolint:contextcheck
	case api.OutputTypeRetirePeek:
		s.onRetirePeek(s.ctx, *output.RetirePeek) //nolint:contextcheck
	case api.OutputTypeRedactedEvent:
		err = s.onRedactEvent(s.ctx, *output.RedactedEvent) //nolint:contextcheck
	case api.OutputTypePurgeRoom:
		err = s.onPurgeRoom(s.ctx, *output.PurgeRoom) //nolint:contextcheck
		if err != nil {
			log.WithField("room_id", output.PurgeRoom.RoomID).WithError(err).Error("Failed to purge room from sync API")
			return true // non-fatal, as otherwise we end up in a loop of trying to purge the room
		}
	case api.OutputTypeRepairedState:
		err = s.onRepairedState(s.ctx, *output.RepairedState, jetstream.Redelivered(msg)) //nolint:contextcheck
	case api.OutputTypeUnPartialStatedRoom:
		err = s.onUnPartialStatedRoom(s.ctx, *output.UnPartialStatedRoom) //nolint:contextcheck
	case api.OutputTypeRejectedEvents:
		err = s.onRejectedEvents(s.ctx, *output.RejectedEvents) //nolint:contextcheck
		if err == nil {
			// userapi keeps its own per-event notification rows, so it has to
			// see the rejection too. Publish only after syncapi has committed.
			err = s.producePushEvent(msg)
		}
	default:
		log.WithField("type", output.Type).Debug(
			"roomserver output log: ignoring unknown output type",
		)
	}
	if err != nil {
		if errors.As(err, new(base64.CorruptInputError)) {
			// no matter how often we retry this event, we will always get this error, discard the event
			return true
		}
		log.WithFields(log.Fields{
			"type": output.Type,
		}).WithError(err).Error("roomserver output log: failed to process event")
		sentry.CaptureException(err)
		return false
	}

	return true
}

// setNotificationDepthHeader adds the event's stored topological depth to msg.
// It is best effort, and releases its snapshot before returning so that none is
// held open while the push event is published.
func (s *OutputRoomEventConsumer) setNotificationDepthHeader(ctx context.Context, msg *nats.Msg, eventID string) {
	snapshot, err := s.db.NewDatabaseSnapshot(ctx)
	if err != nil {
		log.WithError(err).WithField("event_id", eventID).
			Warn("failed to open topology snapshot for push event; userapi will resolve it")
		return
	}
	defer snapshot.Rollback() //nolint:errcheck
	topology, err := snapshot.EventPositionInTopology(ctx, eventID)
	if err != nil {
		log.WithError(err).WithField("event_id", eventID).
			Warn("failed to read stored topology position for push event; userapi will resolve it")
		return
	}
	if msg.Header == nil {
		msg.Header = nats.Header{}
	}
	msg.Header.Set(producers.NotificationRoomDepthHeader, strconv.FormatInt(int64(topology.Depth), 10))
}

// producePushEvent republishes the raw roomserver message on the push topic so
// that userapi can consume it. A publish failure is returned rather than
// swallowed: the caller must NAK, otherwise the push notification is lost.
func (s *OutputRoomEventConsumer) producePushEvent(msg *nats.Msg) error {
	if s.pushProducer == nil {
		return nil
	}
	if err := s.pushProducer.ProduceRoomEvents(msg); err != nil {
		log.WithError(err).Warn("failed to produce OutputPushEvent")
		return err
	}
	return nil
}

// newInvitePushMsg wraps an invite embedded in a repaired-state output as the
// standalone invite output userapi consumes. The repaired-state envelope must
// not be forwarded unchanged: userapi would ignore it.
func newInvitePushMsg(roomID string, invite *api.OutputNewInviteEvent) (*nats.Msg, error) {
	data, err := json.Marshal(api.OutputEvent{
		Type:           api.OutputTypeNewInviteEvent,
		NewInviteEvent: invite,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal repaired invite output: %w", err)
	}
	msg := &nats.Msg{Header: nats.Header{}, Data: data}
	msg.Header.Set(jetstream.RoomEventType, string(api.OutputTypeNewInviteEvent))
	msg.Header.Set(jetstream.RoomID, roomID)
	return msg, nil
}

// rewriteAsStateDelta turns an event that rewrites a room's state into the
// difference from the state the sync API already has for the room, if any.
// The event's state change is written to the stream, and incremental syncs
// load every state event it lists: with the full state of a large room, that
// made each such event cost a sync the whole room state, again and again,
// although almost none of it had changed.
func (s *OutputRoomEventConsumer) rewriteAsStateDelta(ctx context.Context, msg *api.OutputNewRoomEvent) error {
	current, err := s.db.CurrentStateEventIDs(ctx, msg.Event.RoomID().String())
	if err != nil {
		return fmt.Errorf("s.db.CurrentStateEventIDs: %w", err)
	}
	if len(current) == 0 {
		// Nothing to compare with, as on a federated join: keep the rewrite.
		return nil
	}
	have := make(map[string]bool, len(current))
	for _, eventID := range current {
		have[eventID] = true
	}
	next := make(map[string]bool, len(msg.AddsStateEventIDs))
	adds := make([]string, 0)
	for _, eventID := range msg.AddsStateEventIDs {
		next[eventID] = true
		if !have[eventID] {
			adds = append(adds, eventID)
		}
	}
	removes := make([]string, 0)
	for _, eventID := range current {
		if !next[eventID] {
			removes = append(removes, eventID)
		}
	}
	log.WithFields(log.Fields{
		"room_id":    msg.Event.RoomID().String(),
		"event_id":   msg.Event.EventID(),
		"rewrites":   len(msg.AddsStateEventIDs),
		"adds_state": len(adds),
		"removes":    len(removes),
	}).Debug("Writing a state rewrite as the difference from the current sync API state")
	msg.AddsStateEventIDs = adds
	msg.RemovesStateEventIDs = removes
	msg.RewritesState = false
	return nil
}

func (s *OutputRoomEventConsumer) onRedactEvent(
	ctx context.Context, msg api.OutputRedactedEvent,
) error {
	err := s.db.RedactEvent(ctx, msg.RedactedEventID, msg.RedactedBecause, s.rsAPI)
	if err != nil {
		log.WithError(err).Error("RedactEvent error'd")
		return err
	}

	if err = s.db.RedactRelations(ctx, msg.RedactedBecause.RoomID().String(), msg.RedactedEventID); err != nil {
		log.WithFields(log.Fields{
			"room_id":           msg.RedactedBecause.RoomID().String(),
			"event_id":          msg.RedactedBecause.EventID(),
			"redacted_event_id": msg.RedactedEventID,
		}).WithError(err).Warn("Failed to redact relations")
		return err
	}

	// fake a room event so we notify clients about the redaction, as if it were
	// a normal event.
	return s.onNewRoomEvent(ctx, api.OutputNewRoomEvent{
		Event: msg.RedactedBecause,
	})
}

func (s *OutputRoomEventConsumer) onNewRoomEvent(
	ctx context.Context, msg api.OutputNewRoomEvent,
) error {
	ev := msg.Event

	// Create a root span for tracing message handling
	trace, ctx := zendriteInternal.StartTask(ctx, "SyncAPI.onNewRoomEvent")
	defer trace.EndTask()
	trace.SetTag("room_id", ev.RoomID().String())
	trace.SetTag("event_id", ev.EventID())
	trace.SetTag("event_type", ev.Type())
	if ev.StateKey() != nil {
		trace.SetTag("state_key", *ev.StateKey())
	}

	started := time.Now()
	if msg.RewritesState {
		if err := s.rewriteAsStateDelta(ctx, &msg); err != nil {
			return err
		}
	}
	addsStateEvents, missingEventIDs := msg.NeededStateEventIDs()

	// Work out the list of events we need to find out about. Either
	// they will be the event supplied in the request, we will find it
	// in the sync API database or we'll need to ask the roomserver.
	knownEventIDs := make(map[string]bool, len(msg.AddsStateEventIDs))
	for _, eventID := range missingEventIDs {
		knownEventIDs[eventID] = false
	}

	// Look the events up in the database. If we know them, add them into
	// the set of adds state events.
	if len(missingEventIDs) > 0 {
		alreadyKnown, err := s.db.Events(ctx, missingEventIDs)
		if err != nil {
			return fmt.Errorf("s.db.Events: %w", err)
		}
		for _, knownEvent := range alreadyKnown {
			knownEventIDs[knownEvent.EventID()] = true
			addsStateEvents = append(addsStateEvents, knownEvent)
		}
	}

	// Now work out if there are any remaining events we don't know. For
	// these we will need to ask the roomserver for help.
	missingEventIDs = missingEventIDs[:0]
	for eventID, known := range knownEventIDs {
		if !known {
			missingEventIDs = append(missingEventIDs, eventID)
		}
	}

	// Ask the roomserver and add in the rest of the results into the set.
	// Finally, work out if there are any more events missing.
	if len(missingEventIDs) > 0 {
		eventsReq := &api.QueryEventsByIDRequest{
			RoomID:   ev.RoomID().String(),
			EventIDs: missingEventIDs,
		}
		eventsRes := &api.QueryEventsByIDResponse{}
		if err := s.rsAPI.QueryEventsByID(ctx, eventsReq, eventsRes); err != nil {
			return fmt.Errorf("s.rsAPI.QueryEventsByID: %w", err)
		}
		for _, event := range eventsRes.Events {
			addsStateEvents = append(addsStateEvents, event)
			knownEventIDs[event.EventID()] = true
		}

		// This should never happen because this would imply that the
		// roomserver has sent us adds_state_event_ids for events that it
		// also doesn't know about, but let's just be sure.
		for eventID, found := range knownEventIDs {
			if !found {
				return fmt.Errorf("event %s is missing", eventID)
			}
		}
	}

	err := s.updateStateEvents(ctx, append([]*rstypes.HeaderedEvent{ev}, addsStateEvents...))
	if err != nil {
		return err
	}
	prepared := time.Now()

	if msg.RewritesState {
		// A RewritesState event replaces the room's entire current state in the
		// sync API: purge, then repopulate from AddsStateEventIDs below. This is
		// legitimate for federated joins, partial-state joins (which carry the
		// small partial member set until the background resync repopulates the
		// full one) and admin state downloads. Log it at debug with the resulting
		// member count so a suspicious rewrite (e.g. a stale small state landing
		// after a resync) remains traceable without adding noise (issue #247).
		memberAdds := 0
		for _, se := range addsStateEvents {
			if se.Type() == "m.room.member" {
				memberAdds++
			}
		}
		log.WithFields(log.Fields{
			"room_id":     ev.RoomID().String(),
			"event_id":    ev.EventID(),
			"event_type":  ev.Type(),
			"adds_state":  len(msg.AddsStateEventIDs),
			"member_adds": memberAdds,
			"trace":       "current_state_rewrite",
		}).Debug("Rewriting sync API current room state (purge + repopulate)")
		if err = s.db.PurgeRoomState(ctx, ev.RoomID().String()); err != nil {
			return fmt.Errorf("s.db.PurgeRoom: %w", err)
		}
	}

	userID, err := s.rsAPI.QueryUserIDForSender(ctx, ev.RoomID(), ev.SenderID())
	if err != nil {
		return err
	}

	ev.UserID = *userID

	// Retry a write that failed only because the database was unreachable,
	// such as during a PostgreSQL failover. Refusing the message would let
	// later room events overtake it, and crashing to retry it costs an HA
	// leadership change. WriteEvent is one transaction with idempotent
	// inserts, so repeating it is safe.
	writeStarted := time.Now()
	var pduPos types.StreamPosition
	err = sqlutil.RetryTransient(ctx, "sync API write of "+ev.EventID(), func() (err error) {
		noBackfill, err := s.rejectedPrevEventIDs(ctx, ev)
		if err != nil {
			return err
		}
		pduPos, err = s.db.WriteEvent(ctx, ev, addsStateEvents, msg.AddsStateEventIDs, msg.RemovesStateEventIDs, msg.TransactionID, excludeNewEventFromSync(&msg), msg.HistoryVisibility, noBackfill...)
		return err
	})
	if err != nil {
		if ctx.Err() != nil {
			// Shutting down: the transaction was rolled back, so leave the
			// message for redelivery.
			return fmt.Errorf("write new event %s: %w", ev.EventID(), err)
		}
		if errors.Is(err, types.ErrStoreRelation) {
			// Nothing was written, so redelivery can try again, as it did
			// when the relation was stored after the event.
			log.WithField("event_id", ev.EventID()).WithError(err).Warn("Failed to store relation with event")
			return fmt.Errorf("write new event %s: %w", ev.EventID(), err)
		}
		if errors.Is(err, types.ErrPrevEventLookup) {
			// Nothing was written, so redelivery recalculates the prev events
			// to purge instead of leaving a false marker behind.
			log.WithField("event_id", ev.EventID()).WithError(err).Warn("Failed to look up the prev events of the event, returning it for redelivery")
			return fmt.Errorf("write new event %s: %w", ev.EventID(), err)
		}
		// panic rather than continue with an inconsistent database
		log.WithFields(log.Fields{
			"event_id":   ev.EventID(),
			"event":      string(ev.JSON()),
			log.ErrorKey: err,
			"add":        msg.AddsStateEventIDs,
			"del":        msg.RemovesStateEventIDs,
		}).Panicf("roomserver output log: write new event failure")
		return nil
	}
	if len(msg.AddsStateEventIDs)+len(msg.RemovesStateEventIDs) >= largeStateUpdate {
		log.WithFields(log.Fields{
			"room_id":        ev.RoomID().String(),
			"event_id":       ev.EventID(),
			"adds_state":     len(msg.AddsStateEventIDs),
			"removes_state":  len(msg.RemovesStateEventIDs),
			"rewrites_state": msg.RewritesState,
			"prepare":        prepared.Sub(started).String(),
			"write":          time.Since(writeStarted).String(),
		}).Info("Wrote a large sync API state update")
	}
	stickyPos, err := s.writeStickyEvent(ctx, ev, started)
	if err != nil {
		return err
	}
	if err = s.writeFTS(ev, pduPos); err != nil {
		if s.cfg.Matrix.HA.Enabled {
			return err
		}
		log.WithFields(log.Fields{
			"event_id": ev.EventID(),
			"type":     ev.Type(),
		}).WithError(err).Warn("failed to index fulltext element")
	}

	if pduPos, err = s.notifyJoinedPeeks(ctx, ev, pduPos); err != nil {
		log.WithError(err).Errorf("Failed to notifyJoinedPeeks for PDU pos %d", pduPos)
		return err
	}

	// Queue room for metadata recalculation if this is a relevant state event
	s.queueRoomMetadataUpdate(ev, pduPos)

	// Add tracing for the notification step
	trace.SetTag("pdu_position", pduPos)
	notifyRegion, _ := zendriteInternal.StartRegion(ctx, "NotifySyncClients")
	notifyRegion.SetTag("pdu_position", pduPos)
	s.pduStream.Advance(pduPos)
	s.advanceSticky(stickyPos)
	s.notifier.OnNewEvent(ctx, ev, ev.RoomID().String(), nil, types.StreamingToken{PDUPosition: pduPos, StickyPosition: stickyPos})
	notifyRegion.EndRegion()

	return nil
}

func (s *OutputRoomEventConsumer) onOldRoomEvent(
	ctx context.Context, msg api.OutputOldRoomEvent,
) error {
	ev := msg.Event
	received := time.Now()

	// Old state events are kept out of the sync timeline so that history and
	// resynced state do not reach clients as if they had just happened, which
	// would make them think a user had just joined or left. A state event
	// fetched to fill a gap while processing a live event did happen while we
	// were in the room, so it is delivered unless something newer already holds
	// its state key; see excludeOldEventFromSync.

	userID, err := s.rsAPI.QueryUserIDForSender(ctx, ev.RoomID(), ev.SenderID())
	if err != nil {
		return err
	}
	ev.UserID = *userID

	// A historical state event needs prev_content from the state before it, as
	// the live path sets it from the state it replaces. This runs once, ahead of
	// the retried write, and is best effort: failing to find the predecessor
	// must not stop the event being stored.
	internal.SetHistoricalPrevState(ctx, s.rsAPI, ev)

	if err := s.resolveOldEventStateKey(ctx, ev); err != nil {
		return fmt.Errorf("resolve old event %s state key: %w", ev.EventID(), err)
	}
	classifier := func(ctx context.Context, state tables.EventStateReader) (bool, error) {
		return excludeOldEventFromSync(ctx, state, ev)
	}
	var pduPos types.StreamPosition
	// Retried in place, as for new events.
	err = sqlutil.RetryTransient(ctx, "sync API write of "+ev.EventID(), func() (err error) {
		noBackfill, err := s.rejectedPrevEventIDs(ctx, ev)
		if err != nil {
			return err
		}
		pduPos, err = s.db.WriteOldEvent(ctx, ev, msg.HistoryVisibility, classifier, noBackfill...)
		return err
	})
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("write old event %s: %w", ev.EventID(), err)
		}
		if errors.Is(err, types.ErrStoreRelation) {
			// Nothing was written, so redelivery can try again, as it did
			// when the relation was stored after the event.
			log.WithField("event_id", ev.EventID()).WithError(err).Warn("Failed to store relation with event")
			return fmt.Errorf("write old event %s: %w", ev.EventID(), err)
		}
		if errors.Is(err, types.ErrPrevEventLookup) {
			// Nothing was written, so redelivery recalculates the prev events
			// to purge instead of leaving a false marker behind.
			log.WithField("event_id", ev.EventID()).WithError(err).Warn("Failed to look up the prev events of the event, returning it for redelivery")
			return fmt.Errorf("write old event %s: %w", ev.EventID(), err)
		}
		if errors.Is(err, tables.ErrEventSyncClassification) {
			// The transaction rolled back, so redelivery classifies again
			// against a fresh topology instead of guessing an exclusion.
			return fmt.Errorf("write old event %s: %w", ev.EventID(), err)
		}
		// panic rather than continue with an inconsistent database
		log.WithFields(log.Fields{
			"event_id":   ev.EventID(),
			"event":      string(ev.JSON()),
			log.ErrorKey: err,
		}).Panicf("roomserver output log: write old event failure")
		return nil
	}

	// Old state events are kept from sync, so they are not delivered as
	// sticky events either.
	var stickyPos types.StreamPosition
	if ev.StateKey() == nil {
		if stickyPos, err = s.writeStickyEvent(ctx, ev, received); err != nil {
			return err
		}
	}

	if err = s.writeFTS(ev, pduPos); err != nil {
		if s.cfg.Matrix.HA.Enabled {
			return err
		}
		log.WithFields(log.Fields{
			"event_id": ev.EventID(),
			"type":     ev.Type(),
		}).WithError(err).Warn("failed to index fulltext element")
	}

	if pduPos, err = s.notifyJoinedPeeks(ctx, ev, pduPos); err != nil {
		log.WithError(err).Errorf("Failed to notifyJoinedPeeks for PDU pos %d", pduPos)
		return err
	}

	// Queue room for metadata recalculation if this is a relevant state event
	s.queueRoomMetadataUpdate(ev, pduPos)

	s.pduStream.Advance(pduPos)
	s.advanceSticky(stickyPos)
	s.notifier.OnNewEvent(ctx, ev, ev.RoomID().String(), nil, types.StreamingToken{PDUPosition: pduPos, StickyPosition: stickyPos})

	return nil
}

type oldEventState = tables.EventStateReader

// excludeNewEventFromSync reports whether a state event that arrived as new is
// really history. A live state event becomes a forward extremity of the room,
// so it is among the latest events. One stored after a descendant already is
// (a create fetched after the join that depends on it, a late parent) has a
// recent stream position but belongs in the past, and clients must not see it
// as new activity. A forked event from a lagging server is still a forward
// extremity, so it is delivered. Timeline events are always delivered.
func excludeNewEventFromSync(msg *api.OutputNewRoomEvent) bool {
	if msg.Event.StateKey() == nil || len(msg.LatestEventIDs) == 0 {
		return false
	}
	return !slices.Contains(msg.LatestEventIDs, msg.Event.EventID())
}

// resolveOldEventStateKey translates pseudo-ID state keys before the old event
// write. Classification itself runs inside WriteOldEvent's serialized txn.
// All state event types are resolved to match updateStateEvents; keys that are
// already user IDs or are not valid base64 pseudo-IDs are left alone.
func (s *OutputRoomEventConsumer) resolveOldEventStateKey(ctx context.Context, ev *rstypes.HeaderedEvent) error {
	if ev.StateKey() == nil || ev.Version() != gomatrixserverlib.RoomVersionPseudoIDs {
		return nil
	}
	if ev.StateKeyResolved == nil {
		stateKey := *ev.StateKey()
		// An ordinary user-ID state key is already in the format used by the
		// sync current-state table. Only pseudo-ID keys need translating.
		if stateKey != "" {
			if _, err := spec.NewUserID(stateKey, true); err != nil {
				// Only pseudo-ID keys need translating. An arbitrary state key
				// that is not a base64 public key stays unresolved, matching
				// updateStateEvents' best-effort behavior.
				var pseudoID spec.Base64Bytes
				if decodeErr := pseudoID.Decode(stateKey); decodeErr != nil {
					return nil
				}
				userID, err := s.rsAPI.QueryUserIDForSender(ctx, ev.RoomID(), spec.SenderID(stateKey))
				if err != nil {
					// A transient lookup failure must not store the event with an
					// unresolved state key; NAK so it is retried with fresh state
					// instead of being written permanently.
					return err
				}
				if userID != nil {
					resolved := userID.String()
					ev.StateKeyResolved = &resolved
				}
			}
		}
	}
	return nil
}

// excludeOldEventFromSync reports whether an old event must stay out of the
// sync timeline.
//
//   - A timeline (non-state) event is delivered, as it always has been.
//   - m.room.create is kept out: it is the start of the room, never news.
//   - A state event below the room's live start is history or bulk state, such
//     as the state the room had when we joined or backfill, so it is kept out.
//     The live start is the topological position of the first delivered,
//     non-create state event, so it is causal, not a remote timestamp. This
//     classification is independent of whether the event arrived through gap
//     fill or resync.
//   - Any other old state event is in the room's live DAG region, however it
//     arrived (a gap-fill, a late parent, a resync), so it is delivered unless
//     the current state for its key already holds an event at the same depth
//     or deeper. Delivering a superseded or concurrent event could make a
//     client apply an older change over a newer one. Depth is only a proxy for
//     state resolution: concurrent branches can share a depth, and then the
//     candidate is suppressed. That is the conservative choice, and the next
//     live state event corrects sync's row if it ever guesses wrong.
func excludeOldEventFromSync(ctx context.Context, state oldEventState, ev *rstypes.HeaderedEvent) (bool, error) {
	if ev.StateKey() == nil {
		return false, nil
	}
	if state == nil || ev.Type() == spec.MRoomCreate {
		return true, nil
	}
	liveStart, ok, err := state.RoomLiveStartPosition(ctx, ev.RoomID().String())
	if err != nil {
		return false, fmt.Errorf("read live start to classify old state event %s: %w", ev.EventID(), err)
	}
	// With nothing delivered yet, every old event predates the room's live
	// part, and one below the live start is history.
	if !ok {
		return true, nil
	}
	// Compare the position InsertEventInTopology will store, not the raw
	// claimed depth: a late parent lifts its children above it, and using
	// the raw depth would keep such an event hidden even though it sorts
	// above the live start.
	pos, err := state.ProspectiveEventPosition(ctx, ev)
	if err != nil {
		return false, fmt.Errorf("read stored parents to classify old state event %s: %w", ev.EventID(), err)
	}
	if pos < liveStart {
		return true, nil
	}
	stateKey := *ev.StateKey()
	if ev.StateKeyResolved != nil {
		stateKey = *ev.StateKeyResolved
	}
	current, err := state.GetStateEvent(ctx, ev.RoomID().String(), ev.Type(), stateKey)
	if err != nil {
		return false, fmt.Errorf("read current state to classify old state event %s: %w", ev.EventID(), err)
	}
	if current == nil {
		return false, nil
	}
	if current.EventID() == ev.EventID() {
		return false, nil
	}
	// A different row does not by itself mean this candidate lost state
	// resolution: for a gap-filled event sync's current-state row can still be
	// its older predecessor. Suppress only when the current row is at least as
	// deep. Arrival path does not change this, so there is no gap-fill case.
	return current.Depth() >= ev.Depth(), nil
}

// writeStickyEvent adds an event that is an unexpired MSC4354 sticky event to
// the sticky events stream, and returns its position there. It returns 0 for
// any other event. The sticky period
// starts when the event was received, unless its origin_server_ts is earlier.
func (s *OutputRoomEventConsumer) writeStickyEvent(
	ctx context.Context, ev *rstypes.HeaderedEvent, received time.Time,
) (types.StreamPosition, error) {
	now := time.Now()
	if !ev.IsSticky(now, received) {
		return 0, nil
	}
	expiresAt := spec.AsTimestamp(ev.StickyEndTime(received))
	var pos types.StreamPosition
	err := sqlutil.RetryTransient(ctx, "sync API sticky event write of "+ev.EventID(), func() (err error) {
		pos, err = s.db.InsertStickyEvent(ctx, ev.RoomID().String(), ev.EventID(), ev.UserID.String(), expiresAt, spec.AsTimestamp(now))
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("write sticky event %s: %w", ev.EventID(), err)
	}
	return pos, nil
}

// advanceSticky moves the sticky events stream on to pos, if there is one.
func (s *OutputRoomEventConsumer) advanceSticky(pos types.StreamPosition) {
	if pos > 0 && s.stickyStream != nil {
		s.stickyStream.Advance(pos)
	}
}

func (s *OutputRoomEventConsumer) notifyJoinedPeeks(ctx context.Context, ev *rstypes.HeaderedEvent, sp types.StreamPosition) (types.StreamPosition, error) {
	if ev.Type() != spec.MRoomMember {
		return sp, nil
	}
	membership, err := ev.Membership()
	if err != nil {
		return sp, fmt.Errorf("ev.Membership: %w", err)
	}
	// TODO: check that it's a join and not a profile change (means unmarshalling prev_content)
	if membership == spec.Join {
		// check it's a local join
		if ev.StateKey() == nil {
			return sp, fmt.Errorf("unexpected nil state_key")
		}

		userID, err := s.rsAPI.QueryUserIDForSender(ctx, ev.RoomID(), spec.SenderID(*ev.StateKey()))
		if err != nil || userID == nil {
			return sp, fmt.Errorf("failed getting userID for sender: %w", err)
		}
		if !s.cfg.Matrix.IsLocalServerName(userID.Domain()) {
			return sp, nil
		}

		// cancel any peeks for it
		peekSP, peekErr := s.db.DeletePeeks(ctx, ev.RoomID().String(), *ev.StateKey())
		if peekErr != nil {
			return sp, fmt.Errorf("s.db.DeletePeeks: %w", peekErr)
		}
		if peekSP > 0 {
			sp = peekSP
		}
	}
	return sp, nil
}

// onNewInviteEvent reports whether the invite remains active after it is
// durably stored. The caller NAKs on error; storing an invite is idempotent.
func (s *OutputRoomEventConsumer) onNewInviteEvent(
	ctx context.Context, msg api.OutputNewInviteEvent,
) (bool, error) {
	return s.addPendingMembershipEvent(ctx, msg.Event)
}

// addPendingMembershipEvent stores an invite or knock for a local user in the
// invites table, which backs both rooms.invite and rooms.knock in /sync.
func (s *OutputRoomEventConsumer) addPendingMembershipEvent(
	ctx context.Context, event *rstypes.HeaderedEvent,
) (bool, error) {
	if event.StateKey() == nil {
		return false, nil
	}

	userID, err := s.rsAPI.QueryUserIDForSender(ctx, event.RoomID(), spec.SenderID(*event.StateKey()))
	if err != nil {
		return false, err
	}
	if userID == nil {
		return false, nil
	}
	if !s.cfg.Matrix.IsLocalServerName(userID.Domain()) {
		return false, nil
	}

	event.UserID = *userID

	pduPos, active, err := s.db.AddInviteEvent(ctx, event)
	if err != nil {
		// panic rather than continue with an inconsistent database
		log.WithFields(log.Fields{
			"event_id":   event.EventID(),
			"event":      string(event.JSON()),
			"pdupos":     pduPos,
			log.ErrorKey: err,
		}).Errorf("roomserver output log: write invite failure")
		return false, err
	}

	s.inviteStream.Advance(pduPos)
	// The raw state key is a sender ID in pseudo-ID rooms, not the target's
	// Matrix user ID. Wake the resolved local account whose invite was stored.
	s.notifier.OnNewInvite(types.StreamingToken{InvitePosition: pduPos}, userID.String())
	return active, nil
}

// onRetireInviteEvent retires an invite and, unless it was accepted, advances
// the invite stream and notifies the local target. Retries reuse the stored
// retirement position. A missing invite creates a tombstone, preventing a late
// invite delivery from resurrecting it. Database and sender lookup errors are
// returned for retry, even when the retirement has already been stored.
func (s *OutputRoomEventConsumer) onRetireInviteEvent(
	ctx context.Context, msg api.OutputRetireInviteEvent,
) error {
	// Retire the row before resolving the user for the notification. If the
	// lookup fails, the row is already retired and a redelivery returns the
	// same stored position, so the notification can be retried without
	// advancing the invite stream again.
	pduPos, err := s.db.RetireInviteEvent(ctx, msg.EventID, msg.RoomID)
	if err != nil {
		// NAK so the retirement is not lost. Retiring is idempotent and returns
		// the persisted position when it is redelivered after a committed
		// retirement.
		log.WithFields(log.Fields{
			"event_id":   msg.EventID,
			log.ErrorKey: err,
		}).Errorf("roomserver output log: remove invite failure")
		return err
	}

	// Only notify clients about retired invite events, if the user didn't accept the invite.
	// The PDU stream will also receive an event about accepting the invitation, so there should
	// be a "smooth" transition from invite -> join, and not invite -> leave -> join.
	// A state repair adds no new PDU for an accepted invite, so advance the
	// invite stream for its markers.
	if msg.Membership == spec.Join && !msg.Repaired {
		return nil
	}

	// Notify any active sync requests that the invite has been retired.
	s.inviteStream.Advance(pduPos)
	userID, err := s.inviteTargetUserID(ctx, msg)
	if err != nil {
		// The retirement is committed. A redelivery returns the same position
		// and retries only the notification lookup.
		return err
	}
	if userID == nil || !s.cfg.Matrix.IsLocalServerName(userID.Domain()) {
		log.WithFields(log.Fields{
			"event_id":  msg.EventID,
			"sender_id": msg.TargetSenderID,
		}).Errorf("failed to find local userID for sender")
		return nil
	}
	s.notifier.OnNewInvite(types.StreamingToken{InvitePosition: pduPos}, userID.String())
	return nil
}

// inviteTargetUserID resolves the target sender of a retire output event to a
// user ID. An invalid room ID or an unresolved sender returns nil, nil.
// Sender lookup errors are propagated to the caller.
func (s *OutputRoomEventConsumer) inviteTargetUserID(
	ctx context.Context, msg api.OutputRetireInviteEvent,
) (*spec.UserID, error) {
	validRoomID, err := spec.NewRoomID(msg.RoomID)
	if err != nil {
		log.WithFields(log.Fields{
			"event_id":   msg.EventID,
			"room_id":    msg.RoomID,
			log.ErrorKey: err,
		}).Errorf("roomID is invalid")
		return nil, nil
	}
	userID, err := s.rsAPI.QueryUserIDForSender(ctx, *validRoomID, msg.TargetSenderID)
	if err != nil {
		log.WithFields(log.Fields{
			"event_id":   msg.EventID,
			"sender_id":  msg.TargetSenderID,
			log.ErrorKey: err,
		}).Errorf("failed to find userID for sender")
		return nil, err
	}
	return userID, nil
}

func (s *OutputRoomEventConsumer) onNewPeek(
	ctx context.Context, msg api.OutputNewPeek,
) {
	sp, err := s.db.AddPeek(ctx, msg.RoomID, msg.UserID, msg.DeviceID)
	if err != nil {
		// panic rather than continue with an inconsistent database
		log.WithFields(log.Fields{
			log.ErrorKey: err,
		}).Errorf("roomserver output log: write peek failure")
		return
	}

	// tell the notifier about the new peek so it knows to wake up new devices
	// TODO: This only works because the peeks table is reusing the same
	// index as PDUs, but we should fix this
	s.pduStream.Advance(sp)
	s.notifier.OnNewPeek(msg.RoomID, msg.UserID, msg.DeviceID, types.StreamingToken{PDUPosition: sp})
}

func (s *OutputRoomEventConsumer) onRetirePeek(
	ctx context.Context, msg api.OutputRetirePeek,
) {
	sp, err := s.db.DeletePeek(ctx, msg.RoomID, msg.UserID, msg.DeviceID)
	if err != nil {
		// panic rather than continue with an inconsistent database
		log.WithFields(log.Fields{
			log.ErrorKey: err,
		}).Errorf("roomserver output log: write peek failure")
		return
	}

	// tell the notifier about the new peek so it knows to wake up new devices
	// TODO: This only works because the peeks table is reusing the same
	// index as PDUs, but we should fix this
	s.pduStream.Advance(sp)
	s.notifier.OnRetirePeek(msg.RoomID, msg.UserID, msg.DeviceID, types.StreamingToken{PDUPosition: sp})
}

func (s *OutputRoomEventConsumer) onPurgeRoom(
	ctx context.Context, req api.OutputPurgeRoom,
) error {
	log.WithField("room_id", req.RoomID).Info("Purging room from sync API")

	if err := s.db.PurgeRoom(ctx, req.RoomID); err != nil {
		log.WithField("room_id", req.RoomID).WithError(err).Error("Failed to purge room from sync API")
		return err
	} else {
		log.WithField("room_id", req.RoomID).Info("Room purged from sync API")
		return nil
	}
}

// onRepairedState replaces a room's current state with the repaired one.
// Incremental syncs read state changes from the event stream, which a repair
// adds nothing to, so clients see it on their next initial sync.
func (s *OutputRoomEventConsumer) onRepairedState(
	ctx context.Context, msg api.OutputRepairedState, redelivered bool,
) error {
	stateEvents, err := api.RepairedStateEvents(ctx, s.rsAPI, msg, redelivered)
	if err != nil {
		return fmt.Errorf("api.RepairedStateEvents: %w", err)
	}
	if len(stateEvents) == 0 {
		return nil
	}
	if err = s.updateStateEvents(ctx, stateEvents); err != nil {
		return err
	}
	visibility := gomatrixserverlib.HistoryVisibilityShared
	for _, event := range stateEvents {
		if event.Type() == spec.MRoomHistoryVisibility && event.StateKeyEquals("") {
			if v, err := event.HistoryVisibility(); err == nil {
				visibility = v
			}
		}
	}
	for _, event := range stateEvents {
		event.Visibility = visibility
	}
	joinedPos, err := s.db.RepairRoomStateWithJoins(ctx, msg.RoomID, msg.LatestEventID, stateEvents)
	if errors.Is(err, sql.ErrNoRows) {
		// Retrying cannot help and would hold up the events of every other room.
		log.WithField("room_id", msg.RoomID).Error("Not repairing the sync API's room state: it has no events of the room")
		return nil
	}
	if err != nil {
		return err
	}
	// On redelivery the loaded snapshot can supersede the original repair.
	// Embedded invite operations must agree with that snapshot before writing
	// durable invite retirements or creating/pushing an obsolete invitation.
	memberships := make(map[string]*rstypes.HeaderedEvent)
	for _, event := range stateEvents {
		if event.Type() == spec.MRoomMember && event.StateKey() != nil {
			memberships[*event.StateKey()] = event
		}
	}
	for i := range msg.RetireInviteEvents {
		retirement := msg.RetireInviteEvents[i]
		if redelivered {
			current := memberships[string(retirement.TargetSenderID)]
			retirement.Membership = spec.Leave
			retirement.RetiredByEventID = ""
			if current != nil {
				membership, membershipErr := current.Membership()
				if membershipErr != nil || membership == spec.Invite || membership == spec.Knock {
					// Retiring any older invite/knock can hide the active pending
					// membership for this user, even if its event ID differs.
					continue
				}
				retirement.Membership = membership
				retirement.RetiredByEventID = current.EventID()
			}
		}
		if err = s.onRetireInviteEvent(ctx, retirement); err != nil {
			return err
		}
	}
	for i := range msg.NewInviteEvents {
		invite := msg.NewInviteEvents[i].Event
		if invite == nil || invite.StateKey() == nil {
			continue
		}
		current := memberships[*invite.StateKey()]
		if current == nil || current.EventID() != invite.EventID() {
			continue
		}
		var active bool
		if active, err = s.onNewInviteEvent(ctx, msg.NewInviteEvents[i]); err != nil {
			return err
		}
		if active {
			pushMsg, pushErr := newInvitePushMsg(msg.RoomID, &msg.NewInviteEvents[i])
			if pushErr != nil {
				return pushErr
			}
			if err = s.producePushEvent(pushMsg); err != nil {
				return err
			}
		}
	}
	if err = s.notifier.ReloadJoinedUsers(ctx, s.db, msg.RoomID); err != nil {
		return err
	}
	if joinedPos > 0 {
		if s.pduStream != nil {
			s.pduStream.Advance(joinedPos)
		}
		s.notifier.OnNewEvent(ctx, nil, msg.RoomID, nil, types.StreamingToken{PDUPosition: joinedPos})
	}
	return nil
}

// onUnPartialStatedRoom handles a room completing its partial state resync (MSC3706).
// It populates the sync API's current state table, records the completion for each
// local user, and notifies waiting sync requests.
func (s *OutputRoomEventConsumer) onUnPartialStatedRoom(
	ctx context.Context, msg api.OutputUnPartialStatedRoom,
) error {
	// Create a root span for tracing the entire un-partial-stated handling
	trace, ctx := zendriteInternal.StartTask(ctx, "SyncAPI.onUnPartialStatedRoom")
	defer trace.EndTask()
	trace.SetTag("room_id", msg.RoomID)
	trace.SetTag("user_count", len(msg.JoinedUserIDs))

	logger := log.WithFields(log.Fields{
		"room_id":    msg.RoomID,
		"user_count": len(msg.JoinedUserIDs),
		"trace":      "partial_state_resync",
	})
	logger.Info("Processing un-partial-stated room event")

	// Query roomserver for current state - this includes all state events that were
	// fetched during the partial state resync (including member events).
	// StateToFetch being empty/nil means "return ALL current state events"
	queryStateRegion, _ := zendriteInternal.StartRegion(ctx, "QueryLatestEventsAndState")
	stateReq := &api.QueryLatestEventsAndStateRequest{
		RoomID:       msg.RoomID,
		StateToFetch: nil, // Return all state
	}
	stateRes := &api.QueryLatestEventsAndStateResponse{}
	if err := s.rsAPI.QueryLatestEventsAndState(ctx, stateReq, stateRes); err != nil {
		queryStateRegion.EndRegion()
		logger.WithError(err).Error("Failed to query current state from roomserver")
		return err
	}
	queryStateRegion.SetTag("state_event_count", len(stateRes.StateEvents))
	queryStateRegion.SetTag("room_exists", stateRes.RoomExists)
	queryStateRegion.EndRegion()

	if !stateRes.RoomExists {
		logger.Warn("Room doesn't exist in roomserver, skipping state population")
	} else {
		// Count member events for debugging
		memberEventCount := 0
		for _, ev := range stateRes.StateEvents {
			if ev.Type() == "m.room.member" {
				memberEventCount++
			}
		}
		trace.SetTag("member_events_fetched", memberEventCount)
		logger.WithFields(log.Fields{
			"state_event_count":  len(stateRes.StateEvents),
			"member_event_count": memberEventCount,
		}).Debug("Fetched current state from roomserver")

		// Populate sync API's current_room_state table with the state events.
		// This is the critical fix for MSC3706: state events stored as outliers during
		// partial state resync don't go through the normal WriteEvent flow that populates
		// this table, so we need to do it explicitly here.
		if len(stateRes.StateEvents) > 0 {
			// Resolve user IDs for state events (needed for proper sync responses)
			for _, event := range stateRes.StateEvents {
				event.StateKeyResolved = event.StateKey()
				if event.StateKey() != nil && *event.StateKey() != "" {
					userID, err := s.rsAPI.QueryUserIDForSender(ctx, event.RoomID(), spec.SenderID(*event.StateKey()))
					if err == nil && userID != nil {
						resolved := userID.String()
						event.StateKeyResolved = &resolved
					}
				}
				// Set the UserID field for proper display
				if senderUserID, err := s.rsAPI.QueryUserIDForSender(ctx, event.RoomID(), event.SenderID()); err == nil && senderUserID != nil {
					event.UserID = *senderUserID
				}
			}

			populateRegion, _ := zendriteInternal.StartRegion(ctx, "PopulateRoomStateAfterResync")
			populateRegion.SetTag("event_count", len(stateRes.StateEvents))
			populateRegion.SetTag("member_events", memberEventCount)
			if _, err := s.db.PopulateRoomStateAfterResync(ctx, stateRes.StateEvents, msg.JoinedUserIDs); err != nil {
				populateRegion.EndRegion()
				logger.WithError(err).Error("Failed to populate room state after resync")
				return err
			}
			populateRegion.EndRegion()
			trace.SetTag("populated_events", len(stateRes.StateEvents))
			logger.WithField("populated_events", len(stateRes.StateEvents)).Debug("Populated sync API current_room_state table")
		}
	}

	// Record the un-partial-stated completion for each local user
	var lastPos types.StreamPosition
	for _, userID := range msg.JoinedUserIDs {
		pos, err := s.db.InsertUnPartialStatedRoom(ctx, msg.RoomID, userID)
		if err != nil {
			logger.WithField("user_id", userID).WithError(err).Error("Failed to insert un-partial-stated room record")
			return err
		}
		lastPos = pos
	}

	// Wake up any waiting sync requests for users in this room
	// The room will appear as "newly joined" in their next sync response
	if lastPos > 0 {
		notifyRegion, _ := zendriteInternal.StartRegion(ctx, "NotifySyncClients")
		notifyRegion.SetTag("pdu_position", lastPos)
		s.pduStream.Advance(lastPos)
		s.notifier.OnNewEvent(ctx, nil, msg.RoomID, nil, types.StreamingToken{PDUPosition: lastPos})
		notifyRegion.EndRegion()
	}
	trace.SetTag("notified_position", lastPos)

	// Requests that waited for this resync can now read the state it produced.
	s.rsAPI.AckUnPartialStated(msg.RoomID)

	logger.Info("Successfully processed un-partial-stated room event")
	return nil
}

// updateStateEvents resolves the state key and sender of each state event and
// sets the unsigned prev_content of the state it replaces. The replaced state
// is read in one snapshot with one batched lookup per room: a transaction and
// a query per event dominated the cost of rewriting a room with tens of
// thousands of state events.
func (s *OutputRoomEventConsumer) updateStateEvents(ctx context.Context, events []*rstypes.HeaderedEvent) (err error) {
	keys := map[string][]gomatrixserverlib.StateKeyTuple{}
	var stateEvents []*rstypes.HeaderedEvent
	for _, event := range events {
		event.StateKeyResolved = event.StateKey()
		if event.StateKey() == nil {
			continue
		}
		if stateKey := *event.StateKey(); stateKey != "" {
			sku, queryErr := s.rsAPI.QueryUserIDForSender(ctx, event.RoomID(), spec.SenderID(stateKey))
			if queryErr == nil && sku != nil {
				sKeyUser := sku.String()
				event.StateKeyResolved = &sKeyUser
			}
		}
		userID, queryErr := s.rsAPI.QueryUserIDForSender(ctx, event.RoomID(), event.SenderID())
		if queryErr != nil {
			return queryErr
		}
		event.UserID = *userID

		roomID := event.RoomID().String()
		keys[roomID] = append(keys[roomID], stateKeyOf(event))
		stateEvents = append(stateEvents, event)
	}
	if len(stateEvents) == 0 {
		return nil
	}

	snapshot, err := s.db.NewDatabaseSnapshot(ctx)
	if err != nil {
		return err
	}
	var succeeded bool
	defer sqlutil.EndTransactionWithCheck(snapshot, &succeeded, &err)

	prevEvents := make(map[string]map[gomatrixserverlib.StateKeyTuple]*rstypes.HeaderedEvent, len(keys))
	for roomID, roomKeys := range keys {
		if prevEvents[roomID], err = snapshot.GetStateEvents(ctx, roomID, roomKeys); err != nil {
			return err
		}
	}
	succeeded = true

	for _, event := range stateEvents {
		prevEvent := prevEvents[event.RoomID().String()][stateKeyOf(event)]
		if prevEvent == nil || prevEvent.EventID() == event.EventID() {
			continue
		}
		prev := synctypes.PrevEventRef{
			PrevContent:   prevEvent.Content(),
			ReplacesState: prevEvent.EventID(),
			PrevSenderID:  string(prevEvent.SenderID()),
		}
		if event.PDU, err = event.SetUnsigned(prev); err != nil {
			return err
		}
	}
	return nil
}

// stateKeyOf is the key a state event is stored under in the current state
// table, which holds the resolved state key rather than the raw one.
func stateKeyOf(event *rstypes.HeaderedEvent) gomatrixserverlib.StateKeyTuple {
	return gomatrixserverlib.StateKeyTuple{EventType: event.Type(), StateKey: *event.StateKeyResolved}
}

func (s *OutputRoomEventConsumer) writeFTS(ev *rstypes.HeaderedEvent, pduPosition types.StreamPosition) error {
	if !s.cfg.Fulltext.Enabled {
		return nil
	}
	e := fulltext.IndexElement{
		EventID:        ev.EventID(),
		RoomID:         ev.RoomID().String(),
		StreamPosition: int64(pduPosition),
	}
	e.SetContentType(ev.Type())

	var relatesTo gjson.Result
	switch ev.Type() {
	case "m.room.message":
		e.Content = gjson.GetBytes(ev.Content(), "body").String()
		relatesTo = gjson.GetBytes(ev.Content(), "m\\.relates_to")
	case spec.MRoomName:
		e.Content = gjson.GetBytes(ev.Content(), "name").String()
	case spec.MRoomTopic:
		e.Content = eventutil.PlainTextTopic(ev.Content())
	case spec.MRoomRedaction:
		// A redaction without a target redacts nothing. Deleting an empty ID
		// fails every time, so the message would be redelivered forever.
		if ev.Redacts() == "" {
			return nil
		}
		log.Tracef("Redacting event: %s", ev.Redacts())
		if err := s.fts.Delete(ev.Redacts()); err != nil {
			return fmt.Errorf("failed to delete entry from fulltext index: %w", err)
		}
		return nil
	default:
		return nil
	}
	if e.Content != "" {
		log.Tracef("Indexing element: %+v", e)
		if err := s.fts.Index(e); err != nil {
			return err
		}
		// If the event is an edited message we remove the original event from the index
		// to avoid duplicates in the search results.
		if relatesTo.Exists() {
			relatedData := relatesTo.Map()
			if _, ok := relatedData["rel_type"]; ok && relatedData["rel_type"].Str == "m.replace" {
				// We remove the original event from the index
				if srcEventID, ok := relatedData["event_id"]; ok && srcEventID.Str != "" {
					if err := s.fts.Delete(srcEventID.Str); err != nil {
						if s.cfg.Matrix.HA.Enabled {
							return err
						}
						log.WithFields(log.Fields{
							"event_id": ev.EventID(),
							"src_id":   srcEventID.Str,
						}).WithError(err).Error("Failed to delete edited message from the fulltext index")
					}
				}
			}
		}
	}
	return nil
}

// queueRoomMetadataUpdate queues a room for sliding sync metadata recalculation
// when relevant state events are processed. This is part of the Phase 12 optimization.
//
// For m.room.member events, only the single affected user's snapshot is updated
// (O(1) per event). For room-level metadata changes (name, encryption, tombstone),
// the entire room is reprocessed to update all members' snapshots.
func (s *OutputRoomEventConsumer) queueRoomMetadataUpdate(ev *rstypes.HeaderedEvent, pduPos types.StreamPosition) {
	if s.metadataQueuer == nil {
		return // Worker not configured
	}

	// Only queue for state events that affect room metadata
	if ev.StateKey() == nil {
		return // Not a state event
	}

	// Check if this is a relevant event type for metadata
	switch ev.Type() {
	case spec.MRoomMember:
		// Targeted single-user update: only upsert the affected user's snapshot
		// instead of reprocessing all members in the room.
		stateKey := *ev.StateKey()
		var content struct {
			Membership string `json:"membership"`
		}
		if err := json.Unmarshal(ev.Content(), &content); err != nil {
			// Can't parse membership, fall back to full reprocess
			s.metadataQueuer.QueueRoom(ev.RoomID().String())
			return
		}
		s.metadataQueuer.QueueMembershipChange(
			ev.RoomID().String(),
			stateKey,
			string(ev.SenderID()),
			content.Membership,
			ev.EventID(),
			int64(pduPos),
		)
	case spec.MRoomCreate: // Room type
	case spec.MRoomName: // Room name
	case "m.room.encryption": // Encryption status
	case "m.room.tombstone": // Tombstone successor
	default:
		return // Not a metadata-relevant event
	}

	// For non-member state events, queue full room reprocessing
	// to update room metadata across all members' snapshots.
	if ev.Type() != spec.MRoomMember {
		s.metadataQueuer.QueueRoom(ev.RoomID().String())
	}
}

// onRejectedEvents drops events the roomserver rejected after accepting them, and
// removes them from the fulltext index so searches do not return them.
func (s *OutputRoomEventConsumer) onRejectedEvents(ctx context.Context, msg api.OutputRejectedEvents) error {
	if err := s.db.DeleteRejectedEvents(ctx, msg.RoomID, msg.EventIDs); err != nil {
		return err
	}
	if s.fts == nil {
		return nil
	}
	for _, eventID := range msg.EventIDs {
		if err := s.fts.Delete(eventID); err != nil {
			log.WithError(err).WithField("event_id", eventID).Warn("Failed to delete rejected event from the fulltext index")
		}
	}
	return nil
}

// rejectedPrevEventIDs returns prev_events that the roomserver only holds as
// rejected. Non-rejected outliers, such as events
// fetched while resyncing partial state, are in the roomserver but not the sync
// API timeline, so their marker stays and /messages backfills them.
func (s *OutputRoomEventConsumer) rejectedPrevEventIDs(ctx context.Context, ev *rstypes.HeaderedEvent) ([]string, error) {
	var prevIDs []string
	for _, prevID := range ev.PrevEventIDs() {
		rejected, err := s.prevEventIsRejected(ctx, ev.RoomID().String(), prevID)
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %w", types.ErrPrevEventLookup, prevID, err)
		}
		if rejected {
			prevIDs = append(prevIDs, prevID)
		}
	}
	return prevIDs, nil
}

// prevEventIsRejected reports whether the roomserver holds prevID but only as
// a rejected event. It asks for the accepted event first, because that is the
// common case and settles it in one lookup; only a prev event that is held at
// all but is not accepted needs the second query to tell a rejected event from
// one the roomserver does not know.
//
// The roomserver may accept a rejected event while these queries run: the
// partial-state resync re-fetches rejected state events and clears the
// rejection once it can verify them. An event accepted between the filtered and
// unfiltered lookups would be present in the latter but absent from the former,
// so the filtered lookup is repeated before reporting the event as rejected.
// Purging the marker of an accepted event would lose the backfill /messages
// needs while that event is still missing from the sync API timeline.
func (s *OutputRoomEventConsumer) prevEventIsRejected(ctx context.Context, roomID, prevID string) (bool, error) {
	if s.rsAPI == nil {
		return false, nil
	}
	var accepted api.QueryEventsByIDResponse
	if err := s.rsAPI.QueryEventsByID(ctx, &api.QueryEventsByIDRequest{
		RoomID: roomID, EventIDs: []string{prevID}, ExcludeRejected: true,
	}, &accepted); err != nil {
		return false, err
	}
	if len(accepted.Events) > 0 {
		return false, nil
	}
	var known api.QueryEventsByIDResponse
	if err := s.rsAPI.QueryEventsByID(ctx, &api.QueryEventsByIDRequest{
		RoomID: roomID, EventIDs: []string{prevID},
	}, &known); err != nil {
		return false, err
	}
	if len(known.Events) == 0 {
		return false, nil
	}
	// The event may have become accepted between the filtered and unfiltered
	// lookups. Recheck before using this result to purge its backward marker.
	accepted = api.QueryEventsByIDResponse{}
	if err := s.rsAPI.QueryEventsByID(ctx, &api.QueryEventsByIDRequest{
		RoomID: roomID, EventIDs: []string{prevID}, ExcludeRejected: true,
	}, &accepted); err != nil {
		return false, err
	}
	return len(accepted.Events) == 0, nil
}
