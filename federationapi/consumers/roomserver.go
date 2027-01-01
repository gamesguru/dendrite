// Copyright 2024 New Vector Ltd.
// Copyright 2017 Vector Creations Ltd
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package consumers

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	log "github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/federationapi/queue"
	"codefloe.com/pat-s/zendrite/federationapi/storage"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
	syncAPITypes "codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// DeviceLister is the part of the user API needed to tell servers about the
// devices of a local user who has just joined a room.
type DeviceLister interface {
	QueryDevices(ctx context.Context, req *userapi.QueryDevicesRequest, res *userapi.QueryDevicesResponse) error
	QueryDeviceMessages(ctx context.Context, req *userapi.QueryDeviceMessagesRequest, res *userapi.QueryDeviceMessagesResponse) error
}

// DeviceListerHolder hands the consumer a DeviceLister once it exists. The user
// API is created after the federation API's consumers have started, so until
// Set is called no device lists are sent on join.
type DeviceListerHolder struct {
	v atomic.Pointer[DeviceLister]
}

// Set provides the DeviceLister.
func (h *DeviceListerHolder) Set(l DeviceLister) { h.v.Store(&l) }

func (h *DeviceListerHolder) get() DeviceLister {
	if h == nil {
		return nil
	}
	if l := h.v.Load(); l != nil {
		return *l
	}
	return nil
}

// OutputRoomEventConsumer consumes events that originated in the room server.
type OutputRoomEventConsumer struct {
	ctx           context.Context
	cfg           *config.FederationAPI
	rsAPI         api.FederationRoomserverAPI
	jetstream     nats.JetStreamContext
	natsClient    *nats.Conn
	durable       string
	db            storage.Database
	queues        *queue.OutgoingQueues
	topic         string
	topicPresence string
	sticky        *stickyTracker
	devices       *DeviceListerHolder
	observeRoom   func(string)
}

var errRetryRoomEvent = errors.New("retry room event after federation delivery failure")

// NewOutputRoomEventConsumer creates a new OutputRoomEventConsumer. Call Start() to begin consuming from room servers.
func NewOutputRoomEventConsumer(
	process *process.ProcessContext,
	cfg *config.FederationAPI,
	js nats.JetStreamContext,
	natsClient *nats.Conn,
	queues *queue.OutgoingQueues,
	store storage.Database,
	rsAPI api.FederationRoomserverAPI,
	devices *DeviceListerHolder,
) *OutputRoomEventConsumer {
	return &OutputRoomEventConsumer{
		ctx:           process.Context(),
		cfg:           cfg,
		jetstream:     js,
		natsClient:    natsClient,
		db:            store,
		queues:        queues,
		rsAPI:         rsAPI,
		durable:       cfg.Matrix.JetStream.Durable("FederationAPIRoomServerConsumer"),
		topic:         cfg.Matrix.JetStream.Prefixed(jetstream.OutputRoomEvent),
		topicPresence: cfg.Matrix.JetStream.Prefixed(jetstream.RequestPresence),
		sticky:        newStickyTracker(),
		devices:       devices,
	}
}

// SetRoomObserver registers a callback for the room of each event this server
// sends, used to wake outbound MSC4521 reconciliation. Call it before Start.
func (s *OutputRoomEventConsumer) SetRoomObserver(observer func(string)) {
	s.observeRoom = observer
}

// Start consuming from room servers.
func (s *OutputRoomEventConsumer) Start() error {
	return jetstream.JetStreamConsumer(
		s.ctx, s.jetstream, s.topic, s.durable, 1,
		s.onMessage, nats.DeliverAll(), nats.ManualAck(),
	)
}

// onMessage is called when the federation server receives a new event from the room server output log.
// It is unsafe to call this with messages for the same room in multiple gorountines
// because updates it will likely fail with a types.EventIDMismatchError when it
// realizes that it cannot update the room state using the deltas.
func (s *OutputRoomEventConsumer) onMessage(ctx context.Context, msgs []*nats.Msg) bool {
	msg := msgs[0] // Guaranteed to exist if onMessage is called
	receivedType := api.OutputType(msg.Header.Get(jetstream.RoomEventType))

	// Only handle events we care about, avoids unneeded unmarshalling
	switch receivedType {
	case api.OutputTypeNewRoomEvent, api.OutputTypeNewInboundPeek, api.OutputTypePurgeRoom:
	default:
		return true
	}

	// Parse out the event JSON
	var output api.OutputEvent
	if err := json.Unmarshal(msg.Data, &output); err != nil {
		// If the message was invalid, log it and move on to the next message in the stream
		log.WithError(err).Errorf("roomserver output log: message parse failure")
		return true
	}

	switch output.Type {
	case api.OutputTypeNewRoomEvent:
		ev := output.NewRoomEvent.Event
		var sequence uint64
		var redelivered bool
		if meta, err := msg.Metadata(); err == nil {
			sequence = meta.Sequence.Stream
			redelivered = meta.NumDelivered > 1
		}
		// A database that is only unreachable, as during a PostgreSQL
		// failover, is waited out rather than reaching the panic below.
		err := sqlutil.RetryTransient(s.ctx, "federation API update for "+ev.EventID(), func() error { //nolint:contextcheck
			return s.processMessage(*output.NewRoomEvent, output.NewRoomEvent.RewritesState, redelivered, sequence)
		})
		if err != nil {
			// The process context is canceled at shutdown while this consumer
			// can still be part way through a message. Nothing was written, so
			// there is no inconsistent database for the panic below to guard
			// against: NAK instead and let redelivery pick the event up.
			if interrupted(err) || s.ctx.Err() != nil {
				log.WithFields(log.Fields{
					"event_id": ev.EventID(),
					"room_id":  ev.RoomID().String(),
				}).Warn("Interrupted before the room event was written; leaving it for redelivery")
				return false
			}
			if errors.Is(err, errRetryRoomEvent) {
				log.WithFields(log.Fields{
					"event_id":   ev.EventID(),
					"room_id":    ev.RoomID().String(),
					log.ErrorKey: err,
				}).Warn("Federation delivery failed; leaving the room event for redelivery")
				return false
			}
			// A room purge evacuates the room (producing leave events) and then
			// deletes the room's state, all before the OutputTypePurgeRoom message
			// reaches us. Those leave events can therefore arrive here after the
			// state they reference has already been deleted, making processMessage
			// fail. That is expected for a purged room, not the database
			// inconsistency the panic below guards against, so skip the event.
			if s.roomPurged(ctx, ev.RoomID().String()) {
				log.WithFields(log.Fields{
					"event_id": ev.EventID(),
					"room_id":  ev.RoomID().String(),
				}).Warn("Skipping federation output for purged room")
				return true
			}
			// panic rather than continue with an inconsistent database
			log.WithFields(log.Fields{
				"event_id":   ev.EventID(),
				"event":      string(ev.JSON()),
				"add":        output.NewRoomEvent.AddsStateEventIDs,
				"del":        output.NewRoomEvent.RemovesStateEventIDs,
				log.ErrorKey: err,
			}).Panicf("roomserver output log: write room event failure")
		}

		// Only events this server sends are reported. Events received over
		// federation, including reconciled ones, wait for the catch-up sweep.
		sendAs := output.NewRoomEvent.SendAsServer
		if s.observeRoom != nil && sendAs != "" && sendAs != api.DoNotSendToOtherServers {
			s.observeRoom(ev.RoomID().String())
		}

	case api.OutputTypeNewInboundPeek:
		err := sqlutil.RetryTransient(s.ctx, "federation API inbound peek", func() error { //nolint:contextcheck
			return s.processInboundPeek(*output.NewInboundPeek)
		})
		if err != nil {
			if interrupted(err) || s.ctx.Err() != nil {
				log.WithField("peek", output.NewInboundPeek).Warn("Interrupted before the inbound peek was tracked; leaving it for redelivery")
				return false
			}
			log.WithFields(log.Fields{
				"event":      output.NewInboundPeek,
				log.ErrorKey: err,
			}).Panicf("roomserver output log: remote peek event failure")
		}

	case api.OutputTypePurgeRoom:
		log.WithField("room_id", output.PurgeRoom.RoomID).Info("Purging room from federation API")
		if s.sticky != nil {
			s.sticky.forget(output.PurgeRoom.RoomID)
		}
		if err := s.db.PurgeRoom(ctx, output.PurgeRoom.RoomID); err != nil {
			log.WithField("room_id", output.PurgeRoom.RoomID).WithError(err).Error("Failed to purge room from federation API")
		} else {
			log.WithField("room_id", output.PurgeRoom.RoomID).Info("Room purged from federation API")
		}

	default:
		log.WithField("type", output.Type).Debug(
			"roomserver output log: ignoring unknown output type",
		)
	}

	return true
}

// interrupted reports whether err is this process being torn down rather than
// a genuine failure. Consumers keep running until their worker is stopped, so
// an in-flight message can fail this way with nothing having been written.
func interrupted(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// processInboundPeek starts tracking a new federated inbound peek (replacing the existing one if any)
// causing the federationapi to start sending messages to the peeking server.
func (s *OutputRoomEventConsumer) processInboundPeek(orp api.OutputNewInboundPeek) error {
	// FIXME: there's a race here - we should start /sending new peeked events
	// atomically after the orp.LatestEventID to ensure there are no gaps between
	// the peek beginning and the send stream beginning.
	//
	// We probably need to track orp.LatestEventID on the inbound peek, but it's
	// unclear how we then use that to prevent the race when we start the send
	// stream.
	//
	// This is making the tests flakey.

	return s.db.AddInboundPeek(s.ctx, orp.ServerName, orp.RoomID, orp.PeekID, orp.RenewalInterval)
}

// processMessage updates the list of currently joined hosts in the room
// and then sends the event to the hosts that were joined before the event.
//
// If the event was redelivered, later events may already have been processed. It
// is still sent, but must not add hosts which have left since.
func (s *OutputRoomEventConsumer) processMessage(ore api.OutputNewRoomEvent, rewritesState, redelivered bool, sequence uint64) error {
	addsStateEvents, missingEventIDs := ore.NeededStateEventIDs()

	// Ask the roomserver and add in the rest of the results into the set.
	// Finally, work out if there are any more events missing.
	if len(missingEventIDs) > 0 {
		eventsReq := &api.QueryEventsByIDRequest{
			RoomID:   ore.Event.RoomID().String(),
			EventIDs: missingEventIDs,
		}
		eventsRes := &api.QueryEventsByIDResponse{}
		if err := s.rsAPI.QueryEventsByID(s.ctx, eventsReq, eventsRes); err != nil {
			return fmt.Errorf("s.rsAPI.QueryEventsByID: %w", err)
		}
		if len(eventsRes.Events) != len(missingEventIDs) {
			return fmt.Errorf("missing state events")
		}
		addsStateEvents = append(addsStateEvents, eventsRes.Events...)
	}
	evs := make([]gomatrixserverlib.PDU, len(addsStateEvents))
	for i := range evs {
		evs[i] = addsStateEvents[i].PDU
	}

	addsJoinedHosts, err := JoinedHostsFromEvents(s.ctx, evs, s.rsAPI)
	if err != nil {
		return err
	}
	// The joined-host store only tracks join membership events. Keep tombstones
	// for those removals so a late redelivery cannot restore an obsolete join,
	// without retaining unrelated state-event IDs such as topic changes.
	removedEvents, err := s.lookupStateEvents(ore.RemovesStateEventIDs, ore.Event.PDU)
	if err != nil {
		return fmt.Errorf("s.lookupStateEvents for removed state: %w", err)
	}
	removedJoinedHosts, err := JoinedHostsFromEvents(s.ctx, removedEvents, s.rsAPI)
	if err != nil {
		return err
	}
	// Later events may already have undone the changes of a redelivered event.
	// An addition in the room's current state can restore a removed join.
	// Other joins are added only if their removal has yet to be processed,
	// so the server can still receive the event that removes it.
	overtakable := redelivered && !rewritesState && len(addsJoinedHosts) > 0
	current := make(map[string]bool)
	if overtakable {
		currentEvents, currentErr := s.currentMemberships(ore.Event.RoomID().String(), evs, false)
		if currentErr != nil {
			return currentErr
		}
		for _, ev := range currentEvents {
			current[ev.EventID()] = true
		}
	}
	roomID := ore.Event.RoomID().String()
	type streamJoinedHostsStore interface {
		RewriteRoomFromStream(ctx context.Context, roomID, eventID string, hosts []types.JoinedHost, sequence uint64, incarnation string) ([]types.JoinedHost, error)
		UpdateRoomFromStream(ctx context.Context, roomID string, addHosts []types.JoinedHost, removeHosts, keepRemoved []string, purgeRoomFirst bool, sequence uint64, incarnation string) ([]types.JoinedHost, error)
	}
	streamDB, streamScoped := s.db.(streamJoinedHostsStore)
	var removeJoinedHostIDs, keepRemovedIDs []string
	for _, host := range removedJoinedHosts {
		// Only a consumed later addition supersedes this removal. The
		// roomserver snapshot can already include outputs still in the queue.
		removeJoinedHostIDs = append(removeJoinedHostIDs, host.MemberEventID)
	}
	for _, host := range addsJoinedHosts {
		if overtakable && !current[host.MemberEventID] {
			keepRemovedIDs = append(keepRemovedIDs, host.MemberEventID)
		}
	}
	var oldJoinedHosts []types.JoinedHost
	var incarnation string
	if streamScoped {
		incarnation, err = s.outputStreamIncarnation(s.ctx)
		if err != nil {
			return fmt.Errorf("read OutputRoomEvent stream incarnation: %w", err)
		}
	}
	switch {
	case rewritesState:
		if redelivered {
			later, lookupErr := s.overtakenRewrite(roomID, addsJoinedHosts)
			if lookupErr != nil {
				return lookupErr
			}
			addsJoinedHosts = append(addsJoinedHosts, later...)
		}
		// The transaction distinguishes a first successful delivery from
		// a replay. Only the former may restore previously removed joins.
		if streamScoped {
			oldJoinedHosts, err = streamDB.RewriteRoomFromStream(s.ctx, roomID, ore.Event.EventID(), addsJoinedHosts, sequence, incarnation)
		} else {
			oldJoinedHosts, err = s.db.RewriteRoom(s.ctx, roomID, ore.Event.EventID(), addsJoinedHosts, sequence)
		}
	case streamScoped:
		oldJoinedHosts, err = streamDB.UpdateRoomFromStream(s.ctx, roomID, addsJoinedHosts, removeJoinedHostIDs, keepRemovedIDs, false, sequence, incarnation)
	default:
		oldJoinedHosts, err = s.db.UpdateRoom(s.ctx, roomID, addsJoinedHosts, removeJoinedHostIDs, keepRemovedIDs, false, sequence)
	}
	if err != nil {
		return err
	}

	// If we added new hosts, inform them about the devices and known presence of our users in this room
	if len(addsJoinedHosts) > 0 && ore.Event.Type() == spec.MRoomMember && ore.Event.StateKey() != nil {
		membership, _ := ore.Event.Membership()
		if membership == spec.Join {
			// A local user who joins shares a room with the other hosts for the
			// first time, so send them that user's current device list. Remote
			// joins are not answered with our users' devices: those hosts ask for
			// them, and unsolicited updates would reach servers we only believe
			// to be in the room. While the room has partial state the joined hosts
			// may include servers that have left; they are sent no more than the
			// key change consumer sends them for any device change of the user.
			joiner, joinerErr := s.rsAPI.QueryUserIDForSender(s.ctx, ore.Event.RoomID(), spec.SenderID(*ore.Event.StateKey()))
			if joinerErr == nil && joiner != nil && s.cfg.Matrix.IsLocalServerName(joiner.Domain()) {
				deviceListHosts := append(slices.Clone(addsJoinedHosts), oldJoinedHosts...)
				if oldJoinedHosts == nil {
					// A previous delivery may have updated the joined-host table
					// before failing to send the EDU. On redelivery UpdateRoom
					// identifies the event as a duplicate and cannot return the
					// original old-host set, so recover the current destinations.
					deviceListHosts, err = s.db.GetJoinedHosts(s.ctx, ore.Event.RoomID().String())
					if err != nil {
						return fmt.Errorf("%w: get joined hosts for device list retry: %w", errRetryRoomEvent, err)
					}
				}
				if sendErr := s.sendDeviceLists(ore.Event.RoomID().String(), joiner.String(), deviceListHosts); sendErr != nil {
					return fmt.Errorf("%w: send device lists: %w", errRetryRoomEvent, sendErr)
				}
			}
			if s.cfg.Matrix.Presence.EnableOutbound {
				s.sendPresence(ore.Event.RoomID().String(), addsJoinedHosts)
			}
		}
	}

	s.trackStickyEvent(ore)

	if oldJoinedHosts == nil {
		// This means that there is nothing to update as this is a duplicate
		// message.
		// This can happen if zendrite crashed between reading the message and
		// persisting the stream position.
		return nil
	}

	// Servers that have just joined learn of the sticky events we sent before
	// (MSC4354). After a state rewrite, the hosts are not newly joined.
	if !rewritesState {
		s.pushStickyEvents(ore.Event.RoomID().String(), oldJoinedHosts, addsJoinedHosts)
	}

	if ore.SendAsServer == api.DoNotSendToOtherServers {
		// Ignore event that we don't need to send anywhere.
		return nil
	}

	// MSC3706: While a room is in partial state our joined_hosts table only holds
	// the subset of servers from the partial /send_join response. Remote events
	// are not forwarded with this incomplete context; local events are still sent
	// but must also reach every server the resident server reported was in the
	// room, otherwise leaves never propagate and other servers keep us listed as
	// joined (issue #186).
	isLocalEvent := spec.ServerName(ore.SendAsServer) == s.cfg.Matrix.ServerName
	var partialStateServers []spec.ServerName
	if roomID, roomIDErr := spec.NewRoomID(ore.Event.RoomID().String()); roomIDErr == nil {
		servers, skip, psErr := s.partialStateServersForEvent(*roomID, isLocalEvent)
		switch {
		case psErr != nil:
			log.WithError(psErr).WithFields(log.Fields{
				"event_id": ore.Event.EventID(),
				"room_id":  ore.Event.RoomID().String(),
			}).Warn("Failed to determine partial state servers for outbound event")
		case skip:
			log.WithFields(log.Fields{
				"event_id": ore.Event.EventID(),
				"room_id":  ore.Event.RoomID().String(),
				"origin":   ore.SendAsServer,
			}).Debug("Skipping federation send for remote event in partial state room")
			return nil
		default:
			partialStateServers = servers
		}
	}

	// Work out which hosts were joined at the event itself.
	joinedHostsAtEvent, err := s.joinedHostsAtEvent(ore, oldJoinedHosts)
	if err != nil {
		return err
	}

	// During a partial state join joinedHostsAtEvent is derived from the
	// incomplete joined_hosts table, so also target the servers reported by the
	// partial join. SendEvent deduplicates and drops our own server name.
	joinedHostsAtEvent = append(joinedHostsAtEvent, partialStateServers...)

	// A kick or ban ending a remote user's invite or knock must also reach
	// their server, which is not in the room and would otherwise never learn
	// that the invite was rescinded or the knock rejected.
	if isLocalEvent {
		if target, ok := s.pendingMembershipTarget(ore); ok {
			joinedHostsAtEvent = append(joinedHostsAtEvent, target)
		}
	}

	// A remote user's own leave arrived over federation from their server,
	// which already has it, so don't echo it back as Synapse doesn't.
	if origin, ok := s.remoteSelfLeaveServer(ore.Event); ok {
		filtered := joinedHostsAtEvent[:0]
		for _, server := range joinedHostsAtEvent {
			if server != origin {
				filtered = append(filtered, server)
			}
		}
		joinedHostsAtEvent = filtered
	}

	// TODO: do housekeeping to evict unrenewed peeking hosts

	// TODO: implement query to let the fedapi check whether a given peek is live or not

	// Send the event.
	return s.queues.SendEvent(
		ore.Event, spec.ServerName(ore.SendAsServer), joinedHostsAtEvent,
	)
}

func (s *OutputRoomEventConsumer) outputStreamIncarnation(ctx context.Context) (string, error) {
	if s.jetstream == nil || s.topic == "" {
		return "", nil
	}
	for {
		info, err := s.jetstream.StreamInfo(s.topic, nats.Context(ctx))
		if err == nil {
			return info.Created.UTC().Format(time.RFC3339Nano), nil
		}
		if !errors.Is(err, nats.ErrNoResponders) && !errors.Is(err, nats.ErrConnectionClosed) {
			return "", err
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()
		case <-timer.C:
		}
	}
}

// overtakenRewrite preserves later joins only if their output has already
// been consumed. Absence from current state alone cannot prove a removal: the
// store keeps the position of each removal and leaves out the joins of the
// rewrite which later output removed.
func (s *OutputRoomEventConsumer) overtakenRewrite(roomID string, rewritten []types.JoinedHost) ([]types.JoinedHost, error) {
	events, err := s.currentMemberships(roomID, nil, true)
	if err != nil {
		return nil, err
	}
	current := make(map[string]bool, len(events))
	for _, ev := range events {
		current[ev.EventID()] = true
	}
	for _, host := range rewritten {
		delete(current, host.MemberEventID)
	}
	hosts, err := s.db.GetJoinedHosts(s.ctx, roomID)
	if err != nil {
		return nil, err
	}
	var later []types.JoinedHost
	for _, host := range hosts {
		if current[host.MemberEventID] {
			later = append(later, host)
		}
	}
	return later, nil
}

// currentMemberships returns the current membership events of the users whose
// membership events are in changed, or of the whole room if all is set.
func (s *OutputRoomEventConsumer) currentMemberships(roomID string, changed []gomatrixserverlib.PDU, all bool) ([]*rstypes.HeaderedEvent, error) {
	req := &api.QueryLatestEventsAndStateRequest{RoomID: roomID, AfterPendingUpdate: true}
	if !all {
		for _, ev := range changed {
			if ev.Type() == spec.MRoomMember && ev.StateKey() != nil {
				req.StateToFetch = append(req.StateToFetch, gomatrixserverlib.StateKeyTuple{EventType: spec.MRoomMember, StateKey: *ev.StateKey()})
			}
		}
		if len(req.StateToFetch) == 0 {
			return nil, nil
		}
	}
	res := &api.QueryLatestEventsAndStateResponse{}
	if err := s.rsAPI.QueryLatestEventsAndState(s.ctx, req, res); err != nil {
		return nil, fmt.Errorf("s.rsAPI.QueryLatestEventsAndState: %w", err)
	}
	return res.StateEvents, nil
}

// remoteSelfLeaveServer returns the server of a remote user who left a room
// themselves, as opposed to being kicked or banned.
func (s *OutputRoomEventConsumer) remoteSelfLeaveServer(ev *rstypes.HeaderedEvent) (spec.ServerName, bool) {
	if ev.Type() != spec.MRoomMember || ev.StateKey() == nil || *ev.StateKey() != string(ev.SenderID()) {
		return "", false
	}
	if membership, err := ev.Membership(); err != nil || membership != spec.Leave {
		return "", false
	}
	user, err := s.rsAPI.QueryUserIDForSender(s.ctx, ev.RoomID(), ev.SenderID())
	if err != nil || user == nil || s.cfg.Matrix.IsLocalServerName(user.Domain()) {
		return "", false
	}
	return user.Domain(), true
}

// pendingMembershipTarget returns the server of the user a membership event
// kicks or bans out of a knock, or whose invite the inviter rescinds, if that
// server is remote.
func (s *OutputRoomEventConsumer) pendingMembershipTarget(ore api.OutputNewRoomEvent) (spec.ServerName, bool) {
	ev := ore.Event
	if ev.Type() != spec.MRoomMember || ev.StateKey() == nil || *ev.StateKey() == string(ev.SenderID()) {
		return "", false
	}
	if membership, err := ev.Membership(); err != nil || (membership != spec.Leave && membership != spec.Ban) {
		return "", false
	}
	target, err := s.rsAPI.QueryUserIDForSender(s.ctx, ev.RoomID(), spec.SenderID(*ev.StateKey()))
	if err != nil || target == nil || s.cfg.Matrix.IsLocalServerName(target.Domain()) {
		return "", false
	}

	// Only invites and knocks: a user who joined has a server in the room.
	if len(ore.RemovesStateEventIDs) == 0 {
		return "", false
	}
	eventsRes := &api.QueryEventsByIDResponse{}
	if err = s.rsAPI.QueryEventsByID(s.ctx, &api.QueryEventsByIDRequest{
		RoomID:   ev.RoomID().String(),
		EventIDs: ore.RemovesStateEventIDs,
	}, eventsRes); err != nil {
		log.WithError(err).WithField("event_id", ev.EventID()).Warn("Failed to load the membership replaced by a kick or ban")
		return "", false
	}
	for _, removed := range eventsRes.Events {
		if removed.Type() != spec.MRoomMember || !removed.StateKeyEquals(*ev.StateKey()) {
			continue
		}
		membership, mErr := removed.Membership()
		switch {
		case mErr != nil:
		case membership == spec.Knock:
			return target.Domain(), true
		case membership == spec.Invite && removed.SenderID() == ev.SenderID():
			// As in Synapse, only the inviter rescinds an invite over
			// federation; other kicks stay within the room.
			return target.Domain(), true
		}
	}
	return "", false
}

// sendDeviceLists sends a device list update for every device of a local user
// who has just joined the room to its other hosts, so they know of devices that
// were created before the user shared a room with them.
func (s *OutputRoomEventConsumer) sendDeviceLists(roomID, userID string, addedJoined []types.JoinedHost) error {
	lister := s.devices.get()
	if lister == nil {
		return nil
	}
	var destinations []spec.ServerName
	for _, added := range addedJoined {
		if !s.cfg.Matrix.IsLocalServerName(added.ServerName) && !slices.Contains(destinations, added.ServerName) {
			destinations = append(destinations, added.ServerName)
		}
	}
	if len(destinations) == 0 {
		return nil
	}

	logger := log.WithField("user_id", userID).WithField("room_id", roomID)
	var devices userapi.QueryDevicesResponse
	if err := lister.QueryDevices(s.ctx, &userapi.QueryDevicesRequest{UserID: userID}, &devices); err != nil {
		logger.WithError(err).Error("failed to query devices to send device lists for")
		return err
	}
	var messages userapi.QueryDeviceMessagesResponse
	if err := lister.QueryDeviceMessages(s.ctx, &userapi.QueryDeviceMessagesRequest{UserID: userID}, &messages); err != nil {
		logger.WithError(err).Error("failed to query device keys to send device lists for")
		return err
	} else if messages.Error != nil {
		logger.WithError(errors.New(messages.Error.Err)).Error("failed to query device keys to send device lists for")
		return errors.New(messages.Error.Err)
	}
	keys := make(map[string]userapi.DeviceMessage, len(messages.Devices))
	for _, msg := range messages.Devices {
		if msg.DeviceKeys != nil {
			keys[msg.DeviceID] = msg
		}
	}

	for _, device := range devices.Devices {
		update := gomatrixserverlib.DeviceListUpdateEvent{
			UserID:            userID,
			DeviceID:          device.ID,
			DeviceDisplayName: device.DisplayName,
			StreamID:          messages.StreamID,
		}
		if msg, ok := keys[device.ID]; ok {
			update.StreamID = msg.StreamID
			update.Keys = msg.KeyJSON
		}
		if update.StreamID > 1 {
			update.PrevID = []int64{update.StreamID - 1}
		}
		edu := &gomatrixserverlib.EDU{
			Type:   spec.MDeviceListUpdate,
			Origin: string(s.cfg.Matrix.ServerName),
		}
		var err error
		if edu.Content, err = json.Marshal(update); err != nil {
			logger.WithError(err).Error("failed to marshal device list update")
			return err
		}
		if err = s.queues.SendEDU(edu, s.cfg.Matrix.ServerName, destinations); err != nil {
			logger.WithError(err).Error("failed to send device list update")
			return err
		}
	}
	return nil
}

func (s *OutputRoomEventConsumer) sendPresence(roomID string, addedJoined []types.JoinedHost) {
	joined := make([]spec.ServerName, 0, len(addedJoined))
	for _, added := range addedJoined {
		if !s.cfg.Matrix.IsLocalServerName(added.ServerName) {
			joined = append(joined, added.ServerName)
		}
	}
	// SendEDU drops local destinations, so there is nobody to tell.
	if len(joined) == 0 || s.cfg.Matrix.DisableFederation {
		return
	}

	// get our locally joined users
	var queryRes api.QueryMembershipsForRoomResponse
	err := s.rsAPI.QueryMembershipsForRoom(s.ctx, &api.QueryMembershipsForRoomRequest{
		JoinedOnly: true,
		LocalOnly:  true,
		RoomID:     roomID,
	}, &queryRes)
	if err != nil {
		log.WithError(err).Error("failed to calculate joined rooms for user")
		return
	}

	// send every presence we know about to the remote server
	content := types.Presence{}
	for _, ev := range queryRes.JoinEvents {
		msg := nats.NewMsg(s.topicPresence)
		msg.Header.Set(jetstream.UserID, ev.Sender)

		var presence *nats.Msg
		presence, err = s.natsClient.RequestMsg(msg, time.Second*10) //nolint:mnd
		if err != nil {
			log.WithError(err).Errorf("unable to get presence")
			continue
		}

		statusMsg := presence.Header.Get("status_msg")
		e := presence.Header.Get("error")
		if e != "" {
			continue
		}
		var lastActive int
		lastActive, err = strconv.Atoi(presence.Header.Get("last_active_ts"))
		if err != nil {
			continue
		}

		p := syncAPITypes.PresenceInternal{LastActiveTS: spec.Timestamp(lastActive)}

		content.Push = append(content.Push, types.PresenceContent{
			CurrentlyActive: p.CurrentlyActive(),
			LastActiveAgo:   p.LastActiveAgo(),
			Presence:        presence.Header.Get("presence"),
			StatusMsg:       &statusMsg,
			UserID:          ev.Sender,
		})
	}

	if len(content.Push) == 0 {
		return
	}

	edu := &gomatrixserverlib.EDU{
		Type:   spec.MPresence,
		Origin: string(s.cfg.Matrix.ServerName),
	}
	if edu.Content, err = json.Marshal(content); err != nil {
		log.WithError(err).Error("failed to marshal EDU JSON")
		return
	}
	if err := s.queues.SendEDU(edu, s.cfg.Matrix.ServerName, joined); err != nil {
		log.WithError(err).Error("failed to send EDU")
		return
	}
	log.WithFields(log.Fields{
		"room_id":                roomID,
		"users":                  len(content.Push),
		"requested_destinations": len(joined),
	}).Info("Passed room-join presence EDU to the outgoing queues")
}

// roomPurged reports whether the roomserver no longer knows about roomID, which
// is the case once the room has been purged. It is used to distinguish an
// expected missing-state failure (the room was purged out from under a queued
// event) from genuine database inconsistency. On any error determining room
// existence it returns false so the caller falls back to its default handling.
func (s *OutputRoomEventConsumer) roomPurged(ctx context.Context, roomIDStr string) bool {
	roomID, err := spec.NewRoomID(roomIDStr)
	if err != nil {
		return false
	}
	roomInfo, err := s.rsAPI.QueryRoomInfo(ctx, *roomID)
	return err == nil && roomInfo == nil
}

// partialStateServersForEvent reports the additional servers an outbound event
// must be sent to because the room is still in partial state (MSC3706 faster
// join). While a room is in partial state our federation joined_hosts table
// only holds the subset of servers from the partial /send_join response, so the
// returned servers are the ones the resident server reported were in the room.
// Remote events are not forwarded during partial state, signaled by skip=true.
func (s *OutputRoomEventConsumer) partialStateServersForEvent(
	roomID spec.RoomID, isLocalEvent bool,
) (servers []spec.ServerName, skip bool, err error) {
	roomInfo, err := s.rsAPI.QueryRoomInfo(s.ctx, roomID)
	if err != nil || roomInfo == nil {
		return nil, false, err
	}
	isPartialState, err := s.rsAPI.IsRoomPartialState(s.ctx, roomInfo.RoomNID)
	if err != nil || !isPartialState {
		return nil, false, err
	}
	if !isLocalEvent {
		return nil, true, nil
	}
	knownServers, err := s.rsAPI.GetPartialStateServers(s.ctx, roomInfo.RoomNID)
	if err != nil {
		return nil, false, err
	}
	servers = make([]spec.ServerName, 0, len(knownServers))
	for _, server := range knownServers {
		servers = append(servers, spec.ServerName(server))
	}
	return servers, false, nil
}

// joinedHostsAtEvent works out a list of matrix servers that were joined to
// the room at the event (including peeking ones)
// It is important to use the state at the event for sending messages because:
//
//  1. We shouldn't send messages to servers that weren't in the room.
//  2. If a server is kicked from the rooms it should still be told about the
//     kick event.
//
// Usually the list can be calculated locally, but sometimes it will need fetch
// events from the room server.
// Returns an error if there was a problem talking to the room server.
func (s *OutputRoomEventConsumer) joinedHostsAtEvent(
	ore api.OutputNewRoomEvent, oldJoinedHosts []types.JoinedHost,
) ([]spec.ServerName, error) {
	// Combine the delta into a single delta so that the adds and removes can
	// cancel each other out. This should reduce the number of times we need
	// to fetch a state event from the room server.
	combinedAdds, combinedRemoves := combineDeltas(
		ore.AddsStateEventIDs, ore.RemovesStateEventIDs,
		ore.StateBeforeAddsEventIDs, ore.StateBeforeRemovesEventIDs,
	)
	combinedAddsEvents, err := s.lookupStateEvents(combinedAdds, ore.Event.PDU)
	if err != nil {
		return nil, err
	}

	combinedAddsJoinedHosts, err := JoinedHostsFromEvents(s.ctx, combinedAddsEvents, s.rsAPI)
	if err != nil {
		return nil, err
	}

	removed := map[string]bool{}
	for _, eventID := range combinedRemoves {
		removed[eventID] = true
	}

	joined := map[spec.ServerName]bool{}
	for _, joinedHost := range oldJoinedHosts {
		if removed[joinedHost.MemberEventID] {
			// This m.room.member event is part of the current state of the
			// room, but not part of the state at the event we are processing
			// Therefore we can't use it to tell whether the server was in
			// the room at the event.
			continue
		}
		joined[joinedHost.ServerName] = true
	}

	for _, joinedHost := range combinedAddsJoinedHosts {
		// This m.room.member event was part of the state of the room at the
		// event, but isn't part of the current state of the room now.
		joined[joinedHost.ServerName] = true
	}

	// handle peeking hosts
	inboundPeeks, err := s.db.GetInboundPeeks(s.ctx, ore.Event.PDU.RoomID().String())
	if err != nil {
		return nil, err
	}
	for _, inboundPeek := range inboundPeeks {
		joined[inboundPeek.ServerName] = true
	}

	var result []spec.ServerName
	for serverName, include := range joined {
		if include {
			result = append(result, serverName)
		}
	}
	return result, nil
}

// JoinedHostsFromEvents turns a list of state events into a list of joined hosts.
// This errors if one of the events was invalid.
// It should be impossible for an invalid event to get this far in the pipeline.
func JoinedHostsFromEvents(ctx context.Context, evs []gomatrixserverlib.PDU, rsAPI api.FederationRoomserverAPI) ([]types.JoinedHost, error) {
	var joinedHosts []types.JoinedHost
	for _, ev := range evs {
		if ev.Type() != "m.room.member" || ev.StateKey() == nil {
			continue
		}
		membership, err := ev.Membership()
		if err != nil {
			return nil, err
		}
		if membership != spec.Join {
			continue
		}
		var domain spec.ServerName
		userID, err := rsAPI.QueryUserIDForSender(ctx, ev.RoomID(), spec.SenderID(*ev.StateKey()))
		if err != nil {
			if errors.As(err, new(base64.CorruptInputError)) {
				// Fallback to using the "old" way of getting the user domain, avoids
				// "illegal base64 data at input byte 0" errors
				// FIXME: we should do this in QueryUserIDForSender instead
				_, domain, err = gomatrixserverlib.SplitID('@', *ev.StateKey())
				if err != nil {
					return nil, err
				}
			} else {
				return nil, err
			}
		} else {
			domain = userID.Domain()
		}

		joinedHosts = append(joinedHosts, types.JoinedHost{
			MemberEventID: ev.EventID(), ServerName: domain,
		})
	}
	return joinedHosts, nil
}

// combineDeltas combines two deltas into a single delta.
// Assumes that the order of operations is add(1), remove(1), add(2), remove(2).
// Removes duplicate entries and redundant operations from each delta.
func combineDeltas(adds1, removes1, adds2, removes2 []string) (adds, removes []string) {
	addSet := map[string]bool{}
	removeSet := map[string]bool{}

	// combine processes each unique value in a list.
	// If the value is in the removeFrom set then it is removed from that set.
	// Otherwise it is added to the addTo set.
	combine := func(values []string, removeFrom, addTo map[string]bool) {
		processed := map[string]bool{}
		for _, value := range values {
			if processed[value] {
				continue
			}
			processed[value] = true
			if removeFrom[value] {
				delete(removeFrom, value)
			} else {
				addTo[value] = true
			}
		}
	}

	combine(adds1, nil, addSet)
	combine(removes1, addSet, removeSet)
	combine(adds2, removeSet, addSet)
	combine(removes2, addSet, removeSet)

	for value := range addSet {
		adds = append(adds, value)
	}
	for value := range removeSet {
		removes = append(removes, value)
	}
	return
}

// lookupStateEvents looks up the state events that are added by a new event.
func (s *OutputRoomEventConsumer) lookupStateEvents(
	addsStateEventIDs []string, event gomatrixserverlib.PDU,
) ([]gomatrixserverlib.PDU, error) {
	// Fast path if there aren't any new state events.
	if len(addsStateEventIDs) == 0 {
		return nil, nil
	}

	// Fast path if the only state event added is the event itself.
	if len(addsStateEventIDs) == 1 && addsStateEventIDs[0] == event.EventID() {
		return []gomatrixserverlib.PDU{event}, nil
	}

	missing := addsStateEventIDs
	var result []gomatrixserverlib.PDU

	// Check if event itself is being added.
	for _, eventID := range missing {
		if eventID == event.EventID() {
			result = append(result, event)
			break
		}
	}
	missing = missingEventsFrom(result, addsStateEventIDs)

	if len(missing) == 0 {
		return result, nil
	}

	// At this point the missing events are neither the event itself nor are
	// they present in our local database. Our only option is to fetch them
	// from the roomserver using the query API.
	eventReq := api.QueryEventsByIDRequest{EventIDs: missing, RoomID: event.RoomID().String()}
	var eventResp api.QueryEventsByIDResponse
	if err := s.rsAPI.QueryEventsByID(s.ctx, &eventReq, &eventResp); err != nil {
		return nil, err
	}

	for _, headeredEvent := range eventResp.Events {
		result = append(result, headeredEvent.PDU)
	}

	missing = missingEventsFrom(result, addsStateEventIDs)

	if len(missing) != 0 {
		return nil, fmt.Errorf(
			"missing %d state events IDs at event %q", len(missing), event.EventID(),
		)
	}

	return result, nil
}

func missingEventsFrom(events []gomatrixserverlib.PDU, required []string) []string {
	have := map[string]bool{}
	for _, event := range events {
		have[event.EventID()] = true
	}
	var missing []string
	for _, eventID := range required {
		if !have[eventID] {
			missing = append(missing, eventID)
		}
	}
	return missing
}
