// Copyright 2024 New Vector Ltd.
// Copyright 2022 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package producers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/nats-io/nats.go"
	log "github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/syncapi/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// SyncAPIProducer produces events for the sync API server to consume.
type SyncAPIProducer struct {
	TopicReceiptEvent      string
	TopicSendToDeviceEvent string
	TopicTypingEvent       string
	TopicPresenceEvent     string
	TopicEventVisibility   string
	TopicDeviceListUpdate  string
	TopicSigningKeyUpdate  string
	JetStream              nats.JetStreamContext
	NATS                   *nats.Conn
	Config                 *config.FederationAPI
	UserAPI                userapi.FederationUserAPI
}

// eventVisibilityTimeout bounds how long a federation join waits for the sync
// API to expose the accepted join event. It is slightly longer than the sync
// API's own topology wait so a timeout there can still produce a response.
const eventVisibilityTimeout = 4 * time.Second

// WaitForEventVisibility asks the sync API to confirm that an event has reached
// its topology store. It returns nil when no sync API responder is available, so
// federation-only deployments keep working. A timeout or an error response is
// returned to the caller, which treats it as a warning rather than rejecting
// the already-accepted join.
func (p *SyncAPIProducer) WaitForEventVisibility(ctx context.Context, eventID string) error {
	if p == nil || p.NATS == nil || p.TopicEventVisibility == "" || eventID == "" {
		return nil
	}
	request := nats.NewMsg(p.TopicEventVisibility)
	request.Header.Set(jetstream.EventID, eventID)
	requestCtx, cancel := context.WithTimeout(ctx, eventVisibilityTimeout)
	defer cancel()
	response, err := p.NATS.RequestMsgWithContext(requestCtx, request)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) {
			return nil
		}
		return fmt.Errorf("sync API did not confirm event visibility: %w", err)
	}
	if errMsg := response.Header.Get("error"); errMsg != "" {
		return fmt.Errorf("sync API did not confirm event visibility: %s", errMsg)
	}
	return nil
}

func (p *SyncAPIProducer) SendReceipt(
	ctx context.Context,
	userID, roomID, eventID, receiptType, threadID string, timestamp spec.Timestamp,
) error {
	m := &nats.Msg{
		Subject: p.TopicReceiptEvent,
		Header:  nats.Header{},
	}
	m.Header.Set(jetstream.UserID, userID)
	m.Header.Set(jetstream.RoomID, roomID)
	m.Header.Set(jetstream.EventID, eventID)
	m.Header.Set("type", receiptType)
	m.Header.Set("thread_id", threadID)
	m.Header.Set("timestamp", fmt.Sprintf("%d", timestamp))

	log.WithFields(log.Fields{}).Tracef("Producing to topic '%s'", p.TopicReceiptEvent)
	_, err := jetstream.Publish(ctx, p.JetStream, m)
	return err
}

// SendToDevice queues a to-device message from a remote sender for each of
// the target's devices. Every device is attempted; the error reports the
// devices that could not be queued.
//
// A sender retries a refused transaction with the same message ID, so the
// publication for each device carries a message ID derived from it. The
// stream then stores a message queued by an earlier attempt only once, within
// its deduplication window.
func (p *SyncAPIProducer) SendToDevice(
	ctx context.Context, sender, userID, deviceID, eventType, messageID string,
	message json.RawMessage,
) error {
	devices := []string{}
	_, domain, err := gomatrixserverlib.SplitID('@', userID)
	if err != nil {
		return err
	}

	// If the event is targeted locally then we want to expand the wildcard
	// out into individual device IDs so that we can send them to each respective
	// device. If the event isn't targeted locally then we can't expand the
	// wildcard as we don't know about the remote devices, so instead we leave it
	// as-is, so that the federation sender can send it on with the wildcard intact.
	if p.Config.Matrix.IsLocalServerName(domain) && deviceID == "*" {
		var res userapi.QueryDevicesResponse
		err = p.UserAPI.QueryDevices(context.TODO(), &userapi.QueryDevicesRequest{ //nolint:contextcheck
			UserID: userID,
		}, &res)
		if err != nil {
			return err
		}
		for _, dev := range res.Devices {
			devices = append(devices, dev.ID)
		}
	} else {
		devices = append(devices, deviceID)
	}

	log.WithFields(log.Fields{
		"user_id":     userID,
		"num_devices": len(devices),
		"type":        eventType,
	}).Tracef("Producing to topic '%s'", p.TopicSendToDeviceEvent)
	var errs []error
	for _, device := range devices {
		ote := &types.OutputSendToDeviceEvent{
			UserID:   userID,
			DeviceID: device,
			SendToDeviceEvent: gomatrixserverlib.SendToDeviceEvent{
				Sender:  sender,
				Type:    eventType,
				Content: message,
			},
		}

		eventJSON, err := json.Marshal(ote)
		if err != nil {
			log.WithError(err).Error("sendToDevice failed json.Marshal")
			return err
		}
		m := nats.NewMsg(p.TopicSendToDeviceEvent)
		m.Data = eventJSON
		m.Header.Set("sender", sender)
		m.Header.Set(jetstream.UserID, userID)
		if messageID != "" {
			m.Header.Set(nats.MsgIdHdr, toDeviceMsgID(sender, messageID, userID, device))
		}

		if _, err = jetstream.Publish(ctx, p.JetStream, m); err != nil {
			log.WithError(err).WithField("device_id", device).Warn("sendToDevice failed to PublishMsg, trying further devices")
			errs = append(errs, fmt.Errorf("device %s: %w", device, err))
		}
	}
	return errors.Join(errs...)
}

// toDeviceMsgID identifies one device's copy of a remote to-device message.
// The specification makes message_id unique per sending device, and a
// sender's server reuses it when it retries.
func toDeviceMsgID(sender, messageID, userID, deviceID string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{sender, messageID, userID, deviceID}, "\x00")))
	return "fed-to-device-" + hex.EncodeToString(sum[:])
}

func (p *SyncAPIProducer) SendTyping(
	ctx context.Context, userID, roomID string, typing bool, timeoutMS int64,
) error {
	m := &nats.Msg{
		Subject: p.TopicTypingEvent,
		Header:  nats.Header{},
	}
	m.Header.Set(jetstream.UserID, userID)
	m.Header.Set(jetstream.RoomID, roomID)
	m.Header.Set("typing", strconv.FormatBool(typing))
	m.Header.Set("timeout_ms", strconv.Itoa(int(timeoutMS)))
	_, err := jetstream.Publish(ctx, p.JetStream, m)
	return err
}

func (p *SyncAPIProducer) SendPresence(
	ctx context.Context, userID string, presence types.Presence, statusMsg *string, lastActiveAgo int64,
) error {
	m := nats.NewMsg(p.TopicPresenceEvent)
	m.Header.Set(jetstream.UserID, userID)
	m.Header.Set("presence", presence.String())
	// A remote presence replaces the previous status. Pass an explicit
	// empty value for an omitted or null status so the sync consumer clears it.
	if statusMsg == nil {
		statusMsg = new(string)
	}
	m.Header.Set("status_msg", *statusMsg)
	lastActiveTS := spec.AsTimestamp(time.Now().Add(-(time.Duration(lastActiveAgo) * time.Millisecond)))

	m.Header.Set("last_active_ts", strconv.Itoa(int(lastActiveTS)))
	log.Tracef("Sending presence to syncAPI: %+v", m.Header)
	_, err := jetstream.Publish(ctx, p.JetStream, m)
	return err
}

func (p *SyncAPIProducer) SendDeviceListUpdate(
	ctx context.Context, deviceListUpdate spec.RawJSON, origin spec.ServerName,
) (err error) {
	m := nats.NewMsg(p.TopicDeviceListUpdate)
	m.Header.Set("origin", string(origin))
	m.Data = deviceListUpdate
	log.Debugf("Sending device list update: %+v", m.Header)
	_, err = jetstream.Publish(ctx, p.JetStream, m)
	return err
}

func (p *SyncAPIProducer) SendSigningKeyUpdate(
	ctx context.Context, data spec.RawJSON, origin spec.ServerName,
) (err error) {
	m := nats.NewMsg(p.TopicSigningKeyUpdate)
	m.Header.Set("origin", string(origin))
	m.Data = data

	log.Debugf("Sending signing key update")
	_, err = jetstream.Publish(ctx, p.JetStream, m)
	return err
}
