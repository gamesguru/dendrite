// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package producers

import (
	"context"
	"encoding/json"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sirupsen/logrus"

	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/userapi/api"
	"codefloe.com/pat-s/zendrite/userapi/storage"
)

// KeyChange produces key change events for the sync API and federation sender to consume.
type KeyChange struct {
	Topic     string
	JetStream JetStreamPublisher
	DB        storage.KeyChangeDatabase
}

// ProduceKeyChanges creates new change events for each key. The federation sender
// passes the keys on as they are and other servers replace their copy with them, so
// they must include the cross-signing signatures.
func (p *KeyChange) ProduceKeyChanges(keys []api.DeviceMessage) error {
	keys, err := p.DB.WithDeviceSignatures(context.Background(), keys)
	if err != nil {
		return err
	}
	return p.ProduceSignedKeyChanges(context.Background(), keys)
}

// storeKeyChangeTimeout bounds storing one key change before it is published.
const storeKeyChangeTimeout = 10 * time.Second

// ProduceSignedKeyChanges publishes keys already prepared by WithDeviceSignatures.
func (p *KeyChange) ProduceSignedKeyChanges(ctx context.Context, keys []api.DeviceMessage) error {
	userToDeviceCount := make(map[string]int)
	// The change ID and the update's stream ID link this notification to the
	// device-list update that caused it. /sync logs the key-change range it read,
	// so a notification can be matched to the update instead of just to a user.
	deviceChangeIDs := make(map[string][]int64)
	streamIDs := make(map[string][]int64)
	trace := logrus.IsLevelEnabled(logrus.TraceLevel)
	for _, key := range keys {
		// Each committed key change must get its own bounded chance to publish,
		// independent of a disconnected request and without a batch-wide deadline.
		announceCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeKeyChangeTimeout)
		id, err := p.DB.StoreKeyChange(announceCtx, key.UserID)
		cancel()
		if err != nil {
			return err
		}
		key.DeviceChangeID = id
		value, err := json.Marshal(key)
		if err != nil {
			return err
		}

		m := &nats.Msg{
			Subject: p.Topic,
			Header:  nats.Header{},
		}
		m.Header.Set(jetstream.UserID, key.UserID)
		m.Data = value

		_, err = p.JetStream.PublishMsg(m)
		if err != nil {
			return err
		}

		userToDeviceCount[key.UserID]++
		if trace {
			deviceChangeIDs[key.UserID] = append(deviceChangeIDs[key.UserID], id)
			streamIDs[key.UserID] = append(streamIDs[key.UserID], key.StreamID)
		}
	}
	for userID, count := range userToDeviceCount {
		logrus.WithFields(logrus.Fields{
			"user_id":           userID,
			"num_key_changes":   count,
			"device_change_ids": deviceChangeIDs[userID],
			"stream_ids":        streamIDs[userID],
		}).Tracef("Produced to key change topic '%s'", p.Topic)
	}
	return nil
}

func (p *KeyChange) ProduceSigningKeyUpdate(key api.CrossSigningKeyUpdate) error {
	output := &api.DeviceMessage{
		Type: api.TypeCrossSigningUpdate,
		OutputCrossSigningKeyUpdate: &api.OutputCrossSigningKeyUpdate{
			CrossSigningKeyUpdate: key,
		},
	}

	id, err := p.DB.StoreKeyChange(context.Background(), key.UserID)
	if err != nil {
		return err
	}
	output.DeviceChangeID = id

	value, err := json.Marshal(output)
	if err != nil {
		return err
	}

	m := &nats.Msg{
		Subject: p.Topic,
		Header:  nats.Header{},
	}
	m.Header.Set(jetstream.UserID, key.UserID)
	m.Data = value

	_, err = p.JetStream.PublishMsg(m)
	if err != nil {
		return err
	}

	logrus.WithFields(logrus.Fields{
		"user_id": key.UserID,
	}).Tracef("Produced to cross-signing update topic '%s'", p.Topic)
	return nil
}
