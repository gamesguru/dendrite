// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package eventutil

import (
	"encoding/json"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/tidwall/gjson"
)

// NameContent is the event content for https://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-name
type NameContent struct {
	Name string `json:"name"`
}

// TopicContent is the event content for https://spec.matrix.org/v1.15/client-server-api/#mroomtopic
type TopicContent struct {
	Topic string `json:"topic"`
	// MTopic holds the topic in different mimetypes (MSC3765).
	MTopic *TopicContentBlock `json:"m.topic,omitempty"`
}

// TopicContentBlock is the m.topic content block of an m.room.topic event.
type TopicContentBlock struct {
	Text []TextRepresentation `json:"m.text"`
}

// TextRepresentation is one entry of an m.text content block. An empty
// mimetype means text/plain.
type TextRepresentation struct {
	Body     string `json:"body"`
	Mimetype string `json:"mimetype,omitempty"`
}

// NewTopicContent returns the content of an m.room.topic event for a plain
// text topic, with the text/plain representation in m.topic (MSC3765).
func NewTopicContent(topic string) TopicContent {
	return TopicContent{
		Topic:  topic,
		MTopic: &TopicContentBlock{Text: []TextRepresentation{{Body: topic, Mimetype: "text/plain"}}},
	}
}

// PlainTextTopic returns the plain text topic of m.room.topic content: the
// first text/plain representation in m.topic (MSC3765), or else the topic
// key, as Synapse does. It returns "" when neither is a string.
func PlainTextTopic(content []byte) string {
	for _, text := range gjson.GetBytes(content, `m\.topic.m\.text`).Array() {
		mimetype := text.Get("mimetype")
		if mimetype.Exists() && mimetype.Str != "text/plain" {
			continue
		}
		if body := text.Get("body"); body.Type == gjson.String {
			return body.Str
		}
	}
	if topic := gjson.GetBytes(content, "topic"); topic.Type == gjson.String {
		return topic.Str
	}
	return ""
}

type topicText struct {
	Body string `json:"body"`
}

type richTopic struct {
	Text []topicText `json:"m.text"`
}

// MarshalJSON includes the plain text topic in the extensible rich topic
// representation as well as the legacy field.
func (c TopicContent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Topic string    `json:"topic"`
		Rich  richTopic `json:"m.topic"`
	}{
		Topic: c.Topic,
		Rich:  richTopic{Text: []topicText{{Body: c.Topic}}},
	})
}

// GuestAccessContent is the event content for https://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-guest-access
type GuestAccessContent struct {
	GuestAccess string `json:"guest_access"`
}

// HistoryVisibilityContent is the event content for http://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-history-visibility
type HistoryVisibilityContent struct {
	HistoryVisibility string `json:"history_visibility"`
}

// CanonicalAlias is the event content for https://matrix.org/docs/spec/client_server/r0.6.0#m-room-canonical-alias
type CanonicalAlias struct {
	Alias string `json:"alias"`
}

// InitialPowerLevelsContent returns the initial values for m.room.power_levels on room creation
// if they have not been specified.
// http://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-power-levels
// https://github.com/matrix-org/synapse/blob/v0.19.2/synapse/handlers/room.py#L294
func InitialPowerLevelsContent(roomVersion gomatrixserverlib.IRoomVersion, roomCreator string) (c gomatrixserverlib.PowerLevelContent) {
	c.Defaults()
	c.Events = map[string]int64{
		"m.room.name":               50,  //nolint:mnd
		"m.room.power_levels":       100, //nolint:mnd
		"m.room.history_visibility": 100, //nolint:mnd
		"m.room.canonical_alias":    50,  //nolint:mnd
		"m.room.avatar":             50,  //nolint:mnd
		"m.room.tombstone":          100, //nolint:mnd
		"m.room.encryption":         100, //nolint:mnd
		"m.room.server_acl":         100, //nolint:mnd
	}
	c.Users = map[string]int64{}
	if roomVersion.PrivilegedCreators() {
		c.Events["m.room.tombstone"] = 150
	} else {
		c.Users[roomCreator] = 100
	}
	return c
}

// AliasesContent is the event content for http://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-aliases
type AliasesContent struct {
	Aliases []string `json:"aliases"`
}

// CanonicalAliasContent is the event content for http://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-canonical-alias
type CanonicalAliasContent struct {
	Alias string `json:"alias"`
}

// AvatarContent is the event content for http://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-avatar
type AvatarContent struct {
	Info          ImageInfo `json:"info,omitempty"`
	URL           string    `json:"url"`
	ThumbnailURL  string    `json:"thumbnail_url,omitempty"`
	ThumbnailInfo ImageInfo `json:"thumbnail_info,omitempty"`
}

// ImageInfo implements the ImageInfo structure from http://matrix.org/docs/spec/client_server/r0.2.0.html#m-room-avatar
type ImageInfo struct {
	Mimetype string `json:"mimetype"`
	Height   int64  `json:"h"`
	Width    int64  `json:"w"`
	Size     int64  `json:"size"`
}
