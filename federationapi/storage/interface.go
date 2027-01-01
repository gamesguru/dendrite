// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package storage

import (
	"context"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	"codefloe.com/pat-s/zendrite/federationapi/storage/shared/receipt"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
)

type Database interface {
	P2PDatabase
	gomatrixserverlib.KeyDatabase

	// Sequence is the OutputRoomEvent stream position, or zero for updates outside the stream.
	// RewriteRoom applies a room output rewrite once, keyed by its carrier event.
	RewriteRoom(ctx context.Context, roomID, eventID string, hosts []types.JoinedHost, sequence uint64) ([]types.JoinedHost, error)
	// UpdateRoom updates the joined hosts of a room and returns those from
	// before the update. Added hosts whose member event is in keepRemoved are
	// left out if that event was removed before. If purgeRoomFirst is set,
	// addHosts replace all of the room's hosts.
	UpdateRoom(ctx context.Context, roomID string, addHosts []types.JoinedHost, removeHosts, keepRemoved []string, purgeRoomFirst bool, sequence uint64) (joinedHosts []types.JoinedHost, err error)

	GetJoinedHosts(ctx context.Context, roomID string) ([]types.JoinedHost, error)
	GetAllJoinedHosts(ctx context.Context) ([]spec.ServerName, error)
	GetRoomsWithJoinedHosts(ctx context.Context, afterRoomID string, limit int) ([]string, error)
	// GetJoinedHostsForRooms returns the complete set of servers in the rooms given.
	GetJoinedHostsForRooms(ctx context.Context, roomIDs []string, excludeSelf, excludeBlacklisted bool) ([]spec.ServerName, error)

	StoreJSON(ctx context.Context, js string) (*receipt.Receipt, error)

	GetPendingPDUs(ctx context.Context, serverName spec.ServerName, limit int) (pdus map[*receipt.Receipt]*rstypes.HeaderedEvent, err error)
	GetPendingEDUs(ctx context.Context, serverName spec.ServerName, limit int) (edus map[*receipt.Receipt]*gomatrixserverlib.EDU, err error)

	AssociatePDUWithDestinations(ctx context.Context, destinations map[spec.ServerName]struct{}, dbReceipt *receipt.Receipt) error
	AssociateEDUWithDestinations(ctx context.Context, destinations map[spec.ServerName]struct{}, dbReceipt *receipt.Receipt, eduType string, expireEDUTypes map[string]time.Duration) error

	CleanPDUs(ctx context.Context, serverName spec.ServerName, receipts []*receipt.Receipt) error
	CleanEDUs(ctx context.Context, serverName spec.ServerName, receipts []*receipt.Receipt) error

	GetPendingPDUServerNames(ctx context.Context) ([]spec.ServerName, error)
	GetPendingEDUServerNames(ctx context.Context) ([]spec.ServerName, error)

	// these don't have contexts passed in as we want things to happen regardless of the request context
	AddServerToBlacklist(serverName spec.ServerName) error
	RemoveServerFromBlacklist(serverName spec.ServerName) error
	RemoveAllServersFromBlacklist() error
	IsServerBlacklisted(serverName spec.ServerName) (bool, error)

	// Adds the server to the list of assumed offline servers.
	// If the server already exists in the table, nothing happens and returns success.
	SetServerAssumedOffline(ctx context.Context, serverName spec.ServerName) error
	// Removes the server from the list of assumed offline servers.
	// If the server doesn't exist in the table, nothing happens and returns success.
	RemoveServerAssumedOffline(ctx context.Context, serverName spec.ServerName) error
	// Purges all entries from the assumed offline table.
	RemoveAllServersAssumedOffline(ctx context.Context) error
	// Gets whether the provided server is present in the table.
	// If it is present, returns true. If not, returns false.
	IsServerAssumedOffline(ctx context.Context, serverName spec.ServerName) (bool, error)

	// SetServerRetryState updates the retry state for a server (failure count and retry time)
	SetServerRetryState(ctx context.Context, serverName spec.ServerName, failureCount uint32, retryUntil time.Time) error
	// GetServerRetryState retrieves the retry state for a server
	GetServerRetryState(ctx context.Context, serverName spec.ServerName) (failureCount uint32, retryUntil time.Time, exists bool, err error)
	// GetAllServerRetryStates retrieves all retry states (for loading on startup)
	GetAllServerRetryStates(ctx context.Context) (map[spec.ServerName]types.RetryState, error)
	// ClearServerRetryState removes the retry state for a server (called on success)
	ClearServerRetryState(ctx context.Context, serverName spec.ServerName) error

	AddOutboundPeek(ctx context.Context, serverName spec.ServerName, roomID, peekID string, renewalInterval int64) error
	RenewOutboundPeek(ctx context.Context, serverName spec.ServerName, roomID, peekID string, renewalInterval int64) error
	GetOutboundPeek(ctx context.Context, serverName spec.ServerName, roomID, peekID string) (*types.OutboundPeek, error)
	GetOutboundPeeks(ctx context.Context, roomID string) ([]types.OutboundPeek, error)

	AddInboundPeek(ctx context.Context, serverName spec.ServerName, roomID, peekID string, renewalInterval int64) error
	RenewInboundPeek(ctx context.Context, serverName spec.ServerName, roomID, peekID string, renewalInterval int64) error
	GetInboundPeek(ctx context.Context, serverName spec.ServerName, roomID, peekID string) (*types.InboundPeek, error)
	GetInboundPeeks(ctx context.Context, roomID string) ([]types.InboundPeek, error)

	// Update the notary with the given server keys from the given server name.
	UpdateNotaryKeys(ctx context.Context, serverName spec.ServerName, serverKeys gomatrixserverlib.ServerKeys) error
	// Query the notary for the server keys for the given server. If `optKeyIDs` is not empty, multiple server keys may be returned (between 1 - len(optKeyIDs))
	// such that the combination of all server keys will include all the `optKeyIDs`.
	GetNotaryKeys(ctx context.Context, serverName spec.ServerName, optKeyIDs []gomatrixserverlib.KeyID) ([]gomatrixserverlib.ServerKeys, error)
	// GetNotaryKeysIncludingExpired is GetNotaryKeys without the check that a
	// response's valid_until_ts is still in the future.
	GetNotaryKeysIncludingExpired(ctx context.Context, serverName spec.ServerName, optKeyIDs []gomatrixserverlib.KeyID) ([]gomatrixserverlib.ServerKeys, error)
	// GetNotaryKeyHistory returns one page of retained responses for the server
	// that contain one of optKeyIDs, including payloads superseded in metadata.
	// An empty optKeyIDs matches every retained response, and limit <= 0 returns
	// all remaining payloads. from is an opaque cursor returned by an earlier
	// page; it remains valid when a payload is re-signed with a later
	// valid_until_ts, and a plain canonical payload digest is accepted as a
	// legacy cursor. The returned cursor is empty when no further payloads
	// remain.
	// Returns api.ErrUnknownHistoricalCursor when from is not a usable cursor.
	GetNotaryKeyHistory(ctx context.Context, serverName spec.ServerName, optKeyIDs []gomatrixserverlib.KeyID, limit int, from string) ([]gomatrixserverlib.ServerKeys, string, error)
	// DeleteExpiredEDUs cleans up expired EDUs
	DeleteExpiredEDUs(ctx context.Context) error

	PurgeRoom(ctx context.Context, roomID string) error
}

type P2PDatabase interface {
	// Stores the given list of servers as relay servers for the provided destination server.
	// Providing duplicates will only lead to a single entry and won't lead to an error.
	P2PAddRelayServersForServer(ctx context.Context, serverName spec.ServerName, relayServers []spec.ServerName) error

	// Get the list of relay servers associated with the provided destination server.
	// If no entry exists in the table, an empty list is returned and does not result in an error.
	P2PGetRelayServersForServer(ctx context.Context, serverName spec.ServerName) ([]spec.ServerName, error)

	// Deletes any entries for the provided destination server that match the provided relayServers list.
	// If any of the provided servers don't match an entry, nothing happens and no error is returned.
	P2PRemoveRelayServersForServer(ctx context.Context, serverName spec.ServerName, relayServers []spec.ServerName) error

	// Deletes all entries for the provided destination server.
	// If the destination server doesn't exist in the table, nothing happens and no error is returned.
	P2PRemoveAllRelayServersForServer(ctx context.Context, serverName spec.ServerName) error
}
