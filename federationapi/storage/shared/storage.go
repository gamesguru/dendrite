// Copyright 2024 New Vector Ltd.
// Copyright 2020 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package shared

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"

	federationapi "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/federationapi/storage/shared/receipt"
	"codefloe.com/pat-s/zendrite/federationapi/storage/tables"
	"codefloe.com/pat-s/zendrite/federationapi/types"
	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/caching"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
)

const (
	maxRetainedRetiredServerKeys = 3000
	notaryCursorTimestampSize    = 8

	// The rewrite marker is the join progress row holding the position of the
	// last replacement of all of a room's joined hosts. It cannot collide with
	// a Matrix event ID, which starts with $.
	latestRewriteMarker = "rewrite:latest"

	// The restore marker distinguishes snapshots from ordinary rewrites: a
	// delayed delta may still need applying after a rewrite, but not a restore.
	latestRestoreMarker = "restore:latest"

	// The membership marker likewise holds the position of the last output
	// which changed the joined hosts of a room.
	latestMembershipMarker = "members:latest"

	// The removed-join prefix precedes the event ID of a removed join in the row
	// holding the position of its removal, which a redelivered rewrite must
	// not undo. These rows last until all hosts are replaced at a later position.
	// Do not limit their number: a rewrite delivered after a dropped row would
	// bring back the server which left. There is at most one for each row of
	// federationsender_removed_state_events, which is not limited either.
	removedJoinPrefix = "removed:"
)

type Database struct {
	DB                       *sql.DB
	SQLite                   bool
	IsLocalServerName        func(spec.ServerName) bool
	Cache                    caching.FederationCache
	Writer                   sqlutil.Writer
	FederationQueuePDUs      tables.FederationQueuePDUs
	FederationQueueEDUs      tables.FederationQueueEDUs
	FederationQueueJSON      tables.FederationQueueJSON
	FederationJoinedHosts    tables.FederationJoinedHosts
	FederationBlacklist      tables.FederationBlacklist
	FederationAssumedOffline tables.FederationAssumedOffline
	FederationRelayServers   tables.FederationRelayServers
	FederationOutboundPeeks  tables.FederationOutboundPeeks
	FederationInboundPeeks   tables.FederationInboundPeeks
	NotaryServerKeysJSON     tables.FederationNotaryServerKeysJSON
	NotaryServerKeysMetadata tables.FederationNotaryServerKeysMetadata
	ServerSigningKeys        tables.FederationServerSigningKeys
	FederationRetryState     tables.FederationRetryState
}

func (d *Database) RewriteRoom(ctx context.Context, roomID, eventID string, hosts []types.JoinedHost, sequence uint64) ([]types.JoinedHost, error) {
	return d.updateRoom(ctx, roomID, hosts, nil, nil, true, eventID, sequence, "", false)
}

// RewriteRoomFromStream applies a rewrite tagged with the OutputRoomEvent
// stream incarnation, so sequence comparisons survive stream recreation.
func (d *Database) RewriteRoomFromStream(ctx context.Context, roomID, eventID string, hosts []types.JoinedHost, sequence uint64, incarnation string) ([]types.JoinedHost, error) {
	return d.updateRoom(ctx, roomID, hosts, nil, nil, true, eventID, sequence, incarnation, false)
}

// UpdateRoom updates the joined hosts for a room when processing a roomserver
// event from JetStream.
// It returns the previous hosts, or the added hosts when purgeRoomFirst is set.
func (d *Database) UpdateRoom(ctx context.Context, roomID string, addHosts []types.JoinedHost, removeHosts, keepRemoved []string, purgeRoomFirst bool, sequence uint64) ([]types.JoinedHost, error) {
	return d.updateRoom(ctx, roomID, addHosts, removeHosts, keepRemoved, purgeRoomFirst, "", sequence, "", false)
}

// UpdateRoomFromStream updates joined hosts using an OutputRoomEvent stream
// incarnation alongside the sequence.
func (d *Database) UpdateRoomFromStream(ctx context.Context, roomID string, addHosts []types.JoinedHost, removeHosts, keepRemoved []string, purgeRoomFirst bool, sequence uint64, incarnation string) ([]types.JoinedHost, error) {
	return d.updateRoom(ctx, roomID, addHosts, removeHosts, keepRemoved, purgeRoomFirst, "", sequence, incarnation, false)
}

// RestoreJoinedHosts replaces a room's joined hosts from its current state and
// records the restored joins after the stream's last published sequence.
func (d *Database) RestoreJoinedHosts(ctx context.Context, roomID string, hosts []types.JoinedHost, incarnation string, sequence uint64) error {
	_, err := d.updateRoom(ctx, roomID, hosts, nil, nil, true, "", sequence, incarnation, true)
	return err
}

func (d *Database) recordRoomStreamProgress(ctx context.Context, txn *sql.Tx, roomID, incarnation string, sequence uint64) error {
	// Insert first so SQLite takes its write lock before reading, instead of
	// starting a read transaction that must be upgraded later.
	result, err := txn.ExecContext(ctx,
		`INSERT INTO federationsender_room_stream_progress (room_id,stream_incarnation,stream_seq) VALUES ($1,$2,$3) ON CONFLICT (room_id) DO NOTHING`,
		roomID, incarnation, sequence)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted != 0 {
		// Old join-progress rows cannot be compared with this stream.
		_, err = txn.ExecContext(ctx, `DELETE FROM federationsender_join_progress WHERE room_id=$1`, roomID)
		return err
	}
	// Lock the existing row before comparing and updating it. PostgreSQL needs
	// FOR UPDATE to serialize concurrent writers; SQLite does not support it.
	query := `SELECT stream_incarnation,stream_seq FROM federationsender_room_stream_progress WHERE room_id=$1`
	if !d.SQLite {
		query += ` FOR UPDATE`
	}
	var previous string
	var previousSeq uint64
	if err = txn.QueryRowContext(ctx, query, roomID).Scan(&previous, &previousSeq); err != nil {
		return err
	}
	switch {
	case previous != incarnation:
		previousTime, previousErr := time.Parse(time.RFC3339Nano, previous)
		currentTime, currentErr := time.Parse(time.RFC3339Nano, incarnation)
		if previousErr == nil && currentErr == nil && currentTime.Before(previousTime) {
			return fmt.Errorf("%w: stale room output stream incarnation %s (current %s)", types.ErrMembershipSnapshotOvertaken, incarnation, previous)
		}
		if _, err = txn.ExecContext(ctx, `DELETE FROM federationsender_join_progress WHERE room_id=$1`, roomID); err != nil {
			return err
		}
		_, err = txn.ExecContext(ctx,
			`UPDATE federationsender_room_stream_progress SET stream_incarnation=$1,stream_seq=$2 WHERE room_id=$3`,
			incarnation, sequence, roomID)
		return err
	case sequence > previousSeq:
		_, err = txn.ExecContext(ctx,
			`UPDATE federationsender_room_stream_progress SET stream_seq=$1 WHERE room_id=$2`,
			sequence, roomID)
		return err
	default:
		return nil
	}
}

func (d *Database) restoredJoinPosition(ctx context.Context, txn *sql.Tx, roomID string) (uint64, bool, error) {
	var sequence uint64
	err := txn.QueryRowContext(ctx,
		`SELECT stream_seq FROM federationsender_room_stream_progress WHERE room_id=$1`,
		roomID,
	).Scan(&sequence)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return sequence + 1, true, nil
}

// removedJoins returns the joins of a room whose removal is still recorded.
func removedJoins(ctx context.Context, txn *sql.Tx, roomID string) (map[string]bool, error) {
	rows, err := txn.QueryContext(ctx,
		`SELECT event_id FROM federationsender_join_progress WHERE room_id=$1 AND event_id LIKE $2`,
		roomID, removedJoinPrefix+"%")
	if err != nil {
		return nil, err
	}
	defer internal.CloseAndLogIfError(ctx, rows, "removedJoins: failed to close rows")
	removed := make(map[string]bool)
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		removed[strings.TrimPrefix(id, removedJoinPrefix)] = true
	}
	return removed, rows.Err()
}

func (d *Database) updateRoom(
	ctx context.Context,
	roomID string,
	addHosts []types.JoinedHost,
	removeHosts, keepRemoved []string,
	purgeRoomFirst bool, rewriteID string, sequence uint64, incarnation string, restore bool,
) (joinedHosts []types.JoinedHost, err error) {
	err = sqlutil.RetrySQLiteBusy(ctx, sqlutil.SQLiteLockRetryPolicy, func() error {
		joinedHosts = nil
		return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
			var joinSequence uint64
			recordJoinProgress := false
			switch {
			case restore:
				if err := d.recordRoomStreamProgress(ctx, txn, roomID, incarnation, sequence); err != nil {
					return fmt.Errorf("record restored room stream progress: %w", err)
				}
				// Other output may have been consumed since the snapshot, as is
				// usual in a busy room. Only a membership change makes it old.
				var overtaken bool
				err := txn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM federationsender_join_progress
				WHERE room_id=$1 AND event_id=$2 AND stream_seq > $3)`, roomID, latestMembershipMarker, sequence).Scan(&overtaken)
				if err != nil {
					return fmt.Errorf("read latest membership position: %w", err)
				}
				if overtaken {
					return fmt.Errorf("%w: memberships changed after %d", types.ErrMembershipSnapshotOvertaken, sequence)
				}
				joinSequence = sequence + 1
				recordJoinProgress = true
			case sequence > 0:
				err := d.recordRoomStreamProgress(ctx, txn, roomID, incarnation, sequence)
				if errors.Is(err, types.ErrMembershipSnapshotOvertaken) {
					// Output of a stream which has been replaced since. The hosts
					// already reflect the newer stream, so only report them: the
					// event itself may still have to be sent.
					joinedHosts, err = d.FederationJoinedHosts.SelectJoinedHostsWithTx(ctx, txn, roomID)
					return err
				}
				if err != nil {
					return fmt.Errorf("record room stream progress: %w", err)
				}
				if rewriteID != "" || len(addHosts) > 0 || len(removeHosts) > 0 {
					// A newer replacement makes an old rewrite obsolete. Only a
					// restore covers ordinary deltas: an ordinary rewrite may be
					// delivered before a delta that still needs applying.
					marker := latestRewriteMarker
					if rewriteID == "" {
						marker = latestRestoreMarker
					}
					var overtaken bool
					err = txn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM federationsender_join_progress
					WHERE room_id=$1 AND event_id=$2 AND stream_seq >= $3)`, roomID, marker, sequence).Scan(&overtaken)
					if err != nil {
						return fmt.Errorf("read latest rewrite position: %w", err)
					}
					if overtaken {
						joinedHosts, err = d.FederationJoinedHosts.SelectJoinedHostsWithTx(ctx, txn, roomID)
						return err
					}
				}
				joinSequence = sequence
				recordJoinProgress = true
			default:
				restoreSequence, restored, err := d.restoredJoinPosition(ctx, txn, roomID)
				if err != nil {
					return fmt.Errorf("read restored join position: %w", err)
				}
				joinSequence = restoreSequence
				recordJoinProgress = restored
			}
			// Record the output that installed each join in the same transaction.
			// A later restoration can overtake a retried leave, even across restarts.
			forgetJoin := func(id string) error {
				_, err := txn.ExecContext(ctx, `DELETE FROM federationsender_join_progress WHERE room_id=$1 AND event_id=$2`, roomID, id)
				return err
			}
			recordPosition := func(id string, position uint64) error {
				_, err := txn.ExecContext(ctx, `INSERT INTO federationsender_join_progress (room_id,event_id,stream_seq)
				VALUES ($1,$2,$3) ON CONFLICT (room_id,event_id) DO UPDATE SET stream_seq=excluded.stream_seq
				WHERE federationsender_join_progress.stream_seq < excluded.stream_seq`, roomID, id, position)
				return err
			}
			recordJoin := func(id string) error {
				if !recordJoinProgress {
					return nil
				}
				if err := forgetJoin(removedJoinPrefix + id); err != nil {
					return err
				}
				return recordPosition(id, joinSequence)
			}
			if !restore && sequence > 0 && (rewriteID != "" || len(addHosts) > 0 || len(removeHosts) > 0) {
				if err := recordPosition(latestMembershipMarker, sequence); err != nil {
					return err
				}
			}
			if purgeRoomFirst {
				oldHosts, err := d.FederationJoinedHosts.SelectJoinedHostsWithTx(ctx, txn, roomID)
				if err != nil {
					return fmt.Errorf("d.FederationJoinedHosts.SelectJoinedHostsWithTx: %w", err)
				}
				if rewriteID != "" {
					// Record application atomically with the hosts. The prefix
					// cannot collide with a Matrix event ID (which starts with $).
					marker := "rewrite:" + rewriteID
					applied, lookupErr := d.FederationJoinedHosts.IsRemovedStateEvent(ctx, txn, roomID, marker)
					if lookupErr != nil {
						return lookupErr
					}
					if applied {
						joinedHosts = oldHosts
						return nil
					}
					if err = d.FederationJoinedHosts.InsertRemovedStateEvent(ctx, txn, roomID, marker); err != nil {
						return err
					}
				}
				removedLater := make(map[string]bool)
				if restore || (rewriteID != "" && sequence > 0) {
					if err = recordPosition(latestRewriteMarker, sequence); err != nil {
						return err
					}
					if restore {
						if err = recordPosition(latestRestoreMarker, sequence); err != nil {
							return err
						}
					}
					// Rewrites before this one are obsolete from now on, and so
					// are the removals which only they could undo.
					if _, err = txn.ExecContext(ctx, `DELETE FROM federationsender_join_progress
					WHERE room_id=$1 AND event_id LIKE $2 AND stream_seq <= $3`, roomID, removedJoinPrefix+"%", sequence); err != nil {
						return err
					}
					if removedLater, err = removedJoins(ctx, txn, roomID); err != nil {
						return err
					}
				}
				if err = d.FederationJoinedHosts.DeleteJoinedHostsForRoom(ctx, txn, roomID); err != nil {
					return fmt.Errorf("d.FederationJoinedHosts.DeleteJoinedHosts: %w", err)
				}
				newHosts := make(map[string]struct{}, len(addHosts))
				for _, add := range addHosts {
					newHosts[add.MemberEventID] = struct{}{}
				}
				for _, oldHost := range oldHosts {
					if _, ok := newHosts[oldHost.MemberEventID]; ok {
						continue
					}
					if err = d.FederationJoinedHosts.InsertRemovedStateEvent(ctx, txn, roomID, oldHost.MemberEventID); err != nil {
						return err
					}
					if err = forgetJoin(oldHost.MemberEventID); err != nil {
						return err
					}
				}
				for _, add := range addHosts {
					if removedLater[add.MemberEventID] {
						// A later applied removal supersedes a redelivered rewrite.
						continue
					}
					if slices.Contains(keepRemoved, add.MemberEventID) {
						removed, err := d.FederationJoinedHosts.IsRemovedStateEvent(ctx, txn, roomID, add.MemberEventID)
						if err != nil {
							return err
						}
						if removed {
							continue
						}
					}
					// A rewrite may bring back a state event which was
					// removed earlier; it is active again in this state.
					if err = d.FederationJoinedHosts.DeleteRemovedStateEvent(ctx, txn, roomID, add.MemberEventID); err != nil {
						return err
					}
					if err = recordJoin(add.MemberEventID); err != nil {
						return err
					}
					if err = d.FederationJoinedHosts.InsertJoinedHosts(ctx, txn, roomID, add.MemberEventID, add.ServerName); err != nil {
						return err
					}
					joinedHosts = append(joinedHosts, add)
				}
			} else {
				if joinedHosts, err = d.FederationJoinedHosts.SelectJoinedHostsWithTx(ctx, txn, roomID); err != nil {
					return err
				}
				removals := make([]string, 0, len(removeHosts))
				for _, eventID := range removeHosts {
					if sequence != 0 {
						var restored bool
						err = txn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM federationsender_join_progress
						WHERE room_id=$1 AND event_id=$2 AND stream_seq > $3)`, roomID, eventID, sequence).Scan(&restored)
						if err != nil {
							return err
						}
						if restored {
							continue
						}
					}
					removals = append(removals, eventID)
					if err = d.FederationJoinedHosts.InsertRemovedStateEvent(ctx, txn, roomID, eventID); err != nil {
						return err
					}
					if err = forgetJoin(eventID); err != nil {
						return err
					}
					if sequence > 0 {
						if err = recordPosition(removedJoinPrefix+eventID, sequence); err != nil {
							return err
						}
					}
				}
				for _, add := range addHosts {
					if slices.Contains(keepRemoved, add.MemberEventID) {
						removed, err := d.FederationJoinedHosts.IsRemovedStateEvent(ctx, txn, roomID, add.MemberEventID)
						if err != nil {
							return err
						}
						if removed {
							continue
						}
					}
					// State resolution can bring back a state event which was
					// removed earlier; it is active again in this state.
					if err = d.FederationJoinedHosts.DeleteRemovedStateEvent(ctx, txn, roomID, add.MemberEventID); err != nil {
						return err
					}
					if err = recordJoin(add.MemberEventID); err != nil {
						return err
					}
					if err = d.FederationJoinedHosts.InsertJoinedHosts(ctx, txn, roomID, add.MemberEventID, add.ServerName); err != nil {
						return err
					}
				}
				if err = d.FederationJoinedHosts.DeleteJoinedHosts(ctx, txn, removals); err != nil {
					return err
				}
			}
			return nil
		})
	})
	return
}

// GetJoinedHosts returns the currently joined hosts for room,
// as known to federationserver.
// Returns an error if something goes wrong.
func (d *Database) GetJoinedHosts(
	ctx context.Context, roomID string,
) ([]types.JoinedHost, error) {
	return d.FederationJoinedHosts.SelectJoinedHosts(ctx, roomID)
}

// GetAllJoinedHosts returns the currently joined hosts for
// all rooms known to the federation sender.
// Returns an error if something goes wrong.
func (d *Database) GetAllJoinedHosts(
	ctx context.Context,
) ([]spec.ServerName, error) {
	return d.FederationJoinedHosts.SelectAllJoinedHosts(ctx)
}

// GetRoomsWithJoinedHosts returns, in room ID order, up to limit rooms after
// afterRoomID which currently have at least one joined host. It is used by the MSC4521 catch-up worker to revisit rooms after
// missed events or a process pause.
func (d *Database) GetRoomsWithJoinedHosts(ctx context.Context, afterRoomID string, limit int) ([]string, error) {
	return d.FederationJoinedHosts.SelectRoomsWithJoinedHosts(ctx, afterRoomID, limit)
}

func (d *Database) GetJoinedHostsForRooms(
	ctx context.Context,
	roomIDs []string,
	excludeSelf,
	excludeBlacklisted bool,
) ([]spec.ServerName, error) {
	servers, err := d.FederationJoinedHosts.SelectJoinedHostsForRooms(ctx, roomIDs, excludeBlacklisted)
	if err != nil {
		return nil, err
	}
	if excludeSelf {
		for i, server := range servers {
			if d.IsLocalServerName(server) {
				copy(servers[i:], servers[i+1:])
				servers = servers[:len(servers)-1]
				break
			}
		}
	}
	return servers, nil
}

// StoreJSON adds a JSON blob into the queue JSON table and returns
// a NID. The NID will then be used when inserting the per-destination
// metadata entries.
func (d *Database) StoreJSON(
	ctx context.Context, js string,
) (*receipt.Receipt, error) {
	var nid int64
	var err error
	_ = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		nid, err = d.FederationQueueJSON.InsertQueueJSON(ctx, txn, js)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("d.insertQueueJSON: %w", err)
	}
	newReceipt := receipt.NewReceipt(nid)
	return &newReceipt, nil
}

func (d *Database) AddServerToBlacklist(
	serverName spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationBlacklist.InsertBlacklist(context.TODO(), txn, serverName)
	})
}

func (d *Database) RemoveServerFromBlacklist(
	serverName spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationBlacklist.DeleteBlacklist(context.TODO(), txn, serverName)
	})
}

func (d *Database) RemoveAllServersFromBlacklist() error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationBlacklist.DeleteAllBlacklist(context.TODO(), txn)
	})
}

func (d *Database) IsServerBlacklisted(
	serverName spec.ServerName,
) (bool, error) {
	return d.FederationBlacklist.SelectBlacklist(context.TODO(), nil, serverName)
}

func (d *Database) SetServerAssumedOffline(
	ctx context.Context,
	serverName spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationAssumedOffline.InsertAssumedOffline(ctx, txn, serverName)
	})
}

func (d *Database) RemoveServerAssumedOffline(
	ctx context.Context,
	serverName spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationAssumedOffline.DeleteAssumedOffline(ctx, txn, serverName)
	})
}

func (d *Database) RemoveAllServersAssumedOffline(
	ctx context.Context,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationAssumedOffline.DeleteAllAssumedOffline(ctx, txn)
	})
}

func (d *Database) IsServerAssumedOffline(
	ctx context.Context,
	serverName spec.ServerName,
) (bool, error) {
	return d.FederationAssumedOffline.SelectAssumedOffline(ctx, nil, serverName)
}

func (d *Database) P2PAddRelayServersForServer(
	ctx context.Context,
	serverName spec.ServerName,
	relayServers []spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationRelayServers.InsertRelayServers(ctx, txn, serverName, relayServers)
	})
}

func (d *Database) P2PGetRelayServersForServer(
	ctx context.Context,
	serverName spec.ServerName,
) ([]spec.ServerName, error) {
	return d.FederationRelayServers.SelectRelayServers(ctx, nil, serverName)
}

func (d *Database) P2PRemoveRelayServersForServer(
	ctx context.Context,
	serverName spec.ServerName,
	relayServers []spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationRelayServers.DeleteRelayServers(ctx, txn, serverName, relayServers)
	})
}

func (d *Database) P2PRemoveAllRelayServersForServer(
	ctx context.Context,
	serverName spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationRelayServers.DeleteAllRelayServers(ctx, txn, serverName)
	})
}

func (d *Database) AddOutboundPeek(
	ctx context.Context,
	serverName spec.ServerName,
	roomID string,
	peekID string,
	renewalInterval int64,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationOutboundPeeks.InsertOutboundPeek(ctx, txn, serverName, roomID, peekID, renewalInterval)
	})
}

func (d *Database) RenewOutboundPeek(
	ctx context.Context,
	serverName spec.ServerName,
	roomID string,
	peekID string,
	renewalInterval int64,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationOutboundPeeks.RenewOutboundPeek(ctx, txn, serverName, roomID, peekID, renewalInterval)
	})
}

func (d *Database) GetOutboundPeek(
	ctx context.Context,
	serverName spec.ServerName,
	roomID,
	peekID string,
) (*types.OutboundPeek, error) {
	return d.FederationOutboundPeeks.SelectOutboundPeek(ctx, nil, serverName, roomID, peekID)
}

func (d *Database) GetOutboundPeeks(
	ctx context.Context,
	roomID string,
) ([]types.OutboundPeek, error) {
	return d.FederationOutboundPeeks.SelectOutboundPeeks(ctx, nil, roomID)
}

func (d *Database) AddInboundPeek(
	ctx context.Context,
	serverName spec.ServerName,
	roomID string,
	peekID string,
	renewalInterval int64,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationInboundPeeks.InsertInboundPeek(ctx, txn, serverName, roomID, peekID, renewalInterval)
	})
}

func (d *Database) RenewInboundPeek(
	ctx context.Context,
	serverName spec.ServerName,
	roomID string,
	peekID string,
	renewalInterval int64,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationInboundPeeks.RenewInboundPeek(ctx, txn, serverName, roomID, peekID, renewalInterval)
	})
}

func (d *Database) GetInboundPeek(
	ctx context.Context,
	serverName spec.ServerName,
	roomID string,
	peekID string,
) (*types.InboundPeek, error) {
	return d.FederationInboundPeeks.SelectInboundPeek(ctx, nil, serverName, roomID, peekID)
}

func (d *Database) GetInboundPeeks(
	ctx context.Context,
	roomID string,
) ([]types.InboundPeek, error) {
	return d.FederationInboundPeeks.SelectInboundPeeks(ctx, nil, roomID)
}

func (d *Database) UpdateNotaryKeys(
	ctx context.Context,
	serverName spec.ServerName,
	serverKeys gomatrixserverlib.ServerKeys,
) error {
	err := d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		validUntil := serverKeys.ValidUntilTS
		// Servers MUST use the lesser of this field and 7 days into the future when determining if a key is valid.
		// This is to avoid a situation where an attacker publishes a key which is valid for a significant amount of
		// time without a way for the homeserver owner to revoke it.
		// https://spec.matrix.org/unstable/server-server-api/#querying-keys-through-another-server
		weekIntoFuture := time.Now().Add(7 * 24 * time.Hour)
		if weekIntoFuture.Before(validUntil.Time()) {
			validUntil = spec.AsTimestamp(weekIntoFuture)
		}
		// MSC4499 retains every authenticated body. A collision is not a reason
		// to discard the response; the metadata binding below moves to the
		// payload with the greatest valid_until_ts for ordinary queries.
		notaryID, err := d.NotaryServerKeysJSON.InsertJSONResponse(ctx, txn, serverKeys, serverName, validUntil)
		if err != nil {
			return err
		}
		// Update the metadata for the keys. A key ID listed in both maps is
		// retired (MSC4499), so process the active map first and let the
		// retirement below win; otherwise the retention row would lose its
		// expired_ts and the retired key would never be evicted.
		for keyID := range serverKeys.VerifyKeys {
			_, err = d.NotaryServerKeysMetadata.UpsertKey(ctx, txn, serverName, keyID, notaryID, validUntil)
			if err != nil {
				return err
			}
			if err = d.NotaryServerKeysMetadata.UpsertKeyRetention(ctx, txn, serverName, keyID, 0, true); err != nil {
				return err
			}
		}
		for keyID, oldKey := range serverKeys.OldVerifyKeys {
			_, err = d.NotaryServerKeysMetadata.UpsertKey(ctx, txn, serverName, keyID, notaryID, validUntil)
			if err != nil {
				return err
			}
			// 0 marks a current key in the retention table; keep retired keys
			// evictable even when the remote server sent no expired_ts.
			expiredTS := oldKey.ExpiredTS
			if expiredTS <= 0 {
				expiredTS = 1
			}
			if err = d.NotaryServerKeysMetadata.UpsertKeyRetention(ctx, txn, serverName, keyID, expiredTS, false); err != nil {
				return err
			}
		}
		if err := d.NotaryServerKeysMetadata.EvictRetiredKeys(ctx, txn, serverName, maxRetainedRetiredServerKeys); err != nil {
			return err
		}

		return d.pruneNotaryResponses(ctx, txn, serverName)
	})
	return err
}

// pruneNotaryResponses bounds payload retention. Origins commonly sign a new
// valid_until_ts on every request, so keeping every payload grows without
// limit. MSC4499 requires historical notary queries and trial verification to
// see every retained body, for which two anchor payloads per body suffice: the
// one with the greatest valid_until_ts listing it in verify_keys, and the one
// with the greatest expired_ts listing it in old_verify_keys. Payloads which
// are neither an anchor nor selected for ordinary queries are deleted.
func (d *Database) pruneNotaryResponses(ctx context.Context, txn *sql.Tx, serverName spec.ServerName) error {
	retainedIDs, err := d.NotaryServerKeysMetadata.SelectRetainedKeyIDs(ctx, txn, serverName)
	if err != nil {
		return err
	}
	retained := make(map[gomatrixserverlib.KeyID]struct{}, len(retainedIDs))
	for _, id := range retainedIDs {
		retained[id] = struct{}{}
	}
	all, err := d.NotaryServerKeysMetadata.SelectAllKeys(ctx, txn, serverName)
	if err != nil {
		return err
	}
	type body struct {
		keyID   gomatrixserverlib.KeyID
		key     string
		retired bool
	}
	type anchor struct {
		ts      spec.Timestamp
		digest  string
		payload int
	}
	anchors := make(map[body]anchor)
	for i, sk := range all {
		digest, err := canonicalPayloadDigest(sk)
		if err != nil {
			return err
		}
		consider := func(b body, ts spec.Timestamp) {
			best, ok := anchors[b]
			if !ok || ts > best.ts || (ts == best.ts && digest < best.digest) {
				anchors[b] = anchor{ts: ts, digest: digest, payload: i}
			}
		}
		for keyID, key := range sk.VerifyKeys {
			if _, keep := retained[keyID]; !keep {
				continue
			}
			consider(body{keyID: keyID, key: string(key.Key)}, sk.ValidUntilTS)
		}
		for keyID, key := range sk.OldVerifyKeys {
			if _, keep := retained[keyID]; !keep {
				continue
			}
			consider(body{keyID: keyID, key: string(key.Key), retired: true}, key.ExpiredTS)
		}
	}
	keep := make(map[int]bool, len(anchors))
	for _, a := range anchors {
		keep[a.payload] = true
	}
	for i, sk := range all {
		if keep[i] {
			continue
		}
		if err := d.NotaryServerKeysMetadata.DeleteUnreferencedJSONResponse(ctx, txn, serverName, sk.Raw); err != nil {
			return err
		}
	}
	return nil
}

func (d *Database) GetNotaryKeys(
	ctx context.Context,
	serverName spec.ServerName,
	optKeyIDs []gomatrixserverlib.KeyID,
) (sks []gomatrixserverlib.ServerKeys, err error) {
	sks, err = d.GetNotaryKeysIncludingExpired(ctx, serverName, optKeyIDs)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	valid := sks[:0]
	for _, serverKeys := range sks {
		if serverKeys.ValidUntilTS.Time().After(now) {
			valid = append(valid, serverKeys)
		}
	}
	return valid, nil
}

// GetNotaryKeysIncludingExpired returns the stored responses for the server,
// whether or not their valid_until_ts has passed.
func (d *Database) GetNotaryKeysIncludingExpired(
	ctx context.Context,
	serverName spec.ServerName,
	optKeyIDs []gomatrixserverlib.KeyID,
) (sks []gomatrixserverlib.ServerKeys, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		sks, err = d.NotaryServerKeysMetadata.SelectKeys(ctx, txn, serverName, optKeyIDs)
		return err
	})
	return sks, err
}

// GetNotaryKeyHistory returns one deterministic page of retained responses for
// the server that contain one of optKeyIDs. It does not use the ordinary
// metadata selection. The page is ordered by descending valid_until_ts, then
// ascending canonical payload digest. The from argument resumes after the
// position encoded in a previously returned cursor, even if the payload at that
// position has since been re-signed or pruned; the returned cursor is empty when
// no further payloads remain. A plain canonical payload digest is still accepted
// as a legacy cursor.
func (d *Database) GetNotaryKeyHistory(
	ctx context.Context, serverName spec.ServerName, optKeyIDs []gomatrixserverlib.KeyID, limit int, from string,
) (sks []gomatrixserverlib.ServerKeys, next string, err error) {
	err = d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		retainedIDs, err := d.NotaryServerKeysMetadata.SelectRetainedKeyIDs(ctx, txn, serverName)
		if err != nil {
			return err
		}
		retained := make(map[gomatrixserverlib.KeyID]struct{}, len(retainedIDs))
		for _, id := range retainedIDs {
			retained[id] = struct{}{}
		}
		all, err := d.NotaryServerKeysMetadata.SelectAllKeys(ctx, txn, serverName)
		if err != nil {
			return err
		}
		want := make(map[gomatrixserverlib.KeyID]struct{}, len(optKeyIDs))
		for _, id := range optKeyIDs {
			want[id] = struct{}{}
		}
		type payloadWithDigest struct {
			keys   gomatrixserverlib.ServerKeys
			digest string
		}
		seen := make(map[string]struct{}, len(all))
		items := make([]payloadWithDigest, 0, len(all))
		for _, sk := range all {
			matchedRetained := false
			for id := range sk.VerifyKeys {
				if _, ok := retained[id]; ok {
					if len(want) == 0 {
						matchedRetained = true
					} else if _, requested := want[id]; requested {
						matchedRetained = true
					}
				}
			}
			for id := range sk.OldVerifyKeys {
				if _, ok := retained[id]; ok {
					if len(want) == 0 {
						matchedRetained = true
					} else if _, requested := want[id]; requested {
						matchedRetained = true
					}
				}
			}
			if !matchedRetained {
				continue
			}
			if len(want) > 0 {
				matched := false
				for id := range want {
					if _, ok := sk.VerifyKeys[id]; ok {
						matched = true
						break
					}
					if _, ok := sk.OldVerifyKeys[id]; ok {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			}
			digest, digestErr := canonicalPayloadDigest(sk)
			if digestErr != nil {
				return digestErr
			}
			if _, ok := seen[digest]; ok {
				continue
			}
			seen[digest] = struct{}{}
			items = append(items, payloadWithDigest{keys: sk, digest: digest})
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].keys.ValidUntilTS != items[j].keys.ValidUntilTS {
				return items[i].keys.ValidUntilTS > items[j].keys.ValidUntilTS
			}
			return items[i].digest < items[j].digest
		})

		start := 0
		if from != "" {
			start = -1
			cursor, decodeErr := base64.RawURLEncoding.DecodeString(from)
			if decodeErr == nil {
				switch {
				case len(cursor) == sha256.Size:
					// Cursors issued before the timestamp encoding was added were
					// the canonical payload digest itself.
					for i := range items {
						if items[i].digest == from {
							start = i + 1
							break
						}
					}
				case len(cursor) >= notaryCursorTimestampSize:
					// Resume after the encoded sort position rather than looking
					// for the payload. The payload may have been replaced by a
					// newer valid_until_ts for the same body, or pruned.
					cursorTS := spec.Timestamp(binary.BigEndian.Uint64(cursor[:notaryCursorTimestampSize]))
					cursorDigest := string(cursor[notaryCursorTimestampSize:])
					start = sort.Search(len(items), func(i int) bool {
						if items[i].keys.ValidUntilTS != cursorTS {
							return items[i].keys.ValidUntilTS < cursorTS
						}
						return items[i].digest > cursorDigest
					})
				}
			}
			if start < 0 {
				return federationapi.ErrUnknownHistoricalCursor
			}
		}
		if limit <= 0 {
			limit = len(items)
		}
		end := start + limit
		if end > len(items) {
			end = len(items)
		}
		for i := start; i < end; i++ {
			sks = append(sks, items[i].keys)
		}
		if end < len(items) && end > start {
			// Encode the sort position (valid_until_ts and digest), not a row
			// identity, so refreshing the same body does not invalidate it.
			cursor := make([]byte, notaryCursorTimestampSize+len(items[end-1].digest))
			binary.BigEndian.PutUint64(cursor[:notaryCursorTimestampSize], uint64(items[end-1].keys.ValidUntilTS))
			copy(cursor[notaryCursorTimestampSize:], items[end-1].digest)
			next = base64.RawURLEncoding.EncodeToString(cursor)
		}
		return nil
	})
	return sks, next, err
}

// canonicalPayloadDigest implements the MSC4499 payload identity: SHA-256 over
// canonical JSON with signatures and unsigned removed.
func canonicalPayloadDigest(sk gomatrixserverlib.ServerKeys) (string, error) {
	var payload map[string]json.RawMessage
	raw := sk.Raw
	if len(raw) == 0 {
		encoded, err := json.Marshal(sk.ServerKeyFields)
		if err != nil {
			return "", err
		}
		raw = encoded
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", err
	}
	delete(payload, "signatures")
	delete(payload, "unsigned")
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	canonical, err := gomatrixserverlib.CanonicalJSON(encoded)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return base64.RawURLEncoding.EncodeToString(sum[:]), nil
}

func (d *Database) PurgeRoom(ctx context.Context, roomID string) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		if err := d.FederationJoinedHosts.DeleteJoinedHostsForRoom(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge joined hosts: %w", err)
		}
		if _, err := txn.ExecContext(ctx, "DELETE FROM federationsender_join_progress WHERE room_id=$1", roomID); err != nil {
			return err
		}
		if _, err := txn.ExecContext(ctx, "DELETE FROM federationsender_room_stream_progress WHERE room_id=$1", roomID); err != nil {
			return err
		}
		if err := d.FederationJoinedHosts.DeleteRemovedStateEventsForRoom(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge removed state events: %w", err)
		}
		if err := d.FederationInboundPeeks.DeleteInboundPeeks(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge inbound peeks: %w", err)
		}
		if err := d.FederationOutboundPeeks.DeleteOutboundPeeks(ctx, txn, roomID); err != nil {
			return fmt.Errorf("failed to purge outbound peeks: %w", err)
		}
		return nil
	})
}

// SetServerRetryState updates the retry state for a server (failure count and retry time).
func (d *Database) SetServerRetryState(
	ctx context.Context,
	serverName spec.ServerName,
	failureCount uint32,
	retryUntil time.Time,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationRetryState.UpsertRetryState(ctx, txn, serverName, failureCount, spec.AsTimestamp(retryUntil))
	})
}

// GetServerRetryState retrieves the retry state for a server.
func (d *Database) GetServerRetryState(
	ctx context.Context,
	serverName spec.ServerName,
) (failureCount uint32, retryUntil time.Time, exists bool, err error) {
	var retryUntilTs spec.Timestamp
	failureCount, retryUntilTs, exists, err = d.FederationRetryState.SelectRetryState(ctx, nil, serverName)
	if err != nil || !exists {
		return 0, time.Time{}, exists, err
	}
	return failureCount, retryUntilTs.Time(), true, nil
}

// GetAllServerRetryStates retrieves all retry states (for loading on startup).
func (d *Database) GetAllServerRetryStates(
	ctx context.Context,
) (map[spec.ServerName]types.RetryState, error) {
	return d.FederationRetryState.SelectAllRetryStates(ctx, nil)
}

// ClearServerRetryState removes the retry state for a server (called on success).
func (d *Database) ClearServerRetryState(
	ctx context.Context,
	serverName spec.ServerName,
) error {
	return d.Writer.Do(d.DB, nil, func(txn *sql.Tx) error {
		return d.FederationRetryState.DeleteRetryState(ctx, txn, serverName)
	})
}
