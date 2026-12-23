package api

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/fclient"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"

	asAPI "codefloe.com/pat-s/zendrite/appservice/api"
	fsAPI "codefloe.com/pat-s/zendrite/federationapi/api"
	"codefloe.com/pat-s/zendrite/roomserver/types"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

// ErrResyncFrontierChanged is returned when the room's latest events changed
// before a partial-state resync could atomically replace current state.
var ErrResyncFrontierChanged = errors.New("room frontier changed during partial state resync")

// ErrInvalidID is an error returned if the userID is invalid.
type ErrInvalidID struct {
	Err error
}

func (e ErrInvalidID) Error() string {
	return e.Err.Error()
}

// ErrNotAllowed is an error returned if the user is not allowed
// to execute some action (e.g. invite).
type ErrNotAllowed struct {
	Err error
}

func (e ErrNotAllowed) Error() string {
	return e.Err.Error()
}

// ErrRoomUnknownOrNotAllowed is an error return if either the provided
// room ID does not exist, or points to a room that the requester does
// not have access to.
type ErrRoomUnknownOrNotAllowed struct {
	Err error
}

func (e ErrRoomUnknownOrNotAllowed) Error() string {
	return e.Err.Error()
}

type RestrictedJoinAPI interface {
	CurrentStateEvent(ctx context.Context, roomID spec.RoomID, eventType string, stateKey string) (gomatrixserverlib.PDU, error)
	InvitePending(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (bool, error)
	RestrictedRoomJoinInfo(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID, localServerName spec.ServerName) (*gomatrixserverlib.RestrictedRoomJoinInfo, error)
	QueryRoomInfo(ctx context.Context, roomID spec.RoomID) (*types.RoomInfo, error)
	QueryServerJoinedToRoom(ctx context.Context, req *QueryServerJoinedToRoomRequest, res *QueryServerJoinedToRoomResponse) error
	UserJoinedToRoom(ctx context.Context, roomID types.RoomNID, senderID spec.SenderID) (bool, error)
	LocallyJoinedUsers(ctx context.Context, roomVersion gomatrixserverlib.RoomVersion, roomNID types.RoomNID) ([]gomatrixserverlib.PDU, error)
}

type DefaultRoomVersionAPI interface {
	// Returns the default room version used.
	DefaultRoomVersion() gomatrixserverlib.RoomVersion
}

// CapabilitiesAPI exposes server-configured Matrix capabilities to clients.
type CapabilitiesAPI interface {
	// AutoForgetOnLeaveEnabled reports whether the server automatically
	// marks rooms as forgotten when a local user transitions to leave or
	// ban. Backs the m.forget_forced_upon_leave capability.
	AutoForgetOnLeaveEnabled() bool
}

// RoomserverInputAPI is used to write events to the room server.
type RoomserverInternalAPI interface {
	SyncRoomserverAPI
	AppserviceRoomserverAPI
	ClientRoomserverAPI
	UserRoomserverAPI
	FederationRoomserverAPI
	QuerySenderIDAPI
	UserRoomPrivateKeyCreator
	DefaultRoomVersionAPI

	// needed to avoid chicken and egg scenario when setting up the
	// interdependencies between the roomserver and other input APIs
	SetFederationAPI(fsAPI fsAPI.RoomserverFederationAPI, keyRing *gomatrixserverlib.KeyRing)
	SetAppserviceAPI(asAPI asAPI.AppServiceInternalAPI)
	SetUserAPI(userAPI userapi.RoomserverUserAPI)

	// QueryAuthChain returns the entire auth chain for the event IDs given.
	// The response includes the events in the request.
	// Omits without error for any missing auth events. There will be no duplicates.
	// Used in MSC2836.
	QueryAuthChain(
		ctx context.Context,
		req *QueryAuthChainRequest,
		res *QueryAuthChainResponse,
	) error

	// RoomsWithACLs returns all room IDs for rooms with ACLs
	RoomsWithACLs(ctx context.Context) ([]string, error)
	// EmptyRooms returns all rooms that the local server has left.
	EmptyRooms(ctx context.Context) ([]string, error)
	// AutoPurgeRoom asynchronously purges the given room and tracks it as
	// in-flight in the PurgeTracker. Idempotent: subsequent calls for the
	// same room while a purge is running are coalesced. reason is a short
	// label included in log lines (e.g. "event", "startup_sweep").
	AutoPurgeRoom(ctx context.Context, roomID, reason string)
	// ScheduleAutoPurgeIfEligible evaluates the given room against the
	// configured AutoPurgeMode and schedules an async purge if eligible.
	// Used by /forget to fire a check after the last non-forgotten
	// membership disappears under on_all_forgotten.
	ScheduleAutoPurgeIfEligible(ctx context.Context, roomID string)
}

type UserRoomPrivateKeyCreator interface {
	// GetOrCreateUserRoomPrivateKey gets the user room key for the specified user. If no key exists yet, a new one is created.
	GetOrCreateUserRoomPrivateKey(ctx context.Context, userID spec.UserID, roomID spec.RoomID) (ed25519.PrivateKey, error)
	StoreUserRoomPublicKey(ctx context.Context, senderID spec.SenderID, userID spec.UserID, roomID spec.RoomID) error
}

type InputRoomEventsAPI interface {
	InputRoomEvents(
		ctx context.Context,
		req *InputRoomEventsRequest,
		res *InputRoomEventsResponse,
	)
}

type QuerySenderIDAPI interface {
	QuerySenderIDForUser(ctx context.Context, roomID spec.RoomID, userID spec.UserID) (*spec.SenderID, error)
	QueryUserIDForSender(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (*spec.UserID, error)
}

// Query the latest events and state for a room from the room server.
type QueryLatestEventsAndStateAPI interface {
	QueryLatestEventsAndState(ctx context.Context, req *QueryLatestEventsAndStateRequest, res *QueryLatestEventsAndStateResponse) error
}

// QueryBulkStateContent does a bulk query for state event content in the given rooms.
type QueryBulkStateContentAPI interface {
	QueryBulkStateContent(ctx context.Context, req *QueryBulkStateContentRequest, res *QueryBulkStateContentResponse) error
}

// QueryMediaReferences asks which joined rooms reference an exact mxc:// URI.
type QueryMediaReferencesAPI interface {
	QueryMediaReferences(ctx context.Context, req *QueryMediaReferencesRequest, res *QueryMediaReferencesResponse) error
}

type QueryEventsAPI interface {
	// QueryEventsByID queries a list of events by event ID for one room. If no room is specified, it will try to determine
	// which room to use by querying the first events roomID.
	QueryEventsByID(
		ctx context.Context,
		req *QueryEventsByIDRequest,
		res *QueryEventsByIDResponse,
	) error
	// QueryCurrentState retrieves the requested state events. If state events are not found, they will be missing from
	// the response.
	QueryCurrentState(ctx context.Context, req *QueryCurrentStateRequest, res *QueryCurrentStateResponse) error
}

type QueryRoomHierarchyAPI interface {
	// Traverse the room hierarchy using the provided walker up to the provided limit,
	// returning a new walker which can be used to fetch the next page.
	//
	// If limit is -1, this is treated as no limit, and the entire hierarchy will be traversed.
	//
	// If returned walker is nil, then there are no more rooms left to traverse. This method does not modify the provided walker, so it
	// can be cached.
	QueryNextRoomHierarchyPage(ctx context.Context, walker RoomHierarchyWalker, limit int) (
		hierarchyRooms []fclient.RoomHierarchyRoom,
		inaccessibleRooms []string,
		hierarchyWalker *RoomHierarchyWalker,
		err error,
	)
}

type QueryMembershipAPI interface {
	QueryMembershipForSenderID(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID, res *QueryMembershipForUserResponse) error
	QueryMembershipForUser(ctx context.Context, req *QueryMembershipForUserRequest, res *QueryMembershipForUserResponse) error
	QueryMembershipsForRoom(ctx context.Context, req *QueryMembershipsForRoomRequest, res *QueryMembershipsForRoomResponse) error
	QueryRoomVersionForRoom(ctx context.Context, roomID string) (gomatrixserverlib.RoomVersion, error)

	// QueryMembershipAtEvent queries the memberships at the given events.
	// Returns a map from eventID to *types.HeaderedEvent of membership events.
	QueryMembershipAtEvent(
		ctx context.Context,
		roomID spec.RoomID,
		eventIDs []string,
		senderID spec.SenderID,
	) (map[string]*types.HeaderedEvent, error)
}

// PartialStateAwaiterAPI lets a request wait for a room's partial state resync (MSC3706).
type PartialStateAwaiterAPI interface {
	// GetPartialStateRoomIDs returns the room IDs of all rooms currently in partial state.
	GetPartialStateRoomIDs(ctx context.Context) ([]string, error)
	// AwaitRoomFullState blocks until the room has full state or the context ends.
	// It also waits for syncapi to store the resynced state. A room that is not
	// partial returns at once unless syncapi is still catching up.
	AwaitRoomFullState(ctx context.Context, roomID string) error
	// AwaitRoomResyncComplete blocks until the roomserver has finished populating
	// its state. It does not wait for syncapi storage to catch up.
	AwaitRoomResyncComplete(ctx context.Context, roomID string) error
	// AckUnPartialStated tells the roomserver that the sync API has taken in the state
	// of a room that finished its resync, which releases the requests waiting for it.
	AckUnPartialStated(roomID string)
}

// API functions required by the syncapi.
type SyncRoomserverAPI interface {
	PartialStateAwaiterAPI
	QueryLatestEventsAndStateAPI
	QueryBulkStateContentAPI
	QuerySenderIDAPI
	QueryMembershipAPI
	QueryRoomsForUser(ctx context.Context, userID spec.UserID, desiredMembership string) ([]spec.RoomID, error)
	// QuerySharedUsers returns a list of users who share at least 1 room in common with the given user.
	QuerySharedUsers(ctx context.Context, req *QuerySharedUsersRequest, res *QuerySharedUsersResponse) error
	// QueryEventsByID queries a list of events by event ID for one room. If no room is specified, it will try to determine
	// which room to use by querying the first events roomID.
	QueryEventsByID(
		ctx context.Context,
		req *QueryEventsByIDRequest,
		res *QueryEventsByIDResponse,
	) error

	// Query the state after a list of events in a room from the room server.
	QueryStateAfterEvents(
		ctx context.Context,
		req *QueryStateAfterEventsRequest,
		res *QueryStateAfterEventsResponse,
	) error

	// Query a given amount (or less) of events prior to a given set of events.
	PerformBackfill(
		ctx context.Context,
		req *PerformBackfillRequest,
		res *PerformBackfillResponse,
	) error

	// GetPartialStateRoomIDs returns the room IDs of all rooms currently in partial state (MSC3706 faster joins).
	// Used by sync to filter rooms that may have incomplete state.
	GetPartialStateRoomIDs(ctx context.Context) ([]string, error)

	// QueryServerBannedFromRoom and QueryServerAllowedToSeeEvent guard the
	// federation timestamp_to_event endpoint, which the sync API serves.
	QueryServerBannedFromRoom(ctx context.Context, req *QueryServerBannedFromRoomRequest, res *QueryServerBannedFromRoomResponse) error
	QueryServerAllowedToSeeEvent(ctx context.Context, serverName spec.ServerName, eventID string, roomID string) (allowed bool, err error)
	// QueryErasedUsers returns the subset of userIDs that asked for erasure
	// when deactivating their account (MSC4025).
	QueryErasedUsers(ctx context.Context, userIDs []string) (map[string]struct{}, error)
}

type AppserviceRoomserverAPI interface {
	QuerySenderIDAPI
	// QuerySharedUsers returns the users who share a room with the given
	// user, to deliver presence to application services (MSC2409).
	QuerySharedUsers(ctx context.Context, req *QuerySharedUsersRequest, res *QuerySharedUsersResponse) error
	// QueryEventsByID queries a list of events by event ID for one room. If no room is specified, it will try to determine
	// which room to use by querying the first events roomID.
	QueryEventsByID(
		ctx context.Context,
		req *QueryEventsByIDRequest,
		res *QueryEventsByIDResponse,
	) error
	// Query a list of membership events for a room
	QueryMembershipsForRoom(
		ctx context.Context,
		req *QueryMembershipsForRoomRequest,
		res *QueryMembershipsForRoomResponse,
	) error
	// Get all known aliases for a room ID
	GetAliasesForRoomID(
		ctx context.Context,
		req *GetAliasesForRoomIDRequest,
		res *GetAliasesForRoomIDResponse,
	) error
}

type ClientRoomserverAPI interface {
	PartialStateAwaiterAPI
	InputRoomEventsAPI
	QueryLatestEventsAndStateAPI
	QueryBulkStateContentAPI
	QueryMediaReferencesAPI
	QueryEventsAPI
	QuerySenderIDAPI
	UserRoomPrivateKeyCreator
	QueryRoomHierarchyAPI
	DefaultRoomVersionAPI
	CapabilitiesAPI

	QueryMembershipForUser(ctx context.Context, req *QueryMembershipForUserRequest, res *QueryMembershipForUserResponse) error
	QueryMembershipsForRoom(ctx context.Context, req *QueryMembershipsForRoomRequest, res *QueryMembershipsForRoomResponse) error
	QueryRoomsForUser(ctx context.Context, userID spec.UserID, desiredMembership string) ([]spec.RoomID, error)
	QueryStateAfterEvents(ctx context.Context, req *QueryStateAfterEventsRequest, res *QueryStateAfterEventsResponse) error
	// QueryKnownUsers returns a list of users that we know about from our joined rooms.
	QueryKnownUsers(ctx context.Context, req *QueryKnownUsersRequest, res *QueryKnownUsersResponse) error
	QueryRoomVersionForRoom(ctx context.Context, roomID string) (gomatrixserverlib.RoomVersion, error)
	QueryPublishedRooms(ctx context.Context, req *QueryPublishedRoomsRequest, res *QueryPublishedRoomsResponse) error

	GetRoomIDForAlias(ctx context.Context, req *GetRoomIDForAliasRequest, res *GetRoomIDForAliasResponse) error
	GetAliasesForRoomID(ctx context.Context, req *GetAliasesForRoomIDRequest, res *GetAliasesForRoomIDResponse) error

	PerformCreateRoom(ctx context.Context, userID spec.UserID, roomID spec.RoomID, createRequest *PerformCreateRoomRequest) (string, *util.JSONResponse)
	// PerformRoomUpgrade upgrades a room to a newer version
	PerformRoomUpgrade(ctx context.Context, roomID string, userID spec.UserID, roomVersion gomatrixserverlib.RoomVersion, additionalCreators []string) (newRoomID string, err error)
	PerformAdminEvacuateRoom(ctx context.Context, roomID string) (affected []string, err error)
	PerformAdminEvacuateUser(ctx context.Context, userID string) (affected []string, err error)
	PerformAdminPurgeRoom(ctx context.Context, roomID string) error
	PerformAdminDownloadState(ctx context.Context, roomID, userID string, serverName spec.ServerName) error
	PerformAdminBridgeState(ctx context.Context, roomID, userID string, extraEventIDs []string) error
	// PerformAdminRepairState re-resolves the room's state together with the
	// state after fromEventID, using only events this server already holds.
	PerformAdminRepairState(ctx context.Context, roomID, fromEventID string, dryRun bool) (*RepairStateResult, error)
	// QueryRoomReconciliationState returns the room's MSC4521 event set and frame.
	QueryRoomReconciliationState(ctx context.Context, req *QueryRoomReconciliationStateRequest, res *QueryRoomReconciliationStateResponse) error
	// PerformAdminFetchEvent fetches eventID from serverName over federation and
	// feeds it through the normal input path as if it had arrived via /send.
	// The outcome is read back from storage: "accepted", "rejected" or "not_stored".
	PerformAdminFetchEvent(ctx context.Context, roomID, eventID string, serverName spec.ServerName) (outcome string, err error)
	// PerformAdminRefetchEvents replaces stored hash-pruned copies using complete
	// copies fetched from candidate servers. Candidates can include operator
	// supplied servers, historical residents, the sender and room domains, and
	// currently joined hosts. Results are keyed by event ID; one failure does not
	// stop the rest.
	PerformAdminRefetchEvents(ctx context.Context, events []AdminRefetchEvent, dryRun bool) map[string]string
	// PerformAdminImportEvents ingests operator-supplied PDUs into roomID as new
	// events, oldest depth first, after verifying their signatures. origin is
	// asked for any prev or auth events the batch lacks. Results are per input
	// line; one failure does not stop the rest.
	PerformAdminImportEvents(ctx context.Context, roomID string, pdus []json.RawMessage, origin spec.ServerName) ([]AdminImportResult, error)
	AdminQueryEmptyRooms(ctx context.Context) ([]string, error)
	PerformPeek(ctx context.Context, req *PerformPeekRequest) (roomID string, err error)
	PerformUnpeek(ctx context.Context, roomID, userID, deviceID string) error
	PerformInvite(ctx context.Context, req *PerformInviteRequest) error
	PerformJoin(ctx context.Context, req *PerformJoinRequest) (roomID string, joinedVia spec.ServerName, err error)
	PerformLeave(ctx context.Context, req *PerformLeaveRequest, res *PerformLeaveResponse) error
	PerformKnock(ctx context.Context, req *PerformKnockRequest) (roomID string, err error)
	PerformPublish(ctx context.Context, req *PerformPublishRequest) error
	// PerformForget forgets a rooms history for a specific user
	PerformForget(ctx context.Context, req *PerformForgetRequest, resp *PerformForgetResponse) error

	// Sets a room alias, as provided sender, pointing to the provided room ID.
	//
	// If err is nil, then the returned boolean indicates if the alias is already in use.
	// If true, then the alias has not been set to the provided room, as it already in use.
	SetRoomAlias(ctx context.Context, senderID spec.SenderID, roomID spec.RoomID, alias string) (aliasAlreadyExists bool, err error)

	// RemoveRoomAlias(ctx context.Context, req *RemoveRoomAliasRequest, res *RemoveRoomAliasResponse) error
	// Removes a room alias, as provided sender.
	//
	// Returns whether the alias was found, whether it was removed, and an error (if any occurred)
	RemoveRoomAlias(ctx context.Context, senderID spec.SenderID, alias string) (aliasFound bool, aliasRemoved bool, err error)

	SigningIdentityFor(ctx context.Context, roomID spec.RoomID, senderID spec.UserID) (fclient.SigningIdentity, error)

	InsertReportedEvent(
		ctx context.Context,
		roomID, eventID, reportingUserID, reason string,
		score int64,
	) (int64, error)
	QueryAdminEventReports(ctx context.Context, from, limit uint64, backwards bool, userID, roomID string) ([]QueryAdminEventReportsResponse, int64, error)
	QueryAdminEventReport(ctx context.Context, reportID uint64) (QueryAdminEventReportResponse, error)
	PerformAdminDeleteEventReport(ctx context.Context, reportID uint64) error
	// InsertReportedRoom stores a room report (MSC4151).
	InsertReportedRoom(ctx context.Context, roomID, reportingUserID, reason string) (int64, error)
	QueryAdminRoomReports(ctx context.Context, from, limit uint64, backwards bool, userID, roomID string) ([]QueryAdminRoomReportsResponse, int64, error)
	// InsertReportedUser stores a user report (MSC4260).
	InsertReportedUser(ctx context.Context, targetUserID, reportingUserID, reason string) (int64, error)
	QueryAdminUserReports(ctx context.Context, from, limit uint64, backwards bool, userID, targetUserID string) ([]QueryAdminUserReportsResponse, int64, error)
	// QueryAnnotationExists reports whether the sender already has an
	// unredacted annotation of the given event type and key on the target
	// event, which the sender may then not send again (MSC2677). An
	// annotation produced by the given client transaction, if any, is not
	// counted, so that a retry of that transaction is not rejected.
	QueryAnnotationExists(ctx context.Context, roomID, targetEventID string, senderID spec.SenderID, eventType, key string, transactionID *TransactionID) (bool, error)
}

type UserRoomserverAPI interface {
	QueryEventsByID(ctx context.Context, req *QueryEventsByIDRequest, res *QueryEventsByIDResponse) error
	QuerySenderIDAPI
	QueryLatestEventsAndStateAPI
	KeyserverRoomserverAPI
	QueryCurrentState(ctx context.Context, req *QueryCurrentStateRequest, res *QueryCurrentStateResponse) error
	QueryMembershipsForRoom(ctx context.Context, req *QueryMembershipsForRoomRequest, res *QueryMembershipsForRoomResponse) error
	PerformAdminEvacuateUser(ctx context.Context, userID string) (affected []string, err error)
	// PerformUserErasure marks a local user as erased (MSC4025), or clears
	// the mark when erased is false.
	PerformUserErasure(ctx context.Context, userID spec.UserID, erased bool) error
	PerformJoin(ctx context.Context, req *PerformJoinRequest) (roomID string, joinedVia spec.ServerName, err error)
	JoinedUserCount(ctx context.Context, roomID string) (int, error)
}

type FederationRoomserverAPI interface {
	RestrictedJoinAPI
	InputRoomEventsAPI
	QueryLatestEventsAndStateAPI
	QueryBulkStateContentAPI
	QuerySenderIDAPI
	QueryRoomHierarchyAPI
	QueryMembershipAPI
	UserRoomPrivateKeyCreator
	AssignRoomNID(ctx context.Context, roomID spec.RoomID, roomVersion gomatrixserverlib.RoomVersion) (roomNID types.RoomNID, err error)
	SigningIdentityFor(ctx context.Context, roomID spec.RoomID, senderID spec.UserID) (fclient.SigningIdentity, error)
	// QueryServerBannedFromRoom returns whether a server is banned from a room by server ACLs.
	QueryServerBannedFromRoom(ctx context.Context, req *QueryServerBannedFromRoomRequest, res *QueryServerBannedFromRoomResponse) error
	GetRoomIDForAlias(ctx context.Context, req *GetRoomIDForAliasRequest, res *GetRoomIDForAliasResponse) error
	// QueryEventsByID queries a list of events by event ID for one room. If no room is specified, it will try to determine
	// which room to use by querying the first events roomID.
	QueryEventsByID(ctx context.Context, req *QueryEventsByIDRequest, res *QueryEventsByIDResponse) error
	// QueryRoomReconciliationState returns the room's non-rejected timeline
	// event IDs and forward extremities for MSC4521 reconciliation.
	QueryRoomReconciliationState(ctx context.Context, req *QueryRoomReconciliationStateRequest, res *QueryRoomReconciliationStateResponse) error
	// Query to get state and auth chain for a (potentially hypothetical) event.
	// Takes lists of PrevEventIDs and AuthEventsIDs and uses them to calculate
	// the state and auth chain to return.
	QueryStateAndAuthChain(ctx context.Context, req *QueryStateAndAuthChainRequest, res *QueryStateAndAuthChainResponse) error
	QueryPublishedRooms(ctx context.Context, req *QueryPublishedRoomsRequest, res *QueryPublishedRoomsResponse) error
	// Query missing events for a room from roomserver
	QueryMissingEvents(ctx context.Context, req *QueryMissingEventsRequest, res *QueryMissingEventsResponse) error
	// Query whether a server is allowed to see an event
	QueryServerAllowedToSeeEvent(ctx context.Context, serverName spec.ServerName, eventID string, roomID string) (allowed bool, err error)
	// QueryServerEventVisibility reports whether a server is allowed to see
	// an event, and whether it must get a redacted copy because the sender
	// is erased and the server had no member in the room at the event.
	QueryServerEventVisibility(ctx context.Context, serverName spec.ServerName, event gomatrixserverlib.PDU) (allowed, redact bool, err error)
	QueryRoomsForUser(ctx context.Context, userID spec.UserID, desiredMembership string) ([]spec.RoomID, error)
	QueryRestrictedJoinAllowed(ctx context.Context, roomID spec.RoomID, senderID spec.SenderID) (string, error)
	PerformInboundPeek(ctx context.Context, req *PerformInboundPeekRequest, res *PerformInboundPeekResponse) error
	HandleInvite(ctx context.Context, event *types.HeaderedEvent) error
	// RetractPendingMembership applies a kick or ban received over federation
	// to a local user's invite or knock for a room this server is not in,
	// reporting whether it did. Such events cannot be authorized against the
	// room state, so only the inviter can rescind an invite, and only servers
	// named by the knock's room state can reject a knock.
	RetractPendingMembership(ctx context.Context, event *types.HeaderedEvent) (bool, error)

	PerformInvite(ctx context.Context, req *PerformInviteRequest) error
	// Query a given amount (or less) of events prior to a given set of events.
	PerformBackfill(ctx context.Context, req *PerformBackfillRequest, res *PerformBackfillResponse) error

	IsKnownRoom(ctx context.Context, roomID spec.RoomID) (bool, error)
	StateQuerier() gomatrixserverlib.StateQuerier

	// MSC3706 Partial State Join methods
	// SetRoomPartialState marks a room as having partial state after a faster join
	// deviceListStreamID is the current device list stream position at join time (for device list replay)
	// joinEventID is the join event that started the partial state, which must already be stored.
	SetRoomPartialState(ctx context.Context, roomNID types.RoomNID, joinEventID string, joinedVia string, serversInRoom []string, deviceListStreamID int64) error
	// IsRoomPartialState returns true if the room has partial state
	IsRoomPartialState(ctx context.Context, roomNID types.RoomNID) (bool, error)
	// ClearRoomPartialState removes the partial state flag from a room
	// Returns the device list stream ID that was stored at join time for device list replay
	ClearRoomPartialState(ctx context.Context, roomNID types.RoomNID) (deviceListStreamID int64, err error)
	// GetPartialStateServers returns servers known to be in a partial state room
	GetPartialStateServers(ctx context.Context, roomNID types.RoomNID) ([]string, error)
	// PerformLeave makes a local user leave a room
	PerformLeave(ctx context.Context, req *PerformLeaveRequest, res *PerformLeaveResponse) error
	// GetPartialStateJoinServer returns the server we joined through for a partial state room
	GetPartialStateJoinServer(ctx context.Context, roomNID types.RoomNID) (string, error)
	// GetPartialStateJoinEventID returns the join event that started the partial state, or "" if unknown
	GetPartialStateJoinEventID(ctx context.Context, roomNID types.RoomNID) (string, error)
	// GetPartialStateDeviceListStreamID returns the device list stream ID for a partial state room
	GetPartialStateDeviceListStreamID(ctx context.Context, roomNID types.RoomNID) (int64, error)
	// GetAllPartialStateRooms returns all rooms with partial state
	GetAllPartialStateRooms(ctx context.Context) ([]types.RoomNID, error)
	// RoomInfoByNID returns room information for the given room NID
	RoomInfoByNID(ctx context.Context, roomNID types.RoomNID) (*types.RoomInfo, error)
	// LatestEventIDs returns the latest event IDs and state snapshot for a room
	LatestEventIDs(ctx context.Context, roomNID types.RoomNID) ([]string, types.StateSnapshotNID, int64, error)
	// RoomIDFromNID returns the room ID for a given room NID
	RoomIDFromNID(ctx context.Context, roomNID types.RoomNID) (string, error)
	// NotifyUnPartialStated notifies observers that a room has completed its partial state resync
	// This wakes up any callers waiting in AwaitFullState for this room
	NotifyUnPartialStated(roomID string)
	// UpdateCurrentStateAfterResync updates the current state and memberships after a partial state resync.
	// This is called after state events have been stored as outliers via SendStateAsOutliers.
	// It creates a new state snapshot from the stored events, calculates the state delta,
	// updates the membership table, and notifies downstream components (syncapi).
	// stateEventIDs are the state events fetched during resync. expectedLatestEventIDs
	// anchorStateIDs, if not empty, is the state before the join that started the
	// partial state; the events received since then get the state they would have had
	// with it. expectedLatestEventIDs is the frontier from which the state was built; a changed frontier aborts
	// the update so the resync worker can retry from the newer events.
	UpdateCurrentStateAfterResync(ctx context.Context, roomID string, stateEventIDs, anchorStateIDs, expectedLatestEventIDs []string) error
}

type KeyserverRoomserverAPI interface {
	QueryLeftUsers(ctx context.Context, req *QueryLeftUsersRequest, res *QueryLeftUsersResponse) error
	QueryUsersSharingRoomWithLocal(ctx context.Context, req *QueryUsersSharingRoomWithLocalRequest, res *QueryUsersSharingRoomWithLocalResponse) error
	// GetPartialStateRoomIDs returns the rooms this server only has partial state for (MSC3706).
	GetPartialStateRoomIDs(ctx context.Context) ([]string, error)
	// QueryMembershipsForRoom returns the memberships of a room.
	QueryMembershipsForRoom(ctx context.Context, req *QueryMembershipsForRoomRequest, res *QueryMembershipsForRoomResponse) error
	// QueryRoomsForUser returns the rooms the user has the given membership in.
	QueryRoomsForUser(ctx context.Context, userID spec.UserID, desiredMembership string) ([]spec.RoomID, error)
	// RegisterUnPartialStatedHook registers a function to call whenever a room finishes
	// its partial state resync, for components that must act once its members are known.
	RegisterUnPartialStatedHook(hook func(ctx context.Context, roomID string))
	// TakeMembersJoinedDuringPartialState returns who was joined to the room before its
	// resync state was applied, once it completed. The result is not ok when that is not known.
	TakeMembersJoinedDuringPartialState(roomID string) (members PartialStateMembers, ok bool)
	// QueryMembersJoinedAfterPartialJoin returns the users who joined a partial state
	// room after we did, while it still has partial state.
	QueryMembersJoinedAfterPartialJoin(ctx context.Context, roomID string) ([]string, error)
}

// AdminImportResult is the outcome of one imported PDU. Outcome is "accepted",
// "rejected", "not_stored", "duplicate", "invalid: ..." or "error: ...".
type AdminImportResult struct {
	Line    int    `json:"line"`
	EventID string `json:"event_id,omitempty"`
	Outcome string `json:"outcome"`
}

// AdminRefetchEvent names one event whose stored copy should be replaced by a
// complete one. Server is an optional explicit first candidate; the sender's
// homeserver is one of the fallback candidates.
type AdminRefetchEvent struct {
	RoomID  string          `json:"room_id"`
	EventID string          `json:"event_id"`
	Server  spec.ServerName `json:"server,omitempty"`
	// Servers are tried in order after Server and before the sender's homeserver,
	// historical residents, and other room servers.
	Servers []spec.ServerName `json:"servers,omitempty"`
}

// RepairStateChange is one state key whose value a state repair changes. An
// empty Old means the key was missing, an empty New that it is dropped.
type RepairStateChange struct {
	Type     string `json:"type"`
	StateKey string `json:"state_key"`
	Old      string `json:"old_event_id,omitempty"`
	New      string `json:"new_event_id,omitempty"`
}

// RepairStateResult describes what a state repair changed, or would change.
type RepairStateResult struct {
	DryRun  bool                `json:"dry_run"`
	Changes []RepairStateChange `json:"changes"`
}
