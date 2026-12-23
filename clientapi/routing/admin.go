package routing

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/nats-io/nats.go"
	"github.com/sirupsen/logrus"

	clientapi "codefloe.com/pat-s/zendrite/clientapi/api"
	"codefloe.com/pat-s/zendrite/internal"
	"codefloe.com/pat-s/zendrite/internal/eventutil"
	"codefloe.com/pat-s/zendrite/internal/httputil"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/setup/jetstream"
	"codefloe.com/pat-s/zendrite/setup/process"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

var validRegistrationTokenRegex = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,64}$`)

const maxAdminReportPagination = uint64(1<<63 - 1)

func nextAdminReportToken(from uint64, pageLength int, total int64) (uint64, bool) {
	if total <= 0 || from >= uint64(total) || pageLength <= 0 {
		return 0, false
	}
	next := from + uint64(pageLength)
	return next, next < uint64(total)
}

func invalidAdminReportPagination(from, limit uint64) bool {
	return from > maxAdminReportPagination || limit > maxAdminReportPagination
}

func AdminCreateNewRegistrationToken(req *http.Request, cfg *config.ClientAPI, userAPI userapi.ClientUserAPI) util.JSONResponse {
	if !cfg.RegistrationRequiresToken {
		return util.JSONResponse{
			Code: http.StatusForbidden,
			JSON: spec.Forbidden("Registration via tokens is not enabled on this homeserver"),
		}
	}
	request := struct {
		Token       string `json:"token"`
		UsesAllowed *int32 `json:"uses_allowed,omitempty"`
		ExpiryTime  *int64 `json:"expiry_time,omitempty"`
		Length      int32  `json:"length"`
	}{}

	if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON(fmt.Sprintf("Failed to decode request body: %s", err)),
		}
	}

	token := request.Token
	usesAllowed := request.UsesAllowed
	expiryTime := request.ExpiryTime
	length := request.Length

	if len(token) == 0 {
		if length == 0 {
			// length not provided in request. Assign default value of 16.
			length = 16
		}
		// token not present in request body. Hence, generate a random token.
		if length <= 0 || length > 64 {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.BadJSON("length must be greater than zero and not greater than 64"),
			}
		}
		token = util.RandomString(int(length))
	}

	if len(token) > 64 { //nolint:mnd
		// Token present in request body, but is too long.
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("token must not be longer than 64"),
		}
	}

	isTokenValid := validRegistrationTokenRegex.Match([]byte(token))
	if !isTokenValid {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("token must consist only of characters matched by the regex [A-Za-z0-9._~-]{1,64}"),
		}
	}
	// At this point, we have a valid token, either through request body or through random generation.
	if usesAllowed != nil && *usesAllowed < 0 {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("uses_allowed must be a non-negative integer or null"),
		}
	}
	if expiryTime != nil && spec.Timestamp(*expiryTime).Time().Before(time.Now()) {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("expiry_time must not be in the past"),
		}
	}
	pending := int32(0)
	completed := int32(0)
	// If usesAllowed or expiryTime is 0, it means they are not present in the request. NULL (indicating unlimited uses / no expiration will be persisted in DB)
	registrationToken := &clientapi.RegistrationToken{
		Token:       &token,
		UsesAllowed: usesAllowed,
		Pending:     &pending,
		Completed:   &completed,
		ExpiryTime:  expiryTime,
	}
	created, err := userAPI.PerformAdminCreateRegistrationToken(req.Context(), registrationToken)
	if !created {
		return util.JSONResponse{
			Code: http.StatusConflict,
			JSON: map[string]string{
				"error": fmt.Sprintf("token: %s already exists", token),
			},
		}
	}
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: err,
		}
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: map[string]any{
			"token":        token,
			"uses_allowed": internal.PtrOrNil(usesAllowed),
			"pending":      pending,
			"completed":    completed,
			"expiry_time":  internal.PtrOrNil(expiryTime),
		},
	}
}

func AdminListRegistrationTokens(req *http.Request, cfg *config.ClientAPI, userAPI userapi.ClientUserAPI) util.JSONResponse {
	queryParams := req.URL.Query()
	returnAll := true
	valid := true
	validQuery, ok := queryParams["valid"]
	if ok {
		returnAll = false
		validValue, err := strconv.ParseBool(validQuery[0])
		if err != nil {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.BadJSON("invalid 'valid' query parameter"),
			}
		}
		valid = validValue
	}
	tokens, err := userAPI.PerformAdminListRegistrationTokens(req.Context(), returnAll, valid)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.ErrorUnknown,
		}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: map[string]any{
			"registration_tokens": tokens,
		},
	}
}

func AdminGetRegistrationToken(req *http.Request, cfg *config.ClientAPI, userAPI userapi.ClientUserAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	tokenText := vars["token"]
	token, err := userAPI.PerformAdminGetRegistrationToken(req.Context(), tokenText)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound(fmt.Sprintf("token: %s not found", tokenText)),
		}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: token,
	}
}

func AdminDeleteRegistrationToken(req *http.Request, cfg *config.ClientAPI, userAPI userapi.ClientUserAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	tokenText := vars["token"]
	err = userAPI.PerformAdminDeleteRegistrationToken(req.Context(), tokenText)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: err,
		}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: map[string]any{},
	}
}

func AdminUpdateRegistrationToken(req *http.Request, cfg *config.ClientAPI, userAPI userapi.ClientUserAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	tokenText := vars["token"]
	request := make(map[string]*int64)
	if err = json.NewDecoder(req.Body).Decode(&request); err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON(fmt.Sprintf("Failed to decode request body: %s", err)),
		}
	}
	newAttributes := make(map[string]any)
	usesAllowed, ok := request["uses_allowed"]
	if ok {
		// Only add usesAllowed to newAtrributes if it is present and valid
		if usesAllowed != nil && *usesAllowed < 0 {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.BadJSON("uses_allowed must be a non-negative integer or null"),
			}
		}
		newAttributes["usesAllowed"] = usesAllowed
	}
	expiryTime, ok := request["expiry_time"]
	if ok {
		// Only add expiryTime to newAtrributes if it is present and valid
		if expiryTime != nil && spec.Timestamp(*expiryTime).Time().Before(time.Now()) {
			return util.JSONResponse{
				Code: http.StatusBadRequest,
				JSON: spec.BadJSON("expiry_time must not be in the past"),
			}
		}
		newAttributes["expiryTime"] = expiryTime
	}
	if len(newAttributes) == 0 {
		// No attributes to update. Return existing token
		return AdminGetRegistrationToken(req, cfg, userAPI)
	}
	updatedToken, err := userAPI.PerformAdminUpdateRegistrationToken(req.Context(), tokenText, newAttributes)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound(fmt.Sprintf("token: %s not found", tokenText)),
		}
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: *updatedToken,
	}
}

func AdminEvacuateRoom(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}

	affected, err := rsAPI.PerformAdminEvacuateRoom(req.Context(), vars["roomID"])
	if err != nil {
		var roomNoExists eventutil.ErrRoomNoExists
		if errors.As(err, &roomNoExists) {
			return util.JSONResponse{
				Code: http.StatusNotFound,
				JSON: spec.NotFound(err.Error()),
			}
		}
		logrus.WithError(err).WithField("roomID", vars["roomID"]).Error("Failed to evacuate room")
		return util.ErrorResponse(err)
	}
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: map[string]any{
			"affected": affected,
		},
	}
}

func AdminEvacuateUser(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}

	affected, err := rsAPI.PerformAdminEvacuateUser(req.Context(), vars["userID"])
	if err != nil {
		logrus.WithError(err).WithField("userID", vars["userID"]).Error("Failed to evacuate user")
		return util.MessageResponse(http.StatusBadRequest, err.Error())
	}

	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: map[string]any{
			"affected": affected,
		},
	}
}

func AdminPurgeRoom(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}

	if err = rsAPI.PerformAdminPurgeRoom(req.Context(), vars["roomID"]); err != nil {
		return util.ErrorResponse(err)
	}

	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: struct{}{},
	}
}

func AdminResetPassword(req *http.Request, cfg *config.ClientAPI, device *userapi.Device, userAPI userapi.ClientUserAPI) util.JSONResponse {
	if req.Body == nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.Unknown("Missing request body"),
		}
	}
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	var localpart string
	userID := vars["userID"]
	localpart, serverName, err := cfg.Matrix.SplitLocalID('@', userID)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.InvalidParam(err.Error()),
		}
	}
	accAvailableResp := &userapi.QueryAccountAvailabilityResponse{}
	if err = userAPI.QueryAccountAvailability(req.Context(), &userapi.QueryAccountAvailabilityRequest{
		Localpart:  localpart,
		ServerName: serverName,
	}, accAvailableResp); err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	if accAvailableResp.Available {
		return util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.Unknown("User does not exist"),
		}
	}
	request := struct {
		Password      string `json:"password"`
		LogoutDevices bool   `json:"logout_devices"`
	}{}
	if err = json.NewDecoder(req.Body).Decode(&request); err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.Unknown("Failed to decode request body: " + err.Error()),
		}
	}
	if request.Password == "" {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting non-empty password."),
		}
	}

	if err = internal.ValidatePasswordWithMinimum(request.Password, cfg.MinPasswordLength); err != nil {
		return *internal.PasswordResponse(err)
	}

	updateReq := &userapi.PerformPasswordUpdateRequest{
		Localpart:     localpart,
		ServerName:    serverName,
		Password:      request.Password,
		LogoutDevices: request.LogoutDevices,
	}
	updateRes := &userapi.PerformPasswordUpdateResponse{}
	if err := userAPI.PerformPasswordUpdate(req.Context(), updateReq, updateRes); err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.Unknown("Failed to perform password update: " + err.Error()),
		}
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: struct {
			Updated bool `json:"password_updated"`
		}{
			Updated: updateRes.PasswordUpdated,
		},
	}
}

func AdminReindex(req *http.Request, cfg *config.ClientAPI, device *userapi.Device, natsClient *nats.Conn) util.JSONResponse {
	_, err := natsClient.RequestMsg(nats.NewMsg(cfg.Matrix.JetStream.Prefixed(jetstream.InputFulltextReindex)), time.Second*10) //nolint:mnd
	if err != nil {
		logrus.WithError(err).Error("failed to publish nats message")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: struct{}{},
	}
}

func AdminMarkAsStale(req *http.Request, cfg *config.ClientAPI, keyAPI userapi.ClientKeyAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	userID := vars["userID"]

	_, domain, err := gomatrixserverlib.SplitID('@', userID)
	if err != nil {
		return util.MessageResponse(http.StatusBadRequest, err.Error())
	}
	if cfg.Matrix.IsLocalServerName(domain) {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.InvalidParam("Can not mark local device list as stale"),
		}
	}

	err = keyAPI.PerformMarkAsStaleIfNeeded(req.Context(), &userapi.PerformMarkAsStaleRequest{
		UserID: userID,
		Domain: domain,
	}, &struct{}{})
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.Unknown(fmt.Sprintf("Failed to mark device list as stale: %s", err)),
		}
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: struct{}{},
	}
}

func AdminDownloadState(req *http.Request, device *userapi.Device, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	roomID, ok := vars["roomID"]
	if !ok {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting room ID."),
		}
	}
	serverName, ok := vars["serverName"]
	if !ok {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting remote server name."),
		}
	}
	// Run the state download in a detached background context so that it
	// continues even if the HTTP client disconnects. Downloading and processing
	// state for large rooms can take a long time (there is always a bigger room),
	// so we deliberately do not impose a timeout: a genuinely stuck download is
	// cleared by a server restart, whereas a premature cancellation would leave
	// the room only partially repaired.
	ctx := process.Lifetime(req.Context())
	process.Go(ctx, func() {
		if err := rsAPI.PerformAdminDownloadState(ctx, roomID, device.UserID, spec.ServerName(serverName)); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"userID":     device.UserID,
				"serverName": serverName,
				"roomID":     roomID,
			}).Error("failed to download state")
		} else {
			logrus.WithFields(logrus.Fields{
				"serverName": serverName,
				"roomID":     roomID,
			}).Info("successfully downloaded state")
		}
	})
	return util.JSONResponse{
		Code: 200, //nolint:mnd
		JSON: struct {
			Status string `json:"status"`
		}{Status: "processing"},
	}
}

// AdminRepairState re-resolves a room's state from events this server already
// holds, taking the state after eventID as the known good input. Pass
// ?dry_run=true to see the changes without making them.
func AdminRepairState(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	roomID, eventID := vars["roomID"], vars["eventID"]
	if roomID == "" || eventID == "" {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting room ID and event ID."),
		}
	}
	res, err := rsAPI.PerformAdminRepairState(req.Context(), roomID, eventID, req.URL.Query().Get("dry_run") == "true")
	if err != nil {
		if errors.Is(err, eventutil.ErrRoomNoExists{}) {
			return util.JSONResponse{Code: http.StatusNotFound, JSON: spec.NotFound(err.Error())}
		}
		logrus.WithError(err).WithField("roomID", roomID).Error("failed to repair state")
		return util.ErrorResponse(err)
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: res}
}

// AdminBridgeState submits an ordinary new event from the requesting user
// whose prev_events span both the room's current forward extremities and
// the given extraEventIDs - events den already holds, connected to the
// room's graph, but not currently part of current state. Unlike
// AdminDownloadState this does not override state; it's a real event that
// goes through ordinary state resolution, and it only works if the
// requesting user is currently recognized as a room member. It is
// outward-facing: the resulting event is signed by this server and
// federated to every other server in the room.
func AdminBridgeState(req *http.Request, device *userapi.Device, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	roomID, ok := vars["roomID"]
	if !ok {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting room ID."),
		}
	}

	var body struct {
		EventIDs []string `json:"event_ids"`
	}
	if err = json.NewDecoder(req.Body).Decode(&body); err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.BadJSON("The request body could not be decoded into valid JSON: " + err.Error()),
		}
	}
	if len(body.EventIDs) == 0 {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting a non-empty \"event_ids\" array in the request body."),
		}
	}

	if err = rsAPI.PerformAdminBridgeState(req.Context(), roomID, device.UserID, body.EventIDs); err != nil {
		if errors.Is(err, eventutil.ErrRoomNoExists{}) {
			return util.JSONResponse{
				Code: http.StatusOK,
				JSON: spec.NotFound(err.Error()),
			}
		}
		logrus.WithError(err).WithFields(logrus.Fields{
			"userID":   device.UserID,
			"roomID":   roomID,
			"eventIDs": body.EventIDs,
		}).Error("failed to bridge state")
		return util.ErrorResponse(err)
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: struct{}{},
	}
}

// GetEventReports returns reported events for a given user/room.
func GetEventReports(
	req *http.Request,
	rsAPI roomserverAPI.ClientRoomserverAPI,
	from, limit uint64,
	backwards bool,
	userID, roomID string,
) util.JSONResponse {
	if invalidAdminReportPagination(from, limit) {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("from and limit must fit in a signed 64-bit integer")}
	}
	eventReports, count, err := rsAPI.QueryAdminEventReports(req.Context(), from, limit, backwards, userID, roomID)
	if err != nil {
		logrus.WithError(err).Error("failed to query event reports")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}

	resp := map[string]any{
		"event_reports": eventReports,
		"total":         count,
	}

	// Add a next_token if there are still reports
	if next, ok := nextAdminReportToken(from, len(eventReports), count); ok {
		resp["next_token"] = next
	}

	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: resp,
	}
}

// GetRoomReports implements GET /_synapse/admin/v1/room_reports, which lists
// room reports (MSC4151) like Synapse.
func GetRoomReports(
	req *http.Request,
	rsAPI roomserverAPI.ClientRoomserverAPI,
	from, limit uint64,
	backwards bool,
	userID, roomID string,
) util.JSONResponse {
	if invalidAdminReportPagination(from, limit) {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("from and limit must fit in a signed 64-bit integer")}
	}
	reports, count, err := rsAPI.QueryAdminRoomReports(req.Context(), from, limit, backwards, userID, roomID)
	if err != nil {
		logrus.WithError(err).Error("failed to query room reports")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	resp := map[string]any{
		"room_reports": reports,
		"total":        count,
	}
	if next, ok := nextAdminReportToken(from, len(reports), count); ok {
		resp["next_token"] = next
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: resp}
}

// GetUserReports implements GET /_synapse/admin/v1/user_reports, which lists
// user reports (MSC4260) like the room reports.
func GetUserReports(
	req *http.Request,
	rsAPI roomserverAPI.ClientRoomserverAPI,
	from, limit uint64,
	backwards bool,
	userID, targetUserID string,
) util.JSONResponse {
	if invalidAdminReportPagination(from, limit) {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("from and limit must fit in a signed 64-bit integer")}
	}
	reports, count, err := rsAPI.QueryAdminUserReports(req.Context(), from, limit, backwards, userID, targetUserID)
	if err != nil {
		logrus.WithError(err).Error("failed to query user reports")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	resp := map[string]any{
		"user_reports": reports,
		"total":        count,
	}
	if next, ok := nextAdminReportToken(from, len(reports), count); ok {
		resp["next_token"] = next
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: resp}
}

func GetEventReport(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI, reportID string) util.JSONResponse {
	parsedReportID, err := strconv.ParseUint(reportID, 10, 64)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			// Given this is an admin endpoint, let them know what didn't work.
			JSON: spec.InvalidParam(err.Error()),
		}
	}

	report, err := rsAPI.QueryAdminEventReport(req.Context(), parsedReportID)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.Unknown(err.Error()),
		}
	}

	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: report,
	}
}

func DeleteEventReport(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI, reportID string) util.JSONResponse {
	parsedReportID, err := strconv.ParseUint(reportID, 10, 64)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			// Given this is an admin endpoint, let them know what didn't work.
			JSON: spec.InvalidParam(err.Error()),
		}
	}

	err = rsAPI.PerformAdminDeleteEventReport(req.Context(), parsedReportID)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.Unknown(err.Error()),
		}
	}

	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: struct{}{},
	}
}

func QueryEmptyRooms(req *http.Request, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	emptyRooms, err := rsAPI.AdminQueryEmptyRooms(req.Context())
	if err != nil {
		logrus.WithError(err).Error("failed to query empty rooms")
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{},
		}
	}
	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: map[string]any{
			"empty_rooms": emptyRooms,
		},
	}
}

func parseUint64OrDefault(input string, defaultValue uint64) uint64 {
	v, err := strconv.ParseUint(input, 10, 64)
	if err != nil {
		return defaultValue
	}
	return v
}

// AdminFetchEvent pulls a single event from a remote server and ingests it.
func AdminFetchEvent(req *http.Request, device *userapi.Device, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	roomID, eventID, serverName := vars["roomID"], vars["eventID"], vars["serverName"]
	if roomID == "" || eventID == "" || serverName == "" {
		return util.JSONResponse{
			Code: http.StatusBadRequest,
			JSON: spec.MissingParam("Expecting server name, room ID and event ID."),
		}
	}
	outcome, err := rsAPI.PerformAdminFetchEvent(req.Context(), roomID, eventID, spec.ServerName(serverName))
	if err != nil {
		if errors.Is(err, eventutil.ErrRoomNoExists{}) {
			return util.JSONResponse{Code: http.StatusNotFound, JSON: spec.NotFound(err.Error())}
		}
		if roomserverAPI.IsInputRejected(err) {
			return util.JSONResponse{
				Code: http.StatusForbidden,
				JSON: spec.Forbidden(roomserverAPI.InputRejectionReason(err)),
			}
		}
		logrus.WithError(err).WithFields(logrus.Fields{
			"userID": device.UserID, "serverName": serverName, "roomID": roomID, "eventID": eventID,
		}).Error("failed to fetch event")
		return util.JSONResponse{Code: http.StatusBadGateway, JSON: spec.Unknown(err.Error())}
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: struct {
		Outcome string `json:"outcome"`
	}{Outcome: outcome}}
}

const (
	maxAdminFetchEvents    = 100
	maxAdminRefetchServers = 8
)

// AdminFetchEvents is the batch form of AdminFetchEvent. Body: {"event_ids": [...]}.
// Events are ingested sequentially in the order given (list oldest first to
// avoid needless missing-prev-event lookups); one failure doesn't stop the rest.
func AdminFetchEvents(req *http.Request, device *userapi.Device, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	roomID, serverName := vars["roomID"], vars["serverName"]
	if roomID == "" || serverName == "" {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Expecting server name and room ID.")}
	}
	var body struct {
		EventIDs []string `json:"event_ids"`
	}
	if err = json.NewDecoder(req.Body).Decode(&body); err != nil {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.BadJSON("The request body could not be decoded into valid JSON: " + err.Error())}
	}
	if len(body.EventIDs) == 0 || len(body.EventIDs) > maxAdminFetchEvents {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Expecting an \"event_ids\" array of 1-100 event IDs.")}
	}
	results := make(map[string]string, len(body.EventIDs))
	seen := make(map[string]struct{}, len(body.EventIDs))
	for _, eventID := range body.EventIDs {
		if eventID == "" {
			continue
		}
		if _, ok := seen[eventID]; ok {
			continue
		}
		seen[eventID] = struct{}{}
		outcome, err := rsAPI.PerformAdminFetchEvent(req.Context(), roomID, eventID, spec.ServerName(serverName))
		if err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"userID": device.UserID, "serverName": serverName, "roomID": roomID, "eventID": eventID,
			}).Error("failed to fetch event")
			if roomserverAPI.IsInputRejected(err) {
				// Report the auth reason without the internal marker.
				results[eventID] = "rejected: " + roomserverAPI.InputRejectionReason(err)
			} else {
				results[eventID] = err.Error()
			}
			continue
		}
		results[eventID] = outcome
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: struct {
		Results map[string]string `json:"results"`
	}{Results: results}}
}

// maxImportLineBytes bounds one PDU line; the Matrix event limit is 65 KiB.
const maxImportLineBytes = 1 << 20

// maxImportBodyBytes bounds the nonblank bytes of one import. A request may
// not buffer more than this, whatever the per-line and per-import event limits.
const maxImportBodyBytes = 64 << 20

// maxImportEvents bounds the records buffered before the roomserver applies its
// own per-import limit, so tiny records cannot force huge slices.
const maxImportEvents = 5000

// AdminImportEvents ingests PDUs from a JSONL request body (one PDU per
// line, blank lines ignored) into a room that already exists locally. Events are
// signature-checked and ingested oldest depth first. The optional "origin"
// query parameter names the server asked for prev/auth events the file lacks;
// it defaults to this server, so a self-contained file needs no federation.
func AdminImportEvents(
	req *http.Request, device *userapi.Device, rsAPI roomserverAPI.ClientRoomserverAPI, localServer spec.ServerName,
) util.JSONResponse {
	vars, err := httputil.URLDecodeMapValues(httputil.Vars(req))
	if err != nil {
		return util.ErrorResponse(err)
	}
	roomID := vars["roomID"]
	if roomID == "" {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Expecting a room ID.")}
	}
	origin := localServer
	if o := req.URL.Query().Get("origin"); o != "" {
		origin = spec.ServerName(o)
	}
	scanner := bufio.NewScanner(req.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxImportLineBytes)
	var pdus []json.RawMessage
	// physicalLines[i] is the line of the body that pdus[i] came from, so
	// results can name real input lines even when blank lines were skipped.
	var physicalLines []int
	total, physical := 0, 0
	for scanner.Scan() {
		physical++
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		total += len(scanner.Bytes())
		if total > maxImportBodyBytes {
			return util.JSONResponse{
				Code: http.StatusRequestEntityTooLarge,
				JSON: spec.BadJSON("Request body too large."),
			}
		}
		if len(pdus) >= maxImportEvents {
			return util.JSONResponse{
				Code: http.StatusRequestEntityTooLarge,
				JSON: spec.BadJSON("Too many events in one import."),
			}
		}
		pdus = append(pdus, json.RawMessage(append([]byte(nil), line...)))
		physicalLines = append(physicalLines, physical)
	}
	if err = scanner.Err(); err != nil {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.BadJSON("Could not read the JSONL body: " + err.Error())}
	}
	if len(pdus) == 0 {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Expecting one PDU per line.")}
	}
	results, err := rsAPI.PerformAdminImportEvents(req.Context(), roomID, pdus, origin)
	if err != nil {
		if errors.Is(err, eventutil.ErrRoomNoExists{}) {
			return util.JSONResponse{Code: http.StatusNotFound, JSON: spec.NotFound(err.Error())}
		}
		logrus.WithError(err).WithFields(logrus.Fields{"userID": device.UserID, "roomID": roomID}).Error("failed to import events")
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.Unknown(err.Error())}
	}
	for i := range results {
		if n := results[i].Line; n >= 1 && n <= len(physicalLines) {
			results[i].Line = physicalLines[n-1]
		}
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: struct {
		Results []roomserverAPI.AdminImportResult `json:"results"`
	}{Results: results}}
}

// AdminRefetchPruned replaces stored hash-pruned copies of events with the
// complete copies from candidate servers. Body:
// {"dry_run": bool, "servers": ["server.name"...], "events":
// [{"room_id", "event_id", "server"?, "servers"?}, ...]}.
func AdminRefetchPruned(req *http.Request, device *userapi.Device, rsAPI roomserverAPI.ClientRoomserverAPI) util.JSONResponse {
	var body struct {
		DryRun bool `json:"dry_run"`
		// Servers are tried for every event, after any per-event servers.
		Servers []spec.ServerName                 `json:"servers"`
		Events  []roomserverAPI.AdminRefetchEvent `json:"events"`
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.BadJSON("The request body could not be decoded into valid JSON: " + err.Error())}
	}
	if len(body.Events) == 0 || len(body.Events) > maxAdminFetchEvents {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Expecting an \"events\" array of 1-100 events.")}
	}
	if len(body.Servers) > maxAdminRefetchServers {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("The servers array may contain at most 8 entries.")}
	}
	for i, e := range body.Events {
		if e.RoomID == "" || e.EventID == "" {
			return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Every event needs room_id and event_id.")}
		}
		body.Events[i].Servers = append(body.Events[i].Servers, body.Servers...)
	}
	results := rsAPI.PerformAdminRefetchEvents(req.Context(), body.Events, body.DryRun)
	totals := map[string]int{}
	for _, outcome := range results {
		key := outcome
		if len(key) > 5 && key[:5] == "error" {
			key = "error"
		}
		totals[key]++
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: struct {
		DryRun  bool              `json:"dry_run"`
		Totals  map[string]int    `json:"totals"`
		Results map[string]string `json:"results"`
	}{body.DryRun, totals, results}}
}
