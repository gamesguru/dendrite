// Copyright 2024 New Vector Ltd.
// Copyright 2023 The Matrix.org Foundation C.I.C.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE files in the repository root for full details.

package routing

import (
	"database/sql"
	"errors"
	"io"
	"net/http"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/matrix-org/util"

	"codefloe.com/pat-s/zendrite/clientapi/httputil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	"codefloe.com/pat-s/zendrite/setup/config"
	userAPI "codefloe.com/pat-s/zendrite/userapi/api"
)

type reportEventRequest struct {
	Reason string `json:"reason"`
	Score  int64  `json:"score"`
}

func ReportEvent(
	req *http.Request,
	device *userAPI.Device,
	roomID, eventID string,
	rsAPI api.ClientRoomserverAPI,
) util.JSONResponse {
	deviceUserID, err := spec.NewUserID(device.UserID, true)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusForbidden,
			JSON: spec.NotFound("You don't have permission to report this event, bad userID"),
		}
	}
	// The requesting user must be a member of the room
	errRes := checkMemberInRoom(req.Context(), rsAPI, *deviceUserID, roomID)
	if errRes != nil {
		return util.JSONResponse{
			Code: http.StatusNotFound, // Spec demands this...
			JSON: spec.NotFound("The event was not found or you are not joined to the room."),
		}
	}

	// Parse the request
	report := reportEventRequest{}
	if resErr := decodeReportRequest(req, &report); resErr != nil {
		return *resErr
	}
	if reportReasonTooLong(report.Reason) {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("reason is too long")}
	}

	queryRes := &api.QueryEventsByIDResponse{}
	if err = rsAPI.QueryEventsByID(req.Context(), &api.QueryEventsByIDRequest{
		RoomID:   roomID,
		EventIDs: []string{eventID},
	}, queryRes); err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{Err: err.Error()},
		}
	}

	// No event was found or it was already redacted
	if len(queryRes.Events) == 0 || queryRes.Events[0].Redacted() {
		return util.JSONResponse{
			Code: http.StatusNotFound,
			JSON: spec.NotFound("The event was not found or you are not joined to the room."),
		}
	}

	_, err = rsAPI.InsertReportedEvent(req.Context(), roomID, eventID, device.UserID, report.Reason, report.Score)
	if err != nil {
		return util.JSONResponse{
			Code: http.StatusInternalServerError,
			JSON: spec.InternalServerError{Err: err.Error()},
		}
	}

	return util.JSONResponse{
		Code: http.StatusOK,
		JSON: struct{}{},
	}
}

type reportRoomRequest struct {
	Reason *string `json:"reason"`
}

const (
	maxReportRequestBodyBytes = 16 << 10
	maxReportReasonBytes      = 5 << 10
)

func decodeReportRequest(req *http.Request, report any) *util.JSONResponse {
	defer func() { _ = req.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(req.Body, maxReportRequestBodyBytes+1))
	if err != nil {
		util.GetLogger(req.Context()).WithError(err).Error("failed to read report request")
		return &util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
	}
	if len(body) > maxReportRequestBodyBytes {
		return &util.JSONResponse{Code: http.StatusRequestEntityTooLarge, JSON: spec.BadJSON("Report request body is too large")}
	}
	return httputil.UnmarshalJSON(body, report)
}

func reportReasonTooLong(reason string) bool {
	return len(reason) > maxReportReasonBytes
}

// ReportRoom implements POST /rooms/{roomId}/report (MSC4151). The reporter
// need not be in the room, but the room must be known to this server.
func ReportRoom(
	req *http.Request,
	device *userAPI.Device,
	roomID string,
	rsAPI api.ClientRoomserverAPI,
) util.JSONResponse {
	var report reportRoomRequest
	if resErr := decodeReportRequest(req, &report); resErr != nil {
		return *resErr
	}
	if report.Reason == nil {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Missing reason")}
	}
	if reportReasonTooLong(*report.Reason) {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("reason is too long")}
	}
	if _, err := rsAPI.QueryRoomVersionForRoom(req.Context(), roomID); err != nil {
		return util.JSONResponse{Code: http.StatusNotFound, JSON: spec.NotFound("The room was not found.")}
	}
	if _, err := rsAPI.InsertReportedRoom(req.Context(), roomID, device.UserID, *report.Reason); err != nil {
		util.GetLogger(req.Context()).WithError(err).Error("rsAPI.InsertReportedRoom failed")
		return util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: struct{}{}}
}

// ReportUser implements POST /users/{userId}/report (MSC4260). The reporter
// need not share a room with the user. Local users must have an account;
// remote users cannot be checked, so any valid remote user ID is accepted.
func ReportUser(
	req *http.Request,
	cfg *config.ClientAPI,
	device *userAPI.Device,
	targetUserID string,
	rsAPI api.ClientRoomserverAPI,
	accountAPI userAPI.ClientUserAPI,
) util.JSONResponse {
	var report reportRoomRequest
	if resErr := decodeReportRequest(req, &report); resErr != nil {
		return *resErr
	}
	if report.Reason == nil {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.MissingParam("Missing reason")}
	}
	if reportReasonTooLong(*report.Reason) {
		return util.JSONResponse{Code: http.StatusBadRequest, JSON: spec.InvalidParam("reason is too long")}
	}
	notFound := util.JSONResponse{Code: http.StatusNotFound, JSON: spec.NotFound("The user was not found.")}
	target, err := spec.NewUserID(targetUserID, true)
	if err != nil {
		return notFound
	}
	if cfg.Matrix.IsLocalServerName(target.Domain()) {
		var res userAPI.QueryAccountByLocalpartResponse
		err = accountAPI.QueryAccountByLocalpart(req.Context(), &userAPI.QueryAccountByLocalpartRequest{
			Localpart:  target.Local(),
			ServerName: target.Domain(),
		}, &res)
		if errors.Is(err, sql.ErrNoRows) {
			return notFound
		}
		if err != nil {
			util.GetLogger(req.Context()).WithError(err).Error("userAPI.QueryAccountByLocalpart failed")
			return util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
		}
	}
	if _, err = rsAPI.InsertReportedUser(req.Context(), target.String(), device.UserID, *report.Reason); err != nil {
		util.GetLogger(req.Context()).WithError(err).Error("rsAPI.InsertReportedUser failed")
		return util.JSONResponse{Code: http.StatusInternalServerError, JSON: spec.InternalServerError{}}
	}
	return util.JSONResponse{Code: http.StatusOK, JSON: struct{}{}}
}
