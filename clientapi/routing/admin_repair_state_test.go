package routing

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/eventutil"
	roomserverAPI "codefloe.com/pat-s/zendrite/roomserver/api"
)

type missingRepairStateRoomserver struct {
	roomserverAPI.ClientRoomserverAPI
	err error
}

func (r missingRepairStateRoomserver) PerformAdminRepairState(_ context.Context, _, _ string, _ bool) (*roomserverAPI.RepairStateResult, error) {
	return nil, r.err
}

func TestAdminRepairStateMissingRoom(t *testing.T) {
	for _, err := range []error{
		eventutil.ErrRoomNoExists{},
		fmt.Errorf("cannot repair state: %w", eventutil.ErrRoomNoExists{}),
	} {
		req := httptest.NewRequest(http.MethodPost, "/_zendrite/admin/repairState/!room:test/$event", nil)
		routeCtx := chi.NewRouteContext()
		routeCtx.URLParams.Add("roomID", "!room:test")
		routeCtx.URLParams.Add("eventID", "$event")
		req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))

		res := AdminRepairState(req, missingRepairStateRoomserver{err: err})
		require.Equal(t, http.StatusNotFound, res.Code)
		require.Equal(t, spec.NotFound(err.Error()), res.JSON)
	}
}
