package routing

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gamesguru/gomatrixserverlib"
	"github.com/gamesguru/gomatrixserverlib/spec"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"codefloe.com/pat-s/zendrite/internal/httputil"
	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/roomserver/api"
	rstypes "codefloe.com/pat-s/zendrite/roomserver/types"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/syncapi/storage"
	"codefloe.com/pat-s/zendrite/test"
	userapi "codefloe.com/pat-s/zendrite/userapi/api"
)

type contextOrderRoomserver struct {
	api.SyncRoomserverAPI
	userID     string
	membership *rstypes.HeaderedEvent
}

func (s *contextOrderRoomserver) QuerySenderIDForUser(_ context.Context, _ spec.RoomID, userID spec.UserID) (*spec.SenderID, error) {
	if userID.String() != s.userID {
		return nil, nil
	}
	sender := spec.SenderID(userID.String())
	return &sender, nil
}

func (s *contextOrderRoomserver) QueryUserIDForSender(_ context.Context, _ spec.RoomID, senderID spec.SenderID) (*spec.UserID, error) {
	return spec.NewUserID(string(senderID), true)
}

func (s *contextOrderRoomserver) QueryMembershipForUser(_ context.Context, req *api.QueryMembershipForUserRequest, res *api.QueryMembershipForUserResponse) error {
	res.RoomExists = true
	res.Membership = spec.Leave
	if req.UserID.String() == s.userID {
		res.Membership = spec.Join
	}
	return nil
}

func (s *contextOrderRoomserver) QueryMembershipAtEvent(_ context.Context, _ spec.RoomID, eventIDs []string, _ spec.SenderID) (map[string]*rstypes.HeaderedEvent, error) {
	result := make(map[string]*rstypes.HeaderedEvent, len(eventIDs))
	for _, id := range eventIDs {
		result[id] = s.membership
	}
	return result, nil
}

func (s *contextOrderRoomserver) QueryErasedUsers(context.Context, []string) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}

type contextOrderUserAPI struct {
	userapi.SyncUserAPI
	device userapi.Device
}

func (u *contextOrderUserAPI) QueryAccessToken(_ context.Context, req *userapi.QueryAccessTokenRequest, res *userapi.QueryAccessTokenResponse) error {
	if req.AccessToken == "valid" {
		res.Device = &u.device
	}
	return nil
}

// Equal-depth forks must split cleanly across a /context page boundary, and
// paginating from the returned token must resume with the sibling event.
func TestContextEqualDepthPagination(t *testing.T) {
	test.WithAllDatabases(t, func(t *testing.T, dbType test.DBType) {
		connStr, closeDB := test.PrepareDBConnectionString(t, dbType)
		defer closeDB()
		options := config.DatabaseOptions{ConnectionString: config.DataSource(connStr)}
		cm := sqlutil.NewConnectionManager(nil, config.DatabaseOptions{})
		db, err := storage.NewSyncServerDatasource(t.Context(), cm, &options)
		require.NoError(t, err)

		alice := test.NewUser(t)
		room := test.NewRoom(t, alice)
		parent := room.Events()[len(room.Events())-1]
		forkA := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "fork A"},
			test.WithPrevEvents(parent.EventID()), test.WithDepth(parent.Depth()+1))
		forkB := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "fork B"},
			test.WithPrevEvents(parent.EventID()), test.WithDepth(parent.Depth()+1))
		child := room.CreateEvent(t, alice, "m.room.message", map[string]any{"body": "child"},
			test.WithPrevEvents(forkB.EventID()), test.WithDepth(parent.Depth()+2))
		require.Equal(t, forkA.Depth(), forkB.Depth())

		var membership *rstypes.HeaderedEvent
		all := append(append([]*rstypes.HeaderedEvent{}, room.Events()...), forkA, forkB, child)
		for _, ev := range all {
			var addState []*rstypes.HeaderedEvent
			var addStateIDs []string
			if ev.StateKey() != nil {
				addState = []*rstypes.HeaderedEvent{ev}
				addStateIDs = []string{ev.EventID()}
				if ev.Type() == spec.MRoomMember && ev.StateKeyEquals(alice.ID) {
					membership = ev
				}
			}
			_, err = db.WriteEvent(t.Context(), ev, addState, addStateIDs, nil, nil, false, gomatrixserverlib.HistoryVisibilityShared)
			require.NoError(t, err)
		}
		require.NotNil(t, membership)

		device := userapi.Device{UserID: alice.ID, ID: "device", AccountType: userapi.AccountTypeUser}
		userAPI := &contextOrderUserAPI{device: device}
		rs := &contextOrderRoomserver{userID: alice.ID, membership: membership}
		router := httputil.NewRouter("/_matrix/client")
		Setup(router, nil, db, userAPI, rs, &config.SyncAPI{}, nil, nil, httputil.NewRateLimits(&config.RateLimiting{}), nil)

		request := func(path string, query map[string]string) gjson.Result {
			params := url.Values{"access_token": {"valid"}}
			for k, v := range query {
				params.Set(k, v)
			}
			req := httptest.NewRequest(http.MethodGet,
				"/_matrix/client/v3/rooms/"+url.PathEscape(room.ID)+path+"?"+params.Encode(), nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			return gjson.ParseBytes(rec.Body.Bytes())
		}
		createContext := request("/context/"+url.PathEscape(room.Events()[0].EventID()), map[string]string{"limit": "2"})
		require.True(t, createContext.Get("events_before").IsArray())
		require.Empty(t, createContext.Get("events_before").Array())
		latestContext := request("/context/"+url.PathEscape(child.EventID()), map[string]string{"limit": "2"})
		require.True(t, latestContext.Get("events_after").IsArray())
		require.Empty(t, latestContext.Get("events_after").Array())
		// limit=0 asks for no surrounding events on either side. The tokens must
		// still sit right next to the requested event.
		noEvents := request("/context/"+url.PathEscape(forkA.EventID()), map[string]string{"limit": "0"})
		require.Empty(t, noEvents.Get("events_before").Array())
		require.Empty(t, noEvents.Get("events_after").Array())
		previous := request("/messages", map[string]string{"from": noEvents.Get("start").String(), "dir": "b", "limit": "1"})
		require.Equal(t, parent.EventID(), previous.Get("chunk.0.event_id").String())
		next := request("/messages", map[string]string{"from": noEvents.Get("end").String(), "dir": "f", "limit": "1"})
		require.Equal(t, forkB.EventID(), next.Get("chunk.0.event_id").String())
		emptyState := request("/context/"+url.PathEscape(forkA.EventID()), map[string]string{
			"limit":  "2",
			"filter": `{"types":["m.room.message"]}`,
		})
		require.True(t, emptyState.Get("state").IsArray())
		require.Empty(t, emptyState.Get("state").Array())

		// A limit of 1 after the parent stops between forkA and forkB, which
		// share a topological position but have different stream positions.
		body := request("/context/"+url.PathEscape(parent.EventID()), map[string]string{"limit": "2"})
		require.Equal(t, forkA.EventID(), body.Get("events_after.0.event_id").String())
		require.False(t, body.Get("events_after.1").Exists())

		// Paginating forward from that page's end token must return forkB and
		// then its child, without repeating forkA.
		chunk := request("/messages", map[string]string{
			"from":  body.Get("end").String(),
			"dir":   "f",
			"limit": "10",
		}).Get("chunk")
		require.Equal(t, []string{forkB.EventID(), child.EventID()}, []string{
			chunk.Get("0.event_id").String(), chunk.Get("1.event_id").String(),
		})

		// The same-depth sibling is also the immediate neighbor on either side.
		fromB := request("/context/"+url.PathEscape(forkB.EventID()), map[string]string{"limit": "2"})
		require.Equal(t, forkA.EventID(), fromB.Get("events_before.0.event_id").String())
		require.Equal(t, child.EventID(), fromB.Get("events_after.0.event_id").String())
	})
}
