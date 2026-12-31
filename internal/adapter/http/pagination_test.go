package http

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

type pagedBody struct {
	Data []struct {
		Address string `json:"address"`
	} `json:"data"`
	Next     string `json:"next"`
	Previous string `json:"previous"`
	HasMore  bool   `json:"hasMore"`
}

func TestHandleListAccounts_PageLinks(t *testing.T) {
	t.Parallel()

	token := pagecursor.Cursor{Key: "a"}.Encode()
	next := pagecursor.Cursor{Key: "c"}.Encode()
	previous := pagecursor.Cursor{Key: "b", Back: true}.Encode()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ListAccountsRequest) (query.Page[*commonpb.Account], error) {
			require.Equal(t, "ledger1", req.GetLedger())
			require.Equal(t, uint32(2), req.GetOptions().GetPageSize())
			require.Equal(t, token, req.GetOptions().GetCursor())
			require.False(t, req.GetOptions().GetReverse())

			return pageOf([]*commonpb.Account{{Address: "b"}, {Address: "c"}}).withLinks(next, previous), nil
		}).Times(1)
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/accounts?pageSize=2&cursor="+token, nil, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleListAccounts(w, r)

	require.Equal(t, http.StatusOK, w.Code)

	var body pagedBody
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	require.Len(t, body.Data, 2)
	require.Equal(t, "b", body.Data[0].Address)
	require.Equal(t, "c", body.Data[1].Address)
	require.True(t, body.HasMore)
	require.Equal(t, next, body.Next)
	require.Equal(t, previous, body.Previous)
}

func TestHandleListAccounts_BackPage(t *testing.T) {
	t.Parallel()

	// The back token and reverse flag reach the controller as sent; the page
	// it returns is served in its order.
	token := pagecursor.Cursor{Key: "d", Back: true}.Encode()
	next := pagecursor.Cursor{Key: "c"}.Encode()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ListAccountsRequest) (query.Page[*commonpb.Account], error) {
			require.Equal(t, token, req.GetOptions().GetCursor())
			require.True(t, req.GetOptions().GetReverse())

			return pageOf([]*commonpb.Account{{Address: "b"}, {Address: "c"}}).withLinks(next, ""), nil
		}).Times(1)
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/accounts?pageSize=2&reverse=true&cursor="+token, nil, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleListAccounts(w, r)

	require.Equal(t, http.StatusOK, w.Code)

	var body pagedBody
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	require.Len(t, body.Data, 2)
	require.Equal(t, "b", body.Data[0].Address)
	require.Equal(t, "c", body.Data[1].Address)
	require.Equal(t, next, body.Next)
	require.Empty(t, body.Previous)
}

func TestHandleListAccounts_InvalidCursor(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/accounts?cursor=notacursor", nil, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleListAccounts(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, w.Body.String(), `"errorCode":"INVALID_REQUEST"`)
	require.Contains(t, w.Body.String(), "invalid cursor")
}

func TestHandleListAccounts_EmptyPageHasEmptyData(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).Return(pageOf[*commonpb.Account](nil), nil).Times(1)
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/accounts", nil, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleListAccounts(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"data":[],"hasMore":false}`, w.Body.String())
}

func TestParsePageOptions(t *testing.T) {
	t.Parallel()

	token := pagecursor.Cursor{Key: "k", Back: true}.Encode()

	for _, tc := range []struct {
		name   string
		target string
		want   *commonpb.ListOptions
	}{
		{name: "defaults", target: "/x", want: &commonpb.ListOptions{PageSize: query.DefaultPageSize}},
		{name: "clamped", target: "/x?pageSize=5000", want: &commonpb.ListOptions{PageSize: query.MaxPageSize}},
		{
			name:   "verbatim",
			target: "/x?pageSize=7&reverse=true&cursor=" + token,
			want:   &commonpb.ListOptions{PageSize: 7, Reverse: true, Cursor: token},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()
			opts, ok := parsePageOptions(w, httptest.NewRequest(http.MethodGet, tc.target, nil))
			require.True(t, ok)
			require.True(t, proto.Equal(tc.want, opts), "got %v", opts)
		})
	}

	for _, target := range []string{"/x?pageSize=abc", "/x?cursor=notacursor"} {
		w := httptest.NewRecorder()
		_, ok := parsePageOptions(w, httptest.NewRequest(http.MethodGet, target, nil))
		require.False(t, ok, target)
		require.Equal(t, http.StatusBadRequest, w.Code, target)
		require.Contains(t, w.Body.String(), `"errorCode":"INVALID_REQUEST"`, target)
	}

	w := httptest.NewRecorder()
	_, ok := parsePageOptions(w, httptest.NewRequest(http.MethodGet, "/x?cursor="+pagecursor.Cursor{Key: "users:1"}.Encode(), nil))
	require.True(t, ok, "a string key is valid outside decimal-keyed endpoints")

	w = httptest.NewRecorder()
	_, ok = parseDecimalPageOptions(w, httptest.NewRequest(http.MethodGet, "/x?cursor="+pagecursor.Cursor{Key: "users:1"}.Encode(), nil))
	require.False(t, ok)
	require.Contains(t, w.Body.String(), `is not a decimal id`)
}

func TestDrainPageClosesAndPropagatesFailure(t *testing.T) {
	t.Parallel()

	page := pageOf([]int{1, 2}).failingWith(errors.New("boom")).withLinks("next", "")

	w := httptest.NewRecorder()
	_, _, ok := drainPage[int](w, httptest.NewRequest(http.MethodGet, "/x", nil), page)
	require.False(t, ok)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.True(t, page.closed)
}
