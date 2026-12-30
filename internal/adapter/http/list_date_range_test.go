package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

func TestListDateRangeValidationPrecedence(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{"transactions", "logs"} {
		for _, tc := range []struct {
			name, query, want string
			missingLedger     bool
		}{
			{name: "ledger before pagination and dates", query: "pageSize=bad&startDate=bad", want: "ledger name", missingLedger: true},
			{name: "page before cursor and dates", query: "pageSize=bad&cursor=bad&startDate=bad", want: "invalid pageSize parameter"},
			{name: "malformed cursor before dates", query: "cursor=bad&startDate=bad", want: "invalid cursor"},
			{name: "nonnumeric cursor before dates", query: "cursor=" + pagecursor.Cursor{Key: "not-a-number"}.Encode() + "&startDate=bad", want: "invalid cursor"},
			{name: "start before end and generic filter", query: "startDate=bad&endDate=bad&filter=%7B", want: "invalid startDate parameter"},
			{name: "end before generic filter", query: "startDate=1970-01-01T00:00:01Z&endDate=bad&filter=%7B", want: "invalid endDate parameter"},
			{name: "valid dates reach generic filter", query: "startDate=1970-01-01T00:00:01Z&endDate=1970-01-01T00:00:02Z&filter=%7B", want: "invalid filter"},
		} {
			t.Run(endpoint+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				backend := NewMockBackend(gomock.NewController(t))
				// No expectations authorize a backend call on any validation failure.
				srv := newTestServer(t, backend)
				w := httptest.NewRecorder()
				params := map[string]string{"ledgerName": "ledger1"}
				if tc.missingLedger {
					params = nil
				}
				r := newRequest(t, http.MethodGet, "/ledger1/"+endpoint+"?"+tc.query, nil, params)
				if endpoint == "transactions" {
					srv.handleListTransactions(w, r)
				} else {
					srv.handleListLedgerLogs(w, r)
				}
				require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), tc.want)
				require.Contains(t, w.Body.String(), "INVALID_REQUEST")
			})
		}
	}
}

func TestListDateRangeEndpointSemantics(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{"transactions", "logs"} {
		for _, tc := range []struct {
			name, query string
			min, max    *uint64
			generic     bool
		}{
			{name: "absent"},
			{name: "explicit empty", query: "startDate=&endDate="},
			{name: "epoch zero start", query: "startDate=1970-01-01T00:00:00Z", min: new(uint64(0))},
			{name: "start only", query: "startDate=1970-01-01T00:00:01Z", min: new(uint64(1_000_000))},
			{name: "end only", query: "endDate=1970-01-01T00:00:02Z", max: new(uint64(2_000_000))},
			{name: "inverted range forwarded", query: "startDate=1970-01-01T00:00:02Z&endDate=1970-01-01T00:00:01Z", min: new(uint64(2_000_000)), max: new(uint64(1_000_000))},
			{name: "first duplicate value wins", query: "startDate=1970-01-01T00:00:01Z&startDate=bad&endDate=1970-01-01T00:00:02Z&endDate=bad", min: new(uint64(1_000_000)), max: new(uint64(2_000_000))},
			{name: "empty first duplicate stays absent", query: "startDate=&startDate=bad&endDate=&endDate=bad"},
			{name: "date AND generic filter", query: "startDate=1970-01-01T00:00:01Z&filter=" + url.QueryEscape(`metadata[status] == "active"`), min: new(uint64(1_000_000)), generic: true},
		} {
			t.Run(endpoint+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				backend := NewMockBackend(gomock.NewController(t))
				var got *commonpb.QueryFilter
				if endpoint == "transactions" {
					backend.EXPECT().ListTransactions(gomock.Any(), "ledger1", gomock.Any(), gomock.Any(), gomock.Any(), false).DoAndReturn(func(_ context.Context, _ string, _ uint32, _ *uint64, filter *commonpb.QueryFilter, _ bool) (cursor.Cursor[*commonpb.Transaction], error) {
						got = filter

						return cursor.NewSliceCursor[*commonpb.Transaction](nil), nil
					})
				} else {
					backend.EXPECT().ListLogs(gomock.Any(), "ledger1", uint64(0), gomock.Any(), gomock.Any(), false).DoAndReturn(func(_ context.Context, _ string, _ uint64, _ uint32, filter *commonpb.QueryFilter, _ bool) (cursor.Cursor[*commonpb.Log], error) {
						got = filter

						return cursor.NewSliceCursor[*commonpb.Log](nil), nil
					})
				}
				srv := newTestServer(t, backend)
				w := httptest.NewRecorder()
				query := tc.query
				if endpoint == "logs" && tc.generic {
					query = "startDate=1970-01-01T00:00:01Z&filter=" + url.QueryEscape("logId == 7")
				}
				r := newRequest(t, http.MethodGet, "/ledger1/"+endpoint+"?"+query, nil, map[string]string{"ledgerName": "ledger1"})
				if endpoint == "transactions" {
					srv.handleListTransactions(w, r)
				} else {
					srv.handleListLedgerLogs(w, r)
				}
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				if tc.min == nil && tc.max == nil {
					require.Nil(t, got, "absent bounds must preserve an unfiltered backend request")

					return
				}
				require.NotNil(t, got)
				if tc.generic {
					and := got.GetAnd()
					require.NotNil(t, and)
					require.Len(t, and.GetFilters(), 2)
					if endpoint == "transactions" {
						require.NotNil(t, and.GetFilters()[1].GetField())
						require.Equal(t, "status", and.GetFilters()[1].GetField().GetField().GetMetadata())
						require.Equal(t, "active", and.GetFilters()[1].GetField().GetStringCond().GetHardcoded())
					} else {
						require.NotNil(t, and.GetFilters()[1].GetLogId())
						require.Equal(t, uint64(7), and.GetFilters()[1].GetLogId().GetCond().GetMin())
						require.Equal(t, uint64(7), and.GetFilters()[1].GetLogId().GetCond().GetMax())
					}
					got = and.GetFilters()[0]
				}
				var bound *commonpb.UintCondition
				if endpoint == "transactions" {
					require.NotNil(t, got.GetBuiltinUint())
					require.Nil(t, got.GetLogBuiltinUint())
					require.Equal(t, commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP, got.GetBuiltinUint().GetField())
					bound = got.GetBuiltinUint().GetCond()
				} else {
					require.NotNil(t, got.GetLogBuiltinUint())
					require.Nil(t, got.GetBuiltinUint())
					require.Equal(t, commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE, got.GetLogBuiltinUint().GetField())
					bound = got.GetLogBuiltinUint().GetCond()
				}
				require.NotNil(t, bound)
				require.Equal(t, tc.min, bound.Min)
				require.Equal(t, tc.max, bound.Max)
				require.False(t, bound.GetMinExclusive())
				require.Equal(t, tc.max != nil, bound.GetMaxExclusive())
			})
		}
	}
}
