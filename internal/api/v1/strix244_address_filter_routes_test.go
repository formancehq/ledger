package v1

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/go-libs/v5/pkg/authn/jwt"
	"github.com/formancehq/go-libs/v5/pkg/query"
	"github.com/formancehq/go-libs/v5/pkg/storage/bun/paginate"

	ledger "github.com/formancehq/ledger/internal"
	storagecommon "github.com/formancehq/ledger/internal/storage/common"
)

// STRIX-244 at the v1 HTTP boundary.
//
// What these tests prove: the legacy v1 routes forward a hostile address
// (source / destination / account) value to the ledger controller unchanged,
// as a filter VALUE of query.Match inside ResourceQuery.Builder, next to the
// metadata clause. That builder is what the storage layer turns into SQL in
// common.ResourceRepository.buildFilteredDataset, where the value is bound
// (see internal/storage/ledger/strix244_bound_filters_test.go for the real
// queries). The controller is mocked, so these tests do not run SQL.

var strix244V1HostileAddresses = []string{
	"nosuch:x?0", "nosuch:x?", "nosuch:x?1", "nosuch:x'y", "nosuch:x''y", `nosuch:x\y`,
	`nosuch:x"y`, "nosuch:x(y)", "nosuch:x--y", "nosuch:x/*y*/", "nosuch:x;y",
	"users:x?0:", "users:x'y:...", "nosuch:x?0' or '1'='1",
}

func strix244V1Builder(t *testing.T, q any) query.Builder {
	t.Helper()
	switch q := q.(type) {
	case storagecommon.InitialPaginatedQuery[any]:
		return q.Options.Builder
	case storagecommon.ResourceQuery[ledger.GetAggregatedVolumesOptions]:
		return q.Builder
	}
	require.FailNow(t, "unexpected query type", "%T", q)
	return nil
}

func TestStrix244V1AddressFiltersReachStorageAsValues(t *testing.T) {
	t.Parallel()

	for _, hostile := range strix244V1HostileAddresses {
		t.Run(hostile, func(t *testing.T) {
			t.Parallel()

			type route struct {
				path     string
				params   url.Values
				expected query.Builder
				expect   func(*LedgerController, *query.Builder)
			}
			routes := []route{
				{
					path:     "/xxx/accounts",
					params:   url.Values{"address": {hostile}, "metadata[stage]": {"bbb"}},
					expected: query.And(query.Match("address", hostile), query.Match("metadata[stage]", "bbb")),
					expect: func(l *LedgerController, got *query.Builder) {
						l.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.PaginatedQuery[any]) (*paginate.Cursor[ledger.Account], error) {
								*got = strix244V1Builder(t, q)
								return &paginate.Cursor[ledger.Account]{Data: []ledger.Account{}}, nil
							})
					},
				},
				{
					path:     "/xxx/balances",
					params:   url.Values{"address": {hostile}, "metadata[stage]": {"bbb"}},
					expected: query.And(query.Match("address", hostile), query.Match("metadata[stage]", "bbb")),
					expect: func(l *LedgerController, got *query.Builder) {
						l.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.PaginatedQuery[any]) (*paginate.Cursor[ledger.Account], error) {
								*got = strix244V1Builder(t, q)
								return &paginate.Cursor[ledger.Account]{Data: []ledger.Account{}}, nil
							})
					},
				},
				{
					path: "/xxx/transactions",
					params: url.Values{
						"source": {hostile}, "destination": {hostile}, "account": {hostile},
						"metadata[stage]": {"bbb"},
					},
					expected: query.And(
						query.Match("source", hostile),
						query.Match("destination", hostile),
						query.Match("account", hostile),
						query.Match("metadata[stage]", "bbb"),
					),
					expect: func(l *LedgerController, got *query.Builder) {
						l.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.PaginatedQuery[any]) (*paginate.Cursor[ledger.Transaction], error) {
								*got = strix244V1Builder(t, q)
								return &paginate.Cursor[ledger.Transaction]{Data: []ledger.Transaction{}}, nil
							})
					},
				},
				{
					path:     "/xxx/aggregate/balances",
					params:   url.Values{"address": {hostile}},
					expected: query.Match("address", hostile),
					expect: func(l *LedgerController, got *query.Builder) {
						l.EXPECT().GetAggregatedBalances(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.ResourceQuery[ledger.GetAggregatedVolumesOptions]) (ledger.BalancesByAssets, error) {
								*got = strix244V1Builder(t, q)
								return ledger.BalancesByAssets{}, nil
							})
					},
				},
			}

			for _, r := range routes {
				systemController, ledgerController := newTestingSystemController(t, true)
				var got query.Builder
				r.expect(ledgerController, &got)

				router := NewRouter(systemController, jwt.NewNoAuth(), "develop", os.Getenv("DEBUG") == "true")
				req := httptest.NewRequest(http.MethodGet, r.path, nil)
				req.URL.RawQuery = r.params.Encode()
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)

				require.Equal(t, http.StatusOK, rec.Code, "%s: %s", r.path, rec.Body.String())
				require.Equal(t, r.expected, got, r.path)
			}
		})
	}
}
