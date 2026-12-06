package v2

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/go-libs/v5/pkg/authn/jwt"
	"github.com/formancehq/go-libs/v5/pkg/query"
	"github.com/formancehq/go-libs/v5/pkg/storage/bun/paginate"

	ledger "github.com/formancehq/ledger/internal"
	storagecommon "github.com/formancehq/ledger/internal/storage/common"
)

// STRIX-244 at the v2 HTTP boundary.
//
// What these tests prove: a hostile address value sent in the v2 `query`
// parameter or request body (parsed by query.ParseJSON in getQueryBuilder)
// reaches the ledger controller unchanged, as a filter VALUE of query.Match in
// ResourceQuery.Builder, next to the metadata clause, for accounts,
// transactions, volumes and aggregate balances. That builder is what the
// storage layer turns into SQL in common.ResourceRepository.buildFilteredDataset,
// where the value is bound (see
// internal/storage/ledger/strix244_bound_filters_test.go for the real queries).
// The controller is mocked, so these tests do not run SQL.

var strix244V2HostileAddresses = []string{
	"nosuch:x?0", "nosuch:x?", "nosuch:x?1", "nosuch:x'y", "nosuch:x''y", `nosuch:x\y`,
	`nosuch:x"y`, "nosuch:x(y)", "nosuch:x--y", "nosuch:x/*y*/", "nosuch:x;y",
	"users:x?0:", "users:x'y:...", "nosuch:x?0' or '1'='1",
}

func strix244V2Filter(t *testing.T, key, address string) string {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"$and": []any{
			map[string]any{"$match": map[string]any{key: address}},
			map[string]any{"$match": map[string]any{"metadata[stage]": "bbb"}},
		},
	})
	require.NoError(t, err)
	return string(data)
}

func strix244V2Builder[Opts any](t *testing.T, q storagecommon.PaginatedQuery[Opts]) query.Builder {
	t.Helper()
	initial, ok := q.(storagecommon.InitialPaginatedQuery[Opts])
	require.True(t, ok, "unexpected query type %T", q)
	return initial.Options.Builder
}

func TestStrix244V2AddressFiltersReachStorageAsValues(t *testing.T) {
	t.Parallel()

	for _, hostile := range strix244V2HostileAddresses {
		for _, inBody := range []bool{false, true} {
			name := hostile + "/query_param"
			if inBody {
				name = hostile + "/body"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				type route struct {
					path   string
					key    string
					expect func(*LedgerController, *query.Builder)
				}
				routes := []route{
					{"/xxx/accounts", "address", func(l *LedgerController, got *query.Builder) {
						l.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.PaginatedQuery[any]) (*paginate.Cursor[ledger.Account], error) {
								*got = strix244V2Builder[any](t, q)
								return &paginate.Cursor[ledger.Account]{Data: []ledger.Account{}}, nil
							})
					}},
					{"/xxx/volumes", "account", func(l *LedgerController, got *query.Builder) {
						l.EXPECT().GetVolumesWithBalances(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.PaginatedQuery[ledger.GetVolumesOptions]) (*paginate.Cursor[ledger.VolumesWithBalanceByAssetByAccount], error) {
								*got = strix244V2Builder[ledger.GetVolumesOptions](t, q)
								return &paginate.Cursor[ledger.VolumesWithBalanceByAssetByAccount]{Data: []ledger.VolumesWithBalanceByAssetByAccount{}}, nil
							})
					}},
					{"/xxx/aggregate/balances", "address", func(l *LedgerController, got *query.Builder) {
						l.EXPECT().GetAggregatedBalances(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.ResourceQuery[ledger.GetAggregatedVolumesOptions]) (ledger.BalancesByAssets, error) {
								*got = q.Builder
								return ledger.BalancesByAssets{}, nil
							})
					}},
				}
				for _, key := range []string{"source", "destination", "account"} {
					routes = append(routes, route{"/xxx/transactions", key, func(l *LedgerController, got *query.Builder) {
						l.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, q storagecommon.PaginatedQuery[any]) (*paginate.Cursor[ledger.Transaction], error) {
								*got = strix244V2Builder[any](t, q)
								return &paginate.Cursor[ledger.Transaction]{Data: []ledger.Transaction{}}, nil
							})
					}})
				}

				for _, r := range routes {
					systemController, ledgerController := newTestingSystemController(t, true)
					var got query.Builder
					r.expect(ledgerController, &got)

					router := NewRouter(systemController, jwt.NewNoAuth(), "develop")
					filter := strix244V2Filter(t, r.key, hostile)
					var req *http.Request
					if inBody {
						req = httptest.NewRequest(http.MethodGet, r.path, bytes.NewBufferString(filter))
					} else {
						req = httptest.NewRequest(http.MethodGet, r.path, nil)
						req.URL.RawQuery = url.Values{"query": {filter}}.Encode()
					}
					rec := httptest.NewRecorder()
					router.ServeHTTP(rec, req)

					require.Equal(t, http.StatusOK, rec.Code, "%s %s: %s", r.path, r.key, rec.Body.String())
					require.NotNil(t, got, r.path)

					// Compare the JSON form: query.ParseJSON returns value types
					// while query.And returns pointers.
					expected, err := json.Marshal(query.And(
						query.Match(r.key, hostile),
						query.Match("metadata[stage]", "bbb"),
					))
					require.NoError(t, err)
					actual, err := json.Marshal(got)
					require.NoError(t, err)
					require.JSONEq(t, string(expected), string(actual), "%s %s", r.path, r.key)
				}
			})
		}
	}
}
