//go:build it

package ledger_test

import (
	"fmt"
	"math/big"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/go-libs/v5/pkg/query"
	"github.com/formancehq/go-libs/v5/pkg/types/metadata"
	"github.com/formancehq/go-libs/v5/pkg/types/pointer"
	"github.com/formancehq/go-libs/v5/pkg/types/time"

	ledger "github.com/formancehq/ledger/internal"
	"github.com/formancehq/ledger/internal/storage/common"
	ledgerstore "github.com/formancehq/ledger/internal/storage/ledger"
)

// STRIX-244: user-controlled filter values must be bound, and a value must
// never change the structure of the SQL statement or the arguments bound to
// other clauses.
//
// Each case below runs a real query against Postgres. The hostile value is
// always combined with a metadata clause, in both orders and under $and and
// $or, so an argument stolen through a `?`/`?N` sequence, or a literal broken
// by a quote, would show up as a SQL error or as a wrong row set.

// strix244HostileFragments are the characters and sequences that must be inert
// in an address (or other filter) value.
var strix244HostileFragments = []string{
	"?", "?0", "?1", "'", "''", `\`, `"`, "(", ")", "--", "/*", "*/", ";",
	"?TableAlias", `\?`, "' or '1'='1", "?0' or 1=1 --",
}

// strix244HostileAddresses returns, for each hostile fragment, an exact address
// and partial addresses (with the fragment in a segment) that match no seeded
// account.
func strix244HostileAddresses() map[string]string {
	ret := map[string]string{}
	for i, fragment := range strix244HostileFragments {
		ret[fmt.Sprintf("exact/%02d", i)] = "nosuch:x" + fragment + "y"
		ret[fmt.Sprintf("exact_bare/%02d", i)] = fragment
		ret[fmt.Sprintf("partial_segment/%02d", i)] = "s244:x" + fragment + ":"
		ret[fmt.Sprintf("partial_first/%02d", i)] = "nosuch" + fragment + ":"
		ret[fmt.Sprintf("partial_double/%02d", i)] = "s244::" + fragment
		ret[fmt.Sprintf("partial_wildcard/%02d", i)] = "nosuch" + fragment + ":..."
	}
	return ret
}

type strix244Fixture struct {
	store *ledgerstore.Store
	pit   time.Time
}

// Seeded data:
//   - tx "aaa": world -> s244:alpha 100 USD; account s244:alpha has stage=aaa
//   - tx "bbb": world -> s244:bravo 100 EUR; account s244:bravo has stage=bbb
func newStrix244Fixture(t *testing.T) strix244Fixture {
	t.Helper()
	ctx := logging.TestingContext()
	store := newLedgerStore(t)

	now := time.Now()
	ts := now.Add(-time.Minute)
	for _, seed := range []struct {
		stage   string
		account string
		asset   string
	}{
		{"aaa", "s244:alpha", "USD"},
		{"bbb", "s244:bravo", "EUR"},
	} {
		tx := ledger.NewTransaction().
			WithPostings(ledger.NewPosting("world", seed.account, seed.asset, big.NewInt(100))).
			WithMetadata(metadata.Metadata{"stage": seed.stage}).
			WithTimestamp(ts).
			WithInsertedAt(ts)
		require.NoError(t, commitTransactionAndUpsertAccounts(ctx, store, pointer.For(tx)))
	}
	require.NoError(t, store.UpdateAccountsMetadata(ctx, map[string]metadata.Metadata{
		"s244:alpha": {"stage": "aaa"},
		"s244:bravo": {"stage": "bbb"},
	}, ts))

	return strix244Fixture{store: store, pit: now}
}

func (f strix244Fixture) pitFor(withPIT bool) *time.Time {
	if withPIT {
		return pointer.For(f.pit)
	}
	return nil
}

func (f strix244Fixture) accounts(t *testing.T, builder query.Builder, withPIT bool) []string {
	t.Helper()
	ctx := logging.TestingContext()
	rq := common.ResourceQuery[any]{Builder: builder, PIT: f.pitFor(withPIT)}

	page, err := f.store.Accounts().Paginate(ctx, common.InitialPaginatedQuery[any]{PageSize: 100, Options: rq})
	require.NoError(t, err, "a filter value must never change the SQL statement")
	ret := make([]string, 0, len(page.Data))
	for _, account := range page.Data {
		ret = append(ret, account.Address)
	}

	count, err := f.store.Accounts().Count(ctx, rq)
	require.NoError(t, err)
	require.Equal(t, len(ret), count)

	slices.Sort(ret)
	return ret
}

func (f strix244Fixture) volumes(t *testing.T, builder query.Builder, withPIT bool) []string {
	t.Helper()
	ctx := logging.TestingContext()
	page, err := f.store.Volumes().Paginate(ctx, common.InitialPaginatedQuery[ledger.GetVolumesOptions]{
		PageSize: 100,
		Options: common.ResourceQuery[ledger.GetVolumesOptions]{
			Builder: builder,
			PIT:     f.pitFor(withPIT),
		},
	})
	require.NoError(t, err, "a filter value must never change the SQL statement")
	ret := make([]string, 0, len(page.Data))
	for _, v := range page.Data {
		ret = append(ret, v.Account+"/"+v.Asset)
	}
	slices.Sort(ret)
	return ret
}

func (f strix244Fixture) aggregatedBalances(t *testing.T, builder query.Builder, withPIT bool) []string {
	t.Helper()
	ctx := logging.TestingContext()
	ret, err := f.store.AggregatedVolumes().GetOne(ctx, common.ResourceQuery[ledger.GetAggregatedVolumesOptions]{
		Builder: builder,
		PIT:     f.pitFor(withPIT),
	})
	require.NoError(t, err, "a filter value must never change the SQL statement")
	assets := make([]string, 0, len(ret.Aggregated))
	for asset, volumes := range ret.Aggregated {
		assets = append(assets, asset+"="+volumes.Input.String())
	}
	slices.Sort(assets)
	return assets
}

func (f strix244Fixture) transactions(t *testing.T, builder query.Builder, withPIT bool) []string {
	t.Helper()
	ctx := logging.TestingContext()
	rq := common.ResourceQuery[any]{Builder: builder, PIT: f.pitFor(withPIT)}

	page, err := f.store.Transactions().Paginate(ctx, common.InitialPaginatedQuery[any]{PageSize: 100, Options: rq})
	require.NoError(t, err, "a filter value must never change the SQL statement")
	ret := make([]string, 0, len(page.Data))
	for _, tx := range page.Data {
		ret = append(ret, tx.Metadata["stage"])
	}

	count, err := f.store.Transactions().Count(ctx, rq)
	require.NoError(t, err)
	require.Equal(t, len(ret), count)

	slices.Sort(ret)
	return ret
}

// strix244Combinations returns, for a hostile filter clause, the builders to
// run and the rows each must return, given the rows a `metadata[stage] = bbb`
// clause selects on its own (bbbRows).
func strix244Combinations(hostile query.Builder, bbbRows []string) map[string]struct {
	builder  query.Builder
	expected []string
} {
	meta := func() query.Builder { return query.Match("metadata[stage]", "bbb") }
	return map[string]struct {
		builder  query.Builder
		expected []string
	}{
		"alone":            {hostile, []string{}},
		"and_hostile_meta": {query.And(hostile, meta()), []string{}},
		"and_meta_hostile": {query.And(meta(), hostile), []string{}},
		"or_hostile_meta":  {query.Or(hostile, meta()), bbbRows},
		"or_meta_hostile":  {query.Or(meta(), hostile), bbbRows},
		"not_and_meta":     {query.And(meta(), query.Not(hostile)), bbbRows},
	}
}

func TestStrix244BoundAddressFilters(t *testing.T) {
	t.Parallel()
	f := newStrix244Fixture(t)

	type resource struct {
		name    string
		keys    []string
		bbbRows []string
		run     func(*testing.T, query.Builder, bool) []string
	}
	resources := []resource{
		{"accounts", []string{"address"}, []string{"s244:bravo"}, f.accounts},
		{"volumes", []string{"account", "address"}, []string{"s244:bravo/EUR"}, f.volumes},
		{"aggregated_balances", []string{"address"}, []string{"EUR=100"}, f.aggregatedBalances},
		{"transactions", []string{"account", "source", "destination"}, []string{"bbb"}, f.transactions},
	}

	for _, res := range resources {
		for _, withPIT := range []bool{false, true} {
			for _, key := range res.keys {
				for addrName, addr := range strix244HostileAddresses() {
					for comboName, combo := range strix244Combinations(query.Match(key, addr), res.bbbRows) {
						name := fmt.Sprintf("%s/pit=%v/%s/%s/%s", res.name, withPIT, key, addrName, comboName)
						t.Run(name, func(t *testing.T) {
							t.Parallel()
							require.Equal(t, combo.expected, res.run(t, combo.builder, withPIT),
								"filter %s=%q", key, addr)
						})
					}
				}
			}
		}
	}
}

func TestStrix244BoundAddressFiltersControls(t *testing.T) {
	t.Parallel()
	f := newStrix244Fixture(t)

	for _, withPIT := range []bool{false, true} {
		t.Run(fmt.Sprintf("pit=%v", withPIT), func(t *testing.T) {
			t.Parallel()

			// Legitimate exact and partial matches keep working.
			require.Equal(t, []string{"s244:alpha"}, f.accounts(t, query.Match("address", "s244:alpha"), withPIT))
			require.Equal(t, []string{"s244:alpha", "s244:bravo"}, f.accounts(t, query.Match("address", "s244:"), withPIT))
			require.Equal(t, []string{"s244:alpha", "s244:bravo"}, f.accounts(t, query.Match("address", "s244:..."), withPIT))
			require.Equal(t, []string{"s244:alpha"}, f.accounts(t, query.Match("address", ":alpha"), withPIT))
			require.Equal(t, []string{"s244:bravo"}, f.accounts(t, query.And(query.Match("address", "s244:"), query.Match("metadata[stage]", "bbb")), withPIT))

			require.Equal(t, []string{"s244:alpha/USD"}, f.volumes(t, query.Match("account", "s244:alpha"), withPIT))
			require.Equal(t, []string{"s244:alpha/USD", "s244:bravo/EUR"}, f.volumes(t, query.Match("account", "s244:"), withPIT))
			require.Equal(t, []string{"s244:bravo/EUR"}, f.volumes(t, query.And(query.Match("account", "s244:..."), query.Match("metadata[stage]", "bbb")), withPIT))

			require.Equal(t, []string{"USD=100"}, f.aggregatedBalances(t, query.Match("address", "s244:alpha"), withPIT))
			require.Equal(t, []string{"EUR=100", "USD=100"}, f.aggregatedBalances(t, query.Match("address", "s244:"), withPIT))
			require.Equal(t, []string{"EUR=100"}, f.aggregatedBalances(t, query.And(query.Match("address", "s244:"), query.Match("metadata[stage]", "bbb")), withPIT))

			require.Equal(t, []string{"aaa"}, f.transactions(t, query.Match("destination", "s244:alpha"), withPIT))
			require.Equal(t, []string{"aaa", "bbb"}, f.transactions(t, query.Match("source", "world"), withPIT))
			require.Equal(t, []string{"aaa", "bbb"}, f.transactions(t, query.Match("account", "s244:"), withPIT))
			require.Equal(t, []string{"bbb"}, f.transactions(t, query.And(query.Match("account", "s244:..."), query.Match("metadata[stage]", "bbb")), withPIT))
		})
	}
}

// TestStrix244BoundInAndLateralFilters covers the $in operator and the LATERAL
// address filter (pushed into the accounts sub-select for partial addresses),
// with hostile values mixed with legitimate ones.
func TestStrix244BoundInAndLateralFilters(t *testing.T) {
	t.Parallel()
	f := newStrix244Fixture(t)

	for _, withPIT := range []bool{false, true} {
		for i, fragment := range strix244HostileFragments {
			hostileExact := "nosuch:x" + fragment + "y"
			hostilePartial := "s244:x" + fragment + ":"
			name := fmt.Sprintf("pit=%v/%02d", withPIT, i)

			t.Run(name+"/in", func(t *testing.T) {
				t.Parallel()
				in := func(key string) query.Builder {
					return query.In(key, []any{hostileExact, "s244:alpha"})
				}
				meta := func(stage string) query.Builder { return query.Match("metadata[stage]", stage) }

				require.Equal(t, []string{"s244:alpha"}, f.accounts(t, query.And(meta("aaa"), in("address")), withPIT))
				require.Equal(t, []string{}, f.accounts(t, query.And(in("address"), meta("bbb")), withPIT))
				require.Equal(t, []string{"s244:alpha/USD"}, f.volumes(t, query.And(meta("aaa"), in("account")), withPIT))
				require.Equal(t, []string{}, f.volumes(t, query.And(in("account"), meta("bbb")), withPIT))
				require.Equal(t, []string{"USD=100"}, f.aggregatedBalances(t, query.And(meta("aaa"), in("address")), withPIT))
				require.Equal(t, []string{}, f.aggregatedBalances(t, query.And(in("address"), meta("bbb")), withPIT))
				require.Equal(t, []string{"aaa"}, f.transactions(t, query.And(meta("aaa"), in("account")), withPIT))
				require.Equal(t, []string{"aaa"}, f.transactions(t, query.And(in("destination"), meta("aaa")), withPIT))
				require.Equal(t, []string{}, f.transactions(t, query.And(in("destination"), meta("bbb")), withPIT))
				require.Equal(t, []string{}, f.transactions(t, query.And(meta("aaa"), query.In("source", []any{hostileExact})), withPIT))
			})

			t.Run(name+"/lateral", func(t *testing.T) {
				t.Parallel()
				// An $or whose branches all hold an address filter is pushed into
				// the LATERAL join: every value (legitimate partial, hostile exact,
				// hostile partial) is bound there too.
				addresses := func(key string) query.Builder {
					return query.Or(
						query.Match(key, hostilePartial),
						query.Match(key, "s244:"),
						query.Match(key, hostileExact),
					)
				}
				meta := func() query.Builder { return query.Match("metadata[stage]", "bbb") }

				require.Equal(t, []string{"s244:bravo"}, f.accounts(t, query.And(addresses("address"), meta()), withPIT))
				require.Equal(t, []string{"s244:bravo/EUR"}, f.volumes(t, query.And(addresses("account"), meta()), withPIT))
				require.Equal(t, []string{"s244:bravo/EUR"}, f.volumes(t, query.And(meta(), addresses("account")), withPIT))
				require.Equal(t, []string{"EUR=100"}, f.aggregatedBalances(t, query.And(addresses("address"), meta()), withPIT))
				require.Equal(t, []string{"EUR=100"}, f.aggregatedBalances(t, query.And(meta(), addresses("address")), withPIT))

				// Only hostile partial values in the LATERAL filter: no row.
				onlyHostile := query.Or(query.Match("account", hostilePartial), query.Match("account", "nosuch"+fragment+":..."))
				require.Equal(t, []string{}, f.volumes(t, query.And(onlyHostile, meta()), withPIT))
			})
		}
	}
}

// TestStrix244BoundOtherFilters checks the other user-controlled parts of a
// filter: the metadata key and the asset of a balance filter.
func TestStrix244BoundOtherFilters(t *testing.T) {
	t.Parallel()
	f := newStrix244Fixture(t)

	for i, fragment := range strix244HostileFragments {
		t.Run(fmt.Sprintf("%02d", i), func(t *testing.T) {
			t.Parallel()
			hostileMetaKey := query.Match("metadata[st"+fragment+"age]", "bbb")
			alpha := query.Match("address", "s244:alpha")
			require.Equal(t, []string{}, f.accounts(t, query.And(hostileMetaKey, alpha), false))
			require.Equal(t, []string{"s244:alpha"}, f.accounts(t, query.Or(hostileMetaKey, alpha), false))
			require.Equal(t, []string{}, f.accounts(t, query.And(query.Exists("metadata", "x"+fragment), alpha), false))

			hostileBalance := query.Gt("balance[US"+fragment+"D]", 0)
			require.Equal(t, []string{"s244:alpha"}, f.accounts(t, query.Or(hostileBalance, alpha), false))
			require.Equal(t, []string{}, f.accounts(t, query.And(alpha, hostileBalance), false))

			require.Equal(t, []string{}, f.transactions(t, query.And(query.Match("metadata[st"+fragment+"age]", "aaa"), query.Match("source", "world")), false))
			require.Equal(t, []string{}, f.volumes(t, query.And(query.Match("metadata[st"+fragment+"age]", "aaa"), query.Match("account", "s244:alpha")), false))
		})
	}

	// Legitimate balance filters keep working.
	require.Equal(t, []string{"s244:alpha"}, f.accounts(t, query.And(query.Match("address", "s244:"), query.Gt("balance[USD]", 0)), false))
}
