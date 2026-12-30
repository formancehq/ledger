package main

import (
	"math"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"hegel.dev/go/hegel"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

func balanceRange(color string, lo, hi *string, loExclusive, hiExclusive bool) *commonpb.QueryFilter {
	return filterBalance("USD", 2, color, &commonpb.BigIntCondition{Min: lo, Max: hi, MinExclusive: loExclusive, MaxExclusive: hiExclusive})
}

func balanceEq(color, v string) *commonpb.QueryFilter {
	return balanceRange(color, new(v), new(v), false, false)
}

// balanceLedger holds USD/2 cells acc:1 = 5, acc:1 BLUE = 7, a retained zero
// cell on acc:2, and the mirrored negative cells on world. acc:3 holds only
// EUR/2.
func balanceLedger(t *testing.T) oracle.LedgerState {
	t.Helper()

	return buildLedger(t,
		oracletest.TxReqColoredL("L", "world", "acc:1", "USD/2", "", 5),
		oracletest.TxReqColoredL("L", "world", "acc:1", "USD/2", "BLUE", 7),
		oracletest.TxReqColoredL("L", "world", "acc:2", "USD/2", "", 0),
		oracletest.TxReqColoredL("L", "world", "acc:3", "EUR/2", "", 3),
	)
}

func TestCellBalance(t *testing.T) {
	t.Parallel()

	ls := balanceLedger(t)

	v, ok := ls.CellBalance("world", "USD", 2, "BLUE")
	require.True(t, ok)
	require.Equal(t, big.NewInt(-7), v)

	v, ok = ls.CellBalance("acc:2", "USD", 2, "")
	require.True(t, ok)
	require.Zero(t, v.Sign())

	_, ok = ls.CellBalance("acc:1", "USD", 4, "")
	require.False(t, ok, "precision must match")
	_, ok = ls.CellBalance("acc:2", "USD", 2, "BLUE")
	require.False(t, ok, "colors are separate cells")
	_, ok = ls.CellBalance("acc:3", "USD", 2, "")
	require.False(t, ok)
}

// The window of each predicate is what compile_balance.go selects: only
// accounts holding the exact cell, exclusive bounds tightened by one, and a
// Not complemented against the account universe.
func TestAccountBalanceWindow(t *testing.T) {
	t.Parallel()

	ls := balanceLedger(t)
	window := func(f *commonpb.QueryFilter) []string {
		t.Helper()

		return accountWindow(ls, f, "", 10, false)
	}
	huge := "99999999999999999999999"

	require.Equal(t, []string{"acc:1"}, window(balanceEq("", "5")))
	require.Equal(t, []string{"acc:1"}, window(balanceEq("", "005")), "a redundant leading zero is the same bound")
	require.Equal(t, []string{"acc:2"}, window(balanceEq("", "0")), "a retained zero cell matches == 0")
	require.Equal(t, []string{"acc:1", "acc:3", "world"}, window(filterNot(balanceEq("", "0"))),
		"not complements against the universe, absent cells included")
	require.Equal(t, []string{"acc:1", "world"}, window(filterOr(balanceRange("", nil, new("0"), false, true), balanceRange("", new("0"), nil, true, false))),
		"!= 0 skips the absent cell and the zero cell")

	require.Equal(t, []string{"acc:1"}, window(balanceRange("BLUE", new("7"), nil, false, false)))
	require.Empty(t, window(balanceEq("", "12")), "colors are never summed")
	require.Equal(t, []string{"world"}, window(balanceRange("BLUE", nil, new("-6"), false, true)))

	require.Empty(t, window(balanceRange("", new("5"), new("5"), true, false)))
	require.Equal(t, []string{"acc:2", "world"}, window(balanceRange("", new("-5"), new("5"), false, true)))
	require.Equal(t, []string{"acc:2"}, window(balanceRange("", new("-5"), new("5"), true, true)))
	require.Empty(t, window(balanceRange("", new("5"), new("0"), false, false)), "an inverted range is empty")
	require.Equal(t, []string{"acc:1", "acc:2", "world"}, window(balanceRange("", new("-"+huge), new(huge), false, false)))

	require.Empty(t, window(filterBalance("USD", 4, "", &commonpb.BigIntCondition{Min: new("5"), Max: new("5")})), "precision must match")
	require.Empty(t, window(filterBalance("USD", 2, "", &commonpb.BigIntCondition{ParamMin: "p0"})), "an unbound parameter selects nothing")

	require.False(t, matchAccountFilterIn(ls, balanceEq("", "5"), "gone:1", false))
}

func TestGenAccountBalanceFilterIsServable(t *testing.T) {
	t.Parallel()

	ls := balanceLedger(t)

	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)

		for range 500 {
			f := genAccountBalanceFilter(src, sampleBalanceSeeds(src, ls))
			require.Nil(t, domain.ValidateFilterForTarget(f, accounts), describeFilter(f))
			require.False(t, classifyRejectedFilter(f, accounts).rejected, describeFilter(f))

			needed := map[string]struct{}{}
			neededIndexCanonicals(f, accounts, needed)
			require.Equal(t, map[string]struct{}{balanceIndexCanonical: {}}, needed, describeFilter(f))
		}
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))
}

func TestAnyAccountBalanceRollsAcceptedAndRefused(t *testing.T) {
	t.Parallel()

	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)
		kinds := map[bool]bool{}

		for range 500 {
			f := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountBalance{AccountBalance: anyAccountBalance(src)}}
			kinds[classifyRejectedFilter(f, accounts).rejected] = true
		}

		require.True(t, kinds[true] && kinds[false])
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))
}

// The compiler checks the balance index before it resolves the leaf's
// parameters, so a list query naming one may first answer not-ready.
func TestClassifyRejectedBalanceParam(t *testing.T) {
	t.Parallel()

	rf := classifyRejectedFilter(filterBalance("USD", 2, "", &commonpb.BigIntCondition{ParamMax: "p0"}), accounts)
	require.True(t, rf.rejected)
	require.Equal(t, map[string]priorIndex{balanceIndexCanonical: {label: "balance"}}, rf.prior)

	rf = classifyRejectedFilter(filterBalance("USD", 2, "red", &commonpb.BigIntCondition{Min: new("1")}), accounts)
	require.True(t, rf.rejected)
	require.Empty(t, rf.prior, "the shape check precedes the index check")
}

func TestSubstituteBalanceParamsLikeCompiler(t *testing.T) {
	t.Parallel()

	stored := filterBalance("USD", 2, "", &commonpb.BigIntCondition{ParamMin: "lo", ParamMax: "hi"})
	bounds := func(params preparedParams) (lo, hi string, ok bool) {
		bound, ok := substituteParams(stored, params)
		if !ok {
			return "", "", false
		}
		cond := bound.GetAccountBalance().GetCond()
		require.Empty(t, cond.GetParamMin())
		require.Empty(t, cond.GetParamMax())

		return cond.GetMin(), cond.GetMax(), true
	}

	lo, hi, ok := bounds(preparedParams{"lo": intParam(-3), "hi": uintParam(math.MaxUint64)})
	require.True(t, ok)
	require.Equal(t, "-3", lo)
	require.Equal(t, "18446744073709551615", hi)

	lo, _, ok = bounds(preparedParams{"lo": stringParam("-99999999999999999999999"), "hi": intParam(0)})
	require.True(t, ok)
	require.Equal(t, "-99999999999999999999999", lo)

	for name, bad := range map[string]*commonpb.ParameterValue{
		"not a number": stringParam("not-a-number"),
		"fraction":     stringParam("1.5"),
		"bool":         boolParam(true),
	} {
		_, _, ok = bounds(preparedParams{"lo": bad, "hi": intParam(0)})
		require.False(t, ok, name)
	}

	_, _, ok = bounds(preparedParams{"lo": intParam(0)})
	require.False(t, ok, "missing parameter")

	require.Equal(t, []paramNeed{{"lo", paramKindBalance}, {"hi", paramKindBalance}}, collectParams(stored))
}

func TestGenBalanceParamValueResolves(t *testing.T) {
	t.Parallel()

	ls := balanceLedger(t)

	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)

		for range 200 {
			_, ok := lookupBalance(preparedParams{"p": genBalanceParamValue(src, ls)}, "p")
			require.True(t, ok)
		}
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))
}

func TestAccountMatches_RequiresConsistentBalance(t *testing.T) {
	t.Parallel()

	ls := buildGlobal(t, oracletest.TxReqL("L", "world", "acc:1", "USD", 5)).Ledger("L")

	account := func(balance *commonpb.SignedBigInt) *commonpb.Account {
		return &commonpb.Account{
			Address: "acc:1", InsertionDate: stamp(1), UpdatedAt: stamp(1), FirstUsage: stamp(1),
			Volumes: []*commonpb.AccountVolume{{Asset: "USD", Volumes: &commonpb.VolumesWithBalance{
				Input:   commonpb.MustBigUintFromDecimal("5"),
				Output:  commonpb.MustBigUintFromDecimal("0"),
				Balance: balance,
			}}},
		}
	}

	require.True(t, accountMatches(ls, "acc:1", account(commonpb.MustSignedBigIntFromDecimal("5"))))
	require.False(t, accountMatches(ls, "acc:1", account(commonpb.MustSignedBigIntFromDecimal("4"))))
	require.False(t, accountMatches(ls, "acc:1", account(nil)), "a missing balance is malformed")

	_, ok := accountVolumeSet(account(commonpb.MustSignedBigIntFromDecimal("-5")))
	require.False(t, ok)
	_, ok = accountVolumeSet(account(commonpb.MustSignedBigIntFromDecimal("5")))
	require.True(t, ok)
}
