package main

import (
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// Account balance predicates (internal/query/compile_balance.go). A leaf
// selects the accounts holding a volume cell for exactly (asset base,
// precision, color) whose signed balance input - output lies in the range; an
// absent cell never matches, and colors are never summed. The compiler serves
// it from the balance builtin index, so it rides the same index lifecycle as
// has-asset.

// balanceIndexID is the account balance builtin index. balanceIndexCanonical
// is its stable map key.
func balanceIndexID() *commonpb.IndexID {
	return indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
}

var balanceIndexCanonical = indexes.Canonical(balanceIndexID())

// balanceSeed is one committed cell the generator aims bounds at.
type balanceSeed struct {
	base      string
	precision uint32
	color     string
	value     *big.Int
}

// sampleBalanceSeeds draws up to four committed volume cells of ls.
func sampleBalanceSeeds(src *generation.Source, ls oracle.LedgerState) []balanceSeed {
	var seeds []balanceSeed
	for range 4 {
		k, v, ok := pickAtOrAfter(ls.Volumes(), oracle.VolumeKey{Address: poolAddress(src)})
		if !ok {
			break
		}

		base, precision := domain.ParseAssetPrecision(k.Asset)
		seeds = append(seeds, balanceSeed{base: base, precision: uint32(precision), color: k.Color, value: v.Balance()})
	}

	return seeds
}

// beyondInt64 is a magnitude no int64 holds, so the compiler's arbitrary
// precision path is exercised.
var beyondInt64 = new(big.Int).Lsh(big.NewInt(1), 64)

// genAccountBalanceFilter rolls a balance predicate aimed at a committed cell
// when one is sampled: the cell's own value, its neighbours, zero, or a value
// beyond int64, under every comparison form. Occasionally the cell is one
// nothing touched — another color, another precision or an unposted base.
func genAccountBalanceFilter(src *generation.Source, seeds []balanceSeed) *commonpb.QueryFilter {
	var seed balanceSeed
	if len(seeds) > 0 && !oneIn(src, 4) {
		seed = seeds[src.Intn(len(seeds))]
	} else {
		a := workloadAssets[int(generation.Choice(src, []uint8{0, 1, 2}))]
		seed = balanceSeed{base: a.base, precision: a.precision, value: big.NewInt(int64(generation.Choice(src, []uint8{0, 1, 100})))}
	}

	if oneIn(src, 8) {
		// randomColor never produces more than two letters.
		switch generation.Choice(src, []uint8{0, 1, 2}) {
		case 0:
			seed.color = "ZZZ"
		case 1:
			seed.precision += 4
		default:
			seed.base = "ZZZ"
		}
	}

	v := new(big.Int).Set(seed.value)
	switch generation.Choice(src, []uint8{0, 0, 0, 1, 2, 3, 4}) {
	case 1:
		v.Add(v, big.NewInt(1))
	case 2:
		v.Sub(v, big.NewInt(1))
	case 3:
		v.SetInt64(0)
	case 4:
		v.Set(beyondInt64)
		if oneIn(src, 2) {
			v.Neg(v)
		}
	}

	leaf := func(lo, hi *big.Int, loExclusive, hiExclusive bool) *commonpb.QueryFilter {
		return filterBalance(seed.base, seed.precision, seed.color, &commonpb.BigIntCondition{
			Min: balanceLiteral(src, lo), Max: balanceLiteral(src, hi), MinExclusive: loExclusive, MaxExclusive: hiExclusive,
		})
	}
	spread := big.NewInt(int64(generation.Choice(src, []uint8{1, 10, 100})))

	switch generation.Choice(src, []uint8{0, 1, 2, 3, 4, 5, 6, 7}) {
	case 0:
		return leaf(v, v, false, false)
	case 1:
		// != is the union of the two open half-ranges, as the textual form builds it.
		return filterOr(leaf(nil, v, false, true), leaf(v, nil, true, false))
	case 2:
		return leaf(v, nil, true, false)
	case 3:
		return leaf(v, nil, false, false)
	case 4:
		return leaf(nil, v, false, true)
	case 5:
		return leaf(nil, v, false, false)
	case 6:
		return leaf(new(big.Int).Sub(v, spread), new(big.Int).Add(v, spread), oneIn(src, 2), oneIn(src, 2))
	default:
		// Inverted: matches nothing.
		return leaf(new(big.Int).Add(v, spread), new(big.Int).Sub(v, spread), false, false)
	}
}

// balanceLiteral renders a bound as the decimal string the condition carries,
// sometimes with a redundant leading zero the parser also accepts.
func balanceLiteral(src *generation.Source, v *big.Int) *string {
	if v == nil {
		return nil
	}

	s := v.String()
	if oneIn(src, 16) {
		if v.Sign() < 0 {
			s = "-0" + s[1:]
		} else {
			s = "0" + s
		}
	}

	return &s
}

func filterBalance(base string, precision uint32, color string, cond *commonpb.BigIntCondition) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountBalance{AccountBalance: &commonpb.AccountBalanceCondition{
		AssetBase: base, Precision: precision, Color: color, Cond: cond,
	}}}
}

// accountBalanceMatches evaluates a balance leaf on addr the way the compiler
// does: the cell must exist, an exclusive bound tightens by one, and an
// inverted range is empty. A leaf still carrying a parameter, or one the shape
// check refuses, matches nothing: such a filter never serves a page.
func accountBalanceMatches(ls oracle.LedgerState, addr string, c *commonpb.AccountBalanceCondition) bool {
	v, ok := ls.CellBalance(addr, c.GetAssetBase(), c.GetPrecision(), c.GetColor())
	if !ok || commonpb.ValidateAccountBalanceCondition(c) != nil {
		return false
	}

	cond := c.GetCond()
	if cond.GetParamMin() != "" || cond.GetParamMax() != "" {
		return false
	}

	if cond.Min != nil {
		lo, _ := commonpb.ParseBalanceBound(cond.GetMin()) // validated above
		if cmp := v.Cmp(lo); cmp < 0 || cmp == 0 && cond.GetMinExclusive() {
			return false
		}
	}

	if cond.Max != nil {
		hi, _ := commonpb.ParseBalanceBound(cond.GetMax()) // validated above
		if cmp := v.Cmp(hi); cmp > 0 || cmp == 0 && cond.GetMaxExclusive() {
			return false
		}
	}

	return true
}

// describeBalance renders a balance leaf: asset, quoted color, and bounds with
// exclusive ones parenthesized, absent ones as "_" and parameters as "$name".
func describeBalance(c *commonpb.AccountBalanceCondition) string {
	head := "balance:" + c.GetAssetBase() + "/" + strconv.FormatUint(uint64(c.GetPrecision()), 10) + "," + strconv.Quote(c.GetColor())
	cond := c.GetCond()
	if cond == nil {
		return head + "[nil]"
	}

	bound := func(literal *string, param string) string {
		switch {
		case param != "":
			return "$" + param
		case literal != nil:
			return *literal
		default:
			return "_"
		}
	}

	//nolint:protogetter // presence distinguishes an absent bound from an empty one
	lo, hi := bound(cond.Min, cond.GetParamMin()), bound(cond.Max, cond.GetParamMax())
	if cond.GetMinExclusive() {
		lo = "(" + lo
	}
	if cond.GetMaxExclusive() {
		hi += ")"
	}

	return head + "[" + lo + "," + hi + "]"
}

// anyAccountBalance rolls a balance leaf with every field drawn independently,
// most of them outside what the shape check accepts.
func anyAccountBalance(src *generation.Source) *commonpb.AccountBalanceCondition {
	c := &commonpb.AccountBalanceCondition{
		AssetBase: generation.Choice(src, []string{"", "USD", "EUR", "COIN", "ZZZ", "USD/2", "usd"}),
		Precision: generation.Choice(src, []uint32{0, 2, math.MaxUint8, math.MaxUint8 + 1, math.MaxUint32}),
		Color:     generation.Choice(src, []string{"", "", "A", "BLUE", "red", "A1", strings.Repeat("A", 33)}),
	}
	if oneIn(src, 6) {
		return c
	}

	bound := func() *string {
		if oneIn(src, 2) {
			return nil
		}
		v := generation.Choice(src, []string{"", "0", "-1", "1", "007", "-0", "1.5", "+1", " 1", "-", "1e3",
			"99999999999999999999999", "-99999999999999999999999"})

		return &v
	}
	param := func() string {
		if !oneIn(src, 6) {
			return ""
		}

		return generation.Choice(src, []string{"p0", "p1", "0p", "bad name"})
	}
	c.Cond = &commonpb.BigIntCondition{
		Min: bound(), Max: bound(), MinExclusive: oneIn(src, 2), MaxExclusive: oneIn(src, 2),
		ParamMin: param(), ParamMax: param(),
	}

	return c
}

// --- prepared-query parameters -------------------------------------------

// balanceParam binds a literal bound to a parameter of a type the compiler
// resolves to the same value: an int64 or uint64 when it fits, else the
// decimal string. A non-canonical literal stays a string, so substitution
// restores it verbatim.
func balanceParam(src *generation.Source, literal string) *commonpb.ParameterValue {
	v, err := commonpb.ParseBalanceBound(literal)
	if err != nil || v.String() != literal || oneIn(src, 2) {
		return stringParam(literal)
	}

	switch {
	case v.IsInt64() && (v.Sign() < 0 || oneIn(src, 2)):
		return intParam(v.Int64())
	case v.IsUint64():
		return uintParam(v.Uint64())
	default:
		return stringParam(literal)
	}
}

// genBalanceParamValue draws a bound near a committed cell's balance.
func genBalanceParamValue(src *generation.Source, ls oracle.LedgerState) *commonpb.ParameterValue {
	v := big.NewInt(0)
	if seeds := sampleBalanceSeeds(src, ls); len(seeds) > 0 {
		v.Set(seeds[src.Intn(len(seeds))].value)
	}
	v.Add(v, big.NewInt(int64(generation.Choice(src, []int8{0, 0, -1, 1}))))

	return balanceParam(src, v.String())
}

func parameterizeBalance(src *generation.Source, bc *commonpb.BigIntCondition, pz *paramizer) {
	if bc == nil {
		return
	}

	if bc.Min != nil && rollParameterize(src) {
		bc.ParamMin = pz.put(pz.next(), balanceParam(src, bc.GetMin()))
		bc.Min = nil
	}

	if bc.Max != nil && rollParameterize(src) {
		bc.ParamMax = pz.put(pz.next(), balanceParam(src, bc.GetMax()))
		bc.Max = nil
	}
}

// substituteBalance mirrors the compiler's resolveBalanceBound: a string must
// be an exact decimal, an int64 or uint64 is taken as is, anything else or a
// missing parameter fails.
func substituteBalance(bc *commonpb.BigIntCondition, params preparedParams) bool {
	if bc == nil {
		return true
	}

	ok := true
	if bc.GetParamMin() != "" {
		if v, found := lookupBalance(params, bc.GetParamMin()); found {
			bc.Min = &v
			bc.ParamMin = ""
		} else {
			ok = false
		}
	}

	if bc.GetParamMax() != "" {
		if v, found := lookupBalance(params, bc.GetParamMax()); found {
			bc.Max = &v
			bc.ParamMax = ""
		} else {
			ok = false
		}
	}

	return ok
}

func lookupBalance(params preparedParams, name string) (string, bool) {
	pv, ok := params[name]
	if !ok {
		return "", false
	}

	switch v := pv.GetValue().(type) {
	case *commonpb.ParameterValue_StringValue:
		if _, err := commonpb.ParseBalanceBound(v.StringValue); err != nil {
			return "", false
		}

		return v.StringValue, true
	case *commonpb.ParameterValue_Int64Value:
		return strconv.FormatInt(v.Int64Value, 10), true
	case *commonpb.ParameterValue_Uint64Value:
		return strconv.FormatUint(v.Uint64Value, 10), true
	default:
		return "", false
	}
}

func collectBalanceParams(bc *commonpb.BigIntCondition, out *[]paramNeed) {
	if bc.GetParamMin() != "" {
		*out = append(*out, paramNeed{bc.GetParamMin(), paramKindBalance})
	}

	if bc.GetParamMax() != "" {
		*out = append(*out, paramNeed{bc.GetParamMax(), paramKindBalance})
	}
}

// filterHasBalanceLeaf reports whether any leaf of f is a balance predicate.
func filterHasBalanceLeaf(f *commonpb.QueryFilter) bool {
	return anyLeaf(f, func(leaf *commonpb.QueryFilter) bool { return leaf.GetAccountBalance() != nil })
}

// filterHasColoredBalanceLeaf reports whether any balance leaf of f selects an
// explicit color.
func filterHasColoredBalanceLeaf(f *commonpb.QueryFilter) bool {
	return anyLeaf(f, func(leaf *commonpb.QueryFilter) bool { return leaf.GetAccountBalance().GetColor() != "" })
}

// filterHasBalanceParam reports whether f carries a balance bound parameter.
func filterHasBalanceParam(f *commonpb.QueryFilter) bool {
	return slices.ContainsFunc(collectParams(f), func(n paramNeed) bool { return n.kind == paramKindBalance })
}
