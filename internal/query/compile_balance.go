package query

import (
	"fmt"
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Balance predicates select accounts using only the read projection. The
// selected color is explicit; an empty color denotes the default color.
func compileAccountBalanceCondition[D readstore.Direction](ctx *compileCtx, c *commonpb.AccountBalanceCondition) (readstore.Iterator[D], error) {
	if err := commonpb.ValidateAccountBalanceCondition(c); err != nil {
		return nil, domain.NewFilterCompilationError("invalid balance condition: %v", err)
	}
	version, err := requireIndexReady(ctx, indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE), "balance")
	if err != nil {
		return nil, err
	}
	cond := c.GetCond()
	lowerValue, err := resolveBalanceBound(cond.Min, cond.GetParamMin(), ctx.params)
	if err != nil {
		return nil, err
	}
	upperValue, err := resolveBalanceBound(cond.Max, cond.GetParamMax(), ctx.params)
	if err != nil {
		return nil, err
	}
	if lowerValue != nil && cond.GetMinExclusive() {
		lowerValue.Add(lowerValue, big.NewInt(1))
	}
	if upperValue != nil && cond.GetMaxExclusive() {
		upperValue.Sub(upperValue, big.NewInt(1))
	}
	if lowerValue != nil && upperValue != nil && lowerValue.Cmp(upperValue) > 0 {
		return readstore.Slice[D](nil), nil
	}
	prefix := readstore.BalanceIndexPrefixV(ctx.kb, ctx.ledgerName, c.GetAssetBase(), uint8(c.GetPrecision()), c.GetColor(), version.Version) // #nosec G115 -- ValidateAccountBalanceCondition bounds precision before conversion.
	stats := &IteratorStats{Label: fmt.Sprintf("balance(%s/%d,%q)", c.GetAssetBase(), c.GetPrecision(), c.GetColor()), Kind: "Range", Prefix: "balance"}
	if lowerValue != nil && upperValue != nil && lowerValue.Cmp(upperValue) == 0 {
		iter, err := leavesFor[D]().eventResolve(ctx, readstore.EncodeBalance(prefix, lowerValue))
		if err != nil {
			return nil, fmt.Errorf("creating balance equality iterator: %w", err)
		}
		stats.Kind = "EventResolve"

		return track[D](iter, ctx.profile, stats), nil
	}
	lower := append(append([]byte(nil), prefix...), readstore.TypeTagString)
	upper := append(append([]byte(nil), prefix...), readstore.TypeTagString+1)
	if lowerValue != nil {
		lower = readstore.EncodeBalance(append([]byte(nil), prefix...), lowerValue)
	}
	if upperValue != nil {
		upper = readstore.EncodeBalance(append([]byte(nil), prefix...), new(big.Int).Add(upperValue, big.NewInt(1)))
	}
	iter, err := readstore.NewVariableValueEventResolveRangeIterator(ctx.indexReader, lower, upper, len(prefix), ctx.pin)
	if err != nil {
		return nil, fmt.Errorf("creating balance range iterator: %w", err)
	}
	result, err := materialize[D](iter, ctx.profile, stats)
	if err != nil {
		return nil, err
	}

	return track[D](result, ctx.profile, stats), nil
}

func resolveBalanceBound(literal *string, param string, params map[string]*commonpb.ParameterValue) (*big.Int, error) {
	if param != "" {
		value, ok := params[param]
		if !ok {
			return nil, domain.NewFilterCompilationError("missing balance parameter %q", param)
		}
		switch v := value.GetValue().(type) {
		case *commonpb.ParameterValue_StringValue:
			literal = &v.StringValue
		case *commonpb.ParameterValue_Int64Value:
			return big.NewInt(v.Int64Value), nil
		case *commonpb.ParameterValue_Uint64Value:
			return new(big.Int).SetUint64(v.Uint64Value), nil
		default:
			return nil, domain.NewFilterCompilationError("balance parameter %q must be an integer or an exact decimal string", param)
		}
	}
	if literal == nil {
		return nil, nil
	}
	value, err := commonpb.ParseBalanceBound(*literal)
	if err != nil {
		return nil, domain.NewFilterCompilationError("invalid balance bound: %v", err)
	}

	return value, nil
}
