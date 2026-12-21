package filterexpr

import (
	"errors"
	"fmt"
	"strings"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// BalanceCond compares an account's exact asset balance.
type BalanceCond struct {
	Asset string      `parser:"'balance' '[' @(AssetRef | Ident | String)"`
	Color string      `parser:"(',' @(Ident | String))? ']'"`
	Op    *MetadataOp `parser:"@@"`
}

func (c *BalanceCond) toProto() (*commonpb.QueryFilter, error) {
	base, precision, err := splitAsset(unquote(c.Asset))
	if err != nil {
		return nil, err
	}
	mk := func(lo, hi *Value, loEx, hiEx bool) (*commonpb.QueryFilter, error) {
		b := &commonpb.BigIntCondition{MinExclusive: loEx, MaxExclusive: hiEx}
		for i, v := range []*Value{lo, hi} {
			if v == nil {
				continue
			}
			if v.Param != "" {
				if i == 0 {
					b.ParamMin = v.Param
				} else {
					b.ParamMax = v.Param
				}

				continue
			}
			if v.Num == "" && v.Str == "" {
				return nil, errors.New("balance requires a signed integer")
			}
			n, err := commonpb.ParseBalanceBound(v.resolve())
			if err != nil {
				return nil, err
			}
			value := n.String()
			if i == 0 {
				b.Min = &value
			} else {
				b.Max = &value
			}
		}
		cond := &commonpb.AccountBalanceCondition{AssetBase: base, Precision: uint32(precision), Color: unquote(c.Color), Cond: b}
		if err := commonpb.ValidateAccountBalanceCondition(cond); err != nil {
			return nil, err
		}

		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountBalance{AccountBalance: cond}}, nil
	}
	switch o := c.Op; {
	case o.Eq != nil:
		return mk(o.Eq, o.Eq, false, false)
	case o.Ne != nil:
		lo, err := mk(nil, o.Ne, false, true)
		if err != nil {
			return nil, err
		}
		hi, err := mk(o.Ne, nil, true, false)
		if err != nil {
			return nil, err
		}

		return wrapOrFilter([]*commonpb.QueryFilter{lo, hi}), nil
	case o.Gt != nil:
		return mk(o.Gt, nil, true, false)
	case o.Gte != nil:
		return mk(o.Gte, nil, false, false)
	case o.Lt != nil:
		return mk(nil, o.Lt, false, true)
	case o.Lte != nil:
		return mk(nil, o.Lte, false, false)
	case o.Between != nil:
		return mk(o.Between.Low, o.Between.High, false, false)
	default:
		return nil, errors.New("unsupported balance operator")
	}
}

func formatBalance(c *commonpb.AccountBalanceCondition) (string, int) {
	asset := c.GetAssetBase()
	if c.GetPrecision() != 0 {
		asset = fmt.Sprintf("%s/%d", asset, c.GetPrecision())
	}
	field := "balance[" + asset
	if c.GetColor() != "" {
		field += "," + fmt.Sprintf("%q", c.GetColor())
	}
	field += "]"
	b := c.GetCond()
	if b == nil {
		return "", precLeaf
	}
	if b.Min != nil && b.Max != nil && b.GetMin() == b.GetMax() && !b.GetMinExclusive() && !b.GetMaxExclusive() {
		return field + " == " + b.GetMin(), precLeaf
	}
	var parts []string
	if b.Min != nil || b.GetParamMin() != "" {
		v := b.GetMin()
		if b.GetParamMin() != "" {
			v = "$" + b.GetParamMin()
		}
		op := ">="
		if b.GetMinExclusive() {
			op = ">"
		}
		parts = append(parts, field+" "+op+" "+v)
	}
	if b.Max != nil || b.GetParamMax() != "" {
		v := b.GetMax()
		if b.GetParamMax() != "" {
			v = "$" + b.GetParamMax()
		}
		op := "<="
		if b.GetMaxExclusive() {
			op = "<"
		}
		parts = append(parts, field+" "+op+" "+v)
	}
	if len(parts) == 2 {
		return strings.Join(parts, " and "), precAnd
	}

	return strings.Join(parts, ""), precLeaf
}
