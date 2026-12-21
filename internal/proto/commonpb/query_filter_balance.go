package commonpb

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/formancehq/invariants"
)

// ParseBalanceBound parses an exact signed decimal integer without narrowing it.
func ParseBalanceBound(value string) (*big.Int, error) {
	if value == "" {
		return nil, errors.New("balance bound is empty")
	}
	digits := value
	if digits[0] == '-' {
		digits = digits[1:]
	}
	if digits == "" {
		return nil, fmt.Errorf("invalid balance bound %q", value)
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return nil, fmt.Errorf("invalid balance bound %q", value)
		}
	}
	n, ok := new(big.Int).SetString(value, 10)
	if !ok {
		return nil, fmt.Errorf("invalid balance bound %q", value)
	}

	return n, nil
}

// ValidateAccountBalanceCondition validates both persisted and query-time bounds.
func ValidateAccountBalanceCondition(c *AccountBalanceCondition) error {
	if c == nil || c.GetCond() == nil {
		return errors.New("balance condition has no range")
	}
	if c.GetPrecision() > 255 {
		return errors.New("balance precision exceeds 255")
	}
	if strings.Contains(c.GetAssetBase(), "/") {
		return errors.New("balance asset base must not contain a precision suffix")
	}
	if err := invariants.ValidateAsset(balanceAsset(c)); err != nil {
		return err
	}
	if len(c.GetColor()) > 32 {
		return errors.New("balance color exceeds 32 bytes")
	}
	for _, r := range c.GetColor() {
		if r < 'A' || r > 'Z' {
			return errors.New("balance color must contain uppercase letters only")
		}
	}
	b := c.GetCond()
	if b.Min == nil && b.Max == nil && b.GetParamMin() == "" && b.GetParamMax() == "" {
		return errors.New("balance condition requires at least one bound")
	}
	if b.Min != nil && b.GetParamMin() != "" || b.Max != nil && b.GetParamMax() != "" {
		return errors.New("balance bound cannot have both a literal and a parameter")
	}
	for _, value := range []*string{b.Min, b.Max} { //nolint:protogetter // Optional scalar pointers preserve bound presence.
		if value != nil {
			if _, err := ParseBalanceBound(*value); err != nil {
				return err
			}
		}
	}
	for _, name := range []string{b.GetParamMin(), b.GetParamMax()} {
		if name != "" && !IsTextualFilterParamName(name) {
			return fmt.Errorf("invalid balance parameter %q", name)
		}
	}

	return nil
}

func balanceAsset(c *AccountBalanceCondition) string {
	if c.GetPrecision() == 0 {
		return c.GetAssetBase()
	}

	return fmt.Sprintf("%s/%d", c.GetAssetBase(), c.GetPrecision())
}
func balanceField(c *AccountBalanceCondition) string {
	if c.GetColor() != "" {
		return "balance[" + balanceAsset(c) + "," + c.GetColor() + "]"
	}

	return "balance[" + balanceAsset(c) + "]"
}

func marshalBalance(c *AccountBalanceCondition) (map[string]any, error) {
	if err := ValidateAccountBalanceCondition(c); err != nil {
		return nil, err
	}
	b := c.GetCond()
	field := balanceField(c)
	var parts []map[string]any
	add := func(op string, v *string, param string) {
		var value any
		switch {
		case param != "":
			value = map[string]string{opParam: param}
		case v != nil:
			value = *v
		default:
			return
		}
		parts = append(parts, map[string]any{op: map[string]any{field: value}})
	}
	if b.Min != nil && b.Max != nil && b.GetMin() == b.GetMax() && !b.GetMinExclusive() && !b.GetMaxExclusive() {
		add(opMatch, b.Min, "") //nolint:protogetter // Optional scalar pointers preserve bound presence.
	} else {
		op := opGte
		if b.GetMinExclusive() {
			op = opGt
		}
		add(op, b.Min, b.GetParamMin()) //nolint:protogetter // Optional scalar pointers preserve bound presence.
		op = opLte
		if b.GetMaxExclusive() {
			op = opLt
		}
		add(op, b.Max, b.GetParamMax()) //nolint:protogetter // Optional scalar pointers preserve bound presence.
	}
	if len(parts) == 0 {
		return nil, errors.New("unbounded balance condition cannot be formatted")
	}
	if len(parts) == 1 {
		return parts[0], nil
	}

	return map[string]any{opAnd: parts}, nil
}

func decodeBalance(op, field string, v jsonValue) (*QueryFilter, error) {
	ref := strings.TrimSuffix(strings.TrimPrefix(field, "balance["), "]")
	asset, color, _ := strings.Cut(ref, ",")
	if err := invariants.ValidateAsset(asset); err != nil {
		return nil, err
	}
	base, precision, err := parseAssetRef(asset)
	if err != nil {
		return nil, err
	}
	b := &BigIntCondition{}
	var value *string
	if !v.isParam() {
		raw := string(v.literal)
		if len(raw) > 0 && raw[0] == '"' {
			if err := json.Unmarshal(v.literal, &raw); err != nil {
				return nil, err
			}
		}
		n, err := ParseBalanceBound(raw)
		if err != nil {
			return nil, err
		}
		s := n.String()
		value = &s
	}
	switch op {
	case opMatch:
		b.Min = value
		b.Max = value
		b.ParamMin = v.param
		b.ParamMax = v.param
	case opGt, opGte:
		b.Min = value
		b.ParamMin = v.param
		b.MinExclusive = op == opGt
	case opLt, opLte:
		b.Max = value
		b.ParamMax = v.param
		b.MaxExclusive = op == opLt
	default:
		return nil, fmt.Errorf("unsupported balance operator %q", op)
	}
	c := &AccountBalanceCondition{AssetBase: base, Precision: precision, Color: color, Cond: b}
	if err := ValidateAccountBalanceCondition(c); err != nil {
		return nil, err
	}

	return &QueryFilter{Filter: &QueryFilter_AccountBalance{AccountBalance: c}}, nil
}

// FoldBalanceRangeAnd merges complementary bounds for an identical balance cell.
func FoldBalanceRangeAnd(filters []*QueryFilter) (*QueryFilter, bool) {
	if len(filters) != 2 {
		return nil, false
	}
	a, b := filters[0].GetAccountBalance(), filters[1].GetAccountBalance()
	if a == nil || b == nil || a.GetAssetBase() != b.GetAssetBase() || a.GetPrecision() != b.GetPrecision() || a.GetColor() != b.GetColor() {
		return nil, false
	}
	lo, hi := a.GetCond(), b.GetCond()
	if lo == nil || hi == nil {
		return nil, false
	}
	lower := func(c *BigIntCondition) bool {
		return (c.Min != nil || c.GetParamMin() != "") && c.Max == nil && c.GetParamMax() == ""
	}
	upper := func(c *BigIntCondition) bool {
		return (c.Max != nil || c.GetParamMax() != "") && c.Min == nil && c.GetParamMin() == ""
	}
	if lower(hi) && upper(lo) {
		lo, hi = hi, lo
	}
	if !lower(lo) || !upper(hi) {
		return nil, false
	}
	merged := a.CloneVT()
	merged.Cond = &BigIntCondition{Min: lo.Min, Max: hi.Max, ParamMin: lo.GetParamMin(), ParamMax: hi.GetParamMax(), MinExclusive: lo.GetMinExclusive(), MaxExclusive: hi.GetMaxExclusive()}

	return &QueryFilter{Filter: &QueryFilter_AccountBalance{AccountBalance: merged}}, true
}
