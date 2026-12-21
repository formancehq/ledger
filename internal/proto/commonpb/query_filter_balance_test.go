package commonpb

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBalanceBoundsValidation(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"", "1.0", " 1", "+1", "1e3", "--1"} {
		t.Run(value, func(t *testing.T) { t.Parallel(); _, err := ParseBalanceBound(value); require.Error(t, err) })
	}
	for _, value := range []string{"0", "-1", "1234567890123456789012345678901234567890"} {
		_, err := ParseBalanceBound(value)
		require.NoError(t, err)
	}
	value := "0"
	for _, c := range []*AccountBalanceCondition{
		nil, {AssetBase: "USD", Cond: nil}, {AssetBase: "USD", Precision: 256, Cond: &BigIntCondition{Min: &value}},
		{AssetBase: "USD", Color: "blue", Cond: &BigIntCondition{Min: &value}},
		{AssetBase: "USD", Color: "A\x00B", Cond: &BigIntCondition{Min: &value}},
		{AssetBase: "USD", Cond: &BigIntCondition{Min: &value, ParamMin: "x"}},
		{AssetBase: "USD/2", Cond: &BigIntCondition{Min: &value}},
		{AssetBase: "USD", Cond: &BigIntCondition{}},
	} {
		require.Error(t, ValidateAccountBalanceCondition(c))
	}
}
