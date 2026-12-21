package readstore

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBalanceEncodingNumericOrder(t *testing.T) {
	t.Parallel()
	huge := new(big.Int).Lsh(big.NewInt(1), 512)
	values := []*big.Int{new(big.Int).Neg(huge), big.NewInt(-256), big.NewInt(-255), big.NewInt(-1), big.NewInt(0), big.NewInt(1), big.NewInt(255), big.NewInt(256), huge}
	var previous []byte
	for _, v := range values {
		encoded := EncodeBalance(nil, v)
		actual, err := DecodeBalance(encoded)
		require.NoError(t, err)
		require.Zero(t, v.Cmp(actual))
		if previous != nil {
			require.Negative(t, bytes.Compare(previous, encoded))
		}
		previous = encoded
	}
	for _, bad := range [][]byte{nil, []byte("S00000000000000000\x00"), []byte("S1000000000000000100\x00")} {
		_, err := DecodeBalance(bad)
		require.Error(t, err)
	}
}

func BenchmarkBalanceEncoding(b *testing.B) {
	value := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	b.ReportAllocs()
	for b.Loop() {
		EncodeBalance(nil, value)
	}
}
