package keystore

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func TestVersionedRowRoundTripAndTruncation(t *testing.T) {
	t.Parallel()
	key := PublicKey{Algorithm: signaturepb.Algorithm(1), Bytes: bytes.Repeat([]byte{0xa5}, 2048)}
	row, err := EncodeVersionedRow(key, "parent")
	require.NoError(t, err)
	decoded, parent, err := DecodeVersionedRow(row)
	require.NoError(t, err)
	require.Equal(t, key, decoded)
	require.Equal(t, "parent", parent)

	for length := range len(row) {
		_, _, err := DecodeVersionedRow(row[:length])
		require.ErrorIs(t, err, ErrInvalidVersionedRow)
	}
	_, _, err = DecodeVersionedRow(append(bytes.Clone(row), 0))
	require.ErrorIs(t, err, ErrInvalidVersionedRow)
	_, err = EncodeVersionedRow(PublicKey{Algorithm: signaturepb.Algorithm_ALGORITHM_ED25519, Bytes: make([]byte, 32)}, "")
	require.ErrorIs(t, err, ErrInvalidVersionedRow)
	_, err = EncodeVersionedRow(PublicKey{Algorithm: signaturepb.Algorithm(-1), Bytes: make([]byte, 32)}, "")
	require.ErrorIs(t, err, ErrInvalidVersionedRow)
}
