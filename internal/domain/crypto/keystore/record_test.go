package keystore

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func TestSigningKeyRowRoundTripAndTruncation(t *testing.T) {
	t.Parallel()
	key := PublicKey{Algorithm: signaturepb.Algorithm(1), Bytes: bytes.Repeat([]byte{0xa5}, 2048)}
	row, err := EncodeSigningKeyRow(key, "parent")
	require.NoError(t, err)
	decoded, parent, err := DecodeSigningKeyRow(row)
	require.NoError(t, err)
	require.Equal(t, key, decoded)
	require.Equal(t, "parent", parent)

	for length := range row {
		_, _, err := DecodeSigningKeyRow(row[:length])
		require.ErrorIs(t, err, ErrInvalidSigningKeyRow)
	}
	_, _, err = DecodeSigningKeyRow(append(bytes.Clone(row), 0))
	require.ErrorIs(t, err, ErrInvalidSigningKeyRow)
	ed25519 := PublicKey{Algorithm: signaturepb.Algorithm_ALGORITHM_ED25519, Bytes: make([]byte, 32)}
	encodedEd25519, err := EncodeSigningKeyRow(ed25519, "")
	require.NoError(t, err)
	decodedEd25519, parent, err := DecodeSigningKeyRow(encodedEd25519)
	require.NoError(t, err)
	require.Equal(t, ed25519, decodedEd25519)
	require.Empty(t, parent)
	_, err = EncodeSigningKeyRow(PublicKey{Algorithm: signaturepb.Algorithm(-1), Bytes: make([]byte, 32)}, "")
	require.ErrorIs(t, err, ErrInvalidSigningKeyRow)
}
