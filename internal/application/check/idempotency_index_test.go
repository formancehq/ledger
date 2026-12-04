package check

import (
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFrozenOutcomeIndexMatchesExactFreezeAndScansInOrder(t *testing.T) {
	t.Parallel()

	index, err := openFrozenOutcomeIndex()
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Close()) }()
	const entries = 1200
	key := func(i int) [frozenKeyBytes]byte {
		var hash [16]byte
		binary.BigEndian.PutUint64(hash[:8], uint64(i)<<52) // #nosec G115 -- Fixture keys are nonnegative.

		return idempotencyScratchKey(hash[:], 500)
	}
	for i := range entries {
		require.NoError(t, index.appendKey(key(i)))
	}
	require.NoError(t, index.seal())
	expired := key(10)
	binary.BigEndian.PutUint64(expired[16:], 499)
	slot, err := index.find(expired)
	require.NoError(t, err)
	require.Negative(t, slot)

	for _, i := range []int{entries - 1, 0, 10, 0} {
		slot, err := index.find(key(i))
		require.NoError(t, err)
		require.EqualValues(t, i*frozenRecordBytes, slot)
		require.NoError(t, index.put(slot, []byte{byte(i % 255), 0x7f})) // #nosec G115 -- The remainder is nonnegative and below 255.
	}
	require.NoError(t, index.put(0, []byte("latest")))
	scan := index.scan()
	for i := range entries {
		got, err := scan.next(key(i))
		require.NoError(t, err)
		switch i {
		case 0:
			require.Equal(t, []byte("latest"), got)
		case 10, entries - 1:
			require.Equal(t, byte(i%255), got[0]) // #nosec G115 -- The remainder is nonnegative and below 255.
		default:
			require.Nil(t, got)
		}
	}
	require.NoError(t, scan.checkEOF())
}

func TestFrozenOutcomeIndexDoesNotTreatTruncatedValueAsMissing(t *testing.T) {
	t.Parallel()

	index, err := openFrozenOutcomeIndex()
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Close()) }()
	key := idempotencyScratchKey([]byte{0x42}, 33)
	require.NoError(t, index.appendKey(key))
	require.NoError(t, index.seal())
	require.NoError(t, index.put(0, []byte("frozen")))
	require.NoError(t, index.file.Truncate(index.tail-1))
	_, err = index.scan().next(key)
	require.ErrorIs(t, err, io.EOF)
}
