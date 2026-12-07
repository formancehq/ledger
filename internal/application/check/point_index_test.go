package check

import (
	"context"
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPointIndexFindsExactKeysAcrossGrowthAndReplacement(t *testing.T) {
	t.Parallel()

	index, err := openPointIndex(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Close()) }()
	keyFor := func(i int) []byte {
		return binary.BigEndian.AppendUint32([]byte("same-prefix-"), uint32(i)) // #nosec G115 -- The fixtures use at most 5,001 nonnegative keys.
	}
	const entries = 5000
	for i := range entries {
		require.NoError(t, index.put(keyFor(i), keyFor(entries-i)))
	}
	require.Greater(t, index.slots, int64(pointMinSlots))
	require.EqualValues(t, entries, index.count)
	for i := range entries {
		got, found, err := index.get(keyFor(i))
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, keyFor(entries-i), got)
	}
	end := index.end
	require.NoError(t, index.put(keyFor(8), keyFor(entries+1)))
	require.Equal(t, end, index.end, "same-size updates do not need another record")
	require.NoError(t, index.put(keyFor(8), []byte{}))
	value, found, err := index.get(keyFor(8))
	require.NoError(t, err)
	require.True(t, found)
	require.Empty(t, value)
	_, found, err = index.get(keyFor(entries))
	require.NoError(t, err)
	require.False(t, found)
	require.EqualValues(t, entries, index.count)
}

func TestPointIndexComparesFullKeysOnHashCollision(t *testing.T) {
	t.Parallel()

	index, err := openPointIndex(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Close()) }()
	const hash = 13
	for _, k := range []string{"left", "west"} {
		require.NoError(t, index.putHashed([]byte(k), []byte(k), hash))
	}
	require.NoError(t, index.grow())
	for _, k := range []string{"left", "west"} {
		loc, err := index.find([]byte(k), hash)
		require.NoError(t, err)
		require.True(t, loc.found)
		got := make([]byte, loc.size)
		_, err = index.records.ReadAt(got, loc.valueAt)
		require.NoError(t, err)
		require.Equal(t, k, string(got))
	}
	loc, err := index.find([]byte("east"), hash)
	require.NoError(t, err)
	require.False(t, loc.found)
}

func TestPointIndexReportsTruncatedData(t *testing.T) {
	t.Parallel()

	index, err := openPointIndex(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Close()) }()
	require.NoError(t, index.put([]byte("key"), []byte("value")))
	require.NoError(t, index.records.Truncate(index.end-1))
	_, found, err := index.get([]byte("key"))
	require.ErrorIs(t, err, io.EOF)
	require.False(t, found)
}

func TestPointIndexKeepsOldDirectoryWhenGrowthIsCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	index, err := openPointIndex(ctx, t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, index.Close()) }()
	require.NoError(t, index.put([]byte("key"), []byte("value")))
	old := index.table.Name()
	cancel()
	require.ErrorIs(t, index.grow(), context.Canceled)
	require.Equal(t, old, index.table.Name())
	value, found, err := index.get([]byte("key"))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "value", string(value))
}
