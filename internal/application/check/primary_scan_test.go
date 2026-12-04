package check

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestPrimaryScanRefreshReleasesOldTablesAndKeepsSnapshot(t *testing.T) {
	t.Parallel()
	db, err := pebble.Open(t.TempDir(), &pebble.Options{DisableAutomaticCompactions: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for i := range 6 {
		key := fmt.Appendf(nil, "key-%d", i)
		require.NoError(t, db.Set(key, []byte("at snapshot"), pebble.NoSync))
	}
	require.NoError(t, db.Flush())
	snapshot := db.NewSnapshot()
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	lower, upper := []byte("key-0"), []byte("key-6")
	scan, err := openPrimaryScanWithLimit(snapshot, lower, upper, 2)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, scan.Close()) })
	require.True(t, scan.First())
	require.True(t, scan.Next())
	require.Equal(t, "key-1", string(scan.Key()))

	// Force a new table version while the first page still references the
	// previous one. Only the cursor's reference keeps that file alive.
	for i := range 6 {
		key := fmt.Appendf(nil, "key-%d", i)
		require.NoError(t, db.Set(key, []byte("after snapshot"), pebble.NoSync))
	}
	require.NoError(t, db.Flush())
	require.NoError(t, db.Compact(t.Context(), lower, upper, false))
	require.Positive(t, db.Metrics().Table.ZombieCount, "the current scan page must pin an obsolete file")

	for i := 2; i < 6; i++ {
		require.True(t, scan.Next())
		require.Equal(t, fmt.Sprintf("key-%d", i), string(scan.Key()))
		value, err := scan.ValueAndErr()
		require.NoError(t, err)
		require.Equal(t, "at snapshot", string(value))
		require.Zero(t, db.Metrics().Table.ZombieCount, "reopening the page must release the old file")
	}
	require.False(t, scan.Next())
	require.NoError(t, scan.Error())
}

func TestPrimaryScanRefreshErrorIsNotExhaustion(t *testing.T) {
	t.Parallel()
	db, err := pebble.Open(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.Set([]byte("first"), nil, pebble.NoSync))
	require.NoError(t, db.Set([]byte("second"), nil, pebble.NoSync))
	snapshot := db.NewSnapshot()
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	reader := &auditItemsTestReader{PebbleReader: snapshot}
	scan, err := openPrimaryScanWithLimit(reader, nil, nil, 1)
	require.NoError(t, err)
	require.True(t, scan.First())
	reader.iterErr = errors.New("read state unavailable")
	require.False(t, scan.Next())
	require.ErrorIs(t, scan.Error(), reader.iterErr)
	require.ErrorIs(t, scan.Close(), reader.iterErr)
}

func TestPrimaryScanSuspendReleasesReadStateBeforeNestedWork(t *testing.T) {
	t.Parallel()
	db, err := pebble.Open(t.TempDir(), &pebble.Options{DisableAutomaticCompactions: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	first, second := []byte("first"), []byte("second")
	require.NoError(t, db.Set(first, nil, pebble.NoSync))
	require.NoError(t, db.Set(second, []byte("at snapshot"), pebble.NoSync))
	require.NoError(t, db.Flush())
	snapshot := db.NewSnapshot()
	t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
	scan, err := openPrimaryScan(snapshot, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, scan.Close()) })
	require.True(t, scan.First())
	require.Equal(t, first, scan.Key())

	require.NoError(t, db.Set(second, []byte("after snapshot"), pebble.NoSync))
	require.NoError(t, db.Flush())
	require.NoError(t, db.Compact(t.Context(), first, []byte("third"), false))
	require.Positive(t, db.Metrics().Table.ZombieCount)
	require.NoError(t, scan.suspend())
	require.Zero(t, db.Metrics().Table.ZombieCount, "the outer scan must release its table before the nested scan")

	require.True(t, scan.Next())
	require.Equal(t, second, scan.Key())
	value, err := scan.ValueAndErr()
	require.NoError(t, err)
	require.Equal(t, "at snapshot", string(value))

	require.NoError(t, db.Set(second, []byte("second update"), pebble.NoSync))
	require.NoError(t, db.Flush())
	require.NoError(t, db.Compact(t.Context(), first, []byte("third"), false))
	require.Positive(t, db.Metrics().Table.ZombieCount)
	require.False(t, scan.Next())
	require.NoError(t, scan.Error())
	require.Zero(t, db.Metrics().Table.ZombieCount, "exhaustion must release the read state")

	require.True(t, scan.SeekGE(first), "an out-of-order probe must be able to revisit exhausted rows")
	require.Equal(t, first, scan.Key())
	require.NoError(t, scan.suspend())
	require.NoError(t, scan.Close())
	require.False(t, scan.Next(), "a closed scan must not reopen a suspended page")
}
