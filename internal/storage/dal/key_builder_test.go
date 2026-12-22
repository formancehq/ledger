package dal

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestKeyBuilder_PutUint64(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutUint64(42).Build()

	require.Len(t, key, 8)
	require.Equal(t, uint64(42), binary.BigEndian.Uint64(key))
}

func TestKeyBuilder_PutUint32(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutUint32(100).Build()

	require.Len(t, key, 4)
	require.Equal(t, uint32(100), binary.BigEndian.Uint32(key))
}

func TestKeyBuilder_PutString(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutString("hello").Build()

	require.Equal(t, []byte("hello"), key)
}

func TestKeyBuilder_PutByte(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutByte(0xFF).Build()

	require.Equal(t, []byte{0xFF}, key)
}

func TestKeyBuilder_InitialBucketPrefixesHistoryKey(t *testing.T) {
	t.Parallel()

	key := NewKeyBuilder().PutDefaultBucketZonePrefix(BucketZoneHistory, SubHistoryLog).PutUint64(42).Build()
	require.Equal(t, []byte{0x09, 0, 0, 0, 0, 0, 0, 0, 0, 0x04, 0x01, 0, 0, 0, 0, 0, 0, 0, 42}, key)
}

func TestKeyBuilder_BucketKeyRangesAreDisjoint(t *testing.T) {
	t.Parallel()

	const firstID, secondID = 255, 256
	firstPrefix := NewKeyBuilder().PutBucketPrefix(firstID).Build()
	firstUpperBound := PrefixUpperBound(firstPrefix)
	secondPrefix := NewKeyBuilder().PutBucketPrefix(secondID).Build()
	firstKey := NewKeyBuilder().PutBucketZonePrefix(firstID, BucketZoneHistory, SubHistoryLog).PutUint64(42).Build()
	secondKey := NewKeyBuilder().PutBucketZonePrefix(secondID, BucketZoneHistory, SubHistoryLog).PutUint64(42).Build()

	require.Equal(t, []byte{0x09, 0, 0, 0, 0, 0, 0, 0, 255}, firstPrefix)
	require.True(t, bytes.HasPrefix(firstKey, firstPrefix))
	require.True(t, bytes.HasPrefix(secondKey, secondPrefix))
	require.Negative(t, bytes.Compare(firstKey, firstUpperBound))
	require.Negative(t, bytes.Compare(firstUpperBound, secondKey))
}

func TestKeyBuilder_PutBytes(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutBytes([]byte{1, 2, 3}).Build()

	require.Equal(t, []byte{1, 2, 3}, key)
}

func TestKeyBuilder_PutLedgerPrefix(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutString("ledger-5").PutByte(0x00).Build()

	require.Equal(t, append([]byte("ledger-5"), 0x00), key)
}

func TestKeyBuilder_Chaining(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	key := kb.PutUint32(1).PutByte(0x00).PutString("test").Build()

	require.Len(t, key, 4+1+4)
	require.Equal(t, uint32(1), binary.BigEndian.Uint32(key[:4]))
	require.Equal(t, byte(0x00), key[4])
	require.Equal(t, "test", string(key[5:]))
}

func TestKeyBuilder_Snapshot(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	kb.PutUint32(1).PutByte(0x00)
	snapshot := kb.Snapshot()

	// Continue building
	key := kb.PutString("more").Build()

	// Snapshot should be the state before "more" was added
	require.Len(t, snapshot, 5)
	require.Len(t, key, 9)
}

func TestKeyBuilder_Reset(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()
	kb.PutUint32(1).PutString("first")
	kb.Reset()

	key := kb.PutString("second").Build()
	require.Equal(t, []byte("second"), key)
}

func TestKeyBuilder_BuildResetsForReuse(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()

	key1 := kb.PutUint32(1).Build()
	key2 := kb.PutUint32(2).Build()

	require.Equal(t, uint32(1), binary.BigEndian.Uint32(key1))
	require.Equal(t, uint32(2), binary.BigEndian.Uint32(key2))
	// Keys should be independent (Build clones)
	require.Len(t, key1, 4)
	require.Len(t, key2, 4)
}

func TestKeyBuilder_KeyOrdering(t *testing.T) {
	t.Parallel()

	kb := NewKeyBuilder()

	// Keys with same prefix but different suffixes should sort correctly
	key1 := kb.PutUint32(1).PutUint64(10).Build()
	key2 := kb.PutUint32(1).PutUint64(20).Build()
	key3 := kb.PutUint32(2).PutUint64(1).Build()

	require.Negative(t, bytes.Compare(key1, key2), "key1 should sort before key2")
	require.Negative(t, bytes.Compare(key2, key3), "key2 should sort before key3")
}

func TestDefaultBucketRangeKeepsOtherScopes(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	bucketKey := DefaultBucketKey(BucketZoneSettings, SubBucketSigningConfig)
	otherBucket := NewKeyBuilder().PutBucketZonePrefix(1, BucketZoneSettings, SubBucketSigningConfig).Build()
	preserved := [][]byte{
		otherBucket,
		{ZoneClusterRetained, SubGlobClusterConfig},
		{ZoneClusterPersistent, SubGlobLastAppliedIndex},
		{ZoneClusterTransient, SubTransientBackupJob},
	}

	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes(bucketKey, []byte("default")))
	for _, key := range preserved {
		require.NoError(t, batch.SetBytes(key, []byte("preserved")))
	}
	require.NoError(t, batch.Commit())

	prefix := AppendBucketPrefix(nil, InitialBucketID)
	batch = s.OpenWriteSession()
	require.NoError(t, batch.DeleteRangeNoSync(prefix, PrefixUpperBound(prefix)))
	require.NoError(t, batch.Commit())

	value, err := GetValue(s, bucketKey)
	require.NoError(t, err)
	require.Nil(t, value)
	for _, key := range preserved {
		value, err := GetValue(s, key)
		require.NoError(t, err)
		require.Equal(t, []byte("preserved"), value, "key %x", key)
	}
}
