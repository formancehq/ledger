package check

import (
	"context"
	"math/big"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// decodeReplayMetaValue unmarshals the MetadataValue stored after the flag byte.
func decodeReplayMetaValue(t *testing.T, val []byte) *commonpb.MetadataValue {
	t.Helper()

	mv := &commonpb.MetadataValue{}
	require.NoError(t, mv.UnmarshalVT(val[1:]))

	return mv
}

func newTestReplayStore(t *testing.T) *replayStore {
	t.Helper()

	rs, err := newReplayStore()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rs.Close() })

	return rs
}

func strMetaMap(entries ...string) map[string]*commonpb.MetadataValue {
	if len(entries)%2 != 0 {
		panic("test metadata requires key-value pairs")
	}
	m := make(map[string]*commonpb.MetadataValue, len(entries)/2)
	for i := 0; i+1 < len(entries); i += 2 {
		m[entries[i]] = &commonpb.MetadataValue{Type: &commonpb.MetadataValue_StringValue{StringValue: entries[i+1]}}
	}

	return m
}

// readVolume reads the merged VolumePair for the given canonical key.
func readVolume(t *testing.T, rs *replayStore, canonicalKey []byte) *raftcmdpb.VolumePair {
	t.Helper()

	val, closer, err := rs.db.Get(replayKey(replayPrefixVolume, canonicalKey))
	require.NoError(t, err)
	defer func() { _ = closer.Close() }()

	var pair raftcmdpb.VolumePair
	require.NoError(t, pair.UnmarshalVT(val))

	return &pair
}

// readTransaction reads the merged TransactionState for the given canonical key.
func readTransaction(t *testing.T, rs *replayStore, canonicalKey []byte) *commonpb.TransactionState {
	t.Helper()

	val, closer, err := rs.db.Get(replayKey(replayPrefixTransaction, canonicalKey))
	require.NoError(t, err)
	defer func() { _ = closer.Close() }()

	// Values are prefixed with txOpFinalized tag from the merger's Finish output.
	require.NotEmpty(t, val)
	require.Equal(t, byte(txOpFinalized), val[0], "expected txOpFinalized prefix")

	var state commonpb.TransactionState
	require.NoError(t, state.UnmarshalVT(val[1:]))

	return &state
}

func TestReplayStoreVolumeSingleDelta(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00account\x00USD")

	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(100), big.NewInt(0)))

	pair := readVolume(t, rs, key)
	require.Equal(t, "100", pair.GetInput().ToBigInt().String())
	require.Equal(t, "0", pair.GetOutput().ToBigInt().String())
}

func TestReplayStoreVolumeAccumulation(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00account\x00USD")

	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(100), big.NewInt(0)))
	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(50), big.NewInt(30)))
	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(0), big.NewInt(70)))

	pair := readVolume(t, rs, key)
	require.Equal(t, "150", pair.GetInput().ToBigInt().String())
	require.Equal(t, "100", pair.GetOutput().ToBigInt().String())
}

func TestReplayStoreMaterializedVolumeStillAcceptsDeltasMovesAndDeletes(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := domain.NewVolumeKey("ledger", "old", "USD", "").Bytes()
	moved := domain.NewVolumeKey("ledger", "new", "USD", "").Bytes()
	readSteps := func(key []byte) int {
		t.Helper()
		iter, err := rs.db.NewIter(nil)
		require.NoError(t, err)
		defer func() { require.NoError(t, iter.Close()) }()
		rawKey := replayKey(replayPrefixVolume, key)
		found := iter.SeekGE(rawKey)
		require.NoError(t, iter.Error())
		require.True(t, found)
		require.Equal(t, rawKey, iter.Key())

		return iter.Stats().ForwardStepCount[pebble.InternalIterCall]
	}
	fold := func(key []byte) *raftcmdpb.VolumePair {
		t.Helper()
		for range replayVolumeReadsPerFold - 1 {
			_, err := rs.getPostCommitVolume(key)
			require.NoError(t, err)
		}
		// In the active memtable, resolving a merge walks back over older
		// entries. A materialized value stops at the initial seek. Check
		// before flushing, which could collapse the operands on its own.
		require.Positive(t, readSteps(key), "reads below the threshold still resolve merge operands")
		value, err := rs.getPostCommitVolume(key)
		require.NoError(t, err)
		require.Zero(t, readSteps(key), "the threshold read must shadow the older merge operands")

		return value
	}
	value, err := rs.getPostCommitVolume(key)
	require.NoError(t, err)
	require.Nil(t, value)

	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(100), big.NewInt(10)))
	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(5), big.NewInt(20)))
	value = fold(key)
	require.Equal(t, "105", value.GetInput().ToBigInt().String())
	require.Equal(t, "30", value.GetOutput().ToBigInt().String())

	require.NoError(t, rs.db.Flush())
	require.NoError(t, rs.AddVolumeDelta(key, big.NewInt(3), big.NewInt(7)))
	require.NoError(t, rs.AddVolumeDelta(moved, big.NewInt(11), big.NewInt(2)))
	require.NoError(t, rs.MoveVolume(key, moved))
	value = fold(moved)
	require.Equal(t, "119", value.GetInput().ToBigInt().String())
	require.Equal(t, "39", value.GetOutput().ToBigInt().String())

	value, err = rs.GetVolume(key)
	require.NoError(t, err)
	require.Nil(t, value, "a moved volume must not reappear")
	require.NoError(t, rs.DeleteVolume(moved))
	value, err = rs.getPostCommitVolume(moved)
	require.NoError(t, err)
	require.Nil(t, value, "reading an absent volume must not recreate it")

	require.NoError(t, rs.AddVolumeDelta(moved, big.NewInt(2), big.NewInt(0)))
	value = fold(moved)
	require.Equal(t, "2", value.GetInput().ToBigInt().String())
	require.NoError(t, rs.deleteLedgerData("ledger"))
	require.NoError(t, rs.AddVolumeDelta(moved, big.NewInt(3), big.NewInt(0)))
	value, err = rs.GetVolume(moved)
	require.NoError(t, err)
	require.Equal(t, "3", value.GetInput().ToBigInt().String(), "a new ledger volume must not inherit the deleted base")
}

func TestReplayStoreVolumeMultipleKeys(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	keyUSD := []byte("ledger\x00account\x00USD")
	keyEUR := []byte("ledger\x00account\x00EUR")

	require.NoError(t, rs.AddVolumeDelta(keyUSD, big.NewInt(100), big.NewInt(50)))
	require.NoError(t, rs.AddVolumeDelta(keyEUR, big.NewInt(200), big.NewInt(0)))

	pairUSD := readVolume(t, rs, keyUSD)
	require.Equal(t, "100", pairUSD.GetInput().ToBigInt().String())
	require.Equal(t, "50", pairUSD.GetOutput().ToBigInt().String())

	pairEUR := readVolume(t, rs, keyEUR)
	require.Equal(t, "200", pairEUR.GetInput().ToBigInt().String())
	require.Equal(t, "0", pairEUR.GetOutput().ToBigInt().String())
}

func TestReplayStoreMetadataSetAndRead(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00account\x00role")

	require.NoError(t, rs.SetMetadata(key, commonpb.NewStringValue("admin")))

	val, closer, err := rs.db.Get(replayKey(replayPrefixMetadata, key))
	require.NoError(t, err)
	defer func() { _ = closer.Close() }()

	require.Equal(t, byte(metaFlagSet), val[0])
	require.True(t, decodeReplayMetaValue(t, val).EqualVT(commonpb.NewStringValue("admin")))

	// Typed values keep their arm — a bool must not come back as its string
	// rendering.
	boolKey := []byte("ledger\x00account\x00flag")
	require.NoError(t, rs.SetMetadata(boolKey, commonpb.NewBoolValue(true)))

	boolVal, boolCloser, err := rs.db.Get(replayKey(replayPrefixMetadata, boolKey))
	require.NoError(t, err)
	defer func() { _ = boolCloser.Close() }()

	require.True(t, decodeReplayMetaValue(t, boolVal).EqualVT(commonpb.NewBoolValue(true)))
}

func TestReplayStoreMetadataOverwrite(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00account\x00role")

	require.NoError(t, rs.SetMetadata(key, commonpb.NewStringValue("user")))
	require.NoError(t, rs.SetMetadata(key, commonpb.NewStringValue("admin")))

	val, closer, err := rs.db.Get(replayKey(replayPrefixMetadata, key))
	require.NoError(t, err)
	defer func() { _ = closer.Close() }()

	require.True(t, decodeReplayMetaValue(t, val).EqualVT(commonpb.NewStringValue("admin")))
}

func TestReplayStoreMetadataDelete(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00account\x00role")

	require.NoError(t, rs.SetMetadata(key, commonpb.NewStringValue("admin")))
	require.NoError(t, rs.DeleteMetadata(key))

	val, closer, err := rs.db.Get(replayKey(replayPrefixMetadata, key))
	require.NoError(t, err)
	defer func() { _ = closer.Close() }()

	require.Equal(t, byte(metaFlagDeleted), val[0])
	require.Len(t, val, 1)
}

func TestReplayStoreTransactionCreate(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	meta := strMetaMap("env", "prod")

	require.NoError(t, rs.CreateTransaction(key, 42, nil, meta, nil, 0))

	state := readTransaction(t, rs, key)
	require.Equal(t, uint64(42), state.GetCreatedByLog())
	require.Len(t, state.GetMetadata(), 1)
	require.Equal(t, "prod", state.GetMetadata()["env"].GetStringValue())
}

func TestReplayStoreTransactionCreateWithTimestamp(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	ts := &commonpb.Timestamp{Data: 1_700_000_000_000_000}
	require.NoError(t, rs.CreateTransaction(key, 7, ts, nil, nil, 0))

	state := readTransaction(t, rs, key)
	require.Equal(t, uint64(7), state.GetCreatedByLog())
	require.NotNil(t, state.GetTimestamp())
	require.Equal(t, uint64(1_700_000_000_000_000), state.GetTimestamp().GetData())
}

func TestReplayStoreTransactionCreatePreservesNilVsZeroTimestamp(t *testing.T) {
	t.Parallel()

	// nil timestamp must NOT round-trip to &Timestamp{Data:0}, and a non-nil
	// &Timestamp{Data:0} (Unix epoch — admission does not reject it) must NOT
	// be flattened to nil. Both shapes round-trip distinctly.
	rs := newTestReplayStore(t)

	keyNil := []byte("ledger\x00tx:1")
	require.NoError(t, rs.CreateTransaction(keyNil, 1, nil, nil, nil, 0))
	require.Nil(t, readTransaction(t, rs, keyNil).GetTimestamp())

	keyZero := []byte("ledger\x00tx:2")
	require.NoError(t, rs.CreateTransaction(keyZero, 2, &commonpb.Timestamp{Data: 0}, nil, nil, 0))
	stateZero := readTransaction(t, rs, keyZero)
	require.NotNil(t, stateZero.GetTimestamp())
	require.Equal(t, uint64(0), stateZero.GetTimestamp().GetData())
}

func TestReplayStoreTransactionCreateWithoutMetadata(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	require.NoError(t, rs.CreateTransaction(key, 10, nil, nil, nil, 0))

	state := readTransaction(t, rs, key)
	require.Equal(t, uint64(10), state.GetCreatedByLog())
	require.Empty(t, state.GetMetadata())
}

func TestReplayStoreTransactionRevertedBy(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")
	revertedAt := &commonpb.Timestamp{Data: 1_800_000_000_000_000}

	require.NoError(t, rs.CreateTransaction(key, 5, nil, nil, nil, 0))
	require.NoError(t, rs.SetRevertedBy(key, 99, revertedAt))

	state := readTransaction(t, rs, key)
	require.Equal(t, uint64(5), state.GetCreatedByLog())
	require.Equal(t, uint64(99), state.GetRevertedByTransaction())
	require.Equal(t, revertedAt, state.GetRevertedAt())

	// The compensating transaction back-links to the original via reverts_transaction.
	revertKey := []byte("ledger\x00tx:99")
	require.NoError(t, rs.CreateTransaction(revertKey, 6, nil, nil, nil, 1))
	require.Equal(t, uint64(1), readTransaction(t, rs, revertKey).GetRevertsTransaction())
}

func TestReplayStoreTransactionSaveMeta(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	require.NoError(t, rs.CreateTransaction(key, 1, nil, nil, nil, 0))
	require.NoError(t, rs.SaveTxMetadata(key, strMetaMap("env", "staging")))

	state := readTransaction(t, rs, key)
	require.Len(t, state.GetMetadata(), 1)
	require.Equal(t, "staging", state.GetMetadata()["env"].GetStringValue())
}

func TestReplayStoreTransactionSaveMetaOverwrite(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	meta := strMetaMap("env", "dev")

	require.NoError(t, rs.CreateTransaction(key, 1, nil, meta, nil, 0))
	require.NoError(t, rs.SaveTxMetadata(key, strMetaMap("env", "prod")))

	state := readTransaction(t, rs, key)
	require.Len(t, state.GetMetadata(), 1)
	require.Equal(t, "prod", state.GetMetadata()["env"].GetStringValue())
}

func TestReplayStoreTransactionDeleteMeta(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	meta := strMetaMap("env", "prod", "region", "eu")

	require.NoError(t, rs.CreateTransaction(key, 1, nil, meta, nil, 0))
	require.NoError(t, rs.DeleteTxMetadata(key, "env"))

	state := readTransaction(t, rs, key)
	require.Len(t, state.GetMetadata(), 1)
	require.Equal(t, "eu", state.GetMetadata()["region"].GetStringValue())
}

func TestReplayStoreTransactionFullLifecycle(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	key := []byte("ledger\x00tx:1")

	// Create with initial metadata
	require.NoError(t, rs.CreateTransaction(key, 1, nil, strMetaMap("type", "payment"), nil, 0))

	// Add metadata
	require.NoError(t, rs.SaveTxMetadata(key, strMetaMap("status", "pending")))

	// Overwrite metadata
	require.NoError(t, rs.SaveTxMetadata(key, strMetaMap("status", "completed")))

	// Delete metadata
	require.NoError(t, rs.DeleteTxMetadata(key, "type"))

	// Revert
	revertedAt := &commonpb.Timestamp{Data: 1_800_000_000_000_000}
	require.NoError(t, rs.SetRevertedBy(key, 42, revertedAt))

	state := readTransaction(t, rs, key)
	require.Equal(t, uint64(1), state.GetCreatedByLog())
	require.Equal(t, uint64(42), state.GetRevertedByTransaction())
	require.Equal(t, revertedAt, state.GetRevertedAt())
	require.Len(t, state.GetMetadata(), 1)
	require.Equal(t, "completed", state.GetMetadata()["status"].GetStringValue())
}

func TestReplayStorePrefixIter(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	// Write data across all three prefixes.
	require.NoError(t, rs.AddVolumeDelta([]byte("k1"), big.NewInt(10), big.NewInt(0)))
	require.NoError(t, rs.AddVolumeDelta([]byte("k2"), big.NewInt(20), big.NewInt(0)))
	require.NoError(t, rs.SetMetadata([]byte("m1"), commonpb.NewStringValue("v1")))
	require.NoError(t, rs.CreateTransaction([]byte("t1"), 1, nil, nil, nil, 0))

	// Volume prefix should yield exactly 2 entries.
	iter, err := rs.newPrefixIter(replayPrefixVolume)
	require.NoError(t, err)

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}

	require.NoError(t, iter.Close())
	require.Equal(t, 2, count)

	// Metadata prefix should yield 1 entry.
	iter, err = rs.newPrefixIter(replayPrefixMetadata)
	require.NoError(t, err)

	count = 0
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}

	require.NoError(t, iter.Close())
	require.Equal(t, 1, count)

	// Transaction prefix should yield 1 entry.
	iter, err = rs.newPrefixIter(replayPrefixTransaction)
	require.NoError(t, err)

	count = 0
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}

	require.NoError(t, iter.Close())
	require.Equal(t, 1, count)
}

func TestReplayStoreMetadataNotFound(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	_, _, err := rs.db.Get(replayKey(replayPrefixMetadata, []byte("nonexistent")))
	require.ErrorIs(t, err, pebble.ErrNotFound)
}

// A metadata delete has no snapshot representation. When Pebble compacts the
// delete operand without the base (a partial merge, includesBase=false), the
// merger must defer the ops as a txOpBatch rather than collapse them into a
// finalized snapshot — collapsing silently drops the delete, and the later
// base-inclusive fold (UnmarshalVT overlay) cannot undo it. This pins the
// compaction-associativity bug: a finalized base + a later delete operand.
func TestTxMergerPartialMergePreservesDelete(t *testing.T) {
	t.Parallel()

	base := &commonpb.TransactionState{CreatedByLog: 5, Metadata: strMetaMap("k0", "v0")}
	baseData, err := base.MarshalVT()
	require.NoError(t, err)
	finalizedOp := append([]byte{txOpFinalized}, baseData...)
	deleteOp := append([]byte{txOpDeleteMeta}, []byte("k0")...)

	// Pebble compacts the delete operand alone, without the base.
	partialMerger, err := newTxMerger(deleteOp)
	require.NoError(t, err)
	partial, _, err := partialMerger.Finish(false)
	require.NoError(t, err)
	require.Equal(t, byte(txOpBatch), partial[0],
		"a partial merge must defer ops as a batch, not collapse a delete into a snapshot")

	// Read time: the base-inclusive fold combines the base with the deferred delete.
	readMerger, err := newTxMerger(finalizedOp)
	require.NoError(t, err)
	require.NoError(t, readMerger.MergeNewer(partial))
	result, _, err := readMerger.Finish(true)
	require.NoError(t, err)
	require.Equal(t, byte(txOpFinalized), result[0])

	var got commonpb.TransactionState
	require.NoError(t, got.UnmarshalVT(result[1:]))
	require.Empty(t, got.GetMetadata(), "the later delete of k0 must survive the partial merge")
}

// End-to-end counterpart: a finalized base carrying k0 followed by a later
// delete of k0 must read back with k0 gone across a flush + compaction cycle.
func TestReplayStoreDeleteSurvivesCompaction(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)
	txKey := []byte("ledger\x00tx1")

	base := &commonpb.TransactionState{CreatedByLog: 5, Metadata: strMetaMap("k0", "v0")}
	baseData, err := base.MarshalVT()
	require.NoError(t, err)
	require.NoError(t, rs.db.Merge(replayKey(replayPrefixTransaction, txKey),
		append([]byte{txOpFinalized}, baseData...), pebble.NoSync))
	require.NoError(t, rs.db.Flush())

	require.NoError(t, rs.DeleteTxMetadata(txKey, "k0"))
	require.NoError(t, rs.db.Flush())

	require.NoError(t, rs.db.Compact(context.Background(), []byte{replayPrefixTransaction}, []byte{replayPrefixTransaction + 1}, true))

	state := readTransaction(t, rs, txKey)
	require.Empty(t, state.GetMetadata(), "the delete of k0 must survive flush + compaction")
}
