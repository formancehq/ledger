package readstore

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestLogPropertyIndexReadySurvivesRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := New(dir, logging.NopZap(), DefaultConfig())
	require.NoError(t, err)
	before := s.NewSnapshot()
	ready, err := LogPropertyIndexReadyFrom(before)
	require.NoError(t, err)
	require.False(t, ready, "an RC read store must not serve partial global postings")
	require.NoError(t, before.Close())
	require.NoError(t, s.MarkLogPropertyIndexFresh())
	require.NoError(t, s.Close())
	reopened, err := New(dir, logging.NopZap(), DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	after := reopened.NewSnapshot()
	t.Cleanup(func() { _ = after.Close() })
	ready, err = LogPropertyIndexReadyFrom(after)
	require.NoError(t, err)
	require.True(t, ready)
}

func TestLogPropertyIndexCannotMarkPartialRCStoreReady(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	batch := s.NewBatch()
	require.NoError(t, s.WriteProgress(batch, 7))
	require.NoError(t, batch.Commit())
	require.ErrorContains(t, s.MarkLogPropertyIndexFresh(), "after native progress 7")
	snap := s.NewSnapshot()
	t.Cleanup(func() { _ = snap.Close() })
	ready, err := LogPropertyIndexReadyFrom(snap)
	require.NoError(t, err)
	require.False(t, ready)
}

func TestLogPropertyKeysUseSequenceIdentity(t *testing.T) {
	t.Parallel()

	kb := dal.NewKeyBuilder()
	ledgerA := binary.BigEndian.AppendUint64(LogPropertyLedgerPrefix(kb, "a"), 101)
	ledgerB := binary.BigEndian.AppendUint64(LogPropertyLedgerPrefix(kb, "b"), 102)
	idA := binary.BigEndian.AppendUint64(LogPropertyIDPrefix(kb, 1), 101)
	idB := binary.BigEndian.AppendUint64(LogPropertyIDPrefix(kb, 1), 102)
	require.NotEqual(t, ledgerA, ledgerB)
	require.Negative(t, bytesCompare(idA, idB), "equal local IDs retain global sequence order")
	require.Equal(t, uint64(101), binary.BigEndian.Uint64(idA[len(idA)-8:]))
	require.Equal(t, len(LogPropertyLedgerPrefix(kb, "a")), readStoreSplit(ledgerA))
	require.Equal(t, len(LogPropertyIDPrefix(kb, 1)), readStoreSplit(idA))
}

func TestWriteLogProperties(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	batch := s.NewBatch()
	wb := NewWriteBatch()
	wb.Init(batch)
	kb := dal.NewKeyBuilder()
	require.NoError(t, wb.WriteLogProperties(kb, "a", 1, 10, 101, true))
	require.NoError(t, wb.WriteLogProperties(kb, "b", 1, 20, 102, true))
	require.NoError(t, wb.Flush())

	for _, key := range [][]byte{
		binary.BigEndian.AppendUint64(LogPropertyLedgerPrefix(kb, "a"), 101),
		binary.BigEndian.AppendUint64(LogPropertyLedgerPrefix(kb, "b"), 102),
		binary.BigEndian.AppendUint64(LogPropertyIDPrefix(kb, 1), 101),
		binary.BigEndian.AppendUint64(LogPropertyIDPrefix(kb, 1), 102),
		binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(LogPropertyDatePrefix(kb), 10), 101),
		binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(LogPropertyDatePrefix(kb), 20), 102),
	} {
		_, closer, err := s.DB().Get(key)
		require.NoError(t, err)
		require.NoError(t, closer.Close())
	}
}
