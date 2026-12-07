package readstore

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestGlobalLogPropertyKeysUseSequenceIdentity(t *testing.T) {
	t.Parallel()

	kb := dal.NewKeyBuilder()
	ledgerA := binary.BigEndian.AppendUint64(GlobalLogLedgerPrefix(kb, "a"), 101)
	ledgerB := binary.BigEndian.AppendUint64(GlobalLogLedgerPrefix(kb, "b"), 102)
	idA := binary.BigEndian.AppendUint64(GlobalLogIDPrefix(kb, 1), 101)
	idB := binary.BigEndian.AppendUint64(GlobalLogIDPrefix(kb, 1), 102)
	require.NotEqual(t, ledgerA, ledgerB)
	require.Negative(t, bytesCompare(idA, idB), "equal local IDs retain global sequence order")
	require.Equal(t, uint64(101), binary.BigEndian.Uint64(idA[len(idA)-8:]))
	require.Equal(t, len(GlobalLogLedgerPrefix(kb, "a")), readStoreSplit(ledgerA))
	require.Equal(t, len(GlobalLogIDPrefix(kb, 1)), readStoreSplit(idA))
}

func TestWriteGlobalLogProperties(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	batch := s.NewBatch()
	wb := NewWriteBatch()
	wb.Init(batch)
	kb := dal.NewKeyBuilder()
	require.NoError(t, wb.WriteGlobalLogProperties(kb, "a", 1, 10, 101, true))
	require.NoError(t, wb.WriteGlobalLogProperties(kb, "b", 1, 20, 102, true))
	require.NoError(t, wb.Flush())

	for _, key := range [][]byte{
		binary.BigEndian.AppendUint64(GlobalLogLedgerPrefix(kb, "a"), 101),
		binary.BigEndian.AppendUint64(GlobalLogLedgerPrefix(kb, "b"), 102),
		binary.BigEndian.AppendUint64(GlobalLogIDPrefix(kb, 1), 101),
		binary.BigEndian.AppendUint64(GlobalLogIDPrefix(kb, 1), 102),
		binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(GlobalLogDatePrefix(kb), 10), 101),
		binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(GlobalLogDatePrefix(kb), 20), 102),
	} {
		_, closer, err := s.DB().Get(key)
		require.NoError(t, err)
		require.NoError(t, closer.Close())
	}
}
