package node

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

// BenchmarkForceRemoveConflictPass measures one orchestrate pass of the
// force-removal scan with the production budget. Each source holds more than
// one pass can check, so every iteration spends the whole budget:
//
//   - wal: four 4 MiB reads of 1 KiB entries;
//   - in-flight: four slices of 16Ki small entries of the Ready being
//     persisted.
func BenchmarkForceRemoveConflictPass(b *testing.B) {
	const entryBytes = 1 << 10

	b.Run("wal", func(b *testing.B) {
		w, err := wal.New(b.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("bench"))
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, w.Close()) })
		count := uint64(forceRemoveScanBatchesPerPass*forceRemoveScanBatchBytes/entryBytes + 1024)
		entries := make([]*raftpb.Entry, 0, count)
		for index := uint64(1); index <= count; index++ {
			entry := normalEntry(index)
			entry.Data = make([]byte, entryBytes)
			entries = append(entries, entry)
		}
		require.NoError(b, w.Append(nil, entries))
		n := &Node{wal: w}

		b.ResetTimer()
		for b.Loop() {
			require.ErrorIs(b, n.forceRemoveConflict(3, 1, &forceRemoveScan{}), errForceRemoveScanIncomplete)
		}
	})

	b.Run("in-flight", func(b *testing.B) {
		w, err := wal.New(b.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("bench"))
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, w.Close()) })
		count := uint64(forceRemoveScanBatchesPerPass*forceRemoveScanBatchEntries + 1024)
		entries := make([]*raftpb.Entry, 0, count)
		for index := uint64(1); index <= count; index++ {
			entries = append(entries, normalEntry(index))
		}
		n := &Node{wal: w, readyEntriesInFlight: entries}

		b.ResetTimer()
		for b.Loop() {
			require.ErrorIs(b, n.forceRemoveConflict(3, 1, &forceRemoveScan{}), errForceRemoveScanIncomplete)
		}
	})
}
