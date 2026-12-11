package state

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestZeroBalanceRetainsCumulativeVolumeAndAccountDates(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger = "volume-retention"
	apply := func(index uint64, source, destination string, amount int64) {
		t.Helper()
		orders := []*raftcmdpb.Order{createTransactionOrder(ledger, true, newPosting(source, destination, "USD", amount))}
		if index == 1 {
			orders = []*raftcmdpb.Order{createTransactionOrder(ledger, true, newPosting(source, destination, "USD", amount/2)), createTransactionOrder(ledger, true, newPosting(source, destination, "USD", amount/2))}
			orders = append([]*raftcmdpb.Order{createLedgerOrder(ledger)}, orders...)
		}
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
		audit, err := query.ReadAuditEntry(t.Context(), store, index)
		require.NoError(t, err)
		switch index {
		case 1:
			require.Equal(t, []*auditpb.NewVolumeCount{{Ledger: ledger, Count: 2}}, audit.GetSuccess().GetNewVolumeCounts())
		case 4:
			require.Equal(t, []*auditpb.NewVolumeCount{{Ledger: ledger, Count: 1}}, audit.GetSuccess().GetNewVolumeCounts())
		default:
			require.Empty(t, audit.GetSuccess().GetNewVolumeCounts(), "drain and refund must not recount retained cells")
		}
	}
	checkCheckpoint := func(name string, through, expected uint64) {
		t.Helper()
		root := filepath.Join(t.TempDir(), name)
		path := filepath.Join(root, "live")
		require.NoError(t, store.Checkpoint(path))
		restored, err := dal.NewStore(root, logging.FromContext(logging.TestingContext()), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
		require.NoError(t, err)
		defer func() { require.NoError(t, restored.Close()) }()
		var rebuilt uint64
		for sequence := uint64(1); sequence <= through; sequence++ {
			entry, err := query.ReadAuditEntry(t.Context(), restored, sequence)
			require.NoError(t, err)
			for _, count := range entry.GetSuccess().GetNewVolumeCounts() {
				if count.GetLedger() == ledger {
					rebuilt += count.GetCount()
				}
			}
		}
		require.Equal(t, expected, rebuilt, "restored audit source must rebuild the retained-cell count")
		var actual uint64
		for _, account := range []string{"world", "alice", "bob"} {
			key := domain.NewVolumeKey(ledger, account, "USD", "")
			value, err := attrs.Volume.Get(restored, key.Bytes())
			require.NoError(t, err)
			if value != nil {
				actual++
			}
			if account == "alice" {
				want := uint64(10)
				if through == 4 {
					want = 15
				}
				require.Equal(t, want, value.GetInput().ToBigInt().Uint64())
			}
			if account == "bob" && through == 4 {
				require.Equal(t, uint64(5), value.GetInput().ToBigInt().Uint64())
			}
		}
		require.Equal(t, rebuilt, actual, "restored audit count must match persisted volume cells")
	}
	apply(1, "world", "alice", 10)
	checkCheckpoint("first", 1, 2)
	key := domain.NewVolumeKey(ledger, "alice", "USD", "")
	first, err := attrs.AccountIncarnation.Get(store, key.AccountKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, first)
	apply(2, "alice", "world", 10)
	zero, err := attrs.Volume.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, zero)
	require.Equal(t, uint64(10), zero.GetInput().ToBigInt().Uint64())
	require.Equal(t, uint64(10), zero.GetOutput().ToBigInt().Uint64())
	apply(3, "world", "alice", 5)
	funded, err := attrs.Volume.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, uint64(15), funded.GetInput().ToBigInt().Uint64())
	require.Equal(t, uint64(10), funded.GetOutput().ToBigInt().Uint64())
	current, err := attrs.AccountIncarnation.Get(store, key.AccountKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, first.GetInsertedAt(), current.GetInsertedAt())
	require.Greater(t, current.GetUpdatedAt().GetData(), first.GetUpdatedAt().GetData())
	apply(4, "world", "bob", 5)
	checkCheckpoint("after-mutation", 4, 3)
}
