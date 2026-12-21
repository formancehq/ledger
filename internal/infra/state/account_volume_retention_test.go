package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestZeroBalanceRetainsCumulativeVolumeAndAccountDates(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger = "volume-retention"
	apply := func(index uint64, source, destination string, amount int64) {
		t.Helper()
		orders := []*raftcmdpb.Order{createTransactionOrder(ledger, true, newPosting(source, destination, "USD", amount))}
		if index == 1 {
			orders = append([]*raftcmdpb.Order{createLedgerOrder(ledger)}, orders...)
		}
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}
	apply(1, "world", "alice", 10)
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
}
