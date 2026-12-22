package indexbuilder

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// A fresh cell emits a fixed amount of index data. Increasing the number of
// touched cells must scale the buffered writes linearly, without a
// cross-product between posting accounts.
func TestBalanceProjectionWriteCostScalesWithTouchedCells(t *testing.T) {
	t.Parallel()
	builder := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	builder.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {CurrentVersion: 1, HighWater: 1}}}
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	var sizes []int
	for _, size := range []int{1, 10, 100} {
		txn := &commonpb.Transaction{PostCommitVolumes: &commonpb.PostCommitVolumes{VolumesByAccount: make(map[string]*commonpb.VolumesByAssets)}}
		for i := range size {
			src, dst := fmt.Sprintf("a%06d", i), fmt.Sprintf("b%06d", i)
			txn.Postings = append(txn.Postings, &commonpb.Posting{Source: src, Destination: dst, Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(1)})
			for _, account := range []string{src, dst} {
				input, output := uint64(0), uint64(1)
				if account == dst {
					input, output = 1, 0
				}
				txn.PostCommitVolumes.VolumesByAccount[account] = &commonpb.VolumesByAssets{Volumes: []*commonpb.VolumeEntry{{Asset: "USD/2", Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(input), Output: commonpb.NewBigUintFromUint64(output)}}}}
			}
		}
		batch := builder.seedActiveBatch(t)
		builder.wb.SetEventSequence(1)
		emptyBytes := batch.BufferedBytes()
		require.NoError(t, builder.indexBalances(builder.kb, cfg, "main", txn))
		sizes = append(sizes, batch.BufferedBytes()-emptyBytes)
		require.NoError(t, batch.Cancel())
		builder.wb.Reset()
	}
	require.Positive(t, sizes[1]-sizes[0])
	require.Equal(t, 10*(sizes[1]-sizes[0]), sizes[2]-sizes[1])
	batch := builder.seedActiveBatch(t)
	builder.wb.SetEventSequence(1)
	emptyBytes := batch.BufferedBytes()
	require.NoError(t, builder.indexBalances(builder.kb, newLedgerIndexConfig(), "main", nil))
	require.Equal(t, emptyBytes, batch.BufferedBytes(), "undeclared balance indexes must add no writes")
	require.NoError(t, batch.Cancel())
	builder.wb.Reset()
}
