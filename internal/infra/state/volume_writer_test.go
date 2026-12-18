package state

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestCoveredVolumeWriterDefersClosureUntilOrderSuccess(t *testing.T) {
	t.Parallel()
	ws, scope, key := orderLifecycleCostFixture(t, 0)
	ws.Reset(&commonpb.Timestamp{Data: 1})
	ws.BeginOrder(0)
	writer := scope.Volumes().(processing.VolumeWriter)
	drained := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
	require.NoError(t, writer.PutVolume(key, drained))
	require.Empty(t, ws.closedAccounts)
	// The same successful order replenishes the cell after its temporary zero.
	funded := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(5)}
	require.NoError(t, writer.PutVolume(key, funded))
	write := ws.ephemeral.writes[key]
	require.Equal(t, commonpb.NewUint256FromUint64(5), write.before.value.GetInput())
	require.Same(t, funded, write.value)
	log := sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 2
	require.NoError(t, scope.(processing.OrderFinalizer).FinishOrder(log))
	require.Empty(t, ws.closedAccounts)
	owner, err := ws.Derived.AccountIncarnations.Get(key.AccountKey)
	require.NoError(t, err)
	require.Equal(t, uint64(1), owner.GetLiveVolumeCount())
	require.Equal(t, uint64(1), owner.GetBirthSequence())

	// A later order really drains the account and closes that lifetime.
	ws.BeginOrder(1)
	require.Empty(t, ws.ephemeral.writes)
	drained = &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(10)}
	require.NoError(t, writer.PutVolume(key, drained))
	require.Empty(t, ws.closedAccounts)
	log = sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 3
	require.NoError(t, scope.(processing.OrderFinalizer).FinishOrder(log))
	require.Len(t, ws.closedAccounts, 1)
	require.Equal(t, []string{key.Account}, log.GetPayload().GetApply().GetLog().GetPurgedAccounts())

	// Re-funding starts with a fresh cell and a new order birth.
	ws.BeginOrder(2)
	require.NoError(t, writer.PutVolume(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(2)}))
	require.Nil(t, ws.ephemeral.writes[key].before.value)
	log = sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 4
	require.NoError(t, scope.(processing.OrderFinalizer).FinishOrder(log))
	owner, err = ws.Derived.AccountIncarnations.Get(key.AccountKey)
	require.NoError(t, err)
	require.Equal(t, uint64(4), owner.GetBirthSequence())
	require.Equal(t, uint64(1), owner.GetLiveVolumeCount())
}

// countedVolumeAccessor measures reads on the actual covered writer path.
type countedVolumeAccessor struct {
	processing.Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]

	reads int
}

func (a *countedVolumeAccessor) Get(key domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
	a.reads++

	return a.Accessor.Get(key)
}

func TestCoveredVolumeWriterReadsPriorStateOncePerCell(t *testing.T) {
	t.Parallel()
	for _, retained := range []uint64{0, 10000} {
		t.Run(fmt.Sprintf("retained=%d", retained), func(t *testing.T) {
			t.Parallel()
			ws, scope, key := orderLifecycleCostFixture(t, retained)
			ws.Reset(&commonpb.Timestamp{Data: 1})
			ws.BeginOrder(0)
			writer := scope.Volumes().(*volumeWriter)
			counted := &countedVolumeAccessor{Accessor: writer.Accessor}
			writer.Accessor = counted
			for i := range uint64(1000) {
				require.NoError(t, writer.PutVolume(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5 + i), Output: commonpb.NewUint256FromUint64(i)}))
			}
			require.Equal(t, 1, counted.reads)
			require.Len(t, ws.ephemeral.writes, 1)
			require.Len(t, ws.volumeCandidates, 1)
			require.Empty(t, ws.closedAccounts)
			require.Equal(t, commonpb.NewUint256FromUint64(1004), ws.ephemeral.writes[key].value.GetInput())
		})
	}
}

func BenchmarkCoveredVolumeWriter(b *testing.B) {
	for _, retained := range []uint64{0, 10000} {
		for _, writes := range []int{1, 100} {
			b.Run(fmt.Sprintf("retained=%d/writes=%d", retained, writes), func(b *testing.B) {
				ws, scope, key := orderLifecycleCostFixture(b, retained)
				writer := scope.Volumes().(processing.VolumeWriter)
				value := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5)}
				b.ReportAllocs()
				for b.Loop() {
					ws.Reset(&commonpb.Timestamp{Data: 1})
					ws.BeginOrder(0)
					for range writes {
						if err := writer.PutVolume(key, value); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}
