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
	effects := &processing.AccountEffects{}
	drained := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
	require.NoError(t, effects.PutVolume(scope, key, drained))
	require.Empty(t, ws.accounts.closedAccounts)
	// The same successful order replenishes the cell after its temporary zero.
	funded := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(5)}
	require.NoError(t, effects.PutVolume(scope, key, funded))
	write := effects.Volumes[key]
	require.Equal(t, commonpb.NewUint256FromUint64(5), write.Before.GetInput())
	require.Equal(t, funded, write.After)
	log := sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 2
	require.NoError(t, ws.CompleteOrder(scope, nil, log, effects))
	require.Empty(t, ws.accounts.closedAccounts)
	owner, err := ws.Derived.AccountIncarnations.Get(key.AccountKey)
	require.NoError(t, err)
	require.Equal(t, uint64(1), owner.GetLiveVolumeCount())
	require.Equal(t, uint64(1), owner.GetBirthSequence())

	// A later order really drains the account and closes that lifetime.
	ws.BeginOrder(1)
	effects = &processing.AccountEffects{}
	drained = &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(10)}
	require.NoError(t, effects.PutVolume(scope, key, drained))
	require.Empty(t, ws.accounts.closedAccounts)
	log = sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 3
	require.NoError(t, ws.CompleteOrder(scope, nil, log, effects))
	require.Len(t, ws.accounts.closedAccounts, 1)
	require.Equal(t, []string{key.Account}, log.GetPayload().GetApply().GetLog().GetPurgedAccounts())

	// Re-funding starts with a fresh cell and a new order birth.
	ws.BeginOrder(2)
	effects = &processing.AccountEffects{}
	require.NoError(t, effects.PutVolume(scope, key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(2)}))
	require.Nil(t, effects.Volumes[key].Before)
	log = sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 4
	require.NoError(t, ws.CompleteOrder(scope, nil, log, effects))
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
			effects := &processing.AccountEffects{}
			counted := &countedVolumeAccessor{Accessor: scope.Volumes()}
			scope = &countedVolumeScope{Scope: scope, accessor: counted}
			for i := range uint64(1000) {
				require.NoError(t, effects.PutVolume(scope, key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5 + i), Output: commonpb.NewUint256FromUint64(i)}))
			}
			require.Equal(t, 1, counted.reads)
			require.Len(t, effects.Volumes, 1)
			require.Nil(t, ws.accounts.ephemeral)
			require.Empty(t, ws.accounts.closedAccounts)
			require.Equal(t, commonpb.NewUint256FromUint64(1004), effects.Volumes[key].After.GetInput())
		})
	}
}

func BenchmarkCoveredVolumeWriter(b *testing.B) {
	for _, retained := range []uint64{0, 10000} {
		for _, writes := range []int{1, 100} {
			b.Run(fmt.Sprintf("retained=%d/writes=%d", retained, writes), func(b *testing.B) {
				ws, scope, key := orderLifecycleCostFixture(b, retained)
				value := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5)}
				b.ReportAllocs()
				for b.Loop() {
					ws.Reset(&commonpb.Timestamp{Data: 1})
					ws.BeginOrder(0)
					effects := &processing.AccountEffects{}
					for range writes {
						if err := effects.PutVolume(scope, key, value); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}

// countedVolumeScope keeps test instrumentation outside production scopes.
type countedVolumeScope struct {
	processing.Scope

	accessor processing.Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]
}

func (s *countedVolumeScope) Volumes() processing.Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader] {
	return s.accessor
}

func TestExplicitAccountEffectsRejectMissingFinalValue(t *testing.T) {
	t.Parallel()
	ws, scope, key := orderLifecycleCostFixture(t, 0)
	ws.Reset(&commonpb.Timestamp{Data: 1})
	ws.BeginOrder(0)
	log := sentinelLog(false)
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.Sequence = 2
	err := ws.CompleteOrder(scope, nil, log, &processing.AccountEffects{Volumes: map[domain.VolumeKey]processing.VolumeEffect{key: {}}})
	var failure *domain.ErrStorageOperation
	require.ErrorAs(t, err, &failure)
	require.ErrorContains(t, failure.Cause, "successful volume effect has no final value")
	require.Empty(t, ws.accounts.closedAccounts)
}

// Apply advances the proposal date after technical updates. Account lifecycle
// completion must use that effective date while retaining the business date as
// first usage, even though its overlay was initialized before the advance.
func TestAccountLifecycleUsesEffectiveProposalDate(t *testing.T) {
	t.Parallel()
	ws, scope, key := orderLifecycleCostFixture(t, 0)
	ws.Reset(&commonpb.Timestamp{Data: 1})
	ws.SetDate(&commonpb.Timestamp{Data: 20})
	ws.BeginOrder(0)
	effects := &processing.AccountEffects{}
	require.NoError(t, effects.PutVolume(scope, key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(6)}))
	log := sentinelLog(false, sentinelPosting("world", key.Account, key.Asset, "", 1))
	log.GetPayload().GetApply().LedgerName = key.LedgerName
	log.GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().Timestamp = &commonpb.Timestamp{Data: 7}
	log.Sequence = 2
	require.NoError(t, ws.CompleteOrder(scope, nil, log, effects))

	owner, err := ws.Derived.AccountIncarnations.Get(key.AccountKey)
	require.NoError(t, err)
	require.Equal(t, uint64(20), owner.GetInsertedAt().GetData())
	require.Equal(t, uint64(20), owner.GetUpdatedAt().GetData())
	require.Equal(t, uint64(7), owner.GetFirstUsage().GetData())
}
