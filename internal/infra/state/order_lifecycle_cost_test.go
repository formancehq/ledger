package state

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Only the touched cell is covered. Retained zero cells are deliberately not
// present in the fixture: finalization must use the incarnation count rather
// than discover or load them. This isolates lifecycle work from posting/commit.
func orderLifecycleCostFixture(tb testing.TB, retained uint64) (*WriteSet, processing.Scope, domain.VolumeKey) {
	tb.Helper()
	c, err := cache.New(1000, nil)
	require.NoError(tb, err)
	registry := NewStateRegistry(c, attributes.New())
	ledger := domain.LedgerKey{Name: "ledger"}
	_, _, err = registry.Ledgers.KeyStore().Put(ledger.Bytes(), &commonpb.LedgerInfo{Name: ledger.Name, AccountTypes: map[string]*commonpb.AccountType{"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}})
	require.NoError(tb, err)
	account := domain.AccountKey{LedgerName: ledger.Name, Account: "ephemeral:one"}
	_, _, err = registry.AccountIncarnations.KeyStore().Put(account.Bytes(), &commonpb.AccountIncarnation{Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, BirthSequence: 1, VolumeCount: retained + 1, LiveVolumeCount: 1})
	require.NoError(tb, err)
	key := domain.NewVolumeKey(ledger.Name, account.Account, "USD", "")
	_, _, err = registry.Volumes.KeyStore().PutWithID(key.Bytes(), attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.Bytes()), 1), &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5)})
	require.NoError(tb, err)
	ws := NewWriteSet(&Machine{Registry: registry, State: &FSMState{}})
	plan := &raftcmdpb.ExecutionPlan{}
	for _, item := range []struct {
		code byte
		key  []byte
	}{{dal.SubAttrLedger, ledger.Bytes()}, {dal.SubAttrAccountIncarnation, account.Bytes()}, {dal.SubAttrVolume, key.Bytes()}} {
		id, _ := attributes.MakeKey(item.key)
		plan.Attributes = append(plan.Attributes, declareTestPlan(id, item.code))
	}
	scope, err := NewScopeFactory(ws, plan, logging.Testing(), nil, 1).NewProposalScope()
	require.NoError(tb, err)

	return ws, scope, key
}

func TestOrderLifecycleCostDoesNotGrowWithRetainedCells(t *testing.T) {
	t.Parallel()
	for _, retained := range []uint64{0, 10000} {
		t.Run(fmt.Sprintf("retained=%d", retained), func(t *testing.T) {
			t.Parallel()
			ws, scope, key := orderLifecycleCostFixture(t, retained)
			ws.Reset(&commonpb.Timestamp{Data: 1})
			ws.BeginOrder(0)
			ws.Volumes().Put(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)})
			log := sentinelLog(false)
			log.GetPayload().GetApply().LedgerName = key.LedgerName
			log.Sequence = 2
			require.NoError(t, completeRawOrder(ws, scope, log))
			require.Len(t, ws.accounts.closedAccounts, 1)
			require.Len(t, ws.accounts.ephemeral.accounts[key.AccountKey].volumes, 1)
			require.Len(t, ws.accounts.ephemeral.purged, 1)
		})
	}
}

func TestOrderLifecycleRetainsPersistedJournalOnlyForSentinels(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("sentinels=%t", enabled), func(t *testing.T) {
			t.Parallel()
			ws, scope, key := orderLifecycleCostFixture(t, 0)
			ws.fsm.sentinelMode = enabled
			ws.Reset(&commonpb.Timestamp{Data: 1})
			ws.BeginOrder(0)
			ws.Volumes().Put(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)})
			log := sentinelLog(false)
			log.GetPayload().GetApply().LedgerName = key.LedgerName
			log.Sequence = 2
			require.NoError(t, completeRawOrder(ws, scope, log))
			require.Len(t, ws.accounts.closedAccounts, 1)
			require.Len(t, ws.accounts.ephemeral.logical, 1, "posting conservation always retains the closed lifetime")
			if enabled {
				require.Len(t, ws.accounts.ephemeral.persisted, 1)
			} else {
				require.Nil(t, ws.accounts.ephemeral.persisted)
			}
		})
	}
}

func BenchmarkEphemeralOrderFinalization(b *testing.B) {
	for _, retained := range []uint64{0, 10000} {
		b.Run(fmt.Sprintf("retained=%d", retained), func(b *testing.B) {
			ws, scope, key := orderLifecycleCostFixture(b, retained)
			value := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
			b.ReportAllocs()
			for b.Loop() {
				ws.Reset(&commonpb.Timestamp{Data: 1})
				ws.BeginOrder(0)
				ws.Volumes().Put(key, value)
				log := sentinelLog(false)
				log.GetPayload().GetApply().LedgerName = key.LedgerName
				log.Sequence = 2
				if err := completeRawOrder(ws, scope, log); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Keep the distinct working set fixed while increasing the atomic batch size.
// Includes proposal validation, ordinary owner setup and final count reduction;
// excludes posting execution, cache publication, log annotation and durable commit.
func BenchmarkRepeatedAccountOrderFinalization(b *testing.B) {
	for _, ephemeral := range []bool{false, true} {
		for _, orders := range []int{1, 50, 500} {
			b.Run(fmt.Sprintf("ephemeral=%t/orders=%d", ephemeral, orders), func(b *testing.B) {
				ws, scope, key := orderLifecycleCostFixture(b, 0)
				if !ephemeral {
					_, _, err := ws.fsm.Registry.Ledgers.KeyStore().Put((domain.LedgerKey{Name: key.LedgerName}).Bytes(), &commonpb.LedgerInfo{Name: key.LedgerName})
					require.NoError(b, err)
					_, _, err = ws.fsm.Registry.AccountIncarnations.KeyStore().Put(key.AccountKey.Bytes(), &commonpb.AccountIncarnation{Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, BirthSequence: 1, VolumeCount: 1, LiveVolumeCount: 1, InsertedAt: &commonpb.Timestamp{Data: 1}, UpdatedAt: &commonpb.Timestamp{Data: 1}, FirstUsage: &commonpb.Timestamp{Data: 1}})
					require.NoError(b, err)
				}
				value := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
				b.ReportAllocs()
				for b.Loop() {
					ws.Reset(&commonpb.Timestamp{Data: 1})
					for i := range orders {
						ws.BeginOrder(i)
						ws.Volumes().Put(key, value)
						log := sentinelLog(false)
						log.GetPayload().GetApply().LedgerName = key.LedgerName
						log.Sequence = uint64(i) + 2
						if err := completeRawOrder(ws, scope, log); err != nil {
							b.Fatal(err)
						}
					}
					completeBenchmarkAccountFinalization(b, ws, scope)
				}
			})
		}
	}
}

func TestRepeatedOrderAccountingRetainsDistinctKeys(t *testing.T) {
	t.Parallel()
	ws, scope, key := orderLifecycleCostFixture(t, 0)
	ws.fsm.sentinelMode = true
	_, _, err := ws.fsm.Registry.Ledgers.KeyStore().Put((domain.LedgerKey{Name: key.LedgerName}).Bytes(), &commonpb.LedgerInfo{Name: key.LedgerName})
	require.NoError(t, err)
	ws.Reset(&commonpb.Timestamp{Data: 1})
	var logs []*commonpb.Log
	for i := range 100 {
		ws.BeginOrder(i)
		ws.Volumes().Put(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(uint64(i) + 6), Output: commonpb.NewUint256FromUint64(uint64(i) + 1)})
		log := sentinelLog(false, sentinelPosting(key.Account, key.Account, key.Asset, "", 1))
		log.GetPayload().GetApply().LedgerName = key.LedgerName
		log.Sequence = uint64(i) + 2
		require.NoError(t, completeRawOrder(ws, scope, log))
		logs = append(logs, log)
	}
	require.NoError(t, ws.ValidateTransientVolumes(scope))
	require.Nil(t, ws.accounts.ephemeral)
	updates, _, err := ws.Derived.Volumes.Merge()
	require.NoError(t, err)
	ws.allVolumeUpdates = updates
	require.Len(t, updates, 1)
	require.NoError(t, ws.verifyPostingDeltas(logs))
	logs[99].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().Postings[0].Amount = commonpb.NewUint256FromUint64(2)
	require.ErrorContains(t, ws.verifyPostingDeltas(logs), "volume delta mismatch")
}

func TestEphemeralAccountingRetainsIntermediateDecrease(t *testing.T) {
	t.Parallel()
	ws, scope, key := orderLifecycleCostFixture(t, 0)
	ws.fsm.sentinelMode = true
	ws.Reset(&commonpb.Timestamp{Data: 1})
	for i, n := range []uint64{1, 0, 2} {
		ws.BeginOrder(i)
		ws.Volumes().Put(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(n + 5), Output: commonpb.NewUint256FromUint64(n)})
		log := sentinelLog(false)
		log.GetPayload().GetApply().LedgerName = key.LedgerName
		log.Sequence = uint64(i) + 2
		require.NoError(t, completeRawOrder(ws, scope, log))
	}
	require.ErrorContains(t, verifyVolumeUpdateMonotonicity(ws.accounts.ephemeral.logical), "volume input decreased")
}

func TestMixedBatchKeepsNormalVolumesOutOfOrderLifecycle(t *testing.T) {
	t.Parallel()
	ws, _, ephemeral := orderLifecycleCostFixture(t, 0)
	normal := domain.NewVolumeKey(ephemeral.LedgerName, "normal:one", "USD", "")
	ledger := domain.LedgerKey{Name: ephemeral.LedgerName}
	ledgerID, _ := attributes.MakeKey(ledger.Bytes())
	plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(ledgerID, dal.SubAttrLedger)}}
	for _, key := range []domain.VolumeKey{normal, ephemeral} {
		volume, owner := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrVolume)
		plan.Attributes = append(plan.Attributes, volume, owner)
	}
	scope, err := NewScopeFactory(ws, plan, logging.Testing(), nil, 1).NewProposalScope()
	require.NoError(t, err)
	ws.Reset(&commonpb.Timestamp{Data: 1})
	for i := range 3 {
		ws.BeginOrder(i)
		for _, key := range []domain.VolumeKey{normal, ephemeral} {
			ws.Volumes().Put(key, &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(uint64(i) + 6)})
		}
		log := sentinelLog(false)
		log.GetPayload().GetApply().LedgerName = ephemeral.LedgerName
		log.Sequence = uint64(i) + 2
		require.NoError(t, completeRawOrder(ws, scope, log))
		require.False(t, ws.accounts.tracksEphemeral(normal.AccountKey))
		require.True(t, ws.accounts.tracksEphemeral(ephemeral.AccountKey))
		_, err := ws.Derived.AccountIncarnations.Get(normal.AccountKey)
		require.ErrorIs(t, err, domain.ErrNotFound)
		require.Len(t, ws.accounts.ephemeral.logical, i+1)
	}
	// The ordinary owner is created only on the existing batch path.
	require.NoError(t, ws.ValidateTransientVolumes(scope))
	require.NoError(t, ws.accounts.ensureAccountIncarnations(scope, 2))
	owner, err := ws.Derived.AccountIncarnations.Get(normal.AccountKey)
	require.NoError(t, err)
	require.Equal(t, uint64(2), owner.GetBirthSequence())
	require.Zero(t, owner.GetVolumeCount()) // Count reduction follows at Merge.
}
