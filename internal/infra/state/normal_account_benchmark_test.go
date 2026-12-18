package state

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Every order touches a different existing NORMAL account with narrow per-order
// coverage. Includes proposal validation, owner setup and final count reduction;
// excludes posting execution, cache publication, log annotation and durable commit.
func BenchmarkDistinctNormalAccountFinalization(b *testing.B) {
	for _, orders := range []int{1, 50, 500} {
		b.Run(fmt.Sprintf("orders=%d", orders), func(b *testing.B) {
			ws, _, initial := orderLifecycleCostFixture(b, 0)
			ledgerKey := domain.LedgerKey{Name: initial.LedgerName}
			_, _, err := ws.fsm.Registry.Ledgers.KeyStore().Put(ledgerKey.Bytes(), &commonpb.LedgerInfo{Name: ledgerKey.Name})
			require.NoError(b, err)
			ledgerID, _ := attributes.MakeKey(ledgerKey.Bytes())
			plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(ledgerID, dal.SubAttrLedger)}}
			keys := make([]domain.VolumeKey, orders)
			for i := range orders {
				key := domain.NewVolumeKey(ledgerKey.Name, fmt.Sprintf("normal:%d", i), "USD", "")
				keys[i] = key
				_, _, err := ws.fsm.Registry.AccountIncarnations.KeyStore().Put(key.AccountKey.Bytes(), &commonpb.AccountIncarnation{Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, BirthSequence: 1, VolumeCount: 1, LiveVolumeCount: 1, InsertedAt: &commonpb.Timestamp{Data: 1}, UpdatedAt: &commonpb.Timestamp{Data: 1}, FirstUsage: &commonpb.Timestamp{Data: 1}})
				require.NoError(b, err)
				_, _, err = ws.fsm.Registry.Volumes.KeyStore().PutWithID(key.Bytes(), attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.Bytes()), 1), &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5)})
				require.NoError(b, err)
				volume, owner := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrVolume)
				plan.Attributes = append(plan.Attributes, volume, owner)
			}
			factory := NewScopeFactory(ws, plan, logging.Testing(), nil, 1)
			coverage := make([][]byte, orders)
			for i := range orders {
				bits := make([]byte, (len(plan.GetAttributes())+7)/8)
				for _, slot := range []int{0, 1 + 2*i, 2 + 2*i} {
					bits[slot/8] |= 1 << (slot % 8)
				}
				coverage[i] = bits
			}
			value := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
			b.ReportAllocs()
			for b.Loop() {
				ws.Reset(&commonpb.Timestamp{Data: 1})
				for i, key := range keys {
					scope, err := factory.NewScope(coverage[i])
					if err != nil {
						b.Fatal(err)
					}
					ws.BeginOrder(i)
					ws.Volumes().Put(key, value)
					log := sentinelLog(false)
					log.GetPayload().GetApply().LedgerName = ledgerKey.Name
					log.Sequence = uint64(i) + 2
					if err := completeRawOrder(ws, scope, log); err != nil {
						b.Fatal(err)
					}
				}
				scope, err := factory.NewProposalScope()
				if err != nil {
					b.Fatal(err)
				}
				completeBenchmarkAccountFinalization(b, ws, scope)
			}
		})
	}
}

// Complete the existing proposal-boundary owner/count work without calling Merge:
// Merge publishes cache mutations and would change the next benchmark iteration's
// starting state. Ephemeral count transitions have already been applied per order.
func completeBenchmarkAccountFinalization(tb testing.TB, ws *WriteSet, scope processing.Scope) {
	tb.Helper()
	if err := ws.ValidateTransientVolumes(scope); err != nil {
		tb.Fatal(err)
	}
	if err := ws.accounts.ensureAccountIncarnations(scope, 2); err != nil {
		tb.Fatal(err)
	}
	keys := make([]domain.VolumeKey, 0, len(ws.Derived.Volumes.DirtyValues()))
	for key := range ws.Derived.Volumes.DirtyValues() {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, compareVolumeKeys)
	updates := make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(keys))
	for _, key := range keys {
		old, err := ws.Derived.Volumes.GetBase(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			tb.Fatal(err)
		}
		u := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: key, New: ws.Derived.Volumes.DirtyValues()[key]}
		if old != nil {
			u.Old = kv.Some(old)
		}
		updates = append(updates, u)
	}
	part, err := ws.accounts.partitionVolumes(updates)
	if err != nil {
		tb.Fatal(err)
	}
	if err := ws.accounts.adjustIncarnationVolumeCounts(ws.accounts.ordinaryPartition(part)); err != nil {
		tb.Fatal(err)
	}
}
