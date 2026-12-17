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
			log.Sequence = 2
			require.NoError(t, scope.(processing.OrderFinalizer).FinishOrder(log))
			require.Len(t, ws.closedAccounts, 1)
			require.Len(t, ws.lifecycle.logical, 1)
			require.Len(t, ws.lifecycle.purged, 1)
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
				log.Sequence = 2
				if err := scope.(processing.OrderFinalizer).FinishOrder(log); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
