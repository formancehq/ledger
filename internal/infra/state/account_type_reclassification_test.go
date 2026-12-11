package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAccountTypeReclassificationValidatesAllBeforeMutation(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	ledger := "ledger"
	b.Derived.Ledgers.Put(domain.LedgerKey{Name: ledger}, &commonpb.LedgerInfo{
		Name: ledger, AccountTypes: map[string]*commonpb.AccountType{
			"ephemeral": {Name: "ephemeral", Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		},
	})
	keys := []domain.AccountKey{
		{LedgerName: ledger, Account: "accounts:a"},
		{LedgerName: ledger, Account: "accounts:b"},
	}
	plan := &raftcmdpb.ExecutionPlan{}
	ledgerID, _ := attributes.MakeKey(domain.LedgerKey{Name: ledger}.Bytes())
	plan.Attributes = append(plan.Attributes, declareTestPlan(ledgerID, dal.SubAttrLedger))
	for _, key := range keys {
		b.Derived.AccountIncarnations.Put(key, &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, BirthSequence: 10,
		})
		id, _ := attributes.MakeKey(key.Bytes())
		plan.Attributes = append(plan.Attributes, declareTestPlan(id, dal.SubAttrAccountIncarnation))
	}
	scope, err := NewScopeFactory(b, plan, machine.logger, machine.preloadMissCounter, 42).NewProposalScope()
	require.NoError(t, err)
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: "ephemeral", Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}},
			}},
		}},
		Technical: &raftcmdpb.OrderTechnical{AccountTypeReclassificationCandidates: []*raftcmdpb.AccountTypeReclassificationCandidate{
			{Address: keys[0].Account, BirthSequence: 10},
			{Address: keys[1].Account, BirthSequence: 11},
		}},
	}
	require.ErrorIs(t, b.applyAccountTypeReclassification(scope, []*raftcmdpb.Order{order}, 1), domain.ErrStaleInputsResolution)
	require.ErrorIs(t, b.applyAccountTypeReclassification(scope, []*raftcmdpb.Order{order}, 0), domain.ErrStaleInputsResolution)
	row, err := b.Derived.AccountIncarnations.Get(keys[0])
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, row.GetPersistence())
	order.Technical.AccountTypeReclassificationCandidates[1].BirthSequence = 10
	require.NoError(t, b.applyAccountTypeReclassification(scope, []*raftcmdpb.Order{order}, 0))
	row, err = b.Derived.AccountIncarnations.Get(keys[0])
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, row.GetPersistence())
}
