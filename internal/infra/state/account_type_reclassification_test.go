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
	require.ErrorIs(t, b.applyAccountTypeReclassification(scope, []*raftcmdpb.Order{order}, nil, 1), domain.ErrStaleInputsResolution)
	require.ErrorIs(t, b.applyAccountTypeReclassification(scope, []*raftcmdpb.Order{order}, nil, 0), domain.ErrStaleInputsResolution)
	row, err := b.Derived.AccountIncarnations.Get(keys[0])
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, row.GetPersistence())
	order.Technical.AccountTypeReclassificationCandidates[1].BirthSequence = 10
	require.NoError(t, b.applyAccountTypeReclassification(scope, []*raftcmdpb.Order{order}, nil, 0))
	row, err = b.Derived.AccountIncarnations.Get(keys[0])
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, row.GetPersistence())
}

func TestTypeRemovalChecksHorizonOnlyWithEphemeralFinalChart(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	key := domain.LedgerKey{Name: "ledger"}
	ledgerID, _ := attributes.MakeKey(key.Bytes())
	plan := &raftcmdpb.ExecutionPlan{
		Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(ledgerID, dal.SubAttrLedger)},
	}
	scope, err := NewScopeFactory(b, plan, machine.logger, machine.preloadMissCounter, 42).NewProposalScope()
	require.NoError(t, err)
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: key.Name, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "normal"}},
			}},
		}},
		Technical: &raftcmdpb.OrderTechnical{AccountTypeReclassificationHorizon: 40},
	}
	removed := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{
		RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "normal"},
	}}
	log := &commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
		Apply: &commonpb.ApplyLedgerLog{LedgerName: key.Name, Log: &commonpb.LedgerLog{Data: removed}},
	}}}
	outcome := &raftcmdpb.CreatedLogOrReference{
		Type: &raftcmdpb.CreatedLogOrReference_CreatedLog{CreatedLog: log},
	}
	orders, logs := []*raftcmdpb.Order{order}, []*raftcmdpb.CreatedLogOrReference{outcome}
	b.Derived.Ledgers.Put(key, &commonpb.LedgerInfo{Name: key.Name})
	require.NoError(t, b.applyAccountTypeReclassification(scope, orders, logs, 41))

	b.Derived.Ledgers.Put(key, &commonpb.LedgerInfo{Name: key.Name, AccountTypes: map[string]*commonpb.AccountType{
		"ephemeral": {Name: "ephemeral", Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	}})
	require.ErrorIs(t, b.applyAccountTypeReclassification(scope, orders, logs, 41), domain.ErrStaleInputsResolution)
}
