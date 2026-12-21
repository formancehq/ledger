package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestTransientOrderPurgeSurvivesZeroNetRetouch(t *testing.T) {
	t.Parallel()
	for _, sentinel := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "sentinel"}[sentinel], func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			machine.sentinelMode = sentinel
			machine.sentinel = dal.NewSentinelFactory(store, sentinel)
			const ledger, address = "transient-retouch", "clearing:one"
			apply := func(index uint64, orders ...*raftcmdpb.Order) {
				t.Helper()
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
			}
			apply(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"fallback": {Name: "fallback", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}))
			apply(2, createTransactionOrder(ledger, false, newPosting("world", address, "USD", 5)))
			apply(3, addTransientAccountTypeOrderExact(ledger, address))
			apply(4, createTransactionOrder(ledger, false, newPosting(address, "world", "USD", 5)), createTransactionOrder(ledger, false, newPosting("world", address, "USD", 5), newPosting(address, "world", "USD", 5)))
			row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			require.Nil(t, row, "the second transient touch must not cancel the first order's durable deletion")
		})
	}
}

func addTransientAccountTypeOrderExact(ledger, address string) *raftcmdpb.Order {
	return ledgerApplyOrder(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: "one", Pattern: address, Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}}}})
}

func TestTransientOrderBalanceSurvivesEphemeralClosureValidation(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger, address = "transient-conversion", "clearing:one"
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"fallback": {Name: "fallback", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}, "one": {Name: "one", Pattern: address, Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}}))))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	remove := ledgerApplyOrder(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "one"}}})
	metadata := ledgerApplyOrder(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}}, Metadata: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("destination")}}}})
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, makeProposal(2, createTransactionOrder(ledger, false, newPosting("world", address, "USD", 5)), remove, metadata)))
	require.NoError(t, err)
	var unbalanced *domain.ErrTransientAccountNonZero
	require.ErrorAs(t, result.Results[0].Error, &unbalanced, "metadata conversion cannot erase the earlier transient write's balancing obligation")
	row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, "world", "USD", "").Bytes())
	require.NoError(t, err)
	require.Nil(t, row, "the entire rejected batch must leave its funding uncommitted")
}

func TestTransientOrderCanBalanceAfterEphemeralClosure(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	machine.sentinelMode = true
	machine.sentinel = dal.NewSentinelFactory(store, true)
	const ledger, address = "transient-balanced", "clearing:one"
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"fallback": {Name: "fallback", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}, "one": {Name: "one", Pattern: address, Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}}))))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	remove := ledgerApplyOrder(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "one"}}})
	metadata := ledgerApplyOrder(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}}, Metadata: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("destination")}}}})
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, makeProposal(2,
		createTransactionOrder(ledger, false, newPosting("world", address, "USD", 5)), remove, metadata,
		createTransactionOrder(ledger, false, newPosting(address, "world", "USD", 5)),
		createTransactionOrder(ledger, false, newPosting("world", address, "USD", 3)))))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, "3", row.GetInput().ToBigInt().String())
	require.Zero(t, row.GetOutput().ToBigInt().Sign())
}
