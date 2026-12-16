package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestEphemeralOperationBoundaryAcrossHundredOrders(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"metadata-fund", "fund-metadata", "drain-metadata", "drain-refund"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			for _, split := range []bool{false, true} {
				t.Run(map[bool]string{false: "atomic", true: "split-at-50"}[split], func(t *testing.T) {
					t.Parallel()
					machine, store, attrs := newTestMachine(t)
					machine.sentinelMode = true
					machine.sentinel = dal.NewSentinelFactory(store, true)
					const ledger, address = "operation-boundary", "holds:one"
					index := uint64(0)
					apply := func(orders ...*raftcmdpb.Order) *ApplyResult {
						t.Helper()
						index++
						proposal := makeProposal(index, orders...)
						key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: address}, Key: "owner"}
						meta, owner := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrMetadata)
						proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, meta, owner)
						proposal.ExecutionPlan.Attributes = uniqueTestPlans(proposal.GetExecutionPlan().GetAttributes())
						result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
						require.NoError(t, err)

						return &result.Results[0]
					}
					require.NoError(t, apply(createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"sink": {Pattern: "sink", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL}, "holds": {Pattern: "holds:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}})).Error)
					fund := func(amount int64) *raftcmdpb.Order {
						return createTransactionOrder(ledger, true, newPosting("world", address, "USD", amount))
					}
					drain := func() *raftcmdpb.Order {
						return createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10))
					}
					if mode == "drain-metadata" || mode == "drain-refund" {
						require.NoError(t, apply(fund(10), ephemeralMetadataOrder(ledger, address)).Error)
					}
					orders := make([]*raftcmdpb.Order, 100)
					for i := range orders {
						orders[i] = createTransactionOrder(ledger, true, newPosting("world", "sink", "USD", 1))
					}
					switch mode {
					case "metadata-fund":
						orders[49], orders[50] = ephemeralMetadataOrder(ledger, address), fund(10)
					case "fund-metadata":
						orders[49], orders[50] = fund(10), ephemeralMetadataOrder(ledger, address)
					case "drain-metadata":
						orders[49], orders[50] = drain(), ephemeralMetadataOrder(ledger, address)
					case "drain-refund":
						orders[49], orders[50] = drain(), fund(7)
					}
					var result *ApplyResult
					if split {
						result = apply(orders[:50]...)
						if result.Error == nil {
							result = apply(orders[50:]...)
						}
					} else {
						result = apply(orders...)
					}
					if mode == "metadata-fund" || mode == "drain-metadata" {
						var unfunded *domain.ErrEphemeralAccountUnfunded
						require.ErrorAs(t, result.Error, &unfunded)
						require.Equal(t, address, unfunded.Account)

						return
					}
					require.NoError(t, result.Error)
					meta, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: address}, Key: "owner"}).Bytes())
					require.NoError(t, err)
					volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
					require.NoError(t, err)
					require.NotNil(t, volume)
					if mode == "drain-refund" {
						require.Nil(t, meta)
						require.Equal(t, "7", volume.GetInput().ToBigInt().String())
						require.Equal(t, "0", volume.GetOutput().ToBigInt().String())
					} else {
						require.Equal(t, "alice", meta.GetStringValue())
					}
				})
			}
		})
	}
}

func TestTransientRetainsProposalBalanceBoundary(t *testing.T) {
	t.Parallel()
	for _, grandfathered := range []bool{false, true} {
		t.Run(map[bool]string{false: "steady", true: "grandfathered"}[grandfathered], func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			const ledger, address = "transient-boundary", "clearing:one"
			index := uint64(0)
			apply := func(orders ...*raftcmdpb.Order) {
				t.Helper()
				index++
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
			}
			transient := &commonpb.AccountType{Name: "clearing", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}
			fund := func(amount int64) *raftcmdpb.Order {
				return createTransactionOrder(ledger, true, newPosting("world", address, "USD", amount))
			}
			drain := createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10))
			if grandfathered {
				apply(createLedgerOrder(ledger))
				apply(fund(10))
				apply(&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: transient}}}}}}})
				apply(drain, fund(7))
			} else {
				apply(createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"clearing": transient}))
				apply(fund(10), drain)
			}
			row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			if grandfathered {
				require.NotNil(t, row)
				require.Equal(t, "17", row.GetInput().ToBigInt().String())
				require.Equal(t, "10", row.GetOutput().ToBigInt().String())
			} else {
				require.Nil(t, row)
			}
		})
	}
}

func TestTransientToPersistedOperationPreservesConservation(t *testing.T) {
	t.Parallel()
	for _, persistence := range []commonpb.AccountTypePersistence{commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL} {
		t.Run(persistence.String(), func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			machine.sentinelMode = true
			machine.sentinel = dal.NewSentinelFactory(store, true)
			const ledger, address = "transient-conversion", "clearing:one"
			apply := func(index uint64, orders ...*raftcmdpb.Order) *ApplyResult {
				t.Helper()
				proposal := makeProposal(index, orders...)
				meta := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: address}, Key: "owner"}
				metadata, owner := declareAccountTestPlan(meta.AccountKey, meta.Bytes(), dal.SubAttrMetadata)
				proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, metadata, owner)
				proposal.ExecutionPlan.Attributes = uniqueTestPlans(proposal.GetExecutionPlan().GetAttributes())
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)

				return &result.Results[0]
			}
			apply(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{"clearing": {Name: "clearing", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}}))
			fund := func(amount int64) *raftcmdpb.Order {
				return createTransactionOrder(ledger, true, newPosting("world", address, "USD", amount))
			}
			remove := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "clearing"}}}}}}}
			add := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: "clearing", Pattern: "clearing:{id}", Persistence: persistence}}}}}}}}
			last := fund(5)
			last.GetLedgerScoped().GetApply().GetCreateTransaction().AccountMetadata = map[string]*commonpb.MetadataMap{address: {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")}}}
			result := apply(2, fund(10), remove, add, last)
			row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			require.Equal(t, "15", row.GetInput().ToBigInt().String())
			require.Contains(t, result.Logs[3].GetCreatedLog().GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: address, Asset: "USD"})
		})
	}
}

func TestNewNormalCellKeepsTransientGrandfatheringWithinProposal(t *testing.T) {
	t.Parallel()
	for _, refund := range []bool{false, true} {
		t.Run(map[bool]string{false: "drain", true: "drain-refund"}[refund], func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			machine.sentinelMode = true
			machine.sentinel = dal.NewSentinelFactory(store, true)
			const ledger, address = "new-transient", "clearing:one"
			apply := func(index uint64, orders ...*raftcmdpb.Order) *ApplyResult {
				t.Helper()
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)

				return &result.Results[0]
			}
			apply(1, createLedgerOrder(ledger))
			fund := func(amount int64) *raftcmdpb.Order {
				return createTransactionOrder(ledger, true, newPosting("world", address, "USD", amount))
			}
			chart := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: "clearing", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}}}}}}}}
			orders := []*raftcmdpb.Order{fund(10), chart, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10))}
			if refund {
				orders = append(orders, fund(7))
			}
			result := apply(2, orders...)
			row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			purge := result.Logs[2].GetCreatedLog().GetPayload().GetApply().GetLog().GetPurgedVolumes()
			if refund {
				require.NotNil(t, row)
				require.Equal(t, "17", row.GetInput().ToBigInt().String())
				require.Empty(t, purge)
			} else {
				require.Nil(t, row)
				require.Len(t, purge, 1)
				require.Equal(t, address, purge[0].GetAccount())
				require.Empty(t, result.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetPurgedVolumes())
			}
		})
	}
}
