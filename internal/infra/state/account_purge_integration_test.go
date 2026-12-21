package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestEphemeralDrainAndRefundStartsNewLifetime(t *testing.T) {
	t.Parallel()
	for _, grouped := range []bool{false, true} {
		name := "separate batches"
		if grouped {
			name = "same batch"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			machine.sentinelMode = true
			machine.sentinel = dal.NewSentinelFactory(store, true)
			const ledger, address = "lifetime", "ephemeral:one"
			index := uint64(0)
			apply := func(orders ...*raftcmdpb.Order) []*raftcmdpb.CreatedLogOrReference {
				t.Helper()
				index++
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)

				return result.Results[0].Logs
			}
			apply(createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
				"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
			}))
			fund := createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10))
			fund.GetLedgerScoped().GetApply().GetCreateTransaction().AccountMetadata = map[string]*commonpb.MetadataMap{
				address: {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")}},
			}
			apply(fund)
			key := domain.AccountKey{LedgerName: ledger, Account: address}
			before, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			require.NotNil(t, before)
			// A later rejection must discard the staged closure and preserve both
			// the old incarnation and its metadata for the next proposal.
			index++
			rejected, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index,
				createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)),
				createTransactionOrder(ledger, false, newPosting("empty", "world", "USD", 1)))))
			require.NoError(t, err)
			require.Error(t, rejected.Results[0].Error)
			retained, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			require.Equal(t, before, retained)
			owner, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: key, Key: "owner"}).Bytes())
			require.NoError(t, err)
			require.Equal(t, "alice", owner.GetStringValue())
			drain := createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10))
			refund := createTransactionOrder(ledger, true, newPosting("world", address, "USD", 3))
			var drainLog *commonpb.LedgerLog
			if grouped {
				logs := apply(drain, refund)
				drainLog = logs[0].GetCreatedLog().GetPayload().GetApply().GetLog()
				require.Empty(t, logs[1].GetCreatedLog().GetPayload().GetApply().GetLog().GetPurgedAccounts())
			} else {
				drainLog = apply(drain)[0].GetCreatedLog().GetPayload().GetApply().GetLog()
				apply(refund)
			}
			require.Equal(t, []string{address}, drainLog.GetPurgedAccounts())
			after, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			require.NotNil(t, after)
			require.NotEqual(t, before.GetBirthSequence(), after.GetBirthSequence())
			require.Equal(t, uint64(1), after.GetVolumeCount())
			require.Equal(t, uint64(1), after.GetLiveVolumeCount())
			volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			require.NotNil(t, volume)
			require.Equal(t, uint64(3), volume.GetInput().ToBigInt().Uint64())
			require.Zero(t, volume.GetOutput().ToBigInt().Sign())
			metadata, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: key, Key: "owner"}).Bytes())
			require.NoError(t, err)
			require.Nil(t, metadata)
			// Repeating closure inside one proposal must allocate another birth and
			// leave only the final lifetime's cells and counters.
			apply(createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 3)),
				createTransactionOrder(ledger, true, newPosting("world", address, "USD", 2)),
				createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 2)),
				createTransactionOrder(ledger, true, newPosting("world", address, "USD", 1)))
			latest, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			require.NotEqual(t, after.GetBirthSequence(), latest.GetBirthSequence())
			require.Equal(t, uint64(1), latest.GetVolumeCount())
		})
	}
}

func TestEphemeralAccountPurgeRemovesCurrentStateAcrossAssets(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger = "purge"
	const address = "ephemeral:one"
	types := map[string]*commonpb.AccountType{
		"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	}
	apply := func(index uint64, orders ...*raftcmdpb.Order) {
		t.Helper()
		result, err := machine.ApplyEntries(t.Context(), store,
			makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}
	apply(1, createLedgerOrderWithAccountTypes(ledger, types))
	apply(2, createTransactionOrder(ledger, true,
		newPosting("world", address, "USD", 10),
		newPosting("world", address, "EUR", 5)))
	apply(3, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{
				Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}},
				Metadata: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")},
			}},
		}},
	}}})
	key := domain.AccountKey{LedgerName: ledger, Account: address}
	metaPrefix := append(append([]byte(nil), key.Bytes()...), dal.CanonicalKeySepMetadata)
	readMetadata := func() []attributes.ComputedEntry[*commonpb.MetadataValue] {
		t.Helper()
		handle, err := store.NewReadHandle()
		require.NoError(t, err)
		entries, err := attrs.Metadata.ComputeAllForPrefix(handle, metaPrefix)
		require.NoError(t, err)
		require.NoError(t, handle.Close())

		return entries
	}
	require.Len(t, readMetadata(), 1)
	first, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Equal(t, uint64(2), first.GetLiveVolumeCount())

	apply(4, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)))
	mid, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, mid)
	require.Equal(t, uint64(1), mid.GetLiveVolumeCount())

	apply(5, createTransactionOrder(ledger, true, newPosting(address, "world", "EUR", 5)))
	closed, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
	for _, asset := range []string{"USD", "EUR"} {
		volume := domain.NewVolumeKey(ledger, address, asset, "")
		stored, err := attrs.Volume.Get(store, volume.Bytes())
		require.NoError(t, err)
		require.Nil(t, stored)
	}
	require.Empty(t, readMetadata())

	apply(6, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 3)))
	reopened, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, reopened)
	require.NotEqual(t, first.GetBirthSequence(), reopened.GetBirthSequence())
	require.Equal(t, uint64(1), reopened.GetLiveVolumeCount())
}

func TestAccountTypeAdditionDefersConversionUntilNextWrite(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger, address = "reclassify", "clearing:one"
	apply := func(index uint64, proposal *raftcmdpb.Proposal) {
		t.Helper()
		result, err := machine.ApplyEntries(t.Context(), store,
			makeEntry(t, index, proposal))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}
	apply(1, makeProposal(1, createLedgerOrder(ledger)))
	apply(2, makeProposal(2, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10))))
	apply(3, makeProposal(3, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10))))
	key := domain.AccountKey{LedgerName: ledger, Account: address}
	before, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, before)
	require.Zero(t, before.GetLiveVolumeCount())

	typeOrder := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{
				AccountType: &commonpb.AccountType{Name: "clearing", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
			}},
		}},
	}}}
	proposal := makeProposal(4, typeOrder)
	apply(4, proposal)
	after, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, before, after)
	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	apply(5, makeProposal(5, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 5))))
	converted, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, converted)
	require.Equal(t, before.GetBirthSequence(), converted.GetBirthSequence())
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, converted.GetPersistence())
	apply(6, makeProposal(6, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 5))))
	closed, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
	volume, err = attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)
}

func TestAccountClosureAnnotatesUntouchedRetainedCells(t *testing.T) {
	t.Parallel()
	for _, trigger := range []string{"metadata", "drain", "final-chart"} {
		t.Run(trigger, func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			const ledger, address = "residual", "clearing:one"
			apply := func(index uint64, orders ...*raftcmdpb.Order) []*raftcmdpb.CreatedLogOrReference {
				t.Helper()
				proposal := makeProposal(index, orders...)
				// The shared fixture declares only uncolored posting cells. Add the
				// exact colored coverage used by this regression without reading cells.
				for _, order := range orders {
					for _, posting := range order.GetLedgerScoped().GetApply().GetCreateTransaction().GetPostings() {
						if posting.GetColor() == "" {
							continue
						}
						for _, account := range []string{posting.GetSource(), posting.GetDestination()} {
							key := domain.NewVolumeKey(ledger, account, posting.GetAsset(), posting.GetColor())
							volume, incarnation := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrVolume)
							proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, volume, incarnation)
						}
					}
				}
				proposal.ExecutionPlan.Attributes = uniqueTestPlans(proposal.GetExecutionPlan().GetAttributes())
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)

				return result.Results[0].Logs
			}
			apply(1, createLedgerOrder(ledger))
			colored := func(source, destination string, amount int64) *commonpb.Posting {
				posting := newPosting(source, destination, "EUR", amount)
				posting.Color = "RED"

				return posting
			}
			apply(2, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10), colored("world", address, 5)))
			apply(3, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10), colored(address, "world", 5)))
			chart := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: "clearing", Pattern: "clearing:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}}}},
			}}}
			metadata := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{
					Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}}, Metadata: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")},
				}}}},
			}}}
			var logs []*raftcmdpb.CreatedLogOrReference
			if trigger == "final-chart" {
				logs = apply(4, metadata, chart)
			} else {
				apply(4, chart)
				if trigger == "drain" {
					apply(5, createTransactionOrder(ledger, true, newPosting("world", address, "GBP", 7)))
					logs = apply(6, createTransactionOrder(ledger, true, newPosting(address, "world", "GBP", 7)))
				} else {
					logs = apply(5, metadata)
				}
			}
			closing := logs[len(logs)-1].GetCreatedLog()
			persisted, err := query.ReadLogBySequence(t.Context(), store, closing.GetSequence())
			require.NoError(t, err)
			final := persisted.GetPayload().GetApply().GetLog()
			require.Equal(t, []string{address}, final.GetPurgedAccounts())
			if trigger == "drain" {
				require.Len(t, final.GetPurgedVolumes(), 1)
			} else {
				require.Empty(t, final.GetPurgedVolumes())
			}
			for _, asset := range []string{"USD", "EUR", "GBP"} {
				color := ""
				if asset == "EUR" {
					color = "RED"
				}
				row, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, asset, color).Bytes())
				require.NoError(t, err)
				require.Nil(t, row)
			}
			refundIndex := uint64(6)
			if trigger == "final-chart" {
				refundIndex = 5
			}
			if trigger == "drain" {
				refundIndex = 7
			}
			apply(refundIndex, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 3)))
			reopened, err := attrs.AccountIncarnation.Get(store, domain.AccountKey{LedgerName: ledger, Account: address}.Bytes())
			require.NoError(t, err)
			require.NotNil(t, reopened)
			require.Equal(t, uint64(1), reopened.GetVolumeCount())
			require.Equal(t, uint64(1), reopened.GetLiveVolumeCount())
		})
	}
}

func TestEphemeralLifetimeSurvivesIntermediateZeroWithinOrder(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger, address = "order-boundary", "ephemeral:one"
	apply := func(index uint64, orders ...*raftcmdpb.Order) {
		t.Helper()
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}
	apply(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
		"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	}))
	apply(2, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10)))
	key := domain.AccountKey{LedgerName: ledger, Account: address}
	before, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	apply(3, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10), newPosting("world", address, "USD", 3)))
	after, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, before.GetBirthSequence(), after.GetBirthSequence())
	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, uint64(13), volume.GetInput().ToBigInt().Uint64())
	require.Equal(t, uint64(10), volume.GetOutput().ToBigInt().Uint64())
}

func TestEphemeralUnpublishedCellPurge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                               string
		heldAsset, refundOther, zeroAmount bool
	}{
		{name: "new lifetime closes"},
		{name: "refund starts another asset", refundOther: true},
		{name: "zero amount with held asset", heldAsset: true, zeroAmount: true},
		{name: "fund and drain with held asset", heldAsset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			machine.sentinelMode = true
			machine.sentinel = dal.NewSentinelFactory(store, true)
			const ledger, address = "unpublished", "ephemeral:one"
			apply := func(index uint64, orders ...*raftcmdpb.Order) {
				t.Helper()
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
			}
			apply(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
				"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
			}))
			index := uint64(2)
			if tc.heldAsset {
				apply(index, createTransactionOrder(ledger, true, newPosting("world", address, "EUR", 1)))
				index++
			}
			if tc.zeroAmount {
				apply(index, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 0)))
			} else {
				orders := []*raftcmdpb.Order{createTransactionOrder(ledger, true, newPosting("world", address, "USD", 1)), createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 1))}
				if tc.refundOther {
					orders = append(orders, createTransactionOrder(ledger, true, newPosting("world", address, "EUR", 1)))
				}
				apply(index, orders...)
			}
			cell, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
			require.NoError(t, err)
			require.Nil(t, cell)
			row, err := attrs.AccountIncarnation.Get(store, (domain.AccountKey{LedgerName: ledger, Account: address}).Bytes())
			require.NoError(t, err)
			if tc.heldAsset || tc.refundOther {
				require.NotNil(t, row)
				require.Equal(t, uint64(1), row.GetVolumeCount())
			} else {
				require.Nil(t, row)
			}
		})
	}
}

func TestMixedEphemeralVolumeAnnotationsRemainSorted(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	const ledger = "mixed-annotations"
	apply := func(index uint64, orders ...*raftcmdpb.Order) []*raftcmdpb.CreatedLogOrReference {
		t.Helper()
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)

		return result.Results[0].Logs
	}
	apply(1, createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
		"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		"normal":    {Name: "normal", Pattern: "a", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL},
	}))
	logs := apply(2, createTransactionOrder(ledger, true, newPosting("world", "ephemeral:one", "USD", 1), newPosting("world", "a", "USD", 1)))
	cells := logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetNewKeptVolumes()
	require.Len(t, cells, 3)
	require.Equal(t, []string{"a", "ephemeral:one", "world"}, []string{cells[0].GetAccount(), cells[1].GetAccount(), cells[2].GetAccount()})
}
