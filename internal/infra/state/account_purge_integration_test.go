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
	beforeClose := readMetadata()
	require.Len(t, beforeClose, 1)
	closedRaw, err := beforeClose[0].Value.MarshalVT()
	require.NoError(t, err)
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

	// Exercise a late seed carrying the closed birth when neither cache
	// generation has the child's canonical slot. The live owner stays covered.
	machine.Registry.Cache.AccountMetadata.Rotate()
	machine.Registry.Cache.AccountMetadata.Rotate()
	meta := domain.MetadataKey{AccountKey: key, Key: "owner"}
	id := attributes.KeyIdentity(meta.Bytes())
	_, found := machine.Registry.Cache.AccountMetadata.Get(id.ID)
	require.False(t, found)
	seed, owner := declareAccountTestPlan(key, meta.Bytes(), dal.SubAttrMetadata)
	seed.Value = &raftcmdpb.AttributeValue{RawValue: closedRaw, BirthSequence: first.GetBirthSequence()}
	plan := &raftcmdpb.ExecutionPlan{
		LastPersistedIndex: machine.Registry.Cache.BaseIndex.Gen0,
		Attributes:         []*raftcmdpb.AttributeCoverage{seed, owner},
	}
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, machine.Preload(plan, batch, 0))

	scope, err := NewScopeFactory(NewWriteSet(machine), plan, machine.logger, machine.preloadMissCounter, 6).NewProposalScope()
	require.NoError(t, err)
	_, err = scope.AccountMetadata().Get(meta)
	require.ErrorIs(t, err, domain.ErrNotFound)

	current := commonpb.NewStringValue("new owner")
	currentRaw, err := current.MarshalVT()
	require.NoError(t, err)
	late := seed.GetValue()
	seed.Value = &raftcmdpb.AttributeValue{RawValue: currentRaw, BirthSequence: reopened.GetBirthSequence()}
	require.NoError(t, machine.Preload(plan, batch, 0))
	seed.Value = late
	require.NoError(t, machine.Preload(plan, batch, 0))
	value, err := scope.AccountMetadata().Get(meta)
	require.NoError(t, err)
	require.Equal(t, current, value.Mutate())
	cache := machine.Registry.Cache.AccountMetadata
	for _, entryAt := range []func(attributes.U128) (attributes.Entry[*raftcmdpb.AccountMetadataValue], bool){cache.Gen0().Get, cache.Gen1().Get} {
		entry, found := entryAt(id.ID)
		require.True(t, found)
		require.NotNil(t, entry.Data.BirthSequence)
		require.Equal(t, reopened.GetBirthSequence(), entry.Data.GetBirthSequence())
		require.Equal(t, current, entry.Data.GetPayload())
	}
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

func TestEphemeralAccountClosesAndReopensBetweenOrders(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger, address = "order-lifetime", "ephemeral:a"
	types := map[string]*commonpb.AccountType{
		"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	}
	apply := func(index uint64, orders ...*raftcmdpb.Order) []*raftcmdpb.CreatedLogOrReference {
		t.Helper()
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)

		return result.Results[0].Logs
	}

	apply(1, createLedgerOrderWithAccountTypes(ledger, types))
	apply(2, createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10)))
	key := domain.AccountKey{LedgerName: ledger, Account: address}
	first, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, first)

	logs := apply(3,
		createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)),
		createTransactionOrder(ledger, true, newPosting("world", address, "USD", 3)),
	)
	reopened, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, reopened)

	closing := logs[0].GetCreatedLog()
	refunding := logs[1].GetCreatedLog()
	require.Equal(t, []string{address}, closing.GetPayload().GetApply().GetLog().GetPurgedAccounts())
	require.Empty(t, refunding.GetPayload().GetApply().GetLog().GetPurgedAccounts())
	require.Greater(t, reopened.GetBirthSequence(), first.GetBirthSequence())
	require.Equal(t, refunding.GetSequence(), reopened.GetBirthSequence())

	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "3", volume.GetInput().ToBigInt().String())
	require.Zero(t, volume.GetOutput().ToBigInt().Sign())
}

func TestEphemeralCellKeepsOrderCumulativeWhileAnotherCellIsLive(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger, address = "held-lifetime", "ephemeral:a"
	types := map[string]*commonpb.AccountType{
		"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	}
	apply := func(index uint64, orders ...*raftcmdpb.Order) []*raftcmdpb.CreatedLogOrReference {
		t.Helper()
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, makeProposal(index, orders...)))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)

		return result.Results[0].Logs
	}
	apply(1, createLedgerOrderWithAccountTypes(ledger, types))
	apply(2, createTransactionOrder(ledger, true,
		newPosting("world", address, "USD", 10), newPosting("world", address, "EUR", 1)))
	key := domain.AccountKey{LedgerName: ledger, Account: address}
	first, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, first)
	logs := apply(3,
		createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)),
		createTransactionOrder(ledger, true, newPosting("world", address, "USD", 3)),
	)
	for _, log := range logs {
		require.Empty(t, log.GetCreatedLog().GetPayload().GetApply().GetLog().GetPurgedAccounts())
	}
	current, err := attrs.AccountIncarnation.Get(store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, current)
	require.Equal(t, first.GetBirthSequence(), current.GetBirthSequence())
	pair, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, address, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, pair)
	require.Equal(t, "13", pair.GetInput().ToBigInt().String())
	require.Equal(t, "10", pair.GetOutput().ToBigInt().String())
}
