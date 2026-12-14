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
			makeEntryWithAccountObservations(t, machine, index, makeProposal(index, orders...)))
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
			makeEntryWithAccountObservations(t, machine, index, proposal))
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
