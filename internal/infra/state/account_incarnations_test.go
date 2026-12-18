package state

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestEphemeralIncarnationSurvivesPartialVolumePurgeAndReopens(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 400})
	key := domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:one"}
	b.Derived.AccountIncarnations.Put(key, &commonpb.AccountIncarnation{
		Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
		InsertedAt:  &commonpb.Timestamp{Data: 300}, UpdatedAt: &commonpb.Timestamp{Data: 400}, VolumeCount: 2, LiveVolumeCount: 2,
	})
	old := kv.Some(&raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1)})
	usd := domain.NewVolumeKey(key.LedgerName, key.Account, "USD", "")
	eur := domain.NewVolumeKey(key.LedgerName, key.Account, "EUR", "")
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{purged: []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{{Key: usd, Old: old}}}))
	row, err := b.Derived.AccountIncarnations.Get(key)
	require.NoError(t, err)
	require.Equal(t, uint64(1), row.GetVolumeCount())
	require.Equal(t, uint64(1), row.GetLiveVolumeCount())
	require.Equal(t, uint64(300), row.GetInsertedAt().GetData())
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{purged: []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{{Key: eur, Old: old}}}))
	_, err = b.Derived.AccountIncarnations.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	b.Reset(&commonpb.Timestamp{Data: 600})
	b.Derived.AccountIncarnations.Put(key, &commonpb.AccountIncarnation{
		Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
		InsertedAt:  &commonpb.Timestamp{Data: 600}, UpdatedAt: &commonpb.Timestamp{Data: 600},
	})
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{kept: []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{{Key: usd, New: &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1)}}}}))
	row, err = b.Derived.AccountIncarnations.Get(key)
	require.NoError(t, err)
	require.Equal(t, uint64(1), row.GetVolumeCount())
	require.Equal(t, uint64(1), row.GetLiveVolumeCount())
	require.Equal(t, uint64(600), row.GetInsertedAt().GetData())
}

func TestMetadataOnlyEphemeralIncarnationClosesAtProposalEnd(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	key := domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:metadata"}
	b.Derived.AccountIncarnations.Put(key, &commonpb.AccountIncarnation{
		Persistence:   commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
		BirthSequence: 10,
	})
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{}))
	_, err := b.Derived.AccountIncarnations.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestNormalZeroVolumeRetainsRow(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	key := domain.AccountKey{LedgerName: "ledger", Account: "account:one"}
	b.Derived.AccountIncarnations.Put(key, &commonpb.AccountIncarnation{
		Persistence:     commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL,
		BirthSequence:   10,
		VolumeCount:     1,
		LiveVolumeCount: 1,
	})
	volume := domain.NewVolumeKey(key.LedgerName, key.Account, "USD/2", "RED")
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{kept: []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{{
		Key: volume, Old: kv.Some(&raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1)}), New: &raftcmdpb.VolumePair{},
	}}}))
	row, err := b.Derived.AccountIncarnations.Get(key)
	require.NoError(t, err)
	require.Equal(t, uint64(1), row.GetVolumeCount())
	require.Zero(t, row.GetLiveVolumeCount())
}

func TestEnsureAccountIncarnationsCreatesOnePerPersistentAccount(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	account := domain.AccountKey{LedgerName: "ledger", Account: "normal:one"}
	for _, asset := range []string{"USD/2", "EUR/2"} {
		b.Derived.Volumes.Put(domain.NewVolumeKey(account.LedgerName, account.Account, asset, ""), &raftcmdpb.VolumePair{})
	}
	ephemeral := domain.AccountKey{LedgerName: account.LedgerName, Account: "ephemeral:one"}
	b.Derived.Volumes.Put(domain.NewVolumeKey(ephemeral.LedgerName, ephemeral.Account, "USD/2", ""), &raftcmdpb.VolumePair{})
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{
		Name: account.LedgerName,
		AccountTypes: map[string]*commonpb.AccountType{
			"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		},
	})
	id, _ := attributes.MakeKey(account.Bytes())
	ephemeralID, _ := attributes.MakeKey(ephemeral.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
		declareTestPlan(ephemeralID, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	require.Len(t, b.Derived.AccountIncarnations.DirtyValues(), 2)
	ephemeralRow, err := b.Derived.AccountIncarnations.Get(ephemeral)
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, ephemeralRow.GetPersistence())
	incarnation, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, uint64(100), incarnation.GetInsertedAt().GetData())
	require.Equal(t, uint64(100), incarnation.GetUpdatedAt().GetData())
	require.Equal(t, uint64(1), incarnation.GetBirthSequence())
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	require.Len(t, b.Derived.AccountIncarnations.DirtyValues(), 2)

	updates, deletions, err := b.Derived.AccountIncarnations.Merge()
	require.NoError(t, err)
	require.Empty(t, deletions)
	batch := store.OpenWriteSession()
	require.NoError(t, mergeSimpleWithCache(attrs.AccountIncarnation, batch, 0, dal.SubAttrAccountIncarnation, updates))
	require.NoError(t, batch.Commit())

	b.Reset(&commonpb.Timestamp{Data: 200})
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
	b.Derived.Volumes.Put(domain.NewVolumeKey(account.LedgerName, account.Account, "GBP/2", ""), &raftcmdpb.VolumePair{})
	factory = NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 43)
	scope, err = factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	updated, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, uint64(100), updated.GetInsertedAt().GetData())
	require.Equal(t, uint64(200), updated.GetUpdatedAt().GetData())
	require.Equal(t, uint64(1), updated.GetBirthSequence())
	updates, deletions, err = b.Derived.AccountIncarnations.Merge()
	require.NoError(t, err)
	require.Empty(t, deletions)
	batch = store.OpenWriteSession()
	require.NoError(t, mergeSimpleWithCache(attrs.AccountIncarnation, batch, 0, dal.SubAttrAccountIncarnation, updates))
	require.NoError(t, batch.Commit())

	machine.Registry.Cache.AccountIncarnations.Rotate()
	machine.Registry.Cache.AccountIncarnations.Rotate()
	_, inCache := machine.Registry.Cache.AccountIncarnations.Get(id)
	require.False(t, inCache)
	persisted, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.Equal(t, uint64(100), persisted.GetInsertedAt().GetData())
	require.Equal(t, uint64(200), persisted.GetUpdatedAt().GetData())
}

func TestEnsureAccountIncarnationsOpensMetadataOnlyNormalAccount(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	account := domain.AccountKey{LedgerName: "ledger", Account: "normal:metadata-only"}
	b.Derived.AccountMetadata.Put(domain.MetadataKey{AccountKey: account, Key: "owner"}, commonpb.NewStringValue("alice"))
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
	id, _ := attributes.MakeKey(account.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	incarnation, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, incarnation.GetPersistence())
	require.Equal(t, uint64(100), incarnation.GetInsertedAt().GetData())
	require.Equal(t, uint64(100), incarnation.GetUpdatedAt().GetData())
}

func TestEnsureAccountIncarnationsIncludesWorld(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	account := domain.AccountKey{LedgerName: "ledger", Account: "world"}
	b.Derived.Volumes.Put(domain.NewVolumeKey(account.LedgerName, account.Account, "USD/2", ""), &raftcmdpb.VolumePair{})
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
	id, _ := attributes.MakeKey(account.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	incarnation, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, uint64(100), incarnation.GetInsertedAt().GetData())
	require.Equal(t, uint64(100), incarnation.GetUpdatedAt().GetData())
}

func TestEnsureAccountIncarnationsUpdatesOnMetadataDeletion(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	account := domain.AccountKey{LedgerName: "ledger", Account: "normal:one"}
	key := domain.MetadataKey{AccountKey: account, Key: "owner"}
	b.Derived.AccountMetadata.Delete(key)
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
	id, tag := attributes.MakeKey(account.Bytes())
	machine.Registry.Cache.AccountIncarnations.Put(id, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: tag,
		Data: &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL,
			InsertedAt:  &commonpb.Timestamp{Data: 100},
			UpdatedAt:   &commonpb.Timestamp{Data: 100},
		},
	})
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 43)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	updated, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, uint64(100), updated.GetInsertedAt().GetData())
	require.Equal(t, uint64(200), updated.GetUpdatedAt().GetData())
}

func TestEnsureAccountIncarnationsRetainsReclassifiedTransientOnLastVolumePurge(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	account := domain.AccountKey{LedgerName: "ledger", Account: "transient:one"}
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName, AccountTypes: map[string]*commonpb.AccountType{
		"transient": {Name: "transient", Pattern: "transient:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	}})
	id, tag := attributes.MakeKey(account.Bytes())
	machine.Registry.Cache.AccountIncarnations.Put(id, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: tag,
		Data: &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL,
			InsertedAt:  &commonpb.Timestamp{Data: 100},
			UpdatedAt:   &commonpb.Timestamp{Data: 100},
			VolumeCount: 1,
		},
	})
	volume := domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "")
	b.Derived.Volumes.Delete(volume)
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	row, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, row.GetPersistence())
	require.Equal(t, uint64(100), row.GetInsertedAt().GetData())
	require.Equal(t, uint64(200), row.GetUpdatedAt().GetData())
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{purged: []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{Key: volume, Old: kv.Some(&raftcmdpb.VolumePair{})},
	}}))
	row, err = b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, uint64(0), row.GetVolumeCount())
	require.Equal(t, uint64(100), row.GetInsertedAt().GetData())
}

func TestEnsureAccountIncarnationsDoesNotOpenNativeTransient(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	account := domain.AccountKey{LedgerName: "ledger", Account: "transient:one"}
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName, AccountTypes: map[string]*commonpb.AccountType{
		"transient": {Name: "transient", Pattern: "transient:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	}})
	volume := domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "")
	b.Derived.Volumes.Put(volume, &raftcmdpb.VolumePair{})
	id, _ := attributes.MakeKey(account.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.accounts.ensureAccountIncarnations(scope, 1))
	_, err = b.Derived.AccountIncarnations.Get(account)
	require.ErrorIs(t, err, domain.ErrNotFound)
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{kept: []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{Key: volume},
	}}))
}

func TestEnsureAccountIncarnationsRequiresCoverageForTransient(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	transient := domain.AccountKey{LedgerName: "ledger", Account: "transient:one"}
	other := domain.AccountKey{LedgerName: "ledger", Account: "normal:other"}
	b.accounts.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: transient.LedgerName, AccountTypes: map[string]*commonpb.AccountType{
		"transient": {Name: "transient", Pattern: "transient:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	}})
	transientID, tag := attributes.MakeKey(transient.Bytes())
	machine.Registry.Cache.AccountIncarnations.Put(transientID, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: tag,
		Data: &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL,
			InsertedAt:  &commonpb.Timestamp{Data: 100}, UpdatedAt: &commonpb.Timestamp{Data: 100}, VolumeCount: 1,
		},
	})
	b.Derived.Volumes.Delete(domain.NewVolumeKey(transient.LedgerName, transient.Account, "USD", ""))
	b.Derived.Volumes.Put(domain.NewVolumeKey(other.LedgerName, other.Account, "USD", ""), &raftcmdpb.VolumePair{})
	otherID, _ := attributes.MakeKey(other.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(otherID, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.ErrorContains(t, b.accounts.ensureAccountIncarnations(scope, 1), "coverage")
}

func TestApplyProposalWorldIncarnationTracksMetadataWrites(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger = "world-metadata"
	created, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
	require.NoError(t, err)
	require.NoError(t, created.Results[0].Error)

	account := domain.AccountKey{LedgerName: ledger, Account: "world"}
	target := &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "world"}}}
	apply := func(index uint64, action *raftcmdpb.LedgerApplyOrder) {
		t.Helper()
		order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: action},
		}}}
		proposal := makeProposal(index, order)
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}

	apply(2, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{
		Target: target, Metadata: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")},
	}}})
	opened, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.NotNil(t, opened)
	require.Equal(t, opened.GetInsertedAt().GetData(), opened.GetUpdatedAt().GetData())

	apply(3, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
		Target: target, Key: "owner",
	}}})
	updated, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.NotNil(t, updated)
	require.Equal(t, opened.GetInsertedAt().GetData(), updated.GetInsertedAt().GetData())
	require.Greater(t, updated.GetUpdatedAt().GetData(), opened.GetUpdatedAt().GetData())
}

func TestApplyProposalRejectsMissingIncarnationCoverage(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTestMachine(t)
	const ledger = "missing-incarnation"
	created, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
	require.NoError(t, err)
	require.NoError(t, created.Results[0].Error)

	posting := &commonpb.Posting{
		Source: "world", Destination: "alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1),
	}
	proposal := makeProposal(2, createTransactionOrder(ledger, false, posting))
	proposal.ExecutionPlan.Attributes = slices.DeleteFunc(proposal.GetExecutionPlan().GetAttributes(), func(attr *raftcmdpb.AttributeCoverage) bool {
		return attr.GetAttrCode() == uint32(dal.SubAttrAccountIncarnation)
	})
	applied, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.Len(t, applied.Results, 1)
	result := applied.Results[0]
	var miss *ErrCoverageMiss
	require.ErrorAs(t, result.Error, &miss)
	require.Equal(t, "account_incarnations", miss.Attribute)
	require.False(t, result.AuditEntryWritten)
	require.Empty(t, result.Logs)
	key := domain.NewVolumeKey(ledger, "alice", "USD", "")
	volume, err := attrs.Volume.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)

	corrected := makeProposal(3, createTransactionOrder(ledger, false, posting))
	applied, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, corrected))
	require.NoError(t, err)
	require.Len(t, applied.Results, 1)
	require.NoError(t, applied.Results[0].Error)
	require.True(t, applied.Results[0].AuditEntryWritten)
	volume, err = attrs.Volume.Get(store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, uint64(1), volume.GetInput().ToBigInt().Uint64())
	incarnation, err := attrs.AccountIncarnation.Get(store, key.AccountKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, incarnation)
	require.Equal(t, uint64(1), incarnation.GetVolumeCount())
}

func TestClosedIncarnationAnnotatesAccount(t *testing.T) {
	t.Parallel()
	for _, draining := range []bool{false, true} {
		t.Run(fmt.Sprintf("draining=%t", draining), func(t *testing.T) {
			machine, _, _ := newTestMachine(t)
			b := machine.writeSet
			b.Reset(&commonpb.Timestamp{Data: 100})
			key := domain.AccountKey{LedgerName: "ledger", Account: "account:one"}
			live := uint64(0)
			part := volumePartitionResult{}
			if draining {
				live = 1
				part.purged = []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{{
					Key: domain.NewVolumeKey(key.LedgerName, key.Account, "USD", ""),
					Old: kv.Some(&raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(1)}),
				}}
			}
			b.Derived.AccountIncarnations.Put(key, &commonpb.AccountIncarnation{
				Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
				VolumeCount: 3, LiveVolumeCount: live,
			})
			require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(part))
			logs, err := b.accounts.annotateLogs(part, []*raftcmdpb.CreatedLogOrReference{{
				Type: &raftcmdpb.CreatedLogOrReference_CreatedLog{CreatedLog: &commonpb.Log{
					Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
						LedgerName: key.LedgerName, Log: &commonpb.LedgerLog{},
					}}},
				}},
			}}, b.volumes.Slots())
			require.NoError(t, err)
			require.Equal(t, []string{key.Account}, logs[0].GetPayload().GetApply().GetLog().GetPurgedAccounts())
		})
	}
}

func TestClosedIncarnationsAnnotateFinalLogPerLedger(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	for i, ledger := range []string{"first", "second", "first"} {
		b.Derived.AccountIncarnations.Put(domain.AccountKey{LedgerName: ledger, Account: fmt.Sprintf("account:%d", i)}, &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
			VolumeCount: uint64(i + 1),
		})
	}
	require.NoError(t, b.accounts.adjustIncarnationVolumeCounts(volumePartitionResult{}))
	var refs []*raftcmdpb.CreatedLogOrReference
	for _, ledger := range []string{"first", "second", "first"} {
		refs = append(refs, &raftcmdpb.CreatedLogOrReference{
			Type: &raftcmdpb.CreatedLogOrReference_CreatedLog{CreatedLog: &commonpb.Log{
				Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
					LedgerName: ledger, Log: &commonpb.LedgerLog{},
				}}},
			}},
		})
	}
	logs, err := b.accounts.annotateLogs(volumePartitionResult{}, refs, b.volumes.Slots())
	require.NoError(t, err)
	first := logs[0].GetPayload().GetApply().GetLog()
	require.Empty(t, first.GetPurgedAccounts())
	second := logs[1].GetPayload().GetApply().GetLog()
	require.Equal(t, []string{"account:1"}, second.GetPurgedAccounts())
	last := logs[2].GetPayload().GetApply().GetLog()
	require.Equal(t, []string{"account:0", "account:2"}, last.GetPurgedAccounts())
	b.Reset(&commonpb.Timestamp{Data: 200})
	require.Empty(t, b.accounts.closedAccounts)
	require.Equal(t, []string{"account:0", "account:2"}, last.GetPurgedAccounts(), "reset must not alter captured annotations")
}
