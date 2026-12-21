package state

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestEnsureAccountIncarnationsOpensMetadataOnlyNormalAccount(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 100})
	account := domain.AccountKey{LedgerName: "ledger", Account: "normal:metadata-only"}
	b.Derived.AccountMetadata.Put(domain.MetadataKey{AccountKey: account, Key: "owner"}, commonpb.NewStringValue("alice"))
	b.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
	id, _ := attributes.MakeKey(account.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.ensureAccountIncarnations(scope))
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
	b.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
	id, _ := attributes.MakeKey(account.Bytes())
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.ensureAccountIncarnations(scope))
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
	b.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName})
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
	require.NoError(t, b.ensureAccountIncarnations(scope))
	updated, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, uint64(100), updated.GetInsertedAt().GetData())
	require.Equal(t, uint64(200), updated.GetUpdatedAt().GetData())
}

func TestEnsureAccountIncarnationsRetainsReclassifiedTransientDates(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	account := domain.AccountKey{LedgerName: "ledger", Account: "transient:one"}
	b.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName, AccountTypes: map[string]*commonpb.AccountType{
		"transient": {Name: "transient", Pattern: "transient:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	}})
	id, tag := attributes.MakeKey(account.Bytes())
	machine.Registry.Cache.AccountIncarnations.Put(id, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: tag,
		Data: &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL,
			InsertedAt:  &commonpb.Timestamp{Data: 100},
			UpdatedAt:   &commonpb.Timestamp{Data: 100},
		},
	})
	volume := domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "")
	b.Derived.Volumes.Delete(volume)
	factory := NewScopeFactory(b, &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		declareTestPlan(id, dal.SubAttrAccountIncarnation),
	}}, logging.FromContext(logging.TestingContext()), nil, 42)
	scope, err := factory.NewProposalScope()
	require.NoError(t, err)
	require.NoError(t, b.ensureAccountIncarnations(scope))
	row, err := b.Derived.AccountIncarnations.Get(account)
	require.NoError(t, err)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, row.GetPersistence())
	require.Equal(t, uint64(100), row.GetInsertedAt().GetData())
	require.Equal(t, uint64(200), row.GetUpdatedAt().GetData())
}

func TestEnsureAccountIncarnationsDoesNotOpenNativeTransient(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	account := domain.AccountKey{LedgerName: "ledger", Account: "transient:one"}
	b.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: account.LedgerName, AccountTypes: map[string]*commonpb.AccountType{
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
	require.NoError(t, b.ensureAccountIncarnations(scope))
	_, err = b.Derived.AccountIncarnations.Get(account)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestEnsureAccountIncarnationsRequiresCoverageForTransient(t *testing.T) {
	t.Parallel()
	machine, _, _ := newTestMachine(t)
	b := machine.writeSet
	b.Reset(&commonpb.Timestamp{Data: 200})
	transient := domain.AccountKey{LedgerName: "ledger", Account: "transient:one"}
	other := domain.AccountKey{LedgerName: "ledger", Account: "normal:other"}
	b.gatedLedgerTypes = gatedTypesFor(&commonpb.LedgerInfo{Name: transient.LedgerName, AccountTypes: map[string]*commonpb.AccountType{
		"transient": {Name: "transient", Pattern: "transient:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	}})
	transientID, tag := attributes.MakeKey(transient.Bytes())
	machine.Registry.Cache.AccountIncarnations.Put(transientID, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: tag,
		Data: &commonpb.AccountIncarnation{
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL,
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
	require.ErrorContains(t, b.ensureAccountIncarnations(scope), "coverage")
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
}
