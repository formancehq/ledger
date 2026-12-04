package processing

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// TestScriptAccountMetadataDeletions pins the logged deletion set: keys are
// sorted, and a key this transaction also sets is not deleted.
func TestScriptAccountMetadataDeletions(t *testing.T) {
	t.Parallel()

	deleted := map[string]map[string]struct{}{
		"users:001": {"c": {}, "a": {}, "b": {}},
		"users:002": {"kept-by-caller": {}},
	}
	accountMetadata := map[string]*commonpb.MetadataMap{
		"users:001": {Values: map[string]*commonpb.MetadataValue{"b": commonpb.NewStringValue("caller")}},
		"users:002": {Values: map[string]*commonpb.MetadataValue{"kept-by-caller": commonpb.NewStringValue("caller")}},
	}

	require.Equal(t, map[string]*commonpb.MetadataKeys{
		"users:001": {Keys: []string{"a", "c"}},
	}, scriptAccountMetadataDeletions(deleted, accountMetadata))

	require.Nil(t, scriptAccountMetadataDeletions(nil, accountMetadata))
}

// TestProcessMetadataOnly_AppliesScriptDeletions pins the metadata-only path
// for a script that only deletes account metadata: the keys are deleted, the
// log records them, and the execution is not an empty transaction.
func TestProcessMetadataOnly_AppliesScriptDeletions(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	scope := NewMockScope(ctrl)
	expectDefaultMetadataLimits(scope)
	metadata, _ := stubsFor(scope).accountMetadataStubFor(scope)
	metadata.expectDelete(t, domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "test-ledger", Account: "users:001"},
		Key:        "tier",
	})

	payload, err := processMetadataOnly("test-ledger", &raftcmdpb.ExecuteNumscriptOrder{}, &produceResult{
		AccountsMetadataDeleted: map[string]map[string]struct{}{"users:001": {"tier": {}}},
	}, &Context{Scope: scope, LedgerInfo: (&commonpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader()})
	require.Nil(t, err)

	updated := payload.GetAccountMetadataUpdated()
	require.NotNil(t, updated)
	require.Empty(t, updated.GetAccountMetadata())
	require.Equal(t, map[string]*commonpb.MetadataKeys{
		"users:001": {Keys: []string{"tier"}},
	}, updated.GetDeletedAccountMetadata())
}

// TestProcessMetadataOnly_NoEffectIsEmpty pins that a result with no
// account-metadata write and no deletion stays an empty transaction.
func TestProcessMetadataOnly_NoEffectIsEmpty(t *testing.T) {
	t.Parallel()

	_, err := processMetadataOnly("test-ledger", &raftcmdpb.ExecuteNumscriptOrder{}, &produceResult{}, &Context{})
	require.ErrorIs(t, err, domain.ErrEmptyTransaction)
}

// TestScriptDeletedAccountMetadata pins how the producer reads the library's
// deletions: grouped by account, with key validation, and failing loudly when
// a key is reported as both set and deleted.
func TestScriptDeletedAccountMetadata(t *testing.T) {
	t.Parallel()

	accountsMeta := map[string]map[string]*commonpb.MetadataValue{
		"users:001": {"set": commonpb.NewStringValue("v")},
	}

	deleted, err := scriptDeletedAccountMetadata([]numscript.AccountMetadataDeletion{
		{Account: "users:001", Key: "a"},
		{Account: "users:001", Key: "b"},
		{Account: "users:002", Key: "set"},
	}, accountsMeta)
	require.Nil(t, err)
	require.Equal(t, map[string]map[string]struct{}{
		"users:001": {"a": {}, "b": {}},
		"users:002": {"set": {}},
	}, deleted)

	deleted, err = scriptDeletedAccountMetadata(nil, accountsMeta)
	require.Nil(t, err)
	require.Nil(t, deleted)

	_, err = scriptDeletedAccountMetadata([]numscript.AccountMetadataDeletion{{Account: "users:001", Key: ""}}, accountsMeta)
	var validation *domain.ErrAccountValidation
	require.ErrorAs(t, err, &validation)
	require.Equal(t, "users:001", validation.Account)

	_, err = scriptDeletedAccountMetadata([]numscript.AccountMetadataDeletion{{Account: "users:001", Key: "set"}}, accountsMeta)
	var runtime *domain.ErrNumscriptRuntime
	require.ErrorAs(t, err, &runtime)
	require.Contains(t, runtime.Detail, "both set and deleted")
}
