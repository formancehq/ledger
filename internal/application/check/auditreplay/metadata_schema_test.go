package auditreplay

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAuditReplayMetadataFieldsBindIndexesInProposalOrder(t *testing.T) {
	t.Parallel()

	const ledger = "ledger"
	const field = "score"
	const account = commonpb.TargetType_TARGET_TYPE_ACCOUNT
	const transaction = commonpb.TargetType_TARGET_TYPE_TRANSACTION
	const ledgerTarget = commonpb.TargetType_TARGET_TYPE_LEDGER
	replayer, err := New(t.Context(), logging.Testing(), "test", DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	create := createLedgerOrder(ledger)
	create.GetLedgerScoped().GetCreateLedger().InitialSchema = []*commonpb.SetMetadataFieldTypeCommand{
		{TargetType: account, Key: field, Type: commonpb.MetadataType_METADATA_TYPE_STRING},
		{TargetType: transaction, Key: field, Type: commonpb.MetadataType_METADATA_TYPE_UINT64},
		{TargetType: ledgerTarget, Key: field, Type: commonpb.MetadataType_METADATA_TYPE_BOOL},
	}
	apply := func(operation *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: operation},
		}}}
	}
	createIndex := func(target commonpb.TargetType) *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{
			CreateIndex: &raftcmdpb.CreateIndexOrder{Id: indexes.MetadataID(target, field)},
		}})
	}
	drop := func() *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DropIndex{
			DropIndex: &raftcmdpb.DropIndexOrder{Id: indexes.MetadataID(account, field)},
		}})
	}
	set := apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_SetMetadataFieldType{
		SetMetadataFieldType: &raftcmdpb.SetMetadataFieldTypeOrder{TargetType: account, Key: field, Type: commonpb.MetadataType_METADATA_TYPE_INT64},
	}})
	remove := func() *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType{
			RemoveMetadataFieldType: &raftcmdpb.RemoveMetadataFieldTypeOrder{TargetType: account, Key: field},
		}})
	}
	bound := func(log *commonpb.Log, want commonpb.MetadataType) {
		t.Helper()
		index := log.GetPayload().GetApply().GetLog().GetData().GetCreateIndex()
		require.True(t, index.GetBoundTypeDeclared())
		require.Equal(t, want, index.GetBoundType())
	}

	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{create, createIndex(account), createIndex(transaction)})
	require.NoError(t, err)
	require.Len(t, logs, 3)
	bound(logs[1], commonpb.MetadataType_METADATA_TYPE_STRING)
	bound(logs[2], commonpb.MetadataType_METADATA_TYPE_UINT64)

	logs, err = replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{set, drop(), createIndex(account)})
	require.NoError(t, err)
	require.Len(t, logs, 3)
	bound(logs[2], commonpb.MetadataType_METADATA_TYPE_INT64)

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{remove(), createIndex(account)})
	var missing *domain.ErrMetadataFieldNotInSchema
	require.ErrorAs(t, err, &missing)
	logs, err = replayer.Replay(&commonpb.Timestamp{Data: 4}, []*raftcmdpb.Order{drop(), createIndex(account)})
	require.NoError(t, err)
	require.Len(t, logs, 2)
	bound(logs[1], commonpb.MetadataType_METADATA_TYPE_INT64)
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 5}, []*raftcmdpb.Order{remove()})
	require.NoError(t, err)

	result, err := replayer.Finish(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, result.Close()) }()
	shell, err := attributes.New().Ledger.Get(result.Reader(), []byte(ledger))
	require.NoError(t, err)
	require.Equal(t, ledger, shell.GetName())
	require.Nil(t, shell.GetMetadataSchema())
	got := make(map[commonpb.TargetType]commonpb.MetadataType)
	for _, target := range []commonpb.TargetType{account, transaction, ledgerTarget} {
		require.NoError(t, VisitMetadataFields(t.Context(), result.Reader(), ledger, target, func(key string, definition *commonpb.MetadataFieldSchema) {
			require.Equal(t, field, key)
			got[target] = definition.GetType()
		}))
	}
	require.Equal(t, map[commonpb.TargetType]commonpb.MetadataType{
		transaction:  commonpb.MetadataType_METADATA_TYPE_UINT64,
		ledgerTarget: commonpb.MetadataType_METADATA_TYPE_BOOL,
	}, got)
}
