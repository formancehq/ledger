package auditreplay

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAuditReplayTransactionFieldsSurviveRotationAndRollback(t *testing.T) {
	t.Parallel()
	config := DefaultConfig()
	config.RotationInterval = 1
	r, cache, err := newInDirectory(t.Context(), logging.Testing(), "audit-key", config, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })

	const ledger = "ledger"
	clock := uint64(0)
	replay := func(orders ...*raftcmdpb.Order) []*commonpb.Log {
		t.Helper()
		clock++
		logs, err := r.Replay(&commonpb.Timestamp{Data: clock}, orders)
		require.NoError(t, err)

		return logs
	}
	target := &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: 1}}
	save := func(field string) *raftcmdpb.Order {
		return replayTransactionApply(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
			AddMetadata: &raftcmdpb.SaveMetadataOrder{
				Target: target, Metadata: commonpb.MetadataFromGoMap(map[string]string{field: "value"}),
			},
		}})
	}
	remove := func(field string, skippable bool) *raftcmdpb.Order {
		op := &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
			DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{Target: target, Key: field},
		}}
		if skippable {
			op.SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND}
		}

		return replayTransactionApply(ledger, op)
	}

	replay(createLedgerOrder(ledger))
	logs := replay(replayTransactionApply(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
		CreateTransaction: &raftcmdpb.CreateTransactionOrder{
			Metadata: commonpb.MetadataFromGoMap(map[string]string{"initial": "value", "rollback": "keep"}),
			Postings: []*commonpb.Posting{replayMetadataPosting()},
		},
	}}), remove("initial", false), save("same-proposal"), remove("same-proposal", false), remove("same-proposal", true))
	require.Len(t, logs, 5)
	require.NotNil(t, logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetMetadata()["initial"])
	require.NotNil(t, logs[4].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())
	createdBy := logs[0].GetSequence()

	tx := domain.TransactionKey{LedgerName: ledger, ID: 1}
	txID, _ := attributes.NewKeyHasher().MakeKey(tx.Bytes())
	entry, found := cache.Transactions.Get(txID)
	require.True(t, found)
	require.Empty(t, entry.Data.GetMetadata(), "initial metadata must never enter the transaction cache")

	for i := range 12 {
		replay(save(fmt.Sprintf("field-%02d", i)))
	}
	// The last metadata-only mutation still needs existence but must
	// reload the bounded header after the earlier generation rotates out.
	advanceReplay(t, r, clock+1, "other-one", "other-two")
	clock += 2
	_, found = cache.Transactions.Get(txID)
	require.False(t, found, "the rotation fixture must evict the header")
	replay(remove("field-00", false))

	clock++
	_, err = r.Replay(&commonpb.Timestamp{Data: clock}, []*raftcmdpb.Order{
		remove("rollback", false), save("must-not-commit"), remove("missing", false),
	})
	var notFound *domain.ErrMetadataNotFound
	require.ErrorAs(t, err, &notFound)
	require.Equal(t, "missing", notFound.Key)
	// A rejected proposal cannot remove or add committed fields.
	replay(remove("rollback", false))
	logs = replay(remove("must-not-commit", true))
	require.NotNil(t, logs[0].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())

	reverted := replay(replayTransactionApply(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
		RevertTransaction: &raftcmdpb.RevertTransactionOrder{
			TransactionId: 1,
			Metadata:      commonpb.MetadataFromGoMap(map[string]string{"compensation": "value"}),
		},
	}}))[0]
	compensation := reverted.GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction()
	require.EqualValues(t, 2, compensation.GetId())

	result, err := r.Finish(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, result.Close()) })
	header, err := attributes.New().Transaction.Get(result.Reader(), tx.Bytes())
	require.NoError(t, err)
	require.NotNil(t, header)
	require.Empty(t, header.GetMetadata(), "the persisted scratch header must not accumulate fields")
	require.Equal(t, createdBy, header.GetCreatedByLog())
	require.Len(t, header.GetPostings(), 1)
	index := transactionMetadataIndex{scratch: result.Reader()}
	for i := range 12 {
		found, err := index.HasTransactionMetadata(tx, createdBy, fmt.Sprintf("field-%02d", i))
		require.NoError(t, err)
		require.Equal(t, i != 0, found)
	}
	for _, field := range []string{"initial", "rollback", "same-proposal", "must-not-commit"} {
		found, err := index.HasTransactionMetadata(tx, createdBy, field)
		require.NoError(t, err)
		require.False(t, found, field)
	}
	found, err = index.HasTransactionMetadata(domain.TransactionKey{LedgerName: ledger, ID: compensation.GetId()}, reverted.GetSequence(), "compensation")
	require.NoError(t, err)
	require.True(t, found, "the compensating transaction must own its metadata fields")
	require.EqualValues(t, 2, header.GetRevertedByTransaction())
}

func replayTransactionApply(ledger string, op *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: op}},
	}}
}

func replayMetadataPosting() *commonpb.Posting {
	return &commonpb.Posting{
		Source: "world", Destination: "users:alice",
		Asset: "USD", Amount: commonpb.NewUint256FromUint64(5),
	}
}

func TestAuditReplayMirrorTransactionFieldsUseCurrentCreation(t *testing.T) {
	t.Parallel()
	r, err := New(t.Context(), logging.Testing(), "audit-key", DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })

	const ledger = "mirror"
	createLedger := createLedgerOrder(ledger)
	createLedger.GetLedgerScoped().GetCreateLedger().Mode = commonpb.LedgerMode_LEDGER_MODE_MIRROR
	tx := domain.TransactionKey{LedgerName: ledger, ID: 1}
	other := domain.TransactionKey{LedgerName: ledger, ID: 2}

	create := func(v2, id uint64, field string) *raftcmdpb.Order {
		return replayMirrorEntry(ledger, &raftcmdpb.MirrorLogEntry{
			V2LogId: v2, Date: &commonpb.Timestamp{Data: v2},
			Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{
				TransactionId: id, Postings: []*commonpb.Posting{replayMetadataPosting()},
				Metadata: commonpb.MetadataFromGoMap(map[string]string{field: "value"}),
			}},
		})
	}
	save := func(v2, id uint64, field string) *raftcmdpb.Order {
		return replayMirrorEntry(ledger, &raftcmdpb.MirrorLogEntry{
			V2LogId: v2,
			Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{
				Target:   &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: id}},
				Metadata: commonpb.MetadataFromGoMap(map[string]string{field: "value"}),
			}},
		})
	}
	remove := replayMirrorEntry(ledger, &raftcmdpb.MirrorLogEntry{
		V2LogId: 6,
		Data: &raftcmdpb.MirrorLogEntry_DeletedMetadata{DeletedMetadata: &raftcmdpb.MirrorDeletedMetadata{
			Target: &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: 1}}, Key: "deleted",
		}},
	})
	_, err = r.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{createLedger})
	require.NoError(t, err)
	logs, err := r.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{
		create(1, 1, "old"), save(2, 2, "without-owner"), create(3, 2, "other"),
		create(4, 1, "new"), save(5, 1, "deleted"), remove,
	})
	require.NoError(t, err)
	require.Len(t, logs, 6)
	newVersion, otherVersion := logs[3].GetSequence(), logs[2].GetSequence()
	result, err := r.Finish(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, result.Close()) })

	header, err := attributes.New().Transaction.Get(result.Reader(), tx.Bytes())
	require.NoError(t, err)
	require.Equal(t, newVersion, header.GetCreatedByLog())
	require.Empty(t, header.GetMetadata())
	index := transactionMetadataIndex{scratch: result.Reader()}
	for _, field := range []string{"old", "new", "deleted"} {
		found, err := index.HasTransactionMetadata(tx, newVersion, field)
		require.NoError(t, err)
		require.Equal(t, field == "new", found, field)
	}
	found, err := index.HasTransactionMetadata(other, otherVersion, "without-owner")
	require.NoError(t, err)
	require.False(t, found)
}

func replayMirrorEntry(ledger string, entry *raftcmdpb.MirrorLogEntry) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
				MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: entry},
			},
		},
	}}
}
