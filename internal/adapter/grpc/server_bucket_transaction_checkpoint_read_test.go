package grpc

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

const transactionCheckpointLedger = "transaction-checkpoint-routing"

// The live stores advance after the checkpoint: the first transaction changes
// and a second matching index row appears. Either half of a mixed store pair
// therefore produces an observably different historical response.
func newTransactionCheckpointReadFixture(t *testing.T) (*BucketServiceServerImpl, func() error) {
	t.Helper()
	attrs := attributes.New()
	writeTransaction := func(store *dal.Store, id, sequence uint64, label string) {
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveLedger(batch, transactionCheckpointLedger, &commonpb.LedgerInfo{Name: transactionCheckpointLedger}))
		_, err := attrs.Transaction.Set(batch, domain.TransactionKey{LedgerName: transactionCheckpointLedger, ID: id}.Bytes(), &commonpb.TransactionState{
			CreatedByLog: sequence, Timestamp: &commonpb.Timestamp{Data: 42}, Metadata: map[string]*commonpb.MetadataValue{"label": commonpb.NewStringValue(label)},
		})
		require.NoError(t, err)
		require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{
			Sequence: sequence,
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
				LedgerName: transactionCheckpointLedger,
				Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{
					Transaction: &commonpb.Transaction{Id: id, Timestamp: &commonpb.Timestamp{Data: 42}, Metadata: map[string]*commonpb.MetadataValue{"label": commonpb.NewStringValue(label)}},
				}}}},
			}}},
		}}))
		require.NoError(t, state.SetAppliedIndex(batch, sequence))
		require.NoError(t, batch.Commit())
	}
	timestampID := indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP)
	impl := newCheckpointGateFixture(t, func(store *dal.Store) {
		writeTransaction(store, 1, 1, "frozen")
		batch := store.OpenWriteSession()
		_, err := attrs.Index.Set(batch, indexes.KeyFor(transactionCheckpointLedger, timestampID).Bytes(), &commonpb.Index{
			Id: timestampID, Ledger: transactionCheckpointLedger, ForwardEncodingVersion: 1,
		})
		require.NoError(t, err)
		require.NoError(t, batch.Commit())
	})
	// Own this live store separately from the shared fixture so a test can
	// close it early and still run fixture cleanup exactly once.
	liveIndex, err := readstore.New(t.TempDir(), impl.logger, readstore.DefaultConfig())
	require.NoError(t, err)
	closeLiveIndex := sync.OnceValue(liveIndex.Close)
	t.Cleanup(func() { require.NoError(t, closeLiveIndex()) })
	impl.readStore = liveIndex
	writeIndex := func(id, progress uint64) {
		batch := impl.readStore.NewBatch()
		wb := readstore.NewWriteBatch()
		wb.Init(batch)
		require.NoError(t, wb.WriteTransactionTimestampIndex(dal.NewKeyBuilder(), transactionCheckpointLedger, 42, id))
		require.NoError(t, impl.readStore.WriteProgress(batch, progress))
		require.NoError(t, impl.readStore.WriteRaftProgress(batch, progress))
		require.NoError(t, impl.readStore.WriteIndexVersionState(batch, transactionCheckpointLedger, indexes.Canonical(timestampID), readstore.IndexVersionState{CurrentVersion: 1, HighWater: 1}))
		require.NoError(t, batch.Commit())
	}
	writeIndex(1, 1)
	// Replace the fixture's initially empty read-index checkpoint before any
	// reader opens it, preserving the main checkpoint's original horizon.
	readPath := impl.store.QueryCheckpointReadIndexDir(gateCheckpointID)
	require.NoError(t, os.RemoveAll(readPath))
	require.NoError(t, impl.readStore.CreateCheckpoint(readPath))
	require.NoError(t, dal.MarkCheckpointReady(readPath))
	metadataBatch := impl.store.OpenWriteSession()
	liveMetadata := map[string]*commonpb.MetadataValue{"label": commonpb.NewStringValue("live")}
	_, err = attrs.Transaction.Set(metadataBatch, domain.TransactionKey{LedgerName: transactionCheckpointLedger, ID: 1}.Bytes(), &commonpb.TransactionState{CreatedByLog: 1, Timestamp: &commonpb.Timestamp{Data: 42}, Metadata: liveMetadata})
	require.NoError(t, err)
	require.NoError(t, state.AppendLogs(metadataBatch, []*commonpb.Log{{
		Sequence: 2,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
			LedgerName: transactionCheckpointLedger,
			Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_SavedMetadata{SavedMetadata: &commonpb.SavedMetadata{
				Target: &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: 1}}, Metadata: liveMetadata,
			}}}},
		}}},
	}}))
	require.NoError(t, state.SetAppliedIndex(metadataBatch, 2))
	require.NoError(t, metadataBatch.Commit())
	writeTransaction(impl.store, 2, 3, "new")
	writeIndex(2, 3)
	impl.localCtrl = ctrl.NewDefaultController(nil, impl.store, impl.logger, attrs, impl.readStore, nil, noop.NewMeterProvider().Meter("test"), nil)
	impl.ctrl = impl.localCtrl

	return impl, closeLiveIndex
}

func TestGetTransactionUsesFrozenCheckpointState(t *testing.T) {
	t.Parallel()
	impl, _ := newTransactionCheckpointReadFixture(t)
	for _, tc := range []struct {
		name       string
		checkpoint uint64
		label      string
	}{
		{name: "checkpoint", checkpoint: gateCheckpointID, label: "frozen"},
		{name: "live", label: "live"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response, err := impl.GetTransaction(t.Context(), &servicepb.GetTransactionRequest{
				Ledger: transactionCheckpointLedger, TransactionId: 1, CheckpointId: tc.checkpoint,
			})
			require.NoError(t, err)
			require.Equal(t, tc.label, response.GetTransaction().GetMetadata()["label"].GetStringValue())
		})
	}
	_, err := impl.GetTransaction(t.Context(), &servicepb.GetTransactionRequest{
		Ledger: transactionCheckpointLedger, TransactionId: 2, CheckpointId: gateCheckpointID,
	})
	var notFound *commonpb.NotFoundError
	require.ErrorAs(t, err, &notFound, "transactions created after the checkpoint must remain absent")
}

func TestListTransactionsPairsFrozenIndexAndReleasesFailedStream(t *testing.T) {
	t.Parallel()
	impl, closeLiveIndex := newTransactionCheckpointReadFixture(t)
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
		Field: commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP,
		Cond:  &commonpb.UintCondition{Min: new(uint64(42)), Max: new(uint64(42))},
	}}}
	request := func(checkpoint uint64) *servicepb.ListTransactionsRequest {
		return &servicepb.ListTransactionsRequest{Ledger: transactionCheckpointLedger, Options: &commonpb.ListOptions{
			PageSize: 10, Reverse: true, Filter: filter, Read: &commonpb.ReadOptions{CheckpointId: checkpoint},
		}}
	}
	live := newFakeServerStream[commonpb.Transaction](t)
	require.NoError(t, impl.ListTransactions(request(0), live))
	require.Len(t, live.sent, 2)
	require.Equal(t, uint64(1), live.sent[0].GetId())
	require.Equal(t, "live", live.sent[0].GetMetadata()["label"].GetStringValue())
	require.Equal(t, uint64(2), live.sent[1].GetId())
	require.NoError(t, closeLiveIndex())
	// Historical reads must not reserve or sample the live projection. Its
	// database is closed while both checkpoint halves remain ready and valid.
	historical := newFakeServerStream[commonpb.Transaction](t)
	require.NoError(t, impl.ListTransactions(request(gateCheckpointID), historical))
	require.Len(t, historical.sent, 1)
	require.Equal(t, uint64(1), historical.sent[0].GetId())
	require.Equal(t, "frozen", historical.sent[0].GetMetadata()["label"].GetStringValue())

	failed := newFakeServerStream[commonpb.Transaction](t)
	failure := errors.New("transaction checkpoint consumer disconnected")
	failed.sendStop, failed.sendErr = 1, failure
	require.ErrorIs(t, impl.ListTransactions(request(gateCheckpointID), failed), failure)
	require.Len(t, failed.sent, 1, "the failure must occur after acquiring stores and reading a filtered row")
	require.NoError(t, impl.store.DeleteQueryCheckpointFiles(gateCheckpointID))
	_, err := os.Stat(filepath.Dir(impl.store.QueryCheckpointMainDir(gateCheckpointID)))
	require.ErrorIs(t, err, os.ErrNotExist, "failed delivery must release the checkpoint lease before the handler returns")
}
