package ctrl

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// A complement is the sharp cross-store consistency probe: if the primary
// snapshot sees a transaction while the independently taken index snapshot
// does not see its timestamp row, NOT(timestamp) manufactures a result that
// never existed at one serial point. Exercise the real controller path with
// the two stores deliberately at different horizons so a separate lag sample
// cannot race the read it purports to validate.
func TestListTransactions_AlignsComplementWithPrimaryHorizon(t *testing.T) {
	t.Parallel()

	const (
		ledger = "alignment"
		txID   = uint64(1)
		logSeq = uint64(1)
	)

	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store := newCtrlTestStore(t)
	attrs := attributes.New()

	seedCreatedTransaction(t, store, attrs, ledger, txID, logSeq, &ledgerpb.Transaction{Id: txID})

	timestampID := indexes.TxBuiltinID(ledgerpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP)
	mainBatch := store.OpenWriteSession()
	_, err := attrs.Index.Set(mainBatch, indexes.KeyFor(ledger, timestampID).Bytes(), &ledgerpb.Index{
		Id:                     timestampID,
		Ledger:                 ledger,
		ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, state.SetAppliedIndex(mainBatch, logSeq))
	require.NoError(t, mainBatch.Commit())

	rs, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rs.Close() })
	readyBatch := rs.NewBatch()
	require.NoError(t, rs.WriteIndexVersionState(readyBatch, ledger, indexes.Canonical(timestampID), readstore.IndexVersionState{
		CurrentVersion: 1,
		HighWater:      1,
	}))
	require.NoError(t, readyBatch.Commit())

	ctrl := NewDefaultController(nil, store, logger, attrs, rs, nil, meter, nil)
	notTimestamp := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{
		Filter: &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{
			BuiltinUint: &commonpb.BuiltinUintCondition{
				Field: commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP,
				Cond:  &commonpb.UintCondition{Min: new(uint64), Max: new(uint64)},
			},
		}},
	}}}
	*notTimestamp.GetNot().GetFilter().GetBuiltinUint().GetCond().Max = math.MaxUint64

	// The primary handle contains logSeq, but the projection cursor is still
	// zero and the timestamp row is absent. The same request must wait rather
	// than compile a complement over those torn views.
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	unexpected, err := ctrl.ListTransactions(ctx, ledger, 100, nil, notTimestamp, false)
	if unexpected != nil {
		require.NoError(t, unexpected.Close())
	}
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Fold the missing row and advance progress in one atomic batch, matching
	// the index builder's publication order. The complement is now decidable
	// at the primary horizon and must be empty.
	indexBatch := rs.NewBatch()
	wb := readstore.NewWriteBatch()
	wb.Init(indexBatch)
	require.NoError(t, wb.WriteTransactionTimestampIndex(dal.NewKeyBuilder(), ledger, 42, txID))
	require.NoError(t, rs.WriteProgress(indexBatch, logSeq))
	require.NoError(t, rs.WriteRaftProgress(indexBatch, logSeq))
	require.NoError(t, indexBatch.Commit())
	rs.NotifyProgress()

	txs, err := ctrl.ListTransactions(t.Context(), ledger, 100, nil, notTimestamp, false)
	require.NoError(t, err)

	got, err := cursor.Collect(txs)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestListTransactions_ZeroCursor(t *testing.T) {
	t.Parallel()
	const ledger = "mirror"
	logger := logging.FromContext(logging.TestingContext())
	store := newCtrlTestStore(t)
	attrs := attributes.New()
	for id := range uint64(3) {
		seedCreatedTransaction(t, store, attrs, ledger, id, id+1, &commonpb.Transaction{Id: id})
	}
	rs, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rs.Close()) })
	controller := NewDefaultController(nil, store, logger, attrs, rs, nil, noop.NewMeterProvider().Meter("test"), nil)
	collectIDs := func(after *uint64, pageSize uint32, reverse bool) []uint64 {
		t.Helper()
		page, err := controller.ListTransactions(t.Context(), ledger, pageSize, after, nil, reverse)
		require.NoError(t, err)
		rows, err := cursor.Collect(page)
		require.NoError(t, err)
		ids := make([]uint64, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.GetId())
		}

		return ids
	}
	zero := uint64(0)
	one, two := uint64(1), uint64(2)
	require.Equal(t, []uint64{0}, collectIDs(nil, 1, true))
	require.Equal(t, []uint64{1}, collectIDs(&zero, 1, true))
	require.Equal(t, []uint64{2}, collectIDs(&one, 1, true))
	require.Empty(t, collectIDs(&two, 1, true))
	require.Equal(t, []uint64{1, 2}, collectIDs(&zero, 2, true))
	require.Empty(t, collectIDs(&zero, 2, false))
}

// seedCreatedTransaction writes the minimum authoritative state required by
// transaction reads. Keep this fixture independent from optional response
// features so read-alignment tests survive unrelated API removals.
func seedCreatedTransaction(
	t *testing.T,
	store *dal.Store,
	attrs *attributes.Attributes,
	ledger string,
	txID, logSeq uint64,
	tx *ledgerpb.Transaction,
) {
	t.Helper()

	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledger, &ledgerpb.LedgerInfo{Name: ledger}))

	txKey := domain.TransactionKey{LedgerName: ledger, ID: txID}
	_, err := attrs.Transaction.Set(batch, txKey.Bytes(), &commonpb.TransactionState{CreatedByLog: logSeq})
	require.NoError(t, err)

	require.NoError(t, state.AppendLogs(batch, []*ledgerpb.Log{{
		Sequence: logSeq,
		Payload: &ledgerpb.LogPayload{Type: &ledgerpb.LogPayload_Apply{Apply: &ledgerpb.ApplyLedgerLog{
			LedgerName: ledger,
			Log: &ledgerpb.LedgerLog{Data: &ledgerpb.LedgerLogPayload{
				Payload: &ledgerpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &ledgerpb.CreatedTransaction{Transaction: tx}},
			}},
		}}},
	}}))
	require.NoError(t, batch.Commit())
}
