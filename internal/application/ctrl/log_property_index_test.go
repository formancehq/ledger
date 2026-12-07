package ctrl

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestListLogsBySequenceFallsBackUntilFreshProjectionCoversMain(t *testing.T) {
	t.Parallel()
	store := newCtrlTestStore(t)
	logs := []*commonpb.Log{
		{Sequence: 1},
		{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "a", Log: &commonpb.LedgerLog{Id: 1, Date: &commonpb.Timestamp{Data: 10}}}}}},
		{Sequence: 3, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "b", Log: &commonpb.LedgerLog{Id: 1, Date: &commonpb.Timestamp{Data: 20}}}}}},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, logs))
	require.NoError(t, state.SetAppliedIndex(batch, 3))
	require.NoError(t, batch.Commit())
	rs, err := readstore.New(t.TempDir(), logging.NopZap(), readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rs.Close() })
	controller := NewDefaultController(nil, store, logging.NopZap(), attributes.New(), rs, nil, noop.NewMeterProvider().Meter("test"), nil)
	list := func() []uint64 {
		cur, err := controller.ListLogsBySequence(t.Context(), "a", 0, 10, nil, false)
		require.NoError(t, err)
		got, err := cursor.Collect(cur)
		require.NoError(t, err)
		seqs := make([]uint64, len(got))
		for i, log := range got {
			seqs[i] = log.GetSequence()
		}

		return seqs
	}
	require.Equal(t, []uint64{2}, list(), "an RC read store uses the native scan")
	require.NoError(t, rs.MarkLogPropertyIndexFresh())
	require.Equal(t, []uint64{2}, list(), "a new projection still falls back while behind main")
	indexBatch := rs.NewBatch()
	wb := readstore.NewWriteBatch()
	wb.Init(indexBatch)
	require.NoError(t, wb.WriteLogProperties(dal.NewKeyBuilder(), "a", 1, 10, 2, true))
	require.NoError(t, wb.WriteLogProperties(dal.NewKeyBuilder(), "b", 1, 20, 3, true))
	require.NoError(t, rs.WriteProgress(indexBatch, 3))
	require.NoError(t, rs.WriteRaftProgress(indexBatch, 3))
	require.NoError(t, indexBatch.Commit())
	rs.NotifyProgress()
	require.Equal(t, []uint64{2}, list(), "a covered projection serves the same global sequence")
	// Simulate a rollback to a pre-projection indexer: it can advance normal
	// progress and its Raft certificate but cannot advance global postings.
	newLog := &commonpb.Log{Sequence: 4, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "a", Log: &commonpb.LedgerLog{Id: 2}}}}}
	mainBatch := store.OpenWriteSession()
	require.NoError(t, state.AppendLogs(mainBatch, []*commonpb.Log{newLog}))
	require.NoError(t, state.SetAppliedIndex(mainBatch, 4))
	require.NoError(t, mainBatch.Commit())
	oldWriter := rs.NewBatch()
	require.NoError(t, oldWriter.SetBytes(readstore.ProgressKey(), binary.BigEndian.AppendUint64(nil, 4)))
	require.NoError(t, rs.WriteRaftProgress(oldWriter, 4))
	require.NoError(t, oldWriter.Commit())
	require.Equal(t, []uint64{2, 4}, list(), "a rolled-back writer must not certify missing global postings")
	ledgerA := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Ledger{Ledger: &commonpb.LedgerCondition{Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: "a"}}}}}
	notA := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{Filter: ledgerA}}}
	cur, err := controller.ListLogsBySequence(t.Context(), "", 0, 10, notA, false)
	require.NoError(t, err)
	nonA, err := cursor.Collect(cur)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 3}, []uint64{nonA[0].GetSequence(), nonA[1].GetSequence()}, "NOT-only filters remain available without index coverage")
}
