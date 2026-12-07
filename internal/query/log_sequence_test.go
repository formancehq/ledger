package query_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestReadLogsBySequenceInterleavedAndBooleanFilters(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	apply := func(seq, id, date uint64, ledger string) *commonpb.Log {
		return &commonpb.Log{Sequence: seq, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
			LedgerName: ledger, Log: &commonpb.LedgerLog{Id: id, Date: &commonpb.Timestamp{Data: date}},
		}}}}
	}
	appendLogs(t, store, 6,
		&commonpb.Log{Sequence: 1}, apply(2, 1, 10, "a"), apply(3, 1, 20, "b"),
		apply(4, 2, 30, "a"), &commonpb.Log{Sequence: 5}, apply(6, 2, 40, "b"))
	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })
	seqs := func(alias string, after uint64, size uint32, reverse bool, filter *commonpb.QueryFilter) []uint64 {
		c, err := query.ReadLogsBySequence(t.Context(), handle, alias, after, size, reverse, filter)
		require.NoError(t, err)
		logs := collectLogs(t, c)
		out := make([]uint64, len(logs))
		for i, l := range logs {
			out[i] = l.GetSequence()
		}

		return out
	}
	ledger := func(name string) *commonpb.QueryFilter {
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Ledger{Ledger: &commonpb.LedgerCondition{Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: name}}}}}
	}
	id := func(v uint64) *commonpb.QueryFilter {
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{LogId: &commonpb.LogIdCondition{Cond: &commonpb.UintCondition{Min: &v, Max: &v}}}}
	}
	dateMin, dateMax := uint64(20), uint64(40)
	date := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogBuiltinUint{LogBuiltinUint: &commonpb.LogBuiltinUintCondition{
		Field: commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE, Cond: &commonpb.UintCondition{Min: &dateMin, Max: &dateMax},
	}}}
	require.Equal(t, []uint64{1, 2}, seqs("", 0, 2, false, nil))
	require.Equal(t, []uint64{3, 4}, seqs("", 2, 2, false, nil))
	require.Equal(t, []uint64{6, 5}, seqs("", 0, 2, true, nil))
	require.Equal(t, []uint64{4, 3}, seqs("", 5, 2, true, nil))
	require.Equal(t, []uint64{2, 4}, seqs("a", 0, 10, false, nil))
	require.Equal(t, []uint64{3, 6}, seqs("", 0, 10, false, ledger("b")))
	require.Empty(t, seqs("", 0, 10, false, ledger("")))
	emptyLedgerNot := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{Filter: ledger("")}}}
	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6}, seqs("", 0, 10, false, emptyLedgerNot))
	require.Equal(t, []uint64{2, 3}, seqs("", 0, 10, false, id(1)))
	require.Equal(t, []uint64{3, 4, 6}, seqs("", 0, 10, false, date))
	require.Equal(t, []uint64{2}, seqs("a", 0, 10, false, id(1)))
	require.Empty(t, seqs("a", 0, 10, false, ledger("b")))
	and := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{ledger("b"), id(1)}}}}
	require.Equal(t, []uint64{3}, seqs("", 0, 10, false, and))
	or := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: []*commonpb.QueryFilter{ledger("a"), id(1)}}}}
	require.Equal(t, []uint64{2, 3, 4}, seqs("", 0, 10, false, or))
	not := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{Filter: ledger("a")}}}
	require.Equal(t, []uint64{1, 3, 5, 6}, seqs("", 0, 10, false, not))
}

func TestReadLogsBySequenceAfterMainStoreRestart(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	directory := t.TempDir()
	store, err := dal.NewStore(directory, logger, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	batch := store.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{{Sequence: 1}, {Sequence: 2}}))
	require.NoError(t, state.SetAppliedIndex(batch, 2))
	require.NoError(t, batch.Commit())
	require.NoError(t, store.Close())
	reopened, err := dal.NewStore(directory, logger, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	handle, err := reopened.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })
	cur, err := query.ReadLogsBySequence(t.Context(), handle, "", 1, 2, false, nil)
	require.NoError(t, err)
	logs := collectLogs(t, cur)
	require.Len(t, logs, 1)
	require.Equal(t, uint64(2), logs[0].GetSequence())
}
