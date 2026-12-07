package query_test

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestReadLogsBySequenceIndexedAcrossLedgers(t *testing.T) {
	t.Parallel()
	main := newTestStore(t)
	apply := func(seq, id, date uint64, ledger string) *commonpb.Log {
		return &commonpb.Log{Sequence: seq, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
			LedgerName: ledger, Log: &commonpb.LedgerLog{Id: id, Date: &commonpb.Timestamp{Data: date}},
		}}}}
	}
	appendLogs(t, main, 5, &commonpb.Log{Sequence: 1}, apply(2, 1, 30, "a"), apply(3, 1, 10, "b"), apply(4, 2, 20, "a"), &commonpb.Log{Sequence: 5})
	index, err := readstore.New(t.TempDir(), logging.NopZap(), readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = index.Close() })
	kb := dal.NewKeyBuilder()
	batch := index.NewBatch()
	for _, row := range []struct {
		seq, id, date uint64
		ledger        string
	}{{2, 1, 30, "a"}, {3, 1, 10, "b"}, {4, 2, 20, "a"}} {
		for _, key := range [][]byte{
			binary.BigEndian.AppendUint64(readstore.LogPropertyLedgerPrefix(kb, row.ledger), row.seq),
			binary.BigEndian.AppendUint64(readstore.LogPropertyIDPrefix(kb, row.id), row.seq),
			binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(readstore.LogPropertyDatePrefix(kb), row.date), row.seq),
		} {
			require.NoError(t, batch.SetBytes(key, nil))
		}
	}
	require.NoError(t, batch.Commit())
	handle, err := main.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })
	snap := index.NewSnapshot()
	t.Cleanup(func() { _ = snap.Close() })
	seqs := func(alias string, filter *commonpb.QueryFilter, after uint64, reverse bool) []uint64 {
		cur, err := query.ReadLogsBySequenceIndexed(context.Background(), handle, snap, alias, after, 10, reverse, filter, 5)
		require.NoError(t, err)
		logs := collectLogs(t, cur)
		out := make([]uint64, len(logs))
		for i, log := range logs {
			out[i] = log.GetSequence()
		}

		return out
	}
	ledger := func(name string) *commonpb.QueryFilter {
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Ledger{Ledger: &commonpb.LedgerCondition{Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: name}}}}}
	}
	id := uint64(1)
	idFilter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{LogId: &commonpb.LogIdCondition{Cond: &commonpb.UintCondition{Min: &id, Max: &id}}}}
	dateMin, dateMax := uint64(10), uint64(20)
	dateFilter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogBuiltinUint{LogBuiltinUint: &commonpb.LogBuiltinUintCondition{Field: commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE, Cond: &commonpb.UintCondition{Min: &dateMin, Max: &dateMax}}}}
	require.Equal(t, []uint64{2, 4}, seqs("a", nil, 0, false))
	require.Equal(t, []uint64{3, 2}, seqs("", idFilter, 0, true))
	require.Equal(t, []uint64{3, 4}, seqs("", dateFilter, 0, false))
	require.Equal(t, []uint64{4}, seqs("a", nil, 2, false))
	require.Empty(t, seqs("a", ledger("b"), 0, false))
	// An overlong alias can share a truncated fixed-width key with "a".
	// It must retain the native scan semantics instead of returning "a" logs.
	overlong := "a" + strings.Repeat("\x00", dal.LedgerNameFixedSize)
	require.Empty(t, seqs(overlong, nil, 0, false))
	require.Empty(t, seqs("", ledger(overlong), 0, false))
	and := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{ledger("a"), idFilter}}}}
	require.Equal(t, []uint64{2}, seqs("", and, 0, false))
	or := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: []*commonpb.QueryFilter{ledger("a"), idFilter}}}}
	require.Equal(t, []uint64{2, 3, 4}, seqs("", or, 0, false))
	page, err := query.ReadLogsBySequenceIndexed(t.Context(), handle, snap, "", 0, 2, false, or, 5)
	require.NoError(t, err)
	first := collectLogs(t, page)
	require.Equal(t, []uint64{2, 3}, []uint64{first[0].GetSequence(), first[1].GetSequence()})
	require.Equal(t, []uint64{4}, seqs("", or, 3, false))
	not := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{Filter: ledger("a")}}}
	require.Equal(t, []uint64{1, 3, 5}, seqs("", not, 0, false))
}
