package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestCatalogReadParityAcrossBatch(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	id := &commonpb.IndexID{Kind: &commonpb.IndexID_AccountBuiltin{AccountBuiltin: commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET}}
	addIndex := &servicepb.Request{Type: &servicepb.Request_CreateIndex{CreateIndex: &servicepb.CreateIndexRequest{Ledger: ledger, Id: id}}}
	dropIndex := &servicepb.Request{Type: &servicepb.Request_DropIndex{DropIndex: &servicepb.DropIndexRequest{Ledger: ledger, Id: id}}}
	target := commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS
	createQuery := &servicepb.Request{Type: &servicepb.Request_CreatePreparedQuery{CreatePreparedQuery: &servicepb.CreatePreparedQueryRequest{
		Ledger: ledger, Query: &commonpb.PreparedQuery{Name: "q", Target: target},
	}}}
	updateQuery := &servicepb.Request{Type: &servicepb.Request_UpdatePreparedQuery{UpdatePreparedQuery: &servicepb.UpdatePreparedQueryRequest{
		Ledger: ledger, Name: "q", Target: target.Enum(),
	}}}
	deleteQuery := &servicepb.Request{Type: &servicepb.Request_DeletePreparedQuery{DeletePreparedQuery: &servicepb.DeletePreparedQueryRequest{
		Ledger: ledger, Name: "q",
	}}}
	addSink := &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
		Name: "sink", BatchSize: 1, Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{Endpoint: "http://localhost:3068"}},
	}}}}
	removeSink := &servicepb.Request{Type: &servicepb.Request_RemoveEventsSink{RemoveEventsSink: &servicepb.RemoveEventsSinkRequest{Name: "sink"}}}

	result, err := h.admission.Admit(ctx, numscriptReplayBatch("catalog-read-parity",
		addIndex, dropIndex, addIndex.CloneVT(), createQuery, updateQuery, deleteQuery, addSink, removeSink))
	require.NoError(t, err)
	require.Len(t, result.Logs, 8)
	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()
	require.Len(t, orders, 8)

	check := func(at int, code byte, key domain.AttributeKey, present bool, mutates ...raftcmdpb.AttributeCall) {
		t.Helper()
		var journal domain.PreparationReadJournal
		_, failure, err := domain.ReadCatalogPresence(&journal, code, key, func() (bool, error) { return present, nil })
		require.NoError(t, err)
		require.Nil(t, failure)
		reads := handlerReads(orders[at])
		require.Len(t, reads, 1+len(mutates))
		requireIndexedRead(t, proposal, code, key, journal.Reads()[0], reads[0])
		for i, expected := range mutates {
			call, index, ok := raftcmdpb.DecodeAttributeCall(reads[i+1])
			require.True(t, ok)
			require.Equal(t, expected, call)
			readIndex, _ := raftcmdpb.PreparationReadIndex(reads[0])
			require.Equal(t, readIndex, index)
		}
	}
	check(0, dal.SubAttrIndex, indexes.KeyFor(ledger, id), false)
	dropCalls := handlerReads(orders[1])
	require.Len(t, dropCalls, 1)
	call, index, ok := raftcmdpb.DecodeAttributeCall(dropCalls[0])
	require.True(t, ok)
	require.Equal(t, raftcmdpb.AttributeDelete, call)
	require.EqualValues(t, dal.SubAttrIndex, proposal.GetExecutionPlan().GetAttributes()[index].GetAttrCode())
	require.Empty(t, orders[1].GetTechnical().GetJournal().GetAdditionalAccesses())
	check(2, dal.SubAttrIndex, indexes.KeyFor(ledger, id), false)
	query := domain.PreparedQueryKey{LedgerName: ledger, Name: "q"}
	check(3, dal.SubAttrPreparedQuery, query, false, raftcmdpb.AttributePut)
	check(4, dal.SubAttrPreparedQuery, query, true, raftcmdpb.AttributePut)
	check(5, dal.SubAttrPreparedQuery, query, true, raftcmdpb.AttributeDelete)
	sink := domain.SinkConfigKey{Name: "sink"}
	check(6, dal.SubAttrSinkConfig, sink, false)
	check(7, dal.SubAttrSinkConfig, sink, true)
}
