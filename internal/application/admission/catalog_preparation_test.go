package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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

	check := func(at int, code byte, key domain.AttributeKey, present bool) {
		t.Helper()
		var journal domain.PreparationReadJournal
		_, failure, err := domain.ReadCatalogPresence(&journal, code, key, func() (bool, error) { return present, nil })
		require.NoError(t, err)
		require.Nil(t, failure)
		reads := handlerReads(orders[at])
		require.Len(t, reads, 1)
		requireIndexedRead(t, proposal, code, key, journal.Reads()[0], reads[0])
	}
	check(0, dal.SubAttrIndex, indexes.KeyFor(ledger, id), false)
	require.Empty(t, handlerReads(orders[1]))
	check(2, dal.SubAttrIndex, indexes.KeyFor(ledger, id), false)
	query := domain.PreparedQueryKey{LedgerName: ledger, Name: "q"}
	check(3, dal.SubAttrPreparedQuery, query, false)
	check(4, dal.SubAttrPreparedQuery, query, true)
	check(5, dal.SubAttrPreparedQuery, query, true)
	sink := domain.SinkConfigKey{Name: "sink"}
	check(6, dal.SubAttrSinkConfig, sink, false)
	check(7, dal.SubAttrSinkConfig, sink, true)
}
