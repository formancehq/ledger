package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func createCheckpointBulk() oracle.Bulk {
	return bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
}

func deleteCheckpointResponse(sequence, id uint64) (oracle.Bulk, *servicepb.ApplyResponse) {
	return bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: id}}}),
		&servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: sequence, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeletedQueryCheckpoint{DeletedQueryCheckpoint: &commonpb.DeletedQueryCheckpointLog{CheckpointId: id}}}}}}
}

func ledgerMetaAt(c *Checker, at readAt, value string) bool {
	return c.matchesRead(at, "TEST", func(state oracle.GlobalState) bool {
		return ledgerMetaMatches(state.Ledger("L"), checkpointMetadata(value))
	})
}

func TestCheckpointReadResolvesFrozenState(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	before, beforeResponse := checkpointMetadataWrite("before", 10)
	c.validateBulkSuccess(before, beforeResponse)
	c.validateBulkSuccess(createCheckpointBulk(), checkpointCreateResponse(11, 1))
	after, afterResponse := checkpointMetadataWrite("after", 12)
	c.validateBulkSuccess(after, afterResponse)

	require.True(t, ledgerMetaAt(c, readAt{checkpoint: 1}, "before"))
	require.False(t, ledgerMetaAt(c, readAt{checkpoint: 1}, "after"), "a checkpoint never serves later business data")
	require.True(t, ledgerMetaAt(c, readAt{}, "after"))
	require.False(t, ledgerMetaAt(c, readAt{checkpoint: 2}, "before"), "a never-created checkpoint serves nothing")

	notFound := status.Error(codes.NotFound, "query checkpoint not found")
	require.False(t, c.checkpointAbsent(readAt{checkpoint: 1}, notFound), "a registered checkpoint cannot vanish")
	require.True(t, c.checkpointAbsent(readAt{checkpoint: 2}, notFound))
	require.False(t, c.checkpointAbsent(readAt{checkpoint: 2}, status.Error(codes.Internal, "I/O failure")), "absence does not excuse an unrelated error")
	require.False(t, c.checkpointAbsent(readAt{}, notFound), "a live read targets no checkpoint")
}

func TestDeletedCheckpointServesFrozenStateOrNotFound(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	write, response := checkpointMetadataWrite("frozen", 10)
	c.validateBulkSuccess(write, response)
	c.validateBulkSuccess(createCheckpointBulk(), checkpointCreateResponse(11, 1))
	c.validateBulkSuccess(deleteCheckpointResponse(12, 1))

	require.True(t, ledgerMetaAt(c, readAt{checkpoint: 1}, "frozen"), "a replica may still serve the frozen checkpoint after deletion")
	require.True(t, c.checkpointAbsent(readAt{checkpoint: 1}, status.Error(codes.NotFound, "deleted")))
}

func TestCheckpointReadOutlivesLaterLedgerDeletion(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	tx := oracle.Bulk{Requests: []*servicepb.Request{oracletest.TxReqL("L", "world", "acc:1", "USD", 5)}}
	result := c.modelState.Apply(tx)
	require.True(t, result.OK)
	c.modelState = result.State
	c.validateBulkSuccess(createCheckpointBulk(), checkpointCreateResponse(11, 1))
	deleted := c.modelState.Apply(bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteLedger{DeleteLedger: &servicepb.DeleteLedgerRequest{Name: "L"}}}))
	require.True(t, deleted.OK)
	c.modelState = deleted.State

	served := func(at readAt) bool {
		return c.matchesRead(at, "TEST", func(state oracle.GlobalState) bool {
			ls, live := liveLedgerState(state, "L")

			return live && ls.Txs().Len() == 1
		})
	}
	require.True(t, served(readAt{checkpoint: 1}), "the checkpoint froze the ledger before its deletion")
	require.False(t, served(readAt{}))
}

func TestInflightCheckpointReadResolvesItsCapture(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	before, beforeResponse := checkpointMetadataWrite("before", 10)
	c.validateBulkSuccess(before, beforeResponse)
	c.registerInflight(createCheckpointBulk())
	after, _ := checkpointMetadataWrite("after", 12)
	c.registerInflight(after)
	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}

	require.True(t, ledgerMetaAt(c, at, "before"))
	require.True(t, ledgerMetaAt(c, at, "after"), "the create may commit after the in-flight write")
	require.False(t, ledgerMetaAt(c, at, "impossible"))
	require.True(t, c.checkpointAbsent(at, status.Error(codes.NotFound, "not yet created")))
}

func TestCheckpointAuditStopsAtItsCreation(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	write, response := checkpointMetadataWrite("frozen", 10)
	c.validateBulkSuccess(write, response)
	c.validateBulkSuccess(createCheckpointBulk(), checkpointCreateResponse(11, 1))
	c.validateBulkSuccess(deleteCheckpointResponse(12, 1))

	creation := auditEntry{seq: 2, orderCount: 1, minLog: 11, maxLog: 11}
	deletion := auditEntry{seq: 3, orderCount: 1, minLog: 12, maxLog: 12}
	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}
	require.Empty(t, c.validateAuditPage(at, c.auditLearnSeq, []auditEntry{creation}, true, nil, 5, 0, "").finding)
	require.Equal(t, "checkpoint audit entry past its frozen horizon",
		c.validateAuditPage(at, c.auditLearnSeq, []auditEntry{deletion, creation}, true, nil, 5, 0, "").finding)
	require.Empty(t, c.validateAuditPage(readAt{maxTicket: at.maxTicket}, c.auditLearnSeq, []auditEntry{deletion, creation}, true, nil, 5, 0, "").finding,
		"the live trail holds the later system entry")
}

func TestAuditPageForUncreatedCheckpoint(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	write, response := checkpointMetadataWrite("live", 10)
	c.validateBulkSuccess(write, response)

	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}
	require.Equal(t, "audit page served for a checkpoint no candidate created",
		c.validateAuditPage(at, c.auditLearnSeq, nil, true, nil, 5, 0, "").finding)

	create := createCheckpointBulk()
	c.registerInflight(create)
	at.maxTicket = c.ticketSeq.Load()
	require.Empty(t, c.validateAuditPage(at, c.auditLearnSeq, nil, true, nil, 5, 0, "").finding,
		"a creation still in flight may already serve the checkpoint")
}

func TestAuditFirstPageStartsAtTheNewestEntry(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	write, response := checkpointMetadataWrite("frozen", 10)
	c.validateBulkSuccess(write, response)
	c.validateBulkSuccess(createCheckpointBulk(), checkpointCreateResponse(11, 1))

	older := auditEntry{seq: 1, ledgers: []string{"L"}, orderCount: 1, minLog: 10, maxLog: 10}
	creation := auditEntry{seq: 2, orderCount: 1, minLog: 11, maxLog: 11}
	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}
	require.Equal(t, "checkpoint audit page does not start at the creation",
		c.validateAuditPage(at, c.auditLearnSeq, nil, true, nil, 5, 0, "").finding, "an existing checkpoint's trail is never empty")
	require.Equal(t, "checkpoint audit page does not start at the creation",
		c.validateAuditPage(at, c.auditLearnSeq, []auditEntry{older}, true, nil, 1, 0, "1").finding)
	require.Empty(t, c.validateAuditPage(at, c.auditLearnSeq, []auditEntry{creation, older}, true, nil, 5, 0, "").finding)
	require.Empty(t, c.validateAuditPage(at, c.auditLearnSeq, nil, true, nil, 5, 2, "").finding, "a resumed page says nothing about the newest entry")

	live := readAt{maxTicket: at.maxTicket}
	c.setupMaxSeq = 9
	require.Equal(t, "audit trail served empty", c.validateAuditPage(live, c.auditLearnSeq, nil, true, nil, 5, 0, "").finding)
}

func TestCheckpointServedNeedsACreation(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	require.True(t, c.checkpointServed(readAt{maxTicket: c.ticketSeq.Load()}))
	require.False(t, c.checkpointServed(readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}))

	c.registerInflight(createCheckpointBulk())
	require.True(t, c.checkpointServed(readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}), "an in-flight creation may already serve it")
}

func TestMixedCheckpointCreationFreezesItsWholeBulk(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	before, beforeResponse := checkpointMetadataWrite("before", 10)
	c.validateBulkSuccess(before, beforeResponse)
	write, writeResponse := checkpointMetadataWrite("same bulk", 11)
	mixed := bulkOf(write.Requests[0], createCheckpointBulk().Requests[0])
	c.validateBulkSuccess(mixed, &servicepb.ApplyResponse{Logs: append(writeResponse.GetLogs(), checkpointCreateResponse(12, 1).GetLogs()...)})
	after, afterResponse := checkpointMetadataWrite("after", 13)
	c.validateBulkSuccess(after, afterResponse)

	require.True(t, ledgerMetaAt(c, readAt{checkpoint: 1}, "same bulk"), "the creation captures the orders before it")
	require.True(t, ledgerMetaAt(c, readAt{}, "after"))

	entry := auditEntry{seq: 3, ledgers: []string{"L"}, orderCount: 2, minLog: 11, maxLog: 12}
	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: 1}
	require.Empty(t, c.validateAuditPage(at, c.auditLearnSeq, []auditEntry{entry}, true, nil, 5, 0, "").finding,
		"the creation's own entry names its ledger and ends one past max_sequence")
	require.Empty(t, c.validateAuditPage(readAt{maxTicket: at.maxTicket}, c.auditLearnSeq, []auditEntry{entry}, false, nil, 1, 0, "3").finding)
}
