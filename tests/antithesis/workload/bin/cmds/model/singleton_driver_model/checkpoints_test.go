package main

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"
)

func TestApplyModelRequestFoldsCommittedCheckpointAfterKeyedReplay(t *testing.T) {
	t.Parallel()
	bulk := bulkOf(actions.CreateQueryCheckpointAction())
	bulk.IdempotencyKey = "checkpoint-create"
	request := applyRequest(bulk)
	client := &scriptedApplyClient{
		responses: []*servicepb.ApplyResponse{nil, checkpointCreateResponse(1, 1)},
		errors:    []error{committedCheckpointError(t), nil},
	}
	response, err := applyModelRequest(t.Context(), client, request)
	require.NoError(t, err)
	require.Equal(t, []*servicepb.ApplyRequest{request, request}, client.requests)
	require.Same(t, request, client.requests[1], "the replay must use the original request and key")

	c := NewChecker([]string{"L"}, nil)
	ticket := c.registerInflight(bulk)
	c.handleObservation(observation{ticket: ticket, bulk: bulk, resp: response, observeTicket: ticket})
	require.Empty(t, c.pending)
	require.Contains(t, c.checkpoints, uint64(1))
	require.Equal(t, uint64(2), c.modelState.NextQueryCheckpointID())
}

func TestApplyModelRequestPreservesCheckpointFailureClassification(t *testing.T) {
	t.Parallel()
	request := servicepb.UnsignedApplyRequest("checkpoint-create", actions.CreateQueryCheckpointAction())
	rejected := reasonErr(t, codes.FailedPrecondition, domain.ErrReasonCheckpointLimitReached)
	client := &scriptedApplyClient{errors: []error{rejected}}
	_, err := applyModelRequest(t.Context(), client, request)
	require.ErrorIs(t, err, rejected)
	require.Equal(t, 1, client.calls)

	client = &scriptedApplyClient{errors: []error{committedCheckpointError(t), rejected}}
	_, err = applyModelRequest(t.Context(), client, request)
	var replayFailure *checkpointReplayFailure
	require.ErrorAs(t, err, &replayFailure)
	require.ErrorIs(t, err, rejected)
	require.Equal(t, uint64(1), replayFailure.id)
	require.Equal(t, 2, client.calls)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client = &scriptedApplyClient{errors: []error{committedCheckpointError(t)}}
	_, err = applyModelRequest(ctx, client, request)
	require.ErrorAs(t, err, &replayFailure)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, client.calls)
}

func committedCheckpointError(t *testing.T) error {
	t.Helper()
	st, err := status.New(codes.FailedPrecondition, "committed checkpoint").WithDetails(&errdetails.ErrorInfo{
		Domain: "ledger", Reason: domain.ErrReasonCheckpointCommittedNotReady,
		Metadata: map[string]string{"checkpointId": "1"},
	})
	require.NoError(t, err)

	return st.Err()
}

func TestCheckpointCreateGateSerializesPredictedIDProbes(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	type dispatch struct {
		ticket    uint64
		predicted uint64
		processed chan struct{}
	}
	dispatched := make(chan dispatch)
	var workers sync.WaitGroup
	workers.Add(2)
	dispatchCreate := func() {
		defer workers.Done()
		c.checkpointCreateMu.Lock()
		defer c.checkpointCreateMu.Unlock()

		c.mu.Lock()
		d := dispatch{
			ticket:    c.registerInflight(create),
			predicted: c.modelState.NextQueryCheckpointID(),
			processed: make(chan struct{}),
		}
		c.mu.Unlock()
		dispatched <- d
		<-d.processed
	}

	go dispatchCreate()
	go dispatchCreate()

	first := <-dispatched
	require.Equal(t, uint64(1), first.predicted)
	c.handleObservation(observation{
		ticket: first.ticket, bulk: create, resp: checkpointCreateResponse(1, 1),
		observeTicket: first.ticket, processed: first.processed,
	})

	second := <-dispatched
	require.Equal(t, uint64(2), second.predicted,
		"the second probe must bind after the first create drains")
	c.handleObservation(observation{
		ticket: second.ticket, bulk: create, resp: checkpointCreateResponse(2, 2),
		observeTicket: second.ticket, processed: second.processed,
	})
	workers.Wait()
}

func TestCheckpointCapturesCommitOrderInsteadOfResponseOrder(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	before, beforeResponse := checkpointMetadataWrite("before", 10)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	after, afterResponse := checkpointMetadataWrite("after", 12)
	first := c.registerInflight(before)
	second := c.registerInflight(create)
	third := c.registerInflight(after)
	c.handleObservation(observation{ticket: third, bulk: after, resp: afterResponse, observeTicket: third})
	c.handleObservation(observation{ticket: second, bulk: create, resp: &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: 11, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{CheckpointId: 1, MaxSequence: 10, AppliedIndex: 11, CreatedAt: &commonpb.Timestamp{Data: 1}}}}}}}, observeTicket: third})
	require.Empty(t, c.checkpoints, "an observed but undrained creation cannot be read")
	c.handleObservation(observation{ticket: first, bulk: before, resp: beforeResponse, observeTicket: third})
	require.Len(t, c.checkpoints, 1)
	require.Equal(t, uint64(10), c.checkpoints[1].maxSequence)
	require.True(t, ledgerMetaMatches(c.checkpoints[1].state.Ledger("L"), checkpointMetadata("before")))
	require.True(t, ledgerMetaMatches(c.modelState.Ledger("L"), checkpointMetadata("after")))
	require.False(t, ledgerMetaMatches(c.checkpoints[1].state.Ledger("L"), checkpointMetadata("after")))
}

func TestCheckpointCreateDrainsAfterEarlierInflightFailure(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	failed, _ := checkpointMetadataWrite("failed", 1)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	failedTicket := c.registerInflight(failed)
	createTicket := c.registerInflight(create)
	processed := make(chan struct{})

	c.handleObservation(observation{
		ticket: createTicket, bulk: create, resp: checkpointCreateResponse(1, 1),
		observeTicket: createTicket, processed: processed,
	})
	require.Len(t, c.pending, 1, "the earlier in-flight request must initially gate the create")

	c.handleObservation(observation{
		ticket: failedTicket, bulk: failed,
		err: status.Error(codes.Unavailable, "request outcome unavailable"),
	})

	require.Empty(t, c.pending)
	require.Len(t, c.checkpoints, 1)
	require.Equal(t, uint64(2), c.modelState.NextQueryCheckpointID())
	select {
	case <-processed:
	default:
		t.Fatal("the create worker was not released after the failed request stopped gating its observation")
	}
}

func TestPredictedCheckpointMatchesCreationPredecessor(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	before, beforeResponse := checkpointMetadataWrite("before", 10)
	c.validateBulkSuccess(before, beforeResponse)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	createTicket := c.registerInflight(create)
	after, _ := checkpointMetadataWrite("after", 12)
	c.registerInflight(after)

	c.mu.Lock()
	require.True(t, c.checkpointCreationMatches(c.ticketSeq.Load(), 1, func(state oracle.GlobalState) bool {
		return ledgerMetaMatches(state.Ledger("L"), checkpointMetadata("before"))
	}))
	require.False(t, c.checkpointCreationMatches(c.ticketSeq.Load(), 1, func(state oracle.GlobalState) bool {
		return ledgerMetaMatches(state.Ledger("L"), checkpointMetadata("impossible"))
	}))
	c.mu.Unlock()
	require.Equal(t, uint64(1), createTicket)
}

func TestPredictedCheckpointRejectsTombstonedLedger(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	deleted := c.modelState.Apply(bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteLedger{
		DeleteLedger: &servicepb.DeleteLedgerRequest{Name: "L"},
	}}))
	require.True(t, deleted.OK)
	require.False(t, predictedCheckpointLedgerMatches(deleted.State, "L", &commonpb.LedgerInfo{}))
}

func checkpointMetadata(value string) map[string]*commonpb.MetadataValue {
	return map[string]*commonpb.MetadataValue{"phase": {Type: &commonpb.MetadataValue_StringValue{StringValue: value}}}
}

func checkpointMetadataWrite(value string, sequence uint64) (oracleBulk oracle.Bulk, response *servicepb.ApplyResponse) {
	md := checkpointMetadata(value)

	return bulkOf(&servicepb.Request{Type: &servicepb.Request_SaveLedgerMetadata{SaveLedgerMetadata: &servicepb.SaveLedgerMetadataRequest{Ledger: "L", Metadata: md}}}), &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: sequence, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_SavedLedgerMetadata{SavedLedgerMetadata: &commonpb.SavedLedgerMetadataLog{Ledger: "L", Metadata: md}}}}}}
}

func TestCheckpointDeletionRetainsFrozenSnapshotWithoutChangingReaders(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	write, response := checkpointMetadataWrite("frozen", 10)
	c.validateBulkSuccess(write, response)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	c.validateBulkSuccess(create, checkpointCreateResponse(11, 1))
	frozen := c.checkpoints[1]
	del := bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: 1}}})
	c.validateBulkSuccess(del, &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: 12, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeletedQueryCheckpoint{DeletedQueryCheckpoint: &commonpb.DeletedQueryCheckpointLog{CheckpointId: 1}}}}}})
	require.Empty(t, c.checkpoints)
	require.Equal(t, []uint64{1}, c.deletedCheckpoints)
	require.True(t, ledgerMetaMatches(c.deletedCheckpointSnapshots[1].state.Ledger("L"), checkpointMetadata("frozen")))
	require.True(t, ledgerMetaMatches(frozen.state.Ledger("L"), checkpointMetadata("frozen")), "a read already in flight retains its frozen value")
}

func TestCheckpointReplayMustPreserveIdentityAndFrontier(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	create.IdempotencyKey = "checkpoint"
	result := c.modelState.Apply(create)
	require.True(t, result.OK)
	response := checkpointCreateResponse(11, 1)
	require.True(t, replayOrdersMatch(create, result.Orders, response.GetLogs()))
	response.Logs[0].Payload.GetCreatedQueryCheckpoint().CheckpointId = 2
	require.False(t, replayOrdersMatch(create, result.Orders, response.GetLogs()))
	response.Logs[0].Payload.GetCreatedQueryCheckpoint().CheckpointId = 1
	response.Logs[0].Payload.GetCreatedQueryCheckpoint().MaxSequence = 11
	require.False(t, replayOrdersMatch(create, result.Orders, response.GetLogs()))
}

func checkpointCreateResponse(sequence, id uint64) *servicepb.ApplyResponse {
	return &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: sequence, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedQueryCheckpoint{CreatedQueryCheckpoint: &commonpb.CreatedQueryCheckpointLog{CheckpointId: id, MaxSequence: sequence - 1, AppliedIndex: sequence, CreatedAt: &commonpb.Timestamp{Data: 1}}}}}}}
}

func TestDeletedCheckpointSnapshotsHaveBoundedRetention(t *testing.T) {
	t.Parallel()
	c := NewChecker([]string{"L"}, nil)
	create := bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	for id := uint64(1); id <= deletedCheckpointHistoryCap+1; id++ {
		c.validateBulkSuccess(create, checkpointCreateResponse(id*2, id))
		del := bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: id}}})
		c.validateBulkSuccess(del, &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: id*2 + 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeletedQueryCheckpoint{DeletedQueryCheckpoint: &commonpb.DeletedQueryCheckpointLog{CheckpointId: id}}}}}})
	}
	require.Len(t, c.deletedCheckpointSnapshots, deletedCheckpointHistoryCap)
	require.Len(t, c.deletedCheckpoints, deletedCheckpointHistoryCap)
	require.NotContains(t, c.deletedCheckpointSnapshots, uint64(1))
	require.NotContains(t, c.deletedCheckpoints, uint64(1))
	require.Contains(t, c.deletedCheckpointSnapshots, uint64(deletedCheckpointHistoryCap+1))
}
