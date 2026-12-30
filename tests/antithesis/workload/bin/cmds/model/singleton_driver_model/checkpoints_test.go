package main

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"hegel.dev/go/hegel"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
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
	_, frozen := c.modelState.QueryCheckpointState(1)
	require.True(t, frozen)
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
	_, drained := c.modelState.QueryCheckpointState(1)
	require.False(t, drained, "an observed but undrained creation is not committed state yet")
	c.handleObservation(observation{ticket: first, bulk: before, resp: beforeResponse, observeTicket: third})
	frozen, drained := c.modelState.QueryCheckpointState(1)
	require.True(t, drained)
	maxSequence, learned := c.modelState.QueryCheckpointMaxSequence(1)
	require.True(t, learned)
	require.Equal(t, uint64(10), maxSequence)
	require.True(t, ledgerMetaMatches(frozen.Ledger("L"), checkpointMetadata("before")))
	require.True(t, ledgerMetaMatches(c.modelState.Ledger("L"), checkpointMetadata("after")))
	require.False(t, ledgerMetaMatches(frozen.Ledger("L"), checkpointMetadata("after")))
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
	_, frozen := c.modelState.QueryCheckpointState(1)
	require.True(t, frozen)
	require.Equal(t, uint64(2), c.modelState.NextQueryCheckpointID())
	select {
	case <-processed:
	default:
		t.Fatal("the create worker was not released after the failed request stopped gating its observation")
	}
}

func TestPredictedCheckpointRejectsTombstonedLedger(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	deleted := c.modelState.Apply(bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteLedger{
		DeleteLedger: &servicepb.DeleteLedgerRequest{Name: "L"},
	}}))
	require.True(t, deleted.OK)
	require.False(t, ledgerInfoMatches(deleted.State, &commonpb.LedgerInfo{Name: "L"}))
}

func checkpointMetadata(value string) map[string]*commonpb.MetadataValue {
	return map[string]*commonpb.MetadataValue{"phase": {Type: &commonpb.MetadataValue_StringValue{StringValue: value}}}
}

func checkpointMetadataWrite(value string, sequence uint64) (oracleBulk oracle.Bulk, response *servicepb.ApplyResponse) {
	md := checkpointMetadata(value)

	return bulkOf(&servicepb.Request{Type: &servicepb.Request_SaveLedgerMetadata{SaveLedgerMetadata: &servicepb.SaveLedgerMetadataRequest{Ledger: "L", Metadata: md}}}), &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: sequence, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_SavedLedgerMetadata{SavedLedgerMetadata: &commonpb.SavedLedgerMetadataLog{Ledger: "L", Metadata: md}}}}}}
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

// A creation mostly lands last, the one place admission accepts it, but every
// other position and a second creation stay reachable.
func TestMixCheckpointBulkPlacesCreationEverywhere(t *testing.T) {
	t.Parallel()
	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)
		ordinary := bulkOf(oracletest.TxReqL("L", "world", "a", "USD", 1), oracletest.TxReqL("L", "world", "b", "USD", 1))

		const draws = 5000

		positions := map[int]int{}
		doubled := 0
		for range draws {
			mixed := mixCheckpointBulk(src, createCheckpointBulk(), ordinary)
			creations := 0
			for i, req := range mixed.Requests {
				if req.GetCreateQueryCheckpoint() != nil {
					creations++
					if creations == 1 {
						positions[i-len(mixed.Requests)+1]++
					}
				}
			}
			if creations > 1 {
				doubled++
			}
		}

		require.Greater(t, positions[0], draws*7/10, "the first creation is mostly last")
		require.NotZero(t, positions[-1], "a creation before the last order is reachable")
		require.NotZero(t, positions[-2], "a creation before every order is reachable")
		require.NotZero(t, doubled, "a second creation is reachable")
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))
}

func TestCheckpointCreatePlacement(t *testing.T) {
	t.Parallel()
	tx := oracletest.TxReqL("L", "world", "a", "USD", 1)
	create := createCheckpointBulk().Requests[0]

	require.True(t, isCheckpointCreate(bulkOf(tx, create)))
	require.False(t, isCheckpointCreate(bulkOf(create, tx)), "admission refuses it, so no ID is assigned")
	require.False(t, isCheckpointCreate(bulkOf(create, create)))
	require.False(t, isCheckpointCreate(bulkOf(tx)))

	misplaced := status.Error(codes.InvalidArgument, "invalid argument")
	require.True(t, rejectionServed(misplaced, oracle.ReasonCheckpointOrderNotLast))
	require.False(t, rejectionServed(status.Error(codes.FailedPrecondition, "x"), oracle.ReasonCheckpointOrderNotLast))
	reasoned, err := status.New(codes.InvalidArgument, "x").WithDetails(&errdetails.ErrorInfo{Reason: domain.ErrReasonValidation})
	require.NoError(t, err)
	require.False(t, rejectionServed(reasoned.Err(), oracle.ReasonCheckpointOrderNotLast), "a typed validation rejection is another refusal")
}

// A long history of deleted checkpoints leaves registered ones the bulk of
// checkpoint reads, with deleted and never-created IDs still drawn.
func TestPickReadCheckpointWeighsKindsApart(t *testing.T) {
	t.Parallel()
	state := oracle.NewGlobalState()
	for id := uint64(1); id <= 200; id++ {
		state = state.Apply(createCheckpointBulk()).State
		state = state.Apply(deleteCheckpointResponseBulk(id)).State
	}
	for range 3 {
		state = state.Apply(createCheckpointBulk()).State
	}
	require.Len(t, state.QueryCheckpointIDs(), 3)

	c := NewChecker([]string{"L"}, nil)
	c.modelState = state
	next := state.NextQueryCheckpointID()

	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)
		kinds := map[string]int{}
		for range 20000 {
			checkpoint, _ := c.pickReadCheckpoint(src)
			switch {
			case checkpoint == 0:
				kinds["live"]++
			case checkpoint == next:
				kinds["never created"]++
			case state.QueryCheckpointExists(checkpoint):
				kinds["registered"]++
			default:
				require.Less(t, checkpoint, next)
				kinds["deleted"]++
			}
		}

		picked := kinds["registered"] + kinds["deleted"] + kinds["never created"]
		require.Greater(t, kinds["registered"], picked/2, "registered checkpoints stay the bulk of checkpoint reads")
		require.Greater(t, kinds["deleted"], picked/8)
		require.Greater(t, kinds["never created"], picked/16)
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))
}

func deleteCheckpointResponseBulk(id uint64) oracle.Bulk {
	bulk, _ := deleteCheckpointResponse(0, id)

	return bulk
}
