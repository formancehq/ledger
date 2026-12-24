package admission

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func TestOversizedPreparedBatchPreservesIdempotency(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	request := metadataReplayRequest("frozen", "original")
	original, err := h.admission.Admit(ctx, request)
	require.NoError(t, err)
	require.Len(t, original.Logs, 1)

	largeValue := make([]byte, transport.GRPCMaxMsgSize)
	admitWithLargePreload := func(t *testing.T, request *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
		t.Helper()

		return h.admission.admit(ctx, func(ctx context.Context, caller *commonpb.CallerSnapshot) (*preparedAdmission, error) {
			prepared, err := h.admission.prepareExecutionBatch(ctx, caller, request)
			require.NoError(t, err)
			// A cold cache can add preload values while the original orders,
			// their hashes, and the number of preparation reads stay unchanged.
			// Inject the value at the builder boundary and exercise the real
			// marshaler, guard, key preload, and FSM without persisting a giant row.
			attrs := prepared.build.ExecutionPlan.GetAttributes()
			require.NotEmpty(t, attrs)
			attrs[0].Value = &raftcmdpb.AttributeValue{RawValue: largeValue}

			return prepared, nil
		}, h.admission.proposeExecutionBatch)
	}

	audit, logs := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	replay, err := admitWithLargePreload(t, request)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Len(t, replay.Logs, 1)
	require.True(t, proto.Equal(original.Logs[0], replay.Logs[0]))
	require.Len(t, h.proposals, 2, "only the original and the reduced batch entered Raft")
	reduced := h.proposals[1]
	require.NotNil(t, reduced.GetBatch().GetPlanLimitExceeded())
	require.Empty(t, reduced.GetExecutionPlan().GetAttributes())
	require.Len(t, reduced.GetExecutionPlan().GetIdempotencyKeys(), 1)
	require.Equal(t, "frozen", reduced.GetExecutionPlan().GetIdempotencyKeys()[0].GetKey())
	require.Nil(t, reduced.GetBatch().GetOrders()[0].GetTechnical())
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, logs, h.machine.State.NextSequenceID)

	_, err = admitWithLargePreload(t, metadataReplayRequest("fresh", "original"))
	var limit *domain.ErrExecutionPlanTooLarge
	require.ErrorAs(t, err, &limit)
	require.Equal(t, "proposal bytes", limit.Unit)
	require.Greater(t, limit.Size, limit.Limit)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, logs, h.machine.State.NextSequenceID)

	// A fresh key refused by the fallback can still be used with a smaller plan.
	fresh, err := h.admission.Admit(ctx, metadataReplayRequest("fresh", "original"))
	require.NoError(t, err)
	require.False(t, fresh.Replayed)
	audit++

	_, err = admitWithLargePreload(t, metadataReplayRequest("frozen", "different"))
	var conflict *domain.ErrIdempotencyKeyConflict
	require.ErrorAs(t, err, &conflict)
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
}

func TestPreparationReadLimitPreservesTransactionPrologue(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, stateReadSetDestination())
	require.NoError(t, err)
	payload := preparationReadLimitScript()

	fresh := numscriptReplayBatch("fresh", skipReplayCreate("unclaimed", false, payload.CloneVT()))
	audit := h.machine.State.NextAuditSequenceID
	for range 2 {
		_, err := h.admission.Admit(ctx, fresh)
		var limit *domain.ErrExecutionPlanTooLarge
		require.ErrorAs(t, err, &limit)
		require.Equal(t, 16<<10, limit.Limit)
		require.Equal(t, limit.Limit+1, limit.Size)
		journal := lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal()
		require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, journal.GetOutcome())
		require.Len(t, journal.GetReads(), 3)
		require.Empty(t, handlerReads(lastProposedOrder(t, h)))
		require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	}

	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("claimed", false, skipReplayPosting("world", "alice"))))
	require.NoError(t, err)
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("conflict", skipReplayCreate("claimed", false, payload.CloneVT())))
	var conflict *domain.ErrTransactionReferenceConflict
	require.ErrorAs(t, err, &conflict)

	skipped := numscriptReplayBatch("skipped", skipReplayCreate("claimed", true, payload.CloneVT()),
		skipReplayCreate("after-skip", false, skipReplayPosting("world", "alice")))
	result, err := h.admission.Admit(ctx, skipped)
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)
	replay, err := h.admission.Admit(ctx, skipped)
	require.NoError(t, err)
	require.True(t, replay.Replayed)

	// A concurrently deleted ledger reaches its ordinary prologue before the
	// transmitted budget failure. Admission has already prepared the script.
	deleteLedger := numscriptReplayBatch("", &servicepb.Request{
		Type: &servicepb.Request_DeleteLedger{DeleteLedger: &servicepb.DeleteLedgerRequest{Name: numscriptReplayLedger}},
	})
	h.pendingApplies = make(chan func(), 2)
	deletedDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, deleteLedger)
		deletedDone <- err
	}()
	applyDelete := nextPendingApply(t, h, deletedDone)
	createDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, numscriptReplayBatch("deleted", skipReplayCreate("deleted", false, payload)))
		createDone <- err
	}()
	applyCreate := nextPendingApply(t, h, createDone)
	require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal().GetOutcome())
	applyDelete()
	require.NoError(t, <-deletedDone)
	applyCreate()
	var deleted *domain.ErrLedgerDeleted
	require.ErrorAs(t, <-createDone, &deleted)
}

func TestPreparationReadLimitIsBoundToAdmissionAttempt(t *testing.T) {
	t.Parallel()
	for _, initiallyPresent := range []bool{false, true} {
		t.Run(fmt.Sprintf("metadata initially present=%t", initiallyPresent), func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			mutation := stateReadSetDestination()
			if initiallyPresent {
				_, err := h.admission.Admit(ctx, stateReadSetDestination())
				require.NoError(t, err)
				mutation = numscriptReplayBatch("", actions.DeleteAccountMetadataAction(numscriptReplayLedger, "cfg", "dest"))
			}

			h.pendingApplies = make(chan func(), 2)
			submit := func(request *servicepb.ApplyRequest) <-chan error {
				done := make(chan error, 1)
				go func() {
					_, err := h.admission.Admit(ctx, request)
					done <- err
				}()

				return done
			}
			mutationDone := submit(mutation)
			applyMutation := nextPendingApply(t, h, mutationDone)
			request := numscriptReplayBatch("metadata-drift", skipReplayCreate("", false, preparationReadLimitScript()))
			orderDone := submit(request)
			applyOrder := nextPendingApply(t, h, orderDone)
			outcome := lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal().GetOutcome()

			applyMutation()
			require.NoError(t, <-mutationDone)
			audit := h.machine.State.NextAuditSequenceID
			applyOrder()
			err := <-orderDone
			h.pendingApplies = nil

			var limit *domain.ErrExecutionPlanTooLarge
			if !initiallyPresent {
				require.Equal(t, raftcmdpb.PreparationReadJournal_READY, outcome)
				require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
				require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
				_, err = h.admission.Admit(ctx, request)
				require.ErrorAs(t, err, &limit)
				require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

				return
			}

			require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, outcome)
			require.ErrorAs(t, err, &limit)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
			_, err = h.admission.Admit(ctx, request)
			var failure domain.SerializableError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, "NUMSCRIPT_METADATA_NOT_FOUND", domain.FailureFactsOf(failure).Code)
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
		})
	}
}

func preparationReadLimitScript() *servicepb.CreateTransactionPayload {
	// Each variable origin performs a metadata lookup, even though all
	// variables share one coverage key. The VM coalesces balance lookups.
	var source strings.Builder
	source.WriteString("vars {\n")
	for i := range (16 << 10) + 1 {
		fmt.Fprintf(&source, "  account $observed%d = meta(@cfg, \"dest\")\n", i)
	}
	source.WriteString("}\nsend [USD/2 1] (source = @world destination = @merchant)\n")

	return &servicepb.CreateTransactionPayload{Script: &commonpb.Script{Plain: source.String()}}
}

func TestPreparationReadLimitCannotHideBatchCompileFailure(t *testing.T) {
	t.Parallel()

	const invalid = "send $undeclared (source = @world destination = @alice)"
	for _, tc := range []struct {
		name  string
		order *servicepb.Request
	}{
		{name: "inline", order: stateReadInline(invalid)},
		{name: "library save", order: numscriptReplaySaveContent("invalid", "1.0.0", invalid)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			_, err := h.admission.Admit(ctx, stateReadSetDestination())
			require.NoError(t, err)
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("claimed", false, skipReplayPosting("world", "alice"))))
			require.NoError(t, err)

			request := numscriptReplayBatch("malformed", skipReplayCreate("claimed", false, preparationReadLimitScript()), tc.order)
			requireCompileFailure := func() {
				t.Helper()
				proposals, audit := len(h.proposals), h.machine.State.NextAuditSequenceID
				_, err := h.admission.Admit(ctx, request)
				var failure *domain.ErrNumscriptCompile
				require.ErrorAs(t, err, &failure)
				require.Equal(t, "NUMSCRIPT_COMPILE_UNBOUND_VARIABLE", domain.FailureFactsOf(failure).Code)
				require.Len(t, h.proposals, proposals)
				require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
			}

			requireCompileFailure()
			deleteDest := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
				Ledger: numscriptReplayLedger,
				Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_DeleteMetadata{DeleteMetadata: &commonpb.DeleteMetadataCommand{
					Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "cfg"}}},
					Key:    "dest",
				}}},
			}}}
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", deleteDest))
			require.NoError(t, err)
			requireCompileFailure()

			corrected := numscriptReplayBatch("malformed", skipReplayCreate("unclaimed", false, skipReplayPosting("world", "alice")))
			result, err := h.admission.Admit(ctx, corrected)
			require.NoError(t, err)
			require.False(t, result.Replayed)
		})
	}
}

func TestPreparationReadLimitStopsWithoutSkippableReference(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, stateReadSetDestination())
	require.NoError(t, err)

	before := len(h.proposals)
	audit := h.machine.State.NextAuditSequenceID
	request := numscriptReplayBatch("read-limit",
		skipReplayCreate("", true, preparationReadLimitScript()),
		stateReadInline(`send [USD/2 1] (source = @world destination = @alice)`),
	)
	_, err = h.admission.Admit(ctx, request)
	var limit *domain.ErrExecutionPlanTooLarge
	require.ErrorAs(t, err, &limit)
	require.Equal(t, "reads per order", limit.Unit)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Len(t, h.proposals, before+1)
	orders := h.proposals[before].GetBatch().GetOrders()
	require.Len(t, orders, 2)
	require.Equal(t, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED, orders[0].GetTechnical().GetPreparationReadJournal().GetOutcome())
	require.Empty(t, handlerReads(orders[1]), "a reference conflict cannot skip the first order")
}

func TestBatchReadBudgetPreservesFrozenFailure(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("claimed", false, skipReplayPosting("world", "alice"))))
	require.NoError(t, err)

	var script strings.Builder
	script.WriteString("vars {\n")
	for i := range (16 << 10) - 3 {
		fmt.Fprintf(&script, "account $observed%d = meta(@cfg, \"dest\")\n", i)
	}
	script.WriteString("}\nsend [USD/2 1] (source = @world destination = @merchant)")
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("budget", "1.0.0", script.String())))
	require.NoError(t, err)

	// Each resolved script has two prerequisites, one library read and
	// exactly 16,381 VM reads once the metadata exists.
	orders := make([]*servicepb.Request, 0, 33)
	for i := range 32 {
		order := numscriptReplayReference("budget", "1.0.0")
		if i == 0 {
			order.GetApply().GetAction().GetCreateTransaction().Reference = "claimed"
		}
		orders = append(orders, order)
	}
	orders = append(orders, skipReplayCreate("", false, skipReplayPosting("world", "alice")))
	request := numscriptReplayBatch("frozen-budget", orders...)
	_, err = h.admission.Admit(ctx, request)
	var conflict *domain.ErrTransactionReferenceConflict
	require.ErrorAs(t, err, &conflict)

	_, err = h.admission.Admit(ctx, stateReadSetDestination())
	require.NoError(t, err)
	audit := h.machine.State.NextAuditSequenceID
	_, err = h.admission.Admit(ctx, request)
	var replay *domain.ReplayedFailure
	require.ErrorAs(t, err, &replay)
	require.Equal(t, conflict.Reason(), replay.Reason())
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	last := h.proposals[len(h.proposals)-1]
	require.Equal(t, "reads per batch", last.GetBatch().GetPlanLimitExceeded().GetUnit())
	require.Empty(t, last.GetExecutionPlan().GetAttributes())
}
