package admission

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
)

const numscriptReplayLedger = "metadata-replay"

func numscriptReplayBatch(key string, requests ...*servicepb.Request) *servicepb.ApplyRequest {
	return &servicepb.ApplyRequest{Variant: &servicepb.ApplyRequest_Unsigned{Unsigned: &servicepb.ApplyBatch{IdempotencyKey: key, Requests: requests}}}
}

func numscriptReplayReference(name, version string) *servicepb.Request {
	transaction := &servicepb.CreateTransactionPayload{ScriptReference: &servicepb.ScriptReference{Name: name, Version: version}}
	action := &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{CreateTransaction: transaction}}

	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{Ledger: numscriptReplayLedger, Action: action}}}
}

func numscriptReplaySave(name, version string) *servicepb.Request {
	return numscriptReplaySaveContent(name, version, `send [USD/2 100] (source = @world destination = @alice)`)
}

func numscriptReplaySaveContent(name, version, content string) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{
		Ledger: numscriptReplayLedger, Name: name, Version: version, Content: content,
	}}}
}

// requireNumscriptNotFoundAudit checks that the last audit entry is the failure
// the client received and that it records the attempted reference order.
func (h *metadataReplayHarness) requireNumscriptNotFoundAudit(t *testing.T, err error) {
	t.Helper()
	ctx := context.Background()
	var failure domain.SerializableError
	require.ErrorAs(t, err, &failure)
	reader, readErr := h.admission.store.NewReadHandle()
	require.NoError(t, readErr)
	defer func() { require.NoError(t, reader.Close()) }()
	entry, readErr := query.ReadLastAuditEntry(reader)
	require.NoError(t, readErr)
	require.NotNil(t, entry.GetFailure())
	facts, readErr := domain.FailureFactsFromDetails(entry.GetFailure().GetDetails())
	require.NoError(t, readErr)
	require.Equal(t, domain.FailureFactsOf(failure), facts)
	items, readErr := query.ReadAuditItems(ctx, reader, entry.GetSequence())
	require.NoError(t, readErr)
	require.Len(t, items, 1)
	order := &raftcmdpb.Order{}
	require.NoError(t, order.UnmarshalVT(items[0].GetSerializedOrder()))
	require.NotNil(t, createTxOf(order).GetNumscriptReference())
	require.Empty(t, createTxOf(order).GetScript().GetPlain())
	require.Nil(t, order.GetTechnical(), "audit items keep business intent only")
}

// TestAdmitMissingNumscriptReferenceIsAuditedAtApply pins that a reference
// admission cannot resolve reaches the FSM, which records the definitive
// refusal with the same reason and context the client receives. A keyed
// refusal stays frozen after the script is saved.
func TestAdmitMissingNumscriptReferenceIsAuditedAtApply(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"1.0.0", "latest"} {
		for _, key := range []string{"", "new-key"} {
			t.Run(version+"/key="+key, func(t *testing.T) {
				t.Parallel()
				h := newMetadataReplayHarness(t)
				ctx := attributedTestContext(context.Background())
				request := numscriptReplayBatch(key, numscriptReplayReference("missing", version))
				audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID

				result, err := h.admission.Admit(ctx, request)
				require.Nil(t, result)
				var notFound *domain.ErrNumscriptNotFound
				require.ErrorAs(t, err, &notFound)
				want := domain.ErrNumscriptNotFound{Name: "missing"}
				if version != "latest" {
					want.Version = version
				}
				require.Equal(t, want, *notFound)
				require.Len(t, h.proposals, 1, "the refusal must be decided at apply")
				require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
				require.Equal(t, sequence, h.machine.State.NextSequenceID)
				h.requireNumscriptNotFoundAudit(t, err)

				if key == "" {
					return
				}

				_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("missing", "1.0.0")))
				require.NoError(t, err)
				audit, sequence = h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
				_, err = h.admission.Admit(ctx, request)
				var replay *domain.ReplayedFailure
				require.ErrorAs(t, err, &replay)
				require.Equal(t, domain.ErrReasonNumscriptNotFound, replay.Reason())
				require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
				require.Equal(t, sequence, h.machine.State.NextSequenceID)
			})
		}
	}
}

// TestAdmitKeyedReferencePlanningFailureIsDecidedAtApply covers a version that
// is missing on a keyed attempt and saved afterwards with content the request
// cannot plan (it passes no value for $dest). The retry replays the frozen
// NUMSCRIPT_NOT_FOUND. A fresh key gets the planning failure from the FSM,
// audited and frozen in turn.
func TestAdmitKeyedReferencePlanningFailureIsDecidedAtApply(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"1.0.0", "latest"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(context.Background())
			request := numscriptReplayBatch("original", numscriptReplayReference("ns", version))

			_, err := h.admission.Admit(ctx, request)
			var notFound *domain.ErrNumscriptNotFound
			require.ErrorAs(t, err, &notFound)

			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("ns", "1.0.0",
				"vars { account $dest }\nsend [USD/2 100] (source = @world destination = $dest)")))
			require.NoError(t, err)

			audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
			_, err = h.admission.Admit(ctx, request)
			var replay *domain.ReplayedFailure
			require.ErrorAs(t, err, &replay)
			require.Equal(t, domain.ErrReasonNumscriptNotFound, replay.Reason())
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			proposals := len(h.proposals)
			request.GetUnsigned().IdempotencyKey = "fresh"
			_, err = h.admission.Admit(ctx, request)
			var failure domain.SerializableError
			require.ErrorAs(t, err, &failure)
			require.NotErrorAs(t, err, &replay)
			require.NotEqual(t, domain.ErrReasonNumscriptNotFound, failure.Reason())
			require.True(t, domain.IsFreezableFailure(failure.Kind()))
			require.Len(t, h.proposals, proposals+1, "the planning failure must be decided at apply")
			require.Equal(t, raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE, h.proposals[proposals].GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal().GetOutcome())
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence, h.machine.State.NextSequenceID)

			_, err = h.admission.Admit(ctx, request)
			require.ErrorAs(t, err, &replay)
			require.Equal(t, failure.Reason(), replay.Reason())
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
		})
	}
}

// TestAdmitNumscriptReferenceReplaysAfterLedgerDelete reproduces the model-test
// sequence: a keyed bulk referencing a library script commits, the ledger is
// deleted (purging its library), and the same key must replay the retained
// outcome. A fresh key is a new attempt and its refusal is audited.
func TestAdmitNumscriptReferenceReplaysAfterLedgerDelete(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"1.0.0", "latest"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(context.Background())
			_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("ns", "1.0.0")))
			require.NoError(t, err)

			request := numscriptReplayBatch("original", numscriptReplayReference("ns", version), numscriptReplayReference("ns", version))
			original, err := h.admission.Admit(ctx, request)
			require.NoError(t, err)
			require.False(t, original.Replayed)
			require.Len(t, original.Logs, 2)

			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", &servicepb.Request{Type: &servicepb.Request_DeleteLedger{DeleteLedger: &servicepb.DeleteLedgerRequest{Name: numscriptReplayLedger}}}))
			require.NoError(t, err)

			audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
			replay, err := h.admission.Admit(ctx, request)
			require.NoError(t, err)
			require.True(t, replay.Replayed)
			require.Equal(t, original.Logs, replay.Logs)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence, h.machine.State.NextSequenceID)

			request.GetUnsigned().IdempotencyKey = "fresh"
			_, err = h.admission.Admit(ctx, request)
			var failure domain.SerializableError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, domain.ErrReasonLedgerDeleted, failure.Reason(), "the deleted ledger is refused before its library is read")
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence, h.machine.State.NextSequenceID)
		})
	}
}

// TestAdmitNumscriptReferenceSavedBeforeApply covers a save proposed before a
// reference whose admission still read the library as absent. Apply sees the
// script but none of its reads were planned, so the reference is rejected as
// retryable without executing or auditing, and the retry re-plans it.
func TestAdmitNumscriptReferenceSavedBeforeApply(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"1.0.0", "latest"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(context.Background())
			h.pendingApplies = make(chan func(), 2)
			saveDone := make(chan error, 1)
			go func() {
				_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("ns", "1.0.0")))
				saveDone <- err
			}()
			applySave := <-h.pendingApplies
			request := numscriptReplayBatch("key", numscriptReplayReference("ns", version))
			referenceDone := make(chan error, 1)
			go func() {
				_, err := h.admission.Admit(ctx, request)
				referenceDone <- err
			}()
			applyReference := <-h.pendingApplies
			missing := h.proposals[1]
			require.Empty(t, missing.GetRequiredCapabilities())
			missingJournal := missing.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal()
			require.Len(t, handlerReads(missing.GetBatch().GetOrders()[0]), 1)
			require.Equal(t, raftcmdpb.PreparationReadJournal_READY, missingJournal.GetOutcome())

			applySave()
			require.NoError(t, <-saveDone)
			audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
			applyReference()
			err := <-referenceDone
			require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
			var miss *state.ErrCoverageMiss
			require.NotErrorAs(t, err, &miss)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID, "the stale rejection is not audited")
			require.Equal(t, sequence, h.machine.State.NextSequenceID)

			h.pendingApplies = nil
			result, err := h.admission.Admit(ctx, request)
			require.NoError(t, err, "the key was not frozen and the retry plans the saved script")
			require.False(t, result.Replayed)
			require.Len(t, result.Logs, 1)
			readyJournal := h.proposals[2].GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal()
			require.NotNil(t, readyJournal)
			require.Equal(t, missingJournal.GetOutcome(), readyJournal.GetOutcome())
			selectorReads := 1
			if version == "latest" {
				selectorReads++
			}
			require.Len(t, handlerReads(h.proposals[2].GetBatch().GetOrders()[0]), selectorReads, "the prepared script needs no VM reads")
		})
	}
}

func TestAdmitMissingNumscriptJournalRespectsBatchOrder(t *testing.T) {
	t.Parallel()

	for _, selector := range []string{"1.0.0", "latest"} {
		t.Run(selector, func(t *testing.T) {
			t.Parallel()

			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			save := numscriptReplaySave("ns", "1.0.0")
			reference := numscriptReplayReference("ns", selector)

			_, err := h.admission.Admit(ctx, numscriptReplayBatch("", reference, save))
			var missing *domain.ErrNumscriptNotFound
			require.ErrorAs(t, err, &missing)
			require.Equal(t, "ns", missing.Name)
			failed := h.proposals[0]

			// A terminal absence must consume the entire journal before it
			// can freeze NUMSCRIPT_NOT_FOUND.
			incomplete := failed.CloneVT()
			incomplete.PredictedIndex = 0
			journal := incomplete.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal()
			require.Len(t, handlerReads(incomplete.GetBatch().GetOrders()[0]), 1)
			journal.Reads = append(journal.Reads, handlerReads(incomplete.GetBatch().GetOrders()[0])[0])
			audit := h.machine.State.NextAuditSequenceID
			require.ErrorContains(t, h.apply(incomplete).Error, "preparation journal read 3: unconsumed reads")
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			// The failed batch left the save unapplied. The reverse order
			// can save the same version and execute it in this batch.
			reference.GetApply().GetAction().GetCreateTransaction().Reference = "occupied"
			result, err := h.admission.Admit(ctx, numscriptReplayBatch("", save, reference))
			require.NoError(t, err)
			require.Len(t, result.Logs, 2)

			// The occupied transaction reference decides the skip before the
			// library lookup. A later order still resolves the saved script.
			skippable := numscriptReplayReference("other", selector)
			skippable.GetApply().GetAction().GetCreateTransaction().Reference = "occupied"
			skippable.GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
			result, err = h.admission.Admit(ctx, numscriptReplayBatch("", skippable,
				numscriptReplaySave("other", "1.0.0"), numscriptReplayReference("other", selector)))
			require.NoError(t, err)
			require.Len(t, result.Logs, 3)
			require.NotNil(t, result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())
			orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
			require.Empty(t, handlerReads(orders[0]))
			require.NotNil(t, orders[2].GetTechnical().GetPreparationReadJournal())
		})
	}
}

func TestAdmitLatestNumscriptKeepsGreaterCommittedVersion(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const lowerScript = "send [USD/2 1] (source = @world destination = @from_overlay)"
	const higherScript = "send [USD/2 1] (source = @world destination = @from_store)"
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("ns", "2.0.0", higherScript)))
	require.NoError(t, err)

	result, err := h.admission.Admit(ctx, numscriptReplayBatch("",
		numscriptReplaySaveContent("ns", "1.0.0", lowerScript),
		numscriptReplayReference("ns", "latest"),
		numscriptReplayReference("ns", "1.0.0"),
	))
	require.NoError(t, err)
	require.Len(t, result.Logs, 3)

	for i, destination := range []string{"from_store", "from_overlay"} {
		postings := result.Logs[i+1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
		require.Len(t, postings, 1)
		require.Equal(t, destination, postings[0].GetDestination())
	}

	orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
	require.Len(t, orders, 3)
	require.Len(t, handlerReads(orders[1]), 2)
	require.Len(t, handlerReads(orders[2]), 1)
}
