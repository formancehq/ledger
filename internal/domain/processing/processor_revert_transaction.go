package processing

import (
	"errors"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func processRevertTransaction(ledger string, order *raftcmdpb.RevertTransactionOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	boundaries := ctx.Boundaries
	s := ctx.Scope
	info := ctx.LedgerInfo

	txKey := domain.TransactionKey{
		LedgerName: ledger,
		ID:         order.GetTransactionId(),
	}

	// Check if transaction exists (ID must be less than next transaction ID)
	if order.GetTransactionId() >= boundaries.GetNextTransactionId() {
		return nil, &domain.ErrTransactionNotFound{TransactionID: order.GetTransactionId()}
	}

	reversionFailure := CheckTransactionReversion(txKey, s.GetReverted)
	if assert.Enabled {
		_, reverted := errors.AsType[*domain.ErrTransactionAlreadyReverted](reversionFailure)
		assert.Sometimes(reverted, "repeat revert rejected", map[string]any{
			"ledger": ledger, "transactionId": order.GetTransactionId(),
		})
	}
	if reversionFailure != nil {
		return nil, reversionFailure
	}

	origState, failure := loadRevertTarget(txKey, order.GetMetadata(), ctx)
	if failure != nil {
		return nil, failure
	}

	revertPostings := domain.ReversePostings(origState.GetPostings())

	// Validate reversed postings against account types.
	if compiled := compiledTypesFor(ctx.CompiledTypes, ledger, info); len(compiled) > 0 {
		if typeErr := validatePostingsAgainstAccountTypes(revertPostings, compiled, info.GetDefaultEnforcementMode()); typeErr != nil {
			return nil, typeErr
		}
	}

	// Reject exhaustion before applying the compensating postings or marking
	// the original transaction reverted. See processCreateTransaction.
	revertTxID := boundaries.GetNextTransactionId()
	advancedTransactionID, exhausted := domain.CheckedNextSequence(revertTxID, domain.SequenceCounterTransactionID)
	if exhausted != nil {
		return nil, exhausted
	}

	var journal *domain.PreparationReadJournal
	if len(ctx.preparation.reads.RemainingReads()) != 0 {
		journal = ctx.preparation.reads
	}
	if failure := ApplyPostings(s, ledger, revertPostings, order.GetForce(), ctx.AssetCache, journal); failure != nil {
		return nil, failure
	}

	// Mark the original transaction as reverted
	s.PutReverted(txKey, true)

	// Consume the preflighted transaction ID for the compensating transaction.
	boundaries.NextTransactionId = advancedTransactionID

	// posting_count and revert_count are no longer maintained on
	// LedgerBoundaries — the usagebuilder derives them from the audit
	// chain. See EN-1420.

	// Resolve the revert timestamp. When at_effective_date is set, the compensating
	// transaction inherits the original's effective timestamp (parity with
	// formancehq/ledger). Otherwise it stamps with the current FSM date.
	// origState.Timestamp is populated at create time on every code path; missing
	// it on an at_effective_date revert means we observed an inconsistent state.
	revertTimestamp := s.GetDate().Mutate()
	if order.GetAtEffectiveDate() {
		if origState.GetTimestamp() == nil {
			assert.Unreachable("effective-date revert target has a timestamp", map[string]any{
				"ledger": ledger, "transactionId": order.GetTransactionId(),
			})

			return nil, &domain.ErrTransactionStateInconsistent{TransactionID: order.GetTransactionId(), Operation: "revert at_effective_date"}
		}

		revertTimestamp = origState.GetTimestamp()
	}

	// Record the reversion on the original transaction's state: the id of the
	// compensating transaction and the effective time it was reverted.
	origState.RevertedByTransaction = revertTxID
	origState.RevertedAt = revertTimestamp
	ctx.stampTransactionUpdate(origState)
	s.TransactionStates().Put(txKey, origState)

	// Store the revert transaction's state (include metadata from the revert
	// order); RevertsTransaction back-links it to the transaction it compensates.
	s.TransactionStates().Put(domain.TransactionKey{LedgerName: ledger, ID: revertTxID}, &commonpb.TransactionState{
		CreatedByLog:       s.GetNextSequenceID(),
		Metadata:           order.GetMetadata(),
		Timestamp:          revertTimestamp,
		Postings:           revertPostings,
		RevertsTransaction: order.GetTransactionId(),
	})

	// Post-commit volumes are part of every persisted transaction: compute
	// them unconditionally from the volume state after the compensating
	// postings applied (before proposal-level persistence handling). The
	// compensating transaction carries its own post-revert snapshot; the
	// original keeps its creation-time snapshot untouched.
	postCommitVolumes, pcvErr := collectPostCommitVolumes(s, ledger, revertPostings, journal)
	if pcvErr != nil {
		return nil, pcvErr
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: order.GetTransactionId(),
				RevertTransaction: &commonpb.Transaction{
					Postings:           revertPostings,
					Metadata:           order.GetMetadata(),
					Timestamp:          revertTimestamp,
					Id:                 revertTxID,
					InsertedAt:         s.GetDate().Mutate(),
					UpdatedAt:          s.GetDate().Mutate(),
					RevertsTransaction: order.GetTransactionId(),
					PostCommitVolumes:  postCommitVolumes,
				},
			},
		},
	}, nil
}

// CheckTransactionReversion uses the supplied store's current reversion state.
func CheckTransactionReversion(key domain.TransactionKey, load func(domain.TransactionKey) (bool, error)) domain.Describable {
	reverted, err := load(key)
	if err != nil {
		return domain.StoreFailure("checking reverted status", err)
	}

	if reverted {
		return &domain.ErrTransactionAlreadyReverted{TransactionID: key.ID}
	}

	return nil
}

// loadRevertTarget validates the covered current state before verifying the
// observation that determined which volume keys admission declared.
func loadRevertTarget(txKey domain.TransactionKey, metadata map[string]*commonpb.MetadataValue, ctx *Context) (*commonpb.TransactionState, domain.Describable) {
	interceptor := domain.AttributeReadInterceptor[commonpb.TransactionStateReader]{
		ValidateBeforeObservation: func(state commonpb.TransactionStateReader) domain.Describable {
			if state.GetPostings().Len() == 0 {
				assert.Unreachable("revert target has nonempty original postings", map[string]any{
					"ledger": txKey.LedgerName, "transactionId": txKey.ID,
				})

				return &domain.ErrTransactionStateInconsistent{TransactionID: txKey.ID, Operation: "revert"}
			}
			if failure := validateMetadataAtApply(metadata, ctx); failure != nil {
				return failure
			}
			if ctx.auditReplay {
				return nil
			}

			return ctx.preparation.requireRevertTargetRead()
		},
	}
	if !ctx.auditReplay {
		interceptor.Journal = ctx.preparation.reads
	}

	state, failure, err := ReadRevertTarget(interceptor, txKey, ctx.Scope.TransactionStates().Get)
	if errors.Is(err, domain.ErrNotFound) {
		assert.Unreachable("revert target has allocated transaction state", map[string]any{
			"ledger": txKey.LedgerName, "transactionId": txKey.ID,
		})

		return nil, &domain.ErrTransactionStateInconsistent{TransactionID: txKey.ID, Operation: "revert"}
	}
	if err != nil {
		return nil, domain.StoreFailure("getting original transaction state", err)
	}
	if errors.Is(failure, domain.ErrStaleInputsResolution) {
		return nil, classifyRevertTargetDivergence(txKey, ctx.batchInitialNextTxID)
	}
	if failure != nil {
		return nil, failure
	}

	return state.Mutate(), nil
}

// ReadRevertTarget observes the presence of the typed transaction slot. Apply
// supplies its validation-before-observation hook to preserve the failure order.
func ReadRevertTarget[T comparable](
	interceptor domain.AttributeReadInterceptor[T],
	key domain.TransactionKey,
	load func(domain.TransactionKey) (T, error),
) (T, domain.Describable, error) {
	return domain.InterceptAttributeRead(interceptor, attrcode.Transaction, key,
		func() (T, error) { return load(key) },
		func(state T) (string, bool) {
			var absent T

			return "", state != absent
		})
}

// A target created earlier in this batch will remain invisible to admission
// on every retry, since rejecting the batch rolls its creation back.
func classifyRevertTargetDivergence(key domain.TransactionKey, initialNextTxID map[string]uint64) domain.Describable {
	initial, ok := initialNextTxID[key.LedgerName]
	if !ok {
		// processApply records the horizon for every ledger it touches before
		// dispatching, so a revert cannot reach here without one. Falling
		// through to the retryable answer would be the worst available failure:
		// a target this batch creates would be classified as merely stale, and
		// the client would re-admit an identical batch forever (invariant #7).
		return &domain.ErrInvalidExecutionPlan{
			Reason_: "revert apply reached the observation check with no recorded batch transaction-id horizon",
		}
	}

	if key.ID >= initial {
		return &domain.ErrRevertTargetCreatedInBatch{TransactionID: key.ID}
	}

	return domain.ErrStaleInputsResolution
}
