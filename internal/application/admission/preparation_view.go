package admission

import (
	"fmt"
	"slices"
	"time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// preparationView pins the durable base at the first state-dependent
// preparation read. It lives only through the ordered preparation pass.
type preparationView struct {
	admission    *Admission
	handle       *dal.ReadHandle
	measurements *preparationMeasurements
}

func (v *preparationView) snapshot() (*dal.ReadHandle, error) {
	if v.handle != nil {
		return v.handle, nil
	}

	start := v.measurements.start()
	handle, err := v.admission.store.NewReadHandle()
	if v.measurements != nil {
		v.measurements.snapshot += time.Since(start)
	}
	if err != nil {
		return nil, fmt.Errorf("opening preparation snapshot: %w", err)
	}

	v.handle = handle

	return handle, nil
}

func (v *preparationView) close() {
	if v.handle != nil {
		// Close releases the snapshot and lifecycle lock; there is no write to confirm.
		_ = v.handle.Close()
	}
}

// predictOrderSkip finds conflicts that persist on every path reaching a
// later order. Apply decides whether to audit the skip using its current state.
func (v *preparationView) predictOrderSkip(order *raftcmdpb.Order, ledgerName string, effects *batchEffects) (bool, error) {
	allowed := order.GetLedgerScoped().GetApply().GetSkippableReasons()
	if len(allowed) == 0 {
		return false, nil
	}

	switch data := order.GetLedgerScoped().GetApply().GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction, *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		intent, _ := domain.ExecutionIntentFor(order.GetLedgerScoped().GetApply())
		if !intent.ReferenceConflictIsSkippable(allowed) {
			return false, nil
		}

		return v.referenceExists(ledgerName, intent.Reference, effects)

	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		if !slices.Contains(allowed, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED) {
			return false, nil
		}

		return v.transactionReverted(ledgerName, data.RevertTransaction.GetTransactionId(), effects)
	default:
		return false, nil
	}
}

// referenceExists reads the same reference attribute that apply checks before
// execution. A predecessor carrying a reference must either create a
// transaction, skip because the reference already exists, or abort the batch.
func (v *preparationView) referenceExists(ledgerName, reference string, effects *batchEffects) (bool, error) {
	key := domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: reference}

	if effects != nil && effects.hasReference(key) {
		return true, nil
	}

	snapshot, err := v.snapshot()
	if err != nil {
		return false, err
	}

	existing, err := v.admission.attrs.References.Get(snapshot, key.Bytes())
	if err != nil {
		return false, err
	}

	return existing != nil, nil
}

// transactionReverted reports whether a transaction is already reverted,
// checking the intra-batch revertedTxs set first (a preceding successful revert
// in this batch) then the Pebble reversion bitset — mirroring
// processRevertTransaction's GetReverted probe against the FSM's mutated bitset.
func (v *preparationView) transactionReverted(ledgerName string, txID uint64, effects *batchEffects) (bool, error) {
	key := domain.TransactionKey{LedgerName: ledgerName, ID: txID}

	if effects != nil && effects.hasReverted(key) {
		return true, nil
	}

	snapshot, err := v.snapshot()
	if err != nil {
		return false, err
	}

	bs, err := query.ReadReversionBitset(snapshot, ledgerName)
	if err != nil {
		return false, err
	}

	return domain.IsTransactionReverted(key, bs), nil
}

// prepareRevertTarget records the presence read that supplies posting coverage.
// A projected already-reverted skip stops before this read, as it does in apply.
func (v *preparationView) prepareRevertTarget(key domain.TransactionKey, order *raftcmdpb.Order, needs *plan.Coverage, budget *domain.PreparationReadBudget) ([]*commonpb.Posting, error) {
	journal := continueOrderJournal(budget, order)
	state, journalErr, readErr := processing.ReadRevertTarget(
		domain.AttributeReadInterceptor[*commonpb.TransactionState]{Journal: &journal}, key,
		func(key domain.TransactionKey) (*commonpb.TransactionState, error) {
			addTransactionTargetNeeds(needs, key.LedgerName, key.ID)
			snapshot, err := v.snapshot()
			if err != nil {
				return nil, err
			}

			return v.admission.attrs.Transaction.Get(snapshot, key.Bytes())
		})
	if readErr != nil {
		return nil, preparationReadFailure(readErr)
	}
	if journalErr != nil {
		return nil, journalErr
	}

	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)

	return state.GetPostings(), nil
}
