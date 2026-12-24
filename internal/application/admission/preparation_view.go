package admission

import (
	"errors"
	"fmt"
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

// prepareOrderSkip evaluates the same conflict and reversion rules as apply,
// using the speculative view before deciding whether later preparation is needed.
func (v *preparationView) prepareOrderSkip(order *raftcmdpb.Order, ledgerName string, effects *batchEffects, journal *domain.PreparationReadJournal) (bool, error) {
	apply := order.GetLedgerScoped().GetApply()
	var failure domain.Describable
	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction, *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		intent, _ := domain.ExecutionIntentFor(apply)
		if intent.Reference == "" || journal == nil && !intent.ReferenceConflictIsSkippable(apply.GetSkippableReasons()) {
			return false, nil
		}
		key := domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: intent.Reference}
		failure = processing.CheckTransactionReference(key, journal, func(key domain.TransactionReferenceKey) (commonpb.TransactionReferenceValueReader, error) {
			return v.transactionReference(key, effects)
		})
	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		key := domain.TransactionKey{LedgerName: ledgerName, ID: data.RevertTransaction.GetTransactionId()}
		failure = processing.CheckTransactionReversion(key, func(key domain.TransactionKey) (bool, error) {
			return v.transactionReverted(key, effects)
		})
	}

	if failure == nil {
		return false, nil
	}
	if _, ok := errors.AsType[domain.UncommittedFailure](failure); ok {
		return false, failure
	}

	return processing.OrderFailureIsSkippable(order, failure), nil
}

func (v *preparationView) transactionReference(key domain.TransactionReferenceKey, effects *batchEffects) (commonpb.TransactionReferenceValueReader, error) {
	if effects != nil && effects.hasReference(key) {
		return (&commonpb.TransactionReferenceValue{}).AsReader(), nil
	}
	snapshot, err := v.snapshot()
	if err != nil {
		return nil, err
	}
	existing, err := v.admission.attrs.References.Get(snapshot, key.Bytes())

	return existing.AsReader(), err
}

// transactionReverted reports whether a transaction is already reverted,
// checking the intra-batch revertedTxs set first (a preceding successful revert
// in this batch) then the Pebble reversion bitset — mirroring
// processRevertTransaction's GetReverted probe against the FSM's mutated bitset.
func (v *preparationView) transactionReverted(key domain.TransactionKey, effects *batchEffects) (bool, error) {
	if effects != nil && effects.hasReverted(key) {
		return true, nil
	}

	snapshot, err := v.snapshot()
	if err != nil {
		return false, err
	}

	bs, err := query.ReadReversionBitset(snapshot, key.LedgerName)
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
