package admission

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// predictOrderSkip finds conflicts that persist on every path reaching a
// later order. Apply decides whether to audit the skip using its current state.
func (a *Admission) predictOrderSkip(order *raftcmdpb.Order, ledgerName string, effects *batchEffects) (bool, error) {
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

		return a.referenceExists(ledgerName, intent.Reference, effects)

	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		if !slices.Contains(allowed, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED) {
			return false, nil
		}

		return a.transactionReverted(ledgerName, data.RevertTransaction.GetTransactionId(), effects)
	default:
		return false, nil
	}
}

// referenceExists reads the same reference attribute that apply checks before
// execution. A predecessor carrying a reference must either create a
// transaction, skip because the reference already exists, or abort the batch.
func (a *Admission) referenceExists(ledgerName, reference string, effects *batchEffects) (bool, error) {
	key := domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: reference}

	if effects != nil && effects.hasReference(key) {
		return true, nil
	}

	existing, err := a.attrs.References.Get(a.store, key.Bytes())
	if err != nil {
		return false, err
	}

	return existing != nil, nil
}

// transactionReverted reports whether a transaction is already reverted,
// checking the intra-batch revertedTxs set first (a preceding successful revert
// in this batch) then the Pebble reversion bitset — mirroring
// processRevertTransaction's GetReverted probe against the FSM's mutated bitset.
//
// The bitset lives under a per-ledger Pebble key range, so the read needs an
// iterator: *dal.Store exposes only point lookups (PebbleGetter), so we take a
// short-lived direct read handle (holds dbMu.RLock for its lifetime, does not
// block compactions) and close it before returning.
func (a *Admission) transactionReverted(ledgerName string, txID uint64, effects *batchEffects) (bool, error) {
	key := domain.TransactionKey{LedgerName: ledgerName, ID: txID}

	if effects != nil && effects.hasReverted(key) {
		return true, nil
	}

	handle, err := a.store.NewDirectReadHandle()
	if err != nil {
		return false, err
	}
	defer func() { _ = handle.Close() }()

	bs, err := query.ReadReversionBitset(handle, ledgerName)
	if err != nil {
		return false, err
	}

	return domain.IsTransactionReverted(key, bs), nil
}
