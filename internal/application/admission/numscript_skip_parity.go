package admission

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// predictOrderSkip mirrors the FSM's matchOrderSkip decision at admission fold
// time so admission's batch overlay contains exactly the effects the FSM will
// actually apply. ProcessOrders drops a skip-tolerant order's overlay when the
// sub-processor returns a whitelisted skippable error (matchOrderSkip), leaving
// no balance / metadata / reference / reverted trace for later orders. If
// admission folded that skipped order's effects into batchEffects anyway, a
// later Numscript would bind phantom predecessor
// effects and be rejected STALE_INPUTS_RESOLUTION forever.
//
// The prediction is a PURE function of the order plus the resolved batch state
// (predecessors' effects layered over the pre-batch Pebble snapshot) — the same
// horizon the FSM's mutated WriteSet exposes when it reaches the order. It
// reproduces only the skip predicates that leave a fold-relevant trace:
//
//   - CreateTransaction or ExecuteNumscript / TRANSACTION_REFERENCE_CONFLICT — the FSM rejects when
//     the reference already exists (processCreateTransaction's dry prologue).
//     Admission checks the intra-batch createdReferences set first, then Pebble.
//   - RevertTransaction / TRANSACTION_ALREADY_REVERTED — the FSM rejects when the
//     transaction is already reverted (processRevertTransaction's bitset probe).
//     Admission checks the intra-batch revertedTxs set first, then the Pebble
//     reversion bitset.
//   - Chart edits / ACCOUNT_TYPE_ALREADY_EXISTS or ACCOUNT_TYPE_NOT_FOUND —
//     preserve the chart when apply discards an attempted addition/removal.
//   - DeleteMetadata / METADATA_NOT_FOUND — the FSM rejects when the targeted
//     account-metadata key is absent. DeleteMetadata's only fold-relevant effect
//     is a tombstone; predicting the skip prevents folding a phantom tombstone.
//
// A predecessor whose skippable_reasons whitelist does not cover the reason it
// would hit is NOT skipped by the FSM (matchOrderSkip returns false), so it is
// applied and its effects DO count — this function returns false for that case,
// letting the caller fold as usual.
func (a *Admission) predictOrderSkip(order *raftcmdpb.Order, ledgerName string, effects *batchEffects) (bool, error) {
	allowed := order.GetLedgerScoped().GetApply().GetSkippableReasons()
	if len(allowed) == 0 {
		// No opt-in: matchOrderSkip never converts a failure into a skip, so
		// the order either applies (effects count) or fails the whole batch.
		return false, nil
	}

	switch data := order.GetLedgerScoped().GetApply().GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction, *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		apply := order.GetLedgerScoped().GetApply()
		if !skipsOnReferenceConflict(apply) {
			return false, nil
		}

		return a.referenceExists(ledgerName, transactionReference(apply), effects)

	case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
		if !slices.Contains(allowed, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED) {
			return false, nil
		}

		return a.transactionReverted(ledgerName, data.RevertTransaction.GetTransactionId(), effects)

	case *raftcmdpb.LedgerApplyOrder_AddAccountType:
		if !slices.Contains(allowed, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS) {
			return false, nil
		}
		if effects.ephemeral == nil {
			effects.ephemeral = newEphemeralMetadata(nil)
		}
		chart, err := effects.ephemeral.chart(a, order)
		if err != nil {
			return false, err
		}
		decision := accounttype.ValidateAddition(chart.types, data.AddAccountType.GetAccountType())

		return decision != nil && decision.Reason() == domain.ErrReasonAccountTypeAlreadyExists, nil
	case *raftcmdpb.LedgerApplyOrder_RemoveAccountType:
		if !slices.Contains(allowed, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_NOT_FOUND) || data.RemoveAccountType.GetName() == "" {
			return false, nil
		}
		if effects.ephemeral == nil {
			effects.ephemeral = newEphemeralMetadata(nil)
		}
		chart, err := effects.ephemeral.chart(a, order)
		if err != nil {
			return false, err
		}
		_, exists := chart.types[data.RemoveAccountType.GetName()]

		return !exists, nil
	case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
		// Only account-targeted deletes leave a fold-relevant tombstone; a
		// transaction-targeted delete is not observable by a later meta().
		acct, isAcct := data.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_Account)
		if !isAcct {
			return false, nil
		}

		if !slices.Contains(allowed, commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND) {
			return false, nil
		}

		return a.accountMetadataAbsent(ledgerName, acct.Account.GetAddr(), data.DeleteMetadata.GetKey(), effects)

	default:
		return false, nil
	}
}

// skipsOnReferenceConflict reports whether the FSM can skip this order on its
// transaction reference, which it checks before it looks at the script: a
// CreateTransaction or ExecuteNumscript that carries a reference and
// whitelists TRANSACTION_REFERENCE_CONFLICT.
func skipsOnReferenceConflict(apply *raftcmdpb.LedgerApplyOrder) bool {
	return transactionReference(apply) != "" &&
		slices.Contains(apply.GetSkippableReasons(), commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT)
}

func transactionReference(apply *raftcmdpb.LedgerApplyOrder) string {
	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		return data.CreateTransaction.GetReference()
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		return data.ExecuteNumscript.GetReference()
	default:
		return ""
	}
}

// referenceExists reports whether a transaction reference is already registered,
// checking the intra-batch createdReferences set first (a preceding successful
// create in this batch) then Pebble — mirroring processCreateTransaction's read
// of TransactionReferences against the FSM's mutated WriteSet.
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

	return bs.Test(txID), nil
}

// accountMetadataAbsent reports whether an account-metadata key resolves absent,
// using the same pending writes and predicted closures as Numscript discovery.
func (a *Admission) accountMetadataAbsent(ledgerName, account, metaKey string, effects *batchEffects) (bool, error) {
	source := admissionValueSource{admission: a, ledgerName: ledgerName, effects: effects}
	_, present, err := source.Metadata(account, metaKey)

	return !present, err
}
