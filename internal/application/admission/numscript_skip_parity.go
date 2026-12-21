package admission

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// predictOrderSkip estimates whether an order contributes effects to later
// preparation. It checks only the predicates whose outcomes can change this
// view: reference existence, reversion status and account metadata presence.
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

	existing, _, err := domain.ReadOptionalAttribute(key, func(key domain.TransactionReferenceKey) (*commonpb.TransactionReferenceValue, error) {
		return a.attrs.References.Get(a.store, key.Bytes())
	})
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

// accountMetadataAbsent reports whether an account-metadata key resolves absent,
// checking the intra-batch metadataWrites first (a preceding set makes it
// present; a preceding delete makes it absent) then Pebble — mirroring the state
// the FSM's DeleteMetadata handler sees.
func (a *Admission) accountMetadataAbsent(ledgerName, account, metaKey string, effects *batchEffects) (bool, error) {
	key := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: account},
		Key:        metaKey,
	}

	if effects != nil {
		if write, ok := effects.metadataWrites[key]; ok {
			return write.deleted, nil
		}
	}

	value, err := a.readAccountMetadata(key)
	if err != nil {
		return false, err
	}

	return value == nil, nil
}
