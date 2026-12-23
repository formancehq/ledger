package admission

import (
	"fmt"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// preparationView pins the durable base at the first state-dependent
// preparation read. It lives only through the ordered preparation pass.
type preparationView struct {
	admission *Admission
	handle    *dal.ReadHandle
}

func (v *preparationView) snapshot() (*dal.ReadHandle, error) {
	if v.handle != nil {
		return v.handle, nil
	}

	handle, err := v.admission.store.NewReadHandle()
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

// resolveNumscriptReference supplies the admission view to the shared resolver.
func (v *preparationView) resolveNumscriptReference(overlay *bulkOverlay, ledgerName string, name, version string, journal *domain.PreparationReadJournal) (string, string, error) {
	info, failure, readErr := numscript.ResolveReference(ledgerName, name, version, journal,
		func(key domain.NumscriptVersionKey) (string, error) {
			return v.latestNumscriptVersion(overlay, key)
		},
		func(key domain.NumscriptEntryKey) (commonpb.NumscriptInfoReader, error) {
			if content, ok := overlay.numscriptEntries.Get(key); ok {
				return (&commonpb.NumscriptInfo{Content: content, Version: key.Version}).AsReader(), nil
			}

			snapshot, err := v.snapshot()
			if err != nil {
				return nil, err
			}
			attrs := v.admission.attrs
			info, err := query.ReadNumscript(attrs.NumscriptVersion, attrs.NumscriptContent, snapshot, key.LedgerName, key.Name, key.Version)

			return info.AsReader(), err
		})
	if failure != nil {
		return "", "", failure
	}
	if readErr != nil {
		return "", "", readErr
	}

	return info.GetContent(), info.GetVersion(), nil
}

// prepareRevertTarget records the presence read that supplies posting coverage.
// A projected already-reverted skip stops before this read, as it does in apply.
func (v *preparationView) prepareRevertTarget(key domain.TransactionKey, order *raftcmdpb.Order) ([]*commonpb.Posting, error) {
	var journal domain.PreparationReadJournal
	state, journalErr, readErr := domain.ReadPreparationAttribute(&journal, dal.SubAttrTransaction, key,
		func() (*commonpb.TransactionState, error) {
			snapshot, err := v.snapshot()
			if err != nil {
				return nil, err
			}

			return v.admission.attrs.Transaction.Get(snapshot, key.Bytes())
		},
		func(state *commonpb.TransactionState) (string, bool) {
			return "", state != nil
		})
	if readErr != nil {
		return nil, fmt.Errorf("reading transaction state: %w", readErr)
	}
	if journalErr != nil {
		return nil, journalErr
	}

	orderTechnical(order).PreparationReadJournal = &raftcmdpb.PreparationReadJournal{Reads: journal.Reads()}

	return state.GetPostings(), nil
}

func (v *preparationView) latestNumscriptVersion(overlay *bulkOverlay, key domain.NumscriptVersionKey) (string, error) {
	version, _ := overlay.numscriptLatest.Get(key)
	snapshot, err := v.snapshot()
	if err != nil {
		return "", err
	}
	persisted, err := query.ReadNumscriptLatestVersion(v.admission.attrs.NumscriptVersion, snapshot, key.LedgerName, key.Name)
	if err != nil {
		return "", err
	}
	if numscript.GreaterVersion(persisted, version) {
		return persisted, nil
	}

	return version, nil
}

func (v *preparationView) prepareNumscriptSave(order *raftcmdpb.Order, overlay *bulkOverlay, budget *domain.PreparationReadBudget) error {
	ledger := order.GetLedgerScoped()
	save := ledger.GetSaveNumscript()
	key := domain.NumscriptEntryKey{LedgerName: ledger.GetLedger(), Name: save.GetName(), Version: save.GetVersion()}
	journal := budget.NewJournal()
	exists, _, failure, err := numscript.ReadSaveInputs(&journal, key,
		func(key domain.NumscriptEntryKey) (bool, error) {
			if _, found := overlay.numscriptEntries.Get(key); found {
				return true, nil
			}
			snapshot, err := v.snapshot()
			if err != nil {
				return false, err
			}
			content, err := v.admission.attrs.NumscriptContent.Get(snapshot, key.Bytes())

			return content != nil, err
		},
		func(key domain.NumscriptVersionKey) (string, error) {
			return v.latestNumscriptVersion(overlay, key)
		})
	if err != nil {
		return preparationReadFailure(err)
	}
	if failure != nil {
		return failure
	}
	orderTechnical(order).PreparationReadJournal = &raftcmdpb.PreparationReadJournal{Reads: journal.Reads()}
	if !exists {
		overlay.recordNumscriptSave(key.LedgerName, key.Name, key.Version, save.GetContent())
	}

	return nil
}
