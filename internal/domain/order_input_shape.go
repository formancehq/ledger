package domain

import (
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ValidateLedgerApplyInputShape checks transaction source selection before
// generated validation descends into explicit postings. Resolved Numscript
// postings remain the FSM's responsibility.
func ValidateLedgerApplyInputShape(apply *raftcmdpb.LedgerApplyOrder) ledgerproto.ValidationError {
	var transaction *raftcmdpb.CreateTransactionOrder
	var execute *raftcmdpb.ExecuteNumscriptOrder
	var executeSelected bool
	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		transaction = data.CreateTransaction
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		executeSelected = true
		execute = data.ExecuteNumscript
	default:
		return nil
	}

	var hasPostings bool
	var hasInlineScript bool
	var reference *raftcmdpb.NumscriptReference
	if executeSelected {
		hasInlineScript = execute.GetScript() != nil && execute.GetScript().GetPlain() != ""
		reference = execute.GetNumscriptReference()
	} else {
		hasPostings = len(transaction.GetPostings()) > 0
		hasInlineScript = transaction.GetScript() != nil && transaction.GetScript().GetPlain() != ""
		reference = transaction.GetNumscriptReference()
	}
	refPresent := reference != nil
	refValid := refPresent && reference.GetName() != ""
	if executeSelected && !hasInlineScript && !refValid {
		return ErrScriptRequired
	}
	if hasPostings && (hasInlineScript || refPresent) {
		return ErrPostingsAndScriptConflict
	}
	if !hasPostings && !hasInlineScript && !refValid {
		return ErrEmptyTransaction
	}
	// An unnamed reference alongside an inline script does not select a stored
	// Numscript. Validate its version only when it selects a named script.
	if refValid {
		return reference.ValidateInput()
	}

	return nil
}
