package oracle

import (
	"maps"
	"slices"
	"strings"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// ExecuteNumscript runs its script exactly as a scripted CreateTransaction
// does, with no postings and no force. It differs only when the script
// produces no postings: account metadata alone then commits as an
// account_metadata_updated log, with no transaction.

// CreateOf returns the create a request runs: its CreateTransaction, or the one
// an ExecuteNumscript runs as. Nil for any other request.
func CreateOf(req *servicepb.Request) *servicepb.CreateTransactionPayload {
	action := req.GetApply().GetAction()
	if ct := action.GetCreateTransaction(); ct != nil {
		return ct
	}

	ex := action.GetExecuteNumscript()
	if ex == nil {
		return nil
	}

	return &servicepb.CreateTransactionPayload{
		Script:          ex.GetScript(),
		ScriptReference: ex.GetScriptReference(),
		Timestamp:       ex.GetTimestamp(),
		Metadata:        ex.GetMetadata(),
		AccountMetadata: ex.GetAccountMetadata(),
		Reference:       ex.GetReference(),
	}
}

// executeConflict reports an ExecuteNumscript naming both an inline script and
// a reference. Any script message counts, even one with an empty body.
func executeConflict(req *servicepb.Request) bool {
	ex := req.GetApply().GetAction().GetExecuteNumscript()

	return ex.GetScript() != nil && ex.GetScriptReference() != nil
}

// executeContentReason is admission's content check for an ExecuteNumscript:
// it needs an inline body or a named reference (SCRIPT_REQUIRED), then follows
// the create rules.
func executeContentRejection(req *servicepb.Request) *rejection {
	ex := req.GetApply().GetAction().GetExecuteNumscript()
	if ex == nil {
		return nil
	}

	if ex.GetScript().GetPlain() == "" && ex.GetScriptReference().GetName() == "" {
		return refuse("SCRIPT_REQUIRED", nil)
	}

	return createContentRejection(CreateOf(req))
}

// applyMetadataOnly settles an ExecuteNumscript whose script produced no
// postings. Transaction metadata cannot ride along with account metadata, an
// execution with neither is empty, and a metadata-only commit takes no
// reference. The addresses then pass the same address and chart checks as a
// transaction's account metadata.
func (s *LedgerState) applyMetadataOnly(ct *servicepb.CreateTransactionPayload, product scriptProduct, budget *commandBudget) OrderResult {
	hasTxMeta := len(product.txMeta) > 0 || len(ct.GetMetadata()) > 0
	hasAccountMeta := slices.ContainsFunc(slices.Collect(maps.Values(product.accountMeta)), func(values map[string]*commonpb.MetadataValue) bool {
		return len(values) > 0
	}) || hasAccountMetadataValues(ct.GetAccountMetadata())

	switch {
	case hasTxMeta && hasAccountMeta:
		return refuse("METADATA_ONLY_TRANSACTION_METADATA", nil).order()
	case !hasAccountMeta:
		return refuse("EMPTY_TRANSACTION", nil).order()
	case ct.GetReference() != "":
		return refuse("METADATA_ONLY_REFERENCE", nil).order()
	}

	_, accountMetadata := mergeScriptMetadata(ct, product)
	commitBudget, r := budget.transactionRejection(ct, nil, accountMetadata, true)
	if r != nil {
		return r.order()
	}
	if r := s.accountMetadataAddressRejection(accountMetadata); r != nil {
		return r.order()
	}
	commitBudget()

	for account, mm := range accountMetadata {
		for key, val := range mm.GetValues() {
			s.setAccountMeta(MetaKey{Address: account, Key: key}, val)
		}
	}

	return OrderResult{OK: true, AccountMetadata: accountMetadata, MetadataOnly: true}
}

func hasAccountMetadataValues(accountMetadata map[string]*commonpb.MetadataMap) bool {
	for _, mm := range accountMetadata {
		if len(mm.GetValues()) > 0 {
			return true
		}
	}

	return false
}

// canonicalAccountMetadata renders per-account metadata account-sorted, each
// map as canonicalMetadata renders it.
func canonicalAccountMetadata(accountMetadata map[string]*commonpb.MetadataMap) string {
	parts := make([]string, 0, len(accountMetadata))
	for _, account := range slices.Sorted(maps.Keys(accountMetadata)) {
		parts = append(parts, "acct:"+account+"|"+canonicalMetadata(accountMetadata[account].GetValues()))
	}

	return strings.Join(parts, ";")
}
