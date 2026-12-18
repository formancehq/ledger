package sensitive

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ProjectAuditEntry builds the public audit view from the stored header and
// optional per-order details. The view holds no raw order or signature bytes.
func ProjectAuditEntry(redactor *Service, entry *auditpb.AuditEntry, items []*auditpb.AuditItem) *auditpb.AuditEntryView {
	if entry == nil {
		return nil
	}

	view := &auditpb.AuditEntryView{
		Sequence:             entry.GetSequence(),
		Timestamp:            entry.GetTimestamp(),
		ProposalId:           entry.GetProposalId(),
		OrderCount:           entry.GetOrderCount(),
		Ledgers:              entry.GetLedgers(),
		Hash:                 entry.GetHash(),
		HashVersion:          entry.GetHashVersion(),
		CallerSnapshot:       entry.GetCallerSnapshot(),
		Idempotency:          entry.GetIdempotency(),
		SigningKeyId:         entry.GetSignature().GetKeyId(),
		RequiredCapabilities: entry.GetRequiredCapabilities(),
	}
	switch outcome := entry.GetOutcome().(type) {
	case *auditpb.AuditEntry_Success:
		view.Outcome = &auditpb.AuditEntryView_Success{Success: outcome.Success}
	case *auditpb.AuditEntry_Failure:
		view.Outcome = &auditpb.AuditEntryView_Failure{Failure: outcome.Failure}
	}
	for _, item := range items {
		summary := &auditpb.AuditOrderView{
			OrderIndex:  item.GetOrderIndex(),
			LogSequence: item.GetLogSequence(),
			OrderType:   "unknown",
		}
		order := &raftcmdpb.Order{}
		if err := order.UnmarshalVT(item.GetSerializedOrder()); err == nil {
			summary.OrderType = domain.AuditOrderType(order)
			summary.Ledger = order.GetLedgerScoped().GetLedger()
		}
		view.Items = append(view.Items, summary)
	}

	return RedactWith(redactor, view)
}
