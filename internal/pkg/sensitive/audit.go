package sensitive

import "github.com/formancehq/ledger/v3/internal/proto/auditpb"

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
	case *auditpb.AuditEntry_ClusterPolicy:
		// Undecodable bytes leave the outcome unset; the checker reports them.
		if policy, err := outcome.ClusterPolicy.Policy(); err == nil {
			view.Outcome = &auditpb.AuditEntryView_ClusterPolicy{ClusterPolicy: policy}
		}
	}
	for _, item := range items {
		view.Items = append(view.Items, &auditpb.AuditOrderView{
			OrderIndex:  item.GetOrderIndex(),
			LogSequence: item.GetLogSequence(),
		})
	}

	return RedactWith(redactor, view)
}
