package processing

import "github.com/formancehq/ledger/v3/internal/proto/commonpb"

// AuditAccountTypeView reads the effective policy of the isolated replay,
// including types from earlier successful orders in this proposal.
// Implementations may visit unordered definitions. The live Scope does not
// supply this view; only an audited replay may read these scratch rows.
type AuditAccountTypeView interface {
	LedgerAccountTypeExists(ledger, name string) (bool, error)
	VisitLedgerAccountTypes(ledger string, visit func(string, commonpb.AccountTypeReader) bool) error
}

// AuditAccountTypeScope is optional and read-only. Successful policy
// changes are staged from their emitted logs, after any skip decision.
type AuditAccountTypeScope interface {
	AuditAccountTypes() AuditAccountTypeView
}
