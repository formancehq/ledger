package processing

import "github.com/formancehq/ledger/v3/internal/domain"

// AuditTransactionMetadataView resolves field presence for the isolated replay.
// Transaction headers retain the creation log that identifies their version.
type AuditTransactionMetadataView interface {
	HasTransactionMetadata(tx domain.TransactionKey, createdByLog uint64, field string) (bool, error)
}

// AuditTransactionMetadataScope is replay-only. Accepted log effects stage
// mutations after any per-order rollback, rather than from within a handler.
type AuditTransactionMetadataScope interface {
	AuditTransactionMetadata() AuditTransactionMetadataView
}
