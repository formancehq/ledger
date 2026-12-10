package readstore

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// AuditFieldStorageKey maps the public field to its readstore discriminator.
func AuditFieldStorageKey(field commonpb.AuditField) (byte, bool) {
	name, known := commonpb.AuditFieldName(field)
	if !known {
		return 0, false
	}

	return auditFieldByName(name)
}

// AuditFieldBit identifies one of the eight secondary fields in the selection.
func AuditFieldBit(field byte) byte { return 1 << (field - 1) }

// AuditFieldName is the audit query field's public spelling.
func AuditFieldName(field byte) string {
	switch field {
	case AuditFieldOutcome:
		return "outcome"
	case AuditFieldLedger:
		return "ledger"
	case AuditFieldCallerSubject:
		return "caller_subject"
	case AuditFieldOrderType:
		return "order_type"
	case AuditFieldTimestamp:
		return "timestamp"
	case AuditFieldProposalID:
		return "proposal_id"
	case AuditFieldLogSeq:
		return "log_seq"
	case AuditFieldIdempotencyKey:
		return "idempotency_key"
	default:
		return fmt.Sprintf("unknown(%d)", field)
	}
}

func auditFieldByName(name string) (byte, bool) {
	for field := AuditFieldOutcome; field <= AuditFieldIdempotencyKey; field++ {
		if name == AuditFieldName(field) {
			return field, true
		}
	}

	return 0, false
}
