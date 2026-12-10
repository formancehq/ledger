package query

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// ValidateAuditIndexSelection checks references independently of compilation:
// an optimizer proving a branch empty cannot waive field availability. Validate
// the whole grammar first to preserve InvalidArgument priority and bound depth.
func ValidateAuditIndexSelection(filter *commonpb.QueryFilter, disabled byte) error {
	if err := ValidateAuditFilter(filter); err != nil {
		return err
	}

	return validateAuditReferences(filter, disabled)
}

func validateAuditReferences(filter *commonpb.QueryFilter, disabled byte) error {
	if filter == nil {
		return nil
	}
	var children []*commonpb.QueryFilter
	switch node := filter.GetFilter().(type) {
	case *commonpb.QueryFilter_And:
		children = node.And.GetFilters()
	case *commonpb.QueryFilter_Or:
		children = node.Or.GetFilters()
	case *commonpb.QueryFilter_Audit:
		var field byte
		switch node.Audit.GetField() {
		case commonpb.AuditField_AUDIT_FIELD_SEQUENCE:
			return nil
		case commonpb.AuditField_AUDIT_FIELD_OUTCOME:
			field = readstore.AuditFieldOutcome
		case commonpb.AuditField_AUDIT_FIELD_LEDGER:
			field = readstore.AuditFieldLedger
		case commonpb.AuditField_AUDIT_FIELD_CALLER_SUBJECT:
			field = readstore.AuditFieldCallerSubject
		case commonpb.AuditField_AUDIT_FIELD_ORDER_TYPE:
			field = readstore.AuditFieldOrderType
		case commonpb.AuditField_AUDIT_FIELD_TIMESTAMP:
			field = readstore.AuditFieldTimestamp
		case commonpb.AuditField_AUDIT_FIELD_PROPOSAL_ID:
			field = readstore.AuditFieldProposalID
		case commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE:
			field = readstore.AuditFieldLogSeq
		case commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY:
			field = readstore.AuditFieldIdempotencyKey
		default:
			return fmt.Errorf("invariant: validated audit field has no availability mapping: %s", node.Audit.GetField())
		}
		if disabled&readstore.AuditFieldBit(field) != 0 {
			return &domain.BusinessError{Err: domain.ErrAuditDisabled}
		}

		return nil
	default:
		return fmt.Errorf("invariant: validated audit filter has unsupported node %T", node)
	}
	for _, child := range children {
		if err := validateAuditReferences(child, disabled); err != nil {
			return err
		}
	}

	return nil
}
