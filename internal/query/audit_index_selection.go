package query

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// AuditIndexRequirements returns the exact field incarnations required by a
// validated filter in the pinned primary view.
func AuditIndexRequirements(filter *commonpb.QueryFilter, registry indexes.Lookup) ([]readstore.AuditFieldRequirement, error) {
	var requirements []readstore.AuditFieldRequirement
	var seen byte
	err := visitAuditReferences(filter, func(field commonpb.AuditField, key byte) error {
		bit := readstore.AuditFieldBit(key)
		if seen&bit != 0 {
			return nil
		}
		seen |= bit
		id := indexes.AuditID(field)
		index, err := indexes.Find(registry, "", id)
		if err != nil {
			return err
		}
		if index == nil {
			return &domain.BusinessError{Err: &domain.ErrIndexNotFound{Index: indexes.Canonical(id)}}
		}
		stamp := index.GetCreatedAt().GetData()
		if stamp == 0 {
			return fmt.Errorf("audit index %s has no creation date", indexes.Canonical(id))
		}
		requirements = append(requirements, readstore.AuditFieldRequirement{Key: key, CreatedAt: stamp})

		return nil
	})

	return requirements, err
}

func visitAuditReferences(filter *commonpb.QueryFilter, visit func(commonpb.AuditField, byte) error) error {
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
		field := node.Audit.GetField()
		if field == commonpb.AuditField_AUDIT_FIELD_SEQUENCE {
			return nil
		}
		key, ok := readstore.AuditFieldStorageKey(field)
		if !ok {
			return fmt.Errorf("invariant: validated audit field has no availability mapping: %s", node.Audit.GetField())
		}

		return visit(field, key)
	default:
		return fmt.Errorf("invariant: validated audit filter has unsupported node %T", node)
	}
	for _, child := range children {
		if err := visitAuditReferences(child, visit); err != nil {
			return err
		}
	}

	return nil
}
