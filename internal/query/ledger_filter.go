package query

import (
	"strings"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// LedgerPredicate selects from active ledgers enriched through one main-store
// snapshot. Ledger metadata has no secondary index or cross-ledger schema;
// predicates compare the stored value's type without schema coercion.
type LedgerPredicate func(*commonpb.LedgerInfo) bool

// CompileLedgerFilter validates the complete tree before opening a listing
// cursor. Direct reads have no parameter-binding context.
func CompileLedgerFilter(filter *commonpb.QueryFilter) (LedgerPredicate, error) {
	if err := domain.ValidateFilterForTarget(filter, commonpb.QueryTarget_QUERY_TARGET_LEDGERS); err != nil {
		return nil, err
	}

	return compileLedgerFilter(filter)
}

func compileLedgerFilter(filter *commonpb.QueryFilter) (LedgerPredicate, error) {
	if filter == nil {
		return func(*commonpb.LedgerInfo) bool { return true }, nil
	}
	switch node := filter.GetFilter().(type) {
	case *commonpb.QueryFilter_And:
		return compileLedgerBoolean(node.And.GetFilters(), true)
	case *commonpb.QueryFilter_Or:
		return compileLedgerBoolean(node.Or.GetFilters(), false)
	case *commonpb.QueryFilter_Not:
		child, err := compileLedgerFilter(node.Not.GetFilter())
		if err != nil {
			return nil, err
		}

		return func(info *commonpb.LedgerInfo) bool { return !child(info) }, nil
	case *commonpb.QueryFilter_LedgerName:
		switch match := node.LedgerName.GetMatch().(type) {
		case *commonpb.LedgerNameCondition_Exact:
			return func(info *commonpb.LedgerInfo) bool { return info.GetName() == match.Exact }, nil
		case *commonpb.LedgerNameCondition_Contains:
			return func(info *commonpb.LedgerInfo) bool { return strings.Contains(info.GetName(), match.Contains) }, nil
		}
	case *commonpb.QueryFilter_Field:
		return compileLedgerMetadata(node.Field)
	}

	return nil, &domain.ErrFilterCompilation{Detail: "unsupported ledger filter condition"}
}

func compileLedgerBoolean(filters []*commonpb.QueryFilter, and bool) (LedgerPredicate, error) {
	predicates := make([]LedgerPredicate, 0, len(filters))
	for _, filter := range filters {
		predicate, err := compileLedgerFilter(filter)
		if err != nil {
			return nil, err
		}
		predicates = append(predicates, predicate)
	}

	return func(info *commonpb.LedgerInfo) bool {
		for _, predicate := range predicates {
			if predicate(info) != and {
				return !and
			}
		}

		return and
	}, nil
}

func compileLedgerMetadata(field *commonpb.FieldCondition) (LedgerPredicate, error) {
	var match func(*commonpb.MetadataValue) bool
	switch condition := field.GetCondition().(type) {
	case *commonpb.FieldCondition_StringCond:
		value, err := resolveString(condition.StringCond, nil)
		if err != nil {
			return nil, err
		}
		match = func(metadata *commonpb.MetadataValue) bool {
			actual, ok := metadata.GetType().(*commonpb.MetadataValue_StringValue)

			return ok && actual.StringValue == value
		}
	case *commonpb.FieldCondition_BoolCond:
		value, err := resolveBool(condition.BoolCond, nil)
		if err != nil {
			return nil, err
		}
		match = func(metadata *commonpb.MetadataValue) bool {
			actual, ok := metadata.GetType().(*commonpb.MetadataValue_BoolValue)

			return ok && actual.BoolValue == value
		}
	case *commonpb.FieldCondition_IntCond:
		bounds, err := resolveIntBounds(condition.IntCond, nil)
		if err != nil {
			return nil, err
		}
		match = func(metadata *commonpb.MetadataValue) bool {
			var value int64
			switch actual := metadata.GetType().(type) {
			case *commonpb.MetadataValue_IntValue:
				value = actual.IntValue
			case *commonpb.MetadataValue_DatetimeValue:
				value = actual.DatetimeValue
			case *commonpb.MetadataValue_UintValue:
				c := condition.IntCond
				if minimum := c.GetMin(); c.Min != nil && minimum >= 0 {
					bound := uint64(minimum)
					if actual.UintValue < bound || (actual.UintValue == bound && c.GetMinExclusive()) {
						return false
					}
				}
				if maximum := c.GetMax(); c.Max != nil {
					if maximum < 0 {
						return false
					}
					bound := uint64(maximum)
					if actual.UintValue > bound || (actual.UintValue == bound && c.GetMaxExclusive()) {
						return false
					}
				}

				return true
			default:
				return false
			}

			return !bounds.empty && (!bounds.hasMin || value >= bounds.min) && (!bounds.hasMax || value < bounds.max)
		}
	case *commonpb.FieldCondition_UintCond:
		bounds, err := resolveUintBounds(condition.UintCond, nil)
		if err != nil {
			return nil, err
		}
		match = func(metadata *commonpb.MetadataValue) bool {
			var value uint64
			switch actual := metadata.GetType().(type) {
			case *commonpb.MetadataValue_UintValue:
				value = actual.UintValue
			case *commonpb.MetadataValue_IntValue:
				if actual.IntValue < 0 {
					return false
				}
				value = uint64(actual.IntValue)
			case *commonpb.MetadataValue_DatetimeValue:
				if actual.DatetimeValue < 0 {
					return false
				}
				value = uint64(actual.DatetimeValue)
			default:
				return false
			}

			return !bounds.empty && (!bounds.hasMin || value >= bounds.min) && (!bounds.hasMax || value < bounds.max)
		}
	case *commonpb.FieldCondition_ExistsCond:
		match = func(metadata *commonpb.MetadataValue) bool {
			if metadata.GetType() == nil {
				return false
			}
			_, null := metadata.GetType().(*commonpb.MetadataValue_NullValue)

			return !null || condition.ExistsCond.GetIncludeNull()
		}
	default:
		return nil, &domain.ErrFilterCompilation{Detail: "unsupported ledger metadata condition"}
	}
	key := field.GetField().GetMetadata()

	return func(info *commonpb.LedgerInfo) bool {
		value, exists := info.GetMetadata()[key]

		return exists && match(value)
	}, nil
}
