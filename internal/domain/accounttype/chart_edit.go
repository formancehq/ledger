package accounttype

import (
	"maps"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// ValidateAddition decides whether a chart addition can take effect without
// mutating the chart. Admission and apply use the same error precedence.
func ValidateAddition(types map[string]*commonpb.AccountType, at *commonpb.AccountType) domain.Describable {
	if len(at.GetName()) > domain.MaxAccountTypeNameLength {
		return domain.ErrAccountTypeNameTooLong
	}
	if len(at.GetPattern()) > domain.MaxAccountTypePatternLength {
		return domain.ErrAccountTypePatternTooLong
	}
	if at == nil || at.GetName() == "" {
		return &domain.ErrInvalidPattern{Pattern: "", Details: "account type name is required"}
	}

	newSegments, err := ParsePattern(at.GetPattern())
	if err != nil {
		return &domain.ErrInvalidPattern{Pattern: at.GetPattern(), Details: err.Error()}
	}

	if err := ValidateSegmentTypes(newSegments, at.GetSegmentTypes()); err != nil {
		return &domain.ErrInvalidPattern{Pattern: at.GetPattern(), Details: err.Error()}
	}

	if _, exists := types[at.GetName()]; exists {
		return &domain.ErrAccountTypeAlreadyExists{Name: at.GetName()}
	}

	// Check for conflicts with existing account types. Iterate names in sorted
	// order so the selected conflict (surfaced in the chain-bound
	// ErrAccountTypeConflict → AuditFailure) is identical on every replica —
	// a raw map range could pick a different conflicting type per node
	// (invariant #2). See EN-1521.
	for _, existingName := range slices.Sorted(maps.Keys(types)) {
		existing := types[existingName]
		existingSegments, parseErr := ParsePattern(existing.GetPattern())
		if parseErr != nil {
			continue
		}

		if PatternsConflict(newSegments, existingSegments) {
			return &domain.ErrAccountTypeConflict{
				NewPattern:      at.GetPattern(),
				ExistingName:    existingName,
				ExistingPattern: existing.GetPattern(),
			}
		}
	}

	return nil
}
