package accounttype

import (
	"cmp"
	"iter"
	"slices"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// CompiledType holds an account type with its pre-parsed pattern segments,
// avoiding repeated ParsePattern calls in the hot path. Original is the
// read-only account type view (never the cached mutable pointer), so a
// compiled result cannot mutate the source ledger configuration through an
// alias.
type CompiledType struct {
	Segments    []PatternSegment
	Specificity int
	Original    commonpb.AccountTypeReader
}

// CompileTypes pre-parses all account types into CompiledType entries.
// Types with invalid patterns are silently skipped.
// Variable segments are annotated with constraints from the proto segment_types map.
// The output is sorted by name for deterministic ordering across nodes.
func CompileTypes(types map[string]*commonpb.AccountType) []CompiledType {
	// Sort keys for deterministic iteration order.
	names := make([]string, 0, len(types))
	for name := range types {
		names = append(names, name)
	}

	slices.Sort(names)

	return compileTypes(names, func(name string) (commonpb.AccountTypeReader, bool) {
		at := types[name]
		if at == nil {
			return nil, false
		}

		return at.AsReader(), true
	})
}

// CompileTypesReader pre-parses account types without cloning the owning
// ledger. It consumes the immutable LedgerInfo account-types reader directly,
// so read-only validation paths never materialise a mutable AccountTypes map.
func CompileTypesReader(types commonpb.LedgerInfo_AccountTypesMapReader) []CompiledType {
	if types == nil {
		return nil
	}

	names := make([]string, 0, types.Len())
	types.Range(func(name string, _ commonpb.AccountTypeReader) bool {
		names = append(names, name)

		return true
	})

	slices.Sort(names)

	return compileTypes(names, types.Get)
}

func compileTypes(names []string, get func(name string) (commonpb.AccountTypeReader, bool)) []CompiledType {
	compiled := make([]CompiledType, 0, len(names))

	for _, name := range names {
		at, ok := get(name)
		if !ok || at == nil {
			continue
		}

		if entry, ok := CompileType(at); ok {
			compiled = append(compiled, entry)
		}
	}

	return compiled
}

// CompileType prepares one definition without allocating a collection of types.
func CompileType(at commonpb.AccountTypeReader) (CompiledType, bool) {
	segments, err := ParsePattern(at.GetPattern())
	if err != nil {
		return CompiledType{}, false
	}
	if err := validateSegmentTypesReader(segments, at.GetSegmentTypes()); err != nil {
		return CompiledType{}, false
	}

	return CompiledType{Segments: segments, Specificity: Specificity(segments), Original: at}, true
}

// PatternsConflict returns true if two parsed patterns can match the same
// address with the same specificity. Two patterns conflict when they have the
// same number of segments, the same specificity, and at every position the
// segments are compatible (both fixed with the same value, or at least one is
// variable).
func PatternsConflict(a, b []PatternSegment) bool {
	if len(a) != len(b) {
		return false
	}

	if Specificity(a) != Specificity(b) {
		return false
	}

	for i := range a {
		// Two fixed segments must match literally to overlap.
		if a[i].Kind == SegmentFixed && b[i].Kind == SegmentFixed {
			if a[i].Value != b[i].Value {
				return false
			}
		}
		// If at least one is variable, any value could match — compatible.
	}

	return true
}

// FindMatchingType finds the best matching account type for an address using
// longest-match (highest specificity). Returns nil if no type matches.
func FindMatchingType(
	address string,
	compiled []CompiledType,
) commonpb.AccountTypeReader {
	return FindMatchingTypeStream(address, slices.Values(compiled))
}

// FindMatchingTypeStream chooses the same best match from ordered definitions.
// For ties, callers must supply definitions in the same name order as CompileTypes.
func FindMatchingTypeStream(address string, compiled iter.Seq[CompiledType]) commonpb.AccountTypeReader {
	var (
		best     commonpb.AccountTypeReader
		bestSpec = -1
		bestLen  = 0
	)

	for ct := range compiled {
		if _, ok := MatchAddress(address, ct.Segments); !ok {
			continue
		}

		if compareMatchRank(ct, bestSpec, bestLen) > 0 {
			best = ct.Original
			bestSpec = ct.Specificity
			bestLen = len(ct.Segments)
		}
	}

	return best
}

// FindMatchingTypeReader matches one address without compiling the whole
// configuration. Map iteration is unordered; an explicit tie on the map
// key preserves the result of CompileTypesReader's name ordering.
func FindMatchingTypeReader(address string, definitions commonpb.LedgerInfo_AccountTypesMapReader) commonpb.AccountTypeReader {
	if definitions == nil {
		return nil
	}

	return FindMatchingNamedTypeStream(address, definitions.Range)
}

// FindMatchingNamedTypeStream matches unordered definitions without building
// a names index. The map key, rather than the embedded definition name,
// breaks equal-rank ties.
func FindMatchingNamedTypeStream(address string, definitions iter.Seq2[string, commonpb.AccountTypeReader]) commonpb.AccountTypeReader {
	var best commonpb.AccountTypeReader
	var bestName string
	bestSpec, bestLen := -1, 0
	for name, definition := range definitions {
		if definition == nil {
			continue
		}
		entry, valid := CompileType(definition)
		if !valid {
			continue
		}
		if _, matched := MatchAddress(address, entry.Segments); !matched {
			continue
		}
		if rank := compareMatchRank(entry, bestSpec, bestLen); rank > 0 || (rank == 0 && name < bestName) {
			best, bestName = definition, name
			bestSpec, bestLen = entry.Specificity, len(entry.Segments)
		}
	}

	return best
}

func compareMatchRank(candidate CompiledType, bestSpecificity, bestLength int) int {
	return cmp.Or(cmp.Compare(candidate.Specificity, bestSpecificity), cmp.Compare(bestLength, len(candidate.Segments)))
}
