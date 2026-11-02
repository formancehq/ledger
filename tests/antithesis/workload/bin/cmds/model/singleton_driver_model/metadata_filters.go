package main

import (
	"math"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// Metadata Field filters. The compiler serves a Field condition from the
// per-(target, key) metadata index: the key must be DECLARED in the target's
// schema (else index-not-found), the index must be READY, and the condition
// kind must be compatible with the declared type (validateAndCoerceCondition —
// else FILTER_COMPILATION_ERROR). The index holds each entity's CURRENT value
// coerced to the declared type (CoerceToDeclaredType at write, replace
// semantics, deletes remove rows), so evaluation coerces the stored value the
// same way and compares under the condition kind.

// --- constructors ----------------------------------------------------------

func fieldRef(key string) *ledgerpb.FieldRef {
	return &ledgerpb.FieldRef{Metadata: key}
}

func filterFieldString(key, value string) *ledgerpb.QueryFilter {
	return &ledgerpb.QueryFilter{Filter: &ledgerpb.QueryFilter_Field{Field: &ledgerpb.FieldCondition{
		Field: fieldRef(key),
		Condition: &ledgerpb.FieldCondition_StringCond{StringCond: &ledgerpb.StringCondition{
			Value: &ledgerpb.StringCondition_Hardcoded{Hardcoded: value},
		}},
	}}}
}

// filterFieldInt matches key values in [lo, hi], both bounds inclusive; nil
// leaves a side open.
func filterFieldInt(key string, lo, hi *int64) *ledgerpb.QueryFilter {
	return &ledgerpb.QueryFilter{Filter: &ledgerpb.QueryFilter_Field{Field: &ledgerpb.FieldCondition{
		Field:     fieldRef(key),
		Condition: &ledgerpb.FieldCondition_IntCond{IntCond: &ledgerpb.IntCondition{Min: lo, Max: hi}},
	}}}
}

// filterFieldUint matches key values in [lo, hi], both bounds inclusive; nil
// leaves a side open.
func filterFieldUint(key string, lo, hi *uint64) *ledgerpb.QueryFilter {
	return &ledgerpb.QueryFilter{Filter: &ledgerpb.QueryFilter_Field{Field: &ledgerpb.FieldCondition{
		Field:     fieldRef(key),
		Condition: &ledgerpb.FieldCondition_UintCond{UintCond: &ledgerpb.UintCondition{Min: lo, Max: hi}},
	}}}
}

func filterFieldBool(key string, value bool) *ledgerpb.QueryFilter {
	return &ledgerpb.QueryFilter{Filter: &ledgerpb.QueryFilter_Field{Field: &ledgerpb.FieldCondition{
		Field: fieldRef(key),
		Condition: &ledgerpb.FieldCondition_BoolCond{BoolCond: &ledgerpb.BoolCondition{
			Value: &ledgerpb.BoolCondition_Hardcoded{Hardcoded: value},
		}},
	}}}
}

func filterFieldExists(key string, includeNull bool) *ledgerpb.QueryFilter {
	return &ledgerpb.QueryFilter{Filter: &ledgerpb.QueryFilter_Field{Field: &ledgerpb.FieldCondition{
		Field:     fieldRef(key),
		Condition: &ledgerpb.FieldCondition_ExistsCond{ExistsCond: &ledgerpb.ExistsCondition{IncludeNull: includeNull}},
	}}}
}

// --- evaluation ------------------------------------------------------------

// matchFieldCondition evaluates a Field leaf against an entity's stored
// metadata under the declared types. The index stores the value coerced to the
// declared type, so the model coerces identically (the server's own
// ConvertMetadataValue) before comparing. An undeclared key or a missing value
// has no index row and never matches.
func matchFieldCondition(declared oracle.Map[string, ledgerpb.MetadataType], lookup func(string) (*ledgerpb.MetadataValue, bool), fc *ledgerpb.FieldCondition) bool {
	key := fc.GetField().GetMetadata()

	declaredType, ok := declared.Get(key)
	if !ok {
		return false
	}

	stored, present := lookup(key)
	if !present {
		return false
	}

	coerced := stored
	if !ledgerpb.TypeMatches(stored, declaredType) {
		coerced = ledgerpb.ConvertMetadataValue(stored, declaredType)
	}

	switch c := fc.GetCondition().(type) {
	case *ledgerpb.FieldCondition_ExistsCond:
		if c.ExistsCond.GetIncludeNull() {
			return true
		}
		_, isNull := coerced.GetType().(*ledgerpb.MetadataValue_NullValue)

		return !isNull
	case *ledgerpb.FieldCondition_StringCond:
		sv, isStr := coerced.GetType().(*ledgerpb.MetadataValue_StringValue)

		return isStr && sv.StringValue == c.StringCond.GetHardcoded()
	case *ledgerpb.FieldCondition_BoolCond:
		bv, isBool := coerced.GetType().(*ledgerpb.MetadataValue_BoolValue)

		return isBool && bv.BoolValue == c.BoolCond.GetHardcoded()
	case *ledgerpb.FieldCondition_IntCond:
		// Datetime shares the order-preserving int64 index encoding, so an int
		// range scans datetime rows too (validateAndCoerceCondition admits it).
		// On an unsigned-declared field the compiler coerces the int bounds
		// into a uint condition (coerceIntToUint), so a UintValue matches by
		// the same numeric bounds; negative bounds never reach here — they are
		// a compilation rejection (fieldKindMismatch).
		switch t := coerced.GetType().(type) {
		case *ledgerpb.MetadataValue_IntValue:
			return matchIntBounds(c.IntCond, t.IntValue)
		case *ledgerpb.MetadataValue_DatetimeValue:
			return matchIntBounds(c.IntCond, t.DatetimeValue)
		case *ledgerpb.MetadataValue_UintValue:
			uc, ok := intCondAsUint(c.IntCond)

			return ok && matchUintBounds(uc, t.UintValue)
		default:
			return false
		}
	case *ledgerpb.FieldCondition_UintCond:
		uv, isUint := coerced.GetType().(*ledgerpb.MetadataValue_UintValue)

		return isUint && matchUintBounds(c.UintCond, uv.UintValue)
	default:
		return false
	}
}

// intCondAsUint mirrors the compiler's coerceIntToUint: the int bounds carried
// into the unsigned domain, ok=false on a negative bound (the compiler rejects
// those, so a match verdict is never reached).
func intCondAsUint(cond *ledgerpb.IntCondition) (*ledgerpb.UintCondition, bool) {
	uc := &ledgerpb.UintCondition{
		MinExclusive: cond.GetMinExclusive(),
		MaxExclusive: cond.GetMaxExclusive(),
	}

	if cond.Min != nil {
		bound := cond.GetMin()
		if bound < 0 {
			return nil, false
		}

		v := uint64(bound)
		uc.Min = &v
	}

	if cond.Max != nil {
		bound := cond.GetMax()
		if bound < 0 {
			return nil, false
		}

		v := uint64(bound)
		uc.Max = &v
	}

	return uc, true
}

// fieldKindMismatch reports whether f contains a Field leaf whose condition
// kind is incompatible with the key's declared type — the shapes
// validateAndCoerceCondition rejects with FILTER_COMPILATION_ERROR
// (InvalidArgument). Undeclared keys are NOT mismatches: the compiler rejects
// them earlier as index-not-found. The compiler only reaches the coercion
// check after requireIndexReady, so a mismatch verdict competes with the
// not-ready rejection — validateFieldMismatchProbe accepts either.
func fieldKindMismatch(ls oracle.LedgerState, f *ledgerpb.QueryFilter, target ledgerpb.QueryTarget) bool {
	return anyLeaf(f, func(leaf *ledgerpb.QueryFilter) bool {
		x, ok := leaf.GetFilter().(*ledgerpb.QueryFilter_Field)
		if !ok {
			return false
		}

		declaredType, ok := declaredFieldTypes(ls, target).Get(x.Field.GetField().GetMetadata())
		if !ok {
			return false
		}

		switch cond := x.Field.GetCondition().(type) {
		case *ledgerpb.FieldCondition_ExistsCond:
			return false
		case *ledgerpb.FieldCondition_IntCond:
			// Signed and datetime verbatim; unsigned via coerceIntToUint,
			// which rejects negative bounds.
			if ledgerpb.IsSignedType(declaredType) || ledgerpb.IsDatetimeType(declaredType) {
				return false
			}

			if ledgerpb.IsUnsignedType(declaredType) {
				return (cond.IntCond.Min != nil && cond.IntCond.GetMin() < 0) ||
					(cond.IntCond.Max != nil && cond.IntCond.GetMax() < 0)
			}

			return true
		case *ledgerpb.FieldCondition_UintCond:
			return !ledgerpb.IsUnsignedType(declaredType)
		case *ledgerpb.FieldCondition_StringCond:
			return declaredType != ledgerpb.MetadataType_METADATA_TYPE_STRING
		case *ledgerpb.FieldCondition_BoolCond:
			return declaredType != ledgerpb.MetadataType_METADATA_TYPE_BOOL
		default:
			return false
		}
	})
}

// declaredFieldTypes returns the declared-type map matching a query target.
func declaredFieldTypes(ls oracle.LedgerState, target ledgerpb.QueryTarget) oracle.Map[string, ledgerpb.MetadataType] {
	if target == ledgerpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
		return ls.TransactionFieldTypes()
	}

	return ls.AccountFieldTypes()
}

// --- generation ------------------------------------------------------------

// fieldSeed is one declared (key, type) with an optional committed value the
// generator can aim a hit at.
type fieldSeed struct {
	key          string
	declaredType ledgerpb.MetadataType
	sample       *ledgerpb.MetadataValue
}

// sampleFieldSeeds snapshots the declared fields of the target plus one stored
// value per key (coerced-comparable as-is; the generator coerces itself).
// Caller holds c.mu (like the other committed-state samplers).
func sampleFieldSeeds(ls oracle.LedgerState, target ledgerpb.QueryTarget) []fieldSeed {
	var seeds []fieldSeed
	for key, dt := range declaredFieldTypes(ls, target).All() {
		seed := fieldSeed{key: key, declaredType: dt}

		if target == ledgerpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
			for _, rec := range ls.Txs().All() {
				if v, ok := rec.Metadata()[key]; ok {
					seed.sample = v

					break
				}
			}
		} else {
			for mk, v := range ls.Metadata().All() {
				if mk.Key == key {
					seed.sample = v

					break
				}
			}
		}

		seeds = append(seeds, seed)
	}

	return seeds
}

// genFieldLeaf rolls a kind-compatible Field leaf on a declared key, aiming
// bounds/values at a committed sample when one exists so the filter actually
// straddles live rows. A numeric range sometimes comes out as two half-range
// leaves on the key under And. One-in-eight it deliberately rolls a kind-MISMATCHED
// leaf (the FILTER_COMPILATION_ERROR probe). Returns nil when the target has
// no declared fields.
func genFieldLeaf(src *generation.Source, seeds []fieldSeed) *commonpb.QueryFilter {
	if len(seeds) == 0 {
		return nil
	}

	seed := seeds[src.Intn(len(seeds))]

	// Coerce the sample to the declared type — the value space the index holds.
	var coerced *ledgerpb.MetadataValue
	if seed.sample != nil {
		coerced = seed.sample
		if !ledgerpb.TypeMatches(coerced, seed.declaredType) {
			coerced = ledgerpb.ConvertMetadataValue(coerced, seed.declaredType)
		}
	}

	if oneIn(src, 6) {
		return filterFieldExists(seed.key, oneIn(src, 2))
	}

	switch {
	case seed.declaredType == commonpb.MetadataType_METADATA_TYPE_STRING:
		if sv, ok := coerced.GetType().(*commonpb.MetadataValue_StringValue); ok && !oneIn(src, 4) {
			return filterFieldString(seed.key, sv.StringValue)
		}

		return filterFieldString(seed.key, "absent-value")
	case seed.declaredType == commonpb.MetadataType_METADATA_TYPE_BOOL:
		return filterFieldBool(seed.key, oneIn(src, 2))
	case ledgerpb.IsUnsignedType(seed.declaredType):
		center := src.Uint64Range(0, 1024-1)
		if uv, ok := coerced.GetType().(*commonpb.MetadataValue_UintValue); ok && !oneIn(src, 4) {
			center = uv.UintValue
		}

		lo, hi := uintBound(src, center, true), uintBound(src, center, false)
		if lo != nil && hi != nil && oneIn(src, 3) {
			// The range as two half-ranges on one key under And, the shape the
			// compiler merges into a single scan.
			low, high := filterFieldUint(seed.key, lo, nil), filterFieldUint(seed.key, nil, hi)
			rollExclusiveUint(src, low.GetField().GetUintCond())
			rollExclusiveUint(src, high.GetField().GetUintCond())

			return filterAnd(low, high)
		}

		f := filterFieldUint(seed.key, lo, hi)
		rollExclusiveUint(src, f.GetField().GetUintCond())

		return f
	default:
		// Signed and datetime both take int bounds.
		var center int64
		switch t := coerced.GetType().(type) {
		case *ledgerpb.MetadataValue_IntValue:
			center = t.IntValue
		case *ledgerpb.MetadataValue_DatetimeValue:
			center = t.DatetimeValue
		default:
			center = src.Int63n(1024)
		}

		lo, hi := intBound(src, center, true), intBound(src, center, false)
		if lo != nil && hi != nil && oneIn(src, 3) {
			low, high := filterFieldInt(seed.key, lo, nil), filterFieldInt(seed.key, nil, hi)
			rollExclusiveInt(src, low.GetField().GetIntCond())
			rollExclusiveInt(src, high.GetField().GetIntCond())

			return filterAnd(low, high)
		}

		f := filterFieldInt(seed.key, lo, hi)
		rollExclusiveInt(src, f.GetField().GetIntCond())

		return f
	}
}

// rollExclusiveUint makes each present bound exclusive one time in four.
func rollExclusiveUint(src *generation.Source, cond *commonpb.UintCondition) {
	if cond.Min != nil {
		cond.MinExclusive = oneIn(src, 4)
	}

	if cond.Max != nil {
		cond.MaxExclusive = oneIn(src, 4)
	}
}

// rollExclusiveInt makes each present bound exclusive one time in four.
func rollExclusiveInt(src *generation.Source, cond *commonpb.IntCondition) {
	if cond.Min != nil {
		cond.MinExclusive = oneIn(src, 4)
	}

	if cond.Max != nil {
		cond.MaxExclusive = oneIn(src, 4)
	}
}

// genMismatchedFieldLeaf rolls a bare Field leaf whose condition kind the
// declared type rejects — the FILTER_COMPILATION_ERROR probe. Emitted only at
// the top level so the rejection attribution stays unambiguous. Returns nil
// when the target declares no fields.
func genMismatchedFieldLeaf(src *generation.Source, seeds []fieldSeed) *commonpb.QueryFilter {
	if len(seeds) == 0 {
		return nil
	}

	seed := seeds[src.Intn(len(seeds))]

	switch {
	case seed.declaredType == ledgerpb.MetadataType_METADATA_TYPE_STRING:
		return filterFieldBool(seed.key, true)
	case seed.declaredType == ledgerpb.MetadataType_METADATA_TYPE_BOOL:
		lo := int64(0)

		return filterFieldInt(seed.key, &lo, nil)
	case ledgerpb.IsUnsignedType(seed.declaredType):
		return filterFieldString(seed.key, "x")
	default:
		return filterFieldString(seed.key, "x")
	}
}

// intBound rolls a bound around center: lower ≤ center for lo, ≥ center for
// hi, occasionally open (nil) and occasionally an extremum of the type, where
// the compiler's bound arithmetic has no room left.
func intBound(src *generation.Source, center int64, lo bool) *int64 {
	if oneIn(src, 4) {
		return nil
	}

	if oneIn(src, 8) {
		v := generation.Choice(src, []int64{math.MinInt64, math.MaxInt64})

		return &v
	}

	delta := src.Int63n(64)
	v := center + delta
	if lo {
		v = center - delta
	}

	return &v
}

func uintBound(src *generation.Source, center uint64, lo bool) *uint64 {
	if oneIn(src, 4) {
		return nil
	}

	if oneIn(src, 8) {
		v := generation.Choice(src, []uint64{0, math.MaxUint64})

		return &v
	}

	delta := src.Uint64Range(0, 64-1)
	v := center + delta
	if lo {
		if delta > center {
			delta = center
		}
		v = center - delta
	}

	return &v
}
