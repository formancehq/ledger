package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// MaxFilterDepth bounds the recursion depth of compile() over QueryFilter
// protos (#341). The bound lives in internal/domain as the single source of
// truth (see domain.MaxFilterDepth) so the prepared-query write-time walk
// (domain.ValidateFilterForTarget) caps at the exact same value the compiler
// enforces here at execute time; re-exported as a package-local const so this
// package's existing references read unchanged.
const MaxFilterDepth = domain.MaxFilterDepth

// ErrFilterTooDeep is returned by Compile when the QueryFilter recursion
// exceeds MaxFilterDepth. Sourced from domain so the execute-time and
// write-time paths return the same sentinel.
var ErrFilterTooDeep = domain.ErrFilterTooDeep

// compileCtx holds the immutable context threaded through the recursive
// compilation pipeline. All fields are set once at the entry point and
// read (never mutated) by every sub-function, except depth which is
// incremented by the recursive boolean combinators.
type compileCtx struct {
	kb           *dal.KeyBuilder
	pebbleReader dal.PebbleReader
	indexReader  dal.PebbleReader
	target       commonpb.QueryTarget
	ledgerName   string
	params       map[string]*commonpb.ParameterValue
	schema       map[string]*commonpb.MetadataFieldSchema
	info         *commonpb.LedgerInfo
	// indexRegistry resolves the bucket-scoped Index registry for checkIndexed.
	// Callers wire a Pebble-backed reader (see indexes.NewPebbleReader); a nil
	// reader is treated as "no indexes registered" — every index-bound filter
	// fails with ErrIndexNotFound, which matches the contract for callers that
	// don't carry indexes (tests, ad-hoc compilation outside the server path).
	indexRegistry indexes.Lookup
	// indexVersionFor resolves the per-replica forward-encoding
	// current_version for an IndexID canonical string. The closure
	// MUST read through the same snapshot/reader the iteration uses
	// — otherwise a concurrent atomic version switch can hand the
	// query a version that does not match the snapshot's keyspace.
	// Returns 0 when the local replica has not yet completed a build
	// (BUILDING in the conventional sense), and a non-nil error on
	// read failure. Compile uses it to pick the right v_n keyspace
	// and to refuse early with ErrIndexBuilding when no live keyspace
	// exists yet.
	indexVersionFor readstore.IndexVersionResolver
	// pin is the main-store handle's applied sequence: metadata / exists
	// index leaves resolve their event groups at this sequence, so index
	// selection observes exactly the state the rest of the query reads
	// (EN-1748). Callers obtain it from AlignedIndexSnapshot, which
	// guarantees indexReader's fold cursor covers it.
	pin     uint64
	profile *QueryProfile
	depth   int
}

// metadataCtx holds the per-field context used only by type-specific
// metadata condition compilers (string, int, uint, bool, exists).
type metadataCtx struct {
	prefix    []byte
	namespace string
	metaKey   string
	// version is the per-replica forward-encoding version resolved
	// by compileFieldCondition for this metadata index. Sub-compilers
	// (compileExistsCondition in particular) use it to build the
	// version-aware eidx prefix.
	version uint32
}

// Compile translates a QueryFilter proto into an ascending EntityIterator tree
// using the borrowed inputs in options. A non-nil Profile tracks the iterator
// tree.
func Compile(filter *commonpb.QueryFilter, options CompileOptions) (readstore.EntityIterator, error) {
	return compileEntry[readstore.Asc](filter, options)
}

// CompileReverse is Compile in descending order, so a descending page seeks to
// its cursor and stops after the page lookahead instead of draining every
// match and reversing the result.
func CompileReverse(filter *commonpb.QueryFilter, options CompileOptions) (readstore.ReverseIterator, error) {
	return compileEntry[readstore.Desc](filter, options)
}

func compileEntry[D readstore.Direction](filter *commonpb.QueryFilter, options CompileOptions) (readstore.Iterator[D], error) {
	// Reject unsupported targets before constructing or reading any iterator.
	if !isSupportedTarget(options.Target) {
		return nil, domain.NewFilterCompilationError("unsupported query target %v", options.Target)
	}

	return compile[D](newCompileCtx(options), filter)
}

// compile is the internal recursive entry point. The depth counter
// guards against malicious deeply-nested QueryFilter protos (#341).
//
// Every compile* function is generic over the page direction D. Only the leaf
// constructors in leaves[D] and the profile labels (dirName) depend on it;
// validation, bound resolution and composition are the same code for both
// directions.
func compile[D readstore.Direction](ctx *compileCtx, filter *commonpb.QueryFilter) (readstore.Iterator[D], error) {
	if filter == nil {
		return compileUniverse[D](ctx)
	}

	if ctx.depth >= MaxFilterDepth {
		return nil, ErrFilterTooDeep
	}

	ctx.depth++
	defer func() { ctx.depth-- }()

	// Single source of truth for per-target condition validity: reject any
	// condition kind not declared valid on this target before dispatching to its
	// compiler. This replaces the per-compiler / per-arm target guards that used
	// to be scattered across this switch and the individual compilers
	// (reverted → TX, accountHasAsset → ACCOUNTS, builtin uint → TX, log
	// fields → LOGS). The verdict comes from commonpb.targetConditionValidity,
	// which the REST decode layer also consults, so the two layers cannot drift.
	// A ConditionKindUnknown (nil / unmapped arm) is never valid and is caught
	// here loudly (invariant #7: never silently admit or drop a condition).
	if err := rejectInvalidCondition(ctx.target, filter); err != nil {
		return nil, err
	}

	switch f := filter.GetFilter().(type) {
	case *commonpb.QueryFilter_Field:
		return compileFieldCondition[D](ctx, f.Field)
	case *commonpb.QueryFilter_Address:
		return compileAddressMatch[D](ctx, f.Address)
	case *commonpb.QueryFilter_And:
		return compileAnd[D](ctx, f.And)
	case *commonpb.QueryFilter_Or:
		return compileOr[D](ctx, f.Or)
	case *commonpb.QueryFilter_Not:
		return compileNot[D](ctx, f.Not)
	case *commonpb.QueryFilter_Reference:
		return compileReferenceCondition[D](ctx, f.Reference)
	case *commonpb.QueryFilter_Reverted:
		return compileRevertedCondition[D](ctx, f.Reverted)
	case *commonpb.QueryFilter_AccountHasAsset:
		return compileAccountHasAssetCondition[D](ctx, f.AccountHasAsset)
	case *commonpb.QueryFilter_BuiltinUint:
		return compileBuiltinUintCondition[D](ctx, f.BuiltinUint)
	case *commonpb.QueryFilter_LogBuiltinUint:
		return compileLogBuiltinUintCondition[D](ctx, f.LogBuiltinUint)
	case *commonpb.QueryFilter_LogId:
		return compileLogIdCondition[D](ctx, f.LogId.GetCond())
	case *commonpb.QueryFilter_Ledger:
		return compileLedgerCondition[D](ctx, f.Ledger)
	default:
		return nil, domain.NewFilterCompilationError("unknown filter type: %T", filter.GetFilter())
	}
}

// rejectInvalidCondition validates a single QueryFilter node against the
// authoritative per-target validity table (commonpb.targetConditionValidity),
// returning a uniform, actionable error when the condition is not valid on the
// target, then against domain.ValidateFilterLeaf, the shape rules prepared
// queries are also validated with at write time. Combinators are always valid;
// recursion into their children is handled by the compile* combinators, each of
// which re-enters compile() and thus re-runs this check per child.
func rejectInvalidCondition(target commonpb.QueryTarget, filter *commonpb.QueryFilter) error {
	kind := commonpb.ConditionKindOf(filter)
	if !commonpb.ConditionValidForTarget(target, kind) {
		return domain.NewFilterCompilationError(
			"condition %q is not valid on target %s",
			kind.String(), commonpb.TargetHumanName(target))
	}

	if err := domain.ValidateFilterLeaf(filter); err != nil {
		return &domain.BusinessError{Err: err}
	}

	return nil
}

// compileUniverse returns an iterator over ALL entities (no filter).
// For accounts and transactions, reads directly from Pebble (source of truth).
// For logs, reads from the Pebble read index.
func compileUniverse[D readstore.Direction](ctx *compileCtx) (readstore.Iterator[D], error) {
	switch ctx.target {
	case commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS:
		iter, err := leavesFor[D]().accountUniverse(ctx)
		if err != nil {
			return nil, creatingErr[D]("account iterator", err)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(%s)", dirName[D]("PebbleAccountIterator"), ctx.ledgerName),
			Kind:   dirName[D]("PebbleAccount"),
			Prefix: "pebble:attributes",
		}), nil

	case commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS:
		iter, err := leavesFor[D]().txUniverse(ctx)
		if err != nil {
			return nil, creatingErr[D]("tx iterator", err)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(%s)", dirName[D]("PebbleTxIterator"), ctx.ledgerName),
			Kind:   dirName[D]("PebbleTx"),
			Prefix: "pebble:txupdate",
		}), nil

	case commonpb.QueryTarget_QUERY_TARGET_LOGS:
		iter, err := leavesFor[D]().logUniverse(ctx)
		if err != nil {
			return nil, creatingErr[D]("log iterator", err)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(%s)", dirName[D]("LedgerLogIterator"), ctx.ledgerName),
			Kind:   dirName[D]("LedgerLog"),
			Prefix: "llog",
		}), nil

	default:
		// Unreachable: Compile rejects unsupported targets up front
		// (isSupportedTarget), so every compileUniverse call runs under a
		// validated target. Fail loudly rather than return an empty iterator,
		// which would silently mask a target that slipped past the guard.
		return nil, domain.NewFilterCompilationError("unsupported query target %v", ctx.target)
	}
}

// compileLedgerCondition compiles a LedgerCondition (exact match on the ledger
// name). Compilation is always scoped to a single ledger — ctx.ledgerName, the
// one this query executes against — so the condition can only ever match that
// ledger or nothing. It is therefore evaluated here rather than treated as a
// no-op: when the condition names the executing ledger the result is the full
// log universe; when it names any other ledger the result is empty (an
// unsatisfiable filter, not a silent "all logs" — see
// prepared_query_filter.go / EN-1503). LedgerCondition is only valid on LOGS
// per the validity table, so no cross-target concern arises.
func compileLedgerCondition[D readstore.Direction](ctx *compileCtx, lc *commonpb.LedgerCondition) (readstore.Iterator[D], error) {
	want, err := resolveString(lc.GetCond(), ctx.params)
	if err != nil {
		return nil, err
	}

	if want != ctx.ledgerName {
		// Names a different ledger than the one being queried: unsatisfiable.
		return readstore.Slice[D](nil), nil
	}

	return compileUniverse[D](ctx)
}

// compileAnd compiles an AND filter into a merge-intersect iterator.
func compileAnd[D readstore.Direction](ctx *compileCtx, and *commonpb.AndFilter) (readstore.Iterator[D], error) {
	// Coalesce multiple range predicates on the same metadata field so that
	// `a >= X AND a < Y` compiles to a single bounded IntCondition, not two
	// materialized half-ranges. See mergeFieldRanges for the rules.
	filters := mergeFieldRanges(and.GetFilters(), validateFieldCondition(ctx))

	children := make([]readstore.Iterator[D], 0, len(filters))

	var childStats []*IteratorStats

	for _, f := range filters {
		child, err := compile[D](ctx, f)
		if err != nil {
			closeAll(children)

			return nil, err
		}

		if ctx.profile != nil {
			childStats = append(childStats, ctx.profile.Root)
		}

		children = append(children, child)
	}

	if len(children) == 0 {
		// A conjunction over zero operands is vacuously true: it selects the
		// universe, the same result as no filter at all.
		return compileUniverse[D](ctx)
	}

	if len(children) == 1 {
		return children[0], nil
	}

	andIter := readstore.And(children)

	stats := &IteratorStats{
		Label:    dirName[D]("AndIterator"),
		Kind:     "And",
		Children: childStats,
	}
	if ctx.profile != nil {
		andIter.SetOnSkip(func() { stats.ItemsSkipped++ })
	}

	return track[D](andIter, ctx.profile, stats), nil
}

// compileOr compiles an OR filter into a merge-union iterator.
func compileOr[D readstore.Direction](ctx *compileCtx, or *commonpb.OrFilter) (readstore.Iterator[D], error) {
	children := make([]readstore.Iterator[D], 0, len(or.GetFilters()))

	var childStats []*IteratorStats

	for _, f := range or.GetFilters() {
		child, err := compile[D](ctx, f)
		if err != nil {
			closeAll(children)

			return nil, err
		}

		if ctx.profile != nil {
			childStats = append(childStats, ctx.profile.Root)
		}

		children = append(children, child)
	}

	if len(children) == 0 {
		// A disjunction over zero operands is vacuously false: the empty set.
		return readstore.Slice[D](nil), nil
	}

	if len(children) == 1 {
		return children[0], nil
	}

	orIter := readstore.Or(children)

	return track[D](orIter, ctx.profile, &IteratorStats{
		Label:    dirName[D]("OrIterator"),
		Kind:     "Or",
		Children: childStats,
	}), nil
}

// compileNot compiles a NOT filter into a merge-difference iterator.
func compileNot[D readstore.Direction](ctx *compileCtx, not *commonpb.NotFilter) (readstore.Iterator[D], error) {
	universe, err := compileUniverse[D](ctx)
	if err != nil {
		return nil, err
	}

	var universeStats *IteratorStats
	if ctx.profile != nil {
		universeStats = ctx.profile.Root
	}

	child, err := compile[D](ctx, not.GetFilter())
	if err != nil {
		universe.Close()

		return nil, err
	}

	var childStats *IteratorStats
	if ctx.profile != nil {
		childStats = ctx.profile.Root
	}

	notIter := readstore.Not(universe, child)

	return track[D](notIter, ctx.profile, &IteratorStats{
		Label:    dirName[D]("NotIterator"),
		Kind:     "Not",
		Children: []*IteratorStats{universeStats, childStats},
	}), nil
}

// compileRevertedCondition filters transactions by revert status using the
// per-ledger reversion bitset. No index is required — the bitset is always
// maintained by the FSM and covers all history. value=true yields reverted
// originals; value=false yields the universe minus the reverted set.
func compileRevertedCondition[D readstore.Direction](ctx *compileCtx, cond *commonpb.RevertedCondition) (readstore.Iterator[D], error) {
	// Target validity (TRANSACTIONS only) is enforced at the dispatch site by
	// rejectInvalidCondition against the single source of truth; no local guard.
	bs, err := ReadReversionBitset(ctx.pebbleReader, ctx.ledgerName)
	if err != nil {
		return nil, fmt.Errorf("reading reversion bitset: %w", err)
	}

	revertedStats := &IteratorStats{
		Label:  fmt.Sprintf("%s(reversions:%s)", dirName[D]("BitsetIterator"), ctx.ledgerName),
		Kind:   "Bitset",
		Prefix: "pebble:reversions",
	}

	if cond.GetValue() {
		return track[D](leavesFor[D]().bitset(bs), ctx.profile, revertedStats), nil
	}

	// value == false → universe \ reverted, mirroring compileNot.
	universe, err := compileUniverse[D](ctx)
	if err != nil {
		return nil, err
	}

	var universeStats *IteratorStats
	if ctx.profile != nil {
		universeStats = ctx.profile.Root
	}

	reverted := track[D](leavesFor[D]().bitset(bs), ctx.profile, revertedStats)

	var childStats *IteratorStats
	if ctx.profile != nil {
		childStats = ctx.profile.Root
	}

	notIter := readstore.Not(universe, reverted)

	return track[D](notIter, ctx.profile, &IteratorStats{
		Label:    dirName[D]("NotIterator"),
		Kind:     "Not",
		Children: []*IteratorStats{universeStats, childStats},
	}), nil
}

// resolveFieldMetadataCtx runs everything a metadata field condition needs
// BEFORE a leaf iterator is built: schema presence, index readiness, the
// retype-window type binding, condition validation/coercion, and the
// versioned index prefix. It returns the possibly-coerced condition together
// with the metadata context the type-specific compilers consume.
func resolveFieldMetadataCtx(ctx *compileCtx, fc *commonpb.FieldCondition) (*commonpb.FieldCondition, *metadataCtx, error) {
	ns := targetNamespace(ctx.target)
	metaKey := fc.GetField().GetMetadata()

	// Validate index availability and condition type against declared schema type.
	targetName := targetHumanName(ctx.target)
	if ctx.schema == nil {
		return nil, nil, &domain.BusinessError{Err: &domain.ErrIndexNotFound{Index: fmt.Sprintf("metadata[%q] on %s", metaKey, targetName)}}
	}

	fieldSchema, ok := ctx.schema[metaKey]
	if !ok {
		return nil, nil, &domain.BusinessError{Err: &domain.ErrIndexNotFound{Index: fmt.Sprintf("metadata[%q] on %s", metaKey, targetName)}}
	}

	metaID := indexes.MetadataID(targetTypeForQueryTarget(ctx.target), metaKey)

	resolved, err := requireIndexReady(ctx, metaID,
		fmt.Sprintf("metadata[%q] on %s", metaKey, targetName))
	if err != nil {
		return nil, nil, err
	}

	// The condition is validated and encoded under the type BOUND to the
	// version being served, not the live schema: a retype flips the schema at
	// FSM apply but re-encodes rows only when the background rewrite finishes,
	// so until the atomic switch the served version still carries the old
	// type. Compiling under the new one would scan its type-tagged byte
	// ranges over old-encoded rows — partial results (EN-1724). Old-kind
	// conditions therefore stay valid over the complete old index for the
	// whole window, and the new kind becomes valid atomically at the switch.
	switch {
	case !resolved.BindingKnown:
		// Pre-versioning resolver (test default): the live schema is all
		// there is.
	case !resolved.TypeDeclared:
		// The served version was built before any type was declared for this
		// key. Field conditions on an undeclared key were rejected then, and
		// the window keeps that behavior until the rewrite promotes the
		// declared-type keyspace.
		return nil, nil, &domain.BusinessError{Err: &domain.ErrIndexNotFound{Index: fmt.Sprintf("metadata[%q] on %s", metaKey, targetName)}}
	default:
		fieldSchema = &commonpb.MetadataFieldSchema{Type: resolved.Type}
	}

	fc, err = validateAndCoerceCondition(fc, fieldSchema)
	if err != nil {
		return nil, nil, err
	}

	mc := &metadataCtx{
		prefix:    readstore.MetadataIndexPrefixV(ctx.kb, ctx.ledgerName, ns, metaKey, resolved.Version),
		namespace: ns,
		metaKey:   metaKey,
		version:   resolved.Version,
	}

	return fc, mc, nil
}

// validateFieldCondition binds resolveFieldMetadataCtx's validation and
// coercion to ctx, for rewrites that must see a leaf as compile will.
func validateFieldCondition(ctx *compileCtx) func(*commonpb.FieldCondition) (*commonpb.FieldCondition, error) {
	return func(fc *commonpb.FieldCondition) (*commonpb.FieldCondition, error) {
		validated, _, err := resolveFieldMetadataCtx(ctx, fc)

		return validated, err
	}
}

// compileFieldCondition compiles a FieldCondition (metadata filter) into a leaf iterator.
func compileFieldCondition[D readstore.Direction](ctx *compileCtx, fc *commonpb.FieldCondition) (readstore.Iterator[D], error) {
	fc, mc, err := resolveFieldMetadataCtx(ctx, fc)
	if err != nil {
		return nil, err
	}

	switch cond := fc.GetCondition().(type) {
	case *commonpb.FieldCondition_StringCond:
		return compileStringCondition[D](ctx, mc, cond.StringCond)
	case *commonpb.FieldCondition_IntCond:
		return compileIntCondition[D](ctx, mc, cond.IntCond)
	case *commonpb.FieldCondition_UintCond:
		return compileUintCondition[D](ctx, mc, cond.UintCond)
	case *commonpb.FieldCondition_BoolCond:
		return compileBoolCondition[D](ctx, mc, cond.BoolCond)
	case *commonpb.FieldCondition_ExistsCond:
		return compileExistsCondition[D](ctx, mc, cond.ExistsCond)
	default:
		return nil, domain.NewFilterCompilationError("unknown condition type: %T", fc.GetCondition())
	}
}

// compileStringCondition -- point scan on exact string value.
// Entities are naturally sorted (same value prefix -> entity suffix determines order).
func compileStringCondition[D readstore.Direction](ctx *compileCtx, mc *metadataCtx, cond *commonpb.StringCondition) (readstore.Iterator[D], error) {
	fullPrefix, err := resolveStringMetadataPrefix(ctx, mc, cond)
	if err != nil {
		return nil, err
	}

	iter, err := leavesFor[D]().eventResolve(ctx, fullPrefix)
	if err != nil {
		return nil, creatingErr[D]("string event iterator", err)
	}

	return track[D](iter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(midx:%s:%s:%s=string)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:   "EventResolve",
		Prefix: "midx",
	}), nil
}

// resolvedIntBounds holds resolved min/max bounds for an int64 range condition.
// Values are already adjusted for exclusivity (min incremented if exclusive,
// max incremented if inclusive) so the range is [min, max).
//
// When empty is true, no row can satisfy the condition (e.g. `field > MaxInt64`)
// and the bounds-derived iterator should short-circuit to an empty result.
type resolvedIntBounds struct {
	min    int64
	max    int64
	hasMin bool
	hasMax bool
	empty  bool
}

// isEquality returns true if the resolved bounds cover exactly one value.
// When max == min + 1, the range [min, min+1) matches only value min.
// Within a single value prefix, entities are naturally sorted by entity ID
// in the B+ tree, enabling streaming instead of materializing + sorting.
func (b resolvedIntBounds) isEquality() bool {
	return b.hasMin && b.hasMax && b.max == b.min+1
}

// applyMinExclusive turns `field > v` into `field >= v+1`. Returns (_, false)
// when v == math.MaxInt64 — no int64 satisfies `field > MaxInt64`, so the
// caller marks the bounds empty.
func applyMinExclusive(v int64) (int64, bool) {
	if v == math.MaxInt64 {
		return 0, false
	}

	return v + 1, true
}

// applyMaxInclusive turns `field <= v` into `field < v+1`. Returns (_, false)
// when v == math.MaxInt64 — `field <= MaxInt64` is the entire range, so the
// caller drops the upper bound (hasMax stays false) instead of wrapping.
func applyMaxInclusive(v int64) (int64, bool) {
	if v == math.MaxInt64 {
		return 0, false
	}

	return v + 1, true
}

// setMin records the lower bound of the half-open range. An exclusive min at
// MaxInt64 admits no value, so the bounds are marked empty instead.
func (b *resolvedIntBounds) setMin(v int64, exclusive bool) {
	if exclusive {
		nv, ok := applyMinExclusive(v)
		if !ok {
			b.empty = true

			return
		}

		v = nv
	}

	b.min = v
	b.hasMin = true
}

// setMax records the upper bound of the half-open range. An inclusive max at
// MaxInt64 is unbounded above, so hasMax stays false.
func (b *resolvedIntBounds) setMax(v int64, exclusive bool) {
	if exclusive {
		b.max = v
		b.hasMax = true

		return
	}

	if nv, ok := applyMaxInclusive(v); ok {
		b.max = nv
		b.hasMax = true
	}
}

// resolveIntBounds resolves an IntCondition's bounds from hardcoded values or parameters,
// applying exclusivity adjustments. The returned bounds define a half-open range [min, max).
//
// Every parameter the condition references is resolved and type-checked
// before the range is reported empty: whether a bad parameter is refused must
// not depend on the other bound's value.
func resolveNumericBounds[T int64 | uint64](
	literalMin, literalMax *T, paramMin, paramMax string, minExclusive, maxExclusive bool,
	params map[string]*commonpb.ParameterValue,
	resolveParam func(map[string]*commonpb.ParameterValue, string) (T, error),
	setMin, setMax func(T, bool),
) error {
	if paramMin != "" {
		v, err := resolveParam(params, paramMin)
		if err != nil {
			return err
		}
		setMin(v, minExclusive)
	} else if literalMin != nil {
		setMin(*literalMin, minExclusive)
	}

	// Resolve the upper parameter even when the lower bound is already
	// impossible: invalid parameters must still be reported to the caller.
	if paramMax != "" {
		v, err := resolveParam(params, paramMax)
		if err != nil {
			return err
		}
		setMax(v, maxExclusive)
	} else if literalMax != nil {
		setMax(*literalMax, maxExclusive)
	}

	return nil
}

func resolveIntBounds(cond *commonpb.IntCondition, params map[string]*commonpb.ParameterValue) (resolvedIntBounds, error) {
	var b resolvedIntBounds
	if err := resolveNumericBounds(cond.Min, cond.Max, cond.GetParamMin(), cond.GetParamMax(),
		cond.GetMinExclusive(), cond.GetMaxExclusive(), params, resolveParamInt64, b.setMin, b.setMax); err != nil {
		return b, err
	}

	// max is the exclusive upper, so [min, max) holds nothing once the
	// adjusted bounds meet or cross — e.g. `(x, x)` resolves to [x+1, x).
	// Every consumer must see that as the empty match, never as Pebble
	// iterator bounds: LowerBound above UpperBound is an iterator
	// invariant violation, not an empty scan.
	if b.hasMin && b.hasMax && b.min >= b.max {
		b.empty = true
	}

	return b, nil
}

// compileIntCondition -- range scan on encoded int64 values.
// For equality conditions (single value), uses streaming PrefixIterator.
// For multi-value ranges, materializes + sorts because entities are not
// sorted by entity ID across different values.
func compileIntCondition[D readstore.Direction](ctx *compileCtx, mc *metadataCtx, cond *commonpb.IntCondition) (readstore.Iterator[D], error) {
	bounds, err := resolveIntBounds(cond, ctx.params)
	if err != nil {
		return nil, err
	}

	if bounds.empty {
		return readstore.Slice[D](nil), nil
	}

	// Equality optimization: single value range -> entities are naturally sorted
	// within the value prefix, so we can stream instead of materializing.
	if bounds.isEquality() {
		fullPrefix := readstore.EncodeInt64(append([]byte{}, mc.prefix...), bounds.min)

		iter, pErr := leavesFor[D]().eventResolve(ctx, fullPrefix)
		if pErr != nil {
			return nil, creatingErr[D]("int event iterator", pErr)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(midx:%s:%s:%s=int)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
			Kind:   "EventResolve",
			Prefix: "midx",
		}), nil
	}

	// General range: materialize + sort
	lower, upper := intRangeBounds(mc, bounds)

	// prefix + typeTag(1) + int64(8): fixed-width values keep the entity
	// extractable from each event group.
	iter, rErr := readstore.NewEventResolveRangeIterator(ctx.indexReader, lower, upper, len(mc.prefix), 1+8, ctx.pin)
	if rErr != nil {
		return nil, fmt.Errorf("creating int range event iterator: %w", rErr)
	}

	stats := &IteratorStats{
		Label:  fmt.Sprintf("%s(midx:%s:%s:%s=int range)", dirName[D]("SliceIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:   "Range",
		Prefix: "midx",
	}
	matIter, err := materialize[D](iter, ctx.profile, stats)
	if err != nil {
		return nil, err
	}

	return track[D](matIter, ctx.profile, stats), nil
}

// resolvedUintBounds holds resolved min/max bounds for a uint64 range condition.
// Values are already adjusted for exclusivity so the range is [min, max).
//
// When empty is true, no row can satisfy the condition (e.g. `field > MaxUint64`).
type resolvedUintBounds struct {
	min    uint64
	max    uint64
	hasMin bool
	hasMax bool
	empty  bool
}

// isEquality returns true if the resolved bounds cover exactly one value.
func (b resolvedUintBounds) isEquality() bool {
	return b.hasMin && ((b.hasMax && b.max == b.min+1) || (!b.hasMax && b.min == math.MaxUint64))
}

// applyMinExclusiveUint turns `field > v` into `field >= v+1`. Returns
// (_, false) when v == math.MaxUint64.
func applyMinExclusiveUint(v uint64) (uint64, bool) {
	if v == math.MaxUint64 {
		return 0, false
	}

	return v + 1, true
}

// applyMaxInclusiveUint turns `field <= v` into `field < v+1`. Returns
// (_, false) when v == math.MaxUint64 (caller drops the upper bound).
func applyMaxInclusiveUint(v uint64) (uint64, bool) {
	if v == math.MaxUint64 {
		return 0, false
	}

	return v + 1, true
}

// setMin records the lower bound of the half-open range. An exclusive min at
// MaxUint64 admits no value, so the bounds are marked empty instead.
func (b *resolvedUintBounds) setMin(v uint64, exclusive bool) {
	if exclusive {
		nv, ok := applyMinExclusiveUint(v)
		if !ok {
			b.empty = true

			return
		}

		v = nv
	}

	b.min = v
	b.hasMin = true
}

// setMax records the upper bound of the half-open range. An inclusive max at
// MaxUint64 is unbounded above, so hasMax stays false.
func (b *resolvedUintBounds) setMax(v uint64, exclusive bool) {
	if exclusive {
		b.max = v
		b.hasMax = true

		return
	}

	if nv, ok := applyMaxInclusiveUint(v); ok {
		b.max = nv
		b.hasMax = true
	}
}

// resolveUintBounds resolves a UintCondition's bounds from hardcoded values or parameters,
// applying exclusivity adjustments. The returned bounds define a half-open range [min, max).
//
// See resolveIntBounds: every referenced parameter is resolved before the
// range is reported empty.
func resolveUintBounds(cond *commonpb.UintCondition, params map[string]*commonpb.ParameterValue) (resolvedUintBounds, error) {
	var b resolvedUintBounds
	if err := resolveNumericBounds(cond.Min, cond.Max, cond.GetParamMin(), cond.GetParamMax(),
		cond.GetMinExclusive(), cond.GetMaxExclusive(), params, resolveParamUint64, b.setMin, b.setMax); err != nil {
		return b, err
	}

	// See resolveIntBounds: adjusted bounds that meet or cross are the
	// empty match, and must never reach Pebble as iterator bounds.
	if b.hasMin && b.hasMax && b.min >= b.max {
		b.empty = true
	}

	return b, nil
}

// compileUintCondition -- range scan on encoded uint64 values.
// For equality conditions, uses streaming PrefixIterator (same optimization as int).
// For multi-value ranges, materializes + sorts.
func compileUintCondition[D readstore.Direction](ctx *compileCtx, mc *metadataCtx, cond *commonpb.UintCondition) (readstore.Iterator[D], error) {
	bounds, err := resolveUintBounds(cond, ctx.params)
	if err != nil {
		return nil, err
	}

	if bounds.empty {
		return readstore.Slice[D](nil), nil
	}

	// Equality optimization: single value range -> streaming
	if bounds.isEquality() {
		fullPrefix := readstore.EncodeUint64(append([]byte{}, mc.prefix...), bounds.min)

		iter, pErr := leavesFor[D]().eventResolve(ctx, fullPrefix)
		if pErr != nil {
			return nil, creatingErr[D]("uint event iterator", pErr)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(midx:%s:%s:%s=uint)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
			Kind:   "EventResolve",
			Prefix: "midx",
		}), nil
	}

	// General range: materialize + sort
	lower, upper := uintRangeBounds(mc, bounds)

	iter, rErr := readstore.NewEventResolveRangeIterator(ctx.indexReader, lower, upper, len(mc.prefix), 1+8, ctx.pin)
	if rErr != nil {
		return nil, fmt.Errorf("creating uint range event iterator: %w", rErr)
	}

	stats := &IteratorStats{
		Label:  fmt.Sprintf("%s(midx:%s:%s:%s=uint range)", dirName[D]("SliceIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:   "Range",
		Prefix: "midx",
	}
	matIter, err := materialize[D](iter, ctx.profile, stats)
	if err != nil {
		return nil, err
	}

	return track[D](matIter, ctx.profile, stats), nil
}

// compileBoolCondition -- point scan on exact bool value.
func compileBoolCondition[D readstore.Direction](ctx *compileCtx, mc *metadataCtx, cond *commonpb.BoolCondition) (readstore.Iterator[D], error) {
	fullPrefix, err := resolveBoolMetadataPrefix(ctx, mc, cond)
	if err != nil {
		return nil, err
	}

	iter, pErr := leavesFor[D]().eventResolve(ctx, fullPrefix)
	if pErr != nil {
		return nil, creatingErr[D]("bool event iterator", pErr)
	}

	return track[D](iter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(midx:%s:%s:%s=bool)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:   "EventResolve",
		Prefix: "midx",
	}), nil
}

// compileExistsCondition -- streaming scan on the entity-ordered existence index (eidx).
// Entities are stored in entity ID order, so no materialization or sorting is needed.
func compileExistsCondition[D readstore.Direction](ctx *compileCtx, mc *metadataCtx, cond *commonpb.ExistsCondition) (readstore.Iterator[D], error) {
	nonNullPrefix, nullPrefix := resolveExistsPrefixes(ctx, mc, cond)
	if nullPrefix == nil {
		// Only non-null entries
		iter, err := leavesFor[D]().eventResolve(ctx, nonNullPrefix)
		if err != nil {
			return nil, creatingErr[D]("exists non-null event iterator", err)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(eidx:%s:%s:%s non-null)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
			Kind:   "EventResolve",
			Prefix: "eidx",
		}), nil
	}

	// Both non-null and null entries: merge two prefix iterators
	nonNullIter, err := leavesFor[D]().eventResolve(ctx, nonNullPrefix)
	if err != nil {
		return nil, creatingErr[D]("exists non-null event iterator", err)
	}

	nullIter, err := leavesFor[D]().eventResolve(ctx, nullPrefix)
	if err != nil {
		nonNullIter.Close()

		return nil, creatingErr[D]("exists null event iterator", err)
	}

	nonNullTracked := track[D](nonNullIter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(eidx:%s:%s:%s non-null)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:   "EventResolve",
		Prefix: "eidx",
	})

	var nonNullStats *IteratorStats
	if ctx.profile != nil {
		nonNullStats = ctx.profile.Root
	}

	nullTracked := track[D](nullIter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(eidx:%s:%s:%s null)", dirName[D]("EventResolveIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:   "EventResolve",
		Prefix: "eidx",
	})

	var nullStats *IteratorStats
	if ctx.profile != nil {
		nullStats = ctx.profile.Root
	}

	orIter := readstore.Or([]readstore.Iterator[D]{nonNullTracked, nullTracked})

	return track[D](orIter, ctx.profile, &IteratorStats{
		Label:    fmt.Sprintf("%s(eidx:%s:%s:%s exists)", dirName[D]("OrIterator"), ctx.ledgerName, mc.namespace, mc.metaKey),
		Kind:     "Or",
		Prefix:   "eidx",
		Children: []*IteratorStats{nonNullStats, nullStats},
	}), nil
}

// addressRolePrefix returns the Pebble key prefix byte for the given address role.
func addressRolePrefix(role commonpb.AddressRole) byte {
	switch role {
	case commonpb.AddressRole_ADDRESS_ROLE_SOURCE:
		return readstore.PrefixSourceAccountTx
	case commonpb.AddressRole_ADDRESS_ROLE_DESTINATION:
		return readstore.PrefixDestinationAccountTx
	default:
		return readstore.PrefixAccountTx
	}
}

// addressRoleBucketLabel returns the display label for the given address role bucket.
func addressRoleBucketLabel(role commonpb.AddressRole) string {
	switch role {
	case commonpb.AddressRole_ADDRESS_ROLE_SOURCE:
		return "satx"
	case commonpb.AddressRole_ADDRESS_ROLE_DESTINATION:
		return "datx"
	default:
		return "atxm"
	}
}

// compileAddressMatch compiles an address filter.
func compileAddressMatch[D readstore.Direction](ctx *compileCtx, am *commonpb.AddressMatch) (readstore.Iterator[D], error) {
	match, err := resolveAddressMatch(ctx, am)
	if err != nil {
		return nil, err
	}

	if match.prefix {
		return compileAddressPrefix[D](ctx, match.value, match.role)
	}

	return compileAddressExact[D](ctx, match.value, match.role)
}

func compileAddressPrefix[D readstore.Direction](ctx *compileCtx, addrPrefix string, role commonpb.AddressRole) (readstore.Iterator[D], error) {
	if ctx.target == commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS {
		iter, err := leavesFor[D]().accountPrefix(ctx, addrPrefix)
		if err != nil {
			return nil, creatingErr[D]("account prefix iterator", err)
		}

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(%s:%s*)", dirName[D]("PebbleAccountIterator"), ctx.ledgerName, addrPrefix),
			Kind:   dirName[D]("PebbleAccount"),
			Prefix: "pebble:attributes",
		}), nil
	}

	// TRANSACTIONS target: translate matching accounts -> transaction IDs. The
	// union materializes, so its account input is ascending in both directions.
	accountIter, err := readstore.NewPebbleAccountPrefixIterator(ctx.pebbleReader, ctx.ledgerName, addrPrefix)
	if err != nil {
		return nil, fmt.Errorf("creating account prefix iterator: %w", err)
	}

	trackedAccount := track[readstore.Asc](accountIter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("PebbleAccountIterator(%s:%s*)", ctx.ledgerName, addrPrefix),
		Kind:   "PebbleAccount",
		Prefix: "pebble:attributes",
	})

	var accountStats *IteratorStats
	if ctx.profile != nil {
		accountStats = ctx.profile.Root
	}

	addrTxIter := leavesFor[D]().addressTx(ctx, trackedAccount, addressRolePrefix(role))

	return track[D](addrTxIter, ctx.profile, &IteratorStats{
		Label:    fmt.Sprintf("%s(%s)", dirName[D]("AddressTxIterator"), ctx.ledgerName),
		Kind:     "AddressTx",
		Prefix:   addressRoleBucketLabel(role),
		Children: []*IteratorStats{accountStats},
	}), nil
}

func compileAddressExact[D readstore.Direction](ctx *compileCtx, exactAddr string, role commonpb.AddressRole) (readstore.Iterator[D], error) {
	if ctx.target == commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS {
		// Account membership requires a current attribute. Historical transaction
		// mappings remain searchable after the account's attributes are purged.
		exists, err := pebbleAccountExists(ctx.pebbleReader, ctx.ledgerName, exactAddr)
		if err != nil {
			return nil, fmt.Errorf("checking account existence: %w", err)
		}

		if !exists {
			return readstore.Slice[D](nil), nil
		}

		iter := readstore.Slice[D]([][]byte{[]byte(exactAddr)})

		return track[D](iter, ctx.profile, &IteratorStats{
			Label: fmt.Sprintf("%s(exact:%s)", dirName[D]("SliceIterator"), exactAddr),
			Kind:  "Slice",
		}), nil
	}
	// TRANSACTIONS target: wrap single account in the account→tx union.
	singleIter := readstore.NewSliceIterator([][]byte{[]byte(exactAddr)})
	trackedSingle := track[readstore.Asc](singleIter, ctx.profile, &IteratorStats{
		Label: fmt.Sprintf("SliceIterator(exact:%s)", exactAddr),
		Kind:  "Slice",
	})

	var singleStats *IteratorStats
	if ctx.profile != nil {
		singleStats = ctx.profile.Root
	}

	addrTxIter := leavesFor[D]().addressTx(ctx, trackedSingle, addressRolePrefix(role))

	return track[D](addrTxIter, ctx.profile, &IteratorStats{
		Label:    fmt.Sprintf("%s(%s)", dirName[D]("AddressTxIterator"), ctx.ledgerName),
		Kind:     "AddressTx",
		Prefix:   addressRoleBucketLabel(role),
		Children: []*IteratorStats{singleStats},
	}), nil
}

// --- Builtin filters ---

// compileReferenceCondition compiles a ReferenceCondition into a prefix scan on the transaction reference index.
// Requires the reference builtin index to be READY.
func compileReferenceCondition[D readstore.Direction](ctx *compileCtx, rc *commonpb.ReferenceCondition) (readstore.Iterator[D], error) {
	value, prefix, err := resolveReferenceCondition(ctx, rc)
	if err != nil {
		return nil, err
	}

	iter, pErr := leavesFor[D]().prefixScan(ctx, prefix, len(prefix), 8)
	if pErr != nil {
		return nil, creatingErr[D]("reference prefix iterator", pErr)
	}

	return track[D](iter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(txref:%s:%s)", dirName[D]("PrefixIterator"), ctx.ledgerName, value),
		Kind:   "Prefix",
		Prefix: "txref",
	}), nil
}

// compileAccountHasAssetCondition compiles a has-asset condition into a prefix
// scan on the account-by-asset inverted index, yielding the account address
// (the trailing key segment) for every account that has touched the exact
// (assetBase, precision) cell. Valid only on the ACCOUNTS target. Requires the
// account asset builtin index to be READY — there is no on-scan fallback.
func compileAccountHasAssetCondition[D readstore.Direction](ctx *compileCtx, c *commonpb.AccountHasAssetCondition) (readstore.Iterator[D], error) {
	// Target validity (ACCOUNTS only) and the one-byte precision bound are
	// enforced at the dispatch site by rejectInvalidCondition; no local guard.
	// Key layout: [0x0C][ledger 64B][assetBase\x00][precision 1B][account].
	// The account is the variable-length trailing segment after the prefix,
	// so entityOffset = len(prefix) and entityLen = 0 (extends to end of key).
	// The scan is stamp-gated at the read's pin: each row's value is the
	// account's FIRST touch of the cell, and the aligned snapshot may hold
	// touches folded past the main handle. An unstamped scan would serve
	// those members while enrichment through the handle cannot see them —
	// an account rendered address-only that no single state contains. The
	// gate keeps purged accounts servable (their touch is below any later
	// pin), which is the case the ACCOUNTS horizon carve-out protects.
	prefix, err := resolveAccountHasAssetPrefix(ctx, c)
	if err != nil {
		return nil, err
	}

	iter, pErr := leavesFor[D]().stampGatedPrefix(ctx, prefix, len(prefix), 0)
	if pErr != nil {
		return nil, creatingErr[D]("has-asset prefix iterator", pErr)
	}

	return track[D](iter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(abya:%s:%s/%d)", dirName[D]("PrefixIterator"), ctx.ledgerName, c.GetAssetBase(), c.GetPrecision()),
		Kind:   "Prefix",
		Prefix: "abya",
	}), nil
}

// compileBuiltinUintCondition dispatches to the appropriate builtin uint condition compiler.
func compileBuiltinUintCondition[D readstore.Direction](ctx *compileCtx, cond *commonpb.BuiltinUintCondition) (readstore.Iterator[D], error) {
	// Target validity (TRANSACTIONS only), a present condition and a served
	// field are enforced at the dispatch site by rejectInvalidCondition. Transaction
	// builtins (id/timestamp/insertedAt/revertedAt) read transaction indexes and
	// yield transaction-keyed entities, so they are meaningful only on the
	// transactions target; no local guard.
	if cond.GetField() == commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID {
		return compileTxIDCondition[D](ctx, cond.GetCond())
	}

	arm, err := resolveTxTimestampArm(ctx, cond.GetField())
	if err != nil {
		return nil, err
	}

	return compileTimestampRangeCondition[D](ctx, cond.GetCond(), arm.prefix, arm.bucket, arm.stampPin)
}

// compileTxIDCondition filters transactions by ID using Pebble transaction updates.
// No index is required -- the Pebble history zone is always present and sorted by txID.
func compileTxIDCondition[D readstore.Direction](ctx *compileCtx, cond *commonpb.UintCondition) (readstore.Iterator[D], error) {
	bounds, txIDBytes, err := resolveTxIDCondition(ctx, cond)
	if err != nil {
		return nil, err
	}

	if bounds.empty {
		return readstore.Slice[D](nil), nil
	}

	// Equality preparation already checked existence; return the owned ID slice.
	if bounds.isEquality() {
		iter := readstore.Slice[D]([][]byte{txIDBytes})

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(pebble:%s:tx:id=%d)", dirName[D]("SliceIterator"), ctx.ledgerName, bounds.min),
			Kind:   "Slice",
			Prefix: "pebble:txupdate",
		}), nil
	}

	// Range scan using Pebble
	lower, upper := entityIDRangeBounds(bounds)

	rangeIter, pErr := leavesFor[D]().txRange(ctx, lower, upper)
	if pErr != nil {
		return nil, creatingErr[D]("tx range iterator", pErr)
	}

	return track[D](rangeIter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(%s:id range)", dirName[D]("PebbleTxRangeIterator"), ctx.ledgerName),
		Kind:   "PebbleTxRange",
		Prefix: "pebble:txupdate",
	}), nil
}

// timestampArm is everything a timestamp-keyed builtin scan needs: its key
// prefix, the profile bucket, and whether the scan is stamp-gated. Resolving
// it also gates the index the scan requires.
type timestampArm struct {
	prefix   []byte
	bucket   string
	stampPin uint64
}

// resolveTxTimestampArm gates the index and resolves the arm for a
// timestamp-keyed transaction builtin.
func resolveTxTimestampArm(ctx *compileCtx, field commonpb.TransactionBuiltinIndex) (timestampArm, error) {
	var (
		label       string
		buildPrefix func() []byte
		bucket      string
		stampPin    uint64
	)

	switch field {
	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP:
		label, bucket = "timestamp", "tstmp"
		buildPrefix = func() []byte { return readstore.TransactionTimestampRangePrefix(ctx.kb, ctx.ledgerName) }

	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT:
		label, bucket = "inserted_at", "txiat"
		buildPrefix = func() []byte { return readstore.TransactionInsertedAtRangePrefix(ctx.kb, ctx.ledgerName) }

	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT:
		label, bucket = "reverted_at", "rvat"
		buildPrefix = func() []byte { return readstore.TransactionRevertedAtRangePrefix(ctx.kb, ctx.ledgerName) }
		// reverted_at is the one transaction builtin written AFTER the
		// transaction's creation (the revert's own fold), so the TRANSACTIONS
		// horizon trim — which proves only that the transaction existed at the
		// pin — cannot exclude a revert folded past the main handle. The rows
		// carry the revert fold's sequence; the scan is gated at the read's pin.
		stampPin = ctx.pin

	default:
		return timestampArm{}, domain.NewFilterCompilationError("unsupported builtin uint field: %v", field)
	}

	// Gate BEFORE building the prefix. A refused index must return without
	// touching ctx.kb, which callers that expect the refusal legitimately
	// leave nil.
	if _, err := requireIndexReady(ctx, indexes.TxBuiltinID(field), label); err != nil {
		return timestampArm{}, err
	}

	return timestampArm{prefix: buildPrefix(), bucket: bucket, stampPin: stampPin}, nil
}

// resolveLogDateArm is resolveTxTimestampArm for the log date builtin, whose
// rows are written with the log itself and so need no stamp gate.
func resolveLogDateArm(ctx *compileCtx) (timestampArm, error) {
	// Gate before building the prefix — see resolveTxTimestampArm.
	if _, err := requireIndexReady(ctx,
		indexes.LogBuiltinID(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE),
		"log date"); err != nil {
		return timestampArm{}, err
	}

	return timestampArm{
		prefix: readstore.LedgerLogDateRangePrefix(ctx.kb, ctx.ledgerName),
		bucket: "lldt",
	}, nil
}

// compileTimestampRangeCondition is the shared logic for timestamp-based range scans.
// It handles both transaction timestamps and log dates using the same key layout:
// [prefix_byte][ledger\x00][timestamp_BE(8B)][entityID_BE(8B)].
// stampPin gates rows by the fold sequence in their value; pass 0 for indexes
// whose rows are written with their entity's creation, where the per-target
// horizon trim already excludes members past the main handle.
func compileTimestampRangeCondition[D readstore.Direction](
	ctx *compileCtx,
	cond *commonpb.UintCondition,
	ledgerPrefix []byte,
	bucketLabel string,
	stampPin uint64,
) (readstore.Iterator[D], error) {
	bounds, err := resolveUintBounds(cond, ctx.params)
	if err != nil {
		return nil, err
	}

	if bounds.empty {
		return readstore.Slice[D](nil), nil
	}

	lower, upper, entityOffset, entityLen := timestampRangeBounds(ledgerPrefix, bounds)

	iter, rErr := readstore.NewStampGatedRangeIterator(ctx.indexReader, lower, upper, entityOffset, entityLen, stampPin)
	if rErr != nil {
		return nil, fmt.Errorf("creating timestamp range iterator: %w", rErr)
	}

	stats := &IteratorStats{
		Label:  fmt.Sprintf("%s(%s:%s range)", dirName[D]("SliceIterator"), bucketLabel, ctx.ledgerName),
		Kind:   "Range",
		Prefix: bucketLabel,
	}
	matIter, err := materialize[D](iter, ctx.profile, stats)
	if err != nil {
		return nil, err
	}

	return track[D](matIter, ctx.profile, stats), nil
}

// compileLogBuiltinUintCondition dispatches to the appropriate log builtin uint condition compiler.
func compileLogBuiltinUintCondition[D readstore.Direction](ctx *compileCtx, cond *commonpb.LogBuiltinUintCondition) (readstore.Iterator[D], error) {
	arm, err := resolveLogDateArm(ctx)
	if err != nil {
		return nil, err
	}
	bounds, err := resolveUintBounds(cond.GetCond(), ctx.params)
	if err != nil {
		return nil, err
	}
	if bounds.empty {
		return readstore.Slice[D](nil), nil
	}
	lower, upper, entityOffset, _ := timestampRangeBounds(arm.prefix, bounds)
	iter, err := readstore.NewMonotoneDateIterator[D](ctx.indexReader, lower, upper, entityOffset)
	if err != nil {
		return nil, creatingErr[D]("log date iterator", err)
	}

	return track[D](iter, ctx.profile, &IteratorStats{Label: fmt.Sprintf("%s(lldt:%s range)", dirName[D]("MonotoneDateIterator"), ctx.ledgerName), Kind: "Range", Prefix: arm.bucket}), nil
}

// compileLogIdCondition filters logs by ledger-local log ID using the ledger logs index.
func compileLogIdCondition[D readstore.Direction](ctx *compileCtx, cond *commonpb.UintCondition) (readstore.Iterator[D], error) {
	if cond == nil {
		return compileUniverse[D](ctx)
	}

	bounds, err := resolveUintBounds(cond, ctx.params)
	if err != nil {
		return nil, err
	}

	if bounds.empty {
		return readstore.Slice[D](nil), nil
	}

	// Point-read path: a single-value equality (min == v, max == v+1) or a
	// singleton MaxUint64 bound ([MaxUint64, ∞) collapses to {MaxUint64})
	// resolves through the index directly rather than a range leaf. The
	// MaxUint64 case is handled explicitly because its inclusive bound cannot
	// be represented by hasMax (applyMaxInclusiveUint drops it), and a range
	// leaf built on the transaction-ID pattern must not increment MaxUint64.
	if bounds.isEquality() || (bounds.hasMin && !bounds.hasMax && bounds.min == math.MaxUint64) {
		logIDBytes, pErr := resolveLogIDPoint(ctx, bounds.min)
		if pErr != nil {
			return nil, pErr
		}

		if logIDBytes == nil {
			return readstore.Slice[D](nil), nil
		}

		iter := readstore.Slice[D]([][]byte{logIDBytes})

		return track[D](iter, ctx.profile, &IteratorStats{
			Label:  fmt.Sprintf("%s(llog:%s:id=%d)", dirName[D]("SliceIterator"), ctx.ledgerName, bounds.min),
			Kind:   "Slice",
			Prefix: "llog",
		}), nil
	}

	// Bounded range leaf: ledger-log keys are physically ordered by log ID, so
	// a streaming leaf yields IDs in D's order without materializing and
	// sorting the whole range. lower/upper are the 8-byte BE ID bounds; an
	// absent upper bound is closed by the successor of the prefix (see
	// LedgerLogRangeIterator), which keeps a MaxUint64 log ID included.
	lower, upper := entityIDRangeBounds(bounds)

	iter, rErr := leavesFor[D]().logRange(ctx, lower, upper)
	if rErr != nil {
		return nil, creatingErr[D]("log ID range iterator", rErr)
	}

	return track[D](iter, ctx.profile, &IteratorStats{
		Label:  fmt.Sprintf("%s(%s:id range)", dirName[D]("LedgerLogRangeIterator"), ctx.ledgerName),
		Kind:   "LedgerLogRange",
		Prefix: "llog",
	}), nil
}

// checkIndexed verifies that an Index entry exists in the bucket-scoped
// registry for (ctx.ledgerName, id). Returns ErrIndexNotFound when the
// entry is missing.
//
// Per-replica readiness is signalled by IndexVersionState (EN-1323) —
// see requireIndexReady for the combined declaration + local-readiness
// gate every indexed read should use.
func checkIndexed(ctx *compileCtx, id *commonpb.IndexID, label string) error {
	idx, err := indexes.Find(ctx.indexRegistry, ctx.info.GetName(), id)
	if err != nil {
		return fmt.Errorf("looking up index %q: %w", label, err)
	}

	if idx == nil {
		return &domain.BusinessError{Err: &domain.ErrIndexNotFound{Index: label}}
	}

	return nil
}

// requireIndexReady checks BOTH that the index is declared on the
// ledger AND that the local replica has primed a live keyspace for it
// (CurrentVersion > 0 in the per-replica IndexVersionState). Returns:
//   - ErrIndexNotFound when the index isn't declared.
//   - ErrIndexBuilding when the local replica's historical backfill /
//     rewrite hasn't yet performed an atomic switch. This holds for
//     EVERY index kind — builtin (reference, timestamp, inserted_at,
//     address, log_date) and metadata alike. Indexes on NON_EMPTY ledgers
//     allocate PendingVersion=HighWater+1 and completeBackfill promotes it;
//     indexes created while the durable ledger-history state is EMPTY take
//     the direct-ready fast path, regardless of proposal boundaries.
//   - A wrapped error on Pebble I/O failure (per CLAUDE.md invariant
//     #7 the silent "treat as building" fallback is forbidden).
//
// Returns the resolved CurrentVersion on success — callers that key
// their forward index on the version (metadata) use it; builtin
// callers ignore it. The version comes from `ctx.indexVersionFor`,
// which MUST read the version state through the iteration snapshot so
// the gate and the scan observe the same point-in-time view of the
// atomic-switch state; only its in-flight check consults the live
// tracker (readstore.Store.PinnedVersionResolver), which serves the
// version a promotion replaced while that promotion is committed but not
// yet flushed, and refuses when nothing is retained.
func requireIndexReady(ctx *compileCtx, id *commonpb.IndexID, label string) (readstore.ResolvedIndexVersion, error) {
	if err := checkIndexed(ctx, id, label); err != nil {
		return readstore.ResolvedIndexVersion{}, err
	}

	resolved, primed, err := ctx.indexVersionFor(indexes.Canonical(id))
	if err != nil {
		return readstore.ResolvedIndexVersion{}, fmt.Errorf("resolving index version for %s: %w", label, err)
	}

	if !primed {
		// checkIndexed passed, so the registry lists this index at the read's
		// pin — its CreateIndex applied at or below that pin. Alignment puts
		// the fold cursor at or beyond the pin, so the builder has folded that
		// log and written the per-replica record. Its absence therefore means
		// the record was written and later deleted: the index was REMOVED
		// after the pin, not still building. Reporting it as building would
		// tell the client to wait for something that will never arrive.
		//
		// Nothing at runtime lowers the main store beneath the read index and
		// so inverts this: RestoreCheckpoint's only production caller installs
		// a checkpoint fetched FROM the leader, which moves the node forward,
		// and an applied index can never exceed the leader's log to begin
		// with.
		return readstore.ResolvedIndexVersion{}, &domain.BusinessError{Err: &domain.ErrIndexNotFound{Index: label}}
	}

	if resolved.Version == 0 {
		return readstore.ResolvedIndexVersion{}, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: label}}
	}

	return resolved, nil
}

// targetTypeForQueryTarget maps a QueryTarget to the matching TargetType used
// as a discriminator in MetadataIndexID and metadata schemas. Defaults to
// TARGET_TYPE_LEDGER for query targets without a corresponding metadata
// namespace; callers must not invoke this helper outside the metadata
// condition path.
func targetTypeForQueryTarget(t commonpb.QueryTarget) commonpb.TargetType {
	switch t {
	case commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS:
		return commonpb.TargetType_TARGET_TYPE_ACCOUNT
	case commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS:
		return commonpb.TargetType_TARGET_TYPE_TRANSACTION
	default:
		return commonpb.TargetType_TARGET_TYPE_LEDGER
	}
}

// --- Helpers ---

// pebbleAccountExists checks if at least one attribute key exists for the given
// account in Pebble. Checks Volume keys first (most common), falls back to Metadata.
func pebbleAccountExists(reader dal.PebbleReader, ledgerName string, address string) (bool, error) {
	// Check Volume keys: [0xF1][V][ledgerName padded 64B][address][sepVolume].
	canonicalBase := make([]byte, dal.LedgerNameFixedSize+len(address))
	copy(canonicalBase[:dal.LedgerNameFixedSize], ledgerName)
	copy(canonicalBase[dal.LedgerNameFixedSize:], address)

	volPrefix := make([]byte, 2+len(canonicalBase)+1)
	volPrefix[0] = dal.ZoneAttributes
	volPrefix[1] = dal.SubAttrVolume
	copy(volPrefix[2:], canonicalBase)
	volPrefix[2+len(canonicalBase)] = dal.CanonicalKeySepVolume

	volUpper := readstore.IncrementBytes(volPrefix)

	vIter, err := dal.NewBoundedIter(reader, volPrefix, volUpper)
	if err != nil {
		return false, err
	}

	found, err := boundedIterHasFirst(vIter)
	if err != nil || found {
		return found, err
	}

	// Check Metadata keys: [0xF1][M][ledgerName padded 64B][address][sepMetadata].
	metaPrefix := make([]byte, 2+len(canonicalBase)+1)
	metaPrefix[0] = dal.ZoneAttributes
	metaPrefix[1] = dal.SubAttrMetadata
	copy(metaPrefix[2:], canonicalBase)
	metaPrefix[2+len(canonicalBase)] = dal.CanonicalKeySepMetadata

	metaUpper := readstore.IncrementBytes(metaPrefix)

	mIter, err := dal.NewBoundedIter(reader, metaPrefix, metaUpper)
	if err != nil {
		return false, err
	}

	return boundedIterHasFirst(mIter)
}

// pebbleTxExists checks if at least one attribute key exists for the given
// transaction in Pebble. Key prefix: [0xF1][T][ledgerName padded 64B][sepTransaction][txID(8B)].
func pebbleTxExists(reader dal.PebbleReader, ledgerName string, txID uint64) (bool, error) {
	prefix := make([]byte, 2+dal.LedgerNameFixedSize+1+8)
	prefix[0] = dal.ZoneAttributes
	prefix[1] = dal.SubAttrTransaction
	copy(prefix[2:2+dal.LedgerNameFixedSize], ledgerName)
	prefix[2+dal.LedgerNameFixedSize] = dal.CanonicalKeySepTransaction
	binary.BigEndian.PutUint64(prefix[2+dal.LedgerNameFixedSize+1:], txID)

	upperBound := readstore.IncrementBytes(prefix)

	iter, err := dal.NewBoundedIter(reader, prefix, upperBound)
	if err != nil {
		return false, err
	}

	return boundedIterHasFirst(iter)
}

// pebbleKeyExists checks if an exact key exists in a Pebble reader.
func pebbleKeyExists(reader dal.PebbleReader, key []byte) (bool, error) {
	upper := readstore.IncrementBytes(key)

	iter, err := dal.NewBoundedIter(reader, key, upper)
	if err != nil {
		return false, err
	}

	return boundedIterHasExactKey(iter, key)
}

type existenceIterator interface {
	First() bool
	Key() []byte
	Error() error
	Close() error
}

// boundedIterHasFirst distinguishes an empty range from positioning or close failures.
func boundedIterHasFirst(iter existenceIterator) (bool, error) {
	found := iter.First()
	err := errors.Join(iter.Error(), iter.Close())
	if err != nil {
		return false, err
	}

	return found, nil
}

func boundedIterHasExactKey(iter existenceIterator, key []byte) (bool, error) {
	found := iter.First()
	exact := found && bytes.Equal(iter.Key(), key)
	err := errors.Join(iter.Error(), iter.Close())
	if err != nil {
		return false, err
	}

	return exact, nil
}

// track wraps an iterator with a TrackedIterator when profiling is active.
// It also sets profile.Root to the new stats node.
func track[D readstore.Direction](iter readstore.Iterator[D], profile *QueryProfile, stats *IteratorStats) readstore.Iterator[D] {
	if profile == nil {
		return iter
	}

	profile.Root = stats

	return NewTrackedIterator(iter, stats)
}

// isSupportedTarget reports whether the compiler can materialize a query for
// the given target. Kept as an explicit allow-list (not "!= 0") so a newly
// added QueryTarget enum value is rejected until its iteration + enrichment
// paths are wired, rather than silently falling through to an empty result.
func isSupportedTarget(target commonpb.QueryTarget) bool {
	switch target {
	case commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
		commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS,
		commonpb.QueryTarget_QUERY_TARGET_LOGS:
		return true
	default:
		return false
	}
}

// targetHumanName returns a human-readable name for a query target. It
// delegates to commonpb.TargetHumanName so the compile layer and the shared
// validity table produce identical target labels.
func targetHumanName(target commonpb.QueryTarget) string {
	return commonpb.TargetHumanName(target)
}

// targetNamespace returns the read-index namespace for a query target.
func targetNamespace(target commonpb.QueryTarget) string {
	switch target {
	case commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS:
		return readstore.NamespaceTransaction
	case commonpb.QueryTarget_QUERY_TARGET_LOGS:
		return readstore.NamespaceLog
	default:
		return readstore.NamespaceAccount
	}
}

func resolveString(cond *commonpb.StringCondition, params map[string]*commonpb.ParameterValue) (string, error) {
	switch v := cond.GetValue().(type) {
	case *commonpb.StringCondition_Hardcoded:
		return v.Hardcoded, nil
	case *commonpb.StringCondition_Param:
		return extractString(params, v.Param)
	default:
		return "", domain.NewFilterCompilationError("string condition has no value")
	}
}

func resolveBool(cond *commonpb.BoolCondition, params map[string]*commonpb.ParameterValue) (bool, error) {
	switch v := cond.GetValue().(type) {
	case *commonpb.BoolCondition_Hardcoded:
		return v.Hardcoded, nil
	case *commonpb.BoolCondition_Param:
		return extractBool(params, v.Param)
	default:
		return false, domain.NewFilterCompilationError("bool condition has no value")
	}
}

func resolveParamInt64(params map[string]*commonpb.ParameterValue, name string) (int64, error) {
	return extractInt64(params, name)
}

func resolveParamUint64(params map[string]*commonpb.ParameterValue, name string) (uint64, error) {
	return extractUint64(params, name)
}

// extractString extracts a string parameter, returning a clear error on type mismatch or nil value.
func extractString(params map[string]*commonpb.ParameterValue, name string) (string, error) {
	val, ok := params[name]
	if !ok {
		return "", domain.NewFilterCompilationError("parameter %q not provided", name)
	}

	if val == nil || val.GetValue() == nil {
		return "", domain.NewFilterCompilationError("parameter %q has a nil value, expected string", name)
	}

	switch v := val.GetValue().(type) {
	case *commonpb.ParameterValue_StringValue:
		return v.StringValue, nil
	default:
		return "", domain.NewFilterCompilationError("parameter %q: expected string value, got %s", name, paramTypeName(val))
	}
}

// extractBool extracts a bool parameter, returning a clear error on type mismatch or nil value.
// It also accepts string values that strconv.ParseBool recognises ("true",
// "false", "1", "0", etc.), so a client that doesn't know the target type
// can pass through the safe default of sending strings — see #249.
func extractBool(params map[string]*commonpb.ParameterValue, name string) (bool, error) {
	val, ok := params[name]
	if !ok {
		return false, domain.NewFilterCompilationError("parameter %q not provided", name)
	}

	if val == nil || val.GetValue() == nil {
		return false, domain.NewFilterCompilationError("parameter %q has a nil value, expected bool", name)
	}

	switch v := val.GetValue().(type) {
	case *commonpb.ParameterValue_BoolValue:
		return v.BoolValue, nil
	case *commonpb.ParameterValue_StringValue:
		b, err := strconv.ParseBool(v.StringValue)
		if err != nil {
			return false, domain.NewFilterCompilationError("parameter %q: cannot parse %q as bool: %v", name, v.StringValue, err)
		}

		return b, nil
	default:
		return false, domain.NewFilterCompilationError("parameter %q: expected bool value, got %s", name, paramTypeName(val))
	}
}

// extractInt64 extracts an int64 parameter. It also accepts uint64 values
// that fit in int64, and string values that parse cleanly as int64 (so a
// client that doesn't know the target type can pass through the safe
// default of sending strings — see #249).
func extractInt64(params map[string]*commonpb.ParameterValue, name string) (int64, error) {
	val, ok := params[name]
	if !ok {
		return 0, domain.NewFilterCompilationError("parameter %q not provided", name)
	}

	if val == nil || val.GetValue() == nil {
		return 0, domain.NewFilterCompilationError("parameter %q has a nil value, expected int64", name)
	}

	switch v := val.GetValue().(type) {
	case *commonpb.ParameterValue_Int64Value:
		return v.Int64Value, nil
	case *commonpb.ParameterValue_Uint64Value:
		if v.Uint64Value > math.MaxInt64 {
			return 0, domain.NewFilterCompilationError("parameter %q: uint64 value %d overflows int64", name, v.Uint64Value)
		}

		return int64(v.Uint64Value), nil
	case *commonpb.ParameterValue_StringValue:
		n, err := strconv.ParseInt(v.StringValue, 10, 64)
		if err != nil {
			return 0, domain.NewFilterCompilationError("parameter %q: cannot parse %q as int64: %v", name, v.StringValue, err)
		}

		return n, nil
	default:
		return 0, domain.NewFilterCompilationError("parameter %q: expected int64 value, got %s", name, paramTypeName(val))
	}
}

// extractUint64 extracts a uint64 parameter. It also accepts non-negative
// int64 values and string values that parse cleanly as uint64 (so a client
// that doesn't know the target type can pass through the safe default of
// sending strings — see #249).
func extractUint64(params map[string]*commonpb.ParameterValue, name string) (uint64, error) {
	val, ok := params[name]
	if !ok {
		return 0, domain.NewFilterCompilationError("parameter %q not provided", name)
	}

	if val == nil || val.GetValue() == nil {
		return 0, domain.NewFilterCompilationError("parameter %q has a nil value, expected uint64", name)
	}

	switch v := val.GetValue().(type) {
	case *commonpb.ParameterValue_Uint64Value:
		return v.Uint64Value, nil
	case *commonpb.ParameterValue_Int64Value:
		if v.Int64Value < 0 {
			return 0, domain.NewFilterCompilationError("parameter %q: negative int64 value %d cannot be used as uint64", name, v.Int64Value)
		}

		return uint64(v.Int64Value), nil
	case *commonpb.ParameterValue_StringValue:
		n, err := strconv.ParseUint(v.StringValue, 10, 64)
		if err != nil {
			return 0, domain.NewFilterCompilationError("parameter %q: cannot parse %q as uint64: %v", name, v.StringValue, err)
		}

		return n, nil
	default:
		return 0, domain.NewFilterCompilationError("parameter %q: expected uint64 value, got %s", name, paramTypeName(val))
	}
}

// paramTypeName returns a human-readable name for the type of a ParameterValue.
func paramTypeName(pv *commonpb.ParameterValue) string {
	switch pv.GetValue().(type) {
	case *commonpb.ParameterValue_StringValue:
		return "string"
	case *commonpb.ParameterValue_Int64Value:
		return "int64"
	case *commonpb.ParameterValue_Uint64Value:
		return "uint64"
	case *commonpb.ParameterValue_BoolValue:
		return "bool"
	default:
		return "unknown"
	}
}

// materialize drains iter into one sorted slice and serves it in D's order.
// Value-ordered ranges surface rows in (value, entity) order, so neither
// direction can stream them; both borrow the same single slice.
//
// A drain that ended in an error yields no iterator: the entities collected
// so far are a prefix of the range, and a SliceIterator cannot carry the
// failure — its Err is nil by construction, so returning one would present a
// truncated range as a complete answer that every later check reads as clean.
func materialize[D readstore.Direction](iter readstore.EntityIterator, profile *QueryProfile, stats *IteratorStats) (*readstore.SliceIterator[D], error) {
	entities, err := materializeEntities(iter, profile, stats)
	if err != nil {
		return nil, err
	}

	return readstore.Slice[D](entities), nil
}

// materializeEntities is the drain itself. When profile is non-nil, it
// increments the global MaterializedRanges and MaterializedItems counters;
// when stats is non-nil, it also accumulates the same counts on the per-node
// stats so the iterator-tree dump can attribute materialization cost to a
// specific branch.
func materializeEntities(iter readstore.EntityIterator, profile *QueryProfile, stats *IteratorStats) ([][]byte, error) {
	if profile != nil {
		profile.MaterializedRanges++
	}

	if stats != nil {
		stats.MaterializedRanges++
	}

	defer iter.Close()

	var entities [][]byte

	for iter.Next() {
		entity := iter.Current()
		cp := make([]byte, len(entity))
		copy(cp, entity)
		entities = append(entities, cp)
	}

	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("materializing range: %w", err)
	}

	if profile != nil {
		profile.MaterializedItems += len(entities)
	}

	if stats != nil {
		stats.MaterializedItems += len(entities)
	}

	sortEntities(entities)

	return entities, nil
}

// intRangeBounds builds the [lower, upper) event-key range for a signed
// metadata range condition. Shared by both directions so the scanned keyspace
// cannot drift between them.
func intRangeBounds(mc *metadataCtx, bounds resolvedIntBounds) (lower, upper []byte) {
	lower = make([]byte, 0, len(mc.prefix)+9)
	lower = append(lower, mc.prefix...)
	upper = make([]byte, 0, len(mc.prefix)+9)
	upper = append(upper, mc.prefix...)

	if bounds.hasMin {
		lower = readstore.EncodeInt64(lower, bounds.min)
	} else {
		lower = append(lower, readstore.TypeTagInt)
	}

	if bounds.hasMax {
		upper = readstore.EncodeInt64(upper, bounds.max)
	} else {
		upper = append(upper, readstore.TypeTagInt+1)
	}

	return lower, upper
}

// uintRangeBounds is intRangeBounds for unsigned metadata ranges.
func uintRangeBounds(mc *metadataCtx, bounds resolvedUintBounds) (lower, upper []byte) {
	lower = make([]byte, 0, len(mc.prefix)+9)
	lower = append(lower, mc.prefix...)
	upper = make([]byte, 0, len(mc.prefix)+9)
	upper = append(upper, mc.prefix...)

	if bounds.hasMin {
		lower = readstore.EncodeUint64(lower, bounds.min)
	} else {
		lower = append(lower, readstore.TypeTagUint)
	}

	if bounds.hasMax {
		upper = readstore.EncodeUint64(upper, bounds.max)
	} else {
		upper = append(upper, readstore.TypeTagUint+1)
	}

	return lower, upper
}

// timestampRangeBounds builds the scan range and entity extraction offsets for
// the timestamp-keyed indexes, whose layout is
// [prefix_byte][ledger\x00][timestamp_BE(8B)][entityID_BE(8B)].
func timestampRangeBounds(ledgerPrefix []byte, bounds resolvedUintBounds) (lower, upper []byte, entityOffset, entityLen int) {
	entityOffset = len(ledgerPrefix) + 8
	entityLen = 8

	lower = make([]byte, 0, len(ledgerPrefix)+8)
	lower = append(lower, ledgerPrefix...)
	upper = make([]byte, 0, len(ledgerPrefix)+8)
	upper = append(upper, ledgerPrefix...)

	if bounds.hasMin {
		minBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(minBytes, bounds.min)
		lower = append(lower, minBytes...)
	}

	if bounds.hasMax {
		maxBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(maxBytes, bounds.max)
		upper = append(upper, maxBytes...)
	} else {
		upper = dal.PrefixUpperBound(ledgerPrefix)
	}

	if !bounds.hasMin {
		lower = ledgerPrefix
	}

	return lower, upper, entityOffset, entityLen
}
func sortEntities(entities [][]byte) {
	sort.Slice(entities, func(i, j int) bool {
		return bytes.Compare(entities[i], entities[j]) < 0
	})
}

func closeAll[D readstore.Direction](iters []readstore.Iterator[D]) {
	for _, it := range iters {
		it.Close()
	}
}

// txAddressIndexID maps an AddressRole to the IndexID covering it on the
// transactions target, along with a human-readable label for error messages.
func txAddressIndexID(role commonpb.AddressRole) (*commonpb.IndexID, string) {
	switch role {
	case commonpb.AddressRole_ADDRESS_ROLE_SOURCE:
		return indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS), "source"
	case commonpb.AddressRole_ADDRESS_ROLE_DESTINATION:
		return indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS), "destination"
	default:
		return indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS), "address"
	}
}

// SchemaFieldsForTarget extracts the relevant metadata fields map from a schema
// based on the query target. Returns nil if schema is nil.
func SchemaFieldsForTarget(schema *commonpb.MetadataSchema, target commonpb.QueryTarget) map[string]*commonpb.MetadataFieldSchema {
	if schema == nil {
		return nil
	}

	if target == commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
		return schema.GetTransactionFields()
	}

	return schema.GetAccountFields()
}

// validateAndCoerceCondition validates a field condition against the declared schema type.
// It returns the (possibly coerced) condition or an error for incompatible types.
// ExistsCondition is always valid regardless of schema type.
func validateAndCoerceCondition(fc *commonpb.FieldCondition, fieldSchema *commonpb.MetadataFieldSchema) (*commonpb.FieldCondition, error) {
	fieldName := fc.GetField().GetMetadata()
	schemaType := fieldSchema.GetType()

	switch fc.GetCondition().(type) {
	case *commonpb.FieldCondition_ExistsCond:
		return fc, nil

	case *commonpb.FieldCondition_IntCond:
		// Datetime is stored as signed int64 micros, so it accepts integer
		// bounds verbatim like any signed field (compileIntCondition uses the
		// order-preserving EncodeInt64 path, matching the index encoding).
		if commonpb.IsSignedType(schemaType) || commonpb.IsDatetimeType(schemaType) {
			return fc, nil
		}

		if commonpb.IsUnsignedType(schemaType) {
			return coerceIntToUint(fc)
		}

		return nil, domain.NewFilterCompilationError("field %q is declared as %s, cannot use integer condition", fieldName, schemaType)

	case *commonpb.FieldCondition_UintCond:
		if commonpb.IsUnsignedType(schemaType) {
			return fc, nil
		}

		return nil, domain.NewFilterCompilationError("field %q is declared as %s, cannot use unsigned integer condition", fieldName, schemaType)

	case *commonpb.FieldCondition_StringCond:
		if schemaType == commonpb.MetadataType_METADATA_TYPE_STRING {
			return fc, nil
		}

		return nil, domain.NewFilterCompilationError("field %q is declared as %s, cannot use string condition", fieldName, schemaType)

	case *commonpb.FieldCondition_BoolCond:
		if schemaType == commonpb.MetadataType_METADATA_TYPE_BOOL {
			return fc, nil
		}

		return nil, domain.NewFilterCompilationError("field %q is declared as %s, cannot use bool condition", fieldName, schemaType)

	default:
		return fc, nil
	}
}

// coerceIntToUint converts an IntCondition to a UintCondition for unsigned schema fields.
// Returns an error if any bound is negative.
func coerceIntToUint(fc *commonpb.FieldCondition) (*commonpb.FieldCondition, error) {
	fieldName := fc.GetField().GetMetadata()
	intCond := fc.GetIntCond()

	uintCond := &commonpb.UintCondition{
		MinExclusive: intCond.GetMinExclusive(),
		MaxExclusive: intCond.GetMaxExclusive(),
		ParamMin:     intCond.GetParamMin(),
		ParamMax:     intCond.GetParamMax(),
	}

	if intCond.Min != nil {
		v := intCond.GetMin()
		if v < 0 {
			return nil, domain.NewFilterCompilationError("field %q is unsigned, cannot use negative min bound %d", fieldName, v)
		}

		uv := uint64(v)
		uintCond.Min = &uv
	}

	if intCond.Max != nil {
		v := intCond.GetMax()
		if v < 0 {
			return nil, domain.NewFilterCompilationError("field %q is unsigned, cannot use negative max bound %d", fieldName, v)
		}

		uv := uint64(v)
		uintCond.Max = &uv
	}

	return &commonpb.FieldCondition{
		Field:     fc.GetField(),
		Condition: &commonpb.FieldCondition_UintCond{UintCond: uintCond},
	}, nil
}
