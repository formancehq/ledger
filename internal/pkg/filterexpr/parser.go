package filterexpr

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/alecthomas/participle/v2"
	"github.com/alecthomas/participle/v2/lexer"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// MaxParseDepth bounds the nesting depth participle is allowed to
// descend through during Parse. Participle does recursive-descent
// parsing on the grammar rules `UnaryExpr → 'not' UnaryExpr` and
// `Primary → '(' OrExpr ')'`; an input with 100k repetitions of
// `not ` or `(` overflows the Go stack — a fatal, unrecoverable
// process abort (review-2 L-19 / #341).
//
// 200 is well above any legitimate filter expression. The check is
// a syntactic upper bound (counts `not` keywords plus open parens),
// not an exact AST depth — but those tokens are the only sources of
// participle recursion in this grammar.
const MaxParseDepth = 200

// ErrFilterTooDeep is returned by Parse when the lexical nesting
// indicators exceed MaxParseDepth.
var ErrFilterTooDeep = fmt.Errorf("filter expression nesting exceeds maximum depth (%d)", MaxParseDepth)

// Custom lexer: Keywords are matched before Ident so that reserved words
// (and, or, not, in, between, metadata, address, source, destination, ledger,
// exists, true, false) cannot be consumed as bare values.
//
// A bare Ident is plain-alphanumeric (`[a-zA-Z_][a-zA-Z0-9_]*`): it does NOT
// include `-`, `:`, `.`, `/`. Any key or value that contains one of those special
// characters must be written as a quoted String (EN-1547). This is what makes the
// keyword `\b` boundary safe — a keyword can no longer be the prefix of a longer
// bare identifier that continues with punctuation (there is no such identifier),
// so `metadata["x-request-id"]` / `metadata["foo.bar"]` are expressible via
// quoting rather than mis-tokenizing. The one structured exception is the asset
// reference `BASE/PRECISION` (e.g. USD/2), which has its own AssetRef token
// (matched before Ident) because it is a first-class literal in the `has asset`
// position, not a free-form string.
var filterLexer = lexer.MustSimple([]lexer.SimpleRule{
	{Name: "Whitespace", Pattern: `\s+`},
	{Name: "OpEq", Pattern: `==`},
	{Name: "OpNe", Pattern: `!=`},
	{Name: "OpPrefix", Pattern: `\^=`},
	{Name: "OpGte", Pattern: `>=`},
	{Name: "OpLte", Pattern: `<=`},
	{Name: "OpGt", Pattern: `>`},
	{Name: "OpLt", Pattern: `<`},
	{Name: "LBracket", Pattern: `\[`},
	{Name: "RBracket", Pattern: `\]`},
	{Name: "LParen", Pattern: `\(`},
	{Name: "RParen", Pattern: `\)`},
	{Name: "Dollar", Pattern: `\$`},
	{Name: "String", Pattern: `"[^"]*"|'[^']*'`},
	{Name: "Comma", Pattern: `,`},
	// Built from commonpb.FilterGrammarKeywords. After '$', Value accepts either
	// Keyword or Ident, so keyword parameter names remain unambiguous.
	{Name: "Keyword", Pattern: `\b(` + strings.Join(commonpb.FilterGrammarKeywords, "|") + `)\b`},
	{Name: "Number", Pattern: `-?[0-9]+`},
	// AssetRef is the base/precision asset reference (e.g. USD/2) used only in the
	// `has asset` position. It is its own token — matched before Ident — because
	// the `/` separator is not an Ident char. The bare base form (USD) has no `/`
	// and lexes as an ordinary Ident; only the slashed form needs this rule.
	{Name: "AssetRef", Pattern: `[a-zA-Z][a-zA-Z0-9]*/[0-9]+`},
	{Name: "Ident", Pattern: `[a-zA-Z_][a-zA-Z0-9_]*`},
})

var filterParser = participle.MustBuild[OrExpr](
	participle.Lexer(filterLexer),
	participle.Elide("Whitespace"),
)

// Parse parses a human-readable filter expression into a QueryFilter, resolving
// bare field names against target.
//
// The grammar is context-free, but the bare fields are target-aware: their
// proto arm depends on the query target. On QUERY_TARGET_AUDIT the bare audit
// fields (seq, proposal_id, timestamp, log_seq, outcome, caller_subject, ledger,
// order_type, idempotency_key) resolve to the AuditCondition arm; on every other
// target the intrinsic fields resolve to their own arms — `id`, `timestamp`,
// `insertedAt`, `revertedAt` to the transaction builtin ranges, `reference` /
// `reverted` to their transaction conditions, `logId` / `date` to the log
// ranges, `ledger` to the LedgerCondition — and the audit-only field names are
// rejected (they carry no meaning off the audit target). This is what lets a
// single flat DSL serve both audit reads (`outcome == failure`, `ledger ==
// main`, `timestamp >= "…"`) and transaction/log reads (`timestamp >= "…"`,
// `ledger == main`) without an `audit[…]` namespace prefix (EN-1549). The
// intrinsic field names are those of the structured JSON DSL, so both forms
// cover the same fields.
//
// Grammar:
//
//	expression     := or_expr
//	:= and_expr ("or" and_expr)*
//	and_expr       := unary_expr ("and" unary_expr)*
//	unary_expr     := "not" unary_expr | primary
//	:= "(" expression ")" | condition
//	:= asset_cond | metadata_cond | address_cond | field_cond
//	metadata_cond  := "metadata" "[" KEY "]" ("==" VALUE | "!=" VALUE | ">" VALUE | ">=" VALUE | "<" VALUE | "<=" VALUE | "between" VALUE "and" VALUE | "exists" | "in" "(" VALUE ("," VALUE)* ")")
//	address_cond   := ("address" | "source" | "destination") ("==" VALUE | "^=" VALUE | "in" "(" VALUE ("," VALUE)* ")")
//	field_cond     := FIELD ("contains" VALUE | "==" VALUE | ">" VALUE | ">=" VALUE | "<" VALUE | "<=" VALUE | "between" VALUE "and" VALUE | "in" "(" VALUE ("," VALUE)* ")")
//	value          := "$" (Ident | Keyword) | "true" | "false" | String | Number | Ident
func Parse(input string, target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	// Reject pathologically nested inputs BEFORE handing them to
	// participle. Participle's recursive-descent parser would
	// otherwise stack-overflow on counts beyond a few thousand,
	// killing the process (#341). Count open parens plus `not`
	// occurrences as a conservative syntactic depth proxy.
	if strings.Count(input, "(")+strings.Count(input, "not") > MaxParseDepth {
		return nil, ErrFilterTooDeep
	}

	ast, err := filterParser.ParseString("", input)
	if err != nil {
		return nil, fmt.Errorf("parse error: %w", err)
	}

	return ast.toProto(target)
}

// --- AST types ---

type OrExpr struct {
	Operands []*AndExpr `parser:"@@ ('or' @@)*"`
}

func (e *OrExpr) toProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if len(e.Operands) == 1 {
		return e.Operands[0].toProto(target)
	}

	filters := make([]*commonpb.QueryFilter, len(e.Operands))
	for i, op := range e.Operands {
		f, err := op.toProto(target)
		if err != nil {
			return nil, err
		}

		filters[i] = f
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Or{
			Or: &commonpb.OrFilter{Filters: filters},
		},
	}, nil
}

type AndExpr struct {
	Operands []*UnaryExpr `parser:"@@ ('and' @@)*"`
}

func (e *AndExpr) toProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if len(e.Operands) == 1 {
		return e.Operands[0].toProto(target)
	}

	filters := make([]*commonpb.QueryFilter, len(e.Operands))
	for i, op := range e.Operands {
		f, err := op.toProto(target)
		if err != nil {
			return nil, err
		}

		filters[i] = f
	}

	// An `and` of exactly two complementary single-bound builtin range clauses
	// (one lower, one upper on the same builtin field) folds into a single range
	// condition, mirroring the JSON codec's foldRangeAnd. This is what lets an
	// exclusive closed range survive a Format -> Parse round-trip: Format emits
	// `id > X and id < Y` (a `between` would drop the exclusivity), and this fold
	// rebuilds the single UintCondition it came from.
	if folded, ok := commonpb.FoldBalanceRangeAnd(filters); ok {
		return folded, nil
	}
	if folded, ok := foldClosedRangeAnd(filters); ok {
		return folded, nil
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_And{
			And: &commonpb.AndFilter{Filters: filters},
		},
	}, nil
}

// foldClosedRangeAnd merges exactly two complementary single-bound range clauses
// on the same field into one range condition. It is the textual-parser
// counterpart of commonpb.foldRangeAnd (which folds the JSON `$and` of a
// $gt/$gte and a $lt/$lte), so both DSLs collapse a closed range to the
// identical proto. It fires on every uint range the bare fields produce: the
// transaction builtins (id, timestamp, insertedAt, revertedAt), the log id and
// date, and the uint/datetime audit fields. ok=false leaves the `and` untouched.
func foldClosedRangeAnd(filters []*commonpb.QueryFilter) (*commonpb.QueryFilter, bool) {
	if len(filters) != 2 {
		return nil, false
	}

	keyA, a, rebuild, okA := uintRangeLeaf(filters[0])
	keyB, b, _, okB := uintRangeLeaf(filters[1])
	if !okA || !okB || keyA != keyB {
		return nil, false
	}

	uc, ok := mergeComplementaryBounds(a, b)
	if !ok {
		return nil, false
	}

	return rebuild(uc), true
}

// uintRangeLeaf decomposes a bare-field uint range leaf into a key identifying
// its field (two leaves fold only when their keys match), its condition, and a
// constructor rebuilding the same leaf around a merged condition. ok=false for
// every other leaf.
func uintRangeLeaf(f *commonpb.QueryFilter) (string, *commonpb.UintCondition, func(*commonpb.UintCondition) *commonpb.QueryFilter, bool) {
	switch v := f.GetFilter().(type) {
	case *commonpb.QueryFilter_BuiltinUint:
		field := v.BuiltinUint.GetField()

		return "tx:" + field.String(), v.BuiltinUint.GetCond(), func(uc *commonpb.UintCondition) *commonpb.QueryFilter {
			return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{
				BuiltinUint: &commonpb.BuiltinUintCondition{Field: field, Cond: uc},
			}}
		}, true
	case *commonpb.QueryFilter_LogBuiltinUint:
		field := v.LogBuiltinUint.GetField()

		return "log:" + field.String(), v.LogBuiltinUint.GetCond(), func(uc *commonpb.UintCondition) *commonpb.QueryFilter {
			return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogBuiltinUint{
				LogBuiltinUint: &commonpb.LogBuiltinUintCondition{Field: field, Cond: uc},
			}}
		}, true
	case *commonpb.QueryFilter_LogId:
		return "logId", v.LogId.GetCond(), func(uc *commonpb.UintCondition) *commonpb.QueryFilter {
			return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{
				LogId: &commonpb.LogIdCondition{Cond: uc},
			}}
		}, true
	case *commonpb.QueryFilter_Audit:
		uc := v.Audit.GetUintCond()
		if uc == nil {
			return "", nil, nil, false
		}
		field := v.Audit.GetField()

		return "audit:" + field.String(), uc, func(uc *commonpb.UintCondition) *commonpb.QueryFilter {
			return auditQF(field, &commonpb.AuditCondition{Condition: &commonpb.AuditCondition_UintCond{UintCond: uc}})
		}, true
	default:
		return "", nil, nil, false
	}
}

// mergeComplementaryBounds combines two single-bound UintConditions — one with
// only a lower bound, the other with only an upper bound — into one closed range,
// preserving each side's exclusivity. Returns ok=false unless the pair is exactly
// one lower + one upper single-bound condition (e.g. two lower bounds, an
// already-closed range, or an equality do not fold).
func mergeComplementaryBounds(x, y *commonpb.UintCondition) (*commonpb.UintCondition, bool) {
	lower, upper := x, y
	if isSingleLowerBound(y) && isSingleUpperBound(x) {
		lower, upper = y, x
	}

	if !isSingleLowerBound(lower) || !isSingleUpperBound(upper) {
		return nil, false
	}

	// Each side is a literal or a $param; copying both the literal pointer and the
	// param name carries whichever one is set.
	return &commonpb.UintCondition{
		Min:          lower.Min,
		ParamMin:     lower.GetParamMin(),
		Max:          upper.Max,
		ParamMax:     upper.GetParamMax(),
		MinExclusive: lower.GetMinExclusive(),
		MaxExclusive: upper.GetMaxExclusive(),
	}, true
}

// isSingleLowerBound reports whether uc carries only a lower bound (a literal Min
// or a ParamMin, and no upper bound of either kind). isSingleUpperBound is the
// symmetric check.
func isSingleLowerBound(uc *commonpb.UintCondition) bool {
	return hasLowerBound(uc) && !hasUpperBound(uc)
}

func isSingleUpperBound(uc *commonpb.UintCondition) bool {
	return hasUpperBound(uc) && !hasLowerBound(uc)
}

func hasLowerBound(uc *commonpb.UintCondition) bool {
	return uc.Min != nil || uc.GetParamMin() != ""
}

func hasUpperBound(uc *commonpb.UintCondition) bool {
	return uc.Max != nil || uc.GetParamMax() != ""
}

type UnaryExpr struct {
	Not     *UnaryExpr `parser:"  'not' @@"`
	Primary *Primary   `parser:"| @@"`
}

func (e *UnaryExpr) toProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if e.Not != nil {
		inner, err := e.Not.toProto(target)
		if err != nil {
			return nil, err
		}

		return &commonpb.QueryFilter{
			Filter: &commonpb.QueryFilter_Not{
				Not: &commonpb.NotFilter{Filter: inner},
			},
		}, nil
	}

	return e.Primary.toProto(target)
}

type Primary struct {
	Group     *OrExpr    `parser:"  '(' @@ ')'"`
	Condition *Condition `parser:"| @@"`
}

func (p *Primary) toProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if p.Group != nil {
		return p.Group.toProto(target)
	}

	return p.Condition.toProto(target)
}

// Condition tries the specialized productions first (asset / metadata / address),
// then falls back to the generic FieldCond for every bare `field OP value` form
// — the intrinsic fields (`id`, `timestamp`, `insertedAt`, `revertedAt`,
// `reference`, `reverted`, `logId`, `date`, `ledger`) and the bare audit fields. PEG alternation ordering matters: FieldCond's `@(Ident | Keyword)`
// would otherwise swallow the `has`/`metadata`/`address` lead tokens, so it must
// come last.
type Condition struct {
	Balance  *BalanceCond  `parser:"  @@"`
	Asset    *AssetCond    `parser:"| @@"`
	Metadata *MetadataCond `parser:"| @@"`
	Address  *AddressCond  `parser:"| @@"`
	Field    *FieldCond    `parser:"| @@"`
}

func (c *Condition) toProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if c.Balance != nil {
		return c.Balance.toProto()
	}
	if c.Asset != nil {
		return c.Asset.toProto()
	}

	if c.Metadata != nil {
		return c.Metadata.toProto()
	}

	if c.Field != nil {
		return c.Field.toProto(target)
	}

	return c.Address.toProto()
}

// --- Bare field conditions ---

// FieldCond is the generic `field OP value` production for bare, target-aware
// field names: the intrinsic fields (see intrinsicToProto) and — on the audit
// target — the audit fields (commonpb.LookupAuditField). Which proto arm the
// field resolves to is decided at toProto time from the query target (EN-1549),
// not by the grammar.
//
// `@(Ident | Keyword)` admits both a plain identifier field (`timestamp`, `seq`,
// `reference`) and a keyword field (`ledger` is a lexer keyword). It deliberately sits
// last in the Condition alternation so the specialized asset/metadata/address
// productions win their lead tokens first.
type FieldCond struct {
	Field string      `parser:"@(Ident | Keyword)"`
	Op    *MetadataOp `parser:"@@"`
}

func (a *FieldCond) toProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if a.Op == nil {
		return nil, fmt.Errorf("field %q requires an operator", a.Field)
	}

	if target == commonpb.QueryTarget_QUERY_TARGET_AUDIT {
		return a.auditToProto()
	}

	return a.intrinsicToProto(target)
}

// auditToProto resolves a bare field on the AUDIT target into the matching
// AuditCondition arm. The field vocabulary is commonpb.LookupAuditField, shared
// with the structured JSON DSL.
func (a *FieldCond) auditToProto() (*commonpb.QueryFilter, error) {
	spec, ok := commonpb.LookupAuditField(a.Field)
	if !ok {
		return nil, fmt.Errorf("unknown audit field %q", a.Field)
	}

	switch spec.Kind {
	case commonpb.AuditFieldKindUint:
		return a.uintToProto(spec.Field)
	case commonpb.AuditFieldKindDatetime:
		return a.datetimeToProto(spec.Field)
	case commonpb.AuditFieldKindString:
		return a.stringToProto(spec.Field)
	default:
		return nil, fmt.Errorf("unhandled audit field kind for %q", a.Field)
	}
}

// intrinsicToProto resolves a bare field on a non-audit target (transactions /
// logs / accounts) into its own proto arm, using the field names of the
// structured JSON DSL so both forms cover the same fields:
//
//   - `id` → transaction or log id range by query target (raw uint);
//   - `timestamp`, `insertedAt`, `revertedAt` → transaction date ranges;
//   - `reference` → ReferenceCondition; `reverted` → RevertedCondition;
//   - `logId` → log id range (raw uint); `date` → log date range;
//   - `ledger` → LedgerCondition; `name` → LedgerNameCondition (==/contains).
//
// Any other bare name (including the audit-only fields) is rejected: those
// field names carry no meaning off the audit target and would otherwise silently
// vanish. Whether a resolved field is valid on the SPECIFIC non-audit target
// (e.g. `date` on transactions) is not decided here — the downstream per-target
// validity gate (domain.ValidateFilterForTarget) handles that, the same way the
// structured JSON DSL does. The public `id` field is the exception: it resolves
// to a log ID on LOGS and a transaction ID otherwise.
func (a *FieldCond) intrinsicToProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	if a.Op.Contains != nil && a.Field != "name" {
		return nil, errors.New("contains is supported only for ledger names")
	}
	switch a.Field {
	case "name":
		return a.nameToProto()
	case "timestamp", "date", "insertedAt", "revertedAt":
		return a.dateToProto()
	case "id", "logId":
		return a.idToProto(target)
	case "reference":
		return a.referenceToProto()
	case "reverted":
		return a.revertedToProto()
	case "ledger":
		return a.ledgerToProto()
	default:
		return nil, fmt.Errorf("unknown field %q", a.Field)
	}
}

func auditQF(field commonpb.AuditField, cond *commonpb.AuditCondition) *commonpb.QueryFilter {
	cond.Field = field

	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: cond}}
}

func (a *FieldCond) uintToProto(field commonpb.AuditField) (*commonpb.QueryFilter, error) {
	parse := func(v *Value) (uint64, error) {
		if v.Param != "" {
			return 0, fmt.Errorf("audit field %q does not support parameters", a.Field)
		}

		n, err := strconv.ParseUint(v.resolve(), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("audit field %q requires an unsigned integer, got %q", a.Field, v.resolve())
		}

		return n, nil
	}

	return a.uintProtoWithParse(field, parse)
}

// datetimeToProto builds a uint audit condition whose operands may be written as
// an RFC3339 timestamp (quoted, e.g. "2023-11-14T22:13:20Z") or as raw unsigned
// microseconds. Both forms coerce to the uint64 microseconds the audit index
// stores, through the shared commonpb.CoerceDatetimeMicros (the same coercion the
// structured JSON DSL and the top-level date/timestamp fields use, EN-1544).
func (a *FieldCond) datetimeToProto(field commonpb.AuditField) (*commonpb.QueryFilter, error) {
	parse := func(v *Value) (uint64, error) {
		if v.Param != "" {
			return 0, fmt.Errorf("audit field %q does not support parameters", a.Field)
		}

		return coerceDatetimeValue(v)
	}

	return a.uintProtoWithParse(field, parse)
}

// coerceDatetimeValue turns a resolved DSL Value into the uint64 microseconds a
// date index stores, accepting an RFC3339 timestamp or raw unsigned microseconds
// through the single shared coercion (commonpb.CoerceDatetimeMicros). Pre-epoch
// RFC3339 values are rejected there. Shared by the audit timestamp field and the
// top-level date/timestamp fields (EN-1544) so all three define the accepted
// forms once. Callers reject $param operands before calling this.
func coerceDatetimeValue(v *Value) (uint64, error) {
	return commonpb.CoerceDatetimeMicros(v.resolve())
}

// uintProtoWithParse assembles a uint audit condition from the operator, using
// parse to turn each operand into a uint64. Shared by plain-uint fields and the
// datetime timestamp field.
func (a *FieldCond) uintProtoWithParse(field commonpb.AuditField, parse func(*Value) (uint64, error)) (*commonpb.QueryFilter, error) {
	uc, err := uintConditionFromOp(a.Op, parse, false)
	if err != nil {
		return nil, fmt.Errorf("audit field %q: %w", a.Field, err)
	}

	return auditQF(field, &commonpb.AuditCondition{Condition: &commonpb.AuditCondition_UintCond{UintCond: uc}}), nil
}

// uintConditionFromOp folds a comparison operator (==, >, >=, <, <=, between)
// into a single commonpb.UintCondition, using parse to turn each literal operand
// Value into a uint64. It is the shared range assembler for every textual uint
// range field — the audit uint/datetime fields and the non-audit id/logId/date
// fields (EN-1544) — so the operator-to-bound mapping lives in one place.
//
// With allowParams, a $param operand becomes the ParamMin/ParamMax of its side,
// the same proto the structured JSON DSL builds for {"$gte":{"id":{"$param":…}}};
// a prepared query resolves it at execution (query.resolveUintBounds). Without
// it, every operand goes through parse, whose closure rejects a $param with a
// field-specific message: the audit fields have no parameter-resolution context.
func uintConditionFromOp(op *MetadataOp, parse func(*Value) (uint64, error), allowParams bool) (*commonpb.UintCondition, error) {
	uc := &commonpb.UintCondition{}

	setMin := func(v *Value, exclusive bool) error {
		uc.MinExclusive = exclusive
		if allowParams && v.Param != "" {
			uc.ParamMin = v.Param

			return nil
		}
		n, err := parse(v)
		if err != nil {
			return err
		}
		uc.Min = &n

		return nil
	}
	setMax := func(v *Value, exclusive bool) error {
		uc.MaxExclusive = exclusive
		if allowParams && v.Param != "" {
			uc.ParamMax = v.Param

			return nil
		}
		n, err := parse(v)
		if err != nil {
			return err
		}
		uc.Max = &n

		return nil
	}

	var err error
	switch {
	// op.Prefix is routed to auditToProto before reaching this helper for the
	// one field that supports it (idempotency_key); any remaining Prefix is an error.
	case op.Prefix != nil:
		return nil, errors.New("prefix operator ^= is not supported for numeric or datetime fields")
	case op.Eq != nil:
		if err = setMin(op.Eq, false); err == nil {
			err = setMax(op.Eq, false)
		}
	case op.Gt != nil:
		err = setMin(op.Gt, true)
	case op.Gte != nil:
		err = setMin(op.Gte, false)
	case op.Lt != nil:
		err = setMax(op.Lt, true)
	case op.Lte != nil:
		err = setMax(op.Lte, false)
	case op.Between != nil:
		if err = setMin(op.Between.Low, false); err == nil {
			err = setMax(op.Between.High, false)
		}
	default:
		return nil, errors.New("supports ==, >, >=, <, <= and between only")
	}
	if err != nil {
		return nil, err
	}

	return uc, nil
}

func (a *FieldCond) stringToProto(field commonpb.AuditField) (*commonpb.QueryFilter, error) {
	op := a.Op

	// Audit filters are evaluated without a parameter-resolution context, so a
	// $param value cannot be honored — reject it rather than degrading to a
	// match against the empty string.
	mk := func(v *Value) (*commonpb.QueryFilter, error) {
		if v.Param != "" {
			return nil, fmt.Errorf("audit field %q does not support parameters", a.Field)
		}

		return auditQF(field, &commonpb.AuditCondition{Condition: &commonpb.AuditCondition_StringCond{
			StringCond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: v.resolve()}},
		}}), nil
	}

	switch {
	case op.Eq != nil:
		return mk(op.Eq)
	case op.Prefix != nil && field == commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY:
		if op.Prefix.Param != "" {
			return nil, fmt.Errorf("audit field %q does not support parameters", a.Field)
		}

		return auditQF(field, &commonpb.AuditCondition{Condition: &commonpb.AuditCondition_StringPrefix{
			StringPrefix: op.Prefix.resolve(),
		}}), nil
	case len(op.In) > 0:
		filters := make([]*commonpb.QueryFilter, len(op.In))
		for i, v := range op.In {
			f, err := mk(v)
			if err != nil {
				return nil, err
			}
			filters[i] = f
		}

		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: filters}}}, nil
	default:
		if field == commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY {
			return nil, fmt.Errorf("audit field %q supports ==, ^= and in only", a.Field)
		}

		return nil, fmt.Errorf("audit field %q supports == and in only", a.Field)
	}
}

// --- Date / timestamp conditions ---

// dateToProto is the non-audit resolution of the bare `date OP value` (logs) /
// `timestamp|insertedAt|revertedAt OP value` (transactions) range filter over a
// builtin date index (EN-1544). The operand is an RFC3339 timestamp (quoted, e.g.
// "2023-11-14T22:13:20Z") or raw unsigned microseconds — the same forms the audit
// timestamp field accepts, coerced through the one shared datetime coercion.
// `date` compiles to a log date condition (LogBuiltinIndex_DATE); the others to
// the matching transaction builtin condition (TransactionBuiltinIndex_*). Which
// target each is valid on is NOT decided here: the field just selects the proto
// arm, and the per-target validity gate (domain.ValidateFilterForTarget) rejects
// `date` on a non-logs target and `timestamp` on a non-transactions target
// downstream — the same gate the structured JSON DSL goes through. A bound may
// also be a $param, resolved when a prepared query executes.
//
// Every bare intrinsic field name except `ledger` (`date`, `timestamp`, `id`,
// `reference`, …) is matched by the generic FieldCond production against the
// plain `Ident` token (they are NOT lexer keywords), so they act as field names
// at condition position while remaining usable as ordinary identifiers everywhere
// else. Making them keywords would tokenize only the prefix of an identifier that
// continues with an Ident-continuation char (`-`, `:`, `.`, `/`) — e.g.
// `metadata[date-range]` — because the keyword `\b` boundary matches before those
// characters, breaking filters that parsed before.
func (d *FieldCond) dateToProto() (*commonpb.QueryFilter, error) {
	uc, err := uintConditionFromOp(d.Op, coerceDatetimeValue, true)
	if err != nil {
		return nil, fmt.Errorf("%s field: %w", d.Field, err)
	}

	switch d.Field {
	case "date":
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogBuiltinUint{
			LogBuiltinUint: &commonpb.LogBuiltinUintCondition{
				Field: commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE,
				Cond:  uc,
			},
		}}, nil
	case "timestamp":
		return txBuiltinQF(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP, uc), nil
	case "insertedAt":
		return txBuiltinQF(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT, uc), nil
	case "revertedAt":
		return txBuiltinQF(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT, uc), nil
	default:
		// Unreachable: intrinsicToProto only routes the date fields here.
		return nil, fmt.Errorf("invariant: unhandled date field %q", d.Field)
	}
}

func txBuiltinQF(field commonpb.TransactionBuiltinIndex, uc *commonpb.UintCondition) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{
		BuiltinUint: &commonpb.BuiltinUintCondition{Field: field, Cond: uc},
	}}
}

// --- Id conditions ---

// idToProto resolves `id OP value` by query target, and accepts `logId OP value`
// as a legacy log range alias. IDs are plain counters: the operand is a raw unsigned
// integer, never an RFC3339 timestamp. Like the date fields, a bound may be a
// $param, resolved when a prepared query executes.
func (d *FieldCond) idToProto(target commonpb.QueryTarget) (*commonpb.QueryFilter, error) {
	parse := func(v *Value) (uint64, error) {
		n, err := strconv.ParseUint(v.resolve(), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("requires an unsigned integer, got %q", v.resolve())
		}

		return n, nil
	}

	uc, err := uintConditionFromOp(d.Op, parse, true)
	if err != nil {
		return nil, fmt.Errorf("%s field: %w", d.Field, err)
	}

	switch d.Field {
	case "id":
		if target == commonpb.QueryTarget_QUERY_TARGET_LOGS {
			return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{
				LogId: &commonpb.LogIdCondition{Cond: uc},
			}}, nil
		}

		return txBuiltinQF(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID, uc), nil
	case "logId":
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{
			LogId: &commonpb.LogIdCondition{Cond: uc},
		}}, nil
	default:
		// Unreachable: intrinsicToProto only routes "id"/"logId" here.
		return nil, fmt.Errorf("invariant: unhandled id field %q", d.Field)
	}
}

// --- Reference / reverted conditions ---

// referenceToProto resolves the bare `reference == value` / `reference in (…)`
// transaction filter into a ReferenceCondition (an `in` list desugars to an `or`
// of equalities). The value may be a $param, honored at execution time like the
// ledger condition.
func (r *FieldCond) referenceToProto() (*commonpb.QueryFilter, error) {
	mk := func(v *Value) *commonpb.QueryFilter {
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reference{
			Reference: &commonpb.ReferenceCondition{Cond: stringCondition(v)},
		}}
	}

	switch {
	case r.Op.Eq != nil:
		return mk(r.Op.Eq), nil
	case len(r.Op.In) > 0:
		filters := make([]*commonpb.QueryFilter, len(r.Op.In))
		for i, v := range r.Op.In {
			filters[i] = mk(v)
		}

		return wrapOrFilter(filters), nil
	default:
		return nil, errors.New("reference field supports == and in only")
	}
}

// revertedToProto resolves the bare `reverted == true|false` transaction filter
// into a RevertedCondition. The operand must be a bare boolean literal; like the
// structured `{"$match":{"reverted":…}}`, a $param is rejected (the condition
// carries no parameter slot).
func (r *FieldCond) revertedToProto() (*commonpb.QueryFilter, error) {
	if r.Op.Eq == nil {
		return nil, errors.New("reverted field supports == only")
	}

	if r.Op.Eq.Param != "" {
		return nil, errors.New("reverted field does not support parameters")
	}

	if r.Op.Eq.Bool == "" {
		return nil, fmt.Errorf("reverted field requires true or false, got %q", r.Op.Eq.resolve())
	}

	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reverted{
		Reverted: &commonpb.RevertedCondition{Value: r.Op.Eq.Bool == "true"},
	}}, nil
}

// --- Asset conditions ---

// AssetCond is the `has asset <assetRef>` filter. <assetRef> is a bare base
// ("USD" → precision 0) or base/precision ("USD/4"). Resolved via the
// ACCT_BUILTIN_INDEX_ASSET readstore index.
type AssetCond struct {
	// The operand is either a bare base (an Ident, e.g. USD) or a base/precision
	// asset reference (the AssetRef token, e.g. USD/2). splitAsset validates the
	// combined string against the canonical asset rules.
	Asset string `parser:"'has' 'asset' @(AssetRef | Ident)"`
}

func (a *AssetCond) toProto() (*commonpb.QueryFilter, error) {
	base, precision, err := splitAsset(a.Asset)
	if err != nil {
		return nil, err
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_AccountHasAsset{
			AccountHasAsset: &commonpb.AccountHasAssetCondition{
				AssetBase: base,
				Precision: uint32(precision),
			},
		},
	}, nil
}

// splitAsset splits an asset string of the form "BASE" or "BASE/PRECISION"
// into its base and precision parts. It defers to the canonical asset rules
// in internal/domain — the single source of truth shared by the hot path
// (domain.ValidateAsset in processor_transaction) and the volume-key encoder
// (domain.ParseAssetPrecision in keys.go) — rather than re-deriving them here.
// Validate-then-parse mirrors that idiom: ValidateAsset rejects a malformed
// base, a non-numeric or out-of-range precision, and the non-canonical
// suffixes ("USD/0", "USD/02", "USD/2/3") that would alias a different volume
// cell, so ParseAssetPrecision can split a known-canonical string. A bare base
// (no "/") yields precision 0.
func splitAsset(asset string) (string, uint8, error) {
	if err := domain.ValidateAsset(asset); err != nil {
		return "", 0, fmt.Errorf("invalid asset %q: %w", asset, err)
	}

	base, precision := domain.ParseAssetPrecision(asset)

	return base, precision, nil
}

// --- Metadata conditions ---

type MetadataCond struct {
	Key     string      `parser:"'metadata' '[' @(Ident | Keyword | String | Number) ']'"`
	Exists  bool        `parser:"( @'exists'"`
	Compare *MetadataOp `parser:"| @@ )"`
}

func (m *MetadataCond) toProto() (*commonpb.QueryFilter, error) {
	key := unquote(m.Key)
	field := &commonpb.FieldRef{Metadata: key}

	if m.Exists {
		return &commonpb.QueryFilter{
			Filter: &commonpb.QueryFilter_Field{
				Field: &commonpb.FieldCondition{
					Field:     field,
					Condition: &commonpb.FieldCondition_ExistsCond{ExistsCond: &commonpb.ExistsCondition{}},
				},
			},
		}, nil
	}

	return m.Compare.toProto(field)
}

type MetadataOp struct {
	Contains *Value        `parser:"  'contains' @@"`
	Eq       *Value        `parser:"| '==' @@"`
	Prefix   *Value        `parser:"| '^=' @@"`
	Ne       *Value        `parser:"| '!=' @@"`
	Gte      *Value        `parser:"| '>=' @@"`
	Gt       *Value        `parser:"| '>' @@"`
	Lte      *Value        `parser:"| '<=' @@"`
	Lt       *Value        `parser:"| '<' @@"`
	Between  *BetweenRange `parser:"| 'between' @@"`
	In       []*Value      `parser:"| 'in' '(' @@ (',' @@)* ')'"`
}

// BetweenRange parses `LOW and HIGH` for the `between` operator. The inner
// 'and' is consumed here while parsing the metadata condition, so the outer
// AndExpr never sees it — participle's PEG ordering ensures the BetweenRange
// production wins over the AndExpr continuation at this point in the grammar.
type BetweenRange struct {
	Low  *Value `parser:"@@"`
	High *Value `parser:"'and' @@"`
}

func (op *MetadataOp) toProto(field *commonpb.FieldRef) (*commonpb.QueryFilter, error) {
	switch {
	case op.Eq != nil:
		return metadataEqualityToProto(field, op.Eq)
	case op.Prefix != nil:
		// ^= was added to MetadataOp so the audit idempotency_key field can use it
		// via FieldCond.auditToProto; it is not a valid operator for metadata fields.
		return nil, errors.New("prefix operator ^= is not supported for metadata conditions")
	case op.Ne != nil:
		inner, err := metadataEqualityToProto(field, op.Ne)
		if err != nil {
			return nil, err
		}

		return &commonpb.QueryFilter{
			Filter: &commonpb.QueryFilter_Not{
				Not: &commonpb.NotFilter{Filter: inner},
			},
		}, nil
	case op.Gt != nil:
		return metadataRangeToProto(field, op.Gt, ">")
	case op.Gte != nil:
		return metadataRangeToProto(field, op.Gte, ">=")
	case op.Lt != nil:
		return metadataRangeToProto(field, op.Lt, "<")
	case op.Lte != nil:
		return metadataRangeToProto(field, op.Lte, "<=")
	case op.Between != nil:
		return metadataBetweenToProto(field, op.Between)
	case len(op.In) > 0:
		return metadataInToProto(field, op.In)
	default:
		return nil, errors.New("missing operator")
	}
}

// --- Ledger conditions ---

// ledgerToProto is the non-audit resolution of the bare `ledger == value` filter
// into a LedgerCondition. Only equality is meaningful (the ledger name is an
// exact string match, and a param is honored at execution time), so any other
// operator is rejected — mirroring the pre-EN-1549 `ledger == VALUE`-only
// grammar. On the audit target the same `ledger ==` shape resolves to the audit
// ledger arm instead (see auditToProto).
func (l *FieldCond) ledgerToProto() (*commonpb.QueryFilter, error) {
	if l.Op.Eq == nil {
		return nil, errors.New("ledger field supports == only")
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Ledger{
			Ledger: &commonpb.LedgerCondition{Cond: stringCondition(l.Op.Eq)},
		},
	}, nil
}

// stringCondition builds the StringCondition of a string-valued intrinsic field:
// a $param reference or the resolved hardcoded value.
func stringCondition(v *Value) *commonpb.StringCondition {
	if v.Param != "" {
		return &commonpb.StringCondition{Value: &commonpb.StringCondition_Param{Param: v.Param}}
	}

	return &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: v.resolve()}}
}

// --- Address conditions ---

type AddressCond struct {
	Keyword string   `parser:"@('address' | 'source' | 'destination')"`
	Exact   *Value   `parser:"( '==' @@"`
	Prefix  *Value   `parser:"| '^=' @@"`
	In      []*Value `parser:"| 'in' '(' @@ (',' @@)* ')' )"`
}

func (a *AddressCond) toProto() (*commonpb.QueryFilter, error) {
	role := addressRole(a.Keyword)

	if len(a.In) > 0 {
		return addressInToProto(role, a.In)
	}

	am := &commonpb.AddressMatch{Role: role}

	if a.Exact != nil {
		if a.Exact.Param != "" {
			am.Match = &commonpb.AddressMatch_ParamExact{ParamExact: a.Exact.Param}
		} else {
			am.Match = &commonpb.AddressMatch_HardcodedExact{HardcodedExact: a.Exact.resolve()}
		}
	} else {
		if a.Prefix.Param != "" {
			am.Match = &commonpb.AddressMatch_ParamPrefix{ParamPrefix: a.Prefix.Param}
		} else {
			am.Match = &commonpb.AddressMatch_HardcodedPrefix{HardcodedPrefix: a.Prefix.resolve()}
		}
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Address{Address: am},
	}, nil
}

func addressRole(keyword string) commonpb.AddressRole {
	switch keyword {
	case "source":
		return commonpb.AddressRole_ADDRESS_ROLE_SOURCE
	case "destination":
		return commonpb.AddressRole_ADDRESS_ROLE_DESTINATION
	default:
		return commonpb.AddressRole_ADDRESS_ROLE_ANY
	}
}

// --- Value ---

type Value struct {
	Param string `parser:"  '$' @(Ident | Keyword)"`
	Str   string `parser:"| @String"`
	Num   string `parser:"| @Number"`
	Bool  string `parser:"| @('true' | 'false')"`
	// Kw accepts the "noun" keywords as bare right-hand-side values so that a
	// reserved word can still be used as an unquoted value (e.g.
	// `metadata[type] == ledger` / `== source`). Only field/prefix keywords are
	// listed — the structural operators (and/or/not/in/between) are deliberately
	// excluded so they keep terminating expressions rather than being swallowed
	// as values. true/false are handled by Bool above.
	Kw   string `parser:"| @('metadata' | 'address' | 'source' | 'destination' | 'ledger' | 'exists')"`
	Bare string `parser:"| @Ident"`
}

func (v *Value) resolve() string {
	if v.Str != "" {
		return unquote(v.Str)
	}

	if v.Num != "" {
		return v.Num
	}

	if v.Bool != "" {
		return v.Bool
	}

	if v.Kw != "" {
		return v.Kw
	}

	return v.Bare
}

// --- Proto conversion helpers ---

func metadataEqualityToProto(field *commonpb.FieldRef, val *Value) (*commonpb.QueryFilter, error) {
	fc := &commonpb.FieldCondition{Field: field}

	// Use the lexical kind, not the resolved text: quoted "true" or "42"
	// is a string, regardless of what the characters could also represent.
	switch {
	case val.Param != "":
		// Parameterized: default to string
		fc.Condition = &commonpb.FieldCondition_StringCond{
			StringCond: &commonpb.StringCondition{
				Value: &commonpb.StringCondition_Param{Param: val.Param},
			},
		}
	case val.Bool != "":
		fc.Condition = &commonpb.FieldCondition_BoolCond{
			BoolCond: &commonpb.BoolCondition{
				Value: &commonpb.BoolCondition_Hardcoded{Hardcoded: val.Bool == "true"},
			},
		}
	case val.Num != "":
		intVal, err := strconv.ParseInt(val.Num, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("metadata comparison requires a signed 64-bit integer, got %q: %w", val.Num, err)
		}

		fc.Condition = &commonpb.FieldCondition_IntCond{
			IntCond: &commonpb.IntCondition{
				Min: &intVal,
				Max: &intVal,
			},
		}
	default:
		fc.Condition = &commonpb.FieldCondition_StringCond{
			StringCond: &commonpb.StringCondition{
				Value: &commonpb.StringCondition_Hardcoded{Hardcoded: val.resolve()},
			},
		}
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Field{Field: fc},
	}, nil
}

func metadataRangeToProto(field *commonpb.FieldRef, val *Value, op string) (*commonpb.QueryFilter, error) {
	if val.Param != "" {
		ic := &commonpb.IntCondition{}

		switch op {
		case ">":
			ic.ParamMin = val.Param
			ic.MinExclusive = true
		case ">=":
			ic.ParamMin = val.Param
		case "<":
			ic.ParamMax = val.Param
			ic.MaxExclusive = true
		case "<=":
			ic.ParamMax = val.Param
		}

		return &commonpb.QueryFilter{
			Filter: &commonpb.QueryFilter_Field{
				Field: &commonpb.FieldCondition{
					Field:     field,
					Condition: &commonpb.FieldCondition_IntCond{IntCond: ic},
				},
			},
		}, nil
	}

	intVal, err := parseIntValue(val)
	if err != nil {
		return nil, err
	}

	ic := &commonpb.IntCondition{}

	switch op {
	case ">":
		ic.Min = &intVal
		ic.MinExclusive = true
	case ">=":
		ic.Min = &intVal
	case "<":
		ic.Max = &intVal
		ic.MaxExclusive = true
	case "<=":
		ic.Max = &intVal
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Field{
			Field: &commonpb.FieldCondition{
				Field:     field,
				Condition: &commonpb.FieldCondition_IntCond{IntCond: ic},
			},
		},
	}, nil
}

// metadataBetweenToProto desugars `metadata[key] between LOW and HIGH` into
// a single IntCondition with both bounds set, inclusive on both ends (SQL
// semantics: LOW <= value <= HIGH). Hardcoded bounds with LOW > HIGH return
// a parse error — a transposed pair is almost certainly a bug, not a request
// for the empty result.
func metadataBetweenToProto(field *commonpb.FieldRef, r *BetweenRange) (*commonpb.QueryFilter, error) {
	low := r.Low
	high := r.High

	if low.Param != "" || high.Param != "" {
		ic := &commonpb.IntCondition{}

		if low.Param != "" {
			ic.ParamMin = low.Param
		} else {
			v, err := parseIntValue(low)
			if err != nil {
				return nil, err
			}
			ic.Min = &v
		}

		if high.Param != "" {
			ic.ParamMax = high.Param
		} else {
			v, err := parseIntValue(high)
			if err != nil {
				return nil, err
			}
			ic.Max = &v
		}

		return wrapIntCondition(field, ic), nil
	}

	lowVal, err := parseIntValue(low)
	if err != nil {
		return nil, err
	}

	highVal, err := parseIntValue(high)
	if err != nil {
		return nil, err
	}

	if lowVal > highVal {
		return nil, fmt.Errorf("between bounds out of order: %d > %d", lowVal, highVal)
	}

	return wrapIntCondition(field, &commonpb.IntCondition{
		Min: &lowVal,
		Max: &highVal,
	}), nil
}

// parseIntValue parses a Value as a 64-bit signed integer, returning the same
// error message that metadataRangeToProto uses so the two operators report
// type-mismatches consistently.
func parseIntValue(v *Value) (int64, error) {
	if v.Num == "" {
		return 0, fmt.Errorf("range operators only support integer values, got %q", v.resolve())
	}

	n, err := strconv.ParseInt(v.Num, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("range operators only support integer values, got %q", v.Num)
	}

	return n, nil
}

// wrapIntCondition packages an IntCondition as a leaf FieldCondition.
func wrapIntCondition(field *commonpb.FieldRef, ic *commonpb.IntCondition) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Field{
			Field: &commonpb.FieldCondition{
				Field:     field,
				Condition: &commonpb.FieldCondition_IntCond{IntCond: ic},
			},
		},
	}
}

// metadataInToProto desugars `metadata[key] in (v1, v2, ...)` into
// an OrFilter of equality conditions, one per value.
func metadataInToProto(field *commonpb.FieldRef, values []*Value) (*commonpb.QueryFilter, error) {
	filters := make([]*commonpb.QueryFilter, len(values))
	for i, v := range values {
		f, err := metadataEqualityToProto(field, v)
		if err != nil {
			return nil, err
		}

		filters[i] = f
	}

	return wrapOrFilter(filters), nil
}

// addressInToProto desugars `address in (v1, v2, ...)` into
// an OrFilter of exact address matches, one per value.
func addressInToProto(role commonpb.AddressRole, values []*Value) (*commonpb.QueryFilter, error) {
	filters := make([]*commonpb.QueryFilter, len(values))
	for i, v := range values {
		am := &commonpb.AddressMatch{Role: role}
		if v.Param != "" {
			am.Match = &commonpb.AddressMatch_ParamExact{ParamExact: v.Param}
		} else {
			am.Match = &commonpb.AddressMatch_HardcodedExact{HardcodedExact: v.resolve()}
		}

		filters[i] = &commonpb.QueryFilter{
			Filter: &commonpb.QueryFilter_Address{Address: am},
		}
	}

	return wrapOrFilter(filters), nil
}

// wrapOrFilter returns the single filter if len==1, otherwise wraps in OrFilter.
func wrapOrFilter(filters []*commonpb.QueryFilter) *commonpb.QueryFilter {
	if len(filters) == 1 {
		return filters[0]
	}

	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Or{
			Or: &commonpb.OrFilter{Filters: filters},
		},
	}
}

func unquote(s string) string {
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}

	return s
}

// nameToProto keeps name operands literal and typed in both public codecs.
func (a *FieldCond) nameToProto() (*commonpb.QueryFilter, error) {
	value := a.Op.Eq
	if a.Op.Contains != nil {
		value = a.Op.Contains
	}
	if value == nil || value.Param != "" || value.Num != "" || value.Bool != "" {
		return nil, errors.New("name requires == or contains with a literal string")
	}
	condition := &commonpb.LedgerNameCondition{}
	if a.Op.Contains != nil {
		condition.Match = &commonpb.LedgerNameCondition_Contains{Contains: value.resolve()}
	} else {
		condition.Match = &commonpb.LedgerNameCondition_Exact{Exact: value.resolve()}
	}

	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LedgerName{LedgerName: condition}}, nil
}
