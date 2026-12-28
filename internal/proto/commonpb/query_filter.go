package commonpb

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
)

// QueryFilter has a hand-written JSON codec (this file) that mirrors the shared
// Formance query DSL (go-libs/pkg/query, as used by ledger v2) instead of
// leaking the protobuf-internal oneof/wrapper names through protojson. The
// canonical public shape is:
//
//	combinators:
//	  {"$and": [QueryFilter, ...]}
//	  {"$or":  [QueryFilter, ...]}
//	  {"$not": QueryFilter}
//	leaf conditions (single-key operator -> {field: value}):
//	  {"$match":  {"<field>": <value>}}   exact / prefix / bool match
//	  {"$contains": {"name": "<substring>"}} ledger-name literal substring
//	  {"$gt"/"$gte"/"$lt"/"$lte": {"<field>": <value>}}   range bounds
//	  {"$exists": {"metadata": "<key>"}}  metadata key presence
//	  {"$exists": {"asset": "<assetRef>"}} account has-asset presence
//	  {"$in":     {"<field>": [<value>, ...]}}  (reserved; not yet emitted)
//
// Fields:
//   - ledger names: `name` (literal equality or $contains)
//   - metadata: `metadata[<key>]`
//   - address:  `address` (trailing ":" = prefix, else exact); `source` /
//     `destination` for role-scoped address matches
//   - `reference`, `reverted` (bool), `ledger`
//   - `id` selects the transaction or log ID by query target; transaction uint
//     fields: `timestamp`, `insertedAt`, `revertedAt`; log field: `date`.
//     `logId` remains a legacy log-range alias. Ranges use $gt/$gte/$lt/$lte,
//     and $match is equality.
//   - `asset` (has-asset, via $exists)
//   - on QUERY_TARGET_AUDIT only (DecodeQueryFilterJSON): the bare audit fields
//     of LookupAuditField — the same names as the textual grammar — via $match
//     and, for the uint/datetime ones, the range operators
//
// A value is either a JSON literal or a parameter reference `{"$param": "name"}`
// (prepared-query parameters resolved at execution time).
//
// A closed inclusive/exclusive range is expressed the v2 way — as an $and of
// the two bounds, e.g. `{"$and": [{"$gte": {"timestamp": 1}}, {"$lte":
// {"timestamp": 9}}]}` — and the decoder folds a same-field $gt/$gte + $lt/$lte
// pair back into a single range proto condition.

const (
	opAnd      = "$and"
	opOr       = "$or"
	opNot      = "$not"
	opMatch    = "$match"
	opContains = "$contains"
	opGt       = "$gt"
	opGte      = "$gte"
	opLt       = "$lt"
	opLte      = "$lte"
	opExists   = "$exists"
	opIn       = "$in"
	opParam    = "$param"
)

// built-in transaction uint field names <-> proto enum. Only the fields the
// compiler resolves as an unsigned range are exposed (see BuiltinUintCondition
// in common.proto); the address/reference index kinds are matched via their own
// conditions.
var (
	txBuiltinFieldToJSON = map[TransactionBuiltinIndex]string{
		TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID:          "id",
		TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP:   "timestamp",
		TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT: "insertedAt",
		TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT: "revertedAt",
	}
	txBuiltinFieldFromJSON = invertEnumMap(txBuiltinFieldToJSON)
)

func invertEnumMap[E comparable](m map[E]string) map[string]E {
	out := make(map[string]E, len(m))
	for k, v := range m {
		out[v] = k
	}

	return out
}

// metadataKey builds the `metadata[<key>]` field name.
func metadataKey(key string) string { return "metadata[" + key + "]" }

// parseMetadataKey returns the inner key of a `metadata[<key>]` field name.
func parseMetadataKey(field string) (string, bool) {
	if len(field) > len("metadata[]") && field[:len("metadata[")] == "metadata[" && field[len(field)-1] == ']' {
		return field[len("metadata[") : len(field)-1], true
	}

	return "", false
}

// jsonValue encodes a condition value: either a literal or a {"$param":"name"}
// reference. On decode, exactly one of the two is populated.
type jsonValue struct {
	literal json.RawMessage
	param   string
}

func literalValue(v any) (jsonValue, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return jsonValue{}, err
	}

	return jsonValue{literal: b}, nil
}

func paramValue(name string) jsonValue { return jsonValue{param: name} }

func (v jsonValue) MarshalJSON() ([]byte, error) {
	if v.param != "" {
		return json.Marshal(map[string]string{opParam: v.param})
	}
	if len(v.literal) == 0 {
		return nil, errors.New("value: empty")
	}

	return v.literal, nil
}

func (v *jsonValue) UnmarshalJSON(data []byte) error {
	// A JSON null in value position is meaningless (it would silently decode to
	// the Go zero value — false / "" / 0 — via json.Unmarshal no-op, matching a
	// condition the caller never intended). Reject it loudly.
	if string(data) == "null" {
		return errors.New("value must not be null")
	}

	// A {"$param": "name"} object is a parameter reference; anything else is a
	// literal. We only treat an object with exactly the $param key as a param —
	// a plain object literal (unused today) would pass through as a literal.
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(data, &probe); err == nil {
		if raw, ok := probe[opParam]; ok {
			if len(probe) != 1 {
				return errors.New("$param: must be the only key")
			}
			var name string
			if err := json.Unmarshal(raw, &name); err != nil {
				return fmt.Errorf("$param: %w", err)
			}
			if name == "" {
				return errors.New("$param: name is required")
			}
			v.param = name

			return nil
		}
	}

	v.literal = append([]byte(nil), data...)

	return nil
}

func (v jsonValue) isParam() bool { return v.param != "" }

func (v jsonValue) asString() (string, error) {
	var s string
	if err := json.Unmarshal(v.literal, &s); err != nil {
		return "", fmt.Errorf("expected string value: %w", err)
	}

	return s, nil
}

func (v jsonValue) asBool() (bool, error) {
	var b bool
	if err := json.Unmarshal(v.literal, &b); err != nil {
		return false, fmt.Errorf("expected bool value: %w", err)
	}

	return b, nil
}

func (v jsonValue) asInt64() (int64, error) {
	var n int64
	if err := json.Unmarshal(v.literal, &n); err != nil {
		return 0, fmt.Errorf("expected integer value: %w", err)
	}

	return n, nil
}

// asUint64 accepts a JSON number or a decimal string (used for uint64 bounds to
// stay lossless above 2^53).
func (v jsonValue) asUint64() (uint64, error) {
	var s string
	if err := json.Unmarshal(v.literal, &s); err == nil {
		n, perr := strconv.ParseUint(s, 10, 64)
		if perr != nil {
			return 0, fmt.Errorf("expected uint value: %w", perr)
		}

		return n, nil
	}

	var n uint64
	if err := json.Unmarshal(v.literal, &n); err != nil {
		return 0, fmt.Errorf("expected uint value: %w", err)
	}

	return n, nil
}

// MarshalJSON implements json.Marshaler for QueryFilter.
func (x *QueryFilter) MarshalJSON() ([]byte, error) {
	if x == nil {
		return []byte("null"), nil
	}

	node, err := marshalNode(x)
	if err != nil {
		return nil, err
	}

	return json.Marshal(node)
}

// marshalNode converts a QueryFilter to its DSL representation (a
// map[string]any with a single top-level operator key).
func marshalNode(x *QueryFilter) (map[string]any, error) {
	switch f := x.GetFilter().(type) {
	case *QueryFilter_And:
		items, err := marshalNodes(f.And.GetFilters())
		if err != nil {
			return nil, err
		}

		return map[string]any{opAnd: items}, nil
	case *QueryFilter_Or:
		items, err := marshalNodes(f.Or.GetFilters())
		if err != nil {
			return nil, err
		}

		return map[string]any{opOr: items}, nil
	case *QueryFilter_Not:
		inner, err := marshalNode(f.Not.GetFilter())
		if err != nil {
			return nil, err
		}

		return map[string]any{opNot: inner}, nil
	case nil:
		return nil, errors.New("query filter: no condition set")
	default:
		return marshalLeaf(x)
	}
}

func marshalNodes(filters []*QueryFilter) ([]map[string]any, error) {
	out := make([]map[string]any, 0, len(filters))
	for i, f := range filters {
		node, err := marshalNode(f)
		if err != nil {
			return nil, fmt.Errorf("filter[%d]: %w", i, err)
		}
		out = append(out, node)
	}

	return out, nil
}

// kv builds a single-key operator map {op: {field: value}}.
func kv(op, field string, value jsonValue) map[string]any {
	return map[string]any{op: map[string]any{field: value}}
}

// marshalLeaf converts a leaf QueryFilter to its DSL representation. A leaf may
// expand to an $and (closed range).
func marshalLeaf(x *QueryFilter) (map[string]any, error) {
	switch f := x.GetFilter().(type) {
	case *QueryFilter_LedgerName:
		switch match := f.LedgerName.GetMatch().(type) {
		case *LedgerNameCondition_Exact:
			value, err := literalValue(match.Exact)
			if err != nil {
				return nil, err
			}

			return kv(opMatch, "name", value), nil
		case *LedgerNameCondition_Contains:
			value, err := literalValue(match.Contains)
			if err != nil {
				return nil, err
			}

			return kv(opContains, "name", value), nil
		default:
			return nil, errors.New("name condition has no match")
		}
	case *QueryFilter_Field:
		return marshalFieldCondition(f.Field)
	case *QueryFilter_Address:
		return marshalAddressMatch(f.Address)
	case *QueryFilter_Reference:
		return marshalStringCond(opMatch, "reference", f.Reference.GetCond())
	case *QueryFilter_Ledger:
		return marshalStringCond(opMatch, "ledger", f.Ledger.GetCond())
	case *QueryFilter_Reverted:
		v, err := literalValue(f.Reverted.GetValue())
		if err != nil {
			return nil, err
		}

		return kv(opMatch, "reverted", v), nil
	case *QueryFilter_AccountBalance:
		return marshalBalance(f.AccountBalance)
	case *QueryFilter_AccountHasAsset:
		v, err := literalValue(assetRefString(f.AccountHasAsset))
		if err != nil {
			return nil, err
		}

		return kv(opExists, "asset", v), nil
	case *QueryFilter_LogId:
		return marshalUintRange("id", f.LogId.GetCond())
	case *QueryFilter_BuiltinUint:
		field, ok := txBuiltinFieldToJSON[f.BuiltinUint.GetField()]
		if !ok {
			return nil, fmt.Errorf("builtinUint: unsupported field %v", f.BuiltinUint.GetField())
		}

		return marshalUintRange(field, f.BuiltinUint.GetCond())
	case *QueryFilter_LogBuiltinUint:
		switch f.LogBuiltinUint.GetField() {
		case LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE:
			return marshalUintRange("date", f.LogBuiltinUint.GetCond())
		default:
			return nil, fmt.Errorf("logBuiltinUint: unsupported field %v", f.LogBuiltinUint.GetField())
		}
	case *QueryFilter_Audit:
		// An audit condition only decodes back with the audit target
		// (DecodeQueryFilterJSON with QUERY_TARGET_AUDIT): its bare field names
		// (ledger, timestamp, …) collide with the transaction/log conditions the
		// target-independent decoder claims for those names. This encoder has no
		// target and no caller needs an audit encoding (prepared queries — the
		// only JSON-encoded filters — are never audit-targeted, see
		// http.preparedQueryTargets). Fail loud (invariant #7) rather than emit a
		// JSON node that would silently decode back to the wrong condition type
		// through UnmarshalJSON.
		return nil, errors.New("query filter: audit conditions have no target-independent JSON encoding")
	default:
		return nil, fmt.Errorf("query filter: unhandled leaf %T", f)
	}
}

func assetRefString(c *AccountHasAssetCondition) string {
	if c.GetPrecision() == 0 {
		return c.GetAssetBase()
	}

	return fmt.Sprintf("%s/%d", c.GetAssetBase(), c.GetPrecision())
}

func parseAssetRef(ref string) (string, uint32, error) {
	for i := len(ref) - 1; i >= 0; i-- {
		if ref[i] == '/' {
			p, err := strconv.ParseUint(ref[i+1:], 10, 32)
			if err != nil {
				return "", 0, fmt.Errorf("asset precision: %w", err)
			}

			return ref[:i], uint32(p), nil
		}
	}

	return ref, 0, nil
}

// --- string / bool leaf --------------------------------------------------

func marshalStringCond(op, field string, cond *StringCondition) (map[string]any, error) {
	v, err := stringCondValue(cond)
	if err != nil {
		return nil, err
	}

	return kv(op, field, v), nil
}

func stringCondValue(cond *StringCondition) (jsonValue, error) {
	switch c := cond.GetValue().(type) {
	case *StringCondition_Hardcoded:
		return literalValue(c.Hardcoded)
	case *StringCondition_Param:
		return paramValue(c.Param), nil
	default:
		return jsonValue{}, errors.New("string condition: no value set")
	}
}

func stringCondFromValue(v jsonValue) (*StringCondition, error) {
	if v.isParam() {
		return &StringCondition{Value: &StringCondition_Param{Param: v.param}}, nil
	}
	s, err := v.asString()
	if err != nil {
		return nil, err
	}

	return &StringCondition{Value: &StringCondition_Hardcoded{Hardcoded: s}}, nil
}

// --- FieldCondition (metadata) -------------------------------------------

func marshalFieldCondition(fc *FieldCondition) (map[string]any, error) {
	key := metadataKey(fc.GetField().GetMetadata())

	switch c := fc.GetCondition().(type) {
	case *FieldCondition_StringCond:
		return marshalStringCond(opMatch, key, c.StringCond)
	case *FieldCondition_BoolCond:
		return marshalBoolCond(key, c.BoolCond)
	case *FieldCondition_ExistsCond:
		// metadata existence uses {"$exists": {"metadata": "<key>"}} (v2 shape),
		// not the metadata[<key>] field form. The v2 DSL has no way to express
		// `include_null`, so a condition that sets it cannot be represented
		// losslessly — fail loudly rather than silently drop the flag. (No
		// current builder sets it; this guards a future one.)
		if c.ExistsCond.GetIncludeNull() {
			return nil, errors.New("exists: include_null is not representable in the query DSL")
		}
		v, err := literalValue(fc.GetField().GetMetadata())
		if err != nil {
			return nil, err
		}

		return kv(opExists, "metadata", v), nil
	case *FieldCondition_IntCond:
		return marshalIntRange(key, c.IntCond)
	case *FieldCondition_UintCond:
		return marshalUintRange(key, c.UintCond)
	default:
		return nil, errors.New("field: no condition set")
	}
}

func marshalBoolCond(field string, cond *BoolCondition) (map[string]any, error) {
	switch c := cond.GetValue().(type) {
	case *BoolCondition_Hardcoded:
		v, err := literalValue(c.Hardcoded)
		if err != nil {
			return nil, err
		}

		return kv(opMatch, field, v), nil
	case *BoolCondition_Param:
		return kv(opMatch, field, paramValue(c.Param)), nil
	default:
		return nil, errors.New("bool condition: no value set")
	}
}

// --- ranges (int / uint) -------------------------------------------------

// rangeBound is a single {op: {field: value}} for a range endpoint.
func lowerOp(exclusive bool) string {
	if exclusive {
		return opGt
	}

	return opGte
}

func upperOp(exclusive bool) string {
	if exclusive {
		return opLt
	}

	return opLte
}

// wrapRange combines zero, one, or two bound clauses. Two bounds become an
// $and; a single bound is emitted directly. An empty range is an error.
func wrapRange(field string, clauses []map[string]any) (map[string]any, error) {
	switch len(clauses) {
	case 0:
		return nil, fmt.Errorf("%s: range has no bound", field)
	case 1:
		return clauses[0], nil
	default:
		items := make([]any, len(clauses))
		for i, c := range clauses {
			items[i] = c
		}

		return map[string]any{opAnd: items}, nil
	}
}

func marshalIntRange(field string, cond *IntCondition) (map[string]any, error) {
	var clauses []map[string]any

	if cond.GetParamMin() != "" {
		clauses = append(clauses, kv(lowerOp(cond.GetMinExclusive()), field, paramValue(cond.GetParamMin())))
	} else if cond.Min != nil {
		v, err := literalValue(cond.GetMin())
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, kv(lowerOp(cond.GetMinExclusive()), field, v))
	}

	if cond.GetParamMax() != "" {
		clauses = append(clauses, kv(upperOp(cond.GetMaxExclusive()), field, paramValue(cond.GetParamMax())))
	} else if cond.Max != nil {
		v, err := literalValue(cond.GetMax())
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, kv(upperOp(cond.GetMaxExclusive()), field, v))
	}

	return wrapRange(field, clauses)
}

func marshalUintRange(field string, cond *UintCondition) (map[string]any, error) {
	var clauses []map[string]any

	if cond.GetParamMin() != "" {
		clauses = append(clauses, kv(lowerOp(cond.GetMinExclusive()), field, paramValue(cond.GetParamMin())))
	} else if cond.Min != nil {
		// uint64 emitted as a decimal string to preserve the unsigned type tag
		// for metadata ranges and stay lossless above 2^53.
		v, err := literalValue(strconv.FormatUint(cond.GetMin(), 10))
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, kv(lowerOp(cond.GetMinExclusive()), field, v))
	}

	if cond.GetParamMax() != "" {
		clauses = append(clauses, kv(upperOp(cond.GetMaxExclusive()), field, paramValue(cond.GetParamMax())))
	} else if cond.Max != nil {
		v, err := literalValue(strconv.FormatUint(cond.GetMax(), 10))
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, kv(upperOp(cond.GetMaxExclusive()), field, v))
	}

	return wrapRange(field, clauses)
}

// --- AddressMatch --------------------------------------------------------

func marshalAddressMatch(am *AddressMatch) (map[string]any, error) {
	field := "address"
	switch am.GetRole() {
	case AddressRole_ADDRESS_ROLE_SOURCE:
		field = "source"
	case AddressRole_ADDRESS_ROLE_DESTINATION:
		field = "destination"
	case AddressRole_ADDRESS_ROLE_ANY:
		field = "address"
	}

	switch m := am.GetMatch().(type) {
	case *AddressMatch_HardcodedPrefix:
		// A prefix whose value ends in ":" round-trips via $match (the trailing
		// colon is the DSL prefix marker). A prefix WITHOUT a trailing colon (a
		// byte-level prefix) would be indistinguishable from an exact match under
		// $match, and the DSL no longer exposes an operator that can carry it
		// (the $like operator was dropped). Textual HTTP filters and protobuf
		// callers can produce it, so prepared-query admission refuses it before
		// it can enter logs consumed by JSON sinks. Fail loudly rather than emit
		// an exact-looking $match that would change the query (invariant #7).
		if m.HardcodedPrefix == "" || m.HardcodedPrefix[len(m.HardcodedPrefix)-1] != ':' {
			return nil, fmt.Errorf("address: byte-level prefix %q is not representable in the query DSL (a prefix must end in ':')", m.HardcodedPrefix)
		}
		v, err := literalValue(m.HardcodedPrefix)
		if err != nil {
			return nil, err
		}

		return kv(opMatch, field, v), nil
	case *AddressMatch_HardcodedExact:
		v, err := literalValue(m.HardcodedExact)
		if err != nil {
			return nil, err
		}

		return kv(opMatch, field, v), nil
	case *AddressMatch_ParamPrefix:
		// A parameterised prefix cannot carry the trailing ":" marker on the param
		// value, and the DSL no longer exposes an operator that can carry it (the
		// $like operator was dropped). A $match with a param decodes to
		// ParamExact, never ParamPrefix. Textual HTTP filters and protobuf
		// callers can produce ParamPrefix; prepared-query admission refuses it.
		// Fail loudly rather than drop the prefix intent (invariant #7).
		return nil, fmt.Errorf("address: parameterised prefix (param %q) is not representable in the query DSL", m.ParamPrefix)
	case *AddressMatch_ParamExact:
		return kv(opMatch, field, paramValue(m.ParamExact)), nil
	default:
		return nil, errors.New("address: no match set")
	}
}

// ============================================================================
// UnmarshalJSON
// ============================================================================

// UnmarshalJSON implements json.Unmarshaler for QueryFilter. Without a query
// target, `id` uses transaction semantics; audit-only field names are rejected.
// Callers that know the target use DecodeQueryFilterJSON instead.
func (x *QueryFilter) UnmarshalJSON(data []byte) error {
	filter, err := filterDecoder{}.decode(data)
	if err != nil {
		return err
	}

	x.Filter = filter.GetFilter()

	return nil
}

// DecodeQueryFilterJSON decodes the structured JSON DSL, resolving bare field
// names against target exactly like the textual filterexpr grammar does
// (EN-1549): on QUERY_TARGET_AUDIT the bare audit fields (see LookupAuditField)
// resolve to the AuditCondition arm — so `{"$match":{"ledger":"main"}}` is the
// audit ledger condition there. On LOGS, `id` resolves to a log ID; on other
// non-audit targets it resolves to a transaction ID. It does not run the per-target
// validity gate (domain.ValidateFilterForTarget); callers do.
func DecodeQueryFilterJSON(data []byte, target QueryTarget) (*QueryFilter, error) {
	return filterDecoder{audit: target == QueryTarget_QUERY_TARGET_AUDIT, target: target}.decode(data)
}

// filterDecoder carries the target-dependent field resolution through the
// recursive descent. The zero value uses transaction ID and non-audit semantics.
type filterDecoder struct {
	// audit resolves the bare audit field names to the AuditCondition arm.
	audit  bool
	target QueryTarget
}

// decode parses the JSON document once. Recursive RawMessage decoding would
// copy and rescan every descendant at each ancestor, multiplying a large
// literal's memory and work by the nesting depth. UseNumber preserves exact
// integer tokens while the tree is traversed; only leaf values are re-encoded.
func (d filterDecoder) decode(data []byte) (*QueryFilter, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var node any
	if err := decoder.Decode(&node); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}

		return nil, errors.New("query filter: unexpected trailing JSON value")
	}

	return d.decodeNode(node)
}

// decodeNode converts one already-parsed DSL node to its protobuf condition.
func (d filterDecoder) decodeNode(node any) (*QueryFilter, error) {
	m, ok := node.(map[string]any)
	if !ok && node != nil {
		return nil, errors.New("query filter: expected an object")
	}
	op, raw, err := singleOperator(m)
	if err != nil {
		return nil, err
	}

	return d.decodeExpression(op, raw)
}

// singleOperator returns the single top-level operator key and its raw value.
func singleOperator(m map[string]any) (string, any, error) {
	switch len(m) {
	case 0:
		return "", nil, errors.New("query filter: empty object (expected a single operator key)")
	case 1:
		for k, v := range m {
			return k, v, nil
		}
	}

	return "", nil, errors.New("query filter: expected exactly one operator key")
}

// decodeExpression decodes one DSL node into a QueryFilter.
func (d filterDecoder) decodeExpression(op string, raw any) (*QueryFilter, error) {
	switch op {
	case opAnd, opOr:
		return d.decodeCombinator(op, raw)
	case opNot:
		inner, err := d.decodeNode(raw)
		if err != nil {
			return nil, fmt.Errorf("$not: %w", err)
		}

		return &QueryFilter{Filter: &QueryFilter_Not{Not: &NotFilter{Filter: inner}}}, nil
	case opMatch, opContains, opGt, opGte, opLt, opLte, opExists, opIn:
		return d.decodeLeaf(op, raw)
	default:
		return nil, fmt.Errorf("query filter: unknown operator %q", op)
	}
}

func (d filterDecoder) decodeCombinator(op string, raw any) (*QueryFilter, error) {
	items, ok := raw.([]any)
	if !ok && raw != nil {
		return nil, fmt.Errorf("%s: expected an array", op)
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("%s: must contain at least one filter", op)
	}

	// An $and of exactly two same-field, complementary range bounds folds into a
	// single range proto condition (the inverse of marshalXxxRange). This keeps
	// a closed range `{"$and":[{"$gte":{"timestamp":1}},{"$lte":{"timestamp":9}}]}`
	// round-tripping to one BuiltinUintCondition.
	if op == opAnd {
		if folded, ok, err := d.foldRangeAnd(items); err != nil {
			return nil, err
		} else if ok {
			return folded, nil
		}
	}

	filters := make([]*QueryFilter, 0, len(items))
	for i, it := range items {
		sub, err := d.decodeNode(it)
		if err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", op, i, err)
		}
		filters = append(filters, sub)
	}

	if op == opAnd {
		if folded, ok := FoldBalanceRangeAnd(filters); ok {
			return folded, nil
		}

		return &QueryFilter{Filter: &QueryFilter_And{And: &AndFilter{Filters: filters}}}, nil
	}

	return &QueryFilter{Filter: &QueryFilter_Or{Or: &OrFilter{Filters: filters}}}, nil
}

// foldRangeAnd detects an $and array of exactly two range-bound leaves on the
// same field with complementary directions (one lower, one upper) and folds them
// into a single range condition. ok=false leaves the $and intact.
func (d filterDecoder) foldRangeAnd(items []any) (*QueryFilter, bool, error) {
	if len(items) != 2 {
		return nil, false, nil
	}

	bounds := make([]bound, 0, 2)
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			return nil, false, nil
		}
		op, body, err := singleOperator(m)
		if err != nil {
			return nil, false, nil
		}
		if op != opGt && op != opGte && op != opLt && op != opLte {
			return nil, false, nil
		}
		field, value, err := leafKV(op, body)
		if err != nil {
			return nil, false, err
		}
		if strings.HasPrefix(field, "balance[") {
			return nil, false, nil
		}
		bounds = append(bounds, bound{op: op, field: field, value: value})
	}

	// same field, one lower + one upper
	if bounds[0].field != bounds[1].field {
		return nil, false, nil
	}
	if bounds[0].isLower() == bounds[1].isLower() {
		return nil, false, nil
	}

	sortBounds(bounds)
	qf, err := d.buildRange(bounds[0].field, bounds)
	if err != nil {
		return nil, false, err
	}

	return qf, true, nil
}

// leafKV decodes the {field: value} body of a leaf operator into its single
// field name and value.
func leafKV(op string, raw any) (string, jsonValue, error) {
	body, ok := raw.(map[string]any)
	if !ok && raw != nil {
		return "", jsonValue{}, fmt.Errorf("%s: expected an object", op)
	}
	if len(body) != 1 {
		return "", jsonValue{}, fmt.Errorf("%s: expected exactly one field", op)
	}

	var (
		field  string
		rawVal any
	)
	for field, rawVal = range body {
	}

	encoded, err := json.Marshal(rawVal)
	if err != nil {
		return "", jsonValue{}, fmt.Errorf("%s.%s: %w", op, field, err)
	}
	var v jsonValue
	if err := v.UnmarshalJSON(encoded); err != nil {
		return "", jsonValue{}, fmt.Errorf("%s.%s: %w", op, field, err)
	}

	return field, v, nil
}

func (d filterDecoder) decodeLeaf(op string, raw any) (*QueryFilter, error) {
	field, value, err := leafKV(op, raw)
	if err != nil {
		return nil, err
	}

	if strings.HasPrefix(field, "balance[") && strings.HasSuffix(field, "]") {
		return decodeBalance(op, field, value)
	}

	switch op {
	case opContains:
		if field != "name" {
			return nil, errors.New("$contains is supported only for ledger names")
		}

		return decodeLedgerName(value, true)
	case opExists:
		return decodeExists(field, value)
	case opMatch:
		return d.decodeMatch(field, value)
	case opGt, opGte, opLt, opLte:
		return d.decodeSingleBound(op, field, value)
	case opIn:
		return nil, errors.New("$in: not supported for this filter surface")
	default:
		return nil, fmt.Errorf("unhandled operator %q", op)
	}
}

func decodeExists(field string, value jsonValue) (*QueryFilter, error) {
	if value.isParam() {
		return nil, errors.New("$exists: value must be a literal key, not a param")
	}
	switch field {
	case "metadata":
		key, err := value.asString()
		if err != nil {
			return nil, err
		}
		if key == "" {
			return nil, errors.New("$exists metadata: key is required")
		}

		return &QueryFilter{Filter: &QueryFilter_Field{Field: &FieldCondition{
			Field:     &FieldRef{Metadata: key},
			Condition: &FieldCondition_ExistsCond{ExistsCond: &ExistsCondition{}},
		}}}, nil
	case "asset":
		ref, err := value.asString()
		if err != nil {
			return nil, err
		}
		if ref == "" {
			return nil, errors.New("$exists asset: assetRef is required")
		}
		base, precision, perr := parseAssetRef(ref)
		if perr != nil {
			return nil, perr
		}

		return &QueryFilter{Filter: &QueryFilter_AccountHasAsset{AccountHasAsset: &AccountHasAssetCondition{
			AssetBase: base, Precision: precision,
		}}}, nil
	default:
		return nil, fmt.Errorf("$exists: unsupported field %q (use metadata or asset)", field)
	}
}

func (d filterDecoder) decodeMatch(field string, value jsonValue) (*QueryFilter, error) {
	if d.audit {
		if spec, ok := LookupAuditField(field); ok {
			return decodeAuditMatch(field, spec, value)
		}
	}

	switch field {
	case "name":
		return decodeLedgerName(value, false)
	case "address", "source", "destination":
		return decodeAddressMatch(field, value)
	case "reference":
		sc, err := stringCondFromValue(value)
		if err != nil {
			return nil, err
		}

		return &QueryFilter{Filter: &QueryFilter_Reference{Reference: &ReferenceCondition{Cond: sc}}}, nil
	case "ledger":
		sc, err := stringCondFromValue(value)
		if err != nil {
			return nil, err
		}

		return &QueryFilter{Filter: &QueryFilter_Ledger{Ledger: &LedgerCondition{Cond: sc}}}, nil
	case "reverted":
		if value.isParam() {
			return nil, errors.New("reverted: param not supported")
		}
		b, err := value.asBool()
		if err != nil {
			return nil, err
		}

		return &QueryFilter{Filter: &QueryFilter_Reverted{Reverted: &RevertedCondition{Value: b}}}, nil
	case "id", "timestamp", "insertedAt", "revertedAt", "logId", "date":
		// $match on a builtin uint range field is an equality: a closed inclusive
		// range with both bounds on the same value — the proto the textual
		// `field == value` builds. The value may be a parameter, like a range bound.
		return d.buildRange(field, []bound{
			{op: opGte, field: field, value: value},
			{op: opLte, field: field, value: value},
		})
	default:
		if key, ok := parseMetadataKey(field); ok {
			return decodeMetadataMatch(key, value)
		}

		return nil, fmt.Errorf("$match: unsupported field %q", field)
	}
}

func decodeAddressMatch(field string, value jsonValue) (*QueryFilter, error) {
	am := &AddressMatch{}
	switch field {
	case "source":
		am.Role = AddressRole_ADDRESS_ROLE_SOURCE
	case "destination":
		am.Role = AddressRole_ADDRESS_ROLE_DESTINATION
	}

	if value.isParam() {
		// $match with a param is an exact param match: the DSL has no parameterised
		// prefix form (a param value cannot carry the trailing-":" prefix marker).
		am.Match = &AddressMatch_ParamExact{ParamExact: value.param}

		return &QueryFilter{Filter: &QueryFilter_Address{Address: am}}, nil
	}

	s, err := value.asString()
	if err != nil {
		return nil, err
	}
	if s != "" && s[len(s)-1] == ':' {
		am.Match = &AddressMatch_HardcodedPrefix{HardcodedPrefix: s}
	} else {
		am.Match = &AddressMatch_HardcodedExact{HardcodedExact: s}
	}

	return &QueryFilter{Filter: &QueryFilter_Address{Address: am}}, nil
}

func decodeMetadataMatch(key string, value jsonValue) (*QueryFilter, error) {
	fc := &FieldCondition{Field: &FieldRef{Metadata: key}}

	if value.isParam() {
		fc.Condition = &FieldCondition_StringCond{StringCond: &StringCondition{Value: &StringCondition_Param{Param: value.param}}}

		return &QueryFilter{Filter: &QueryFilter_Field{Field: fc}}, nil
	}

	// Distinguish bool from string by the literal shape.
	var b bool
	if err := json.Unmarshal(value.literal, &b); err == nil {
		fc.Condition = &FieldCondition_BoolCond{BoolCond: &BoolCondition{Value: &BoolCondition_Hardcoded{Hardcoded: b}}}

		return &QueryFilter{Filter: &QueryFilter_Field{Field: fc}}, nil
	}

	s, err := value.asString()
	if err != nil {
		return nil, fmt.Errorf("metadata[%s]: %w", key, err)
	}
	fc.Condition = &FieldCondition_StringCond{StringCond: &StringCondition{Value: &StringCondition_Hardcoded{Hardcoded: s}}}

	return &QueryFilter{Filter: &QueryFilter_Field{Field: fc}}, nil
}

// decodeSingleBound decodes a lone $gt/$gte/$lt/$lte into a range proto
// condition with only one bound set.
func (d filterDecoder) decodeSingleBound(op, field string, value jsonValue) (*QueryFilter, error) {
	b := bound{op: op, field: field, value: value}

	return d.buildRange(field, []bound{b})
}

// bound is a decoded range endpoint.
type bound struct {
	op    string
	field string
	value jsonValue
}

func (b bound) isLower() bool     { return b.op == opGt || b.op == opGte }
func (b bound) isExclusive() bool { return b.op == opGt || b.op == opLt }

// dateSemanticFields are the builtin uint fields whose bounds represent a moment
// in time, stored as unsigned Unix microseconds. Their DSL bounds additionally
// accept an RFC3339 timestamp (coerced through CoerceDatetimeMicros), on top of
// the raw-microsecond form. Plain-count uint fields (id, logId) and metadata uint
// ranges are NOT in this set: they only ever parse as raw uints.
var dateSemanticFields = map[string]struct{}{
	"timestamp":  {},
	"insertedAt": {},
	"revertedAt": {},
	"date":       {},
}

// buildRange assembles one or two same-field bounds into the matching range
// proto condition, dispatching on the field name.
func (d filterDecoder) buildRange(field string, bounds []bound) (*QueryFilter, error) {
	if d.audit {
		if spec, ok := LookupAuditField(field); ok {
			return decodeAuditRange(field, spec, bounds)
		}
	}

	// Date-semantic bounds coerce RFC3339 strings to micros; every other uint
	// field parses raw uints only.
	coerce := boundUintCoercer(field)

	switch field {
	case "id":
		uc, err := uintConditionFromBounds(bounds, coerce)
		if err != nil {
			return nil, err
		}
		if d.target == QueryTarget_QUERY_TARGET_LOGS {
			return &QueryFilter{Filter: &QueryFilter_LogId{LogId: &LogIdCondition{Cond: uc}}}, nil
		}

		return &QueryFilter{Filter: &QueryFilter_BuiltinUint{BuiltinUint: &BuiltinUintCondition{
			Field: TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID, Cond: uc,
		}}}, nil
	case "timestamp", "insertedAt", "revertedAt":
		uc, err := uintConditionFromBounds(bounds, coerce)
		if err != nil {
			return nil, err
		}

		return &QueryFilter{Filter: &QueryFilter_BuiltinUint{BuiltinUint: &BuiltinUintCondition{
			Field: txBuiltinFieldFromJSON[field], Cond: uc,
		}}}, nil
	case "logId":
		uc, err := uintConditionFromBounds(bounds, coerce)
		if err != nil {
			return nil, err
		}

		return &QueryFilter{Filter: &QueryFilter_LogId{LogId: &LogIdCondition{Cond: uc}}}, nil
	case "date":
		uc, err := uintConditionFromBounds(bounds, coerce)
		if err != nil {
			return nil, err
		}

		return &QueryFilter{Filter: &QueryFilter_LogBuiltinUint{LogBuiltinUint: &LogBuiltinUintCondition{
			Field: LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE, Cond: uc,
		}}}, nil
	default:
		if key, ok := parseMetadataKey(field); ok {
			// Metadata numeric ranges may be signed (IntCondition) or unsigned
			// (UintCondition). We keep them distinguishable — and thus lossless —
			// the same way the encoder does: unsigned bounds are decimal strings,
			// signed bounds are JSON numbers. A param-only range carries no
			// literal to inspect and defaults to the signed form.
			if boundsAreUnsigned(bounds) {
				uc, err := uintConditionFromBounds(bounds, coerce)
				if err != nil {
					return nil, err
				}

				return &QueryFilter{Filter: &QueryFilter_Field{Field: &FieldCondition{
					Field:     &FieldRef{Metadata: key},
					Condition: &FieldCondition_UintCond{UintCond: uc},
				}}}, nil
			}

			ic, err := intConditionFromBounds(bounds)
			if err != nil {
				return nil, err
			}

			return &QueryFilter{Filter: &QueryFilter_Field{Field: &FieldCondition{
				Field:     &FieldRef{Metadata: key},
				Condition: &FieldCondition_IntCond{IntCond: ic},
			}}}, nil
		}

		return nil, fmt.Errorf("range: unsupported field %q", field)
	}
}

// boundsAreUnsigned reports whether the literal bound values are JSON strings
// (the unsigned encoding). Returns false when all bounds are params (no literal
// to inspect) so the signed form is chosen by default.
func boundsAreUnsigned(bounds []bound) bool {
	sawLiteral := false
	for _, b := range bounds {
		if b.value.isParam() {
			continue
		}
		sawLiteral = true
		var s string
		if err := json.Unmarshal(b.value.literal, &s); err != nil {
			return false
		}
	}

	return sawLiteral
}

func intConditionFromBounds(bounds []bound) (*IntCondition, error) {
	ic := &IntCondition{}
	for _, b := range bounds {
		if b.isLower() {
			ic.MinExclusive = b.isExclusive()
			if b.value.isParam() {
				ic.ParamMin = b.value.param
			} else {
				n, err := b.value.asInt64()
				if err != nil {
					return nil, err
				}
				v := n
				ic.Min = &v
			}
		} else {
			ic.MaxExclusive = b.isExclusive()
			if b.value.isParam() {
				ic.ParamMax = b.value.param
			} else {
				n, err := b.value.asInt64()
				if err != nil {
					return nil, err
				}
				v := n
				ic.Max = &v
			}
		}
	}

	return ic, nil
}

// boundUintCoercer returns the uint64 parser for a range field's literal bounds.
// Date-semantic fields (timestamp/insertedAt/revertedAt/date) additionally accept
// an RFC3339 timestamp via the shared CoerceDatetimeMicros (EN-1544); every other
// uint field parses the raw-uint form only (jsonValue.asUint64), so an RFC3339
// string on, say, `id` still fails as before.
func boundUintCoercer(field string) func(jsonValue) (uint64, error) {
	if _, ok := dateSemanticFields[field]; ok {
		return datetimeBound
	}

	return rawUintBound
}

// datetimeBound parses a date-semantic bound: an RFC3339 string or raw
// unsigned microseconds (JSON number or decimal string).
func datetimeBound(v jsonValue) (uint64, error) {
	s, err := v.asString()
	if err != nil {
		// A JSON number literal (e.g. {"$gte":{"date":1700000000000000}})
		// is not a string; fall back to the raw-uint decoding so both the
		// numeric and decimal-string micro forms keep working.
		return v.asUint64()
	}

	return CoerceDatetimeMicros(s)
}

// rawUintBound parses a plain uint bound (JSON number or decimal string).
func rawUintBound(v jsonValue) (uint64, error) { return v.asUint64() }

func uintConditionFromBounds(bounds []bound, coerce func(jsonValue) (uint64, error)) (*UintCondition, error) {
	uc := &UintCondition{}
	for _, b := range bounds {
		if b.isLower() {
			uc.MinExclusive = b.isExclusive()
			if b.value.isParam() {
				uc.ParamMin = b.value.param
			} else {
				n, err := coerce(b.value)
				if err != nil {
					return nil, err
				}
				v := n
				uc.Min = &v
			}
		} else {
			uc.MaxExclusive = b.isExclusive()
			if b.value.isParam() {
				uc.ParamMax = b.value.param
			} else {
				n, err := coerce(b.value)
				if err != nil {
					return nil, err
				}
				v := n
				uc.Max = &v
			}
		}
	}

	return uc, nil
}

// sortBoundsForStableProto keeps a deterministic ordering (lower then upper).
func sortBounds(bounds []bound) {
	sort.SliceStable(bounds, func(i, j int) bool {
		return bounds[i].isLower() && !bounds[j].isLower()
	})
}

// --- audit fields (QUERY_TARGET_AUDIT only) ------------------------------

// decodeAuditMatch decodes `{"$match":{"<auditField>": value}}`: an exact match
// on a string audit field, an equality on a uint/datetime one. Audit reads are
// evaluated without a parameter-resolution context, so a $param value is
// rejected — the same rule the textual grammar applies.
func decodeAuditMatch(name string, spec AuditFieldSpec, value jsonValue) (*QueryFilter, error) {
	if value.isParam() {
		return nil, fmt.Errorf("audit field %q does not support parameters", name)
	}

	if spec.Kind == AuditFieldKindString {
		s, err := value.asString()
		if err != nil {
			return nil, fmt.Errorf("audit field %q: %w", name, err)
		}

		return auditFilter(spec.Field, &AuditCondition{Condition: &AuditCondition_StringCond{
			StringCond: &StringCondition{Value: &StringCondition_Hardcoded{Hardcoded: s}},
		}}), nil
	}

	return decodeAuditRange(name, spec, []bound{
		{op: opGte, field: name, value: value},
		{op: opLte, field: name, value: value},
	})
}

// decodeAuditRange decodes one or two bounds on a uint/datetime audit field into
// a single AuditCondition range. String audit fields have no range form.
func decodeAuditRange(name string, spec AuditFieldSpec, bounds []bound) (*QueryFilter, error) {
	if spec.Kind == AuditFieldKindString {
		return nil, fmt.Errorf("audit field %q supports $match only", name)
	}

	for _, b := range bounds {
		if b.value.isParam() {
			return nil, fmt.Errorf("audit field %q does not support parameters", name)
		}
	}

	coerce := rawUintBound
	if spec.Kind == AuditFieldKindDatetime {
		coerce = datetimeBound
	}

	uc, err := uintConditionFromBounds(bounds, coerce)
	if err != nil {
		return nil, fmt.Errorf("audit field %q: %w", name, err)
	}

	return auditFilter(spec.Field, &AuditCondition{Condition: &AuditCondition_UintCond{UintCond: uc}}), nil
}

func auditFilter(field AuditField, cond *AuditCondition) *QueryFilter {
	cond.Field = field

	return &QueryFilter{Filter: &QueryFilter_Audit{Audit: cond}}
}

func decodeLedgerName(value jsonValue, contains bool) (*QueryFilter, error) {
	if value.isParam() {
		return nil, errors.New("name requires a literal string")
	}
	literal, err := value.asString()
	if err != nil {
		return nil, fmt.Errorf("name: %w", err)
	}
	condition := &LedgerNameCondition{}
	if contains {
		condition.Match = &LedgerNameCondition_Contains{Contains: literal}
	} else {
		condition.Match = &LedgerNameCondition_Exact{Exact: literal}
	}

	return &QueryFilter{Filter: &QueryFilter_LedgerName{LedgerName: condition}}, nil
}
