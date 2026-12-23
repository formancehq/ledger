package commonpb

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func u64(v uint64) *uint64 {
	c := v

	return &c
}

func i64(v int64) *int64 {
	c := v

	return &c
}

// TestQueryFilterRoundTrip marshals each proto variant to the v2-aligned DSL and
// unmarshals it back, asserting the proto is preserved. It covers every arm of
// the QueryFilter oneof plus nested conditions, params, and closed ranges, so a
// new proto arm without a codec update surfaces as a failing round-trip.
func TestQueryFilterRoundTrip(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		filter *QueryFilter
		// wantJSON, when set, asserts the exact marshalled shape.
		wantJSON string
	}{
		{
			name:     "metadata string ==",
			filter:   fieldFilter("tier", &FieldCondition_StringCond{StringCond: hardcoded("gold")}),
			wantJSON: `{"$match":{"metadata[tier]":"gold"}}`,
		},
		{
			name:     "metadata string param",
			filter:   fieldFilter("tier", &FieldCondition_StringCond{StringCond: param("p")}),
			wantJSON: `{"$match":{"metadata[tier]":{"$param":"p"}}}`,
		},
		{
			name:     "metadata bool",
			filter:   fieldFilter("vip", &FieldCondition_BoolCond{BoolCond: &BoolCondition{Value: &BoolCondition_Hardcoded{Hardcoded: true}}}),
			wantJSON: `{"$match":{"metadata[vip]":true}}`,
		},
		{
			name:     "metadata exists",
			filter:   fieldFilter("opt", &FieldCondition_ExistsCond{ExistsCond: &ExistsCondition{}}),
			wantJSON: `{"$exists":{"metadata":"opt"}}`,
		},
		{
			name:     "metadata int single lower bound (gte)",
			filter:   fieldFilter("score", &FieldCondition_IntCond{IntCond: &IntCondition{Min: i64(10)}}),
			wantJSON: `{"$gte":{"metadata[score]":10}}`,
		},
		{
			name:   "metadata int closed range exclusive",
			filter: fieldFilter("score", &FieldCondition_IntCond{IntCond: &IntCondition{Min: i64(-5), Max: i64(10), MinExclusive: true, MaxExclusive: true}}),
		},
		{
			name:   "metadata int range with params",
			filter: fieldFilter("score", &FieldCondition_IntCond{IntCond: &IntCondition{ParamMin: "lo", ParamMax: "hi"}}),
		},
		{
			name:     "metadata uint single bound (stays uint, lossless)",
			filter:   fieldFilter("count", &FieldCondition_UintCond{UintCond: &UintCondition{Min: u64(9007199254740993)}}),
			wantJSON: `{"$gte":{"metadata[count]":"9007199254740993"}}`,
		},
		{
			name:   "metadata uint closed range",
			filter: fieldFilter("count", &FieldCondition_UintCond{UintCond: &UintCondition{Min: u64(1), Max: u64(9)}}),
		},
		{
			name:     "address hardcoded prefix",
			filter:   addressFilter(&AddressMatch_HardcodedPrefix{HardcodedPrefix: "users:"}, AddressRole_ADDRESS_ROLE_ANY),
			wantJSON: `{"$match":{"address":"users:"}}`,
		},
		{
			name:     "address hardcoded exact",
			filter:   addressFilter(&AddressMatch_HardcodedExact{HardcodedExact: "acc:1"}, AddressRole_ADDRESS_ROLE_ANY),
			wantJSON: `{"$match":{"address":"acc:1"}}`,
		},
		{
			name:     "source hardcoded prefix",
			filter:   addressFilter(&AddressMatch_HardcodedPrefix{HardcodedPrefix: "banks:"}, AddressRole_ADDRESS_ROLE_SOURCE),
			wantJSON: `{"$match":{"source":"banks:"}}`,
		},
		{
			name:     "destination param exact",
			filter:   addressFilter(&AddressMatch_ParamExact{ParamExact: "dst"}, AddressRole_ADDRESS_ROLE_DESTINATION),
			wantJSON: `{"$match":{"destination":{"$param":"dst"}}}`,
		},
		{
			name:     "reference",
			filter:   &QueryFilter{Filter: &QueryFilter_Reference{Reference: &ReferenceCondition{Cond: hardcoded("ref-1")}}},
			wantJSON: `{"$match":{"reference":"ref-1"}}`,
		},
		{
			name:     "ledger",
			filter:   &QueryFilter{Filter: &QueryFilter_Ledger{Ledger: &LedgerCondition{Cond: hardcoded("main")}}},
			wantJSON: `{"$match":{"ledger":"main"}}`,
		},
		{
			name:     "reverted true",
			filter:   &QueryFilter{Filter: &QueryFilter_Reverted{Reverted: &RevertedCondition{Value: true}}},
			wantJSON: `{"$match":{"reverted":true}}`,
		},
		{
			name:     "reverted false",
			filter:   &QueryFilter{Filter: &QueryFilter_Reverted{Reverted: &RevertedCondition{Value: false}}},
			wantJSON: `{"$match":{"reverted":false}}`,
		},
		{
			name:     "accountHasAsset with precision",
			filter:   &QueryFilter{Filter: &QueryFilter_AccountHasAsset{AccountHasAsset: &AccountHasAssetCondition{AssetBase: "USD", Precision: 2}}},
			wantJSON: `{"$exists":{"asset":"USD/2"}}`,
		},
		{
			name:     "accountHasAsset no precision",
			filter:   &QueryFilter{Filter: &QueryFilter_AccountHasAsset{AccountHasAsset: &AccountHasAssetCondition{AssetBase: "USD"}}},
			wantJSON: `{"$exists":{"asset":"USD"}}`,
		},
		{
			name:     "logId single upper bound (lt)",
			filter:   &QueryFilter{Filter: &QueryFilter_LogId{LogId: &LogIdCondition{Cond: &UintCondition{Max: u64(100), MaxExclusive: true}}}},
			wantJSON: `{"$lt":{"id":"100"}}`,
		},
		{
			name:   "builtinUint timestamp closed range",
			filter: &QueryFilter{Filter: &QueryFilter_BuiltinUint{BuiltinUint: &BuiltinUintCondition{Field: TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP, Cond: &UintCondition{Min: u64(1700000000), Max: u64(1800000000)}}}},
		},
		{
			name:     "builtinUint id single (gte, large uint stays lossless)",
			filter:   &QueryFilter{Filter: &QueryFilter_BuiltinUint{BuiltinUint: &BuiltinUintCondition{Field: TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID, Cond: &UintCondition{Min: u64(9007199254740993)}}}},
			wantJSON: `{"$gte":{"id":"9007199254740993"}}`,
		},
		{
			name:     "builtinUint revertedAt param bound",
			filter:   &QueryFilter{Filter: &QueryFilter_BuiltinUint{BuiltinUint: &BuiltinUintCondition{Field: TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT, Cond: &UintCondition{ParamMax: "before"}}}},
			wantJSON: `{"$lte":{"revertedAt":{"$param":"before"}}}`,
		},
		{
			name:   "logBuiltinUint date closed range",
			filter: &QueryFilter{Filter: &QueryFilter_LogBuiltinUint{LogBuiltinUint: &LogBuiltinUintCondition{Field: LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE, Cond: &UintCondition{Min: u64(1), Max: u64(999)}}}},
		},
		{
			name: "nested and/or/not",
			filter: &QueryFilter{Filter: &QueryFilter_And{And: &AndFilter{Filters: []*QueryFilter{
				{Filter: &QueryFilter_Or{Or: &OrFilter{Filters: []*QueryFilter{
					{Filter: &QueryFilter_Reverted{Reverted: &RevertedCondition{Value: false}}},
					addressFilter(&AddressMatch_HardcodedPrefix{HardcodedPrefix: "world:"}, AddressRole_ADDRESS_ROLE_ANY),
				}}}},
				{Filter: &QueryFilter_Not{Not: &NotFilter{Filter: &QueryFilter{
					Filter: &QueryFilter_AccountHasAsset{AccountHasAsset: &AccountHasAssetCondition{AssetBase: "EUR"}},
				}}}},
			}}}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			data, err := json.Marshal(tc.filter)
			require.NoError(t, err)

			if tc.wantJSON != "" {
				require.JSONEq(t, tc.wantJSON, string(data))
			}

			// No protobuf-internal name may leak.
			for _, leak := range []string{
				`"filters"`, `"stringCond"`, `"intCond"`, `"uintCond"`, `"boolCond"`,
				`"existsCond"`, `"hardcoded"`, `"hardcodedPrefix"`, `"hardcodedExact"`,
				`"paramPrefix"`, `"paramExact"`, "TX_BUILTIN_INDEX", "LOG_BUILTIN_INDEX",
				"ADDRESS_ROLE", `"assetBase"`,
			} {
				require.NotContains(t, string(data), leak, "protobuf-internal name leaked: %s", leak)
			}

			target := QueryTarget_QUERY_TARGET_TRANSACTIONS
			if tc.filter.GetLogId() != nil {
				target = QueryTarget_QUERY_TARGET_LOGS
			}
			got, err := DecodeQueryFilterJSON(data, target)
			require.NoError(t, err)
			require.True(t, proto.Equal(tc.filter, got), "round-trip mismatch\n json: %s\n want: %v\n got:  %v", data, tc.filter, got)
		})
	}
}

// TestQueryFilterUnmarshalErrors covers the loud-failure paths.
func TestQueryFilterUnmarshalErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{"empty object", `{}`, "empty object"},
		{"two operators", `{"$and":[],"$or":[]}`, "exactly one operator"},
		{"unknown operator", `{"$bogus":{}}`, "unknown operator"},
		// $like was dropped from the DSL (EN-1465); it is now just an unknown
		// operator, rejected like any other unrecognised $op.
		{"like rejected as unknown operator", `{"$like":{"address":"users"}}`, "unknown operator"},
		{"like param rejected as unknown operator", `{"$like":{"address":{"$param":"acc"}}}`, "unknown operator"},
		{"empty and", `{"$and":[]}`, "must contain at least one filter"},
		{"empty or", `{"$or":[]}`, "must contain at least one filter"},
		{"and not array", `{"$and":{}}`, "expected an array"},
		{"match empty body", `{"$match":{}}`, "expected exactly one field"},
		{"match two fields", `{"$match":{"a":1,"b":2}}`, "expected exactly one field"},
		{"match unsupported field", `{"$match":{"bogus":"x"}}`, "unsupported field"},
		{"exists unsupported field", `{"$exists":{"bogus":"x"}}`, "unsupported field"},
		{"exists metadata empty key", `{"$exists":{"metadata":""}}`, "key is required"},
		{"exists asset empty", `{"$exists":{"asset":""}}`, "assetRef is required"},
		{"exists with param", `{"$exists":{"metadata":{"$param":"p"}}}`, "must be a literal"},
		{"param empty name", `{"$match":{"reference":{"$param":""}}}`, "name is required"},
		{"param not sole key", `{"$match":{"reference":{"$param":"p","x":1}}}`, "must be the only key"},
		{"range unsupported field", `{"$gt":{"bogus":1}}`, "unsupported field"},
		{"range on reference rejected", `{"$gt":{"reference":"x"}}`, "unsupported field"},
		{"range on address rejected", `{"$gt":{"sourceAddress":"1"}}`, "unsupported field"},
		{"in unsupported", `{"$in":{"address":["a"]}}`, "not supported"},
		// null in value position must be rejected (no silent zero-value coercion).
		{"null reverted rejected", `{"$match":{"reverted":null}}`, "must not be null"},
		{"null metadata rejected", `{"$match":{"metadata[k]":null}}`, "must not be null"},
		{"null reference rejected", `{"$match":{"reference":null}}`, "must not be null"},
		{"null address rejected", `{"$match":{"address":null}}`, "must not be null"},
		{"null ledger rejected", `{"$match":{"ledger":null}}`, "must not be null"},
		{"null range bound rejected", `{"$gt":{"timestamp":null}}`, "must not be null"},
		// $match on a numeric built-in is an equality; its value must parse.
		{"match on id non-uint", `{"$match":{"id":"x"}}`, "expected uint value"},
		{"match on id negative", `{"$match":{"id":-1}}`, "expected uint value"},
		{"match on logId bool", `{"$match":{"logId":true}}`, "expected uint value"},
		{"match on timestamp garbage", `{"$match":{"timestamp":"not-a-date"}}`, "RFC3339"},
		// Audit field names only resolve with the audit target.
		{"match on audit field without target", `{"$match":{"outcome":"failure"}}`, "unsupported field"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := json.Unmarshal([]byte(tc.raw), &QueryFilter{})
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestQueryFilterMarshalExistsIncludeNull asserts marshalling fails loudly when
// an ExistsCondition sets include_null, which the v2 DSL cannot express (rather
// than silently dropping the flag).
func TestQueryFilterMarshalExistsIncludeNull(t *testing.T) {
	t.Parallel()

	f := fieldFilter("k", &FieldCondition_ExistsCond{ExistsCond: &ExistsCondition{IncludeNull: true}})
	_, err := json.Marshal(f)
	require.Error(t, err)
	require.Contains(t, err.Error(), "include_null")
}

// TestQueryFilterMarshalUnrepresentablePrefix asserts marshalling fails loudly on
// the two address-prefix arms that the DSL can no longer express since $like was
// dropped (EN-1465): a parameterised prefix and a byte-level hardcoded prefix that
// does not end in ":". These arms are not producible through the JSON/REST surface
// (the $match decoder builds ParamExact for a param and HardcodedExact for a
// non-trailing-":" literal), so this guards a proto object built by another layer
// (gRPC/CLI/pkg.actions) — it must fail rather than silently emit an exact-looking
// $match that would widen the query.
func TestQueryFilterMarshalUnrepresentablePrefix(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		filter  *QueryFilter
		wantErr string
	}{
		{
			name:    "param prefix",
			filter:  addressFilter(&AddressMatch_ParamPrefix{ParamPrefix: "acc"}, AddressRole_ADDRESS_ROLE_ANY),
			wantErr: "parameterised prefix",
		},
		{
			name:    "byte-level hardcoded prefix (no trailing colon)",
			filter:  addressFilter(&AddressMatch_HardcodedPrefix{HardcodedPrefix: "users"}, AddressRole_ADDRESS_ROLE_ANY),
			wantErr: "byte-level prefix",
		},
		{
			name:    "empty hardcoded prefix",
			filter:  addressFilter(&AddressMatch_HardcodedPrefix{HardcodedPrefix: ""}, AddressRole_ADDRESS_ROLE_ANY),
			wantErr: "byte-level prefix",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := json.Marshal(tc.filter)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestQueryFilterAuditNotJSONExposed asserts the target-independent codec
// refuses the audit oneof arm. Audit field names only resolve with the audit
// target (DecodeQueryFilterJSON); through UnmarshalJSON they would collide with
// the ledger/timestamp conditions. Marshaling one must fail loud rather than
// emit a node that would decode back to the wrong condition type.
func TestQueryFilterAuditNotJSONExposed(t *testing.T) {
	t.Parallel()

	auditFilter := &QueryFilter{Filter: &QueryFilter_Audit{Audit: &AuditCondition{
		Field: AuditField_AUDIT_FIELD_OUTCOME,
		Condition: &AuditCondition_StringCond{
			StringCond: &StringCondition{Value: &StringCondition_Hardcoded{Hardcoded: "failure"}},
		},
	}}}

	_, err := json.Marshal(auditFilter)
	require.Error(t, err)
	require.Contains(t, err.Error(), "audit conditions have no target-independent JSON encoding")

	// An audit-only field name is likewise refused by the target-independent
	// decoder (unknown field), via the existing $match/$gt "unsupported field"
	// paths — no silent accept. Only DecodeQueryFilterJSON with the audit
	// target resolves them (TestDecodeQueryFilterJSONAuditTarget).
	require.Error(t, json.Unmarshal([]byte(`{"$match":{"outcome":"failure"}}`), &QueryFilter{}))
	require.Error(t, json.Unmarshal([]byte(`{"$match":{"orderType":"create_transaction"}}`), &QueryFilter{}))
}

// TestQueryFilterMatchOnBuiltinUintIsEquality asserts that $match on a builtin
// uint range field decodes to the closed inclusive range [v, v] — the proto the
// textual `field == v` builds — for literal and parameter values.
func TestQueryFilterMatchOnBuiltinUintIsEquality(t *testing.T) {
	t.Parallel()

	got := &QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$match":{"id":3}}`), got))
	builtinUint := got.GetBuiltinUint()
	require.NotNil(t, builtinUint)
	require.Equal(t, TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID, builtinUint.GetField())
	require.Equal(t, uint64(3), builtinUint.GetCond().GetMin())
	require.Equal(t, uint64(3), builtinUint.GetCond().GetMax())
	require.False(t, builtinUint.GetCond().GetMinExclusive())
	require.False(t, builtinUint.GetCond().GetMaxExclusive())

	got = &QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$match":{"logId":{"$param":"l"}}}`), got))
	require.Equal(t, "l", got.GetLogId().GetCond().GetParamMin())
	require.Equal(t, "l", got.GetLogId().GetCond().GetParamMax())

	got = &QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$match":{"date":"2023-11-14T22:13:20Z"}}`), got))
	lb := got.GetLogBuiltinUint()
	require.NotNil(t, lb)
	require.Equal(t, uint64(1700000000000000), lb.GetCond().GetMin())
	require.Equal(t, uint64(1700000000000000), lb.GetCond().GetMax())
}

// TestDecodeQueryFilterJSONAuditTarget asserts the target-aware decoder
// resolves the bare audit fields to the audit arm on QUERY_TARGET_AUDIT — and
// that the colliding names (ledger, timestamp) keep their transaction/log
// meaning on every other target.
func TestDecodeQueryFilterJSONAuditTarget(t *testing.T) {
	t.Parallel()

	f, err := DecodeQueryFilterJSON([]byte(`{"$match":{"ledger":"main"}}`), QueryTarget_QUERY_TARGET_AUDIT)
	require.NoError(t, err)
	require.Equal(t, AuditField_AUDIT_FIELD_LEDGER, f.GetAudit().GetField())
	require.Equal(t, "main", f.GetAudit().GetStringCond().GetHardcoded())

	f, err = DecodeQueryFilterJSON([]byte(`{"$match":{"ledger":"main"}}`), QueryTarget_QUERY_TARGET_LOGS)
	require.NoError(t, err)
	require.NotNil(t, f.GetLedger())

	f, err = DecodeQueryFilterJSON([]byte(`{"$and":[{"$gt":{"timestamp":"2023-11-14T22:13:20Z"}},{"$lte":{"timestamp":1700000000000001}}]}`), QueryTarget_QUERY_TARGET_AUDIT)
	require.NoError(t, err)
	uc := f.GetAudit().GetUintCond()
	require.NotNil(t, uc, "a closed audit range folds into one audit condition")
	require.Equal(t, AuditField_AUDIT_FIELD_TIMESTAMP, f.GetAudit().GetField())
	require.Equal(t, uint64(1700000000000000), uc.GetMin())
	require.True(t, uc.GetMinExclusive())
	require.Equal(t, uint64(1700000000000001), uc.GetMax())

	f, err = DecodeQueryFilterJSON([]byte(`{"$not":{"$match":{"seq":"42"}}}`), QueryTarget_QUERY_TARGET_AUDIT)
	require.NoError(t, err, "the audit target threads through combinators")
	require.Equal(t, AuditField_AUDIT_FIELD_SEQUENCE, f.GetNot().GetFilter().GetAudit().GetField())

	f, err = DecodeQueryFilterJSON([]byte(`{"$gte":{"timestamp":1}}`), QueryTarget_QUERY_TARGET_TRANSACTIONS)
	require.NoError(t, err)
	require.NotNil(t, f.GetBuiltinUint())

	// A key mixing both quote characters has no textual spelling but is a
	// plain JSON string.
	f, err = DecodeQueryFilterJSON([]byte(`{"$match":{"idempotency_key":"a\"b'c"}}`), QueryTarget_QUERY_TARGET_AUDIT)
	require.NoError(t, err)
	require.Equal(t, `a"b'c`, f.GetAudit().GetStringCond().GetHardcoded())

	for _, tc := range []struct {
		raw     string
		wantErr string
	}{
		{`{"$match":{"outcome":{"$param":"o"}}}`, "does not support parameters"},
		{`{"$lt":{"proposal_id":{"$param":"p"}}}`, "does not support parameters"},
		{`{"$gt":{"order_type":"x"}}`, "supports $match only"},
		{`{"$match":{"outcome":1}}`, "expected string value"},
		{`{"$match":{"log_seq":"x"}}`, "expected uint value"},
	} {
		_, err := DecodeQueryFilterJSON([]byte(tc.raw), QueryTarget_QUERY_TARGET_AUDIT)
		require.Error(t, err, tc.raw)
		require.Contains(t, err.Error(), tc.wantErr, tc.raw)
	}
}

// TestQueryFilterClosedRangeFolding asserts that an $and of two same-field bounds
// folds into a single range condition (and non-range $and stays an AND).
func TestQueryFilterClosedRangeFolding(t *testing.T) {
	t.Parallel()

	// Closed timestamp range -> single BuiltinUintCondition.
	got := &QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$and":[{"$gte":{"timestamp":"1"}},{"$lte":{"timestamp":"9"}}]}`), got))
	builtinUint := got.GetBuiltinUint()
	require.NotNil(t, builtinUint, "closed range must fold into a single BuiltinUintCondition")
	require.Equal(t, TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP, builtinUint.GetField())
	require.Equal(t, uint64(1), builtinUint.GetCond().GetMin())
	require.Equal(t, uint64(9), builtinUint.GetCond().GetMax())

	// Different fields -> stays an AND (no fold).
	got2 := &QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$and":[{"$gte":{"timestamp":"1"}},{"$lte":{"id":"9"}}]}`), got2))
	require.NotNil(t, got2.GetAnd(), "different-field bounds must stay an AND")
	require.Len(t, got2.GetAnd().GetFilters(), 2)
}

// --- test helpers ---

func fieldFilter(key string, cond isFieldCondition_Condition) *QueryFilter {
	return &QueryFilter{Filter: &QueryFilter_Field{Field: &FieldCondition{
		Field:     &FieldRef{Metadata: key},
		Condition: cond,
	}}}
}

func addressFilter(match isAddressMatch_Match, role AddressRole) *QueryFilter {
	return &QueryFilter{Filter: &QueryFilter_Address{Address: &AddressMatch{Match: match, Role: role}}}
}

func hardcoded(v string) *StringCondition {
	return &StringCondition{Value: &StringCondition_Hardcoded{Hardcoded: v}}
}

func param(name string) *StringCondition {
	return &StringCondition{Value: &StringCondition_Param{Param: name}}
}

// TestPreparedQueryMarshalJSON asserts the response side emits the v2 filter and
// the string target enum, with no protojson leakage.
func TestPreparedQueryMarshalJSON(t *testing.T) {
	t.Parallel()

	pq := &PreparedQuery{
		Name:   "vip",
		Target: QueryTarget_QUERY_TARGET_TRANSACTIONS,
		Filter: &QueryFilter{Filter: &QueryFilter_Reference{Reference: &ReferenceCondition{
			Cond: hardcoded("ref-1"),
		}}},
	}

	data, err := json.Marshal(pq)
	require.NoError(t, err)

	var out struct {
		Name   string          `json:"name"`
		Target string          `json:"target"`
		Filter json.RawMessage `json:"filter"`
	}
	require.NoError(t, json.Unmarshal(data, &out))
	require.Equal(t, "vip", out.Name)
	require.Equal(t, "TRANSACTIONS", out.Target)
	require.JSONEq(t, `{"$match":{"reference":"ref-1"}}`, string(out.Filter))

	rt := &QueryFilter{}
	require.NoError(t, json.Unmarshal(out.Filter, rt))
	require.True(t, proto.Equal(pq.GetFilter(), rt))
}

func TestDecodeQueryFilterJSONPreservesIntegerTokens(t *testing.T) {
	t.Parallel()
	filter, err := DecodeQueryFilterJSON([]byte(`{"$not":{"$and":[{"$gte":{"id":9007199254740993}},{"$lte":{"id":18446744073709551615}}]}}`), QueryTarget_QUERY_TARGET_TRANSACTIONS)
	require.NoError(t, err)
	bounds := filter.GetNot().GetFilter().GetBuiltinUint().GetCond()
	require.NotNil(t, bounds)
	require.Equal(t, uint64(9007199254740993), bounds.GetMin())
	require.Equal(t, uint64(18446744073709551615), bounds.GetMax())

	filter, err = DecodeQueryFilterJSON([]byte(`{"$gte":{"metadata[n]":-9223372036854775808}}`), QueryTarget_QUERY_TARGET_ACCOUNTS)
	require.NoError(t, err)
	require.Equal(t, int64(-9223372036854775808), filter.GetField().GetIntCond().GetMin())
}

func TestDecodeQueryFilterJSONDocumentBoundary(t *testing.T) {
	t.Parallel()
	const valid = `{"$match":{"id":7}}`
	_, err := DecodeQueryFilterJSON([]byte(valid+" \n\t"), QueryTarget_QUERY_TARGET_TRANSACTIONS)
	require.NoError(t, err)
	for _, raw := range []string{valid + valid, valid + " null", valid + " garbage", `null`, `[]`, `{"$not":7}`, `{"$and":[7]}`, `{"$match":[]}`, `{"$match":{"id":18446744073709551616}}`, `{"$match":{"id":1.5}}`} {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeQueryFilterJSON([]byte(raw), QueryTarget_QUERY_TARGET_TRANSACTIONS)
			require.Error(t, err)
		})
	}
}
