package domain

import (
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/invariants"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// maxNumscriptNameLength caps numscript identifiers. Numscript is a
// ledger-internal DSL — the bound stays here rather than in
// github.com/formancehq/invariants (which only carries Formance-wide
// invariants).
const maxNumscriptNameLength = 256

// MaxNumscriptDescriptionLength caps the free-text description stored with a
// numscript version, in bytes.
const MaxNumscriptDescriptionLength = 1024

// maxPreparedQueryNameLength caps prepared-query identifiers. Prepared queries
// are a ledger-internal feature (CQRS read-side); the bound stays local for
// the same reason as the numscript-name bound above.
const maxPreparedQueryNameLength = 256

// maxSigningKeyIDLength caps signing-key identifiers. Request signing is a
// ledger-internal feature; the bound stays local for the same reason as
// the numscript-name bound above.
const maxSigningKeyIDLength = 256

// Account type identifiers can be included verbatim in audited failure facts.
const (
	MaxAccountTypeNameLength      = 256
	MaxAccountTypePatternLength   = 4096
	MaxTransactionReferenceLength = 4096
)

// MaxFilterDepth bounds the recursion depth of any walk over a QueryFilter
// proto tree. A hostile client can hand-craft a deeply-nested filter (e.g. 100k
// repetitions of and/or/not) and submit it via gRPC; without a depth cap a
// recursive walk stack-overflows and aborts the process (Go stack overflow is
// not catchable by recover) — a fatal DoS (#341). 100 is well above any
// legitimate query.
//
// This is the single source of truth for the bound: query.Compile /
// query.CompileAuditFilter apply it at execute time, and ValidateFilterForTarget
// applies it at prepared-query write time. Write-time validation MUST cap at the
// same value so a stored filter that passes validation is always executable —
// otherwise a deeper-but-valid tree is accepted and persisted, then every
// execution fails with the too-deep error (and the deep write itself reopens the
// #341 stack-exhaustion path).
const MaxFilterDepth = 100

// MaxHasAssetPrecision is the largest precision a has-asset condition can
// match: the account-by-asset index key stores it in a single byte.
const MaxHasAssetPrecision = math.MaxUint8

// ErrFilterTooDeep is returned when a QueryFilter recursion exceeds
// MaxFilterDepth. It is an ErrFilterCompilation (Kind=Validation) so the gRPC
// adapter maps it to InvalidArgument with the depth in the message. Single
// source of truth: both query.Compile (execute time) and
// ValidateFilterForTarget (prepared-query write time) return this sentinel.
//
// The prepared-query FSM handler re-runs the same validation during apply, so
// the sentinel must serialise its own context — it is the concrete error rather
// than a BusinessError carrier, which cannot.
var ErrFilterTooDeep Describable = &ErrFilterCompilation{
	Detail: fmt.Sprintf("query filter exceeds maximum nesting depth (%d)", MaxFilterDepth),
}

// errValidation wraps a primitive validation error from
// github.com/formancehq/invariants so it satisfies the local
// SerializableError contract (Kind=KindValidation, Reason=ErrReasonValidation)
// without duplicating message strings. Stateless sentinels are
// pre-instantiated once, so errors.Is comparisons remain stable.
type errValidation struct {
	code string
	err  error
}

func (e *errValidation) Error() string { return e.err.Error() }
func (e *errValidation) Unwrap() error { return e.err }
func (*errValidation) Kind() ErrorKind { return KindValidation }
func (*errValidation) Reason() string  { return ErrReasonValidation }
func (e *errValidation) FailureDetails() *commonpb.FailureDetails {
	return mustFailureDetails(e.code, nil)
}

// maxColorLength caps the optional Color tag on a Posting. Color is a small
// dimension label (e.g. "GRANTS", "OPS") not a free-form string; 32 bytes is
// large enough for any sensible tag and short enough to stay cheap to repeat
// inside every volume key.
const maxColorLength = 32

// Storage-safety validation sentinels. Invalid metadata keys and values need
// the offending key before serialization. An empty key is fully described by
// its code, so its sentinel can be serialized directly.
var (
	ErrLedgerNameRequired    SerializableError = &errValidation{code: "LEDGER_NAME_REQUIRED", err: invariants.ErrLedgerNameRequired}
	ErrLedgerNameInvalidChar SerializableError = &errValidation{code: "LEDGER_NAME_INVALID_CHAR", err: invariants.ErrLedgerNameInvalidChar}
	ErrLedgerNameTooLong     SerializableError = &errValidation{code: "LEDGER_NAME_TOO_LONG", err: invariants.ErrLedgerNameTooLong}

	ErrMetadataKeyEmpty              SerializableError = &errValidation{code: "METADATA_KEY_EMPTY", err: invariants.ErrMetadataKeyEmpty}
	ErrMetadataKeyInvalidChar        error             = invariants.ErrMetadataKeyInvalidChar
	ErrMetadataValueContainsNullByte error             = invariants.ErrMetadataValueContainsNullByte

	ErrAccountAddressEmpty        SerializableError = &errValidation{code: "ACCOUNT_ADDRESS_EMPTY", err: invariants.ErrLedgerAccountAddressEmpty}
	ErrAccountAddressInvalidChar  SerializableError = &errValidation{code: "ACCOUNT_ADDRESS_INVALID_CHAR", err: invariants.ErrLedgerAccountAddressInvalidChar}
	ErrAccountAddressEmptySegment SerializableError = &errValidation{code: "ACCOUNT_ADDRESS_EMPTY_SEGMENT", err: invariants.ErrLedgerAccountAddressEmptySegment}
	ErrAccountAddressTooLong      SerializableError = &errValidation{code: "ACCOUNT_ADDRESS_TOO_LONG", err: invariants.ErrLedgerAccountAddressTooLong}

	ErrAssetInvalid SerializableError = &errValidation{code: "ASSET_INVALID", err: invariants.ErrAssetInvalid}
)

// wrapValidationErr maps a primitive validation error returned by
// github.com/formancehq/invariants to the matching SerializableError
// sentinel exported above. Returning the pre-instantiated sentinel
// preserves errors.Is identity for call sites that compare against the
// local variable.
func wrapValidationErr(err error) SerializableError {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, invariants.ErrLedgerNameRequired):
		return ErrLedgerNameRequired
	case errors.Is(err, invariants.ErrLedgerNameInvalidChar):
		return ErrLedgerNameInvalidChar
	case errors.Is(err, invariants.ErrLedgerNameTooLong):
		return ErrLedgerNameTooLong

	case errors.Is(err, invariants.ErrLedgerAccountAddressEmpty):
		return ErrAccountAddressEmpty
	case errors.Is(err, invariants.ErrLedgerAccountAddressInvalidChar):
		return ErrAccountAddressInvalidChar
	case errors.Is(err, invariants.ErrLedgerAccountAddressEmptySegment):
		return ErrAccountAddressEmptySegment
	case errors.Is(err, invariants.ErrLedgerAccountAddressTooLong):
		return ErrAccountAddressTooLong

	case errors.Is(err, invariants.ErrAssetInvalid):
		return ErrAssetInvalid
	}

	// Any unrecognized error from invariants would indicate the lib introduced
	// a sentinel this wrapper hasn't mapped yet — surface loudly instead of
	// silently degrading.
	return &errValidation{err: err}
}

// ValidateLedgerName delegates to invariants and maps the primitive sentinel
// back to the local SerializableError counterpart.
func ValidateLedgerName(name string) SerializableError {
	return wrapValidationErr(invariants.ValidateLedgerName(name))
}

// ValidateNumscriptName checks a numscript identifier against the same
// HTTP/2-trailer envelope as ledger names. Numscript is a ledger-internal
// concept so the rule lives here rather than in
// github.com/formancehq/invariants.
//
// Names land in the `x-next-cursor` trailer of the `numscripts list` stream,
// so they must be printable ASCII (0x20–0x7E) and bounded.
func ValidateNumscriptName(name string) SerializableError {
	if name == "" {
		return ErrNumscriptNameRequired
	}

	if !isPrintableASCII(name) {
		return ErrNumscriptNameInvalidChar
	}

	if len(name) > maxNumscriptNameLength {
		return ErrNumscriptNameTooLong
	}

	return nil
}

// ValidateNumscriptDescription checks the optional description stored with a
// numscript version. UTF-8 validity is enforced for every order string at
// admission. Newline and tab keep multi-line descriptions valid; every other
// C0, DEL and C1 control character is rejected so stored text cannot carry
// terminal escape sequences.
func ValidateNumscriptDescription(description string) SerializableError {
	if len(description) > MaxNumscriptDescriptionLength {
		return ErrNumscriptDescriptionTooLong
	}

	for _, r := range description {
		if r == '\n' || r == '\t' {
			continue
		}

		if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return ErrNumscriptDescriptionInvalidChar
		}
	}

	return nil
}

// ValidatePreparedQueryName mirrors ValidateNumscriptName for prepared-query
// identifiers. They are the resume-cursor key for `prepared queries list`
// pagination and must survive the same gRPC metadata round-trip. Prepared
// queries are a ledger-internal feature (CQRS read-side), so the rule lives
// here rather than in github.com/formancehq/invariants.
//
// After moving the ledger off `PreparedQuery` onto the surrounding
// `CreatePreparedQueryRequest` (PR #522), a request with a valid top-level
// ledger but a missing/empty `query` no longer fails at `loadLedger("")`;
// it would silently persist an empty-named prepared query. Calling this
// validator at admission/FSM closes that hole loudly.
func ValidatePreparedQueryName(name string) SerializableError {
	if name == "" {
		return ErrPreparedQueryNameRequired
	}

	if !isPrintableASCII(name) {
		return ErrPreparedQueryNameInvalidChar
	}

	if len(name) > maxPreparedQueryNameLength {
		return ErrPreparedQueryNameTooLong
	}

	return nil
}

// IsPreparedQueryExecutableTarget reports whether a QueryTarget can back a
// prepared query today. Prepared-query execution (query.Execute) hydrates the
// account_data / transaction_data / log_data fields of PreparedQueryCursor for
// ACCOUNTS / TRANSACTIONS / LOGS respectively (LOGS wired via query.EnrichLogs,
// EN-1503). AUDIT routes through a path the prepared-query executor does not
// implement (CompileAuditFilter) and is additionally not covered by the public
// target JSON mapping — so a prepared query stored on AUDIT would fail later at
// execute/marshal time. Enforced at write time (admission + FSM) across gRPC and
// HTTP so a persisted prepared query is always executable. LEDGERS likewise
// uses its separate snapshot predicate path and cannot back a prepared query.
func IsPreparedQueryExecutableTarget(target commonpb.QueryTarget) bool {
	switch target {
	case commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
		commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS,
		commonpb.QueryTarget_QUERY_TARGET_LOGS:
		return true
	default:
		return false
	}
}

// ValidateFilterForTarget walks a QueryFilter tree and returns the first leaf
// condition that is not valid on `target`, per the generated per-target
// validity table (commonpb.ConditionValidForTarget) — the same gate
// query.compile applies per-condition at execute time. Combinators
// ($and/$or/$not) are structural and always valid; the walk recurses into their
// children. Used at prepared-query write time so a stored filter is always
// executable against its target: a condition invalid on the target can never be
// satisfied and would otherwise silently widen/empty results at execute time
// (invariant #7). A nil filter is treated as nothing to validate — callers
// enforce filter presence separately.
//
// The recursion is bounded by MaxFilterDepth — the same cap query.Compile
// enforces at execute time — so a maliciously (or accidentally) deep tree is
// rejected at write time with ErrFilterTooDeep instead of being persisted (only
// to fail every execution) or overflowing the Go stack on the write path (#341).
func ValidateFilterForTarget(f *commonpb.QueryFilter, target commonpb.QueryTarget) Describable {
	return validateFilterForTarget(f, target, 0)
}

// validateFilterForTarget is the depth-bounded recursive core of
// ValidateFilterForTarget. depth counts every node entered so far (combinators
// AND leaves), and the cap is checked at the top of every node — the exact
// counting query.compile uses (which checks `depth >= MaxFilterDepth` on entry
// of every node before dispatching). Matching it node-for-node keeps the two
// guards in lockstep: a filter accepted at write time is guaranteed to compile
// at execute time, and vice versa (a shallower write-time bound would let an
// unexecutable prepared query be persisted; a deeper one would overflow the
// stack here before Compile's guard is ever reached — the exact fatal DoS,
// invariant #7).
func validateFilterForTarget(f *commonpb.QueryFilter, target commonpb.QueryTarget, depth int) Describable {
	if f == nil {
		return nil
	}

	if depth >= MaxFilterDepth {
		return ErrFilterTooDeep
	}

	switch v := f.GetFilter().(type) {
	case *commonpb.QueryFilter_And:
		for _, sub := range v.And.GetFilters() {
			if err := validateFilterForTarget(sub, target, depth+1); err != nil {
				return err
			}
		}

		return nil
	case *commonpb.QueryFilter_Or:
		for _, sub := range v.Or.GetFilters() {
			if err := validateFilterForTarget(sub, target, depth+1); err != nil {
				return err
			}
		}

		return nil
	case *commonpb.QueryFilter_Not:
		return validateFilterForTarget(v.Not.GetFilter(), target, depth+1)
	}

	kind := commonpb.ConditionKindOf(f)
	if !commonpb.ConditionValidForTarget(target, kind) {
		return &ErrFilterCompilation{
			Detail: fmt.Sprintf("condition %q is not valid on %s queries",
				kind.String(), commonpb.TargetHumanName(target)),
		}
	}

	if err := ValidateFilterLeaf(f); err != nil {
		return err
	}
	if target == commonpb.QueryTarget_QUERY_TARGET_LEDGERS && f.GetField() != nil {
		return validateLedgerMetadataFilter(f.GetField())
	}

	return nil
}

// Ledger listing compares stored typed values directly, without parameters or
// a secondary index. Reject malformed operands before any rows are examined.
func validateLedgerMetadataFilter(field *commonpb.FieldCondition) Describable {
	if field.GetField().GetMetadata() == "" {
		return filterShapeError("metadata key is required")
	}
	switch condition := field.GetCondition().(type) {
	case *commonpb.FieldCondition_StringCond:
		if _, ok := condition.StringCond.GetValue().(*commonpb.StringCondition_Hardcoded); !ok {
			return filterShapeError("ledger filters require literal values")
		}
	case *commonpb.FieldCondition_BoolCond:
		if _, ok := condition.BoolCond.GetValue().(*commonpb.BoolCondition_Hardcoded); !ok {
			return filterShapeError("ledger filters require literal values")
		}
	case *commonpb.FieldCondition_IntCond:
		c := condition.IntCond
		if c == nil || c.GetParamMin() != "" || c.GetParamMax() != "" || (c.Min == nil && c.Max == nil) {
			return filterShapeError("ledger numeric filters require literal bounds")
		}
	case *commonpb.FieldCondition_UintCond:
		c := condition.UintCond
		if c == nil || c.GetParamMin() != "" || c.GetParamMax() != "" || (c.Min == nil && c.Max == nil) {
			return filterShapeError("ledger numeric filters require literal bounds")
		}
	case *commonpb.FieldCondition_ExistsCond:
		if condition.ExistsCond == nil {
			return filterShapeError("metadata exists condition is required")
		}
	}

	return nil
}

// ValidateFilterLeaf rejects a leaf condition whose shape no schema, parameter
// set or index state can make compile: a missing value or field reference, a
// builtin field the condition does not serve, or a has-asset precision above
// MaxHasAssetPrecision. query.Compile and query.CompileReverse apply it to every
// node they dispatch and ValidateFilterForTarget to every leaf it walks, so a
// stored prepared query never fails on its own shape. Combinators pass.
func ValidateFilterLeaf(f *commonpb.QueryFilter) Describable {
	switch v := f.GetFilter().(type) {
	case *commonpb.QueryFilter_LedgerName:
		if v.LedgerName.GetMatch() == nil {
			return filterShapeError("name condition has no match")
		}
	case *commonpb.QueryFilter_Field:
		return validateFieldConditionShape(v.Field)
	case *commonpb.QueryFilter_Address:
		if v.Address.GetMatch() == nil {
			return filterShapeError("address condition has no match")
		}
	case *commonpb.QueryFilter_Reference:
		if v.Reference.GetCond() == nil {
			return filterShapeError("reference condition has no value")
		}

		return validateStringConditionValue(v.Reference.GetCond())
	case *commonpb.QueryFilter_Ledger:
		if v.Ledger.GetCond() == nil {
			return filterShapeError("ledger condition has no value")
		}

		return validateStringConditionValue(v.Ledger.GetCond())
	case *commonpb.QueryFilter_BuiltinUint:
		if v.BuiltinUint.GetCond() == nil {
			return filterShapeError("builtin uint condition has no value")
		}

		switch field := v.BuiltinUint.GetField(); field {
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID,
			commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP,
			commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT,
			commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT:
		default:
			return filterShapeError(fmt.Sprintf("unsupported builtin uint field: %v", field))
		}
	case *commonpb.QueryFilter_LogBuiltinUint:
		if v.LogBuiltinUint.GetCond() == nil {
			return filterShapeError("log builtin uint condition has no value")
		}

		if field := v.LogBuiltinUint.GetField(); field != commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE {
			return filterShapeError(fmt.Sprintf("unsupported log builtin uint field: %v", field))
		}
	case *commonpb.QueryFilter_AccountBalance:
		if err := commonpb.ValidateAccountBalanceCondition(v.AccountBalance); err != nil {
			return filterShapeError(err.Error())
		}
	case *commonpb.QueryFilter_AccountHasAsset:
		if precision := v.AccountHasAsset.GetPrecision(); precision > MaxHasAssetPrecision {
			return filterShapeError(fmt.Sprintf("has asset precision %d exceeds maximum %d", precision, MaxHasAssetPrecision))
		}
	}

	return nil
}

// ValidateFilterAdmissionShape validates a prepared-query definition before it
// can enter audit history. Public reads and JSON sinks encode stored filters
// through the JSON DSL, so accepting an unrepresentable filter would poison
// both its log and every sink that selects it. Check the real target-aware
// codec rather than maintaining a second list of its representable shapes.
//
// This request-only check also preserves textual parameter names. It does not
// compile against mutable schema or indexes, and is not part of FSM apply.
// The depth gate precedes serialization. Codec work is bounded by the encoded
// size, with a single JSON parse and no storage reads or persisted copies.
func ValidateFilterAdmissionShape(f *commonpb.QueryFilter, target commonpb.QueryTarget) Describable {
	if err := ValidateFilterForTarget(f, target); err != nil {
		return err
	}
	if err := validateFilterAdmissionShape(f, 0); err != nil {
		return err
	}
	if f == nil {
		return nil
	}
	encoded, err := f.MarshalJSON()
	if err != nil {
		return filterShapeError(fmt.Sprintf("filter cannot be represented as JSON: %v", err))
	}
	decoded, err := commonpb.DecodeQueryFilterJSON(encoded, target)
	if err != nil {
		return filterShapeError(fmt.Sprintf("filter JSON cannot be read back: %v", err))
	}
	if !proto.Equal(f, decoded) {
		return filterShapeError("filter JSON does not preserve the filter; use a definition that round-trips without changing its meaning")
	}

	return nil
}

func validateFilterAdmissionShape(f *commonpb.QueryFilter, depth int) Describable {
	if f == nil {
		return nil
	}

	if depth >= MaxFilterDepth {
		return ErrFilterTooDeep
	}

	switch v := f.GetFilter().(type) {
	case *commonpb.QueryFilter_And:
		for _, sub := range v.And.GetFilters() {
			if err := validateFilterAdmissionShape(sub, depth+1); err != nil {
				return err
			}
		}
	case *commonpb.QueryFilter_Or:
		for _, sub := range v.Or.GetFilters() {
			if err := validateFilterAdmissionShape(sub, depth+1); err != nil {
				return err
			}
		}
	case *commonpb.QueryFilter_Not:
		return validateFilterAdmissionShape(v.Not.GetFilter(), depth+1)
	case *commonpb.QueryFilter_LogId:
		if v.LogId.GetCond() == nil {
			return filterShapeError("logId condition has no value")
		}
	}

	for _, name := range commonpb.FilterLeafParamNames(f) {
		if !commonpb.IsTextualFilterParamName(name) {
			return filterShapeError(fmt.Sprintf("parameter name %q must be an identifier ([a-zA-Z_][a-zA-Z0-9_]*)", name))
		}
	}

	return nil
}

func validateFieldConditionShape(fc *commonpb.FieldCondition) Describable {
	if fc.GetField() == nil {
		return filterShapeError("field condition has no field reference")
	}

	switch c := fc.GetCondition().(type) {
	case *commonpb.FieldCondition_StringCond:
		return validateStringConditionValue(c.StringCond)
	case *commonpb.FieldCondition_BoolCond:
		if c.BoolCond.GetValue() == nil {
			return filterShapeError("bool condition has no value")
		}
	case *commonpb.FieldCondition_IntCond, *commonpb.FieldCondition_UintCond, *commonpb.FieldCondition_ExistsCond:
	default:
		return filterShapeError("field condition has no condition")
	}

	return nil
}

func validateStringConditionValue(cond *commonpb.StringCondition) Describable {
	if cond.GetValue() == nil {
		return filterShapeError("string condition has no value")
	}

	return nil
}

func filterShapeError(detail string) Describable {
	return &ErrFilterCompilation{Detail: detail}
}

// ValidateSigningKeyID checks a signing-key identifier against the same
// HTTP/2-trailer envelope as ledger names. Request signing is a
// ledger-internal feature so the rule lives here rather than in
// github.com/formancehq/invariants. Parent key IDs go through the
// same rule so revoke/cascade traversals cannot smuggle in an unsafe
// identifier either.
func ValidateSigningKeyID(id string) SerializableError {
	if id == "" {
		return ErrSigningKeyIDRequired
	}

	if !isPrintableASCII(id) {
		return ErrSigningKeyIDInvalidChar
	}

	if len(id) > maxSigningKeyIDLength {
		return ErrSigningKeyIDTooLong
	}

	return nil
}

// isPrintableASCII reports whether every byte of s is in the printable ASCII
// range 0x20–0x7E. Kept local for the numscript / prepared-query /
// signing-key name checks (the invariants lib has its own copy used for
// ledger name validation).
func isPrintableASCII(s string) bool {
	for i := range len(s) {
		b := s[i]
		if b < 0x20 || b > 0x7E {
			return false
		}
	}

	return true
}

// ValidateAccountAddress delegates to invariants and maps the primitive
// sentinel back to the local SerializableError counterpart.
func ValidateAccountAddress(address string) SerializableError {
	return wrapValidationErr(invariants.ValidateLedgerAccountAddress(address))
}

// ValidateAccountMetadataAddresses selects the lexicographically smallest
// invalid address. The selected typed failure is audit-bound during apply and
// must be independent of Go map iteration, including when the address is empty.
func ValidateAccountMetadataAddresses(metadata map[string]*commonpb.MetadataMap) SerializableError {
	var selected string
	var selectedErr SerializableError
	for address := range metadata {
		if err := ValidateAccountAddress(address); err != nil && (selectedErr == nil || address < selected) {
			selected, selectedErr = address, err
		}
	}

	return selectedErr
}

// metadataFactFailure carries the offending key for errors where its value
// identifies the invalid entry. The primitive cause retains errors.Is
// compatibility without being independently serializable.
type metadataFactFailure struct {
	key   string
	cause error
}

func (e *metadataFactFailure) Error() string { return e.cause.Error() }
func (e *metadataFactFailure) Unwrap() error { return e.cause }
func (e *metadataFactFailure) Is(target error) bool {
	other, ok := target.(*metadataFactFailure)

	return ok && e.key == other.key && errors.Is(e.cause, other.cause)
}
func (*metadataFactFailure) Kind() ErrorKind { return KindValidation }
func (*metadataFactFailure) Reason() string  { return ErrReasonValidation }
func (e *metadataFactFailure) FailureDetails() *commonpb.FailureDetails {
	switch {
	case errors.Is(e.cause, ErrMetadataKeyInvalidChar):
		return &commonpb.FailureDetails{Kind: &commonpb.FailureDetails_MetadataKeyInvalidChar{
			MetadataKeyInvalidChar: &commonpb.MetadataKeyInvalidCharDetails{Key: new(e.key)},
		}}
	case errors.Is(e.cause, ErrMetadataValueContainsNullByte):
		return &commonpb.FailureDetails{Kind: &commonpb.FailureDetails_MetadataValueContainsNullByte{
			MetadataValueContainsNullByte: &commonpb.MetadataValueContainsNullByteDetails{Key: new(e.key)},
		}}
	default:
		panic(fmt.Errorf("unsupported metadata validation error: %w", e.cause))
	}
}

// ValidateMetadataKey retains the offending key when its value adds context.
func ValidateMetadataKey(key string) SerializableError {
	if err := invariants.ValidateMetadataKey(key); err != nil {
		if errors.Is(err, invariants.ErrMetadataKeyEmpty) {
			return ErrMetadataKeyEmpty
		}

		return &metadataFactFailure{key: key, cause: err}
	}

	return nil
}

// ValidateMetadataString validates a string-bearing metadata payload and
// carries its key into an audited failure.
func ValidateMetadataString(key, value string) SerializableError {
	if err := invariants.ValidateMetadataString(value); err != nil {
		return &metadataFactFailure{key: key, cause: err}
	}

	return nil
}

// ValidateMetadataValue inspects the proto MetadataValue and validates the
// string-bearing variants against the same null-byte rule as keys. Non-string
// variants are accepted unchanged.
func ValidateMetadataValue(key string, value *commonpb.MetadataValue) SerializableError {
	switch v := value.GetType().(type) {
	case *commonpb.MetadataValue_StringValue:
		return ValidateMetadataString(key, v.StringValue)
	case *commonpb.MetadataValue_NullValue:
		if v.NullValue == nil {
			return nil
		}

		return ValidateMetadataString(key, v.NullValue.GetOriginal())
	default:
		return nil
	}
}

// ValidateAsset delegates to invariants and maps the primitive sentinel back
// to the local SerializableError counterpart.
func ValidateAsset(asset string) SerializableError {
	return wrapValidationErr(invariants.ValidateAsset(asset))
}

// ValidateColor checks that a posting Color tag is safe for use in the
// canonical volume key encoding. The Color value is embedded raw between
// two 0x00 separators in `[ledgerName 64B][account]\x00[color]\x00[asset_base][precision]`
// so any byte that aliases the separator or shifts the parser is a key-collision
// vector: two distinct (account, asset, color) tuples could fuse onto a single
// Pebble row and silently merge balances — the same class of bug as
// metadata keys (#322) and asset names (#303).
//
// The rule is ^[A-Z]*$: uppercase letters only. Empty is allowed (the
// "uncolored" bucket) but anything else must be uppercase ASCII. Length is
// capped to keep the key short.
func ValidateColor(color string) SerializableError {
	if len(color) > maxColorLength {
		return ErrColorTooLong
	}

	for i := range len(color) {
		c := color[i]
		if c < 'A' || c > 'Z' {
			return ErrColorInvalid
		}
	}

	return nil
}

// ParseAssetPrecision re-exports invariants.ParseAssetPrecision so existing callers
// (keys.go, etc.) keep their current import path.
var ParseAssetPrecision = invariants.ParseAssetPrecision

// FormatAsset re-exports invariants.FormatAsset so existing callers keep their
// current import path.
var FormatAsset = invariants.FormatAsset
