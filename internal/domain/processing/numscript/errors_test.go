package numscript

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
)

// balanceReadingScript reads a balance DURING dependency resolution via
// balance() in a var origin, so the store's GetBalances is consulted (a plain
// bounded source only records the dependency; its balance is not read at
// resolution time).
const balanceReadingScript = `
	vars { monetary $amt = balance(@wallet, USD/2) }
	send $amt (source = @wallet destination = @out)
`

// auditedFacts returns the audited failure facts of d, failing the test when d
// is not an audited domain.SerializableError.
func auditedFacts(t *testing.T, d domain.Describable) domain.FailureFacts {
	t.Helper()
	audited, ok := d.(domain.SerializableError)
	require.Truef(t, ok, "%T is not an audited failure", d)

	return domain.FailureFactsOf(audited)
}

func TestCompilerFailureFactsExcludeDiagnosticText(t *testing.T) {
	first := mapCompilerError(numscriptlib.CompilerTypeError{
		Kind: numscriptlib.TypecheckTypeMismatch{Expected: "account", Got: "asset"},
	})
	second := mapCompilerError(numscriptlib.CompilerTypeError{
		Kind: numscriptlib.TypecheckTypeMismatch{Expected: "account", Got: "asset"},
	})
	second.(*domain.ErrNumscriptCompile).Detail = "reworded compiler diagnostic"

	firstFacts := auditedFacts(t, first)
	secondFacts := auditedFacts(t, second)
	require.Equal(t, firstFacts, secondFacts)
	require.Equal(t, "NUMSCRIPT_COMPILE_TYPE_MISMATCH", firstFacts.Code)
	require.Equal(t, map[string]string{"expected": "account", "got": "asset"}, firstFacts.Facts)
	require.NoError(t, domain.ValidateFailureFacts(firstFacts))
}

func TestUnclassifiedCompilerFailureIsUncommitted(t *testing.T) {
	t.Parallel()
	err := mapCompilerError(errors.New("unknown compiler failure"))
	require.Equal(t, domain.ErrReasonNumscriptCompileError, err.Reason())
	_, uncommitted := err.(domain.UncommittedFailure)
	require.True(t, uncommitted)
	_, auditable := err.(domain.SerializableError)
	require.False(t, auditable)
}

func capacityScript(header func(n int) string, line string, n int) string {
	var b strings.Builder
	if header != nil {
		b.WriteString(header(n))
	}
	for i := range n {
		fmt.Fprintf(&b, line, i)
	}

	return b.String()
}

func capacityVars(typ, prefix string) func(n int) string {
	return func(n int) string {
		var b strings.Builder
		b.WriteString("vars {\n")
		for i := range n {
			fmt.Fprintf(&b, "  %s $%s%d\n", typ, prefix, i)
		}
		b.WriteString("}\n")

		return b.String()
	}
}

// A script over a VM capacity limit is an uncommitted compile rejection whose
// public message is the library's description of the exceeded bound.
func TestCompilerCapacityFailureShowsTheExceededBound(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		bound  string
		script string
	}{
		{"string registers", "register bank overflow: more than 255 registers live at once in the string bank", capacityScript(capacityVars("account", "a"), "send [USD 1] ( source = $a%d destination = @out )\n", 254)},
		{"int registers", "register bank overflow: more than 255 registers live at once in the int bank", capacityScript(capacityVars("number", "n"), "send [USD $n%d] ( source = @world destination = @out )\n", 253)},
		{"jump offset", "jump overflow: a jump spans more than 65535 instructions", "send [USD 1] ( source = @world destination = {\n" + capacityScript(nil, "max [USD 1] to @a%d\n", 3450) + "remaining to @r\n} )\n"},
		{"string constants", "constant pool overflow: more than 65536 string constants", capacityScript(nil, "set_tx_meta(\"k%d\", \"v\")\n", 65535)},
		{"int constants", "constant pool overflow: more than 65536 int constants", capacityScript(nil, "set_tx_meta(\"k\", %d)\n", 65537)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := CompileFromText(NewNumscriptCache(1), tc.script, nil)
			require.NotNil(t, err)
			require.Equal(t, domain.ErrReasonNumscriptCompileError, err.Reason())
			require.Equal(t, ledgerproto.KindValidation, err.Kind())
			_, uncommitted := err.(domain.UncommittedFailure)
			require.True(t, uncommitted)
			_, auditable := err.(domain.SerializableError)
			require.False(t, auditable)

			message, metadata, _ := domain.PublicErrorDetails(err)
			require.Equal(t, "numscript compile error: "+tc.bound, message)
			require.Empty(t, metadata)
		})
	}
}

// TestSafeResolveDependencies_DescribableSurvivesLibrary verifies that a typed
// domain.Describable returned by the store is NOT stringified/lost passing
// through numscriptlib.ResolveDependencies: errors.As reaches the concrete type
// and the Reason survives. This is what lets the FSM apply path recognise a
// coverage-contract violation and surface it loudly (invariant #7) instead of
// masking it as retryable stale.
//
// A real *state.ErrCoverageMiss cannot be constructed here (importing
// internal/infra/state forms a cycle: state → processing → processing/numscript);
// TestCoverageMissSurvivesNumscriptLibrary in internal/infra/state proves the
// same round-trip with the concrete *state.ErrCoverageMiss.
func TestSafeResolveDependencies_DescribableSurvivesLibrary(t *testing.T) {
	t.Parallel()

	parsed := numscriptlib.Parse(balanceReadingScript)
	require.Empty(t, parsed.GetParsingErrors())

	// *domain.ErrInvalidExecutionPlan is a coverage-contract Describable owned by
	// the domain package (no import cycle), standing in for the store-returned
	// typed error. The generated MockValueSource returns it from Balance.
	sentinel := &domain.ErrInvalidExecutionPlan{Reason_: "undeclared key"}

	ctrl := gomock.NewController(t)
	source := NewMockValueSource(ctrl)
	source.EXPECT().Balance(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().Return(nil, sentinel)
	source.EXPECT().Metadata(gomock.Any(), gomock.Any()).AnyTimes().Return("", false, nil)

	store := newResolverStore(source, false)

	_, err := SafeResolveDependencies(parsed, context.Background(), numscriptlib.VariablesMap{}, store)
	require.NotNil(t, err)

	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, err, &invalid,
		"a typed Describable must survive the numscript library error path (errors.As)")
	require.False(t, IsPanic(err))
	require.Equal(t, domain.ErrReasonInvalidExecutionPlan, err.Reason())
}

// TestSafeResolveDependencies_RecoversPanic proves the finding-#1 fix: a panic
// raised while resolving dependencies (here injected at the ValueSource layer,
// reachable on the FSM apply path and at admission) is recovered and returned as
// a domain.SerializableError ErrNumscriptRuntime, never escaping the wrapper. An
// escaped panic on the Raft apply loop would crash the node / diverge the
// cluster (invariant #7).
//
// The panic is injected through the generated MockValueSource (its Balance
// DoAndReturn panics), fed through numscript.NewStore, rather than hand-rolling
// a numscriptlib.Store double — this exercises the same recover path while
// honouring the repo's "no hand-rolled fakes" convention.
func TestSafeResolveDependencies_RecoversPanic(t *testing.T) {
	t.Parallel()

	parsed := numscriptlib.Parse(balanceReadingScript)
	require.Empty(t, parsed.GetParsingErrors())

	ctrl := gomock.NewController(t)
	source := NewMockValueSource(ctrl)
	source.EXPECT().Balance(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(string, string, string) (*big.Int, error) {
			panic("boom: numscript store panic")
		})
	source.EXPECT().Metadata(gomock.Any(), gomock.Any()).AnyTimes().Return("", false, nil)

	store := newResolverStore(source, false)

	var recovered domain.Describable
	require.NotPanics(t, func() {
		_, recovered = SafeResolveDependencies(parsed, context.Background(), numscriptlib.VariablesMap{}, store)
	})

	require.NotNil(t, recovered)

	var runtimeErr *domain.ErrNumscriptRuntime
	require.ErrorAs(t, recovered, &runtimeErr)
	require.Contains(t, runtimeErr.Detail, "numscript panic:")

	require.True(t, IsPanic(recovered),
		"a recovered panic must be identifiable so the FSM apply path surfaces it loudly instead of masking it as stale")
}

// TestSafeResolveDependencies_NormalErrorIsNotPanic guards the discriminator the
// FSM apply path relies on: a genuine (non-panic) resolution error must NOT be
// flagged as a panic, so it can still be softened to ErrStaleInputsResolution.
func TestSafeResolveDependencies_NormalErrorIsNotPanic(t *testing.T) {
	t.Parallel()

	// An undefined variable used as an account origin fails resolution with a
	// normal library error (no panic, no store read).
	parsed := numscriptlib.Parse(`
		vars { account $missing }
		send [USD/2 100] (source = $missing destination = @out)
	`)
	require.Empty(t, parsed.GetParsingErrors())

	_, err := SafeResolveDependencies(parsed, context.Background(), numscriptlib.VariablesMap{}, numscriptlib.StaticStore{})
	require.NotNil(t, err)
	require.False(t, IsPanic(err),
		"a normal resolution error must not be flagged as a panic — the apply path still maps it to stale")
}

func TestErrNumscriptParse_Error(t *testing.T) {
	t.Parallel()

	err := &domain.ErrNumscriptParse{Details: "unexpected token"}
	require.Contains(t, err.Error(), "numscript parse error")
	require.Contains(t, err.Error(), "unexpected token")
}

// TestExecCompiled_ColoredInsufficientFunds runs a real colored `send` on the
// VM that overruns a capped RED bucket and asserts the surfaced
// ErrInsufficientFunds. It pins the VM limitation: its missing-funds error
// does not carry the color (nor the account), so the converted error's Color
// is empty even though the failing bucket is COIN/RED. An empty Color here
// means "unknown", NOT the uncolored bucket — see convertVMError. If a future
// numscript bump attaches the resolved (account, color) to the error, this
// test should be tightened to assert Color == "RED".
func TestExecCompiled_ColoredInsufficientFunds(t *testing.T) {
	t.Parallel()

	script := `#![feature("experimental-asset-colors")]
send [COIN 100] (
	source = @alice \ "RED"
	destination = @bob
)`

	compiled, compileErr := compileScript(mustEntry(t, script), nil)
	require.Nil(t, compileErr)

	source := mapValueSource{balances: map[string]*big.Int{"alice\x00COIN\x00RED": big.NewInt(40)}}

	_, runErr := execCompiledScript(compiled, NewVMStore(source, false))
	require.NotNil(t, runErr)

	var insufficientFunds *domain.ErrInsufficientFunds
	require.ErrorAs(t, runErr, &insufficientFunds)
	require.Equal(t, "COIN", insufficientFunds.Asset)
	require.Equal(t, "100", insufficientFunds.Amount)
	require.Equal(t, "40", insufficientFunds.Balance)
	// VM limitation: color is not recoverable from the missing-funds error.
	require.Empty(t, insufficientFunds.Color)
	// ColorKnown must be false so the empty color is surfaced as "unknown", not
	// as a definite hit on the uncolored bucket. The wire metadata therefore
	// omits the color key entirely.
	require.False(t, insufficientFunds.ColorKnown)
	_, colorPresent := domain.FailureFactsOf(insufficientFunds).Facts["color"]
	require.False(t, colorPresent, "colored Numscript failure must not publish an empty color as the uncolored bucket")
}

func TestConvertNumscriptError_OtherError(t *testing.T) {
	t.Parallel()

	// Unmapped library errors now type as ErrNumscriptRuntime
	// (KindInternal) so they flow through the BusinessError pipeline
	// without falling through the FSM's boundary cast (#431).
	other := errors.New("some other error")
	got := convertNumscriptError(other)

	require.IsType(t, &domain.ErrNumscriptRuntime{}, got)
	require.Equal(t, "numscript runtime error: some other error", got.Error())
}

// TestSafeResolveDependencies_ScriptFailuresAreExecutionErrors: a resolution
// failure caused by the script, its vars, or the metadata and balances it read
// is a client error (NUMSCRIPT_EXECUTION_ERROR), never NUMSCRIPT_RUNTIME.
func TestSafeResolveDependencies_ScriptFailuresAreExecutionErrors(t *testing.T) {
	t.Parallel()

	const sendToVar = `vars { account $a }
send [USD 1] ( source = @world destination = $a )`

	for _, tc := range []struct {
		name   string
		script string
		vars   map[string]string
		source mapValueSource
		detail string
	}{
		{name: "account var with the @ prefix", script: sendToVar, vars: map[string]string{"a": "@world"}, detail: "Invalid account name"},
		{name: "missing var", script: sendToVar, detail: "Variable is missing"},
		{
			name: "monetary var of the wrong type",
			script: `vars { monetary $m }
send $m ( source = @world destination = @x )`,
			vars:   map[string]string{"m": "nope"},
			detail: "invalid monetary literal",
		},
		{name: "mismatched currencies", script: `send [USD 1] + [EUR 5] ( source = @world destination = @x )`, detail: "Mismatched currency"},
		{
			name: "portion var above 1",
			script: `vars { portion $p }
send [USD 10] ( source = @world destination = { $p to @x remaining to @y } )`,
			vars:   map[string]string{"p": "3/2"},
			detail: "Bad portion",
		},
		{name: "division by zero", script: `send [USD 10] ( source = @world destination = { 1/0 to @x remaining to @y } )`, detail: "divide by zero"},
		{
			name: "missing metadata",
			script: `vars { account $a = meta(@cfg, "dst") }
send [USD 1] ( source = @world destination = $a )`,
			detail: "doesn't have metadata",
		},
		{
			name: "metadata value of the wrong type",
			script: `vars { monetary $m = meta(@cfg, "amount") }
send $m ( source = @world destination = @x )`,
			source: mapValueSource{metadata: map[string]string{"cfg\x00amount": "not a monetary"}},
			detail: "invalid monetary literal",
		},
		{
			name: "balance of a negative account",
			script: `vars { monetary $m = balance(@neg, USD) }
send $m ( source = @world destination = @x )`,
			source: mapValueSource{balances: map[string]*big.Int{"neg\x00USD\x00": big.NewInt(-10)}},
			detail: "negative balance",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			parsed, parseErr := NewNumscriptCache(16).GetOrParse(tc.script)
			require.Nil(t, parseErr)

			vars := numscriptlib.VariablesMap{}
			maps.Copy(vars, tc.vars)

			_, err := SafeResolveDependencies(parsed, context.Background(), vars, newResolverStore(tc.source, false))
			require.NotNil(t, err)
			require.False(t, IsPanic(err))

			var execErr *domain.ErrNumscriptExecution
			require.ErrorAs(t, err, &execErr)
			require.Contains(t, execErr.Detail, tc.detail)
			require.Equal(t, ledgerproto.KindPrecondition, err.Kind())
		})
	}
}

// TestConvertNumscriptError_LibraryDefectsStayInternal: a numscript defect is a
// server fault, not a client error.
func TestConvertNumscriptError_LibraryDefectsStayInternal(t *testing.T) {
	t.Parallel()

	for _, err := range []error{
		numscriptlib.InternalError{},
		numscriptlib.UnhandledError{},
	} {
		got := convertNumscriptError(err)
		require.Equal(t, domain.ErrReasonNumscriptRuntime, got.Reason(), "%T", err)
	}
}

func TestConvertNumscriptError_Nil(t *testing.T) {
	t.Parallel()

	require.Nil(t, convertNumscriptError(nil))
}

// TestConvertNumscriptError_Scaling pins the EN-1557 fix: the public
// numscriptlib.ErrScalingNotSupported sentinel maps to the freezable
// ErrNumscriptScalingUnsupported (KindValidation), NOT to the KindInternal
// ErrNumscriptRuntime. That is what lets admission's freezable branch terminate
// a read-then-scaling failure deterministically instead of forwarding it as a
// retryable PRELOAD_UNAVAILABLE that no retry could ever satisfy.
func TestConvertNumscriptError_Scaling(t *testing.T) {
	t.Parallel()

	got := convertNumscriptError(numscriptlib.ErrScalingNotSupported)

	require.Equal(t, domain.ErrNumscriptScalingUnsupported, got,
		"scaling must convert to the freezable validation sentinel")
	require.Equal(t, domain.ErrReasonValidation, got.Reason())
	require.True(t, domain.IsFreezableFailure(got.Kind()),
		"scaling is deterministic and state-independent, so it must be freezable (terminal)")

	var runtimeErr *domain.ErrNumscriptRuntime
	require.NotErrorAs(t, error(got), &runtimeErr,
		"scaling must NOT fall through to the KindInternal runtime error that would be forwarded under a key")

	// The mapping still triggers when the sentinel is wrapped (errors.Is walks
	// the chain), so it survives any intermediate wrapping on the way in.
	require.Equal(t, domain.ErrNumscriptScalingUnsupported,
		convertNumscriptError(fmt.Errorf("resolve: %w", numscriptlib.ErrScalingNotSupported)))
}

func TestErrBalanceNotPreloaded_Error(t *testing.T) {
	t.Parallel()

	err := &domain.ErrBalanceNotPreloaded{Account: "users:alice", Asset: "USD/2"}
	require.Contains(t, err.Error(), "balance not preloaded")
	require.Contains(t, err.Error(), "users:alice")
	require.Contains(t, err.Error(), "USD/2")
}

// convertNumscriptError translates numscript library errors raised by
// dependency resolution (its only caller, SafeResolveDependencies) into domain
// errors so that the gRPC error mapper can return proper status codes.
// Resolution does no balance arithmetic, so a missing-funds failure cannot
// originate here; execution errors go through the VM's convertVMError. A
// failure caused by the script, its vars, or the balances and metadata it read
// becomes ErrNumscriptExecution; library defects (InternalError,
// UnhandledError) and anything unmapped stay ErrNumscriptRuntime.
func convertNumscriptError(err error) domain.Describable {
	if err == nil {
		return nil
	}

	// Asset scaling (`… with scaling through …`) is unsupported by dependency
	// resolution regardless of any balance or metadata, so no retry can satisfy
	// it. As a validation failure it terminates at admission even after a
	// balance()/meta() origin read set MutableReadAttempted (EN-1557).
	if errors.Is(err, numscriptlib.ErrScalingNotSupported) {
		return domain.ErrNumscriptScalingUnsupported
	}

	// errors.As walks the chain in case a caller has already wrapped the
	// numscript-library error in a typed domain failure. This also unwraps
	// QueryBalanceError / QueryMetadataError, whose WrappedError is the Store
	// error — so a rejected scoped read (domain.ErrScopedBalanceUnsupported)
	// surfaces here as the validation sentinel it already is.
	if d, ok := domain.ProcessingFailureOf(err); ok {
		return d
	}
	if mapped := mapInterpreterError(err); mapped != nil {
		return mapped
	}

	return &domain.ErrNumscriptRuntime{Detail: err.Error()}
}

// mapInterpreterError uses only public, typed Numscript errors. Never classify
// by Error() text: a wording change must not change an audited outcome.
func mapInterpreterError(err error) domain.SerializableError {
	makeError := func(details *commonpb.FailureDetails) domain.SerializableError {
		return domain.NewNumscriptExecution(err.Error(), details)
	}
	if e, ok := errors.AsType[numscriptlib.MissingFundsErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptMissingFunds{NumscriptMissingFunds: &commonpb.NumscriptMissingFundsDetails{Asset: new(e.Asset), Needed: new(e.Needed.String()), Available: new(e.Available.String())}}})
	}
	if e, ok := errors.AsType[numscriptlib.NegativeAmountErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptNegativeAmount{NumscriptNegativeAmount: &commonpb.NumscriptNegativeAmountDetails{Amount: new(e.Amount.String())}}})
	}
	if e, ok := errors.AsType[numscriptlib.MissingVariableErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptMissingVariable{NumscriptMissingVariable: &commonpb.NumscriptMissingVariableDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidAccountName](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidAccountName{NumscriptInvalidAccountName: &commonpb.NumscriptInvalidAccountNameDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidAsset](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidAsset{NumscriptInvalidAsset: &commonpb.NumscriptInvalidAssetDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidColor](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidColor{NumscriptInvalidColor: &commonpb.NumscriptInvalidColorDetails{Color: new(e.Color)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidScope](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidScope{NumscriptInvalidScope: &commonpb.NumscriptInvalidScopeDetails{Scope: new(e.Scope)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidMonetaryLiteral](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidMonetaryLiteral{NumscriptInvalidMonetaryLiteral: &commonpb.NumscriptInvalidMonetaryLiteralDetails{Source: new(e.Source)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidNumberLiteral](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidNumberLiteral{NumscriptInvalidNumberLiteral: &commonpb.NumscriptInvalidNumberLiteralDetails{Source: new(e.Source)}}})
	}
	if e, ok := errors.AsType[numscriptlib.BadPortionParsingErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptBadPortion{NumscriptBadPortion: &commonpb.NumscriptBadPortionDetails{Source: new(e.Source)}}})
	}
	if e, ok := errors.AsType[numscriptlib.MismatchedCurrencyError](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCurrencyMismatch{NumscriptCurrencyMismatch: &commonpb.NumscriptCurrencyMismatchDetails{Expected: new(e.Expected), Got: new(e.Got)}}})
	}
	if e, ok := errors.AsType[numscriptlib.DivideByZero](err); ok {
		if e.Numerator != nil {
			return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptDivideByZeroWithNumerator{
				NumscriptDivideByZeroWithNumerator: &commonpb.NumscriptDivideByZeroWithNumeratorDetails{Numerator: new(e.Numerator.String())},
			}})
		}

		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptDivideByZero{
			NumscriptDivideByZero: &commonpb.NumscriptDivideByZeroDetails{},
		}})
	}
	if e, ok := errors.AsType[numscriptlib.TypeError](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptTypeError{NumscriptTypeError: &commonpb.NumscriptTypeErrorDetails{Expected: new(e.Expected)}}})
	}
	if e, ok := errors.AsType[numscriptlib.MetadataNotFound](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptScopedMetadataNotFound{NumscriptScopedMetadataNotFound: &commonpb.NumscriptScopedMetadataNotFoundDetails{Account: new(e.Account), Scope: new(e.Scope), Key: new(e.Key)}}})
	}
	if e, ok := errors.AsType[numscriptlib.NegativeBalanceError](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptScopedNegativeBalance{NumscriptScopedNegativeBalance: &commonpb.NumscriptScopedNegativeBalanceDetails{Account: new(e.Account), Scope: new(e.Scope), Asset: new(e.Asset), Amount: new(e.Amount.String())}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidAllotmentSum](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidAllotmentSum{NumscriptInvalidAllotmentSum: &commonpb.NumscriptInvalidAllotmentSumDetails{ActualSum: new(e.ActualSum.String())}}})
	}
	if e, ok := errors.AsType[numscriptlib.NegativePortion](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptNegativePortion{NumscriptNegativePortion: &commonpb.NumscriptNegativePortionDetails{Portion: new(e.Portion.String())}}})
	}
	if _, ok := errors.AsType[numscriptlib.InvalidRemainingAllotment](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidRemainingAllotment{NumscriptInvalidRemainingAllotment: &commonpb.NumscriptInvalidRemainingAllotmentDetails{}}})
	}
	if _, ok := errors.AsType[numscriptlib.InvalidAllotmentInSendAll](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidAllotmentInSendAll{NumscriptInvalidAllotmentInSendAll: &commonpb.NumscriptInvalidAllotmentInSendAllDetails{}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidUnboundedInSendAll](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidUnboundedSendAll{NumscriptInvalidUnboundedSendAll: &commonpb.NumscriptInvalidUnboundedSendAllDetails{Name: new(e.Name), Scope: new(e.Scope)}}})
	}
	if _, ok := errors.AsType[numscriptlib.InvalidUnboundedAddressInScalingAddress](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidUnboundedScalingAddress{NumscriptInvalidUnboundedScalingAddress: &commonpb.NumscriptInvalidUnboundedScalingAddressDetails{}}})
	}
	if _, ok := errors.AsType[numscriptlib.InvalidNestedMeta](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidNestedMeta{NumscriptInvalidNestedMeta: &commonpb.NumscriptInvalidNestedMetaDetails{}}})
	}
	if _, ok := errors.AsType[numscriptlib.CannotCastToString](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCannotCastToString{NumscriptCannotCastToString: &commonpb.NumscriptCannotCastToStringDetails{}}})
	}
	if e, ok := errors.AsType[numscriptlib.CannotCastScopedAccountToString](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCannotCastScopedAccount{NumscriptCannotCastScopedAccount: &commonpb.NumscriptCannotCastScopedAccountDetails{Account: new(e.Account), Scope: new(e.Scope)}}})
	}
	if e, ok := errors.AsType[numscriptlib.CannotStoreScopedAccountInMeta](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCannotStoreScopedAccount{NumscriptCannotStoreScopedAccount: &commonpb.NumscriptCannotStoreScopedAccountDetails{Account: new(e.Account), Scope: new(e.Scope)}}})
	}
	if e, ok := errors.AsType[numscriptlib.UnboundVariableErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptUnboundVariable{NumscriptUnboundVariable: &commonpb.NumscriptUnboundVariableDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.UnboundFunctionErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptUnboundFunction{NumscriptUnboundFunction: &commonpb.NumscriptUnboundFunctionDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.BadArityErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptBadArity{NumscriptBadArity: &commonpb.NumscriptBadArityDetails{ExpectedArity: new(strconv.Itoa(e.ExpectedArity)), GivenArguments: new(strconv.Itoa(e.GivenArguments))}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidTypeErr](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidType{NumscriptInvalidType: &commonpb.NumscriptInvalidTypeDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.ExperimentalFeature](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptExperimentalFeature{NumscriptExperimentalFeature: &commonpb.NumscriptExperimentalFeatureDetails{FlagName: new(e.FlagName)}}})
	}
	if e, ok := errors.AsType[numscriptlib.InvalidFeature](err); ok {
		return makeError(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptInvalidFeature{NumscriptInvalidFeature: &commonpb.NumscriptInvalidFeatureDetails{Feature: new(e.Feature)}}})
	}

	return nil
}

// SafeResolveDependencies wraps ParseResult.ResolveDependencies with a
// deferred recover and the shared error conversion. ResolveDependencies
// runs untrusted script analysis and can panic on adversarial input; both call
// sites (admission dependency discovery and — critically — the FSM apply-path
// stale-inputs re-resolution) must never let that panic escape, so the panic is
// converted into a Describable ErrNumscriptRuntime rather than crashing the
// request goroutine or the Raft apply loop. Library errors are mapped through
// the shared convertNumscriptError.
func SafeResolveDependencies(parsed numscriptlib.ParseResult, ctx context.Context, vars numscriptlib.VariablesMap, store numscriptlib.Store) (resolved numscriptlib.ResolvedDependencies, err domain.Describable) {
	defer func() {
		if panicErr := numscriptPanicToDescribable(recover()); panicErr != nil {
			resolved = numscriptlib.ResolvedDependencies{}
			err = panicErr
		}
	}()

	resolved, resolveErr := parsed.ResolveDependencies(ctx, vars, store)
	err = convertNumscriptError(resolveErr)

	return
}
