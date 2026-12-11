package numscript

import (
	"errors"
	"fmt"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// mapCompilerError records compiler classifications without depending on
// diagnostic wording. Unknown compiler defects retain the public reason but
// are not frozen as audited script rejections.
func mapCompilerError(err error) domain.Describable {
	if denied, ok := errors.AsType[numscriptlib.CompilerDeniedFeature](err); ok {
		switch denied.FlagName {
		case "experimental-asset-scaling":
			return domain.ErrNumscriptScalingUnsupported
		case "experimental-scoped-function":
			return domain.ErrScopedBalanceUnsupported
		}
	}

	result := &domain.ErrNumscriptCompile{Detail: err.Error()}
	set := func(details *commonpb.FailureDetails) *domain.ErrNumscriptCompile {
		result.Details = details

		return result
	}
	if e, ok := errors.AsType[numscriptlib.CompilerTypeError](err); ok {
		switch kind := e.Kind.(type) {
		case numscriptlib.TypecheckTypeMismatch:
			return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileTypeMismatch{NumscriptCompileTypeMismatch: &commonpb.NumscriptCompileTypeMismatchDetails{Expected: new(kind.Expected), Got: new(kind.Got)}}})
		case numscriptlib.TypecheckUnboundVariable:
			return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileUnboundVariable{NumscriptCompileUnboundVariable: &commonpb.NumscriptCompileUnboundVariableDetails{Name: new(kind.Name), Type: new(kind.Type)}}})
		case numscriptlib.TypecheckInvalidType:
			return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileInvalidType{NumscriptCompileInvalidType: &commonpb.NumscriptCompileInvalidTypeDetails{Name: new(kind.Name)}}})
		case numscriptlib.TypecheckBadArity:
			return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileBadArity{NumscriptCompileBadArity: &commonpb.NumscriptCompileBadArityDetails{Expected: new(uint64(kind.Expected)), Actual: new(uint64(kind.Actual))}}}) // #nosec G115 -- The Numscript compiler supplies nonnegative arities as argument counts.
		case numscriptlib.TypecheckUnknownFunction:
			return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileUnknownFunction{NumscriptCompileUnknownFunction: &commonpb.NumscriptCompileUnknownFunctionDetails{Name: new(kind.Name), WrongContext: new(kind.WrongContext)}}})
		case numscriptlib.TypecheckDuplicateVariable:
			return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileDuplicateVariable{NumscriptCompileDuplicateVariable: &commonpb.NumscriptCompileDuplicateVariableDetails{Name: new(kind.Name)}}})
		}
	}
	if _, ok := errors.AsType[numscriptlib.CompilerInvalidUncappedSource](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileInvalidUncappedSource{NumscriptCompileInvalidUncappedSource: &commonpb.NumscriptCompileInvalidUncappedSourceDetails{}}})
	}
	if _, ok := errors.AsType[numscriptlib.CompilerDuplicateRemaining](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileDuplicateRemaining{NumscriptCompileDuplicateRemaining: &commonpb.NumscriptCompileDuplicateRemainingDetails{}}})
	}
	if _, ok := errors.AsType[numscriptlib.CompilerInvalidMetaPosition](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileInvalidMetaPosition{NumscriptCompileInvalidMetaPosition: &commonpb.NumscriptCompileInvalidMetaPositionDetails{}}})
	}
	if e, ok := errors.AsType[numscriptlib.CompilerCannotCastToString](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileCannotCastToString{NumscriptCompileCannotCastToString: &commonpb.NumscriptCompileCannotCastToStringDetails{Type: new(e.Type)}}})
	}
	if _, ok := errors.AsType[numscriptlib.CompilerCannotStoreScopedAccountInMeta](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileCannotStoreScopedAccount{NumscriptCompileCannotStoreScopedAccount: &commonpb.NumscriptCompileCannotStoreScopedAccountDetails{}}})
	}
	if e, ok := errors.AsType[numscriptlib.CompilerExperimentalFeature](err); ok {
		if e.FlagName == "experimental-asset-scaling" {
			return domain.ErrNumscriptScalingUnsupported
		}

		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileExperimentalFeature{NumscriptCompileExperimentalFeature: &commonpb.NumscriptCompileExperimentalFeatureDetails{FlagName: new(e.FlagName)}}})
	}
	if e, ok := errors.AsType[numscriptlib.CompilerInvalidFeature](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileInvalidFeature{NumscriptCompileInvalidFeature: &commonpb.NumscriptCompileInvalidFeatureDetails{Feature: new(e.Feature)}}})
	}
	if e, ok := errors.AsType[numscriptlib.CompilerFeatureNotImplemented](err); ok && e.Feature == "scaling" {
		return domain.ErrNumscriptScalingUnsupported
	}
	if _, ok := errors.AsType[numscriptlib.CompilerCapacityExceeded](err); ok {
		return domain.NewNumscriptCompileCapacityExceeded(err.Error())
	}
	if e, ok := errors.AsType[numscriptlib.CompilerMissingVariable](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileMissingVariable{NumscriptCompileMissingVariable: &commonpb.NumscriptCompileMissingVariableDetails{Name: new(e.Name)}}})
	}
	if e, ok := errors.AsType[numscriptlib.CompilerInvalidVariableValue](err); ok {
		return set(&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileInvalidVariableValue{NumscriptCompileInvalidVariableValue: &commonpb.NumscriptCompileInvalidVariableValueDetails{Name: new(e.Name), Type: new(e.Type)}}})
	}

	return domain.NewUnclassifiedNumscriptCompile(err.Error())
}

// panicError marks a Describable that originated from a recovered panic inside
// the numscript library (as opposed to a normal library-returned error). It
// behaves exactly like the ErrNumscriptRuntime it wraps for every external
// concern — same Error/Reason/Metadata, so the gRPC/HTTP mapping is unchanged —
// but IsPanic can recognise it so a caller that would otherwise soften a normal
// resolution error (e.g. the FSM apply path funnelling resolve errors to
// ErrStaleInputsResolution) can instead surface the panic loudly. A recovered
// panic is a "should not happen" (invariant #7): masking it as a retryable
// stale-inputs error would hide a real defect.
type panicError struct {
	*domain.ErrNumscriptRuntime
}

// Unwrap exposes the embedded ErrNumscriptRuntime so errors.As(err,
// **domain.ErrNumscriptRuntime) succeeds: a recovered panic must present
// externally as an ordinary ErrNumscriptRuntime (same Reason/Kind/mapping),
// while IsPanic keeps it internally distinguishable.
func (e panicError) Unwrap() error { return e.ErrNumscriptRuntime }

// IsPanic reports whether err was produced by a numscript-library panic that a
// Safe* wrapper recovered, rather than by a normal library-returned error.
func IsPanic(err error) bool {
	var pe panicError

	return errors.As(err, &pe)
}

// numscriptPanicToDescribable maps a value recovered from a panic inside the
// numscript library into a Describable panicError (which behaves as an
// ErrNumscriptRuntime). It returns nil when recovered is nil (no panic in
// flight). Callers invoke recover() themselves — directly inside their own
// deferred closure, as the Go runtime requires — and pass the result here so
// the panic→Describable conversion lives in one place (DRY) across every Safe*
// wrapper.
func numscriptPanicToDescribable(recovered any) domain.Describable {
	if recovered == nil {
		return nil
	}

	return panicError{&domain.ErrNumscriptRuntime{Detail: fmt.Sprintf("numscript panic: %v", recovered)}}
}
