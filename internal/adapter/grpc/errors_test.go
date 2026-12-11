package grpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/adapter/grpcerr"
	"github.com/formancehq/ledger/v3/internal/application/admission"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// testLogger is the silent logger used by convertToGRPCError tests.
func testLogger() logging.Logger { return logging.Testing() }

func TestCapabilityRejectionIsRetryableWithoutLeakingMembership(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{capabilities.ErrCapabilityUnsupported, capabilities.ErrActivationPending} {
		st := status.Convert(convertToGRPCError(fmt.Errorf("member 7 private state: %w", cause), testLogger()))
		require.Equal(t, codes.Unavailable, st.Code())
		require.NotContains(t, st.Message(), "member 7")
		info := extractErrorInfo(t, st)
		require.Equal(t, "CAPABILITY_UNAVAILABLE", info.GetReason())
	}
}

// TestHandlePanic_DoesNotLeakStackToClient pins the fix for #326.
// The recovery interceptor used to embed the raw panic value AND the
// full stack trace (with file paths, goroutine state) in the gRPC
// error message. handlePanic now returns a sanitized codes.Internal
// carrying only a correlation ID.
func TestHandlePanic_DoesNotLeakStackToClient(t *testing.T) {
	t.Parallel()

	const secretInternal = "panic message leaking /internal/path"
	stack := []byte("goroutine 1 [running]:\nmain.veryRevealingFunctionName(...)\n\t/build/ledger/internal/secret.go:42")
	var logs bytes.Buffer
	logger := logging.NewDefaultLogger(&logs, false, false, false)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	ctx, span := provider.Tracer("test").Start(context.Background(), "request")

	grpcErr := handlePanic(ctx, logger, secretInternal, stack)
	span.End()

	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.Internal, st.Code())
	require.NotContains(t, st.Message(), secretInternal,
		"raw panic value MUST NOT leak through to the client (#326)")
	require.NotContains(t, st.Message(), "goroutine",
		"stack trace MUST NOT leak through to the client (#326)")
	require.NotContains(t, st.Message(), "/build",
		"file paths MUST NOT leak through to the client (#326)")
	require.Contains(t, st.Message(), "correlation ID")
	require.Contains(t, logs.String(), span.SpanContext().TraceID().String())
	require.Contains(t, logs.String(), span.SpanContext().SpanID().String())

	ended := recorder.Ended()
	require.Len(t, ended, 1)
	require.NotEmpty(t, grpcSpanAttribute(ended[0], "correlation_id"))
	require.Empty(t, grpcSpanAttribute(ended[0], "panic.value"), "panic details use the exception semantic conventions")

	// The panic is the span's single OpenTelemetry exception event; the
	// raw value stays on the span, never in the client error.
	events := ended[0].Events()
	require.Len(t, events, 1)
	require.Equal(t, "exception", events[0].Name)
	require.ElementsMatch(t, []attribute.KeyValue{
		attribute.String("exception.type", "string"),
		attribute.String("exception.message", secretInternal),
		attribute.String("exception.stacktrace", string(stack)),
	}, events[0].Attributes)
}

func TestInvalidCallerAttributionHasNoPublicReasonOrDiagnostic(t *testing.T) {
	t.Parallel()

	err := &domain.ErrInvalidCallerAttribution{Detail: "principal from internal trust boundary"}
	st := status.Convert(convertToGRPCError(err, testLogger()))

	require.Equal(t, codes.Internal, st.Code())
	require.Equal(t, "internal error", st.Message())
	require.Empty(t, st.Details())
}

func TestBusinessErrorToGRPCStatus_LedgerAlreadyExists(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrLedgerAlreadyExists{Name: "my-ledger"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.AlreadyExists, st.Code())
	require.Contains(t, st.Message(), "my-ledger")

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonLedgerAlreadyExists, info.GetReason())
	require.Equal(t, errorDomain, info.GetDomain())
	require.Equal(t, "my-ledger", info.GetMetadata()["name"])
}

func TestBusinessErrorToGRPCStatus_IndexAlreadyExists(t *testing.T) {
	t.Parallel()

	const canonical = "metadata:TARGET_TYPE_ACCOUNT:category"
	st := businessErrorToGRPCStatus(&domain.BusinessError{Err: &domain.ErrIndexAlreadyExists{Index: canonical}})
	require.Equal(t, codes.AlreadyExists, st.Code())
	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonIndexAlreadyExists, info.GetReason())
	require.Equal(t, errorDomain, info.GetDomain())
	require.Equal(t, map[string]string{"index": canonical}, info.GetMetadata())

	remote := grpcerr.FromStatusError(st.Err())
	var describable interface{ Reason() string }
	require.ErrorAs(t, remote, &describable)
	require.Equal(t, domain.ErrReasonIndexAlreadyExists, describable.Reason())
	require.Equal(t, codes.AlreadyExists, status.Code(remote))
}

func TestBusinessErrorToGRPCStatus_SequenceExhausted(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrSequenceExhausted{
		Counter: domain.SequenceCounterTransactionID,
	}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.ResourceExhausted, st.Code())
	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonSequenceExhausted, info.GetReason())
	require.Equal(t, "transactionId", info.GetMetadata()["counter"])
}

func TestBusinessErrorToGRPCStatus_LedgerNotFound(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrLedgerNotFound{Name: "missing-ledger"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.NotFound, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonLedgerNotFound, info.GetReason())
	require.Equal(t, "missing-ledger", info.GetMetadata()["name"])
}

func TestBusinessErrorToGRPCStatus_IdempotencyKeyConflict(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrIdempotencyKeyConflict{Key: "ik-123"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.AlreadyExists, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonIdempotencyKeyConflict, info.GetReason())
	require.Equal(t, "ik-123", info.GetMetadata()["key"])
}

func TestBusinessErrorToGRPCStatus_TransactionReferenceConflict(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrTransactionReferenceConflict{
		Ledger:    "test",
		Reference: "ref-001",
	}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.AlreadyExists, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonTransactionReferenceConflict, info.GetReason())
	require.Equal(t, "test", info.GetMetadata()["ledger"])
	require.Equal(t, "ref-001", info.GetMetadata()["reference"])
}

func TestBusinessErrorToGRPCStatus_TransactionReferenceNotFound(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrTransactionReferenceNotFound{Reference: "invoice:42"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.NotFound, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonTransactionReferenceNotFound, info.GetReason())
	require.Equal(t, "invoice:42", info.GetMetadata()["reference"])
}

func TestBusinessErrorToGRPCStatus_TransactionNotFound(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrTransactionNotFound{TransactionID: 999}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.NotFound, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonTransactionNotFound, info.GetReason())
	require.Equal(t, "999", info.GetMetadata()["transactionId"])
}

func TestBusinessErrorToGRPCStatus_TransactionAlreadyReverted(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrTransactionAlreadyReverted{TransactionID: 42}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.FailedPrecondition, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonTransactionAlreadyReverted, info.GetReason())
	require.Equal(t, "42", info.GetMetadata()["transactionId"])
}

func TestBusinessErrorToGRPCStatus_InsufficientFunds(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrInsufficientFunds{
		Account:    "user:001",
		Asset:      "USD",
		Amount:     "1000",
		Balance:    "500",
		ColorKnown: true,
	}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.FailedPrecondition, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonInsufficientFunds, info.GetReason())
	require.Equal(t, "user:001", info.GetMetadata()["account"])
	require.Equal(t, "USD", info.GetMetadata()["asset"])
	require.Equal(t, "1000", info.GetMetadata()["amount"])
	require.Equal(t, "500", info.GetMetadata()["balance"])
}

func TestBusinessErrorToGRPCStatus_BalanceNotPreloaded(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrBalanceNotPreloaded{
		Account: "user:003",
		Asset:   "BTC",
	}}
	st := businessErrorToGRPCStatus(bizErr)

	// Unavailable, not FailedPrecondition: a preload miss is a transient
	// server-side gap the caller should retry, not a precondition they failed.
	require.Equal(t, codes.Unavailable, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonBalanceNotPreloaded, info.GetReason())
	require.Equal(t, "user:003", info.GetMetadata()["account"])
	require.Equal(t, "BTC", info.GetMetadata()["asset"])
}

func TestBusinessErrorToGRPCStatus_NumscriptParseError(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrNumscriptParse{Details: "unexpected token at line 3"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.InvalidArgument, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonNumscriptParseError, info.GetReason())
	require.Empty(t, info.GetMetadata())
}

// A metadata-limit violation must reach the client as InvalidArgument, never as
// ResourceExhausted: the caller has to send less metadata, and a retryable code
// would make client retry policies re-drive a permanent rejection. The
// dimension/limit/actual metadata lets a caller tell "too many entries" from
// "one value too large" without parsing the message.
func TestBusinessErrorToGRPCStatus_MetadataLimitExceeded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		dimension string
	}{
		{"entry count", domain.MetadataLimitDimensionEntries},
		{"key size", domain.MetadataLimitDimensionKey},
		{"value size", domain.MetadataLimitDimensionValue},
		{"per-entity total", domain.MetadataLimitDimensionEntity},
		{"per-command total", domain.MetadataLimitDimensionCommand},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bizErr := &domain.BusinessError{Err: &domain.ErrMetadataLimitExceeded{
				Dimension: tt.dimension,
				Limit:     128,
				Actual:    129,
			}}
			st := businessErrorToGRPCStatus(bizErr)

			require.Equal(t, codes.InvalidArgument, st.Code())

			info := extractErrorInfo(t, st)
			require.Equal(t, domain.ErrReasonMetadataLimitExceeded, info.GetReason())
			require.Equal(t, errorDomain, info.GetDomain())
			require.Equal(t, tt.dimension, info.GetMetadata()["dimension"])
			require.Equal(t, "128", info.GetMetadata()["limit"])
			require.Equal(t, "129", info.GetMetadata()["actual"])
		})
	}
}

func TestBusinessErrorToGRPCStatus_FilterCompilationError(t *testing.T) {
	t.Parallel()

	// Two flavors of filter-compile error must both reach the client as
	// InvalidArgument so callers can fix their request: schema-type mismatch
	// (covers tests/e2e/business/filter_schema_validation_test.go) and
	// prepared-query parameter parse (covers prepared_queries_test.go).
	tests := []struct {
		name   string
		detail string
	}{
		{
			name:   "schema type mismatch",
			detail: `field "age" is declared as METADATA_TYPE_INT64, cannot use string condition`,
		},
		{
			name:   "parameter parse",
			detail: `parameter "min": cannot parse "not-a-number" as int64: strconv.ParseInt: parsing "not-a-number": invalid syntax`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bizErr := &domain.BusinessError{Err: &domain.ErrFilterCompilation{Detail: tt.detail}}
			st := businessErrorToGRPCStatus(bizErr)

			require.Equal(t, codes.InvalidArgument, st.Code())
			require.Equal(t, "filter compilation error", st.Message())

			info := extractErrorInfo(t, st)
			require.Equal(t, domain.ErrReasonFilterCompilation, info.GetReason())
			require.Equal(t, errorDomain, info.GetDomain())
			require.NotContains(t, info.GetMetadata(), "detail")
		})
	}
}

func TestBusinessErrorToGRPCStatus_ValidationErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  domain.Describable
	}{
		{"target required", domain.ErrTargetRequired},
		{"metadata key required", domain.ErrMetadataKeyRequired},
		{"script required", domain.ErrScriptRequired},
		{"transaction target missing", domain.ErrTransactionTargetMissing},
		{"ledger name required", domain.ErrLedgerNameRequired},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bizErr := &domain.BusinessError{Err: tt.err}
			st := businessErrorToGRPCStatus(bizErr)

			require.Equal(t, codes.InvalidArgument, st.Code())

			info := extractErrorInfo(t, st)
			require.Equal(t, domain.ErrReasonValidation, info.GetReason())
			require.Equal(t, errorDomain, info.GetDomain())
		})
	}
}

func TestBusinessErrorToGRPCStatus_NumscriptDependencyDiscoveryFailed(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{
		Err: &domain.ErrDependencyDiscoveryFailed{Cause: errors.New("non-deterministic script")},
	}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.InvalidArgument, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonValidation, info.GetReason())
	require.NotContains(t, info.GetMetadata(), "details")
	require.Equal(t, "dependency discovery failed", st.Message())
}

func TestBusinessErrorToGRPCStatus_NumscriptDependencyDiscoveryFailedWithParseCause(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{
		Err: &domain.ErrDependencyDiscoveryFailed{Cause: &domain.ErrNumscriptParse{Details: "syntax error"}},
	}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.InvalidArgument, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonNumscriptParseError, info.GetReason())
	require.NotContains(t, info.GetMetadata(), "details")
	require.Equal(t, "numscript parse error", st.Message())
}

func TestBusinessErrorToGRPCStatus_SinkAlreadyExists(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrSinkAlreadyExists{Name: "my-sink"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.AlreadyExists, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonSinkAlreadyExists, info.GetReason())
	require.Equal(t, "my-sink", info.GetMetadata()["name"])
}

func TestBusinessErrorToGRPCStatus_SinkNotFound(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrSinkNotFound{Name: "missing-sink"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.NotFound, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonSinkNotFound, info.GetReason())
	require.Equal(t, "missing-sink", info.GetMetadata()["name"])
}

func TestBusinessErrorToGRPCStatus_SinkControllerMismatch(t *testing.T) {
	t.Parallel()

	st := businessErrorToGRPCStatus(&domain.BusinessError{Err: &domain.ErrSinkControllerMismatch{
		Name: "my-sink", ControllerID: "uid-1",
	}})
	require.Equal(t, codes.FailedPrecondition, st.Code())
	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonSinkControllerMismatch, info.GetReason())
	require.Equal(t, "my-sink", info.GetMetadata()["name"])
	require.Equal(t, "uid-1", info.GetMetadata()["controllerId"])
}

func TestBusinessErrorToGRPCStatus_MetadataNotFound(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrMetadataNotFound{Target: "account:foo", Key: "role"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.NotFound, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonMetadataNotFound, info.GetReason())
	require.Equal(t, "account:foo", info.GetMetadata()["target"])
	require.Equal(t, "role", info.GetMetadata()["key"])
}

func TestBusinessErrorToGRPCStatus_MetadataFieldNotInSchema(t *testing.T) {
	t.Parallel()

	// CreateIndex on an undeclared field is a caller precondition error, not an
	// internal fault — must be FailedPrecondition, not the Internal default.
	bizErr := &domain.BusinessError{Err: &domain.ErrMetadataFieldNotInSchema{
		Target: "TARGET_TYPE_ACCOUNT",
		Key:    "idx-key-33",
	}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.FailedPrecondition, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonMetadataFieldNotInSchema, info.GetReason())
	require.Equal(t, "TARGET_TYPE_ACCOUNT", info.GetMetadata()["target"])
	require.Equal(t, "idx-key-33", info.GetMetadata()["key"])
}

func TestBusinessErrorToGRPCStatus_MaintenanceMode(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: domain.ErrMaintenanceMode}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.Unavailable, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonMaintenanceMode, info.GetReason())
}

func TestBusinessErrorToGRPCStatus_InvalidCronExpression(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrInvalidCronExpression{
		Expression: "* * * *",
		Details:    "expected 5 fields",
	}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.InvalidArgument, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonInvalidCronExpression, info.GetReason())
	require.Equal(t, "* * * *", info.GetMetadata()["expression"])
	require.NotContains(t, info.GetMetadata(), "details")
}

func TestBusinessErrorToGRPCStatus_AccountNotMatchingType(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrAccountNotMatchingType{Address: "invalid:addr:here"}}
	st := businessErrorToGRPCStatus(bizErr)

	require.Equal(t, codes.FailedPrecondition, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonAccountNotMatchingType, info.GetReason())
	require.Equal(t, errorDomain, info.GetDomain())
	require.Equal(t, "invalid:addr:here", info.GetMetadata()["address"])
}

func TestConvertToGRPCError_BusinessError(t *testing.T) {
	t.Parallel()

	bizErr := &domain.BusinessError{Err: &domain.ErrLedgerNotFound{Name: "test"}}
	grpcErr := convertToGRPCError(bizErr, testLogger())

	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.NotFound, st.Code())
}

func TestConvertToGRPCError_MirrorNotCaughtUp(t *testing.T) {
	t.Parallel()
	err := &domain.ErrMirrorNotCaughtUp{Name: "m1", Cursor: 0, Head: 20}
	encoded := convertToGRPCError(err, testLogger())
	st := status.Convert(encoded)
	require.Equal(t, codes.FailedPrecondition, st.Code())
	require.Contains(t, st.Message(), "mirror not caught up")
	require.Len(t, st.Details(), 1)
	info, ok := st.Details()[0].(*errdetails.ErrorInfo)
	require.True(t, ok)
	require.Equal(t, domain.ErrReasonMirrorNotCaughtUp, info.GetReason())
	require.Equal(t, errorDomain, info.GetDomain())
	require.Equal(t, map[string]string{"name": "m1", "cursor": "0", "sourceLogCount": "20", "syncError": "false"}, info.GetMetadata())
	forwarded := grpcerr.FromStatusError(encoded)
	classification, ok := errors.AsType[domain.Classifiable](forwarded)
	require.True(t, ok, "forwarding must preserve the precondition kind")
	require.Equal(t, domain.KindPrecondition, classification.Kind())
	require.Equal(t, codes.FailedPrecondition, status.Code(forwarded))
}

func TestConvertToGRPCError_InactiveCapability(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		err    error
		code   codes.Code
		reason string
		kind   domain.ErrorKind
	}{
		{"unsupported", capabilities.ErrCapabilityUnsupported, codes.Unavailable, "CAPABILITY_UNAVAILABLE", domain.KindUnavailable},
		{"activation pending", capabilities.ErrActivationPending, codes.Unavailable, "CAPABILITY_UNAVAILABLE", domain.KindUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			encoded := convertToGRPCError(fmt.Errorf("mirror promotion: %w", tc.err), testLogger())
			st := status.Convert(encoded)
			require.Equal(t, tc.code, st.Code())
			require.Equal(t, "required capability is unavailable during cluster upgrade", st.Message())
			require.Len(t, st.Details(), 1)
			info, ok := st.Details()[0].(*errdetails.ErrorInfo)
			require.True(t, ok)
			require.Equal(t, tc.reason, info.GetReason())
			require.Equal(t, errorDomain, info.GetDomain())

			forwarded := grpcerr.FromStatusError(encoded)
			classification, ok := errors.AsType[domain.Classifiable](forwarded)
			require.True(t, ok)
			require.Equal(t, tc.kind, classification.Kind())
		})
	}
}

// TestConvertToGRPCError_UnknownErrorIsSanitized pins the fix for #326.
// Unmapped errors used to be returned verbatim, leaking internal error
// strings (Pebble messages, file paths, invariant text) to API clients.
// The default branch now returns a generic codes.Unknown with a
// correlation ID, and logs the raw error server-side.
func TestConvertToGRPCError_UnknownErrorIsSanitized(t *testing.T) {
	t.Parallel()

	const secretInternalDetail = "pebble: block /var/lib/ledger/db/000123.sst checksum mismatch" // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
	err := errors.New(secretInternalDetail)

	grpcErr := convertToGRPCError(err, testLogger())

	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.Unknown, st.Code())
	require.NotContains(t, st.Message(), secretInternalDetail,
		"raw internal error string MUST NOT leak through to the client (#326)")
	require.Contains(t, st.Message(), "correlation ID")
}

func TestErrorConversionInterceptorsRecordCorrelatedDiagnostics(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
	}{
		{name: "unknown", err: errors.New("unknown storage failure"), wantCode: codes.Unknown},
		{name: "kind internal", err: &domain.ErrInvalidExecutionPlan{Reason_: "secret structural detail"}, wantCode: codes.Internal},
	}

	transports := []struct {
		name string
		run  func(context.Context, logging.Logger, error) error
	}{
		{
			name: "unary",
			run: func(ctx context.Context, logger logging.Logger, injected error) error {
				_, err := errorConversionInterceptor(logger)(ctx, nil, &ggrpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
					func(context.Context, any) (any, error) { return nil, injected })

				return err
			},
		},
		{
			name: "stream",
			run: func(ctx context.Context, logger logging.Logger, injected error) error {
				stream := &loggerServerStream{ctx: ctx}

				return errorConversionStreamInterceptor(logger)(nil, stream, &ggrpc.StreamServerInfo{FullMethod: "/test.Service/Stream"},
					func(any, ggrpc.ServerStream) error { return injected })
			},
		},
	}

	for _, tt := range tests {
		for _, transport := range transports {
			t.Run(tt.name+"/"+transport.name, func(t *testing.T) {
				var logs bytes.Buffer
				logger := logging.NewDefaultLogger(&logs, false, false, false)
				recorder := tracetest.NewSpanRecorder()
				provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
				t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

				ctx, span := provider.Tracer("test").Start(context.Background(), "request")
				grpcErr := transport.run(ctx, logger, tt.err)
				span.End()

				st, ok := status.FromError(grpcErr)
				require.True(t, ok)
				require.Equal(t, tt.wantCode, st.Code())
				if tt.wantCode == codes.Internal {
					require.Equal(t, "invalid execution plan", st.Message())
				}

				require.Contains(t, logs.String(), tt.err.Error())
				require.Contains(t, logs.String(), span.SpanContext().TraceID().String())
				require.Contains(t, logs.String(), span.SpanContext().SpanID().String())

				ended := recorder.Ended()
				require.Len(t, ended, 1)
				require.NotEmpty(t, grpcSpanAttribute(ended[0], "correlation_id"))
				require.NotEmpty(t, ended[0].Events())
			})
		}
	}
}

func TestErrorConversionInterceptorOmitsTraceFieldsForNonRecordingSpan(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	logger := logging.NewDefaultLogger(&logs, false, false, false)
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1},
		SpanID:  trace.SpanID{2},
		Remote:  true,
	})
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), spanContext)

	_, err := errorConversionInterceptor(logger)(ctx, nil, &ggrpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
		func(context.Context, any) (any, error) { return nil, errors.New("boom") })

	require.Equal(t, codes.Unknown, status.Code(err))
	require.Contains(t, logs.String(), "correlation_id")
	require.NotContains(t, logs.String(), "trace_id")
	require.NotContains(t, logs.String(), "span_id")
}

func TestErrorConversionInterceptorPreservesSequenceExhausted(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	logger := logging.NewDefaultLogger(&logs, false, false, false)
	_, err := errorConversionInterceptor(logger)(context.Background(), nil,
		&ggrpc.UnaryServerInfo{FullMethod: "/test.Service/Method"},
		func(context.Context, any) (any, error) {
			return nil, &domain.ErrSequenceExhausted{Counter: domain.SequenceCounterLog}
		})

	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Empty(t, logs.String())
}

func grpcSpanAttribute(span sdktrace.ReadOnlySpan, key string) string {
	for _, attr := range span.Attributes() {
		if string(attr.Key) == key {
			return attr.Value.AsString()
		}
	}

	return ""
}

// TestConvertToGRPCError_BareValidationSentinels pins EN-1253: request
// validation sentinels returned raw (not wrapped in BusinessError) by the
// bucket-service handlers must surface as codes.InvalidArgument, not the
// codes.Unknown of the default sanitizer. These are the exact sentinels the
// server_bucket.go guards now return for empty ledger name, empty envelope
// list, and empty metadata key.
func TestConvertToGRPCError_BareValidationSentinels(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{"ledger name required", domain.ErrLedgerNameRequired},
		{"metadata key required", domain.ErrMetadataKeyRequired},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			grpcErr := convertToGRPCError(tt.err, testLogger())

			st, ok := status.FromError(grpcErr)
			require.True(t, ok)
			require.Equal(t, codes.InvalidArgument, st.Code())
			message, _, _ := domain.PublicErrorDetails(func() domain.Describable {
				var target domain.Describable
				_ = errors.As(tt.err, &target)

				return target
			}())
			require.Equal(t, message, st.Message())

			info := extractErrorInfo(t, st)
			require.Equal(t, domain.ErrReasonValidation, info.GetReason())
			require.Equal(t, errorDomain, info.GetDomain())
		})
	}
}

// TestConvertToGRPCError_TransportGuardHasNoReason is the counterpart for the
// guards whose vocabulary is gRPC-specific. They classify themselves as
// validation failures and stop there: the caller gets InvalidArgument with the
// guard's message and no ErrorInfo, because a transport guard names no business
// outcome a client could branch on.
func TestConvertToGRPCError_TransportGuardHasNoReason(t *testing.T) {
	t.Parallel()

	st, ok := status.FromError(convertToGRPCError(errEnvelopesRequired, testLogger()))
	require.True(t, ok)
	require.Equal(t, codes.InvalidArgument, st.Code())
	require.Equal(t, "invalid request", st.Message())
	require.Empty(t, st.Details(), "a Classifiable ships no ErrorInfo")

	_, describable := any(errEnvelopesRequired).(domain.Describable)
	require.False(t, describable,
		"the envelope guard must not declare a reason: it would be a wire contract with no business meaning")
}

// TestConvertToGRPCError_BackupInProgress pins the mapping of the
// FSM's backup busy-destination sentinel to a stable retry code. Before
// the fix, the cluster handlers wrapped state.ErrBackupInProgress in a
// plain fmt.Errorf — convertToGRPCError had no mapping, fell through to
// the default sanitizer, and clients got codes.Unknown for a perfectly
// normal "another backup is running" condition. Now the sentinel
// surfaces as FailedPrecondition both raw and wrapped.
func TestConvertToGRPCError_BackupInProgress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{"in-progress raw", state.ErrBackupInProgress},
		{"in-progress wrapped", fmt.Errorf("backup already in progress for this destination: %w", state.ErrBackupInProgress)},
		{"jobID collision raw", state.ErrBackupJobIDCollision},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			grpcErr := convertToGRPCError(tt.err, testLogger())
			st, ok := status.FromError(grpcErr)
			require.True(t, ok)
			require.Equal(t, codes.FailedPrecondition, st.Code(),
				"backup-busy sentinels must surface as FailedPrecondition, not %v", st.Code())
		})
	}
}

// TestConvertToGRPCError_NodeNotReachable pins EN-1416: when the forwarder
// fails to resolve a peer (conn-pool entry missing during a partition or
// pod restart), the error must surface as codes.Unavailable so client
// retry logic and the antithesis IsTransient predicate cover it the same
// way as the other peer-transport transients. Before the fix the bare
// fmt.Errorf("node N not reachable") fell through to the codes.Unknown
// sanitizer and looked like a permanent server bug.
func TestConvertToGRPCError_NodeNotReachable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{"sentinel raw", ErrNodeNotReachable},
		{"wrapped from resolve", fmt.Errorf("%w: node 3", ErrNodeNotReachable)},
		{"wrapped twice", fmt.Errorf("forward: %w", fmt.Errorf("%w: node 7", ErrNodeNotReachable))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			grpcErr := convertToGRPCError(tt.err, testLogger())
			st, ok := status.FromError(grpcErr)
			require.True(t, ok)
			require.Equal(t, codes.Unavailable, st.Code(),
				"ErrNodeNotReachable must surface as Unavailable, not %v", st.Code())
		})
	}
}

// TestConvertToGRPCError_CheckpointNotReady pins EN-1460: a read that targets a
// query checkpoint whose read index has not been materialized yet (async
// index-builder work, or a follower node lagging) must surface as a typed,
// retryable codes.Unavailable with reason CHECKPOINT_NOT_READY — never the
// opaque, non-retryable codes.Unknown of the default sanitizer. Covers both the
// raw sentinel and the wrapped form the read handlers may return.
func TestConvertToGRPCError_CheckpointNotReady(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{"raw", &domain.ErrCheckpointNotReady{CheckpointID: 27}},
		{"wrapped", fmt.Errorf("serving read: %w", &domain.ErrCheckpointNotReady{CheckpointID: 27})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			grpcErr := convertToGRPCError(tt.err, testLogger())
			st, ok := status.FromError(grpcErr)
			require.True(t, ok)
			require.Equal(t, codes.Unavailable, st.Code(),
				"checkpoint-not-ready must surface as Unavailable, not %v", st.Code())
			require.NotContains(t, st.Message(), "correlation ID",
				"must not fall through to the opaque Unknown sanitizer")

			info := extractErrorInfo(t, st)
			require.Equal(t, domain.ErrReasonCheckpointNotReady, info.GetReason())
			require.Equal(t, "27", info.GetMetadata()["checkpointId"])
		})
	}
}

func TestConvertToGRPCError_MissingSignature(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(signing.ErrMissingSignature, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.Unauthenticated, st.Code())
}

func TestConvertToGRPCError_InvalidSignature(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(signing.ErrInvalidSignature, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.PermissionDenied, st.Code())
}

func TestConvertToGRPCError_UnknownKeyID(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(signing.ErrUnknownKeyID, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.PermissionDenied, st.Code())
}

func TestConvertToGRPCError_SigningAlgorithm(t *testing.T) {
	t.Parallel()
	require.Equal(t, codes.PermissionDenied, status.Code(convertToGRPCError(signing.ErrKeyAlgorithmMismatch, testLogger())))
	require.Equal(t, codes.FailedPrecondition, status.Code(convertToGRPCError(signing.ErrUnsupportedAlgorithm, testLogger())))
}

func TestConvertToGRPCError_MaintenanceMode(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(admission.ErrMaintenanceMode, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.Unavailable, st.Code())
}

func TestConvertToGRPCError_NoLeader(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(commonpb.ErrNoLeader, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.Unavailable, st.Code())
}

func TestConvertToGRPCError_LeadershipLost(t *testing.T) {
	t.Parallel()

	// Truncated by a later term => did not commit => retryable. Surfaces wrapped
	// as "applying raft requests: %w" from the controller, so cover that too.
	for _, err := range []error{
		node.ErrLeadershipLost,
		fmt.Errorf("applying raft requests: %w", node.ErrLeadershipLost),
	} {
		grpcErr := convertToGRPCError(err, testLogger())
		st, ok := status.FromError(grpcErr)
		require.True(t, ok)
		require.Equal(t, codes.Unavailable, st.Code())
	}
}

func TestConvertToGRPCError_NotFoundError(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(commonpb.NewNotFoundError("ledger %s not found", "test"), testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.NotFound, st.Code())
}

func TestConvertToGRPCError_AuditDisabled(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(domain.ErrAuditDisabled, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.FailedPrecondition, st.Code())
}

func TestConvertToGRPCError_WritesBlockedDiskFull(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(domain.ErrWritesBlockedDiskFull, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.ResourceExhausted, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonWritesBlockedDiskFull, info.GetReason())
	require.Equal(t, errorDomain, info.GetDomain())
}

func TestConvertToGRPCError_WritesBlockedClockSkew(t *testing.T) {
	t.Parallel()

	grpcErr := convertToGRPCError(domain.ErrWritesBlockedClockSkew, testLogger())
	st, ok := status.FromError(grpcErr)
	require.True(t, ok)
	require.Equal(t, codes.Unavailable, st.Code())

	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonWritesBlockedClockSkew, info.GetReason())
	require.Equal(t, errorDomain, info.GetDomain())
}

func TestConvertToGRPCError_RaftTransientErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
	}{
		{"proposal dropped", raft.ErrProposalDropped},
		{"raft stopped", raft.ErrStopped},
		{"not leader", node.ErrNotLeader},
		{"node syncing", node.ErrNodeSyncing},
		{"context deadline exceeded", context.DeadlineExceeded},
		{"context canceled", context.Canceled},
		{"wrapped deadline exceeded", fmt.Errorf("applying raft requests: %w", context.DeadlineExceeded)},
		{"wrapped proposal dropped", fmt.Errorf("applying raft requests: %w", raft.ErrProposalDropped)},
		{"wrapped raft stopped", fmt.Errorf("applying raft requests: %w", raft.ErrStopped)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			grpcErr := convertToGRPCError(tt.err, testLogger())
			st, ok := status.FromError(grpcErr)
			require.True(t, ok)
			require.Equal(t, codes.Unavailable, st.Code())
		})
	}
}

func TestConvertToGRPCError_AlreadyGRPCStatus(t *testing.T) {
	t.Parallel()

	original := status.Error(codes.Internal, "already grpc")
	grpcErr := convertToGRPCError(original, testLogger())
	require.Equal(t, original, grpcErr)
}

func TestKindResourceExhaustedMapsToGRPC(t *testing.T) {
	t.Parallel()
	require.Equal(t, codes.ResourceExhausted, grpcerr.CodeForKind(domain.KindResourceExhausted))
}

// extractErrorInfo extracts the ErrorInfo detail from a gRPC status.
func extractErrorInfo(t *testing.T, st *status.Status) *errdetails.ErrorInfo {
	t.Helper()

	details := st.Details()
	require.NotEmpty(t, details, "expected status to have details")

	for _, detail := range details {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info
		}
	}

	t.Fatal("no ErrorInfo found in status details")

	return nil
}
