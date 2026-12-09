package http

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestHTTPPublicInternalDetails(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		err     domain.Describable
		message string
	}{
		{"index", &domain.ErrIndexInconsistent{Index: "private-index", Detail: "reading /private/pebble: secret failure"}, "index is inconsistent"},
		{"coverage", &state.ErrCoverageMiss{Attribute: "private-attribute", CanonicalHex: "deadbeef", IDHex: "0102", RaftIndex: 42}, "preload coverage miss"},
	} {
		for _, wrapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/wrapped=%t", tc.name, wrapped), func(t *testing.T) {
				t.Parallel()
				var err error = tc.err
				if wrapped {
					err = fmt.Errorf("private wrapper: %w", &domain.BusinessError{Err: tc.err})
				}
				var logs bytes.Buffer
				ctx := logging.ContextWithLogger(context.Background(), logging.NewDefaultLogger(&logs, false, false, false))
				w := httptest.NewRecorder()
				handleError(w, httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx), err)
				require.Equal(t, http.StatusInternalServerError, w.Code)
				response := decodeResponse[ErrorResponse](t, w)
				require.Equal(t, tc.err.Reason(), response.ErrorCode)
				require.Equal(t, tc.message, response.ErrorMessage)
				require.Contains(t, logs.String(), tc.err.Error())
				require.Contains(t, logs.String(), "correlation_id")
			})
		}
	}
}

func TestHTTPInvalidCallerAttributionIsSanitized(t *testing.T) {
	t.Parallel()

	const detail = "principal from internal trust boundary"
	var logs bytes.Buffer
	ctx := logging.ContextWithLogger(context.Background(), logging.NewDefaultLogger(&logs, false, false, false))
	w := httptest.NewRecorder()
	handleError(w, httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx), &domain.ErrInvalidCallerAttribution{Detail: detail})

	require.Equal(t, http.StatusInternalServerError, w.Code)
	response := decodeResponse[ErrorResponse](t, w)
	require.Equal(t, "INTERNAL_ERROR", response.ErrorCode)
	require.NotContains(t, response.ErrorMessage, detail)
	require.Contains(t, logs.String(), detail)
}

func TestHTTPPublicDetailsPreserveOtherWrappedErrors(t *testing.T) {
	t.Parallel()
	err := fmt.Errorf("existing context: %w", &domain.BusinessError{Err: &domain.ErrLedgerNotFound{Name: "test"}})
	w := httptest.NewRecorder()
	handleError(w, httptest.NewRequest(http.MethodGet, "/", nil), err)
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Equal(t, "ledger not found: name=\"test\"", decodeResponse[ErrorResponse](t, w).ErrorMessage)
}

func TestHTTPPublicDetailsPreserveNumscriptDiagnostics(t *testing.T) {
	t.Parallel()
	err := fmt.Errorf("existing context: %w", &domain.BusinessError{Err: &domain.ErrNumscriptRuntime{Detail: "negative posting amount"}})
	w := httptest.NewRecorder()
	handleError(w, httptest.NewRequest(http.MethodPost, "/", nil), err)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	response := decodeResponse[ErrorResponse](t, w)
	require.Equal(t, domain.ErrReasonNumscriptRuntime, response.ErrorCode)
	require.Equal(t, "numscript runtime", response.ErrorMessage)
}

func TestHTTPNumscriptCompileCapacityDetails(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		resource string
		limit    uint64
		message  string
	}{
		{"string_registers", 255, `numscript compile capacity exceeded: limit="255", resource="string_registers"`},
		{"instructions", 65535, `numscript compile capacity exceeded: limit="65535", resource="instructions"`},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			t.Parallel()
			err := &domain.BusinessError{Err: &domain.ErrNumscriptCompile{
				Detail: "register bank overflow: private diagnostic",
				Details: &commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileCapacityExceeded{
					NumscriptCompileCapacityExceeded: &commonpb.NumscriptCompileCapacityExceededDetails{Resource: &tc.resource, Limit: &tc.limit},
				}},
			}}
			w := httptest.NewRecorder()
			handleError(w, httptest.NewRequest(http.MethodPost, "/", nil), err)
			require.Equal(t, http.StatusBadRequest, w.Code)
			response := decodeResponse[ErrorResponse](t, w)
			require.Equal(t, domain.ErrReasonNumscriptCompileError, response.ErrorCode)
			require.Equal(t, tc.message, response.ErrorMessage)
		})
	}
}
