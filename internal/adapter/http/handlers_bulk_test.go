package http

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// bulkWriteBody is a single-element bulk payload whose action (CREATE_TRANSACTION)
// requires the ledger:WriteTransaction granular scope.
const bulkWriteBody = `[{"action":"CREATE_TRANSACTION","data":{"postings":[{"source":"world","destination":"bank","amount":100,"asset":"USD/2"}]}}]`

func TestHandleBulk_InvalidBody(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`not json`)
	r := newRequest(t, http.MethodPost, "/ledger1/bulk", body, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleBulk(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleBulk_MissingLedgerName(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`[]`)
	r := newRequest(t, http.MethodPost, "/bulk", body, map[string]string{
		"ledgerName": "",
	})

	srv.handleBulk(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleBulk_SizeLimitExceeded(t *testing.T) {
	t.Parallel()

	srv := newTestServerWithBulkLimit(t, NewMockBackend(gomock.NewController(t)), 1)

	// Two elements but limit is 1
	w := httptest.NewRecorder()
	body := strings.NewReader(`[
		{"action":"CREATE_TRANSACTION","data":{"postings":[{"source":"world","destination":"bank","amount":100,"asset":"USD/2"}]}},
		{"action":"CREATE_TRANSACTION","data":{"postings":[{"source":"world","destination":"bank","amount":100,"asset":"USD/2"}]}}
	]`)
	r := newRequest(t, http.MethodPost, "/ledger1/bulk", body, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleBulk(w, r)

	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
}

// TestHandleBulk_OrderSkippedSurfacesInResponse pins BOTH ends of the
// per-entry skip wiring for the bulk endpoint:
//
//   - JSON decode side: a top-level `skippableReasons` on the entry (NOT
//     nested inside data) is decoded onto BulkElement.SkippableReasons and
//     hoisted onto the LedgerApplyRequest the backend receives. The test
//     captures the request and asserts the list arrives untruncated.
//   - Response side: when the FSM matched a whitelisted business failure
//     and returned an OrderSkipped log, the bulk result's `data` carries
//     a structured OrderSkippedResponse (skipped/reason/code/facts) — not
//     the legacy null that dropped the correlator.
func TestHandleBulk_OrderSkippedSurfacesInResponse(t *testing.T) {
	t.Parallel()

	var received *servicepb.ApplyRequest

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			received = req

			return &domain.ApplyResult{Logs: []*commonpb.Log{
				{
					Payload: &commonpb.LogPayload{
						Type: &commonpb.LogPayload_Apply{
							Apply: &commonpb.ApplyLedgerLog{
								Log: &commonpb.LedgerLog{
									Id: 17,
									Data: &commonpb.LedgerLogPayload{
										Payload: &commonpb.LedgerLogPayload_OrderSkipped{
											OrderSkipped: &commonpb.OrderSkippedLog{

												Details: commonpb.MustFailureDetails("TRANSACTION_REFERENCE_CONFLICT", map[string]string{
													"reference":             "dup",
													"existingTransactionId": "42",
												}),
											},
										},
									},
								},
							},
						},
					},
				},
			}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	body := strings.NewReader(`[
		{"action":"CREATE_TRANSACTION","data":{"reference":"dup"},"skippableReasons":["TRANSACTION_REFERENCE_CONFLICT"]}
	]`)
	r := newRequest(t, http.MethodPost, "/ledger1/bulk", body, map[string]string{
		"ledgerName": "ledger1",
	})
	w := httptest.NewRecorder()

	srv.handleBulk(w, r)

	require.Equal(t, http.StatusOK, w.Code)

	// Request-side assertion: the per-entry opt-in must reach the backend
	// on the LedgerApplyRequest envelope (NOT on CreateTransactionPayload).
	require.NotNil(t, received, "backend must have been called")
	require.Len(t, received.GetUnsigned().GetRequests(), 1)
	require.Equal(t,
		[]commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT},
		received.GetUnsigned().GetRequests()[0].GetApply().GetSkippableReasons(),
	)

	resp := decodeResponse[bulkResponse](t, w)
	require.Len(t, resp.Data, 1)
	require.Equal(t, "CREATE_TRANSACTION", resp.Data[0].ResponseType)
	require.Equal(t, uint64(17), resp.Data[0].LogID)
	require.NotNil(t, resp.Data[0].Data)

	// Data is unmarshalled as a map[string]any (interface{} round-trip).
	skip, ok := resp.Data[0].Data.(map[string]any)
	require.True(t, ok, "Data must be the structured OrderSkippedResponse shape (got %T)", resp.Data[0].Data)
	require.Equal(t, true, skip["skipped"])
	require.Equal(t, "TRANSACTION_REFERENCE_CONFLICT", skip["reason"])
	require.Equal(t, "TRANSACTION_REFERENCE_CONFLICT", skip["code"])

	// Reason-specific correlator must round-trip through the bulk writer
	// so clients can act on the existing tx id without a follow-up GET.
	facts, ok := skip["facts"].(map[string]any)
	require.True(t, ok, "facts must round-trip as a nested object (got %T)", skip["facts"])
	require.Equal(t, "dup", facts["reference"])
	require.Equal(t, "42", facts["existingTransactionId"])
}

func TestHandleBulk_EmptyArray(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`[]`)
	r := newRequest(t, http.MethodPost, "/ledger1/bulk", body, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleBulk(w, r)

	require.Equal(t, http.StatusOK, w.Code)
}

func TestRunBulkAtomic_AllFail(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("atomic failure")
	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			return nil, expectedErr
		}).AnyTimes()
	srv := newTestServer(t, backend)

	requests := []*servicepb.Request{{}, {}}
	results := srv.runBulkAtomic(context.Background(), "", requests)

	require.Len(t, results, 2)

	for _, r := range results {
		require.ErrorIs(t, r.err, expectedErr)
	}
}

func TestRunBulkAtomic_Success(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			return &domain.ApplyResult{Logs: []*commonpb.Log{
				{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{Log: &commonpb.LedgerLog{Id: 1}}}}},
				{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{Log: &commonpb.LedgerLog{Id: 2}}}}},
			}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	requests := []*servicepb.Request{{}, {}}
	results := srv.runBulkAtomic(context.Background(), "", requests)

	require.Len(t, results, 2)

	for _, r := range results {
		require.NoError(t, r.err)
		require.NotNil(t, r.log)
	}
}

func TestRunBulkSequential_StopOnError(t *testing.T) {
	t.Parallel()

	callCount := 0
	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			callCount++
			if callCount == 1 {
				return nil, errors.New("first fails")
			}

			return &domain.ApplyResult{Logs: []*commonpb.Log{
				{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{Log: &commonpb.LedgerLog{}}}}},
			}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	requests := []*servicepb.Request{{}, {}, {}}
	keys := []string{"", "", ""}
	results := srv.runBulkSequential(context.Background(), requests, keys, false)

	require.Len(t, results, 3)
	require.Error(t, results[0].err)
	require.ErrorIs(t, results[1].err, context.Canceled)
	require.ErrorIs(t, results[2].err, context.Canceled)
}

func TestRunBulkSequential_ContinueOnFailure(t *testing.T) {
	t.Parallel()

	callCount := 0
	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			callCount++
			if callCount == 1 {
				return nil, errors.New("first fails")
			}

			return &domain.ApplyResult{Logs: []*commonpb.Log{
				{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{Log: &commonpb.LedgerLog{}}}}},
			}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	requests := []*servicepb.Request{{}, {}}
	keys := []string{"", ""}
	results := srv.runBulkSequential(context.Background(), requests, keys, true)

	require.Len(t, results, 2)
	require.Error(t, results[0].err)
	require.NoError(t, results[1].err)
}

// TestHandleBulk_AuthEnabled_NoToken_Unauthorized covers the unauthenticated
// write path: auth is enabled with the default mapping (no anonymous scopes),
// the request carries no bearer token, and a write element must be rejected with
// 401 before reaching the backend. The mock backend has no Apply expectation, so
// any call to it fails the test.
func TestHandleBulk_AuthEnabled_NoToken_Unauthorized(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	authCfg := internalauth.AuthConfig{
		Enabled:      true,
		ScopeMapping: internalauth.DefaultMapping("ledger"),
	}
	handler := NewHandler(logging.Testing(), backend, authCfg, version.Info{}, nil, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v3/ledger1/bulk", strings.NewReader(bulkWriteBody))

	handler.ServeHTTP(w, r)

	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Equal(t, "UNAUTHENTICATED", decodeResponse[bulkResponse](t, w).ErrorCode)
}

// TestHandleBulk_AuthDisabled_NoToken_Allowed is the control for the case above:
// with auth disabled the same no-token write must pass through to the backend.
func TestHandleBulk_AuthDisabled_NoToken_Allowed(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			return &domain.ApplyResult{Logs: []*commonpb.Log{
				{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{Transaction: &commonpb.Transaction{Id: 1}}}}}}}}},
			}}, nil
		}).Times(1)
	handler := NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v3/ledger1/bulk", strings.NewReader(bulkWriteBody))

	handler.ServeHTTP(w, r)

	require.Equal(t, http.StatusOK, w.Code)
}

// TestHandleBulk_NullElement_Rejected covers a JSON null entry in the bulk
// array: it must be rejected as a validation error naming its index, in every
// mode and before the auth scope check, without reaching the backend.
func TestHandleBulk_NullElement_Rejected(t *testing.T) {
	t.Parallel()

	const validElement = `{"action":"CREATE_TRANSACTION","data":{"postings":[{"source":"world","destination":"bank","amount":100,"asset":"USD/2"}]}}`

	for _, tc := range []struct {
		name        string
		body        string
		query       string
		authEnabled bool
		wantMessage string
	}{
		{name: "only null", body: `[null]`, wantMessage: "element 0 is null"},
		{name: "mixed", body: `[` + validElement + `,null]`, wantMessage: "element 1 is null"},
		{name: "only null atomic", body: `[null]`, query: "?atomic=true", wantMessage: "element 0 is null"},
		{name: "mixed atomic", body: `[` + validElement + `,null]`, query: "?atomic=true", wantMessage: "element 1 is null"},
		{name: "mixed continue on failure", body: `[` + validElement + `,null]`, query: "?continueOnFailure=true", wantMessage: "element 1 is null"},
		{name: "only null auth enabled", body: `[null]`, authEnabled: true, wantMessage: "element 0 is null"},
		{name: "mixed auth enabled", body: `[` + validElement + `,null]`, authEnabled: true, wantMessage: "element 1 is null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var authCfg internalauth.AuthConfig
			if tc.authEnabled {
				authCfg = internalauth.AuthConfig{
					Enabled:      true,
					ScopeMapping: internalauth.DefaultMapping("ledger"),
				}
			}
			handler := NewHandler(logging.Testing(), NewMockBackend(gomock.NewController(t)), authCfg, version.Info{}, nil, nil)

			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodPost, "/v3/ledger1/bulk"+tc.query, strings.NewReader(tc.body))

			handler.ServeHTTP(w, r)

			require.Equal(t, http.StatusBadRequest, w.Code)
			resp := decodeResponse[bulkResponse](t, w)
			require.Equal(t, "VALIDATION", resp.ErrorCode)
			require.Equal(t, tc.wantMessage, resp.ErrorMessage)
		})
	}
}
