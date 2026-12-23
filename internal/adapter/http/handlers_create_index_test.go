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

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestHandleCreateIndex_Success(t *testing.T) {
	t.Parallel()

	var capturedRequest *servicepb.Request

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			capturedRequest = req.GetUnsigned().GetRequests()[0]

			return &domain.ApplyResult{Logs: []*commonpb.Log{createIndexTestLog()}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"account:metadata:color","controllerId":"controller-uid"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len(`{"id":"account:metadata:color","controllerId":"controller-uid"}`))

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusCreated, w.Code)
	require.NotNil(t, capturedRequest)
	ci, ok := capturedRequest.GetType().(*servicepb.Request_CreateIndex)
	require.True(t, ok)
	require.Equal(t, "ledger1", ci.CreateIndex.GetLedger())
	require.Equal(t, "controller-uid", ci.CreateIndex.GetControllerId())
	meta := ci.CreateIndex.GetId().GetMetadata()
	require.NotNil(t, meta)
	require.Equal(t, "color", meta.GetKey())
	require.Equal(t, commonpb.TargetType_TARGET_TYPE_ACCOUNT, meta.GetTarget())

	// The 201 body must carry the canonical id under the standard data envelope
	// so REST clients can drive the follow-up GET/DELETE routes.
	resp := decodeResponse[BaseResponse[createIndexResult]](t, w)
	require.Equal(t, "account:metadata:color", resp.Data.ID)
}

func TestHandleCreateIndex_ResponseIDIsCanonicalized(t *testing.T) {
	t.Parallel()

	id := "transaction:timestamp"
	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			create := req.GetUnsigned().GetRequests()[0].GetCreateIndex()
			require.Equal(t, commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP, create.GetId().GetTxBuiltin())
			require.Equal(t, "ledger1", create.GetLedger())

			return &domain.ApplyResult{Logs: []*commonpb.Log{createIndexTestLog()}}, nil
		})
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"` + id + `"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusCreated, w.Code)
	resp := decodeResponse[BaseResponse[createIndexResult]](t, w)
	require.Equal(t, "transaction:timestamp", resp.Data.ID)
}

func TestHandleCreateIndex_MissingLedgerName(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"transaction:timestamp"}`)
	r := newRequest(t, http.MethodPost, "/indexes", body, map[string]string{"ledgerName": ""})

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleCreateIndex_InvalidBody(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`not json`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len("not json"))

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, w.Body.String(), "invalid request body")
}

func TestHandleCreateIndex_EmptyID(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":""}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len(`{"id":""}`))

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleCreateIndex_InvalidCanonical(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"bogus-prefix:foo"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len(`{"id":"bogus-prefix:foo"}`))

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleCreateIndex_IdempotencyKeyPropagated(t *testing.T) {
	t.Parallel()

	var capturedBatch *servicepb.ApplyBatch

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			capturedBatch = req.GetUnsigned()

			return &domain.ApplyResult{Logs: []*commonpb.Log{createIndexTestLog()}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"transaction:timestamp"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len(`{"id":"transaction:timestamp"}`))
	r.Header.Set("Idempotency-Key", "create-index-ik-1")

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusCreated, w.Code)
	require.NotNil(t, capturedBatch)
	require.Equal(t, "create-index-ik-1", capturedBatch.GetIdempotencyKey())
}

func TestHandleCreateIndex_BackendError(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			return nil, errors.New("apply failed")
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"transaction:timestamp"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len(`{"id":"transaction:timestamp"}`))

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusInternalServerError, w.Code)
}

func TestHandleCreateIndex_AlreadyExists(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).Return(nil,
		&domain.ErrIndexAlreadyExists{Index: "tx_builtin:TX_BUILTIN_INDEX_TIMESTAMP"})
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"transaction:timestamp"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusConflict, w.Code)
	require.JSONEq(t, `{"errorCode":"INDEX_ALREADY_EXISTS","errorMessage":"index already exists: index=\"tx_builtin:TX_BUILTIN_INDEX_TIMESTAMP\""}`, w.Body.String())
}

func createIndexTestLog() *commonpb.Log {
	return &commonpb.Log{
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
			Apply: &commonpb.ApplyLedgerLog{Log: &commonpb.LedgerLog{
				Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreateIndex{
					CreateIndex: &commonpb.CreatedIndexLog{},
				}},
			}},
		}},
	}
}

func TestHandleCreateIndex_Balance(t *testing.T) {
	t.Parallel()

	var capturedRequest *servicepb.Request

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().Apply(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
			capturedRequest = req.GetUnsigned().GetRequests()[0]

			return &domain.ApplyResult{Logs: []*commonpb.Log{createIndexTestLog()}}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	body := strings.NewReader(`{"id":"account:balance","controllerId":"controller-uid"}`)
	r := newRequest(t, http.MethodPost, "/ledger1/indexes", body, map[string]string{
		"ledgerName": "ledger1",
	})
	r.ContentLength = int64(len(`{"id":"account:balance","controllerId":"controller-uid"}`))

	srv.handleCreateIndex(w, r)

	require.Equal(t, http.StatusCreated, w.Code)
	require.NotNil(t, capturedRequest)
	ci, ok := capturedRequest.GetType().(*servicepb.Request_CreateIndex)
	require.True(t, ok)
	require.Equal(t, "ledger1", ci.CreateIndex.GetLedger())
	require.Equal(t, "controller-uid", ci.CreateIndex.GetControllerId())
	require.Equal(t, commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE, ci.CreateIndex.GetId().GetAccountBuiltin())

	// The 201 body must carry the canonical id under the standard data envelope
	// so REST clients can drive the follow-up GET/DELETE routes.
	resp := decodeResponse[BaseResponse[createIndexResult]](t, w)
	require.Equal(t, "account:balance", resp.Data.ID)
}
