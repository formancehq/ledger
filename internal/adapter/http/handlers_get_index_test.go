package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestHandleGetIndex_Success(t *testing.T) {
	t.Parallel()

	var capturedReq *servicepb.GetIndexRequest

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().GetIndex(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.GetIndexRequest) (*commonpb.Index, error) {
			capturedReq = req

			return &commonpb.Index{Ledger: req.GetLedger()}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/account:metadata:color", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "account:metadata:color",
	})

	srv.handleGetIndex(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	require.NotNil(t, capturedReq)
	require.Equal(t, "ledger1", capturedReq.GetLedger())
	require.Equal(t, "color", capturedReq.GetId().GetMetadata().GetKey())
	require.Equal(t, commonpb.TargetType_TARGET_TYPE_ACCOUNT, capturedReq.GetId().GetMetadata().GetTarget())
}

// TestHandleGetIndex_NamespacedMetadataKey pins the canonical-id unescape fix.
// A namespaced metadata key such as `formance.com/reviewed` contains a slash
// and a colon, which a client must percent-encode (`%2F`, `%3A`) so they don't
// split the chi route. chi routes on r.URL.RawPath and hands the still-escaped
// segment back via URLParam, so the handler must url.PathUnescape it before
// ParseName — otherwise ParseName sees the literal `%2F`/`%3A` and
// resolves the wrong key. This test injects the escaped form (what chi
// captures) and asserts the backend receives the decoded namespaced key.
func TestHandleGetIndex_NamespacedMetadataKey(t *testing.T) {
	t.Parallel()

	encoded := "account%3Ametadata%3Aformance.com%2Freviewed"
	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().GetIndex(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.GetIndexRequest) (*commonpb.Index, error) {
			require.Equal(t, "formance.com/reviewed", req.GetId().GetMetadata().GetKey())
			require.Equal(t, commonpb.TargetType_TARGET_TYPE_ACCOUNT, req.GetId().GetMetadata().GetTarget())

			return &commonpb.Index{Ledger: req.GetLedger()}, nil
		})
	handler := NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil)
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/v3/ledger1/indexes/"+encoded, nil)
	handler.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code)
}

func TestHandleGetIndex_NotFound(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().GetIndex(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.GetIndexRequest) (*commonpb.Index, error) {
			return nil, commonpb.NewNotFoundError("index not found")
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/transaction:timestamp", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "transaction:timestamp",
	})

	srv.handleGetIndex(w, r)

	require.Equal(t, http.StatusNotFound, w.Code)
}

func TestHandleGetIndex_MissingLedgerName(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/indexes/transaction:timestamp", nil, map[string]string{
		"ledgerName":  "",
		"canonicalId": "transaction:timestamp",
	})

	srv.handleGetIndex(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleGetIndex_InvalidCanonical(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/bogus", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "bogus",
	})

	srv.handleGetIndex(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleGetIndex_Balance(t *testing.T) {
	t.Parallel()

	var capturedReq *servicepb.GetIndexRequest

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().GetIndex(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.GetIndexRequest) (*commonpb.Index, error) {
			capturedReq = req

			return &commonpb.Index{Ledger: req.GetLedger()}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/account:balance", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "account:balance",
	})

	srv.handleGetIndex(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	require.NotNil(t, capturedReq)
	require.Equal(t, "ledger1", capturedReq.GetLedger())
	require.Equal(t, commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE, capturedReq.GetId().GetAccountBuiltin())
}
