package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestHandleGetIndexEntryStatus_Success(t *testing.T) {
	t.Parallel()

	var capturedReq *servicepb.GetIndexEntryStatusRequest

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().GetIndexEntryStatus(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.GetIndexEntryStatusRequest) (*servicepb.IndexEntry, error) {
			capturedReq = req

			return &servicepb.IndexEntry{Ledger: req.GetLedger(), CurrentVersion: 3}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/account:metadata:color/status", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "account:metadata:color",
	})

	srv.handleGetIndexEntryStatus(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	require.NotNil(t, capturedReq)
	require.Equal(t, "ledger1", capturedReq.GetLedger())
	require.Equal(t, "color", capturedReq.GetId().GetMetadata().GetKey())
}

func TestHandleGetIndexEntryStatus_NotFound(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().GetIndexEntryStatus(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.GetIndexEntryStatusRequest) (*servicepb.IndexEntry, error) {
			return nil, commonpb.NewNotFoundError("not found")
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/transaction:timestamp/status", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "transaction:timestamp",
	})

	srv.handleGetIndexEntryStatus(w, r)

	require.Equal(t, http.StatusNotFound, w.Code)
}

func TestHandleGetIndexEntryStatus_InvalidCanonical(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/ledger1/indexes/bogus/status", nil, map[string]string{
		"ledgerName":  "ledger1",
		"canonicalId": "bogus",
	})

	srv.handleGetIndexEntryStatus(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleGetIndexEntryStatus_MissingLedgerName(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/indexes/transaction:timestamp/status", nil, map[string]string{
		"ledgerName":  "",
		"canonicalId": "transaction:timestamp",
	})

	srv.handleGetIndexEntryStatus(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}
