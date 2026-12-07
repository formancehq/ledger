package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

func TestHandleListLogsBySequenceUsesSequenceCursorAndNoLedgerScope(t *testing.T) {
	t.Parallel()
	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().ListLogsBySequence(gomock.Any(), "", uint64(42), uint32(2), gomock.Any(), true).
		DoAndReturn(func(_ context.Context, _ string, _ uint64, _ uint32, _ *commonpb.QueryFilter, _ bool) (cursor.Cursor[*commonpb.Log], error) {
			return cursor.NewSliceCursor([]*commonpb.Log{{Sequence: 41}, {Sequence: 40}}), nil
		})
	srv := newTestServer(t, backend)
	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/_/logs?pageSize=1&cursor="+pagecursor.Cursor{Key: "42", Back: true}.Encode(), nil, nil)
	srv.handleListLogsBySequence(w, r)
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"sequence":41`)
	require.NotContains(t, w.Body.String(), `"sequence":40`)
}
