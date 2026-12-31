package grpc

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/application/ctrl/ctrlmock"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// newListHandlerHarness wires the minimum fields BucketServiceServerImpl needs
// to drive a list-handler unit test. The Controller is a gomock so the test
// can dictate the page returned for each handler.
func newListHandlerHarness(t *testing.T) (*BucketServiceServerImpl, *ctrlmock.MockController) {
	t.Helper()

	mockCtrl := ctrlmock.NewMockController(gomock.NewController(t))

	impl := &BucketServiceServerImpl{
		logger: noopLogger{},
		ctrl:   mockCtrl,
	}

	return impl, mockCtrl
}

// slicePage is a finished page: fixed rows, then fixed links.
type slicePage[T any] struct {
	cursor.Cursor[*T]

	next, previous string
}

func (p slicePage[T]) Links() (next, previous string) {
	return p.next, p.previous
}

func page[T any](next, previous string, items ...*T) query.Page[*T] {
	return slicePage[T]{Cursor: cursor.NewSliceCursor(items), next: next, previous: previous}
}

var (
	testNext     = pagecursor.Cursor{Key: "next-key"}.Encode()
	testPrevious = pagecursor.Cursor{Key: "previous-key", Back: true}.Encode()
)

// requireLinks asserts the handler published the page's tokens unchanged.
func requireLinks[Res any](t *testing.T, stream *fakeServerStream[Res]) {
	t.Helper()

	require.Equal(t, []string{testNext}, stream.trailer.Get(NextCursorTrailerKey))
	require.Equal(t, []string{testPrevious}, stream.trailer.Get(PreviousCursorTrailerKey))
}

func TestListLedgers(t *testing.T) {
	t.Parallel()

	t.Run("request reaches the controller; its page is streamed as served", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		req := &servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{
			PageSize: 2, Reverse: true, Cursor: pagecursor.Cursor{Key: "c", Back: true}.Encode(),
		}}
		mockCtrl.EXPECT().ListLedgers(gomock.Any(), req).Return(
			page(testNext, testPrevious, &commonpb.LedgerInfo{Name: "a"}, &commonpb.LedgerInfo{Name: "b"}),
			nil,
		)

		stream := newFakeServerStream[commonpb.LedgerInfo](t)

		require.NoError(t, impl.ListLedgers(req, stream))
		require.Equal(t, []string{"a", "b"}, sentLedgerNames(stream))
		requireLinks(t, stream)
	})

	t.Run("controller error wrapped", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		boom := errors.New("ctrl blew up")
		mockCtrl.EXPECT().ListLedgers(gomock.Any(), gomock.Any()).Return(nil, boom)

		stream := newFakeServerStream[commonpb.LedgerInfo](t)
		err := impl.ListLedgers(&servicepb.ListLedgersRequest{}, stream)
		require.ErrorIs(t, err, boom)
	})

	t.Run("malformed token is rejected before any cursor is opened", func(t *testing.T) {
		t.Parallel()

		// No ListLedgers expectation: the strict mock fails the test if the
		// handler opens the storage-backed cursor it would then have to close.
		impl, _ := newListHandlerHarness(t)

		stream := newFakeServerStream[commonpb.LedgerInfo](t)
		err := impl.ListLedgers(&servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{Cursor: "not-a-token"}}, stream)
		require.Equal(t, codes.InvalidArgument, status.Code(convertToGRPCError(err, testLogger())))
		require.Empty(t, stream.sent)
	})
}

func TestListTransactions(t *testing.T) {
	t.Parallel()

	t.Run("back page is streamed as served, not re-reversed", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		req := &servicepb.ListTransactionsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2, Cursor: pagecursor.Cursor{Key: "10", Back: true}.Encode()},
		}
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), req).
			Return(page(testNext, testPrevious, &commonpb.Transaction{Id: 8}, &commonpb.Transaction{Id: 9}), nil)

		stream := newFakeServerStream[commonpb.Transaction](t)

		require.NoError(t, impl.ListTransactions(req, stream))
		require.Equal(t, []uint64{8, 9}, sentTxIDs(stream))
		requireLinks(t, stream)
	})

	t.Run("empty ledger rejected", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		err := impl.ListTransactions(&servicepb.ListTransactionsRequest{}, newFakeServerStream[commonpb.Transaction](t))
		require.ErrorContains(t, err, "ledger name is required")
	})

	t.Run("controller error wrapped", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		invalid := &query.ErrInvalidCursor{Err: pagecursor.ErrInvalid}
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).Return(nil, invalid)

		req := &servicepb.ListTransactionsRequest{Ledger: "main", Options: &commonpb.ListOptions{Cursor: "not-a-uint"}}
		err := impl.ListTransactions(req, newFakeServerStream[commonpb.Transaction](t))
		require.ErrorIs(t, err, invalid)
		require.Equal(t, codes.InvalidArgument, status.Code(convertToGRPCError(err, testLogger())))
	})
}

func TestListAccounts(t *testing.T) {
	t.Parallel()

	t.Run("request reaches the controller; its page is streamed as served", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		req := &servicepb.ListAccountsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2, Cursor: pagecursor.Cursor{Key: "alpha"}.Encode()},
		}
		mockCtrl.EXPECT().ListAccounts(gomock.Any(), req).
			Return(page(testNext, testPrevious, &commonpb.Account{Address: "beta"}, &commonpb.Account{Address: "gamma"}), nil)

		stream := newFakeServerStream[commonpb.Account](t)

		require.NoError(t, impl.ListAccounts(req, stream))
		require.Equal(t, []string{"beta", "gamma"}, sentAccountAddrs(stream))
		requireLinks(t, stream)
	})

	t.Run("empty ledger rejected", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		err := impl.ListAccounts(&servicepb.ListAccountsRequest{}, newFakeServerStream[commonpb.Account](t))
		require.ErrorContains(t, err, "ledger name is required")
	})
}

func TestListLogs(t *testing.T) {
	t.Parallel()

	t.Run("request reaches the controller; its page is streamed as served", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		req := &servicepb.ListLogsRequest{Ledger: "main", Options: &commonpb.ListOptions{PageSize: 2, Reverse: true}}
		mockCtrl.EXPECT().ListLogs(gomock.Any(), req).
			Return(page(testNext, testPrevious, &commonpb.Log{Sequence: 2}, &commonpb.Log{Sequence: 1}), nil)

		stream := newFakeServerStream[commonpb.Log](t)

		require.NoError(t, impl.ListLogs(req, stream))
		require.Len(t, stream.sent, 2)
		requireLinks(t, stream)
	})

	t.Run("empty ledger rejected", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		err := impl.ListLogs(&servicepb.ListLogsRequest{}, newFakeServerStream[commonpb.Log](t))
		require.ErrorContains(t, err, "ledger name is required")
	})
}

func TestListAuditEntries(t *testing.T) {
	t.Parallel()

	impl, mockCtrl := newListHandlerHarness(t)
	req := &servicepb.ListAuditEntriesRequest{Options: &commonpb.ListOptions{PageSize: 2}}
	mockCtrl.EXPECT().ListAuditEntries(gomock.Any(), req).
		Return(page(testNext, testPrevious, &auditpb.AuditEntryView{Sequence: 1}, &auditpb.AuditEntryView{Sequence: 2}), nil)

	stream := newFakeServerStream[auditpb.AuditEntryView](t)

	require.NoError(t, impl.ListAuditEntries(req, stream))
	require.Len(t, stream.sent, 2)
	requireLinks(t, stream)
}

func TestListSigningKeys(t *testing.T) {
	t.Parallel()

	t.Run("request reaches the controller; its page is streamed as served", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		req := &servicepb.ListSigningKeysRequest{Options: &commonpb.ListOptions{PageSize: 2}}
		mockCtrl.EXPECT().ListSigningKeys(gomock.Any(), req).Return(
			page(testNext, testPrevious, &commonpb.SigningKey{KeyId: "kms-1"}, &commonpb.SigningKey{KeyId: "kms-2"}),
			nil,
		)

		stream := newFakeServerStream[commonpb.SigningKey](t)

		require.NoError(t, impl.ListSigningKeys(req, stream))
		require.Len(t, stream.sent, 2)
		requireLinks(t, stream)
	})

	t.Run("filter rejected before the controller", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		req := &servicepb.ListSigningKeysRequest{Options: &commonpb.ListOptions{Filter: &commonpb.QueryFilter{}}}
		err := impl.ListSigningKeys(req, newFakeServerStream[commonpb.SigningKey](t))
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestListNumscripts(t *testing.T) {
	t.Parallel()

	impl, mockCtrl := newListHandlerHarness(t)
	req := &servicepb.ListNumscriptsRequest{Ledger: "main", Options: &commonpb.ListOptions{PageSize: 2}}
	mockCtrl.EXPECT().ListNumscripts(gomock.Any(), req).Return(
		page(testNext, testPrevious, &commonpb.NumscriptInfo{Name: "a-first"}, &commonpb.NumscriptInfo{Name: "m-mid"}),
		nil,
	)

	stream := newFakeServerStream[commonpb.NumscriptInfo](t)

	require.NoError(t, impl.ListNumscripts(req, stream))
	require.Len(t, stream.sent, 2)
	requireLinks(t, stream)
}

// Sent-item helpers; keep the test bodies readable.

func sentLedgerNames(s *fakeServerStream[commonpb.LedgerInfo]) []string {
	out := make([]string, len(s.sent))
	for i, l := range s.sent {
		out[i] = l.GetName()
	}

	return out
}

func sentTxIDs(s *fakeServerStream[commonpb.Transaction]) []uint64 {
	out := make([]uint64, len(s.sent))
	for i, tx := range s.sent {
		out[i] = tx.GetId()
	}

	return out
}

func sentAccountAddrs(s *fakeServerStream[commonpb.Account]) []string {
	out := make([]string, len(s.sent))
	for i, a := range s.sent {
		out[i] = a.GetAddress()
	}

	return out
}
