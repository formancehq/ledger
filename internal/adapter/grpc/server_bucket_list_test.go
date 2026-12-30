package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/application/ctrl/ctrlmock"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// newListHandlerHarness wires the minimum fields BucketServiceServerImpl needs
// to drive a list-handler unit test. The Controller is a gomock so the test
// can dictate the items returned for each handler.
func newListHandlerHarness(t *testing.T) (*BucketServiceServerImpl, *ctrlmock.MockController) {
	t.Helper()

	mockCtrl := ctrlmock.NewMockController(gomock.NewController(t))

	impl := &BucketServiceServerImpl{
		logger: noopLogger{},
		ctrl:   mockCtrl,
	}

	return impl, mockCtrl
}

// page returns a cursor backed by the given slice. Handlers use peek-ahead so
// the slice should hold pageSize+1 items for the trailer to fire.
func page[T any](items ...*T) cursor.Cursor[*T] {
	return cursor.NewSliceCursor(items)
}

// TestListLedgers covers the new pagination plumbing on ListLedgers: peek
// fires → trailer, exact page → no trailer, ValidateListOptions reject.
func TestListLedgers(t *testing.T) {
	t.Parallel()

	t.Run("peek fires → trailer carries last-sent ledger name", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListLedgers(gomock.Any(), nil).Return(
			page(&commonpb.LedgerInfo{Name: "a"}, &commonpb.LedgerInfo{Name: "b"}, &commonpb.LedgerInfo{Name: "c"}, &commonpb.LedgerInfo{Name: "d"}),
			nil,
		)

		stream := newFakeServerStream[commonpb.LedgerInfo](t)
		req := &servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{PageSize: 3}}

		require.NoError(t, impl.ListLedgers(req, stream))
		require.Equal(t, []string{"a", "b", "c"}, sentLedgerNames(stream))
		require.Equal(t, "c", stream.trailerCursor())
	})

	t.Run("exact page → no trailer", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListLedgers(gomock.Any(), nil).Return(
			page(&commonpb.LedgerInfo{Name: "a"}, &commonpb.LedgerInfo{Name: "b"}, &commonpb.LedgerInfo{Name: "c"}),
			nil,
		)

		stream := newFakeServerStream[commonpb.LedgerInfo](t)
		req := &servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{PageSize: 3}}

		require.NoError(t, impl.ListLedgers(req, stream))
		require.Empty(t, stream.trailerCursor())
	})

	t.Run("controller error wrapped", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		boom := errors.New("ctrl blew up")
		mockCtrl.EXPECT().ListLedgers(gomock.Any(), nil).Return(nil, boom)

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

// TestListTransactions covers the new plumbing for transactions: peek-ahead
// uses txCursorOf (id as decimal), ledger-name required, cursor parsing,
// page-size clamping.
func TestListTransactions(t *testing.T) {
	t.Parallel()

	t.Run("zero cursor forwarded as a position", func(t *testing.T) {
		t.Parallel()
		impl, mockCtrl := newListHandlerHarness(t)
		zero := uint64(0)
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), "main", uint32(2), &zero, nil, true).
			Return(page(&commonpb.Transaction{Id: 1}), nil)
		req := &servicepb.ListTransactionsRequest{Ledger: "main", Options: &commonpb.ListOptions{
			PageSize: 1, Reverse: true, Cursor: pagecursor.Cursor{Key: "0"}.Encode(),
		}}
		require.NoError(t, impl.ListTransactions(req, newFakeServerStream[commonpb.Transaction](t)))
	})

	t.Run("back from zero excludes the cursor row", func(t *testing.T) {
		t.Parallel()
		impl, mockCtrl := newListHandlerHarness(t)
		zero := uint64(0)
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), "main", uint32(3), &zero, nil, true).
			Return(page(&commonpb.Transaction{Id: 1}, &commonpb.Transaction{Id: 2}), nil)
		stream := newFakeServerStream[commonpb.Transaction](t)
		req := &servicepb.ListTransactionsRequest{Ledger: "main", Options: &commonpb.ListOptions{
			PageSize: 2, Cursor: pagecursor.Cursor{Key: "0", Back: true}.Encode(),
		}}
		require.NoError(t, impl.ListTransactions(req, stream))
		require.Equal(t, []uint64{2, 1}, sentTxIDs(stream))
	})

	t.Run("peek fires → trailer is tx id as decimal", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), "main", uint32(3), nil, gomock.Any(), false).
			Return(page(
				&commonpb.Transaction{Id: 1},
				&commonpb.Transaction{Id: 2},
				&commonpb.Transaction{Id: 3},
			), nil)

		stream := newFakeServerStream[commonpb.Transaction](t)
		req := &servicepb.ListTransactionsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2},
		}

		require.NoError(t, impl.ListTransactions(req, stream))
		require.Equal(t, []uint64{1, 2}, sentTxIDs(stream))
		require.Equal(t, "2", stream.trailerCursor())
	})

	t.Run("empty ledger rejected", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		err := impl.ListTransactions(&servicepb.ListTransactionsRequest{}, newFakeServerStream[commonpb.Transaction](t))
		require.ErrorContains(t, err, "ledger name is required")
	})

	t.Run("non-uint cursor → InvalidArgument", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		req := &servicepb.ListTransactionsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{Cursor: "not-a-uint"},
		}
		err := impl.ListTransactions(req, newFakeServerStream[commonpb.Transaction](t))
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(convertToGRPCError(err, testLogger())))
	})

	t.Run("non-decimal key → InvalidArgument", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		req := &servicepb.ListTransactionsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{Cursor: pagecursor.Cursor{Key: "users:1"}.Encode()},
		}
		err := impl.ListTransactions(req, newFakeServerStream[commonpb.Transaction](t))
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(convertToGRPCError(err, testLogger())))
	})

	t.Run("back cursor reads the opposite order from its key", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		// The default transaction order is reverse=false at the API; a back
		// page reads it the other way, then returns the rows flipped back.
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), "main", uint32(3), gomock.Any(), gomock.Any(), true).
			Return(page(&commonpb.Transaction{Id: 9}, &commonpb.Transaction{Id: 8}, &commonpb.Transaction{Id: 7}), nil)

		stream := newFakeServerStream[commonpb.Transaction](t)
		req := &servicepb.ListTransactionsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2, Cursor: pagecursor.Cursor{Key: "10", Back: true}.Encode()},
		}
		require.NoError(t, impl.ListTransactions(req, stream))
		require.Equal(t, []uint64{8, 9}, []uint64{stream.sent[0].GetId(), stream.sent[1].GetId()})

		previous, ok := stream.previous(t)
		require.True(t, ok)
		require.Equal(t, pagecursor.Cursor{Key: "8", Back: true}, previous)
		require.Equal(t, "9", stream.trailerCursor())
	})

	t.Run("valid cursor parsed and forwarded", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListTransactions(gomock.Any(), "main", gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(page[commonpb.Transaction](), nil)

		req := &servicepb.ListTransactionsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{Cursor: pagecursor.Cursor{Key: "42"}.Encode()},
		}
		require.NoError(t, impl.ListTransactions(req, newFakeServerStream[commonpb.Transaction](t)))
	})
}

// TestListAccounts mirrors TestListTransactions for the account address space.
// The trailer carries the account address verbatim (the validator restricts
// it to [a-zA-Z0-9:_-]).
func TestListAccounts(t *testing.T) {
	t.Parallel()

	t.Run("peek fires → trailer is last sent address", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListAccounts(gomock.Any(), "main", uint32(3), "", gomock.Any(), false).
			Return(page(
				&commonpb.Account{Address: "alpha"},
				&commonpb.Account{Address: "beta"},
				&commonpb.Account{Address: "gamma"},
			), nil)

		stream := newFakeServerStream[commonpb.Account](t)
		req := &servicepb.ListAccountsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2},
		}

		require.NoError(t, impl.ListAccounts(req, stream))
		require.Equal(t, []string{"alpha", "beta"}, sentAccountAddrs(stream))
		require.Equal(t, "beta", stream.trailerCursor())
	})

	t.Run("empty ledger rejected", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		err := impl.ListAccounts(&servicepb.ListAccountsRequest{}, newFakeServerStream[commonpb.Account](t))
		require.ErrorContains(t, err, "ledger name is required")
	})
}

// TestListLogs pins the defensive cursorOf branch: a log with no Apply
// payload must NOT publish a bogus "0" trailer (the proto allows other
// payload kinds even if today's controller only yields Apply).
func TestListLogs(t *testing.T) {
	t.Parallel()

	applyLog := func(id uint64) *commonpb.Log {
		return &commonpb.Log{
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						Log: &commonpb.LedgerLog{Id: id},
					},
				},
			},
		}
	}

	t.Run("peek fires → trailer is ledger-local log id", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListLogs(gomock.Any(), "main", uint64(0), uint32(3), gomock.Any(), false).
			Return(page(applyLog(1), applyLog(2), applyLog(3)), nil)

		stream := newFakeServerStream[commonpb.Log](t)
		req := &servicepb.ListLogsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2},
		}

		require.NoError(t, impl.ListLogs(req, stream))
		require.Equal(t, "2", stream.trailerCursor())
	})

	t.Run("non-Apply payload produces empty trailer (defensive)", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		nonApply := &commonpb.Log{Payload: &commonpb.LogPayload{}} // no Apply oneof set
		mockCtrl.EXPECT().ListLogs(gomock.Any(), "main", gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(page(applyLog(1), nonApply, applyLog(3)), nil)

		stream := newFakeServerStream[commonpb.Log](t)
		req := &servicepb.ListLogsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2},
		}

		require.NoError(t, impl.ListLogs(req, stream))
		// Last sent item is `nonApply` → cursorOf returns "" → no trailer.
		// Beats publishing `"0"` which would trap clients in an infinite
		// resume loop against an unreachable id.
		require.Empty(t, stream.trailerCursor())
	})

	t.Run("empty ledger rejected", func(t *testing.T) {
		t.Parallel()

		impl, _ := newListHandlerHarness(t)
		err := impl.ListLogs(&servicepb.ListLogsRequest{}, newFakeServerStream[commonpb.Log](t))
		require.ErrorContains(t, err, "ledger name is required")
	})
}

// TestListAuditEntries covers the audit list plumbing — cursor is the
// audit sequence (uint64 decimal).
func TestListAuditEntries(t *testing.T) {
	t.Parallel()

	t.Run("peek fires → trailer is audit sequence", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListAuditEntries(gomock.Any(), uint32(3), uint64(0), nil, false).
			Return(page(
				&auditpb.AuditEntryView{Sequence: 1},
				&auditpb.AuditEntryView{Sequence: 2},
				&auditpb.AuditEntryView{Sequence: 3},
			), nil)

		stream := newFakeServerStream[auditpb.AuditEntryView](t)
		req := &servicepb.ListAuditEntriesRequest{Options: &commonpb.ListOptions{PageSize: 2}}

		require.NoError(t, impl.ListAuditEntries(req, stream))
		require.Equal(t, "2", stream.trailerCursor())
	})
}

// TestListSigningKeys pins the signing-key trailer encoding — the cursor is
// the key id (printable ASCII enforced at admission).
func TestListSigningKeys(t *testing.T) {
	t.Parallel()

	t.Run("peek fires → trailer is last sent key id", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		mockCtrl.EXPECT().ListSigningKeys(gomock.Any()).Return(
			page(
				&commonpb.SigningKey{KeyId: "kms-1"},
				&commonpb.SigningKey{KeyId: "kms-2"},
				&commonpb.SigningKey{KeyId: "kms-3"},
			),
			nil,
		)

		stream := newFakeServerStream[commonpb.SigningKey](t)
		req := &servicepb.ListSigningKeysRequest{Options: &commonpb.ListOptions{PageSize: 2}}

		require.NoError(t, impl.ListSigningKeys(req, stream))
		require.Equal(t, "kms-2", stream.trailerCursor())
	})
}

// TestListNumscripts pins the numscript trailer encoding — sorted by name
// server-side, cursor is the script name.
func TestListNumscripts(t *testing.T) {
	t.Parallel()

	t.Run("peek fires → trailer is last sent script name", func(t *testing.T) {
		t.Parallel()

		impl, mockCtrl := newListHandlerHarness(t)
		// Returned unordered — the handler sorts by name and then paginates.
		mockCtrl.EXPECT().ListNumscripts(gomock.Any(), "main").Return(
			[]*commonpb.NumscriptInfo{
				{Name: "z-last"},
				{Name: "a-first"},
				{Name: "m-mid"},
			},
			nil,
		)

		stream := newFakeServerStream[commonpb.NumscriptInfo](t)
		req := &servicepb.ListNumscriptsRequest{
			Ledger:  "main",
			Options: &commonpb.ListOptions{PageSize: 2},
		}

		require.NoError(t, impl.ListNumscripts(req, stream))
		// Sorted: a-first, m-mid, z-last. PageSize 2, peek fires on z-last,
		// trailer is the last SENT item: m-mid.
		require.Equal(t, "m-mid", stream.trailerCursor())
	})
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

// Sanity: the helpers above compile only when the impl is wired.
var _ = ctrl.DefaultPageSize

var _ context.Context
