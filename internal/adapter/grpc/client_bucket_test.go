package grpc

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/go-libs/v5/pkg/authn/oidc"

	"github.com/formancehq/ledger/v3/internal/adapter/auth"
	appctrl "github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain/attribution"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// newRecvStream returns a generated mock ServerStreamingClient[T] that yields
// each item from items in order then io.EOF. If recvErr is non-nil, Recv
// returns (nil, recvErr) on every call instead. Trailer() returns an empty
// metadata.MD, so a forwarded page carries no links.
func newRecvStream[T any](ctrl *gomock.Controller, items []*T, recvErr error) *MockServerStreamingClient[T] {
	stream := NewMockServerStreamingClient[T](ctrl)
	stream.EXPECT().Trailer().Return(metadata.MD{}).AnyTimes()
	stream.EXPECT().CloseSend().Return(nil).AnyTimes()
	if recvErr != nil {
		stream.EXPECT().Recv().DoAndReturn(func() (*T, error) {
			return nil, recvErr
		}).AnyTimes()

		return stream
	}
	idx := 0
	stream.EXPECT().Recv().DoAndReturn(func() (*T, error) {
		if idx >= len(items) {
			return nil, io.EOF
		}
		item := items[idx]
		idx++

		return item, nil
	}).AnyTimes()

	return stream
}

// --- Tests ---

func TestGetTransaction_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.Transaction{Id: 42}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetTransaction(gomock.Any(), gomock.Any()).Return(
		&servicepb.GetTransactionResponse{Transaction: expected}, nil,
	)

	client := NewLedgerGrpcClient(mock)
	tx, err := client.GetTransaction(context.Background(), "ledger1", 42)
	require.NoError(t, err)
	require.Equal(t, uint64(42), tx.GetId())
}

func TestGetTransaction_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetTransaction(gomock.Any(), gomock.Any()).Return(nil, errors.New("not found"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetTransaction(context.Background(), "ledger1", 99)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not found")
}

func TestListTransactions_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.Transaction](ctrl, []*commonpb.Transaction{
		{Id: 1},
		{Id: 2},
	}, nil)
	mock.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	cursor, err := client.ListTransactions(context.Background(), &servicepb.ListTransactionsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10}})
	require.NoError(t, err)

	tx1, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(1), tx1.GetId())

	tx2, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(2), tx2.GetId())

	_, err = cursor.Next()
	require.ErrorIs(t, err, io.EOF)
}

func TestListTransactions_ForwardZeroCursor(t *testing.T) {
	t.Parallel()
	controller := gomock.NewController(t)
	mock := NewMockBucketServiceClient(controller)
	token := pagecursor.Cursor{Key: "0", Back: true}.Encode()
	mock.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ListTransactionsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.Transaction], error) {
			require.Equal(t, token, req.GetOptions().GetCursor())

			return newRecvStream[commonpb.Transaction](controller, nil, nil), nil
		},
	)
	client := NewLedgerGrpcClient(mock)
	page, err := client.ListTransactions(t.Context(), &servicepb.ListTransactionsRequest{
		Ledger:  "ledger1",
		Options: &commonpb.ListOptions{PageSize: 10, Cursor: token, Reverse: true},
	})
	require.NoError(t, err)
	require.NoError(t, page.Close())
}

func TestListTransactions_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).Return(nil, errors.New("stream init failed"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListTransactions(context.Background(), &servicepb.ListTransactionsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10}})
	require.Error(t, err)
}

// TestListIndexes_StreamsIncrementally pins the routed ListIndexes client to
// lazy streaming: each Next() must trigger exactly one upstream Recv and yield
// that item, rather than draining the whole registry into a slice before the
// first item is available. The recvCount assertions are the regression guard —
// the previous buffering implementation consumed every Recv (up to EOF) before
// returning the cursor, so recvCount would already equal len(items)+1 before
// the first Next().
func TestListIndexes_StreamsIncrementally(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)

	items := []*commonpb.Index{{Id: &commonpb.IndexID{}}, {Id: &commonpb.IndexID{}}}

	recvCount := 0
	stream := NewMockServerStreamingClient[commonpb.Index](ctrl)
	stream.EXPECT().Trailer().Return(metadata.MD{}).AnyTimes()
	stream.EXPECT().Recv().DoAndReturn(func() (*commonpb.Index, error) {
		if recvCount >= len(items) {
			recvCount++

			return nil, io.EOF
		}

		item := items[recvCount]
		recvCount++

		return item, nil
	}).AnyTimes()

	mock.EXPECT().ListIndexes(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	c, err := client.ListIndexes(context.Background(), &servicepb.ListIndexesRequest{})
	require.NoError(t, err)

	// Building the cursor must not have consumed the stream (buffering would
	// have driven Recv to EOF here).
	require.Equal(t, 0, recvCount, "cursor construction must not drain the upstream stream")

	first, err := c.Next()
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Equal(t, 1, recvCount, "first Next() must trigger exactly one Recv")

	second, err := c.Next()
	require.NoError(t, err)
	require.NotNil(t, second)
	require.Equal(t, 2, recvCount)

	_, err = c.Next()
	require.ErrorIs(t, err, io.EOF)
}

func TestListIndexes_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListIndexes(gomock.Any(), gomock.Any()).Return(nil, errors.New("stream init failed"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListIndexes(context.Background(), &servicepb.ListIndexesRequest{})
	require.Error(t, err)
}

func TestGetAccount_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.Account{Address: "user:001"}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetAccount(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	account, err := client.GetAccount(context.Background(), "ledger1", "user:001", appctrl.GetAccountOptions{})
	require.NoError(t, err)
	require.Equal(t, "user:001", account.GetAddress())
}

func TestGetAccount_ReturnsError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetAccount(gomock.Any(), gomock.Any()).Return(nil, errors.New("unavailable"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetAccount(context.Background(), "ledger1", "user:001", appctrl.GetAccountOptions{})
	require.Error(t, err)
}

func TestListAccounts_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.Account](ctrl, []*commonpb.Account{
		{Address: "user:001"},
		{Address: "user:002"},
	}, nil)
	mock.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	cursor, err := client.ListAccounts(context.Background(), &servicepb.ListAccountsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10}})
	require.NoError(t, err)

	acc1, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, "user:001", acc1.GetAddress())

	acc2, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, "user:002", acc2.GetAddress())
}

func TestListAccounts_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).Return(nil, errors.New("stream error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListAccounts(context.Background(), &servicepb.ListAccountsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10}})
	require.Error(t, err)
}

func TestListLogs_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.Log](ctrl, []*commonpb.Log{
		{Sequence: 1},
		{Sequence: 2},
	}, nil)
	var capturedListLogsReq *servicepb.ListLogsRequest
	mock.EXPECT().ListLogs(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ListLogsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.Log], error) {
			capturedListLogsReq = req

			return stream, nil
		})

	client := NewLedgerGrpcClient(mock)
	cursor, err := client.ListLogs(context.Background(), &servicepb.ListLogsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10}})
	require.NoError(t, err)

	log1, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(1), log1.GetSequence())

	require.Empty(t, capturedListLogsReq.GetOptions().GetCursor())
	require.Equal(t, "ledger1", capturedListLogsReq.GetLedger())
}

func TestListLogs_WithAfterSequence(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.Log](ctrl, []*commonpb.Log{{Sequence: 5}}, nil)
	var capturedListLogsReq *servicepb.ListLogsRequest
	mock.EXPECT().ListLogs(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ListLogsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.Log], error) {
			capturedListLogsReq = req

			return stream, nil
		})

	client := NewLedgerGrpcClient(mock)
	token := pagecursor.Cursor{Key: "3"}.Encode()
	_, err := client.ListLogs(context.Background(), &servicepb.ListLogsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10, Cursor: token}})
	require.NoError(t, err)

	// The caller's token reaches the leader as-is; the leader decodes it.
	require.Equal(t, token, capturedListLogsReq.GetOptions().GetCursor())
}

func TestListLogs_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListLogs(gomock.Any(), gomock.Any()).Return(nil, errors.New("list logs failed"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListLogs(context.Background(), &servicepb.ListLogsRequest{Ledger: "ledger1", Options: &commonpb.ListOptions{PageSize: 10}})
	require.Error(t, err)
}

func TestListLedgers_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.LedgerInfo](ctrl, []*commonpb.LedgerInfo{
		{Name: "ledger1"},
		{Name: "ledger2"},
	}, nil)
	mock.EXPECT().ListLedgers(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	cursor, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.NoError(t, err)

	info1, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, "ledger1", info1.GetName())
}

func TestListLedgers_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListLedgers(gomock.Any(), gomock.Any()).Return(nil, errors.New("list ledgers failed"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.Error(t, err)
}

func TestGetLedgerByName_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.LedgerInfo{Name: "my-ledger"}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetLedger(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	info, err := client.GetLedgerByName(context.Background(), "my-ledger")
	require.NoError(t, err)
	require.Equal(t, "my-ledger", info.GetName())
}

func TestGetLedgerByName_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetLedger(gomock.Any(), gomock.Any()).Return(nil, errors.New("not found"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetLedgerByName(context.Background(), "missing")
	require.Error(t, err)
}

func TestListAuditEntries_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[auditpb.AuditEntryView](ctrl, []*auditpb.AuditEntryView{
		{Sequence: 1},
	}, nil)
	mock.EXPECT().ListAuditEntries(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ListAuditEntriesRequest, _ ...grpc.CallOption) (servicepb.BucketService_ListAuditEntriesClient, error) {
			require.Nil(t, req.GetOptions().GetRead())

			return stream, nil
		},
	)

	client := NewLedgerGrpcClient(mock)
	cursor, err := client.ListAuditEntries(context.Background(), &servicepb.ListAuditEntriesRequest{Options: &commonpb.ListOptions{PageSize: 10, Cursor: pagecursor.Cursor{Key: "5"}.Encode()}})
	require.NoError(t, err)

	entry, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(1), entry.GetSequence())
}

func TestListAuditEntries_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListAuditEntries(gomock.Any(), gomock.Any()).Return(nil, errors.New("audit error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListAuditEntries(context.Background(), &servicepb.ListAuditEntriesRequest{Options: &commonpb.ListOptions{PageSize: 10}})
	require.Error(t, err)
}

func TestGetLog_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.Log{Sequence: 42}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetLog(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	log, err := client.GetLog(context.Background(), 42)
	require.NoError(t, err)
	require.Equal(t, uint64(42), log.GetSequence())
}

func TestGetLog_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetLog(gomock.Any(), gomock.Any()).Return(nil, errors.New("log not found"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetLog(context.Background(), 99)
	require.Error(t, err)
}

func TestGetAuditEntry_Success(t *testing.T) {
	t.Parallel()

	expected := &auditpb.AuditEntryView{Sequence: 7}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetAuditEntry(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	entry, err := client.GetAuditEntry(context.Background(), 7)
	require.NoError(t, err)
	require.Equal(t, uint64(7), entry.GetSequence())
}

func TestGetAuditEntry_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetAuditEntry(gomock.Any(), gomock.Any()).Return(nil, errors.New("audit entry not found"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetAuditEntry(context.Background(), 99)
	require.Error(t, err)
}

func TestListSigningKeys_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.SigningKey](ctrl, []*commonpb.SigningKey{
		{KeyId: "key-1"},
	}, nil)
	mock.EXPECT().ListSigningKeys(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	cursor, err := client.ListSigningKeys(context.Background(), &servicepb.ListSigningKeysRequest{})
	require.NoError(t, err)

	key, err := cursor.Next()
	require.NoError(t, err)
	require.Equal(t, "key-1", key.GetKeyId())
}

func TestListSigningKeys_StreamError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("keys error")
	mock.EXPECT().ListSigningKeys(gomock.Any(), gomock.Any()).Return(nil, wantErr)

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListSigningKeys(context.Background(), &servicepb.ListSigningKeysRequest{})
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestGetMetadataSchemaStatus_Success(t *testing.T) {
	t.Parallel()

	expected := &servicepb.GetMetadataSchemaStatusResponse{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetMetadataSchemaStatus(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	resp, err := client.GetMetadataSchemaStatus(context.Background(), "ledger1")
	require.NoError(t, err)
	require.Equal(t, expected, resp)
}

func TestGetMetadataSchemaStatus_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetMetadataSchemaStatus(gomock.Any(), gomock.Any()).Return(nil, errors.New("schema error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetMetadataSchemaStatus(context.Background(), "ledger1")
	require.Error(t, err)
}

func TestAnalyzeAccounts_ProgressThenResult(t *testing.T) {
	t.Parallel()

	expected := &servicepb.AnalyzeAccountsResponse{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[servicepb.AnalyzeAccountsEvent](ctrl, []*servicepb.AnalyzeAccountsEvent{
		{Type: &servicepb.AnalyzeAccountsEvent_Progress{
			Progress: &servicepb.AnalyzeProgress{Processed: 10, Total: 100},
		}},
		{Type: &servicepb.AnalyzeAccountsEvent_Progress{
			Progress: &servicepb.AnalyzeProgress{Processed: 50, Total: 100},
		}},
		{Type: &servicepb.AnalyzeAccountsEvent_Result{
			Result: expected,
		}},
	}, nil)
	mock.EXPECT().AnalyzeAccounts(gomock.Any(), gomock.Any()).Return(stream, nil)

	var progressCalls []struct{ processed, total uint64 }

	client := NewLedgerGrpcClient(mock)
	result, err := client.AnalyzeAccounts(context.Background(), "ledger1", 5, func(processed, total uint64) {
		progressCalls = append(progressCalls, struct{ processed, total uint64 }{processed, total})
	})
	require.NoError(t, err)
	require.Equal(t, expected, result)
	require.Len(t, progressCalls, 2)
	require.Equal(t, uint64(10), progressCalls[0].processed)
	require.Equal(t, uint64(50), progressCalls[1].processed)
}

func TestAnalyzeAccounts_NilProgressCallback(t *testing.T) {
	t.Parallel()

	expected := &servicepb.AnalyzeAccountsResponse{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[servicepb.AnalyzeAccountsEvent](ctrl, []*servicepb.AnalyzeAccountsEvent{
		{Type: &servicepb.AnalyzeAccountsEvent_Progress{
			Progress: &servicepb.AnalyzeProgress{Processed: 10, Total: 100},
		}},
		{Type: &servicepb.AnalyzeAccountsEvent_Result{
			Result: expected,
		}},
	}, nil)
	mock.EXPECT().AnalyzeAccounts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	result, err := client.AnalyzeAccounts(context.Background(), "ledger1", 5, nil)
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestAnalyzeAccounts_StreamInitError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("stream init error")
	mock.EXPECT().AnalyzeAccounts(gomock.Any(), gomock.Any()).Return(nil, wantErr)

	client := NewLedgerGrpcClient(mock)
	_, err := client.AnalyzeAccounts(context.Background(), "ledger1", 5, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestAnalyzeAccounts_StreamRecvError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("recv error")
	stream := newRecvStream[servicepb.AnalyzeAccountsEvent](ctrl, nil, wantErr)
	mock.EXPECT().AnalyzeAccounts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	_, err := client.AnalyzeAccounts(context.Background(), "ledger1", 5, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestAnalyzeAccounts_EOFWithoutResult(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	// Empty stream - will return EOF immediately
	stream := newRecvStream[servicepb.AnalyzeAccountsEvent](ctrl, nil, nil)
	mock.EXPECT().AnalyzeAccounts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	_, err := client.AnalyzeAccounts(context.Background(), "ledger1", 5, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "stream ended without result")
}

func TestAnalyzeTransactions_ProgressThenResult(t *testing.T) {
	t.Parallel()

	expected := &servicepb.AnalyzeTransactionsResponse{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[servicepb.AnalyzeTransactionsEvent](ctrl, []*servicepb.AnalyzeTransactionsEvent{
		{Type: &servicepb.AnalyzeTransactionsEvent_Progress{
			Progress: &servicepb.AnalyzeProgress{Processed: 25, Total: 200},
		}},
		{Type: &servicepb.AnalyzeTransactionsEvent_Result{
			Result: expected,
		}},
	}, nil)
	mock.EXPECT().AnalyzeTransactions(gomock.Any(), gomock.Any()).Return(stream, nil)

	var progressCalls []struct{ processed, total uint64 }

	client := NewLedgerGrpcClient(mock)
	result, err := client.AnalyzeTransactions(context.Background(), "ledger1", 3, func(processed, total uint64) {
		progressCalls = append(progressCalls, struct{ processed, total uint64 }{processed, total})
	})
	require.NoError(t, err)
	require.Equal(t, expected, result)
	require.Len(t, progressCalls, 1)
	require.Equal(t, uint64(25), progressCalls[0].processed)
}

func TestAnalyzeTransactions_NilProgressCallback(t *testing.T) {
	t.Parallel()

	expected := &servicepb.AnalyzeTransactionsResponse{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[servicepb.AnalyzeTransactionsEvent](ctrl, []*servicepb.AnalyzeTransactionsEvent{
		{Type: &servicepb.AnalyzeTransactionsEvent_Progress{
			Progress: &servicepb.AnalyzeProgress{Processed: 10, Total: 100},
		}},
		{Type: &servicepb.AnalyzeTransactionsEvent_Result{
			Result: expected,
		}},
	}, nil)
	mock.EXPECT().AnalyzeTransactions(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	result, err := client.AnalyzeTransactions(context.Background(), "ledger1", 3, nil)
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestAnalyzeTransactions_StreamInitError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("stream init error")
	mock.EXPECT().AnalyzeTransactions(gomock.Any(), gomock.Any()).Return(nil, wantErr)

	client := NewLedgerGrpcClient(mock)
	_, err := client.AnalyzeTransactions(context.Background(), "ledger1", 3, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestAnalyzeTransactions_StreamRecvError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("recv error")
	stream := newRecvStream[servicepb.AnalyzeTransactionsEvent](ctrl, nil, wantErr)
	mock.EXPECT().AnalyzeTransactions(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	_, err := client.AnalyzeTransactions(context.Background(), "ledger1", 3, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestAnalyzeTransactions_EOFWithoutResult(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[servicepb.AnalyzeTransactionsEvent](ctrl, nil, nil)
	mock.EXPECT().AnalyzeTransactions(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	_, err := client.AnalyzeTransactions(context.Background(), "ledger1", 3, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "stream ended without result")
}

func TestAggregateVolumes_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.AggregateResult{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	result, err := client.AggregateVolumes(context.Background(), "ledger1", nil, query.AggregateOptions{
		UseMaxPrecision: true,
		GroupByPrefixes: []string{"user:"},
	})
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestAggregateVolumes_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any()).Return(nil, errors.New("aggregate error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.AggregateVolumes(context.Background(), "ledger1", nil, query.AggregateOptions{})
	require.Error(t, err)
}

func TestListPreparedQueries_Success(t *testing.T) {
	t.Parallel()

	queries := []*commonpb.PreparedQuery{
		{Name: "q1"},
		{Name: "q2"},
	}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListPreparedQueries(gomock.Any(), gomock.Any()).Return(
		&servicepb.ListPreparedQueriesResponse{Queries: queries}, nil,
	)

	client := NewLedgerGrpcClient(mock)
	result, err := client.ListPreparedQueries(context.Background(), "ledger1")
	require.NoError(t, err)
	require.Len(t, result, 2)
	require.Equal(t, "q1", result[0].GetName())
}

func TestListPreparedQueries_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ListPreparedQueries(gomock.Any(), gomock.Any()).Return(nil, errors.New("query error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListPreparedQueries(context.Background(), "ledger1")
	require.Error(t, err)
}

func TestExecutePreparedQuery_Success(t *testing.T) {
	t.Parallel()

	expected := &servicepb.ExecutePreparedQueryResponse{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ExecutePreparedQuery(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	result, err := client.ExecutePreparedQuery(context.Background(), &servicepb.ExecutePreparedQueryRequest{
		Ledger:    "ledger1",
		QueryName: "q1",
	})
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestExecutePreparedQuery_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().ExecutePreparedQuery(gomock.Any(), gomock.Any()).Return(nil, errors.New("exec error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.ExecutePreparedQuery(context.Background(), &servicepb.ExecutePreparedQueryRequest{})
	require.Error(t, err)
}

func TestGetLedgerStats_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.LedgerStats{}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetLedgerStats(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	result, err := client.GetLedgerStats(context.Background(), "ledger1")
	require.NoError(t, err)
	require.Equal(t, expected, result)
}

func TestGetLedgerStats_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetLedgerStats(gomock.Any(), gomock.Any()).Return(nil, errors.New("stats error"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetLedgerStats(context.Background(), "ledger1")
	require.Error(t, err)
}

func TestGetNumscript_Success(t *testing.T) {
	t.Parallel()

	expected := &commonpb.NumscriptInfo{Name: "my-script"}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetNumscript(gomock.Any(), gomock.Any()).Return(expected, nil)

	client := NewLedgerGrpcClient(mock)
	result, err := client.GetNumscript(context.Background(), "ledger1", "my-script", "v1")
	require.NoError(t, err)
	require.Equal(t, "my-script", result.GetName())
}

func TestGetNumscript_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().GetNumscript(gomock.Any(), gomock.Any()).Return(nil, errors.New("numscript not found"))

	client := NewLedgerGrpcClient(mock)
	_, err := client.GetNumscript(context.Background(), "ledger1", "missing", "v1")
	require.Error(t, err)
}

func TestListNumscripts_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.NumscriptInfo](ctrl, []*commonpb.NumscriptInfo{
		{Name: "script1"},
		{Name: "script2"},
	}, nil)
	mock.EXPECT().ListNumscripts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	page, err := client.ListNumscripts(context.Background(), &servicepb.ListNumscriptsRequest{Ledger: "ledger1"})
	require.NoError(t, err)
	scripts, err := cursor.Collect[*commonpb.NumscriptInfo](page)
	require.NoError(t, err)
	require.Len(t, scripts, 2)
	require.Equal(t, "script1", scripts[0].GetName())
	require.Equal(t, "script2", scripts[1].GetName())
}

func TestListNumscripts_StreamInitError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("stream error")
	mock.EXPECT().ListNumscripts(gomock.Any(), gomock.Any()).Return(nil, wantErr)

	client := NewLedgerGrpcClient(mock)
	_, err := client.ListNumscripts(context.Background(), &servicepb.ListNumscriptsRequest{Ledger: "ledger1"})
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestListNumscripts_StreamRecvError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("recv failed")
	stream := newRecvStream[commonpb.NumscriptInfo](ctrl, nil, wantErr)
	mock.EXPECT().ListNumscripts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	page, err := client.ListNumscripts(context.Background(), &servicepb.ListNumscriptsRequest{Ledger: "ledger1"})
	require.NoError(t, err)
	_, err = page.Next()
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

func TestListNumscripts_EmptyStream(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	stream := newRecvStream[commonpb.NumscriptInfo](ctrl, nil, nil)
	mock.EXPECT().ListNumscripts(gomock.Any(), gomock.Any()).Return(stream, nil)

	client := NewLedgerGrpcClient(mock)
	page, err := client.ListNumscripts(context.Background(), &servicepb.ListNumscriptsRequest{Ledger: "ledger1"})
	require.NoError(t, err)
	scripts, err := cursor.Collect[*commonpb.NumscriptInfo](page)
	require.NoError(t, err)
	require.Empty(t, scripts)
}

func TestApply_Success(t *testing.T) {
	t.Parallel()

	logs := []*commonpb.Log{{Sequence: 1}}
	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *servicepb.ApplyRequest, opts ...grpc.CallOption) (*servicepb.ApplyResponse, error) {
			*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs(metadataKeyApplyReplayed, "false")

			return &servicepb.ApplyResponse{Logs: logs}, nil
		})

	client := NewLedgerGrpcClient(mock)
	result, err := client.Apply(context.Background(), servicepb.UnsignedApplyRequest("", &servicepb.Request{}))
	require.NoError(t, err)
	require.Len(t, result.Logs, 1)
	require.False(t, result.Replayed)
	require.Equal(t, uint64(1), result.Logs[0].GetSequence())
}

func TestApply_Error(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	wantErr := errors.New("apply failed")
	mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, wantErr)

	client := NewLedgerGrpcClient(mock)
	_, err := client.Apply(context.Background(), servicepb.UnsignedApplyRequest("", &servicepb.Request{}))
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, wantErr.Error(), err.Error(),
		"the transport must not prefix the error: status.FromError rewrites the status message from err.Error(), so a prefix leaks to the client (EN-1636)")
}

// TestApply_ForwardsCallerSnapshot verifies that when a follower forwards an
// Apply to the leader, it captures the admission-time caller snapshot
// (principal plus effective authorization) from the local context and includes it on the
// wire so the leader can attribute the audit entry to the original user
// despite the cluster-secret hop.
//
// Regression test for #362 / EN-1079.
func TestApply_ForwardsCallerSnapshot(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	var capturedApplyReq *servicepb.ApplyRequest
	mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest, opts ...grpc.CallOption) (*servicepb.ApplyResponse, error) {
			capturedApplyReq = req
			*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs(metadataKeyApplyReplayed, "false")

			return &servicepb.ApplyResponse{}, nil
		})

	claims := &oidc.AccessTokenClaims{
		TokenClaims: oidc.TokenClaims{
			Subject: "alice",
			Issuer:  "https://idp.example.com",
		},
	}
	ctx := auth.WithClaims(context.Background(), claims)

	client := NewLedgerGrpcClient(mock)
	_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{}))
	require.NoError(t, err)

	fc := capturedApplyReq.GetForwardedCallerSnapshot()
	require.NotNil(t, fc, "follower must forward the caller snapshot")
	require.Equal(t, "alice", fc.GetAuthenticated().GetIdentity().GetSubject())
	require.Equal(t, "https://idp.example.com", fc.GetAuthenticated().GetIdentity().GetIssuer())
}

func TestApply_DoesNotForwardAuthDisabledSnapshot(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	var capturedApplyReq *servicepb.ApplyRequest
	mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest, opts ...grpc.CallOption) (*servicepb.ApplyResponse, error) {
			capturedApplyReq = req
			*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs(metadataKeyApplyReplayed, "false")

			return &servicepb.ApplyResponse{}, nil
		})

	ctx, err := auth.EvaluateGRPCCredentials(context.Background(), auth.AuthConfig{})
	require.NoError(t, err)
	grpcClient := NewLedgerGrpcClient(mock)
	_, err = grpcClient.Apply(ctx, &servicepb.ApplyRequest{
		ForwardedCallerSnapshot: &commonpb.CallerSnapshot{
			Principal: &commonpb.CallerSnapshot_Anonymous{
				Anonymous: &commonpb.AnonymousCaller{},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, capturedApplyReq)
	require.Nil(t, capturedApplyReq.GetForwardedCallerSnapshot())
}

func TestApply_DoesNotForwardAuthDisabledSnapshotToTrustedPeer(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	var capturedApplyReq *servicepb.ApplyRequest
	mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest, opts ...grpc.CallOption) (*servicepb.ApplyResponse, error) {
			capturedApplyReq = req
			*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs(metadataKeyApplyReplayed, "false")

			return &servicepb.ApplyResponse{}, nil
		})

	ctx, err := auth.EvaluateGRPCCredentials(context.Background(), auth.AuthConfig{
		ClusterSecret: "shared-cluster-secret",
	})
	require.NoError(t, err)
	grpcClient := NewLedgerGrpcClient(mock)
	_, err = grpcClient.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{}))
	require.NoError(t, err)
	require.NotNil(t, capturedApplyReq)
	require.Nil(t, capturedApplyReq.GetForwardedCallerSnapshot(),
		"auth-disabled attribution must be derived locally by the leader even when the peer uses a cluster secret")
}

// TestApply_PropagatesExistingForwardedSnapshot verifies that a node
// receiving an Apply already carrying a forwarded_caller (multi-hop forward)
// preserves the original snapshot rather than overwriting it with its own
// claims.
func TestApply_PropagatesExistingForwardedSnapshot(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mock := NewMockBucketServiceClient(ctrl)
	var capturedApplyReq *servicepb.ApplyRequest
	mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *servicepb.ApplyRequest, opts ...grpc.CallOption) (*servicepb.ApplyResponse, error) {
			capturedApplyReq = req
			*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs(metadataKeyApplyReplayed, "false")

			return &servicepb.ApplyResponse{}, nil
		})

	// Simulate a node that received the request via cluster-internal forward.
	original := &commonpb.CallerSnapshot{
		Principal: &commonpb.CallerSnapshot_Authenticated{
			Authenticated: &commonpb.AuthenticatedCaller{
				Identity: &commonpb.CallerIdentity{
					Subject: "original-user",
					Source:  &commonpb.CallerIdentity_KeyId{KeyId: "ed25519-7"},
				},
				Scopes: []string{"ledger:WriteTransaction"},
			},
		},
	}
	capability, err := attribution.New(original)
	require.NoError(t, err)
	ctx := auth.WithForwardedAttribution(context.Background(), capability)

	client := NewLedgerGrpcClient(mock)
	_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{}))
	require.NoError(t, err)

	fc := capturedApplyReq.GetForwardedCallerSnapshot()
	require.NotNil(t, fc)
	require.Equal(t, "original-user", fc.GetAuthenticated().GetIdentity().GetSubject())
	require.Equal(t, "ed25519-7", fc.GetAuthenticated().GetIdentity().GetKeyId())
	require.Equal(t, []string{"ledger:WriteTransaction"}, fc.GetAuthenticated().GetScopes())
}

func TestApply_RequiresLeaderExecutionProvenance(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		values   []string
		valid    bool
		replayed bool
	}{
		{name: "missing"},
		{name: "duplicate", values: []string{"false", "true"}},
		{name: "invalid", values: []string{"1"}},
		{name: "new execution", values: []string{"false"}, valid: true},
		{name: "replay", values: []string{"true"}, valid: true, replayed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			mock := NewMockBucketServiceClient(gomock.NewController(t))
			mock.EXPECT().Apply(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, _ *servicepb.ApplyRequest, opts ...grpc.CallOption) (*servicepb.ApplyResponse, error) {
					*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.MD{metadataKeyApplyReplayed: test.values}

					return &servicepb.ApplyResponse{Logs: []*commonpb.Log{{Sequence: 42}}}, nil
				})
			// Even a forged incoming value cannot substitute for the leader response.
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(metadataKeyApplyReplayed, "true"))
			result, err := NewLedgerGrpcClient(mock).Apply(ctx, servicepb.UnsignedApplyRequest("key", &servicepb.Request{}))
			if !test.valid {
				require.ErrorContains(t, err, "execution provenance")
				require.Nil(t, result)

				return
			}
			require.NoError(t, err)
			require.Equal(t, test.replayed, result.Replayed)
			require.Equal(t, uint64(42), result.Logs[0].GetSequence())
		})
	}
}

// TestListLedgersForwardsRequestVerbatim pins the forwarding contract: the
// leader receives the caller's request unchanged and its page reaches the
// caller unchanged, rows and both adjacent-page tokens included.
func TestListLedgersForwardsRequestVerbatim(t *testing.T) {
	t.Parallel()
	mockController := gomock.NewController(t)
	mock := NewMockBucketServiceClient(mockController)
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LedgerName{LedgerName: &commonpb.LedgerNameCondition{Match: &commonpb.LedgerNameCondition_Contains{Contains: "customer"}}}}
	req := &servicepb.ListLedgersRequest{Options: &commonpb.ListOptions{
		PageSize: 2,
		Cursor:   pagecursor.Cursor{Key: "customer-c", Back: true}.Encode(),
		Reverse:  true,
		Filter:   filter,
	}}
	next := pagecursor.Cursor{Key: "customer-b"}.Encode()
	previous := pagecursor.Cursor{Key: "customer-a", Back: true}.Encode()
	stream := NewMockServerStreamingClient[commonpb.LedgerInfo](mockController)
	gomock.InOrder(
		stream.EXPECT().Recv().Return(&commonpb.LedgerInfo{Name: "customer-a"}, nil),
		stream.EXPECT().Recv().Return(&commonpb.LedgerInfo{Name: "customer-b"}, nil),
		stream.EXPECT().Recv().Return(nil, io.EOF),
	)
	stream.EXPECT().Trailer().Return(metadata.Pairs(NextCursorTrailerKey, next, PreviousCursorTrailerKey, previous)).AnyTimes()
	stream.EXPECT().CloseSend().Return(nil)
	mock.EXPECT().ListLedgers(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, got *servicepb.ListLedgersRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.LedgerInfo], error) {
			require.True(t, proto.Equal(req, got), "the leader must receive the request unchanged")

			return stream, nil
		})
	client := NewLedgerGrpcClient(mock)
	page, err := client.ListLedgers(t.Context(), req)
	require.NoError(t, err)
	defer func() { require.NoError(t, page.Close()) }()
	a, err := page.Next()
	require.NoError(t, err)
	b, err := page.Next()
	require.NoError(t, err)
	require.Equal(t, []string{"customer-a", "customer-b"}, []string{a.GetName(), b.GetName()})
	_, err = page.Next()
	require.ErrorIs(t, err, io.EOF)
	gotNext, gotPrevious := page.Links()
	require.Equal(t, next, gotNext)
	require.Equal(t, previous, gotPrevious)
}

// TestListMethodsForwardRequestVerbatim covers every forwarded list method:
// each hands the caller's request to the leader's RPC unchanged.
func TestListMethodsForwardRequestVerbatim(t *testing.T) {
	t.Parallel()
	opts := &commonpb.ListOptions{
		PageSize: 7,
		Cursor:   pagecursor.Cursor{Key: "42", Back: true}.Encode(),
		Reverse:  true,
		Read:     &commonpb.ReadOptions{CheckpointId: 3},
	}
	check := func(t *testing.T, want, got proto.Message) {
		t.Helper()
		require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
	}

	t.Run("transactions", func(t *testing.T) {
		t.Parallel()
		c := gomock.NewController(t)
		mock := NewMockBucketServiceClient(c)
		req := &servicepb.ListTransactionsRequest{Ledger: "l", Options: opts}
		mock.EXPECT().ListTransactions(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, got *servicepb.ListTransactionsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.Transaction], error) {
				check(t, req, got)

				return newRecvStream[commonpb.Transaction](c, nil, nil), nil
			})
		_, err := NewLedgerGrpcClient(mock).ListTransactions(t.Context(), req)
		require.NoError(t, err)
	})
	t.Run("accounts", func(t *testing.T) {
		t.Parallel()
		c := gomock.NewController(t)
		mock := NewMockBucketServiceClient(c)
		req := &servicepb.ListAccountsRequest{Ledger: "l", Options: opts}
		mock.EXPECT().ListAccounts(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, got *servicepb.ListAccountsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.Account], error) {
				check(t, req, got)

				return newRecvStream[commonpb.Account](c, nil, nil), nil
			})
		_, err := NewLedgerGrpcClient(mock).ListAccounts(t.Context(), req)
		require.NoError(t, err)
	})
	t.Run("logs", func(t *testing.T) {
		t.Parallel()
		c := gomock.NewController(t)
		mock := NewMockBucketServiceClient(c)
		req := &servicepb.ListLogsRequest{Ledger: "l", Options: opts}
		mock.EXPECT().ListLogs(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, got *servicepb.ListLogsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.Log], error) {
				check(t, req, got)

				return newRecvStream[commonpb.Log](c, nil, nil), nil
			})
		_, err := NewLedgerGrpcClient(mock).ListLogs(t.Context(), req)
		require.NoError(t, err)
	})
	t.Run("audit entries", func(t *testing.T) {
		t.Parallel()
		c := gomock.NewController(t)
		mock := NewMockBucketServiceClient(c)
		req := &servicepb.ListAuditEntriesRequest{Options: opts}
		mock.EXPECT().ListAuditEntries(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, got *servicepb.ListAuditEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[auditpb.AuditEntryView], error) {
				check(t, req, got)

				return newRecvStream[auditpb.AuditEntryView](c, nil, nil), nil
			})
		_, err := NewLedgerGrpcClient(mock).ListAuditEntries(t.Context(), req)
		require.NoError(t, err)
	})
	t.Run("signing keys", func(t *testing.T) {
		t.Parallel()
		c := gomock.NewController(t)
		mock := NewMockBucketServiceClient(c)
		req := &servicepb.ListSigningKeysRequest{Options: opts}
		mock.EXPECT().ListSigningKeys(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, got *servicepb.ListSigningKeysRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.SigningKey], error) {
				check(t, req, got)

				return newRecvStream[commonpb.SigningKey](c, nil, nil), nil
			})
		_, err := NewLedgerGrpcClient(mock).ListSigningKeys(t.Context(), req)
		require.NoError(t, err)
	})
	t.Run("numscripts", func(t *testing.T) {
		t.Parallel()
		c := gomock.NewController(t)
		mock := NewMockBucketServiceClient(c)
		req := &servicepb.ListNumscriptsRequest{Ledger: "l", Options: opts}
		mock.EXPECT().ListNumscripts(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, got *servicepb.ListNumscriptsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[commonpb.NumscriptInfo], error) {
				check(t, req, got)

				return newRecvStream[commonpb.NumscriptInfo](c, nil, nil), nil
			})
		_, err := NewLedgerGrpcClient(mock).ListNumscripts(t.Context(), req)
		require.NoError(t, err)
	})
}
