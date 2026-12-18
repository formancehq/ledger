package grpcerr

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/formancehq/ledger/v3/internal/adapter/apierr"
	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type stateAwareTestConn struct {
	ggrpc.ClientConnInterface

	state connectivity.State
	err   error
}

func (c *stateAwareTestConn) Invoke(context.Context, string, any, any, ...ggrpc.CallOption) error {
	return c.err
}

func (c *stateAwareTestConn) GetState() connectivity.State { return c.state }

type stateBlindTestConn struct {
	ggrpc.ClientConnInterface

	err error
}

func (c *stateBlindTestConn) Invoke(context.Context, string, any, any, ...ggrpc.CallOption) error {
	return c.err
}

func TestConn_StateGetterControlsCloseNormalization(t *testing.T) {
	t.Parallel()

	closeErr := status.Error(codes.Canceled, "grpc: the client connection is closing")
	for _, tc := range []struct {
		name string
		conn ggrpc.ClientConnInterface
		want codes.Code
	}{
		{"shutdown state", &stateAwareTestConn{state: connectivity.Shutdown, err: closeErr}, codes.Unavailable},
		{"live state", &stateAwareTestConn{state: connectivity.Ready, err: closeErr}, codes.Canceled},
		{"no state", &stateBlindTestConn{err: closeErr}, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := NewConn(tc.conn).Invoke(t.Context(), "/test", nil, nil)
			require.Equal(t, tc.want, status.Code(err))
		})
	}
}

// rejectingServer answers with a business error, the way a leader rejects a
// forwarded request. GetTransaction covers the unary path (Invoke);
// ListLedgers covers the streaming path, where the error reaches the client at
// Recv() rather than from the method call — the case per-method conversion
// cannot reach, because the method has already returned nil by then.
type rejectingServer struct {
	servicepb.UnimplementedBucketServiceServer

	err error

	// rowsBeforeError, when > 0, sends that many items before failing, so the
	// stream error genuinely arrives on a later Recv rather than the first.
	rowsBeforeError int
}

func (s *rejectingServer) GetTransaction(
	context.Context, *servicepb.GetTransactionRequest,
) (*servicepb.GetTransactionResponse, error) {
	return nil, s.err
}

func (s *rejectingServer) ListLedgers(
	_ *servicepb.ListLedgersRequest,
	stream ggrpc.ServerStreamingServer[commonpb.LedgerInfo],
) error {
	for range s.rowsBeforeError {
		if err := stream.Send(&commonpb.LedgerInfo{Name: "some-ledger"}); err != nil {
			return err
		}
	}

	return s.err
}

// dialWrapped serves srv over bufconn and returns a client whose connection is
// decorated, so the test exercises the real generated client against the real
// wire — not a hand-built status value.
func dialWrapped(t *testing.T, srv servicepb.BucketServiceServer, opts ...ggrpc.DialOption) servicepb.BucketServiceClient {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	server := ggrpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, srv)

	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	opts = append(opts,
		ggrpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		ggrpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	conn, err := ggrpc.NewClient("passthrough:///bufconn", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return servicepb.NewBucketServiceClient(NewConn(conn))
}

// businessStatus builds the status a leader sends for a business rejection.
func businessStatus(t *testing.T, code codes.Code, message, reason string) error {
	t.Helper()

	st := status.New(code, message)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: "ledger",
	})
	require.NoError(t, err)

	return detailed.Err()
}

func TestConn_UnaryErrorIsReconstructed(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{
		err: businessStatus(t, codes.FailedPrecondition,
			"metadata field not declared in schema: TARGET_TYPE_ACCOUNT/type",
			domain.ErrReasonMetadataFieldNotInSchema),
	})

	_, err := client.GetTransaction(context.Background(), &servicepb.GetTransactionRequest{
		Ledger:        "test",
		TransactionId: 1,
	})
	require.Error(t, err)

	d, ok := apierr.Describe(err)
	require.True(t, ok, "a forwarded business error must satisfy the boundary contract")
	require.Equal(t, domain.ErrReasonMetadataFieldNotInSchema, d.Reason)
	require.Equal(t, ledgerproto.KindPrecondition, d.Kind)

	require.Equal(t, codes.FailedPrecondition, status.Code(err), "the status code must survive")
}

// TestConn_StreamErrorIsReconstructed is the case the ticket's per-method
// proposal would have missed: ListLedgers returns (stream, nil), and the
// leader's rejection only surfaces on a later Recv.
func TestConn_StreamErrorIsReconstructed(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{
		rowsBeforeError: 2,
		err:             businessStatus(t, codes.FailedPrecondition, "ledger deleted: foo", domain.ErrReasonLedgerDeleted),
	})

	stream, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.NoError(t, err, "the rejection is not reported here — that is the point")

	var received int

	var recvErr error

	for {
		if _, recvErr = stream.Recv(); recvErr != nil {
			break
		}

		received++
	}

	require.Equal(t, 2, received, "the rows before the error must still arrive")
	require.NotErrorIs(t, recvErr, io.EOF)

	d, ok := apierr.Describe(recvErr)
	require.True(t, ok, "a business error arriving at Recv must also be reconstructed")
	require.Equal(t, domain.ErrReasonLedgerDeleted, d.Reason)
	require.Equal(t, ledgerproto.KindConflict, d.Kind, "409, not the 400 the wire code alone implies")
}

// TestConn_StreamEndStillEOF pins the pagination contract: a clean stream end
// must remain io.EOF through the decorator, or every cursor stops terminating.
func TestConn_StreamEndStillEOF(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{rowsBeforeError: 3, err: nil})

	stream, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.NoError(t, err)

	var received int

	for {
		if _, err = stream.Recv(); err != nil {
			break
		}

		received++
	}

	require.Equal(t, 3, received)
	require.ErrorIs(t, err, io.EOF, "a clean stream end must stay io.EOF")
}

// TestConn_StreamCanceledStaysCanceled pins the other half of that contract:
// internal/adapter/grpc/cursor.go normalises a codes.Canceled Recv error into
// io.EOF to close a page, which only works while the code is visible.
func TestConn_StreamCanceledStaysCanceled(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{
		rowsBeforeError: 1,
		err:             status.Error(codes.Canceled, "serving node torn down"),
	})

	stream, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.NoError(t, err)

	for {
		if _, err = stream.Recv(); err != nil {
			break
		}
	}

	require.Equal(t, codes.Canceled, status.Code(err))
}

// TestConn_BareNotFoundIsReconstructed covers the commonpb.NewNotFoundError
// sites, which send no ErrorInfo.
func TestConn_BareNotFoundIsReconstructed(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{err: status.Error(codes.NotFound, "ledger foo not found")})

	_, err := client.GetTransaction(context.Background(), &servicepb.GetTransactionRequest{
		Ledger:        "foo",
		TransactionId: 1,
	})
	require.Error(t, err)

	_, ok := errors.AsType[*commonpb.NotFoundError](err)
	require.True(t, ok)
}

// TestConn_SuccessPathUnaffected: the decorator must not disturb a call that
// succeeds.
func TestConn_SuccessPathUnaffected(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{rowsBeforeError: 1, err: nil})

	stream, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.NoError(t, err)

	info, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, "some-ledger", info.GetName())
}

// businessStatusWithMetadata is businessStatus with a metadata payload.
func businessStatusWithMetadata(t *testing.T, code codes.Code, message, reason string,
	metadata map[string]string,
) error {
	t.Helper()

	st := status.New(code, message)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason:   reason,
		Domain:   "ledger",
		Metadata: metadata,
	})
	require.NoError(t, err)

	return detailed.Err()
}

// TestConn_UnknownReasonKeepsItsExactCodeOverTheWire is the version-skew case
// at the seam: a reason from a newer server, under a code no ErrorKind maps to.
// The classification degrades to KindInternal because the receiver genuinely
// cannot do better, but re-deriving the status from that kind would answer
// codes.Internal and lose what the sender said.
func TestConn_UnknownReasonKeepsItsExactCodeOverTheWire(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{
		rowsBeforeError: 1,
		err: businessStatusWithMetadata(t, codes.Aborted, "aborted upstream",
			"SOME_REASON_FROM_A_NEWER_SERVER", map[string]string{"k": "v"}),
	})

	stream, err := client.ListLedgers(context.Background(), &servicepb.ListLedgersRequest{})
	require.NoError(t, err)

	var recvErr error

	for {
		if _, recvErr = stream.Recv(); recvErr != nil {
			break
		}
	}

	require.Equal(t, codes.Aborted, status.Code(recvErr), "the exact upstream code must survive")

	d, ok := apierr.Describe(recvErr)
	require.True(t, ok)
	require.Equal(t, ledgerproto.KindInternal, d.Kind)
	require.Equal(t, "SOME_REASON_FROM_A_NEWER_SERVER", d.Reason,
		"the sender's reason is preserved verbatim")
	require.Equal(t, map[string]string{"k": "v"}, d.Facts)
}

// TestConn_InvalidWirePairIsRejectedOverTheWire: a contradicting reason/code
// pair reaching the seam must not be presented as a business outcome, and must
// not keep the status it arrived under — otherwise the InvalidArgument below
// would be answered to the caller as a 400 carrying the peer's own message.
func TestConn_InvalidWirePairIsRejectedOverTheWire(t *testing.T) {
	t.Parallel()

	client := dialWrapped(t, &rejectingServer{
		err: businessStatusWithMetadata(t, codes.InvalidArgument,
			"ledger deleted: secret-ledger", domain.ErrReasonLedgerDeleted,
			map[string]string{"name": "secret-ledger"}),
	})

	_, err := client.GetTransaction(context.Background(), &servicepb.GetTransactionRequest{
		Ledger:        "test",
		TransactionId: 1,
	})
	require.Error(t, err)

	_, ok := apierr.Describe(err)
	require.False(t, ok, "a protocol fault is not a business outcome")

	_, hasStatus := status.FromError(err)
	require.False(t, hasStatus, "the contradicting status must not survive")

	var invalid *apierr.InvalidWireError
	require.ErrorAs(t, err, &invalid)
	require.NotContains(t, invalid.Error(), "secret-ledger")
}
