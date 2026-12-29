package ledgers

import (
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type ledgerListFilterServer struct {
	servicepb.UnimplementedBucketServiceServer

	requests chan *servicepb.ListLedgersRequest
}

func (s *ledgerListFilterServer) ListLedgers(req *servicepb.ListLedgersRequest, stream grpc.ServerStreamingServer[commonpb.LedgerInfo]) error {
	s.requests <- req
	switch req.GetOptions().GetCursor() {
	case "":
		stream.SetTrailer(metadata.Pairs(cmdutil.NextCursorTrailerKey, "second-page"))

		return stream.Send(&commonpb.LedgerInfo{Name: "customer-a"})
	case "second-page":
		return stream.Send(&commonpb.LedgerInfo{Name: "customer-b"})
	default:
		return status.Error(codes.InvalidArgument, "unexpected cursor")
	}
}

func newLedgerListFilterCommand(t *testing.T) (*ledgerListFilterServer, func(...string) error) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	fixture := &ledgerListFilterServer{requests: make(chan *servicepb.ListLedgersRequest, 4)}
	servicepb.RegisterBucketServiceServer(server, fixture)
	go func() { _ = server.Serve(listener) }() // Stop closes the owned listener.
	t.Cleanup(server.Stop)

	cmd := NewListCommand()
	cmd.Flags().String("server", listener.Addr().String(), "")
	cmd.Flags().Bool("insecure", true, "")
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	return fixture, func(args ...string) error {
		cmd.SetArgs(append([]string{"--json"}, args...))

		return cmd.Execute()
	}
}

func TestListCommandPreservesFilterAcrossPages(t *testing.T) {
	t.Parallel()
	for name, expression := range map[string]string{
		"text": `name contains "customer" and metadata[environment] == "production"`,
		"json": `{"$and":[{"$contains":{"name":"customer"}},{"$match":{"metadata[environment]":"production"}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture, execute := newLedgerListFilterCommand(t)
			require.NoError(t, execute("--filter", expression))
			require.Len(t, fixture.requests, 2)
			expected := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{
				{Filter: &commonpb.QueryFilter_LedgerName{LedgerName: &commonpb.LedgerNameCondition{Match: &commonpb.LedgerNameCondition_Contains{Contains: "customer"}}}},
				{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{Field: &commonpb.FieldRef{Metadata: "environment"}, Condition: &commonpb.FieldCondition_StringCond{StringCond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: "production"}}}}}},
			}}}}
			for _, cursor := range []string{"", "second-page"} {
				request := <-fixture.requests
				require.Equal(t, cursor, request.GetOptions().GetCursor())
				require.True(t, proto.Equal(expected, request.GetOptions().GetFilter()), "unexpected filter: %v", request.GetOptions().GetFilter())
			}
		})
	}
}

func TestListCommandRejectsMalformedFilterBeforeRPC(t *testing.T) {
	t.Parallel()
	fixture, execute := newLedgerListFilterCommand(t)
	err := execute("--filter", "name contains")
	require.ErrorContains(t, err, "invalid filter expression")
	require.Empty(t, fixture.requests)
}
