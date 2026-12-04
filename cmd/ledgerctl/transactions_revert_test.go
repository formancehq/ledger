package main

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type keyedRevertServer struct {
	servicepb.UnimplementedBucketServiceServer

	requests chan *servicepb.ApplyRequest
}

func (s *keyedRevertServer) Apply(_ context.Context, request *servicepb.ApplyRequest) (*servicepb.ApplyResponse, error) {
	s.requests <- request

	return &servicepb.ApplyResponse{}, nil
}

// The registered CLI command changes process-global terminal output and profile settings.
func TestTransactionsRevertForwardsIdempotencyKey(t *testing.T) {
	configDir := t.TempDir()
	t.Setenv("HOME", configDir)
	t.Setenv("XDG_CONFIG_HOME", configDir)
	t.Setenv("APPDATA", configDir)
	t.Setenv("LEDGERCTL_PROFILE", "")

	fixture := &keyedRevertServer{requests: make(chan *servicepb.ApplyRequest, 1)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, fixture)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-served)
	})

	root := newRootCommand()
	root.SetArgs([]string{
		"transactions", "revert", "42", "--ledger", "ledger", "--yes",
		"--idempotency-key", "revert-42", "--server", listener.Addr().String(),
		"--insecure", "--json", "--tls-ca-cert=", "--tls-server-name=",
		"--result-file=", "--signing-key=", "--response-verify-key=", "--auth-token=test-token",
	})
	require.NoError(t, root.ExecuteContext(t.Context()))
	select {
	case request := <-fixture.requests:
		require.Equal(t, "revert-42", request.GetUnsigned().GetIdempotencyKey())
		require.Equal(t, uint64(42), request.GetUnsigned().GetRequests()[0].GetApply().GetAction().GetRevertTransaction().GetTransactionId())
	default:
		t.Fatal("revert command did not call Apply")
	}
}
