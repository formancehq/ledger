package cluster

import (
	"context"
	"encoding/hex"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

type forgetRemovedTestServer struct {
	clusterpb.UnimplementedClusterServiceServer

	requests chan *clusterpb.ForgetRemovedRequest
}

func (s *forgetRemovedTestServer) ForgetRemoved(_ context.Context, req *clusterpb.ForgetRemovedRequest) (*clusterpb.ForgetRemovedResponse, error) {
	s.requests <- req

	return &clusterpb.ForgetRemovedResponse{}, nil
}

func TestForgetRemovedCommandSendsExactIdentity(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	service := &forgetRemovedTestServer{requests: make(chan *clusterpb.ForgetRemovedRequest, 1)}
	clusterpb.RegisterClusterServiceServer(server, service)
	go func() { _ = server.Serve(listener) }() // Stop closes the owned listener.
	t.Cleanup(server.Stop)
	cmd := NewForgetRemovedCommand()
	cmd.Flags().String("server", listener.Addr().String(), "")
	cmd.Flags().Bool("insecure", true, "")
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"4294967297", "00112233445566778899aabbccddeeff"})
	require.NoError(t, cmd.Execute())
	request := <-service.requests
	require.Equal(t, uint64(4294967297), request.GetNodeId())
	want, err := hex.DecodeString("00112233445566778899aabbccddeeff")
	require.NoError(t, err)
	require.Equal(t, want, request.GetInstanceId())
}

func TestForgetRemovedCommandRejectsUnsafeIdentityBeforeRPC(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ node, instance, want string }{
		{"0", "00112233445566778899aabbccddeeff", "non-zero"},
		{"3", "not-hex", "32 hexadecimal"},
		{"3", "00112233445566778899aabbccddee", "32 hexadecimal"},
	} {
		t.Run(tc.node+"/"+tc.instance, func(t *testing.T) {
			t.Parallel()
			cmd := NewForgetRemovedCommand()
			cmd.SetArgs([]string{tc.node, tc.instance})
			require.ErrorContains(t, cmd.Execute(), tc.want)
		})
	}
	registered, _, err := NewCommand().Find([]string{"forget-removed"})
	require.NoError(t, err)
	require.Equal(t, "forget-removed", registered.Name())
}
