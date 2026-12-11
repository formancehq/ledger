package server

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/pkg/grpcprotocol"
	"github.com/formancehq/ledger/v3/pkg/testserver"
)

// Remote rows carry the peer service address from membership, so the leader's
// own row must use the same port family for clients to match rows by address.
func TestClusterStateLeaderRowAdvertisesPeerServiceAddress(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	lease := testserver.AllocateNodeLease()
	require.NotEqual(t, lease.Ports().GRPC(), lease.Ports().Peer())
	directory := t.TempDir()
	instruments := testserver.DefaultTestInstruments(testserver.TestNodeConfig{
		NodeID: 1, ClusterID: "cluster-state-addresses", Ports: lease.Ports(),
		DataDir: filepath.Join(directory, "data"), WalDir: filepath.Join(directory, "wal"),
	})
	instruments = append(instruments, testservice.AppendArgsInstrumentation("--bootstrap"))
	server := lease.NewService(NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
	require.NoError(t, server.Start(ctx))
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer stopCancel()
		require.NoError(t, server.Stop(stopCtx))
	})
	connection, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", lease.Ports().GRPC()),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpcprotocol.ClientOption())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })
	cluster := clusterpb.NewClusterServiceClient(connection)

	var state *clusterpb.ClusterState
	require.Eventually(t, func() bool {
		state, err = cluster.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})

		return err == nil && state.GetLeader() == 1 && len(state.GetNodes()) == 1
	}, 10*time.Second, 10*time.Millisecond)
	row := state.GetNodes()[0]
	require.Equal(t, uint64(1), row.GetId())
	host, _, err := net.SplitHostPort(row.GetRaftAddress())
	require.NoError(t, err)
	require.Equal(t, net.JoinHostPort(host, strconv.Itoa(lease.Ports().Peer())), row.GetServiceAddress())
}
