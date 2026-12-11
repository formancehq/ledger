package backup

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

type statusTestServer struct {
	clusterpb.UnimplementedClusterServiceServer

	requested chan uint64
}

func (s *statusTestServer) GetBackupStatus(_ context.Context, req *clusterpb.GetBackupStatusRequest) (*clusterpb.GetBackupStatusResponse, error) {
	s.requested <- req.GetStartedAtAppliedIndex()

	return &clusterpb.GetBackupStatusResponse{Entry: &clusterpb.BackupHistoryEntry{
		JobId: 7, StartedAtAppliedIndex: 42, Status: "complete", BucketId: "bucket",
		ExecutorNodeId: 3, SstFiles: 10, SstFilesUploaded: 2, BytesUploaded: 123,
	}}, nil
}

func TestStatusCommandReadsJobByStartIndex(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	service := &statusTestServer{requested: make(chan uint64, 1)}
	clusterpb.RegisterClusterServiceServer(server, service)
	go func() { _ = server.Serve(listener) }() // Stop closes the owned listener.
	t.Cleanup(server.Stop)
	cmd := newStatusCommand()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.Flags().String("server", listener.Addr().String(), "")
	cmd.Flags().Bool("insecure", true, "")
	cmd.SetArgs([]string{"42"})
	require.NoError(t, cmd.Execute())
	require.Equal(t, uint64(42), <-service.requested)
	require.Contains(t, output.String(), "Backup 42: complete")
	require.Contains(t, output.String(), "SST reused: 8/10")
}
