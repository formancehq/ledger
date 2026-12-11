package backup

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

type historyTestServer struct {
	clusterpb.UnimplementedClusterServiceServer

	limits chan uint32
	empty  bool
}

func (s *historyTestServer) ListBackupHistory(_ context.Context, req *clusterpb.ListBackupHistoryRequest) (*clusterpb.ListBackupHistoryResponse, error) {
	s.limits <- req.GetLimit()
	if s.empty {
		return &clusterpb.ListBackupHistoryResponse{}, nil
	}

	return &clusterpb.ListBackupHistoryResponse{Entries: []*clusterpb.BackupHistoryEntry{{
		JobId: 7, Kind: "full", Status: "complete", BucketId: "backup-destination",
		ExecutorNodeId: 3, SstFiles: 10, SstFilesUploaded: 2,
		TotalBytes: 1000, BytesUploaded: 200,
	}}}, nil
}

func TestListCommandEmitsEmptyJSONArray(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	service := &historyTestServer{limits: make(chan uint32, 1), empty: true}
	clusterpb.RegisterClusterServiceServer(server, service)
	go func() { _ = server.Serve(listener) }() // Stop closes the owned listener.
	t.Cleanup(server.Stop)

	resultPath := filepath.Join(t.TempDir(), "history.json")
	require.NoError(t, os.WriteFile(resultPath, nil, 0o600))
	cmd := newListCommand()
	cmd.Flags().String("server", listener.Addr().String(), "")
	cmd.Flags().Bool("insecure", true, "")
	cmd.Flags().String("result-file", "", "")
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--json", "--result-file", resultPath})

	require.NoError(t, cmd.Execute())
	require.Equal(t, uint32(0), <-service.limits)
	payload, err := os.ReadFile(resultPath)
	require.NoError(t, err)
	require.JSONEq(t, "[]", string(payload))
}

func TestListCommandRequestsLimitAndPreservesHistoryCounters(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	service := &historyTestServer{limits: make(chan uint32, 1)}
	clusterpb.RegisterClusterServiceServer(server, service)
	go func() { _ = server.Serve(listener) }() // Stop closes the owned listener.
	t.Cleanup(server.Stop)

	resultPath := filepath.Join(t.TempDir(), "history.json")
	require.NoError(t, os.WriteFile(resultPath, nil, 0o600))
	cmd := newListCommand()
	cmd.Flags().String("server", listener.Addr().String(), "")
	cmd.Flags().Bool("insecure", true, "")
	cmd.Flags().String("result-file", "", "")
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--limit", "20", "--json", "--result-file", resultPath})

	require.NoError(t, cmd.Execute())
	require.Equal(t, uint32(20), <-service.limits)
	payload, err := os.ReadFile(resultPath)
	require.NoError(t, err)
	var entries []struct {
		JobID            uint64 `json:"jobId"`
		ExecutorNodeID   uint64 `json:"executorNodeId"`
		SSTFiles         uint64 `json:"sstFiles"`
		SSTFilesUploaded uint64 `json:"sstFilesUploaded"`
		TotalBytes       int64  `json:"totalBytes"`
		BytesUploaded    int64  `json:"bytesUploaded"`
	}
	require.NoError(t, json.Unmarshal(payload, &entries))
	require.Equal(t, uint64(7), entries[0].JobID)
	require.Equal(t, uint64(3), entries[0].ExecutorNodeID)
	require.Equal(t, uint64(10), entries[0].SSTFiles)
	require.Equal(t, uint64(2), entries[0].SSTFilesUploaded)
	require.Equal(t, int64(1000), entries[0].TotalBytes)
	require.Equal(t, int64(200), entries[0].BytesUploaded)
}
