package store

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

type asyncBackupServer struct {
	clusterpb.UnimplementedClusterServiceServer

	starts atomic.Int32
	polls  atomic.Int32
}

func (s *asyncBackupServer) StartBackup(_ context.Context, _ *clusterpb.BackupRequest) (*clusterpb.StartBackupResponse, error) {
	s.starts.Add(1)

	return &clusterpb.StartBackupResponse{JobId: 7, StartedAtAppliedIndex: 42}, nil
}

func (s *asyncBackupServer) GetBackupStatus(_ context.Context, req *clusterpb.GetBackupStatusRequest) (*clusterpb.GetBackupStatusResponse, error) {
	if req.GetStartedAtAppliedIndex() != 42 {
		return nil, nil
	}
	phase := "running"
	if s.polls.Add(1) > 1 {
		phase = "complete"
	}

	return &clusterpb.GetBackupStatusResponse{Entry: &clusterpb.BackupHistoryEntry{
		JobId: 7, StartedAtAppliedIndex: 42, Status: phase,
		FilesUploaded: 3, TotalFiles: 10, DurationMs: 1200,
	}}, nil
}

func TestBackupCommandAsyncAndSync(t *testing.T) {
	t.Parallel()
	for _, synchronous := range []bool{false, true} {
		t.Run(map[bool]string{false: "async", true: "sync"}[synchronous], func(t *testing.T) {
			t.Parallel()
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			service := &asyncBackupServer{}
			clusterpb.RegisterClusterServiceServer(server, service)
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			resultPath := filepath.Join(t.TempDir(), "result.json")
			require.NoError(t, os.WriteFile(resultPath, nil, 0o600))
			cmd := NewBackupCommand()
			cmd.Flags().String("server", listener.Addr().String(), "")
			cmd.Flags().Bool("insecure", true, "")
			cmd.Flags().String("result-file", "", "")
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			args := []string{"--driver", "s3", "--s3-bucket", "bucket", "--json", "--result-file", resultPath}
			if synchronous {
				args = append(args, "--sync")
			}
			cmd.SetArgs(args)
			require.NoError(t, cmd.Execute())
			require.Equal(t, int32(1), service.starts.Load())
			if synchronous {
				require.GreaterOrEqual(t, service.polls.Load(), int32(2))
			} else {
				require.Zero(t, service.polls.Load())
			}
			data, err := os.ReadFile(resultPath)
			require.NoError(t, err)
			var result map[string]any
			require.NoError(t, json.Unmarshal(data, &result))
			if synchronous {
				require.Equal(t, float64(3), result["filesUploaded"])
			} else {
				require.Equal(t, float64(42), result["backupId"])
			}
		})
	}
}
