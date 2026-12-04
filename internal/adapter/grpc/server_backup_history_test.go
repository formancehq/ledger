package grpc

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestListBackupHistoryNewestFirstAndBounded(t *testing.T) {
	t.Parallel()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	jobs := state.NewBackupJobsState()
	destination := &raftcmdpb.BackupDestination{BucketId: "bucket", Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "objects"}}}
	for id := uint64(1); id <= 2; id++ {
		batch := store.OpenWriteSession()
		_, _, err := jobs.Start(batch, id*10, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{JobId: id, Destination: destination, ExecutorNodeId: 7})
		require.NoError(t, err)
		_, err = jobs.Fail(batch, id*10+1, &raftcmdpb.BackupOrderFail{JobId: id, Message: "upload failed"}, 2)
		require.NoError(t, err)
		require.NoError(t, batch.Commit())
	}
	server := &ClusterServiceServerImpl{store: store}
	response, err := server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{Limit: 1})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 1)
	require.Equal(t, uint64(2), response.GetEntries()[0].GetJobId())
	require.Equal(t, "failed", response.GetEntries()[0].GetStatus())
	require.Equal(t, "upload failed", response.GetEntries()[0].GetFailureMessage())
	require.Equal(t, "bucket", response.GetEntries()[0].GetBucketId())
	require.Equal(t, "full", response.GetEntries()[0].GetKind())

	batch := store.OpenWriteSession()
	_, _, err = jobs.Start(batch, 30, raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL, &raftcmdpb.BackupOrderStart{JobId: 3, Destination: destination, ExecutorNodeId: 7})
	require.NoError(t, err)
	_, err = jobs.Complete(batch, 31, &raftcmdpb.BackupOrderComplete{JobId: 3, SegmentsUploaded: 4}, 3)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	response, err = server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{Limit: 1})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 1)
	require.Equal(t, "incremental", response.GetEntries()[0].GetKind())
	require.Equal(t, uint64(4), response.GetEntries()[0].GetSegmentsUploaded())
	batch = store.OpenWriteSession()
	require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{BackupHistoryLimit: 2}))
	require.NoError(t, batch.Commit())
	response, err = server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 3, "zero limit includes entries retained before capability activation")
	require.Equal(t, uint64(3), response.GetEntries()[0].GetJobId())
	response, err = server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 2, "positive limit remains capped by the committed policy")
}
