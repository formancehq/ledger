package grpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupapp "github.com/formancehq/ledger/v3/internal/application/backup"
	"github.com/formancehq/ledger/v3/internal/infra/node"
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
	_, _, err = jobs.Start(batch, 30, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{JobId: 3, Destination: destination, ExecutorNodeId: 7})
	require.NoError(t, err)
	_, err = jobs.Complete(batch, 31, &raftcmdpb.BackupOrderComplete{JobId: 3, SegmentsUploaded: 4}, 3)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	response, err = server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{Limit: 1})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 1)
	require.Equal(t, "full", response.GetEntries()[0].GetKind())
	require.Equal(t, uint64(4), response.GetEntries()[0].GetSegmentsUploaded())
	batch = store.OpenWriteSession()
	require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{BackupHistoryLimit: 2}))
	require.NoError(t, batch.Commit())
	response, err = server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 3, "zero limit includes all retained entries")
	require.Equal(t, uint64(3), response.GetEntries()[0].GetJobId())
	response, err = server.ListBackupHistory(t.Context(), &clusterpb.ListBackupHistoryRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, response.GetEntries(), 2, "positive limit remains capped by the committed policy")
}

func TestBackupJobEntryExposesActiveAndTerminalPhasesWithoutCredentials(t *testing.T) {
	t.Parallel()
	job := &raftcmdpb.BackupJob{
		JobId: 9, Kind: raftcmdpb.BackupKind_BACKUP_KIND_FULL,
		Destination:           &raftcmdpb.BackupDestination{BucketId: "bucket"},
		Status:                raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_RUNNING,
		StartedAtAppliedIndex: 42,
		Credentials:           &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{AccessKeyId: "secret"}}},
	}
	entry, err := backupJobEntry(job)
	require.NoError(t, err)
	require.Equal(t, "running", entry.GetStatus())
	require.Equal(t, uint64(42), entry.GetStartedAtAppliedIndex())
	require.NotContains(t, entry.String(), "secret")
	job.PublicationIntent = &raftcmdpb.BackupPublicationIntent{}
	entry, err = backupJobEntry(job)
	require.NoError(t, err)
	require.Equal(t, "publishing", entry.GetStatus())
	job.Status = raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_COMPLETE
	job.DurationMs = 123
	entry, err = backupJobEntry(job)
	require.NoError(t, err)
	require.Equal(t, "complete", entry.GetStatus())
	require.Equal(t, int64(123), entry.GetDurationMs())
}

func TestGetLeaderBackupStatusWaitsForRaft(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	jobs := state.NewBackupJobsState()
	const startIndex = 42
	server := &ClusterServiceServerImpl{
		store:           store,
		backupOrchestra: backupapp.NewOrchestrator(nil, store, logging.Testing(), 7, nil, jobs, nil),
	}
	destination := &raftcmdpb.BackupDestination{BucketId: "bucket", Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "objects"}}}

	// Simulate a newly elected leader that has not applied the Start yet.
	response, err := server.getLeaderBackupStatus(ctx, startIndex, func(context.Context) (*node.ReadBarrierInfo, error) {
		return nil, node.ErrNodeSyncing
	})
	require.Nil(t, response)
	require.Equal(t, codes.Unavailable, status.Code(err))

	response, err = server.getLeaderBackupStatus(ctx, startIndex, func(context.Context) (*node.ReadBarrierInfo, error) {
		batch := store.OpenWriteSession()
		_, _, err := jobs.Start(batch, startIndex, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
			JobId: 9, Destination: destination, ExecutorNodeId: 7,
		})
		require.NoError(t, err)
		require.NoError(t, batch.Commit())

		return &node.ReadBarrierInfo{CommitIndex: startIndex, PersistedAfter: startIndex}, nil
	})
	require.NoError(t, err)
	require.Equal(t, "running", response.GetEntry().GetStatus())

	response, err = server.getLeaderBackupStatus(ctx, startIndex, func(context.Context) (*node.ReadBarrierInfo, error) {
		batch := store.OpenWriteSession()
		_, err := jobs.Complete(batch, startIndex+1, &raftcmdpb.BackupOrderComplete{JobId: 9}, 1)
		require.NoError(t, err)
		require.NoError(t, batch.Commit())
		jobs.ClearCommittedTerminalJobs(startIndex + 1)

		return &node.ReadBarrierInfo{CommitIndex: startIndex + 1, PersistedAfter: startIndex + 1}, nil
	})
	require.NoError(t, err)
	require.Equal(t, "complete", response.GetEntry().GetStatus())
}
