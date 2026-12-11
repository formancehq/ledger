package grpc

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// ListBackupHistory reads the local replica's committed terminal job history.
func (impl *ClusterServiceServerImpl) ListBackupHistory(_ context.Context, req *clusterpb.ListBackupHistoryRequest) (*clusterpb.ListBackupHistoryResponse, error) {
	policy, err := query.ReadClusterPolicy(impl.store)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read cluster policy: %v", err)
	}
	// Zero means all entries actually retained.
	limit := uint64(0)
	if requested := uint64(req.GetLimit()); requested != 0 {
		limit = state.DefaultBackupHistoryLimit
		if policy.GetBackupHistoryLimit() != 0 {
			limit = policy.GetBackupHistoryLimit()
		}
		limit = min(limit, requested)
	}
	reader, err := impl.store.NewDirectReadHandle()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "open backup history: %v", err)
	}
	jobs, readErr := query.ListBackupHistory(reader, limit)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, status.Errorf(codes.Internal, "read backup history: %v", readErr)
	}
	if closeErr != nil {
		return nil, status.Errorf(codes.Internal, "close backup history: %v", closeErr)
	}
	response := &clusterpb.ListBackupHistoryResponse{Entries: make([]*clusterpb.BackupHistoryEntry, 0, len(jobs))}
	for _, job := range jobs {
		entry, err := backupJobEntry(job)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		response.Entries = append(response.Entries, entry)
	}

	return response, nil
}

func backupJobEntry(job *raftcmdpb.BackupJob) (*clusterpb.BackupHistoryEntry, error) {
	if job.GetKind() != raftcmdpb.BackupKind_BACKUP_KIND_FULL {
		return nil, fmt.Errorf("unexpected backup kind %s", job.GetKind())
	}
	var phase string
	switch job.GetStatus() {
	case raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_RUNNING:
		phase = "running"
		if job.GetPublicationIntent() != nil {
			phase = "publishing"
		}
	case raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_COMPLETE:
		phase = "complete"
	case raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_FAILED:
		phase = "failed"
	default:
		return nil, fmt.Errorf("unexpected backup status %s", job.GetStatus())
	}

	return &clusterpb.BackupHistoryEntry{
		JobId: job.GetJobId(), BucketId: job.GetDestination().GetBucketId(),
		ExecutorNodeId: job.GetExecutorNodeId(), Status: phase, Kind: "full", FailureMessage: job.GetFailureMessage(),
		StartedAtAppliedIndex: job.GetStartedAtAppliedIndex(), CompletedAtAppliedIndex: job.GetCompletedAtAppliedIndex(),
		FilesUploaded: job.GetFilesUploaded(), TotalFiles: job.GetTotalFiles(),
		SstFiles: job.GetSstFiles(), SstFilesUploaded: job.GetSstFilesUploaded(),
		TotalBytes: job.GetTotalBytes(), BytesUploaded: job.GetBytesUploaded(),
		SstBytes: job.GetSstBytes(), SstBytesUploaded: job.GetSstBytesUploaded(),
		LastLogSequence: job.GetLastLogSequence(), LastAuditSequence: job.GetLastAuditSequence(),
		LastAppliedIndex: job.GetLastAppliedIndex(), SegmentsUploaded: job.GetSegmentsUploaded(),
		DurationMs: job.GetDurationMs(),
	}, nil
}

// GetBackupStatus returns the Raft-applied active state or retained history.
// The leader confirms its read with Raft before returning a status.
func (impl *ClusterServiceServerImpl) GetBackupStatus(ctx context.Context, req *clusterpb.GetBackupStatusRequest) (*clusterpb.GetBackupStatusResponse, error) {
	if req.GetStartedAtAppliedIndex() == 0 {
		return nil, status.Error(codes.InvalidArgument, "backup start index is required")
	}
	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.GetBackupStatus(ctx, req)
	}

	return impl.getLeaderBackupStatus(ctx, req.GetStartedAtAppliedIndex(), impl.node.ReadIndexAndWait)
}

func (impl *ClusterServiceServerImpl) getLeaderBackupStatus(ctx context.Context, startIndex uint64, readBarrier func(context.Context) (*node.ReadBarrierInfo, error)) (*clusterpb.GetBackupStatusResponse, error) {
	if _, err := readBarrier(ctx); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, status.FromContextError(err).Err()
		}

		return nil, status.Errorf(codes.Unavailable, "confirm backup status with Raft: %v", err)
	}

	if job := impl.backupOrchestra.ActiveJob(startIndex); job != nil {
		entry, err := backupJobEntry(job)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		return &clusterpb.GetBackupStatusResponse{Entry: entry}, nil
	}
	reader, err := impl.store.NewDirectReadHandle()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "open backup history: %v", err)
	}
	jobs, readErr := query.ListBackupHistory(reader, 0)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, status.Errorf(codes.Internal, "read backup history: %v", readErr)
	}
	if closeErr != nil {
		return nil, status.Errorf(codes.Internal, "close backup history: %v", closeErr)
	}
	for _, job := range jobs {
		if job.GetStartedAtAppliedIndex() == startIndex {
			entry, err := backupJobEntry(job)
			if err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}

			return &clusterpb.GetBackupStatusResponse{Entry: entry}, nil
		}
	}

	return nil, status.Error(codes.NotFound, "backup job is not active or retained")
}
