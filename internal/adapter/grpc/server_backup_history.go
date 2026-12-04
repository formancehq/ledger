package grpc

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	// Zero means all entries actually retained, including history written
	// before the retention capability activated on every voter.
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
		var result string
		var kind string
		switch job.GetKind() {
		case raftcmdpb.BackupKind_BACKUP_KIND_FULL:
			kind = "full"
		case raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL:
			kind = "incremental"
		default:
			return nil, status.Error(codes.Internal, fmt.Sprintf("unexpected backup kind %s", job.GetKind()))
		}
		switch job.GetStatus() {
		case raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_COMPLETE:
			result = "complete"
		case raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_FAILED:
			result = "failed"
		default:
			return nil, status.Error(codes.Internal, fmt.Sprintf("unexpected terminal backup status %s", job.GetStatus()))
		}
		response.Entries = append(response.Entries, &clusterpb.BackupHistoryEntry{
			JobId: job.GetJobId(), BucketId: job.GetDestination().GetBucketId(),
			ExecutorNodeId: job.GetExecutorNodeId(), Status: result, Kind: kind, FailureMessage: job.GetFailureMessage(),
			StartedAtAppliedIndex: job.GetStartedAtAppliedIndex(), CompletedAtAppliedIndex: job.GetCompletedAtAppliedIndex(),
			FilesUploaded: job.GetFilesUploaded(), TotalFiles: job.GetTotalFiles(),
			SstFiles: job.GetSstFiles(), SstFilesUploaded: job.GetSstFilesUploaded(),
			TotalBytes: job.GetTotalBytes(), BytesUploaded: job.GetBytesUploaded(),
			SstBytes: job.GetSstBytes(), SstBytesUploaded: job.GetSstBytesUploaded(),
			LastLogSequence: job.GetLastLogSequence(), LastAuditSequence: job.GetLastAuditSequence(),
			LastAppliedIndex: job.GetLastAppliedIndex(),
			SegmentsUploaded: job.GetSegmentsUploaded(),
		})
	}

	return response, nil
}
