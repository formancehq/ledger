package backup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Worker observes applied Start orders on every follower. Only the named
// executor prepares checkpoint objects; the leader owns manifest publication.
type Worker struct {
	jobs             BackupJobState
	leader           LeaderProbe
	applied          AppliedWaiter
	store            *dal.Store
	logger           logging.Logger
	nodeID           uint64
	readinessTimeout time.Duration
}

// AppliedWaiter reports only committed local Raft progress.
type AppliedWaiter interface {
	WaitForApplied(context.Context, uint64) error
}

func NewWorker(jobs BackupJobState, leader LeaderProbe, applied AppliedWaiter, store *dal.Store, logger logging.Logger, nodeID uint64) *Worker {
	return &Worker{jobs: jobs, leader: leader, applied: applied, store: store, logger: logger.WithField("cmp", "backup-worker"), nodeID: nodeID, readinessTimeout: 30 * time.Second}
}

type workerRun struct {
	token  ExecutorLease
	cancel context.CancelFunc
}

// Run watches the Raft-applied job state. Polling is bounded and does not
// modify the FSM; loss of the Start job cancels checkpoint work.
func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(remotePollInterval)
	defer ticker.Stop()
	running := map[uint64]workerRun{}
	var workers sync.WaitGroup
	defer func() {
		for _, run := range running {
			run.cancel()
		}
		workers.Wait()
	}()
	for {
		active := map[uint64]*raftcmdpb.BackupJob{}
		if !w.leader.IsLeader() {
			w.jobs.ForEachActive(func(job *raftcmdpb.BackupJob) {
				if job.GetKind() == raftcmdpb.BackupKind_BACKUP_KIND_FULL && job.GetExecutorNodeId() == w.nodeID && job.GetDestination().GetS3() != nil {
					active[job.GetJobId()] = job.CloneVT()
				}
			})
		}
		for id, run := range running {
			job := active[id]
			if job == nil || job.GetStartedAtAppliedIndex() != run.token.StartIndex {
				run.cancel()
				delete(running, id)
			}
		}
		for id, job := range active {
			if _, exists := running[id]; exists {
				continue
			}
			token := ExecutorLease{JobID: id, StartIndex: job.GetStartedAtAppliedIndex(), ExecutorNode: w.nodeID}
			runCtx, cancel := context.WithCancel(ctx)
			running[id] = workerRun{token: token, cancel: cancel}
			workers.Go(func() {
				w.execute(runCtx, job, token)
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) execute(ctx context.Context, job *raftcmdpb.BackupJob, token ExecutorLease) {
	dst := job.GetDestination()
	s3 := dst.GetS3()
	storage, err := backupinfra.NewS3BackupStorage(s3.GetBucket(), s3.GetRegion(), s3.GetEndpoint(), job.GetS3AccessKeyId(), job.GetS3SecretAccessKey())
	if err != nil {
		w.logger.WithField("error", err).Errorf("remote backup storage initialization failed")

		return
	}
	w.executeWithStorage(ctx, job, token, storage)
}

func (w *Worker) executeWithStorage(ctx context.Context, job *raftcmdpb.BackupJob, token ExecutorLease, storage backupinfra.Storage) {
	dst := job.GetDestination()
	if err := awaitRemoteAssignment(ctx, storage, dst.GetBucketId(), token); err != nil {
		if ctx.Err() == nil {
			w.logger.WithField("error", err).Errorf("remote backup assignment lookup failed")
		}

		return
	}
	w.logger.WithFields(map[string]any{"jobID": token.JobID, "executorNodeID": token.ExecutorNode, "bucketID": dst.GetBucketId()}).Infof("remote backup assignment accepted")
	// A restart may observe a still-active job after the result was written.
	if existing, readErr := readRemoteResult(ctx, storage, dst.GetBucketId(), token); readErr == nil && existing != nil {
		return
	}
	// Do not renew the lease until the local Start batch is durable. A stalled
	// follower must relinquish the job so the leader can fall back locally.
	readinessCtx, cancelReadiness := context.WithTimeout(ctx, w.readinessTimeout)
	err := w.applied.WaitForApplied(readinessCtx, token.StartIndex)
	cancelReadiness()
	if err != nil {
		if ctx.Err() == nil {
			report := remoteResult{Token: token, Error: fmt.Sprintf("waiting for durable backup Start: %v", err)}
			if writeErr := writeRemoteResult(ctx, storage, dst.GetBucketId(), report); writeErr != nil {
				w.logger.WithField("error", writeErr).Errorf("remote backup readiness failure upload failed")
			}
		}

		return
	}
	if ctx.Err() != nil {
		return
	}

	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(remoteHeartbeatInterval)
		defer ticker.Stop()
		for sequence := uint64(1); ; sequence++ {
			if err := writeHeartbeat(heartbeatCtx, storage, dst.GetBucketId(), token, sequence); err != nil {
				w.logger.WithField("error", err).Errorf("remote backup heartbeat failed")
			}
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	name := fmt.Sprintf("backup-%016x", token.JobID)
	incarnation, inventory, inventoryErr := nodeInventory(w.store, w.jobs, w.nodeID)
	var manifest *backupinfra.Manifest
	var result *backupinfra.Result
	runErr := inventoryErr
	if runErr == nil {
		manifest, result, runErr = backupinfra.PrepareBackupWithInventory(ctx, w.logger, w.store, storage, dst.GetBucketId(), name, incarnation, inventory)
	}
	if ctx.Err() != nil {
		cancelHeartbeat()
		<-heartbeatDone

		return
	}
	report := remoteResult{Token: token, Manifest: manifest, Result: result, StoreIncarnation: incarnation}
	if runErr != nil {
		report.Error = runErr.Error()
	}
	if err := writeRemoteResult(ctx, storage, dst.GetBucketId(), report); err != nil && !errors.Is(err, context.Canceled) {
		w.logger.WithField("error", err).Errorf("remote backup result upload failed")
	}
	if runErr == nil && result != nil {
		w.logger.WithFields(map[string]any{"jobID": token.JobID, "filesUploaded": result.FilesUploaded, "totalFiles": result.TotalFiles}).Infof("remote backup prepared")
	}
	cancelHeartbeat()
	<-heartbeatDone
}
