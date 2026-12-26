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
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Worker observes applied Start orders on every follower. Only the named
// executor prepares checkpoint objects; the leader owns manifest publication.
type Worker struct {
	jobs             BackupJobState
	leader           LeaderProbe
	applied          AppliedWaiter
	store            *dal.Store
	readIndex        *readstore.Store
	logger           logging.Logger
	nodeID           uint64
	credentialCipher *CredentialCipher
	readinessTimeout time.Duration
}

// AppliedWaiter reports only committed local Raft progress.
type AppliedWaiter interface {
	WaitForApplied(context.Context, uint64) error
}

func NewWorker(jobs BackupJobState, leader LeaderProbe, applied AppliedWaiter, store *dal.Store, readIndex *readstore.Store, logger logging.Logger, nodeID uint64, credentialCipher ...*CredentialCipher) *Worker {
	w := &Worker{jobs: jobs, leader: leader, applied: applied, store: store, readIndex: readIndex, logger: logger.WithField("cmp", "backup-worker"), nodeID: nodeID, readinessTimeout: 30 * time.Second}
	if len(credentialCipher) != 0 {
		w.credentialCipher = credentialCipher[0]
	}

	return w
}

type workerRun struct {
	token  ExecutorLease
	cancel context.CancelFunc
}

const (
	remoteStorageInitAttempts = 3
	remoteStorageRetryDelay   = time.Second
)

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
				if assignedRemoteJob(job, w.nodeID) {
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

func assignedRemoteJob(job *raftcmdpb.BackupJob, nodeID uint64) bool {
	if !job.GetRemoteExecution() || job.GetExecutorNodeId() != nodeID {
		return false
	}

	return job.GetDestination().GetS3() != nil || job.GetDestination().GetAzure() != nil
}

func (w *Worker) execute(ctx context.Context, job *raftcmdpb.BackupJob, token ExecutorLease) {
	storage, err := retryStorageForJob(ctx, job, func(job *raftcmdpb.BackupJob) (backupinfra.Storage, error) {
		return storageForJob(job, w.credentialCipher)
	})
	if err != nil {
		if ctx.Err() == nil {
			w.logger.WithField("error", err).Errorf("remote backup storage initialization failed")
		}

		return
	}
	w.executeWithStorage(ctx, job, token, storage)
}

func retryStorageForJob(ctx context.Context, job *raftcmdpb.BackupJob, open func(*raftcmdpb.BackupJob) (backupinfra.Storage, error)) (backupinfra.Storage, error) {
	var lastErr error
	for attempt := range remoteStorageInitAttempts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		storage, err := open(job)
		if err == nil {
			return storage, nil
		}
		lastErr = err
		if attempt+1 == remoteStorageInitAttempts {
			break
		}
		timer := time.NewTimer(remoteStorageRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()

			return nil, ctx.Err()
		case <-timer.C:
		}
	}

	return nil, fmt.Errorf("remote backup storage initialization failed after %d attempts: %w", remoteStorageInitAttempts, lastErr)
}

func (w *Worker) executeWithStorage(ctx context.Context, job *raftcmdpb.BackupJob, token ExecutorLease, storage backupinfra.Storage) {
	dst := job.GetDestination()
	w.logger.WithFields(map[string]any{"jobID": token.JobID, "executorNodeID": token.ExecutorNode, "bucketID": dst.GetBucketId()}).Infof("remote backup Start observed")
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
	incarnation, inventory, inventoryErr := nodeInventory(ctx, w.store, storage, dst, w.jobs, w.nodeID)
	var manifest *backupinfra.Manifest
	var result *backupinfra.Result
	runErr := inventoryErr
	if runErr == nil {
		manifest, result, runErr = prepareCheckpoint(ctx, w.logger, w.store, w.readIndex, storage, dst.GetBucketId(), name, incarnation, inventory)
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
