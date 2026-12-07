package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// DefaultCleanupInterval is the wall-clock cadence of the cleanup loop.
// Used to pace the scan, never as part of a staleness decision.
const DefaultCleanupInterval = 30 * time.Second

//go:generate mockgen -typed -write_source_comment=false -write_package_comment=false -source=cleanup.go -destination=cleanup_generated_test.go -package=backup

// StaleProvider is the slice of the FSM state used by the cleanup loop.
// It is satisfied by *state.BackupJobsState; the indirection keeps the
// cleanup loop testable without spinning up a Machine.
type StaleProvider interface {
	ForEachActive(func(*raftcmdpb.BackupJob))
}

// LeaderProbe gates cleanup on the leader-only operation guarantee.
// On followers the FSM applies every Fail proposal we'd push, so a
// follower running cleanup would multiply the network cost without
// changing the outcome.
type LeaderProbe interface {
	IsLeader() bool
}

// LiveJobsProbe checks the complete Raft job identity so an old remote lease
// cannot make a later job with a recycled ID appear alive.
type LiveJobsProbe interface {
	IsAliveJob(job *raftcmdpb.BackupJob) bool
}

// Cleanup is the leader-only background loop that fails out orphaned
// backup jobs and reconciles publication intents left by a prior leader.
//
// What "orphaned" means here: a RUNNING entry in the FSM's
// BackupJobsState with neither a local driver nor a matching live remote
// lease observed by this leader. The local
// orphan paths are:
//
//  1. Process restart: the new process re-hydrates BackupJobsState from
//     Pebble via CacheSnapshotter.RestoreFromStore, but the executor
//     goroutine from before the restart is gone.
//  2. Leadership transfer mid-backup: the previous leader's goroutine
//     dies with its leadership context; the new leader inherits the
//     RUNNING entries through Raft but did not spawn the goroutines.
//
// In both cases the RUNNING entry has no LiveJobsProbe.IsAliveJob match.
// The cleanup tick reconciles any S3 publication intent before it can
// release the destination; without an intent it proposes Fail directly.
//
// Local liveness is observed directly from the executor registry. Remote
// liveness uses a leader-local heartbeat deadline, never an FSM wall-clock
// decision. Expiry only permits a Fail proposal; it does not fence a remote
// object-store operation already in flight.
type Cleanup struct {
	state            StaleProvider
	proposer         Proposer
	probe            LeaderProbe
	live             LiveJobsProbe
	logger           logging.Logger
	credentialCipher *CredentialCipher

	Interval time.Duration
}

// NewCleanup wires the dependencies. Defaults for Interval are filled
// in if the caller leaves them at zero so the service is usable with
// NewCleanup(...).Run(ctx) in fx.
func NewCleanup(s StaleProvider, proposer Proposer, probe LeaderProbe, live LiveJobsProbe, logger logging.Logger, credentialCipher ...*CredentialCipher) *Cleanup {
	c := &Cleanup{
		state:    s,
		proposer: proposer,
		probe:    probe,
		live:     live,
		logger:   logger.WithField("cmp", "backup-cleanup"),
		Interval: DefaultCleanupInterval,
	}
	if len(credentialCipher) != 0 {
		c.credentialCipher = credentialCipher[0]
	}

	return c
}

// Run blocks until ctx is cancelled, ticking the cleanup once per
// Interval. Each tick is a no-op when this node is not the leader —
// the followers' job-state map is a follower of the FSM's, not an
// independent observer.
func (c *Cleanup) Run(ctx context.Context) {
	if c.Interval <= 0 {
		c.Interval = DefaultCleanupInterval
	}

	ticker := time.NewTicker(c.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.tick(ctx)
		}
	}
}

func (c *Cleanup) tick(ctx context.Context) {
	if !c.probe.IsLeader() {
		return
	}

	// Collect the IDs of orphan jobs while holding the FSM's read lock
	// (via ForEachActive), then release before proposing — Propose can
	// block on Raft and we don't want to keep the lock during that.
	type orphan struct {
		jobID uint64
		kind  raftcmdpb.BackupKind
		job   *raftcmdpb.BackupJob
	}

	var orphans []orphan

	c.state.ForEachActive(func(job *raftcmdpb.BackupJob) {
		if job.GetStatus() != raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_RUNNING {
			return
		}

		jobID := job.GetJobId()
		if c.live.IsAliveJob(job) {
			return
		}

		c.logger.WithFields(map[string]any{
			"jobID":          jobID,
			"kind":           job.GetKind().String(),
			"executorNodeId": job.GetExecutorNodeId(),
		}).Infof("backup job has no live executor lease; reconciling or failing orphan")

		orphans = append(orphans, orphan{jobID: jobID, kind: job.GetKind(), job: job.CloneVT()})
	})

	for _, o := range orphans {
		if o.job.GetPublicationIntent() != nil {
			if err := c.reconcilePublication(ctx, o.job); err != nil {
				c.logger.WithFields(map[string]any{"jobID": o.jobID, "error": err}).Errorf("cleanup: publication reconciliation failed (will retry next tick)")
			}

			continue
		}
		if err := c.failOrphan(ctx, o.jobID, o.kind); err != nil {
			c.logger.WithFields(map[string]any{
				"jobID": o.jobID,
				"error": err,
			}).Errorf("cleanup: failed to propose orphan-fail (will retry next tick)")
		}
	}
}

// reconcilePublication either finalizes the intent already visible in S3 or
// changes the old manifest's ETag before releasing the destination. The
// conditional S3 write fences a delayed Put from the previous leader.
func (c *Cleanup) reconcilePublication(ctx context.Context, job *raftcmdpb.BackupJob) error {
	dst := job.GetDestination()
	if dst.GetS3() == nil && dst.GetAzure() == nil {
		return errors.New("publication intent has no object storage destination")
	}
	storage, err := storageForJob(job, c.credentialCipher)
	if err != nil {
		return err
	}

	return c.reconcilePublicationWithStorage(ctx, job, storage)
}

func (c *Cleanup) reconcilePublicationWithStorage(ctx context.Context, job *raftcmdpb.BackupJob, storage backupinfra.Storage) error {
	dst := job.GetDestination()
	versioned, ok := storage.(backupinfra.ConditionalManifestStorage)
	if !ok {
		return errors.New("backup storage has no conditional manifest operations")
	}
	key := backupinfra.ManifestKey(dst.GetBucketId())
	manifest, version, err := backupinfra.ReadManifestVersioned(ctx, versioned, key)
	if err != nil {
		return err
	}
	intent := job.GetPublicationIntent()
	prepared := intent.GetManifestJson() // Legacy inline intents remain recoverable.
	if intent.GetPreparedManifestKey() != "" {
		prepared, err = readPreparedManifest(ctx, storage, dst.GetBucketId(), intent.GetPreparedManifestKey(), intent.GetPreparedManifestSha256(), intent.GetPreparedManifestSize())
		if err != nil {
			// Without verified bytes we cannot distinguish a completed write from
			// an old manifest. Retain the job and retry after storage recovers.
			return fmt.Errorf("read committed publication intent: %w", err)
		}
	}
	actual, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if bytes.Equal(actual, prepared) {
		var result backupinfra.Result
		result.FilesUploaded = int(intent.GetFilesUploaded())       // #nosec G115 -- Successful upload counts are bounded by the manifest file count.
		result.TotalFiles = int(intent.GetTotalFiles())             // #nosec G115 -- The intent count was produced from a checkpoint file count.
		result.SSTFiles = int(intent.GetSstFiles())                 // #nosec G115 -- The intent count was produced from a checkpoint file count.
		result.SSTFilesUploaded = int(intent.GetSstFilesUploaded()) // #nosec G115 -- The intent count was produced from a checkpoint file count.
		result.TotalBytes = intent.GetTotalBytes()
		result.BytesUploaded = intent.GetBytesUploaded()
		result.SSTBytes = intent.GetSstBytes()
		result.SSTBytesUploaded = intent.GetSstBytesUploaded()
		result.LastAppliedIndex = manifest.Checkpoint.LastAppliedIndex
		result.LastLogSequence = manifest.Checkpoint.LastLogSequence
		result.LastAuditSequence = manifest.Checkpoint.LastAuditSequence

		return c.proposePublicationTerminal(ctx, fullCompleteWithVersion(job.GetJobId(), &result, version))
	}
	if version == intent.GetExpectedManifestVersion() || version == "" {
		manifest.PublicationFence = fmt.Sprintf("%016x-%016x", job.GetJobId(), job.GetStartedAtAppliedIndex())
		if err := backupinfra.WriteManifestIfVersion(ctx, versioned, key, manifest, version); err != nil {
			return fmt.Errorf("fencing previous manifest: %w", err)
		}
		manifest, version, err = backupinfra.ReadManifestVersioned(ctx, versioned, key)
		if err != nil {
			return err
		}
		actual, err = json.Marshal(manifest)
		if err != nil {
			return err
		}
		if bytes.Equal(actual, prepared) {
			return errors.New("publication won the race with the manifest fence; retry reconciliation")
		}
	}
	if version == "" {
		return errors.New("publication fence has no manifest version")
	}
	// The manifest can exceed the Raft frame limit as the SST inventory
	// grows. Persist only the fenced version; the next backup bootstraps the
	// manifest from object storage instead of copying it through Raft again.
	fail := fullFailFenced(job.GetJobId(), version)

	return c.proposePublicationTerminal(ctx, fail)
}

func (c *Cleanup) proposePublicationTerminal(ctx context.Context, populate func(*raftcmdpb.Proposal)) error {
	cmd := commands.NewTechnicalCommand()
	cmd.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentBackup)
	populate(cmd)
	if err := c.proposer.Propose(ctx, cmd); err != nil && !errors.Is(err, state.ErrBackupJobNotFound) {
		return err
	}

	return nil
}

func fullFailFenced(jobID uint64, version string) func(*raftcmdpb.Proposal) {
	return func(p *raftcmdpb.Proposal) {
		wrapFullBackupOrder(&raftcmdpb.BackupOrder{Op: &raftcmdpb.BackupOrder_Fail{Fail: &raftcmdpb.BackupOrderFail{
			JobId: jobID, Message: "orphan: publication fenced after leader change", FencedManifestVersion: version,
		}}})(p)
		p.RequiredCapabilities = []uint32{uint32(capabilities.BackupNodeAffinity)}
	}
}

func (c *Cleanup) failOrphan(ctx context.Context, jobID uint64, kind raftcmdpb.BackupKind) error {
	cmd := commands.NewTechnicalCommand()
	cmd.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentBackup)
	failMessage := "orphan: no live executor on this leader"

	switch kind {
	case raftcmdpb.BackupKind_BACKUP_KIND_FULL:
		fullFail(jobID, failMessage)(cmd)
	case raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL:
		incrementalFail(jobID, failMessage)(cmd)
	default:
		return fmt.Errorf("unknown backup kind: %v", kind)
	}

	// Route through the high-level Proposer (the bootstrap adapter
	// calls proposeTechnical). Both the Raft accept and FSM apply waits
	// are context-aware inside that helper, so leadership loss after
	// Raft accept does not pin this goroutine — important for the
	// cleanup loop which must exit promptly on fx stop.
	// An executor can commit publication intent after this tick snapshots
	// the job. A stale Fail is then rejected until reconciliation fences it.
	if err := c.proposer.Propose(ctx, cmd); err != nil && !errors.Is(err, state.ErrBackupJobNotFound) && !errors.Is(err, state.ErrBackupPublicationMustBeFenced) {
		return err
	}

	return nil
}
