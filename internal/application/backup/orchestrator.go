// Package backup is the application-layer orchestrator for FSM-managed
// backup jobs.
//
// The infrastructure-layer package internal/infra/backup still owns the
// actual upload work (checkpoint + diff + S3 / filesystem driver). This
// layer wraps it with the Raft side: proposing BackupOrder.Start to
// open a job, running the inner driver, then proposing Complete / Fail
// at the end.
//
// Leader admission checks and reserves a case-folded destination identity
// before object storage access. The FSM enforces the same exclusion when
// it applies Start and stores the job under its persisted destination key.
//
// Liveness — "is the executor goroutine still alive?" — is observed
// in-memory through the ExecutorRegistry below. The cleanup loop reads
// from this registry rather than inferring liveness from FSM-side
// progress staleness. The split is durable state for the work item and
// in-memory presence for "is someone working on it".
package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// TerminalProposeTimeout caps the time the orchestrator spends pushing
// a terminal Complete or Fail through Raft once the side effect
// (uploaded manifest, or upload failure) has already happened. A bare
// context.Background() would leak the handler goroutine forever if
// leadership is lost mid-propose; a client-bound context would skip
// the propose entirely on RPC cancellation, leaving the FSM slot
// stuck RUNNING until cleanup eventually fails it. The bounded
// background context covers both gaps with a single budget.
const TerminalProposeTimeout = 30 * time.Second

const backupStartTimeout = 30 * time.Second

type backupStartFailure struct {
	cause    error
	timedOut bool
}

func (e *backupStartFailure) Error() string { return fmt.Sprintf("propose backup start: %v", e.cause) }
func (e *backupStartFailure) Unwrap() error { return e.cause }

type backupCompleteFailure struct{ cause error }

func (e *backupCompleteFailure) Error() string {
	return fmt.Sprintf("propose backup complete: %v", e.cause)
}
func (e *backupCompleteFailure) Unwrap() error { return e.cause }

//go:generate mockgen -typed -write_source_comment=false -write_package_comment=false -source=orchestrator.go -destination=orchestrator_generated_test.go -package=backup

// Proposer is the high-level proposal API the orchestrator depends on.
// Implementations route the proposal through proposeTechnical, which
// (a) serialises the IndexTracker increment with the Raft propose under
// the tracker mutex — same discipline as every other technical proposal,
// closing the window where a backup proposal could hand an admission
// proposal a stale PredictedIndex — and (b) waits via WaitContext so
// leadership loss after Raft accept does not pin the caller goroutine.
//
// The concrete adapter lives in internal/bootstrap (backupProposer);
// the application layer is decoupled from plan to avoid the import
// cycle (plan imports state for ApplyResult).
type Proposer interface {
	Propose(ctx context.Context, cmd *raftcmdpb.Proposal) error
}

// ExecutorRegistry tracks local driver goroutines and leader-observed remote
// leases. Cleanup asks it whether a job still has a live executor. Remote
// expiry is only a liveness hint; it cannot authorize object-store writes.
//
// The registry remains leader-local. A leadership transition clears remote
// leases; the new leader must re-establish ownership before preserving any
// inherited RUNNING job.
type ExecutorRegistry struct {
	mu     sync.RWMutex
	jobs   map[uint64]struct{}
	remote map[uint64]remoteExecutorLease
	now    func() time.Time
}

// ExecutorLease identifies one Raft-accepted backup execution. The applied
// index distinguishes a later job even if a job ID is ever reused.
type ExecutorLease struct {
	JobID        uint64
	StartIndex   uint64
	ExecutorNode uint64
}

type remoteExecutorLease struct {
	token     ExecutorLease
	expiresAt time.Time
}

// NewExecutorRegistry returns an empty registry.
func NewExecutorRegistry() *ExecutorRegistry {
	return &ExecutorRegistry{
		jobs:   map[uint64]struct{}{},
		remote: map[uint64]remoteExecutorLease{},
		now:    time.Now,
	}
}

// PromoteRemote atomically replaces the temporary local Start marker with the
// remote lease, so cleanup never sees an unowned RUNNING job between them.
func (r *ExecutorRegistry) PromoteRemote(token ExecutorLease, ttl time.Duration) bool {
	if token.JobID == 0 || token.StartIndex == 0 || token.ExecutorNode == 0 || ttl <= 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.jobs[token.JobID]; !ok {
		return false
	}
	delete(r.jobs, token.JobID)
	r.remote[token.JobID] = remoteExecutorLease{token: token, expiresAt: r.now().Add(ttl)}

	return true
}

// RenewRemote accepts a heartbeat only for the exact current generation.
func (r *ExecutorRegistry) RenewRemote(token ExecutorLease, ttl time.Duration) bool {
	if ttl <= 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	lease, ok := r.remote[token.JobID]
	if !ok || lease.token != token || !r.now().Before(lease.expiresAt) {
		return false
	}
	lease.expiresAt = r.now().Add(ttl)
	r.remote[token.JobID] = lease

	return true
}

// TakeOverRemote transfers a completed follower's lease to the coordinator
// while it validates, publishes and commits the result. Heartbeats stop once
// the follower reports completion, but cleanup must still see a live owner.
func (r *ExecutorRegistry) TakeOverRemote(token ExecutorLease) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	lease, ok := r.remote[token.JobID]
	if !ok || lease.token != token || !r.now().Before(lease.expiresAt) {
		return false
	}
	delete(r.remote, token.JobID)
	r.jobs[token.JobID] = struct{}{}

	return true
}

// RevokeRemote cannot remove a later generation that reused the job ID.
func (r *ExecutorRegistry) RevokeRemote(token ExecutorLease) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if lease, ok := r.remote[token.JobID]; ok && lease.token == token {
		delete(r.remote, token.JobID)
	}
}

// ClearRemote invalidates heartbeats from a previous leadership term.
func (r *ExecutorRegistry) ClearRemote() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.remote)
}

// tryRegister adds jobID to the live set and returns true if the
// caller is the one that put it there. A subsequent register call for
// the same jobID returns false — the caller must NOT deregister at exit
// (the previous registrar still owns the marker). This protects against
// the crypto/rand jobID collision: when two orchestrator goroutines
// happen to generate the same jobID, the FSM rejects all but one of
// them; the loser must not pull the winner's liveness entry out from
// under it. Cases:
//   - winner: tryRegister=true → defers deregister, FSM accepts, runs.
//   - loser, same destination: tryRegister=false → FSM returns
//     ErrBackupInProgress (destination busy check runs before the
//     job_id check); skipping the deregister keeps the winner alive.
//   - loser, different destination: tryRegister=false → FSM returns
//     ErrBackupJobIDCollision; same outcome via the same skip.
func (r *ExecutorRegistry) tryRegister(jobID uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.jobs[jobID]; exists {
		return false
	}

	r.jobs[jobID] = struct{}{}

	return true
}

func (r *ExecutorRegistry) deregister(jobID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.jobs, jobID)
}

// IsAliveJob accepts a local coordinator marker or a remote lease matching
// the Raft job's full generation. A stale remote lease cannot suppress cleanup.
func (r *ExecutorRegistry) IsAliveJob(job *raftcmdpb.BackupJob) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if _, ok := r.jobs[job.GetJobId()]; ok {
		return true
	}
	lease, ok := r.remote[job.GetJobId()]

	return ok && lease.token == (ExecutorLease{
		JobID: job.GetJobId(), StartIndex: job.GetStartedAtAppliedIndex(), ExecutorNode: job.GetExecutorNodeId(),
	}) && r.now().Before(lease.expiresAt)
}

// Orchestrator drives the FSM lifecycle of a backup job. The caller
// (today: the gRPC handlers on the leader) holds the connection open
// while the job runs; the orchestrator emits proposals on its behalf.
//
// Backups run under a leadership-scoped context. When leadership
// transfers, OnLeadershipChange(false) cancels that context, which
// propagates to every in-flight RunBackup, aborts the
// S3 SDK request mid-flight, and lets the goroutine exit promptly.
// Without this, an old leader's executor would keep writing to S3
// while the new leader's cleanup loop frees the destination slot —
// the second writer race flemzord raised on PR #401.
type Orchestrator struct {
	proposer         Proposer
	store            *dal.Store
	readIndex        *readstore.Store
	logger           logging.Logger
	nodeID           uint64
	registry         *ExecutorRegistry
	jobs             BackupJobState
	memberIDs        func() []uint64
	credentialCipher *CredentialCipher
	waitLeaderReady  func(context.Context) error
	destinations     map[string]struct{}

	// destinationMu guards local destination admission independently from leadership callbacks.
	destinationMu sync.Mutex

	// mu guards leaderCtx / leaderCancel. RunBackup reads
	// leaderCtx once and derive a child context for the run; the read
	// is under the lock so a concurrent OnLeadershipChange cannot
	// swap leaderCtx in the middle of the read.
	mu           sync.Mutex
	leaderCtx    context.Context
	leaderCancel context.CancelFunc
}

// NewOrchestrator wires the dependencies. nodeID is stamped onto each
// Start proposal so operator-facing history shows which node drove the
// job. jobs is the Raft-applied job view; memberIDs supplies committed
// membership so executor affinity falls back only after node removal.
//
// The orchestrator starts in a non-leader state: leaderCtx is an
// already-cancelled context, so any RunBackup called
// before OnLeadershipChange(true) returns immediately with the
// cancellation error. Bootstrap calls OnLeadershipChange on startup
// (and on every transition thereafter) so the orchestrator's state
// tracks the node's actual leadership.
func NewOrchestrator(proposer Proposer, store *dal.Store, readIndex *readstore.Store, logger logging.Logger, nodeID uint64, registry *ExecutorRegistry, jobs BackupJobState, memberIDs func() []uint64, credentialCipher ...*CredentialCipher) *Orchestrator {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	o := &Orchestrator{
		proposer:     proposer,
		store:        store,
		readIndex:    readIndex,
		logger:       logger.WithField("cmp", "backup-orchestrator"),
		nodeID:       nodeID,
		registry:     registry,
		jobs:         jobs,
		memberIDs:    memberIDs,
		destinations: make(map[string]struct{}),
		leaderCtx:    cancelled,
		leaderCancel: cancel,
	}
	if len(credentialCipher) != 0 {
		o.credentialCipher = credentialCipher[0]
	}

	return o
}

// SetLeaderReadyWaiter installs the node readiness check before the orchestrator is shared.
func (o *Orchestrator) SetLeaderReadyWaiter(wait func(context.Context) error) {
	o.waitLeaderReady = wait
}

func (o *Orchestrator) reserveDestination(dst *raftcmdpb.BackupDestination) (string, error) {
	key := admissionDestinationKey(dst)
	o.destinationMu.Lock()
	defer o.destinationMu.Unlock()

	if _, exists := o.destinations[key]; exists {
		return "", state.ErrBackupInProgress
	}
	if o.jobs != nil {
		var activeDestinations []*raftcmdpb.BackupDestination
		if provider, ok := o.jobs.(interface {
			ActiveDestinations() []*raftcmdpb.BackupDestination
		}); ok {
			activeDestinations = provider.ActiveDestinations()
		} else {
			o.jobs.ForEachActive(func(job *raftcmdpb.BackupJob) {
				activeDestinations = append(activeDestinations, job.GetDestination())
			})
		}
		if activeDestinationMatches(activeDestinations, key, admissionDestinationKey) {
			return "", state.ErrBackupInProgress
		}
	}
	o.destinations[key] = struct{}{}

	return key, nil
}

// activeDestinationMatches hashes at most one identity per active job and
// stops at the first match. The caller snapshots the active jobs before this
// scan, so no FSM registry lock is held while identities are computed.
func activeDestinationMatches(destinations []*raftcmdpb.BackupDestination, key string, identity func(*raftcmdpb.BackupDestination) string) bool {
	for _, destination := range destinations {
		if identity(destination) == key {
			return true
		}
	}

	return false
}

func (o *Orchestrator) releaseDestination(key string) {
	o.destinationMu.Lock()
	defer o.destinationMu.Unlock()
	delete(o.destinations, key)
}

// Registry exposes the in-memory executor registry. The cleanup loop
// uses it to tell orphan jobs from live ones.
func (o *Orchestrator) Registry() *ExecutorRegistry { return o.registry }

// ActiveJob returns a detached job for the exact Raft generation. During a
// terminal commit it returns a redacted running projection until history is
// durable. Callers must expose only an explicitly redacted projection.
func (o *Orchestrator) ActiveJob(startIndex uint64) *raftcmdpb.BackupJob {
	return o.jobs.StatusByStartIndex(startIndex)
}

// OnLeadershipChange is wired by bootstrap onto every node leadership
// transition. On gain: install a fresh leaderCtx so subsequent
// RunBackup calls run under a context that survives
// only while this node is leader. On loss: cancel that context — every
// in-flight upload's runCtx unblocks, the S3 SDK aborts its request,
// the executor goroutine returns runErr and deregisters itself. The
// proposeTerminal call on the way out also fails (we are no longer
// leader to propose) and is logged but not retried; the new leader's
// cleanup loop then proposes Fail for the orphan it inherited via FSM
// state.
func (o *Orchestrator) OnLeadershipChange(isLeader bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.leaderCancel()
	o.registry.ClearRemote()

	if isLeader {
		o.leaderCtx, o.leaderCancel = context.WithCancel(context.Background())
	}
}

// runContext returns a context that is cancelled when either the
// caller's ctx ends OR leadership is lost. The returned cancel must
// be called by the caller (deferred) to release the watcher goroutine
// even on the happy path.
func (o *Orchestrator) runContext(ctx context.Context) (context.Context, context.CancelFunc, context.Context) {
	o.mu.Lock()
	leaderCtx := o.leaderCtx
	o.mu.Unlock()

	return o.runContextForGeneration(ctx, leaderCtx)
}

// runContextForGeneration binds this attempt to the leader generation that
// passed readiness, even if leadership changes while admission reads state.
func (o *Orchestrator) runContextForGeneration(ctx context.Context, leaderCtx context.Context) (context.Context, context.CancelFunc, context.Context) {
	runCtx, cancel := context.WithCancel(ctx)

	go func() {
		select {
		case <-leaderCtx.Done():
			cancel()
		case <-runCtx.Done():
		}
	}()

	return runCtx, cancel, leaderCtx
}

func (o *Orchestrator) waitForLeaderReady(ctx context.Context, generation context.Context) error {
	if o.waitLeaderReady != nil {
		if err := o.waitLeaderReady(ctx); err != nil {
			return err
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.leaderCtx != generation || generation.Err() != nil {
		return context.Canceled
	}

	return ctx.Err()
}

// RunBackup proposes BackupOrder.Start, drives backup.RunBackup
// to upload checkpoint files, and proposes Complete (or Fail). It is
// the FSM-managed equivalent of what gRPC.ClusterService.Backup used
// to do inline behind an in-memory mutex.
//
// dst carries the destination tuple; the caller is responsible for
// translating an RPC request into it. storage is the already-configured
// driver (s3, filesystem...) that the inner runner uploads against.
// credentials carries the provider authentication for the selected executor
// without making it part of the destination identity.
func (o *Orchestrator) RunBackup(ctx context.Context, dst *raftcmdpb.BackupDestination, storage backup.Storage, credentials *raftcmdpb.BackupCredentials) (*backup.Result, error) {
	type outcome struct {
		result *backup.Result
		err    error
	}
	done := make(chan outcome, 1)
	dst, credentials = dst.CloneVT(), credentials.CloneVT()
	go func() {
		result, err := o.runBackup(ctx, dst, storage, credentials, nil)
		done <- outcome{result, err}
	}()
	select {
	case completed := <-done:
		return completed.result, completed.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type startOutcome struct {
	job *raftcmdpb.BackupJob
	err error
}

// StartBackup waits for the durable Start, then leaves execution attached to
// leadership rather than to the caller's RPC context.
func (o *Orchestrator) StartBackup(ctx context.Context, dst *raftcmdpb.BackupDestination, storage backup.Storage, credentials *raftcmdpb.BackupCredentials) (*raftcmdpb.BackupJob, error) {
	started := make(chan startOutcome, 1)
	var notify sync.Once
	send := func(outcome startOutcome) { notify.Do(func() { started <- outcome }) }
	go func() {
		_, err := o.runBackup(ctx, dst.CloneVT(), storage, credentials.CloneVT(), func(job *raftcmdpb.BackupJob) {
			send(startOutcome{job: job})
		})
		if err != nil {
			send(startOutcome{err: err})
			o.logger.WithField("error", err).Errorf("asynchronous backup failed")
		}
	}()
	select {
	case outcome := <-started:
		return outcome.job, outcome.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (o *Orchestrator) runBackup(ctx context.Context, dst *raftcmdpb.BackupDestination, storage backup.Storage, credentials *raftcmdpb.BackupCredentials, onStarted func(*raftcmdpb.BackupJob)) (_ *backup.Result, attemptErr error) {
	o.mu.Lock()
	generation := o.leaderCtx
	o.mu.Unlock()
	if err := o.waitForLeaderReady(ctx, generation); err != nil {
		return nil, fmt.Errorf("waiting for leader readiness: %w", err)
	}
	destinationKey, admissionErr := o.reserveDestination(dst)
	if admissionErr != nil {
		return nil, fmt.Errorf("admit backup destination: %w", admissionErr)
	}
	defer func() {
		var startFailure *backupStartFailure
		if errors.As(attemptErr, &startFailure) && startFailure.timedOut {
			// A timeout cannot rule out late apply. Keep the reservation until
			// the next leader generation, whose readiness check catches up
			// before scanning the active jobs.
			context.AfterFunc(generation, func() { o.releaseDestination(destinationKey) })

			return
		}
		o.releaseDestination(destinationKey)
	}()

	var previous *backup.Manifest
	var version string
	var conditional backup.ConditionalManifestStorage
	var err error
	if dst.GetS3() != nil || dst.GetAzure() != nil {
		conditional, _ = storage.(backup.ConditionalManifestStorage)
	}
	if (dst.GetS3() != nil || dst.GetAzure() != nil) && conditional == nil {
		return nil, errors.New("backup inventory requires conditional manifest storage")
	}
	if conditional != nil {
		state, ok := o.jobs.(publishedState)
		if !ok {
			return nil, errors.New("backup requires Raft publication state")
		}
		if published := state.PublishedByDestination(dst); published != nil && published.GetPreparedManifestKey() != "" {
			manifestData, readErr := readPreparedManifest(ctx, storage, dst.GetBucketId(), published.GetPreparedManifestKey(), published.GetPreparedManifestSha256(), published.GetPreparedManifestSize())
			if readErr != nil {
				return nil, fmt.Errorf("read committed backup manifest: %w", readErr)
			}
			previous, err = backup.DecodeManifest(manifestData)
			if err != nil {
				return nil, fmt.Errorf("decode committed backup manifest: %w", err)
			}
			version = published.GetManifestVersion()
		}
		if previous == nil {
			previous, version, err = backup.ReadManifestVersioned(ctx, conditional, backup.ManifestKey(dst.GetBucketId()))
			if err != nil {
				return nil, fmt.Errorf("read previous backup manifest: %w", err)
			}
		}
	}
	executor := o.nodeID
	if conditional != nil && o.jobs != nil && previous != nil && previous.ExecutorNodeID != 0 {
		executor = previous.ExecutorNodeID
		// A committed removal ends the affinity. An unreachable member remains
		// selected so its failure is reported instead of hidden by a retry.
		if o.memberIDs != nil {
			members := o.memberIDs()
			if len(members) != 0 && !slices.Contains(members, executor) {
				o.logger.WithFields(map[string]any{"previousExecutorNodeID": executor, "replacementExecutorNodeID": o.nodeID, "bucketID": dst.GetBucketId()}).Infof("backup executor removed; selecting leader")
				executor = o.nodeID
			}
		}
	}
	o.logger.WithFields(map[string]any{"executorNodeID": executor, "coordinatorNodeID": o.nodeID, "remote": executor != o.nodeID, "bucketID": dst.GetBucketId()}).Infof("backup executor selected")

	return o.runBackupOnceWithStart(ctx, generation, dst, storage, conditional, previous, version, executor, credentials, onStarted)
}

func (o *Orchestrator) runBackupOnce(ctx context.Context, dst *raftcmdpb.BackupDestination, storage backup.Storage, conditional backup.ConditionalManifestStorage, previous *backup.Manifest, version string, executor uint64, credentials *raftcmdpb.BackupCredentials) (*backup.Result, error) {
	o.mu.Lock()
	generation := o.leaderCtx
	o.mu.Unlock()

	return o.runBackupOnceWithStart(ctx, generation, dst, storage, conditional, previous, version, executor, credentials, nil)
}

func (o *Orchestrator) runBackupOnceWithStart(ctx context.Context, generation context.Context, dst *raftcmdpb.BackupDestination, storage backup.Storage, conditional backup.ConditionalManifestStorage, previous *backup.Manifest, version string, executor uint64, credentials *raftcmdpb.BackupCredentials, onStarted func(*raftcmdpb.BackupJob)) (*backup.Result, error) {
	jobID := commands.GenerateRandomID()

	// Wrap the caller's ctx so leadership loss cancels the upload
	// mid-flight — the S3 SDK respects ctx and aborts in-flight
	// requests, so the second-writer race after a leadership transfer
	// closes deterministically.
	runCtx, cancelRun, generation := o.runContextForGeneration(ctx, generation)
	defer func() { cancelRun() }()

	// Register BEFORE proposing Start so the cleanup tick — which can
	// fire between Start-apply and the registration — never sees a
	// RUNNING FSM entry without a live executor.
	//
	// tryRegister returns false when the jobID is already in the map.
	// That can only happen on a crypto/rand collision between two
	// concurrent orchestrator goroutines: one of them registered first
	// and owns the liveness marker; the FSM will reject our Start with
	// ErrBackupInProgress (same destination) or ErrBackupJobIDCollision
	// (different destination). In both cases we MUST NOT deregister on
	// exit — that would yank the other job's liveness and the cleanup
	// loop would orphan-fail a valid in-flight backup.
	deregisterOnExit := o.registry.tryRegister(jobID)
	defer func() {
		if deregisterOnExit {
			o.registry.deregister(jobID)
		}
	}()

	// ErrBackupInProgress / ErrBackupJobIDCollision are FSM business
	// rejections. They flow back as the typed sentinels through
	// proposeTechnical's apply-error wrapping (%w), so errors.Is at
	// the caller still recognises them.
	start := backupStart(jobID, dst, executor)
	if credentials != nil {
		sealed, err := o.credentialCipher.seal(jobID, credentials)
		if err != nil {
			return nil, err
		}
		unmarked := start
		start = func(p *raftcmdpb.Proposal) {
			unmarked(p)
			p.GetBatch().GetTechnicalUpdates()[len(p.GetBatch().GetTechnicalUpdates())-1].GetBackupOrder().GetStart().Credentials = sealed.CloneVT()
		}
	}
	if executor != o.nodeID {
		unmarked := start
		start = func(p *raftcmdpb.Proposal) {
			unmarked(p)
			p.GetBatch().GetTechnicalUpdates()[len(p.GetBatch().GetTechnicalUpdates())-1].GetBackupOrder().GetStart().RemoteExecution = true
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if onStarted != nil {
		// Once admission has selected a destination and registered liveness,
		// the durable Start must not depend on the caller still holding its RPC.
		// A disconnected client may lose its response, but the committed job
		// still runs and remains subject to leadership cancellation.
		cancelRun()
		runCtx, cancelRun, generation = o.runContextForGeneration(context.Background(), generation)
	}
	startCtx, cancelStart := context.WithTimeout(generation, backupStartTimeout)
	err := o.proposeAndWait(startCtx, start)
	timedOut := errors.Is(startCtx.Err(), context.DeadlineExceeded)
	cancelStart()
	if err != nil {
		return nil, &backupStartFailure{cause: err, timedOut: timedOut}
	}
	if onStarted != nil {
		job := o.jobs.ActiveByDestination(dst)
		if job == nil || job.GetJobId() != jobID {
			return nil, errors.New("committed backup Start is missing from applied state")
		}
		// Report the durable handle before the long checkpoint/upload phase.
		onStarted(job)
	}

	// Per-job checkpoint name so two parallel backups to different
	// destinations do not collide on the local filesystem. The FSM
	// mutex protects the destination slot, but the temporary
	// checkpoint directory is node-local and would otherwise be
	// shared.
	checkpointName := fmt.Sprintf("backup-%016x", jobID)

	var result *backup.Result
	var runErr error
	var publishedVersion string
	var publicationPending bool
	switch {
	case runCtx.Err() != nil:
		runErr = runCtx.Err()
	case executor != o.nodeID:
		job := o.jobs.ActiveByDestination(dst)
		if job == nil || job.GetJobId() != jobID || job.GetExecutorNodeId() != executor {
			runErr = errors.New("remote backup Start was not visible in applied state")
		} else {
			token := ExecutorLease{JobID: jobID, StartIndex: job.GetStartedAtAppliedIndex(), ExecutorNode: executor}
			if !o.registry.PromoteRemote(token, remoteLeaseTimeout) {
				runErr = errors.New("could not establish remote backup lease")
			} else {
				deregisterOnExit = false
				defer o.registry.RevokeRemote(token)
				var report *remoteResult
				report, runErr = o.awaitRemote(runCtx, storage, dst.GetBucketId(), token)
				if runErr == nil {
					if !o.registry.TakeOverRemote(token) {
						runErr = errors.New("remote backup lease expired before coordinator took ownership")
					} else {
						deregisterOnExit = true
					}
				}
				if runErr == nil {
					runErr = retryRemoteManifest(runCtx, storage, dst.GetBucketId(), report)
				}
				if runErr == nil && report.Error != "" {
					runErr = fmt.Errorf("remote backup executor: %s", report.Error)
				}
				if runErr == nil && (report.Manifest == nil || report.Result == nil) {
					runErr = errors.New("remote backup executor returned incomplete result")
				}
				if runErr == nil && (report.Manifest.Checkpoint == nil || report.Manifest.Checkpoint.LastAppliedIndex < token.StartIndex || report.Result.LastAppliedIndex != report.Manifest.Checkpoint.LastAppliedIndex) {
					runErr = fmt.Errorf("remote checkpoint does not cover durable Start index %d", token.StartIndex)
				}
				if runErr == nil {
					result = report.Result
					publishedVersion, publicationPending, runErr = o.publishWithIntent(runCtx, storage, dst, previous, version, jobID, executor, report)
				}
			}
		}
	case conditional != nil:
		var manifest *backup.Manifest
		var incarnation string
		var inventory map[string]backup.CheckpointFile
		incarnation, inventory, runErr = nodeInventory(runCtx, o.store, storage, dst, o.jobs, o.nodeID)
		if runErr == nil {
			manifest, result, runErr = prepareCheckpoint(runCtx, o.logger, o.store, o.readIndex, storage, dst.GetBucketId(), checkpointName, incarnation, inventory)
		}
		if runErr == nil {
			job := o.jobs.ActiveByDestination(dst)
			if job == nil || job.GetJobId() != jobID {
				runErr = errors.New("local backup Start was not visible in applied state")
			} else {
				report := remoteResult{Token: ExecutorLease{JobID: jobID, StartIndex: job.GetStartedAtAppliedIndex(), ExecutorNode: executor}, Manifest: manifest, Result: result, StoreIncarnation: incarnation}
				runErr = writeRemoteResult(runCtx, storage, dst.GetBucketId(), report)
				if runErr == nil {
					var stored *remoteResult
					stored, runErr = readRemoteResult(runCtx, storage, dst.GetBucketId(), report.Token)
					if runErr == nil && stored == nil {
						runErr = errors.New("local prepared result missing from object storage")
					}
					if runErr == nil {
						report = *stored
					}
				}
				if runErr == nil {
					publishedVersion, publicationPending, runErr = o.publishWithIntent(runCtx, storage, dst, previous, version, jobID, executor, &report)
				}
			}
		}
	default:
		result, runErr = o.uploadCheckpoint(runCtx, storage, dst.GetBucketId(), checkpointName)
	}
	if runErr != nil {
		if publicationPending {
			// The S3 write may have succeeded despite a transport error. The
			// durable intent keeps the destination locked for reconciliation.
			return nil, &backupCompleteFailure{cause: runErr}
		}
		o.proposeTerminal(backupFail(jobID, runErr.Error()), jobID, "fail")

		return nil, runErr
	}

	termCtx, cancel := context.WithTimeout(context.Background(), TerminalProposeTimeout)
	defer cancel()

	var complete func(*raftcmdpb.Proposal)
	switch {
	case conditional != nil:
		complete = backupCompleteWithVersion(jobID, result, publishedVersion)
	default:
		complete = backupComplete(jobID, result)
	}
	if err := o.proposeAndWait(termCtx, complete); err != nil {
		o.logger.WithFields(map[string]any{
			"jobID": jobID,
			"error": err,
		}).Errorf("propose backup complete failed (job stays RUNNING until cleanup)")

		return nil, &backupCompleteFailure{cause: err}
	}
	o.logger.WithFields(map[string]any{"jobID": jobID, "executorNodeID": executor, "filesUploaded": result.FilesUploaded, "totalFiles": result.TotalFiles}).Infof("backup completed")

	return result, nil
}

// Both the leader and a remote executor freeze their own read index first.
// Its durable cursors can lag the later primary checkpoint, never lead it.
func prepareCheckpoint(ctx context.Context, logger logging.Logger, store *dal.Store, readIndex *readstore.Store, storage backup.Storage, bucketID, checkpointName, incarnation string, inventory map[string]backup.CheckpointFile) (*backup.Manifest, *backup.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	path, release, err := readIndex.CaptureBackupCheckpoint()
	if err == nil {
		manifest, result, prepareErr := backup.PrepareBackupWithReadIndex(ctx, logger, store, storage, bucketID, checkpointName, incarnation, inventory, path)
		release()
		if !errors.Is(prepareErr, backup.ErrReadIndexUnavailable) {
			return manifest, result, prepareErr
		}
		err = prepareErr
	}

	// Choose the inventory before writing any prepared result or Raft intent.
	// Recovery must always publish exactly the manifest named by that intent.
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	logger.WithFields(map[string]any{"checkpoint": checkpointName, "error": err, "readIndexOmitted": true}).Errorf("omitting unavailable read index from backup")

	return backup.PrepareBackup(ctx, logger, store, storage, bucketID, checkpointName, incarnation, inventory)
}

func (o *Orchestrator) uploadCheckpoint(ctx context.Context, storage backup.Storage, bucketID, checkpointName string) (*backup.Result, error) {
	path, release, err := o.readIndex.CaptureBackupCheckpoint()
	if err != nil {
		return nil, fmt.Errorf("capturing read index for backup: %w", err)
	}
	defer release()

	return backup.RunBackupWithReadIndex(ctx, o.logger, o.store, storage, bucketID, checkpointName, path)
}

// publishWithIntent closes the S3/Raft gap by committing enough information
// to recover the publication before touching the manifest. The returned bool
// means an intent exists and Fail must not release this destination.
func (o *Orchestrator) publishWithIntent(ctx context.Context, storage backup.Storage, dst *raftcmdpb.BackupDestination, previous *backup.Manifest, expectedVersion string, jobID, executor uint64, report *remoteResult) (string, bool, error) {
	conditional, ok := storage.(backup.ConditionalManifestStorage)
	if !ok {
		return "", false, errors.New("backup storage has no conditional manifest operations")
	}
	if report == nil || report.Manifest == nil || report.Result == nil || report.StoreIncarnation == "" {
		return "", false, errors.New("prepared backup has no store incarnation or result")
	}
	if err := backup.ValidatePreparedBackup(ctx, storage, dst.GetBucketId(), previous, report.Manifest, executor); err != nil {
		return "", false, fmt.Errorf("validate prepared backup before Raft intent: %w", err)
	}
	report.Manifest.ExecutorNodeID = executor
	data, err := json.Marshal(report.Manifest)
	if err != nil {
		return "", false, fmt.Errorf("marshal prepared manifest: %w", err)
	}
	key, digest, size := report.ManifestKey, report.ManifestSHA256, report.ManifestSize
	if key == "" {
		key, digest, size, err = storePreparedManifest(ctx, storage, dst.GetBucketId(), data)
		if err != nil {
			return "", false, err
		}
	} else {
		actual := sha256.Sum256(data)
		if err := preparedManifestIdentity(dst.GetBucketId(), key, digest, size); err != nil || int64(len(data)) != size || !bytes.Equal(actual[:], digest) {
			return "", false, errors.New("prepared manifest changed after result publication")
		}
	}
	intent := &raftcmdpb.BackupPublicationIntent{
		JobId: jobID, PreparedManifestKey: key, PreparedManifestSha256: digest, PreparedManifestSize: size, ExpectedManifestVersion: expectedVersion,
		StoreIncarnation: report.StoreIncarnation,
		FilesUploaded:    uint64(report.Result.FilesUploaded),    // #nosec G115 -- A successful upload count cannot be negative.
		TotalFiles:       uint64(report.Result.TotalFiles),       // #nosec G115 -- A successful file count cannot be negative.
		SstFiles:         uint64(report.Result.SSTFiles),         // #nosec G115 -- A successful file count cannot be negative.
		SstFilesUploaded: uint64(report.Result.SSTFilesUploaded), // #nosec G115 -- A successful upload count cannot be negative.
		TotalBytes:       report.Result.TotalBytes,
		BytesUploaded:    report.Result.BytesUploaded,
		SstBytes:         report.Result.SSTBytes,
		SstBytesUploaded: report.Result.SSTBytesUploaded,
	}
	if err := o.proposeAndWait(ctx, backupPublishIntent(intent)); err != nil {
		// A timeout can mean the intent committed but its acknowledgement was
		// lost. Do not release the destination or start a fallback writer.
		return "", true, fmt.Errorf("commit backup publication intent: %w", err)
	}
	// The manifest's exact object keys were checked before the intent commit.
	// Rechecking them here would double the remote requests for every SST.
	// Prepared backups do not prune objects, and recovery either completes the
	// published intent or fences this conditional write.
	if err := backup.WriteManifestIfVersion(ctx, conditional, backup.ManifestKey(dst.GetBucketId()), report.Manifest, expectedVersion); err != nil {
		return "", true, fmt.Errorf("publish prepared backup after Raft intent: %w", err)
	}
	published, version, err := backup.ReadManifestVersioned(ctx, conditional, backup.ManifestKey(dst.GetBucketId()))
	if err != nil {
		return "", true, fmt.Errorf("read published manifest version: %w", err)
	}
	publishedBytes, err := json.Marshal(published)
	if err != nil {
		return "", true, err
	}
	if version == "" || string(publishedBytes) != string(data) {
		return "", true, errors.New("published manifest differs from committed intent")
	}

	return version, true, nil
}

// proposeTerminal submits a Fail order after an upload error. Its bounded
// background context lets the proposal outlive caller cancellation without
// leaving the handler stuck indefinitely. A proposal error is logged rather
// than replacing the upload error returned by RunBackup; cleanup handles a job
// that remains RUNNING.
func (o *Orchestrator) proposeTerminal(populate func(*raftcmdpb.Proposal), jobID uint64, kind string) {
	ctx, cancel := context.WithTimeout(context.Background(), TerminalProposeTimeout)
	defer cancel()

	if err := o.proposeAndWait(ctx, populate); err != nil {
		o.logger.WithFields(map[string]any{
			"jobID": jobID,
			"kind":  kind,
			"error": err,
		}).Errorf("failed to propose backup terminal order (job stays RUNNING until cleanup)")
	}
}

// proposeAndWait builds a fresh proposal carrying the order populated
// by `populate` and routes it through the high-level Proposer. The
// adapter handles marshalling, IndexTracker serialisation, Raft
// accept, and FSM apply — all under WaitContext so ctx cancellation
// reaches both waits.
//
// Error contract: the FSM apply path returns the typed sentinels
// (ErrBackupInProgress / ErrBackupJobNotFound / ErrBackupJobIDCollision)
// directly; machine.applyProposal converts them into ApplyResult.Error
// and proposeTechnical re-wraps with %w so `errors.Is(err, sentinel)`
// works at every layer.
func (o *Orchestrator) proposeAndWait(ctx context.Context, populate func(*raftcmdpb.Proposal)) error {
	cmd := commands.NewTechnicalCommand()
	cmd.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentBackup)
	populate(cmd)

	return o.proposer.Propose(ctx, cmd)
}

// ---------------------------------------------------------------------------
// Proposal builders
// ---------------------------------------------------------------------------
//
// Every backup lifecycle order rides the TechnicalUpdate envelope —
// same as cluster_config, idempotency_eviction, etc. — with empty
// coverage_bits because the backup apply path does not read from the
// FSM cache (BackupJobsState owns its own in-memory map).

// wrapBackupOrder embeds an already-built BackupOrder in a single
// TechnicalUpdate on the proposal. The TU's coverage_bits stay empty:
// backup handlers never read from the FSM cache, so no key needs to be
// declared in the execution plan.
func wrapBackupOrder(order *raftcmdpb.BackupOrder) func(*raftcmdpb.Proposal) {
	return func(p *raftcmdpb.Proposal) {
		p.GetBatch().TechnicalUpdates = append(p.GetBatch().TechnicalUpdates, &raftcmdpb.TechnicalUpdate{
			Kind: &raftcmdpb.TechnicalUpdate_BackupOrder{BackupOrder: order},
		})
	}
}

func backupStart(jobID uint64, dst *raftcmdpb.BackupDestination, executor uint64) func(*raftcmdpb.Proposal) {
	return wrapBackupOrder(&raftcmdpb.BackupOrder{
		Op: &raftcmdpb.BackupOrder_Start{Start: &raftcmdpb.BackupOrderStart{
			JobId:          jobID,
			Destination:    dst,
			ExecutorNodeId: executor,
		}},
	})
}

func backupComplete(jobID uint64, result *backup.Result) func(*raftcmdpb.Proposal) {
	return wrapBackupOrder(&raftcmdpb.BackupOrder{
		Op: &raftcmdpb.BackupOrder_Complete{Complete: &raftcmdpb.BackupOrderComplete{
			JobId:             jobID,
			LastLogSequence:   result.LastLogSequence,
			LastAuditSequence: result.LastAuditSequence,
			LastAppliedIndex:  result.LastAppliedIndex,
			FilesUploaded:     uint64(result.FilesUploaded),    // #nosec G115 -- The result counts successful file uploads and cannot be negative.
			TotalFiles:        uint64(result.TotalFiles),       // #nosec G115 -- A successful file count cannot be negative.
			SstFiles:          uint64(result.SSTFiles),         // #nosec G115 -- A successful file count cannot be negative.
			SstFilesUploaded:  uint64(result.SSTFilesUploaded), // #nosec G115 -- A successful upload count cannot be negative.
			TotalBytes:        result.TotalBytes,
			BytesUploaded:     result.BytesUploaded,
			SstBytes:          result.SSTBytes,
			SstBytesUploaded:  result.SSTBytesUploaded,
			DurationMs:        result.Duration.Milliseconds(),
		}},
	})
}

func backupCompleteWithVersion(jobID uint64, result *backup.Result, version string) func(*raftcmdpb.Proposal) {
	base := backupComplete(jobID, result)

	return func(p *raftcmdpb.Proposal) {
		base(p)
		p.GetBatch().TechnicalUpdates[len(p.GetBatch().GetTechnicalUpdates())-1].GetBackupOrder().GetComplete().ManifestVersion = version
	}
}

func backupPublishIntent(intent *raftcmdpb.BackupPublicationIntent) func(*raftcmdpb.Proposal) {
	return func(p *raftcmdpb.Proposal) {
		wrapBackupOrder(&raftcmdpb.BackupOrder{Op: &raftcmdpb.BackupOrder_PublishIntent{PublishIntent: intent}})(p)
	}
}

func backupFail(jobID uint64, message string) func(*raftcmdpb.Proposal) {
	return wrapBackupOrder(&raftcmdpb.BackupOrder{
		Op: &raftcmdpb.BackupOrder_Fail{Fail: &raftcmdpb.BackupOrderFail{
			JobId:   jobID,
			Message: message,
		}},
	})
}
