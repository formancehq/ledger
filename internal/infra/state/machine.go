package state

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attribution"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/pkg/proposals"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source machine.go -destination notifier_generated_test.go -typed -package state . Notifier

// Notifier is notified by the FSM when logs are committed or config changes.
// Used by the events Manager and mirror Manager.
type Notifier interface {
	NotifyLogsCommitted(lastSeq uint64)
	NotifyConfigChanged()
}

type Machine struct {
	logger logging.Logger

	// The Machine is the hot-path apply receiver: it never holds a Pebble
	// read capability, never holds the incoming-restore primitives, and never
	// holds a raw *dal.Store. Boot/recovery reads and follower-sync coordination
	// live on the separate Recovery / Synchronizer types defined alongside this
	// one. The mutable FSM state shared between apply and recovery is grouped
	// under Machine.State (see fsmstate.go). The hot path receives a
	// WriteSessionFactory as a parameter to PrepareEntries / ApplyEntries, not
	// as a field.

	// fileArtifacts lets the FSM drive the node-local file lifecycle bound to
	// applied orders: deleting query-checkpoint files when an order removes
	// their metadata. The surface is not a read capability and does not give
	// access to Pebble contents.
	fileArtifacts dal.QueryCheckpoints

	// sentinel runs scoped post-commit reader-based checks in debug mode.
	// The Reader never escapes the callback, so even in sentinelMode the
	// hot path apply does not hold a long-lived read capability.
	sentinel dal.SentinelFactory

	mu sync.Mutex

	// Composed subsystems
	Registry *StateRegistry // KeyStores + Cache + Attrs

	// State groups the FSM-level mutable state (counters, timestamps, audit
	// chain, cluster config, pending ledger cleanups). It is the explicit
	// shared surface between the apply path and Recovery: Machine writes
	// fsm.State.X on apply, Recovery writes r.apply.State.X on hydrate.
	State *FSMState

	queryCheckpointScheduleChanged signal.Signal
	auditHashBuf                   []byte

	// KeyStore holds registered signing keys (updated after proposal apply)
	keyStore *keystore.KeyStore

	// sharedState holds maintenance mode and require-signatures flags
	sharedState *SharedState

	// RequestProcessor handles business logic
	processor *processing.RequestProcessor

	// bloomRebuildCh signals an external consumer (Recovery) that the bloom
	// filters must be rebuilt asynchronously. The hot path cannot trigger the
	// rebuild directly because StartAsyncBloomPopulate needs a Pebble reader
	// and the Machine deliberately does not hold one — the Recovery consumer
	// runs StartAsyncBloomPopulate with its own reader. Capacity 1 + TrySend
	// gives "coalesce: keep latest reason" semantics.
	bloomRebuildCh chan string

	// cacheSnapshotter handles persisting/restoring cache, reversions, and bloom
	// filters to/from Pebble (0xFF prefix).
	cacheSnapshotter *CacheSnapshotter

	// BloomFilters holds per-attribute-type bloom filters for key existence checks.
	// Updated during FSM apply, read during preload building.
	BloomFilters *bloom.FilterSet

	// Metrics
	logsAppendedCounter       metric.Int64Counter
	rotationDurationHistogram metric.Float64Histogram
	batchCommitHistogram      metric.Float64Histogram
	preloadMissCounter        metric.Int64Counter

	// lastPersistedIndex is the highest Raft index whose FSM batch has been
	// committed to Pebble's memtable and WAL with pebble.NoSync. It is NOT
	// guaranteed durable on disk by itself: a power loss between commit and
	// Pebble's async WAL flush would lose the corresponding entries. After
	// recovery, fsm.LastAppliedIndex (loaded from Pebble) is the true durable
	// applied index — it may be less than lastPersistedIndex captured before
	// the crash, and Raft is expected to redeliver the missing entries.
	lastPersistedIndex atomic.Uint64
	// committedClusterPolicy is published only after the matching Pebble batch
	// commits. Admission may read it without observing PrepareEntries' ahead-of-
	// commit FSMState or taking fsm.mu.
	committedClusterPolicy atomic.Pointer[commonpb.ClusterPolicy]

	// writeSet is a reusable WriteSet for applyProposal. Since the FSM is
	// single-goroutine, we can avoid per-proposal allocations by resetting
	// and reusing the same WriteSet across proposals.
	writeSet *WriteSet

	// sentinelMode enables runtime volume consistency checks
	// (monotonicity, delta/posting cross-check, post-commit cache/Pebble verification).
	sentinelMode bool

	// sentinelTracer points to the tracer scoped to the in-flight PrepareEntries.
	// A fresh tracer is allocated at the start of every PrepareEntries call when
	// sentinelMode is on. The pointer is captured by the PreparedBatch so a
	// later pipelined CommitPreparedBatch can Dump() the right batch's trace,
	// even after the next PrepareEntries has started populating a NEW tracer
	// behind the same field. Only ever read/written under fsm.mu.
	sentinelTracer *SentinelTracer

	// notifier is notified after new logs are committed and when configuration
	// changes. A single notifier decouples the FSM from individual consumers;
	// the bootstrap layer fans out to events Manager, mirror Manager, and index
	// builder via signal.FanOut.
	notifier Notifier

	// appliedMu and appliedCond are used to notify waiters when lastPersistedIndex advances.
	// This enables ReadIndex-based linearizable reads: callers wait until the FSM has caught up
	// to a target commit index before reading local state.
	appliedMu   sync.Mutex
	appliedCond *sync.Cond

	// publishSeq counts publishApplied calls; guarded by appliedMu. It feeds
	// the lost-wakeup detector in WaitForApplied: an index advance observed
	// without a sequence increment can only come from a bare Store that
	// bypassed the wake protocol (#327 class).
	publishSeq uint64

	// confChangeHandler is invoked from PrepareEntries for every
	// EntryConfChange* in the batch. The handler receives the entry and
	// the in-flight WriteSession so it can land its peer mutation in the
	// SAME Pebble batch as the surrounding business writes. This keeps
	// cluster membership atomic with FSM state and makes the spool/WAL
	// replay path naturally idempotent — every replay of the entry
	// re-asserts the membership row. EN-1413.
	confChangeHandler             func(entry *raftpb.Entry, session *dal.WriteSession) error
	capabilityPolicyCommitHandler func(commonpb.ClusterPolicyReader)
}

// NoopCapabilityPolicyCommitHandler is an explicit dependency for callers
// that do not maintain an in-memory membership gate (for example replay and
// isolated FSM tests). Production bootstrap injects the membership publisher.
func NoopCapabilityPolicyCommitHandler(commonpb.ClusterPolicyReader) {}

// NewMachine constructs the hot-path FSM. It composes pre-built sub-objects
// (Registry, CacheSnapshotter) so the constructor reads no Pebble and keeps
// the surface focused on hot-path concerns. The bootstrap is responsible for
// wiring those sub-objects up-front. NewMachine does NOT perform RecoverState;
// callers must invoke Recovery.RecoverState() before the Machine applies
// entries.
//
// confChangeHandler is invoked from PrepareEntries for every
// EntryConfChange* in the in-flight batch (see the field comment on
// Machine). Must be non-nil.
func NewMachine(logger logging.Logger, registry *StateRegistry, cacheSnapshotter *CacheSnapshotter, fileArtifacts dal.QueryCheckpoints, sentinel dal.SentinelFactory, meterProvider metric.MeterProvider, ks *keystore.KeyStore, sharedState *SharedState, notifier Notifier, bloomFilters *bloom.FilterSet, auditKey string, numscriptCacheSize int, confChangeHandler func(entry *raftpb.Entry, session *dal.WriteSession) error, capabilityPolicyCommitHandler func(commonpb.ClusterPolicyReader)) (*Machine, error) {
	if capabilityPolicyCommitHandler == nil {
		return nil, errors.New("capability policy commit handler is required")
	}

	sentinelMode := sentinel.IsEnabled()
	// raft.* metrics describe the consensus engine and follow the
	// upstream etcd-raft naming convention; numscript.* metrics are
	// application-specific so they live on a separate meter. Both are
	// namespaced by --otel-metrics-prefix like every injected meter.
	raftMeter := meterProvider.Meter("raft.node")
	numscriptMeter := meterProvider.Meter("numscript")
	logsAppendedCounter, err := raftMeter.Int64Counter(
		"raft.fsm.logs_appended",
		metric.WithDescription("Total number of logs appended to the store. Use rate() to get logs per second."),
		metric.WithUnit("{log}"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating logs_appended counter: %w", err)
	}

	rotationDurationHistogram, err := raftMeter.Float64Histogram(
		"raft.fsm.rotation.duration",
		metric.WithDescription("Time spent in generation rotation (volume compaction) during ApplyEntries"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2,
		),
	)
	if err != nil {
		return nil, fmt.Errorf("creating rotation_duration histogram: %w", err)
	}

	batchCommitHistogram, err := raftMeter.Float64Histogram(
		"raft.fsm.batch_commit.duration",
		metric.WithDescription("Time spent in PebbleDB batch.Commit() during ApplyEntries"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1,
		),
	)
	if err != nil {
		return nil, fmt.Errorf("creating batch_commit_duration histogram: %w", err)
	}

	preloadMissCounter, err := raftMeter.Int64Counter(
		"raft.fsm.preload.coverage_misses",
		metric.WithDescription("Reads on the FSM hot path of keys not declared in the proposal's ExecutionPlan. Labeled by attribute kind. The order observing the miss is rejected with a business error."),
		metric.WithUnit("{read}"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating preload_coverage_miss counter: %w", err)
	}

	processor, err := processing.NewRequestProcessor(numscriptMeter, numscriptCacheSize)
	if err != nil {
		return nil, fmt.Errorf("creating request processor: %w", err)
	}

	fsm := &Machine{
		logger:                         logger,
		fileArtifacts:                  fileArtifacts,
		sentinel:                       sentinel,
		BloomFilters:                   bloomFilters,
		sentinelMode:                   sentinelMode,
		logsAppendedCounter:            logsAppendedCounter,
		rotationDurationHistogram:      rotationDurationHistogram,
		batchCommitHistogram:           batchCommitHistogram,
		preloadMissCounter:             preloadMissCounter,
		processor:                      processor,
		notifier:                       notifier,
		keyStore:                       ks,
		sharedState:                    sharedState,
		Registry:                       registry,
		State:                          NewFSMState(auditKey),
		queryCheckpointScheduleChanged: signal.New(),
		bloomRebuildCh:                 make(chan string, 1),
		auditHashBuf:                   make([]byte, 0, 4096),
		confChangeHandler:              confChangeHandler,
		capabilityPolicyCommitHandler:  capabilityPolicyCommitHandler,
	}
	fsm.appliedCond = sync.NewCond(&fsm.appliedMu)
	fsm.cacheSnapshotter = cacheSnapshotter
	fsm.writeSet = NewWriteSet(fsm)

	// Recovery from Pebble is not performed here on purpose: NewMachine is the
	// hot-path FSM constructor and must not read from Pebble. The caller (the
	// bootstrap, or a test helper) is responsible for wiring a Recovery and
	// invoking recovery.RecoverState() before the Machine is asked to apply
	// any entries.

	return fsm, nil
}

// recoverState loads all FSM in-memory state from the Pebble data store.
// Called on restart (via RecoverAndReplay) and after follower sync
// (via reloadStateFromStore). The reader is supplied by the caller (Recovery
// owns it) so the Machine itself does not hold a Pebble read capability and
// no hot-path method can accidentally invoke this without a reader argument.

func (fsm *Machine) LastPersistedIndex() uint64 {
	return fsm.lastPersistedIndex.Load()
}

// Drain reports the replicated shutdown marker visible to admission.
func (fsm *Machine) Drain() (string, uint64) {
	return fsm.sharedState.Drain()
}

// DrainReleaseIndex reports the last applied admission reopening.
func (fsm *Machine) DrainReleaseIndex() uint64 {
	return fsm.sharedState.DrainReleaseIndex()
}

// DrainDecision returns a copy of the persisted first-marker decision.
func (fsm *Machine) DrainDecision() *raftcmdpb.DrainState {
	fsm.mu.Lock()
	defer fsm.mu.Unlock()
	if fsm.State.DrainState == nil {
		return nil
	}

	return fsm.State.DrainState.CloneVT()
}

// LastAppliedIndex returns the FSM's in-memory "currently being applied"
// cursor. It is seeded from Pebble in RecoverState at boot and advanced by
// `fsm.State.LastAppliedIndex++` during PrepareEntries (under fsm.mu),
// BEFORE the matching pb.batch.Commit() persists the increment. It serves
// three internal roles, all on the apply hot path: as the dedup watermark
// (`entry.Index <= LastAppliedIndex → skip`), as the gap detector
// (`entry.Index > LastAppliedIndex+1 → error`), and as the value
// SetAppliedIndex writes into the apply batch so the next boot reads it
// back from Pebble.
//
// This exported getter has a SINGLE production caller: node.Run's startup
// path, which reads it once (before node.Run starts) to seed
// raft.Config.Applied so etcd-raft does not re-emit already-applied
// entries on the first Ready. Other callers should prefer
// LastPersistedIndex (the post-commit durable cursor) — the two diverge
// briefly during each apply cycle (LastAppliedIndex bumps in
// PrepareEntries, LastPersistedIndex bumps in publishApplied at the tail
// of CommitPreparedBatch), so they are NOT interchangeable for live
// "is this index durable?" checks.
func (fsm *Machine) LastAppliedIndex() uint64 {
	return fsm.State.LastAppliedIndex
}

// ClusterPolicy returns the policy state at the current apply position. It is
// intended for callbacks invoked while PrepareEntries holds fsm.mu.
func (fsm *Machine) ClusterPolicy() *commonpb.ClusterPolicy {
	if fsm.State.ClusterPolicy == nil {
		return nil
	}

	return fsm.State.ClusterPolicy.CloneVT()
}

// CommittedClusterPolicy returns a read-only snapshot of the last policy
// committed to the main store. The published protobuf is never mutated.
func (fsm *Machine) CommittedClusterPolicy() commonpb.ClusterPolicyReader {
	return fsm.committedClusterPolicy.Load().AsReader()
}

// RestoreState atomically replaces the FSM-level state. The intended callers
// are Recovery (at boot) and Synchronizer (after install-snapshot), which
// build a fresh FSMState from Pebble via LoadFSMStateFromStore and swap it
// in here. Sub-trackers (Registry.Reversions, KeyStore,
// SharedState, Registry.Cache settings, Registry.Idempotency) are NOT
// touched by this method — they have their own lifecycles and the caller
// is responsible for resetting them in the same critical section.
//
// Concurrency: the swap is a single pointer assignment, but readers of
// fsm.State.X racing with RestoreState would see the new struct's
// zero/transitional values. Callers must ensure no apply is in flight:
// at boot there is no apply yet; on follower sync the Applier gates the
// apply pipeline before invoking Synchronizer (waitPendingCommit drains
// the in-flight commit and statusGated blocks further entries) — see
// internal/infra/node/applier.go.
func (fsm *Machine) RestoreState(s *FSMState) {
	fsm.State = s
	fsm.committedClusterPolicy.Store(s.ClusterPolicy.CloneVT())
}

// publishApplied advances lastPersistedIndex and wakes WaitForApplied
// callers, holding appliedMu so the Store + Broadcast pair cannot
// interleave with a waiter's Load() / Wait() sequence. Without the lock
// the writer can complete Store + Broadcast in the window between the
// waiter's lastPersistedIndex.Load() check and its appliedCond.Wait()
// call — the broadcast lands on an empty wait queue and the waiter
// sleeps until ctx cancellation. On an idle cluster (no further
// publishes) the wake-up never arrives and node.Run's startup gate or
// ReadIndex stalls until the context times out (#327).
//
// Called by CommitPreparedBatch immediately after pb.batch.Commit()
// returns, and just before runCommitter emits the batch's
// MsgStorageApplyResp on the response sink. That ordering makes
// lastPersistedIndex the earliest post-commit visibility signal for the
// batch — reads gating on it see the Pebble-durable state before raft's
// own `Applied` cursor observes the same index.
//
// lastPersistedIndex stays atomic for the fast-path callers that only
// need a one-shot read with no readiness wait (e.g. PrepareEntries).
func (fsm *Machine) publishApplied(idx uint64) {
	fsm.appliedMu.Lock()
	fsm.lastPersistedIndex.Store(idx)
	fsm.publishSeq++
	fsm.appliedCond.Broadcast()
	fsm.appliedMu.Unlock()
}

// WaitForApplied blocks until the FSM has applied entries up to (and including) targetIndex,
// or the context is cancelled. Used by ReadIndex to ensure local state is fresh enough
// for linearizable reads.
func (fsm *Machine) WaitForApplied(ctx context.Context, targetIndex uint64) error {
	// Fast path: already caught up.
	if fsm.lastPersistedIndex.Load() >= targetIndex {
		return nil
	}

	// Spawn a goroutine that broadcasts on the cond when the context is cancelled.
	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-ctx.Done():
			// Serialize cancellation with the ctx.Err()/Cond.Wait sequence so
			// the wakeup cannot be lost before the waiter enters the wait queue.
			fsm.appliedMu.Lock()
			fsm.appliedCond.Broadcast()
			fsm.appliedMu.Unlock()
		case <-done:
		}
	}()

	fsm.appliedMu.Lock()

	blocked := false

	for fsm.lastPersistedIndex.Load() < targetIndex {
		if ctx.Err() != nil {
			fsm.appliedMu.Unlock()

			return ctx.Err()
		}

		blocked = true
		seqBefore := fsm.publishSeq

		fsm.appliedCond.Wait()

		// Lost-wakeup detector (#327 class): the target index became visible
		// while we slept, yet publishSeq did not move — the index was advanced
		// by a bare Store that bypassed the wake protocol. Sound under
		// arbitrary pauses and wake sources: a legitimate publish always
		// increments publishSeq under appliedMu before its index is
		// observable from this loop.
		if fsm.lastPersistedIndex.Load() >= targetIndex && fsm.publishSeq == seqBefore {
			assert.Unreachable("WaitForApplied observed an index advance without a publish", map[string]any{
				"targetIndex":        targetIndex,
				"lastPersistedIndex": fsm.lastPersistedIndex.Load(),
			})
		}
	}

	fsm.appliedMu.Unlock()

	if blocked {
		assert.Reachable("WaitForApplied woke after blocking", map[string]any{
			"targetIndex": targetIndex,
		})
	}

	return nil
}

// PrepareEntries decodes the raw Raft entries and delegates to
// PrepareDecodedEntries. Convenience wrapper for callers (tests, replay)
// that do not already hold decoded proposals. Hot-path callers should
// decode once at the applier boundary and call PrepareDecodedEntries
// directly so the apply pipeline never re-unmarshals the same payload.
func (fsm *Machine) PrepareEntries(ctx context.Context, sessions dal.WriteSessionFactory, entries ...*raftpb.Entry) (*PreparedBatch, error) {
	decoded, err := DecodeEntries(entries)
	if err != nil {
		return nil, err
	}

	// Safe to release after PrepareDecodedEntries returns: the returned
	// *PreparedBatch does not retain any Proposal pointer — every per-entry
	// effect is captured by-value into ApplyResult / WriteSession during
	// the apply loop. See the post-loop assembly of pb below.
	defer ReleaseDecodedEntries(decoded)

	return fsm.PrepareDecodedEntries(ctx, sessions, decoded...)
}

// PrepareDecodedEntries processes pre-decoded Raft entries and builds a
// Pebble batch without committing it. All in-memory state (cache,
// KeyStore, counters) is updated. The caller must either call
// CommitPreparedBatch or PreparedBatch.Close.
//
// This is the first half of the pipelining split: PrepareDecodedEntries
// is CPU-bound and can run while a previous batch's commit is in-flight.
//
// The caller owns the lifetime of decoded[].Proposal pointers and must
// keep them valid for the duration of this call; they may be released
// immediately after return (see PrepareEntries for the canonical pattern).
func (fsm *Machine) PrepareDecodedEntries(ctx context.Context, sessions dal.WriteSessionFactory, decoded ...DecodedEntry) (*PreparedBatch, error) {
	// Validate checkpoint trigger positions BEFORE taking the lock or mutating
	// any in-memory state. A malformed batch (trigger not last) is rejected
	// here so the FSM cannot be left with lastAppliedIndex bumped and proposal
	// side effects applied for an entry that will never be committed.
	if err := ValidateCheckpointEntryPositionsDecoded(decoded); err != nil {
		return nil, err
	}

	fsm.mu.Lock()
	defer fsm.mu.Unlock()

	// Allocate a fresh tracer for this PrepareEntries call. The pointer is
	// captured by the PreparedBatch below; once we return, the next
	// PrepareEntries reassigns fsm.sentinelTracer to a new instance — the old
	// one stays referenced by the in-flight PreparedBatch's pb.sentinelTracer
	// so the pipelined committer can Dump() the correct batch's trace on a
	// sentinel failure.
	if fsm.sentinelMode {
		fsm.sentinelTracer = NewSentinelTracer(fsm.logger)
	}

	// With pipelining, lastPersistedIndex may lag lastAppliedIndex by one batch
	// (the pending commit). This is expected and safe.
	persistedIdx := fsm.lastPersistedIndex.Load()
	if persistedIdx != fsm.State.LastAppliedIndex && len(decoded) > 0 && fsm.logger.Enabled(logging.TraceLevel) {
		fsm.logger.WithFields(map[string]any{
			"lastPersistedIndex": persistedIdx,
			"lastAppliedIndex":   fsm.State.LastAppliedIndex,
			"snapshotIndex":      fsm.State.SnapshotIndex,
			"entryCount":         len(decoded),
			"firstEntryIndex":    decoded[0].Entry.GetIndex(),
			"gen0":               fsm.Registry.Cache.BaseIndex.Gen0,
			"gen1":               fsm.Registry.Cache.BaseIndex.Gen1,
			"currentGeneration":  fsm.Registry.Cache.CurrentGeneration(),
		}).Tracef("PrepareDecodedEntries: lastPersistedIndex lags (pending commit in-flight)")
	}

	if fsm.State.SnapshotIndex > fsm.State.LastAppliedIndex {
		assert.Unreachable("node out of sync during apply", map[string]any{
			"snapshotIndex":    fsm.State.SnapshotIndex,
			"lastAppliedIndex": fsm.State.LastAppliedIndex,
		})

		return nil, &ErrNodeOutOfSync{
			SnapshotIndex:    fsm.State.SnapshotIndex,
			LastAppliedIndex: fsm.State.LastAppliedIndex,
		}
	}

	batch := sessions.OpenWriteSession()

	ret := &ApplyEntriesResult{
		Results: make([]ApplyResult, 0, len(decoded)),
	}
	sinkConfigChanged := false
	mirrorConfigChanged := false
	var bloomReplacementEpoch uint64
	bloomReplacement := false

	for i := range decoded {
		entry := decoded[i].Entry
		cmd := decoded[i].Proposal

		entryIndex := entry.GetIndex()

		if entryIndex <= fsm.State.LastAppliedIndex {
			ret.Results = append(ret.Results, ApplyResult{})

			continue
		}

		if entryIndex > fsm.State.LastAppliedIndex+1 {
			assert.Unreachable("entry index gap detected", map[string]any{
				"receivedIndex": entryIndex,
				"expectedIndex": fsm.State.LastAppliedIndex + 1,
			})

			_ = batch.Cancel()

			return nil, &ErrInvalidEntryIndex{
				ReceivedIndex: entryIndex,
				ExpectedIndex: fsm.State.LastAppliedIndex + 1,
			}
		}

		// Validate replicated caller attribution before cache rotation or any
		// business-state write. Empty Raft entries and explicit no-op proposals
		// are consensus barriers rather than writes, so they carry no caller.
		if entry.GetType() == raftpb.EntryNormal && len(entry.GetData()) > 0 {
			if cmd == nil {
				assert.Unreachable("normal entry with non-empty Data but nil Proposal", map[string]any{
					"raftIndex": entryIndex,
				})

				_ = batch.Cancel()

				return nil, fmt.Errorf("invariant: decoded entry at raft index %d has nil Proposal", entryIndex)
			}

			if proposals.IntentCount(cmd) > 0 || len(proposals.TechnicalUpdates(cmd)) > 0 || cmd.GetCallerSnapshot() != nil {
				if attributionErr := attribution.Validate(cmd.GetCallerSnapshot()); attributionErr != nil {
					invalid, ok := errors.AsType[*domain.ErrInvalidCallerAttribution](attributionErr)
					if !ok {
						_ = batch.Cancel()

						return nil, fmt.Errorf("validating caller attribution: %w", attributionErr)
					}

					// The malformed entry is already committed in Raft, so advance only
					// replicated progress. No cache rotation, HLC advancement, audit
					// entry, or business-state mutation is allowed for the rejection.
					fsm.State.LastAppliedIndex++
					ret.Results = append(ret.Results, ApplyResult{
						ProposalID:   cmd.GetId(),
						AppliedIndex: entryIndex,
						Error:        invalid,
					})

					continue
				}
			}
		}

		preRotationPQGen0 := fsm.Registry.Cache.PreparedQueries.Gen0().Size()
		preRotationPQGen1 := fsm.Registry.Cache.PreparedQueries.Gen1().Size()

		if rotated, _ := fsm.Registry.Cache.CheckRotationNeeded(entryIndex); rotated {
			if fsm.sentinelMode {
				fsm.sentinelTracer.SetCacheRotated()
			}
			lifecycle.SendEvent("cache_rotation", map[string]any{
				"preRotationPQGen0": preRotationPQGen0,
				"preRotationPQGen1": preRotationPQGen1,
				"entryIndex":        entryIndex,
				"currentGeneration": fsm.Registry.Cache.CurrentGeneration(),
				"gen0Base":          fsm.Registry.Cache.BaseIndex.Gen0,
				"gen1Base":          fsm.Registry.Cache.BaseIndex.Gen1,
				"volumeGen0Size":    fsm.Registry.Cache.Volumes.Gen0().Size(),
				"volumeGen1Size":    fsm.Registry.Cache.Volumes.Gen1().Size(),
				"ledgerGen0Size":    fsm.Registry.Cache.Ledgers.Gen0().Size(),
				"ledgerGen1Size":    fsm.Registry.Cache.Ledgers.Gen1().Size(),
				"prepQueryGen0Size": fsm.Registry.Cache.PreparedQueries.Gen0().Size(),
				"prepQueryGen1Size": fsm.Registry.Cache.PreparedQueries.Gen1().Size(),
				"boundaryGen0Size":  fsm.Registry.Cache.Boundaries.Gen0().Size(),
				"boundaryGen1Size":  fsm.Registry.Cache.Boundaries.Gen1().Size(),
			})
			if fsm.logger.Enabled(logging.DebugLevel) {
				fsm.logger.WithFields(map[string]any{
					"entryIndex":        entryIndex,
					"currentGeneration": fsm.Registry.Cache.CurrentGeneration(),
					"gen0":              fsm.Registry.Cache.BaseIndex.Gen0,
					"gen1":              fsm.Registry.Cache.BaseIndex.Gen1,
				}).Debugf("Cache generation rotated")
			}
			rotationStart := time.Now()

			if err := writeCacheRotation(
				batch,
				fsm.Registry.Cache.CurrentGeneration(),
				fsm.Registry.Cache.BaseIndex.Gen0,
				fsm.Registry.Cache.BaseIndex.Gen1,
			); err != nil {
				_ = batch.Cancel()

				return nil, fmt.Errorf("writing cache rotation: %w", err)
			}

			if fsm.BloomFilters != nil && fsm.BloomFilters.IsReady() {
				epoch, replace := fsm.BloomFilters.PersistedReplacement()
				var err error
				if replace && bloomReplacement && bloomReplacementEpoch == epoch {
					// This batch already contains the complete projection for
					// this epoch; later rotations need only their dirty blocks.
					err = fsm.BloomFilters.PersistDirtyBlocksAfterReplacement(batch)
				} else {
					err = fsm.BloomFilters.PersistDirtyBlocks(batch)
				}
				if err != nil {
					_ = batch.Cancel()

					return nil, fmt.Errorf("persisting bloom dirty blocks: %w", err)
				}
				if replace {
					bloomReplacementEpoch = epoch
					bloomReplacement = true
				}
			}

			fsm.rotationDurationHistogram.Record(context.Background(), time.Since(rotationStart).Seconds())
		}

		fsm.State.LastAppliedIndex++

		if entry.GetType() != raftpb.EntryNormal || len(entry.GetData()) == 0 {
			if fsm.sentinelMode {
				fsm.sentinelTracer.SkipEntry(entryIndex, entry.GetType().String(), len(entry.GetData()))
			}

			// EN-1413: ConfChange entries do not carry business state,
			// but they carry cluster membership which must land in the
			// same Pebble batch as the surrounding business writes.
			// Otherwise a crash (or a snapshot restore that wipes
			// Pebble) between the FSM commit and a separate peer-store
			// commit would lose the membership change. The Node
			// registers a handler that writes the peer entry via the
			// supplied session; replay (boot WAL replay or post-
			// snapshot spool replay) re-asserts the same row.
			if entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2 {
				if err := fsm.confChangeHandler(entry, batch); err != nil {
					_ = batch.Cancel()

					return nil, fmt.Errorf("applying ConfChange at index %d: %w", entryIndex, err)
				}
			}

			continue
		}

		if proposals.IntentCount(cmd) == 0 && len(proposals.TechnicalUpdates(cmd)) == 0 {
			if fsm.sentinelMode && fsm.logger.Enabled(logging.TraceLevel) {
				fsm.logger.WithFields(map[string]any{
					"raftIndex":  entryIndex,
					"proposalID": cmd.GetId(),
				}).Tracef("SENTINEL: skipping no-op proposal")
			}

			ret.Results = append(ret.Results, ApplyResult{ProposalID: cmd.GetId(), AppliedIndex: entryIndex})

			continue
		}

		if fsm.sentinelMode {
			fsm.sentinelTracer.StartEntry(entryIndex, cmd.GetId(), proposals.IntentCount(cmd))
		}

		result, err := fsm.applyProposal(ctx, entryIndex, batch, cmd)
		if err != nil {
			_ = batch.Cancel()

			return nil, err
		}

		result.AppliedIndex = entryIndex

		if fsm.sentinelMode {
			if result.Error != nil {
				fsm.sentinelTracer.RecordRejected(result.Error.Error())
			} else {
				fsm.sentinelTracer.RecordApplied(
					result.ledgerNames, len(result.createdLogs),
					len(result.volumeUpdates), len(result.purgedVolumeKeys),
				)
			}
		}

		if result.SinkConfigChanged {
			sinkConfigChanged = true
		}

		if result.MirrorConfigChanged {
			mirrorConfigChanged = true
		}

		ret.Results = append(ret.Results, *result)

		// Checkpoint-trigger detection. The applier is responsible for pre-
		// splitting the entries slice so any trigger entry is the last one in
		// this batch; the FSM only records the flag here and lets the batch
		// commit through the normal pipelined path (via CommitPreparedBatch
		// → runCommitter). This restores the "one batch = one commit" invariant
		// that mid-batch synchronous commits used to violate.
		//
		// The position invariant is enforced upfront by
		// ValidateCheckpointEntryPositions at the start of PrepareEntries — by
		// the time we reach this point any trigger entry is guaranteed to be
		// the last one. The assert below is a belt-and-braces check kept in
		// place because reaching it would mean either the upfront validator and
		// this dynamic detection disagree, or applyProposal produced a trigger
		// effect from a proposal whose orders did not carry a trigger.
		queryCheckpointCreated := result.QueryCheckpointCreated > 0

		if queryCheckpointCreated && i != len(decoded)-1 {
			assert.Unreachable("checkpoint trigger entry not last in PrepareDecodedEntries batch", map[string]any{
				"raftIndex":  entryIndex,
				"proposalID": cmd.GetId(),
				"position":   i,
				"entryCount": len(decoded),
			})

			_ = batch.Cancel()

			return nil, fmt.Errorf(
				"checkpoint trigger entry at position %d/%d in PrepareDecodedEntries batch (raft index %d) — applier must pre-split",
				i, len(decoded), entryIndex,
			)
		}

		if queryCheckpointCreated {
			ret.CheckpointRequired = true
			ret.QueryCheckpointID = result.QueryCheckpointCreated
		}
	}

	err := SetAppliedIndex(batch, fsm.State.LastAppliedIndex)
	if err != nil {
		_ = batch.Cancel()

		return nil, fmt.Errorf("setting applied index: %w", err)
	}
	if fsm.BloomFilters != nil && fsm.BloomFilters.IsReady() {
		epoch, replace := fsm.BloomFilters.PersistedReplacement()
		if !replace || (bloomReplacement && bloomReplacementEpoch == epoch) {
			if err := bloom.SealProjectionAt(batch, fsm.State.LastAppliedIndex); err != nil {
				_ = batch.Cancel()

				return nil, err
			}
		}
	}

	err = StoreLastAppliedTimestamp(batch, fsm.State.LastAppliedTimestamp)
	if err != nil {
		_ = batch.Cancel()

		return nil, fmt.Errorf("setting last applied timestamp: %w", err)
	}

	// Capture all post-commit data now, so CommitPreparedBatch does not
	// need to read mutable fsm fields.
	pb := &PreparedBatch{
		batch:                 batch,
		Result:                ret,
		lastAppliedIndex:      fsm.State.LastAppliedIndex,
		lastSequenceID:        fsm.State.NextSequenceID - 1,
		sinkConfigChanged:     sinkConfigChanged,
		mirrorConfigChanged:   mirrorConfigChanged,
		bloomReplacement:      bloomReplacement,
		bloomReplacementEpoch: bloomReplacementEpoch,
		entryCount:            len(decoded),
	}
	if fsm.State.ClusterPolicy != nil {
		pb.capabilityPolicy = fsm.State.ClusterPolicy.CloneVT()
	}

	// Capture sentinel data before releasing the lock.
	if fsm.sentinelMode {
		pb.sentinelMode = true
		pb.sentinelUpdates = deduplicateVolumeUpdates(ret.Results)
		pb.sentinelLedgerNames, pb.sentinelDeletedLedgerNames = collectSentinelLedgerNames(ret.Results)
		pb.sentinelTracer = fsm.sentinelTracer
	}

	// Capture query checkpoint deletions.
	for _, r := range ret.Results {
		if cpID := r.QueryCheckpointDeleted; cpID > 0 {
			pb.checkpointDeletes = append(pb.checkpointDeletes, cpID)
		}
	}

	return pb, nil
}

// CommitPreparedBatch commits the Pebble batch from a PreparedBatch and runs
// all post-commit side effects (sentinel checks, notifications, dispatches).
//
// This is the second half of the pipelining split. It does NOT hold fsm.mu
// and only uses atomic fields, captured data from PreparedBatch, and
// thread-safe notifier/channel operations.
func (fsm *Machine) CommitPreparedBatch(ctx context.Context, pb *PreparedBatch) error {
	commitStart := time.Now()

	err := pb.batch.Commit()
	if err != nil {
		return fmt.Errorf("committing batch: %w", err)
	}
	// Terminal backup history is durable now. Until this point status readers
	// use the in-memory precommit projection left by BackupJobsState.terminate.
	fsm.Registry.BackupJobs.ClearCommittedTerminalJobs(pb.lastAppliedIndex)

	pb.batch = nil // committed, prevent double-close
	if pb.capabilityPolicy != nil {
		fsm.committedClusterPolicy.Store(pb.capabilityPolicy)
	}
	if pb.bloomReplacement {
		fsm.BloomFilters.ConfirmPersistedReplacement(pb.bloomReplacementEpoch)
	}
	if fsm.capabilityPolicyCommitHandler != nil && pb.capabilityPolicy != nil {
		fsm.capabilityPolicyCommitHandler(pb.capabilityPolicy.AsReader())
	}

	fsm.batchCommitHistogram.Record(ctx, time.Since(commitStart).Seconds())

	lifecycle.SendEvent("batch_committed", map[string]any{
		"lastAppliedIndex": pb.lastAppliedIndex,
		"entryCount":       pb.entryCount,
		"volumeUpdates":    len(pb.sentinelUpdates),
	})

	// Post-commit sentinel checks. The Reader is materialised inside the
	// callback only — it has no field on Machine and never escapes this scope,
	// which keeps the hot path structurally read-free outside of this block.
	// When sentinelMode is off, sentinel.Run is a no-op. We also skip the
	// snapshot open when both update sets are empty (typical for batches with
	// no volume mutations) — avoids the snapshot/close cost in the empty case.
	//
	// The factory uses a snapshot read handle (not a direct one) so the view
	// is pinned to the DB state right after this batch's commit. With the
	// fix/checkpoint-commit-race refactor, all main-store commits go through
	// runCommitter so no other write should race with this read, but the
	// snapshot is cheap and ensures the sentinel keeps the right invariant
	// even if a future change reintroduces a synchronous commit path.
	if len(pb.sentinelUpdates) == 0 && len(pb.sentinelLedgerNames) == 0 {
		// Nothing to verify — skip the snapshot open entirely.
	} else if err := fsm.sentinel.Run(func(sentinelHandle dal.PebbleReader) error {
		if len(pb.sentinelUpdates) > 0 {
			if err := verifyPostCommitVolumes(
				sentinelHandle, fsm.Registry.Attrs.Volume,
				pb.sentinelUpdates, pb.lastAppliedIndex, fsm.logger,
			); err != nil {
				fsm.logger.Errorf("POST-COMMIT VOLUME ASSERTION FAILED: %v", err)
				pb.sentinelTracer.Dump(fsm.logger)

				return fmt.Errorf("post-commit volume assertion failed: %w", err)
			}
		}

		if len(pb.sentinelLedgerNames) > 0 {
			if fsm.logger.Enabled(logging.TraceLevel) {
				fsm.logger.Tracef("Verifying aggregated volume balance for %d ledgers at raft index %d", len(pb.sentinelLedgerNames), pb.lastAppliedIndex)
			}

			if err := verifyAggregatedVolumesBalanced(
				sentinelHandle, fsm.Registry.Attrs.Volume, pb.sentinelLedgerNames, pb.sentinelDeletedLedgerNames, pb.lastAppliedIndex, fsm.logger,
			); err != nil {
				fsm.logger.Errorf("AGGREGATED VOLUME BALANCE CHECK FAILED: %v", err)
				dumpCacheVsPebbleCoherence(sentinelHandle, fsm.Registry.Cache, pb.lastAppliedIndex, fsm.logger)
				pb.sentinelTracer.Dump(fsm.logger)

				return fmt.Errorf("aggregated volume balance check failed: %w", err)
			}
		}

		if assert.Enabled {
			// Stated rather than positional: the guard before sentinel.Run
			// skips this callback when both sets are empty, so a constant true
			// would hold only for as long as this block stays under that
			// guard. Spelling the condition out means a refactor that moves or
			// widens the block reports a false Sometimes instead of silently
			// certifying an empty verification.
			assert.Sometimes(
				len(pb.sentinelUpdates)+len(pb.sentinelLedgerNames) > 0,
				"nonempty sentinel verification completed",
				map[string]any{
					"raftIndex":     pb.lastAppliedIndex,
					"volumeUpdates": len(pb.sentinelUpdates),
					"ledgers":       len(pb.sentinelLedgerNames),
				},
			)
		}

		return nil
	}); err != nil {
		return err
	}

	previousPersisted := fsm.lastPersistedIndex.Load()
	fsm.publishApplied(pb.lastAppliedIndex)

	if pb.lastAppliedIndex != previousPersisted+uint64(pb.entryCount) { // #nosec G115 -- The entry count is nonnegative.
		if fsm.logger.Enabled(logging.DebugLevel) {
			fsm.logger.WithFields(map[string]any{
				"previousPersisted": previousPersisted,
				"newPersisted":      pb.lastAppliedIndex,
				"entryCount":        pb.entryCount,
			}).Debugf("lastPersistedIndex updated (non-trivial jump)")
		}
	}

	// Dispatch post-commit side effects using captured data.
	for _, cpID := range pb.checkpointDeletes {
		fsm.deleteQueryCheckpointFiles(cpID)
	}

	fsm.notifier.NotifyLogsCommitted(pb.lastSequenceID)

	if pb.sinkConfigChanged || pb.mirrorConfigChanged {
		fsm.notifier.NotifyConfigChanged()
	}

	// These facts belong to this prepared batch. The next preparation may
	// already have changed the live FSM, and only a successful commit counts.
	//
	// Guarded, unlike the counters it reads: nothing here escapes the guard, so
	// there is no value another caller could find silently zero, and an unarmed
	// build skips a walk and a map allocation on every commit. See the
	// contributing guide's rule on what belongs inside a guard.
	if assert.Enabled {
		for _, result := range pb.Result.Results {
			if result.Error != nil || result.Replayed {
				continue
			}
			details := map[string]any{
				"proposalId":   result.ProposalID,
				"raftIndex":    result.AppliedIndex,
				"transactions": result.createdTransactions,
			}
			assert.Sometimes(result.createdTransactions >= 2, "multi-transaction proposal committed", details)
			assert.Sometimes(result.revertedTransaction, "transaction revert committed", details)
		}
	}

	return nil
}

// ApplyEntries processes entries and commits synchronously. This is a
// convenience wrapper around PrepareEntries + CommitPreparedBatch for
// callers that do not need pipelining (spool replay, WAL replay).
//
// Callers must pre-split entries so that any checkpoint-triggering entry is
// the last in the slice (see state.ClassifyCheckpointOrderPosition); the FSM
// enforces this with a defensive check inside PrepareEntries.
func (fsm *Machine) ApplyEntries(ctx context.Context, sessions dal.WriteSessionFactory, entries ...*raftpb.Entry) (*ApplyEntriesResult, error) {
	pb, err := fsm.PrepareEntries(ctx, sessions, entries...)
	if err != nil {
		return nil, err
	}

	if err := fsm.CommitPreparedBatch(ctx, pb); err != nil {
		return nil, err
	}

	return pb.Result, nil
}

// deleteQueryCheckpointFiles removes the physical files for a deleted checkpoint.
// Called after the batch containing the DeleteQueryCheckpoint metadata removal is committed.
func (fsm *Machine) deleteQueryCheckpointFiles(checkpointID uint64) {
	if err := fsm.fileArtifacts.DeleteQueryCheckpointFiles(checkpointID); err != nil {
		if fsm.logger.Enabled(logging.DebugLevel) {
			fsm.logger.WithFields(map[string]any{
				"error":        err,
				"checkpointID": checkpointID,
			}).Debugf("Failed to delete query checkpoint files (may not exist on this node)")
		}
	}
}

// Preload applies preloaded data to the Machine's volatile state.
// batch and genByte are used for incremental 0xFF persistence of NumscriptParsed entries.
func (fsm *Machine) Preload(executionPlan *raftcmdpb.ExecutionPlan, batch *dal.WriteSession, genByte byte) error {
	if executionPlan == nil {
		return nil
	}

	// Validate the entire preload before changing any live cache or idempotency state.
	seen := make(map[struct {
		code uint32
		id   attributes.U128
	}]struct{}, len(executionPlan.GetAttributes()))
	for i, plan := range executionPlan.GetAttributes() {
		if err := validatePlan(plan, i); err != nil {
			return err
		}
		id := attributes.U128FromBytes(plan.GetId().GetId())
		key := struct {
			code uint32
			id   attributes.U128
		}{plan.GetAttrCode(), id}
		if _, duplicate := seen[key]; duplicate {
			return &domain.ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("plans[%d]: duplicate attribute coverage", i)}
		}
		seen[key] = struct{}{}
		if plan.GetValue() != nil && plan.GetAttrCode() != uint32(dal.SubAttrVolume) && plan.GetAttrCode() != uint32(dal.SubAttrMetadata) {
			if err := fsm.cacheSnapshotter.ValidatePreload(plan.GetId(), byte(plan.GetAttrCode()), plan.GetValue()); err != nil { // #nosec G115 -- The attribute code was checked by validatePlan before use.
				return &domain.ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("plans[%d]: invalid preload: %v", i, err)}
			}
		}
	}
	seenIdempotency := make(map[string]struct{}, len(executionPlan.GetIdempotencyKeys()))
	for i, key := range executionPlan.GetIdempotencyKeys() {
		if key == nil || key.GetKey() == "" {
			return &domain.ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("idempotency_keys[%d]: empty key", i)}
		}
		if _, duplicate := seenIdempotency[key.GetKey()]; duplicate {
			return &domain.ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("idempotency_keys[%d]: duplicate key", i)}
		}
		seenIdempotency[key.GetKey()] = struct{}{}
	}

	if len(executionPlan.GetAttributes()) == 0 {
		fsm.restorePlanIdempotency(executionPlan)

		return nil
	}

	// The preloads must target gen0 or gen1. The admission uses the
	// IndexTracker to predict the next Raft index and compute the boundary.
	// A mismatch here indicates a bug in the preload/cache coordination.
	switch executionPlan.GetLastPersistedIndex() {
	case fsm.Registry.Cache.BaseIndex.Gen0:
		if fsm.logger.Enabled(logging.DebugLevel) {
			fsm.logger.Debug("Selecting cache generation 0")
		}
	case fsm.Registry.Cache.BaseIndex.Gen1:
		if fsm.logger.Enabled(logging.DebugLevel) {
			fsm.logger.Debug("Selecting cache generation 1")
		}
	default:
		details := map[string]any{
			"lastPersistedIndex":  executionPlan.GetLastPersistedIndex(),
			"gen0":                fsm.Registry.Cache.BaseIndex.Gen0,
			"gen1":                fsm.Registry.Cache.BaseIndex.Gen1,
			"currentGeneration":   fsm.Registry.Cache.CurrentGeneration(),
			"generationThreshold": fsm.Registry.Cache.GenerationThreshold(),
			"lastAppliedIndex":    fsm.State.LastAppliedIndex,
			"attributeCount":      len(executionPlan.GetAttributes()),
		}
		fsm.logger.WithFields(details).Errorf("Preload boundary mismatch: LastPersistedIndex does not match Gen0 or Gen1")
		assert.Unreachable("preload boundary mismatch should be prevented by predicted_index check", details)
		lifecycle.SendEvent("preload_boundary_mismatch", details)

		return fmt.Errorf("preloading preloaded index is invalid: lastPersistedIndex=%d gen0=%d gen1=%d currentGen=%d lastApplied=%d",
			executionPlan.GetLastPersistedIndex(),
			fsm.Registry.Cache.BaseIndex.Gen0,
			fsm.Registry.Cache.BaseIndex.Gen1,
			fsm.Registry.Cache.CurrentGeneration(),
			fsm.State.LastAppliedIndex,
		)
	}

	seeds, err := fsm.prepareAccountPreload(executionPlan.GetAttributes())
	if err != nil {
		return &domain.ErrInvalidExecutionPlan{Reason_: err.Error()}
	}
	for i, seed := range seeds {
		if !seed.account {
			continue
		}
		if err := fsm.cacheSnapshotter.ValidatePreloadWithID(seed.cacheID, byte(seed.plan.GetAttrCode()), seed.plan.GetValue()); err != nil { // #nosec G115 -- validatePlan bounded attr_code.
			return &domain.ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("account seeds[%d]: invalid preload: %v", i, err)}
		}
	}

	fsm.restorePlanIdempotency(executionPlan)

	gen1Byte := genByte ^ 1
	for _, seed := range seeds {
		plan := seed.plan
		value := plan.GetValue()
		if value == nil {
			// Coverage-only entry: nothing to seed. The gen0→gen1 fallback
			// in AttributeCache.Get and the lazy gen1→gen0 promote in
			// KeyStore.Tombstone cover the handler's reads and deletes
			// respectively; coverage_bits (invariant #9) bounds the read
			// horizon to admission's declared preload set. Keeps Preload
			// O(seeds) instead of O(coverage entries).
			continue
		}

		attrCode := byte(plan.GetAttrCode()) // #nosec G115 -- The attribute code was checked by validatePlan before use.

		// Seed: MirrorPreload writes gen0+gen1 with the Pebble-loaded
		// payload. Gen1-wins semantics preserve any fresher value a
		// concurrent write may have already populated between admission's
		// Pebble scan and apply.
		if seed.account {
			if err := fsm.cacheSnapshotter.MirrorPreloadWithID(batch, genByte, gen1Byte, seed.cacheID, attrCode, value); err != nil {
				return err
			}

			continue
		}
		if err := fsm.cacheSnapshotter.MirrorPreload(batch, genByte, gen1Byte, plan.GetId(), attrCode, value); err != nil {
			return err
		}
	}

	return nil
}

func (fsm *Machine) restorePlanIdempotency(executionPlan *raftcmdpb.ExecutionPlan) {
	// Idempotency keys live outside the AttributeCoverage stream — they are not
	// a cache attribute (the FSM applies them to the dedicated Idempotency-
	// Store, not the per-kind cache). Apply them after plan validation:
	// a proposal carrying only idempotency keys (idempotent maintenance /
	// signature orders with no attribute needs) must still restore the
	// IdempotencyStore, otherwise at-most-once breaks on replay.
	for _, ik := range executionPlan.GetIdempotencyKeys() {
		// Install any value carrying an outcome — a committed log sequence or a
		// frozen business failure. Both must restore so a duplicate replays its
		// stored outcome instead of re-executing. Two guards protect the map:
		//
		// (1) Eviction. Skip a value a committed IdempotencyEviction already
		// removed between the leader's plan-build and this apply: re-injecting it
		// leaves the map ahead of Pebble, so a restart (which rebuilds the map from
		// Pebble) diverges from a live node at the same applied index. Eviction
		// status is read from the replicated eviction cutoff, NOT the HLC: an
		// eviction is a technical-only proposal that never advances
		// LastAppliedTimestamp, so on an idle cluster the HLC lags the eviction's
		// wall-clock cutoff and would wrongly consider the removed value live.
		//
		// (2) Freshness. Never re-inject a value older than the one already in the
		// map. Two proposals can carry the same expired-but-not-yet-evicted value
		// in their plans; if the first supersedes it with a fresh outcome, the
		// second's stale plan value must not clobber that live outcome — doing so
		// lets the duplicate re-execute, breaking at-most-once. created_at is the
		// apply HLC, strictly monotonic, so a newer outcome always has a strictly
		// higher created_at.
		v := ik.GetValue()
		if v == nil || (v.GetFirstLogSequence() == 0 && v.GetFailure() == nil) ||
			IdempotencyEvicted(v.GetExpiresAt(), fsm.State.LastIdempotencyEvictionCutoff) {
			continue
		}

		if existing, ok := fsm.Registry.Idempotency.Get(ik.GetKey()); !ok || v.GetCreatedAt() >= existing.GetCreatedAt() {
			fsm.Registry.Idempotency.Put(ik.GetKey(), v)
		}
	}
}

// authorizedInMaintenanceMode returns true if every order in the batch is a SetMaintenanceMode order.
func authorizedInMaintenanceMode(orders []*raftcmdpb.Order) bool {
	for _, order := range orders {
		system := order.GetSystemScoped()
		if system == nil {
			return false
		}

		if _, ok := system.GetPayload().(*raftcmdpb.SystemScopedOrder_SetMaintenanceMode); !ok {
			return false
		}
	}

	return true
}

func drainMarkerOnly(proposal *raftcmdpb.Proposal) bool {
	updates := proposals.TechnicalUpdates(proposal)
	if proposals.IntentCount(proposal) != 0 || len(updates) != 1 {
		return false
	}
	_, ok := updates[0].GetKind().(*raftcmdpb.TechnicalUpdate_DrainMarker)

	return ok
}

func drainReleaseOnly(proposal *raftcmdpb.Proposal) bool {
	updates := proposals.TechnicalUpdates(proposal)
	if proposals.IntentCount(proposal) != 0 || len(updates) != 1 {
		return false
	}
	_, ok := updates[0].GetKind().(*raftcmdpb.TechnicalUpdate_DrainRelease)

	return ok
}

func containsDrainMarker(proposal *raftcmdpb.Proposal) bool {
	for _, update := range proposals.TechnicalUpdates(proposal) {
		if _, ok := update.GetKind().(*raftcmdpb.TechnicalUpdate_DrainMarker); ok {
			return true
		}
	}

	return false
}

func containsDrainRelease(proposal *raftcmdpb.Proposal) bool {
	for _, update := range proposals.TechnicalUpdates(proposal) {
		if _, ok := update.GetKind().(*raftcmdpb.TechnicalUpdate_DrainRelease); ok {
			return true
		}
	}

	return false
}

// checkStaleProposal rejects proposals whose predicted index or cache epoch
// doesn't match the current state. This detects stale proposals admitted with
// an inflated IndexTracker or before a cache reset.
func (fsm *Machine) checkStaleProposal(raftIndex uint64, proposal *raftcmdpb.Proposal) domain.Describable {
	if predicted := proposal.GetPredictedIndex(); predicted != 0 && predicted != raftIndex {
		if fsm.logger.Enabled(logging.TraceLevel) {
			fsm.logger.WithFields(map[string]any{
				"predictedIndex": predicted,
				"actualIndex":    raftIndex,
				"proposalID":     proposal.GetId(),
			}).Tracef("Rejecting proposal: predicted index mismatch (stale tracker)")
		}

		assert.Reachable("stale proposal rejected: predicted index mismatch", map[string]any{
			"predictedIndex": predicted,
			"actualIndex":    raftIndex,
			"proposalID":     proposal.GetId(),
		})

		lifecycle.SendEvent("stale_proposal_rejected", map[string]any{
			"predictedIndex": predicted,
			"actualIndex":    raftIndex,
		})

		return domain.ErrStaleProposal
	}

	if preloadEpoch := proposal.GetExecutionPlan().GetCacheEpoch(); preloadEpoch != 0 && preloadEpoch != fsm.Registry.Cache.Epoch() {
		if fsm.logger.Enabled(logging.TraceLevel) {
			fsm.logger.WithFields(map[string]any{
				"preloadEpoch": preloadEpoch,
				"cacheEpoch":   fsm.Registry.Cache.Epoch(),
				"proposalID":   proposal.GetId(),
				"raftIndex":    raftIndex,
			}).Tracef("Rejecting proposal: cache epoch mismatch (cache was reset)")
		}

		assert.Reachable("stale proposal rejected: cache epoch mismatch", map[string]any{
			"preloadEpoch": preloadEpoch,
			"cacheEpoch":   fsm.Registry.Cache.Epoch(),
			"proposalID":   proposal.GetId(),
			"raftIndex":    raftIndex,
		})

		return domain.ErrStaleProposal
	}

	return nil
}

// applyProposal processes all orders in a proposal atomically.
// Uses RequestProcessor which handles rollback internally via WriteSet.
//
// Phase ordering matters: checkStaleProposal and Preload run BEFORE
// applyTechnicalUpdates so that technical updates that need to consult
// the cache see the values the leader captured in the preload.
// Previously these two ran only on orders-bearing proposals, so
// technical-only proposals (cluster config, idempotency eviction,
// index-ready) silently ignored any PredictedIndex or Preload they
// carried.
// planInvariantFailure extracts the typed failure wrapped in err when
// it is a coverage / execution-plan invariant violation. Returns nil
// when err is some other kind of error (Pebble write failure, etc.) so
// the caller can fall through to the FSM-killing path.
//
// Admission ships bits that don't match the AttributeCoverage slice →
// *ErrCoverageMiss or *domain.ErrInvalidExecutionPlan. Both are
// UncommittedFailures with KindInternal. Surfacing
// them via ApplyResult.Error rejects the proposal as a business error instead
// of wedging the FSM apply loop; the proposal is malformed, but the FSM state
// is not (no cache mutation lands before Merge).
func planInvariantFailure(err error) domain.Describable {
	if miss, ok := errors.AsType[*ErrCoverageMiss](err); ok {
		return miss
	}

	if invalid, ok := errors.AsType[*domain.ErrInvalidExecutionPlan](err); ok {
		return invalid
	}

	return nil
}

func (fsm *Machine) applyProposal(ctx context.Context, raftIndex uint64, batch *dal.WriteSession, proposal *raftcmdpb.Proposal) (*ApplyResult, error) {
	// FSM-level safety net mirroring the admission check: a checkpoint trigger
	// (CreateQueryCheckpoint) must be the last order. The
	// applier relies on this so it can place a Pebble-batch boundary at this
	// proposal — a trigger that is not last would force a mid-batch commit
	// and race the pipelined committer. Any violation here means the
	// admission path was bypassed (replay of a pre-fix proposal, or a future
	// bug); refuse to apply rather than corrupt state.
	if ClassifyCheckpointOrderPosition(proposals.BatchOrders(proposal)) == CheckpointOrderInvalid {
		assert.Unreachable("checkpoint trigger order not last in proposal", map[string]any{
			"raftIndex":  raftIndex,
			"proposalID": proposal.GetId(),
			"orderCount": proposals.IntentCount(proposal),
		})

		return nil, fmt.Errorf("checkpoint trigger order not last in proposal id=%d at raft index %d", proposal.GetId(), raftIndex)
	}

	// Once the audit sequence is exhausted there is no key under which a fresh
	// success or failure can be recorded. Stop every proposal carrying orders
	// before preload, HLC, technical updates, or order processing can mutate
	// state. This terminal cluster state also rejects an idempotency replay: its
	// replay classification happens after preload and technical updates, which
	// are deliberately kept beyond this no-mutation guard. MaxUint64 itself is
	// not allocatable because persisting it would make the next sequence wrap to
	// zero (EN-1860).
	if len(proposals.BatchOrders(proposal)) > 0 {
		if fsm.State.AuditKey == "" {
			return nil, errors.New("invariant: audit key is not committed before orders")
		}
		if _, exhausted := domain.CheckedNextSequence(fsm.State.NextAuditSequenceID, domain.SequenceCounterAudit); exhausted != nil {
			return nil, exhausted
		}
	}

	// Build the result up-front so every business-error branch below can
	// stash its rejection on the same ApplyResult — including the per-order
	// rejections (e.g. ErrBackupInProgress) that applyTechnicalUpdates
	// writes. For technical-only proposals the result is the only thing
	// returned anyway.
	result := &ApplyResult{ProposalID: proposal.GetId()}
	if containsDrainMarker(proposal) && !drainMarkerOnly(proposal) || containsDrainRelease(proposal) && !drainReleaseOnly(proposal) {
		result.Error = &domain.BusinessError{Err: domain.ErrMaintenanceMode}

		return result, nil
	}
	if drain := fsm.State.DrainState; drain != nil && drain.GetReleasedIndex() == 0 && raftIndex > drain.GetIndex() &&
		(proposals.IntentCount(proposal) > 0 || len(proposals.TechnicalUpdates(proposal)) > 0) && !drainMarkerOnly(proposal) && !drainReleaseOnly(proposal) {
		result.Error = &domain.BusinessError{Err: domain.ErrMaintenanceMode}

		return result, nil
	}

	// checkStaleProposal is a no-op when PredictedIndex and CacheEpoch
	// are both unset, so legacy technical-only proposals (none today
	// set them) are unaffected.
	if err := fsm.checkStaleProposal(raftIndex, proposal); err != nil {
		result.Error = &domain.BusinessError{Err: err}

		return result, nil
	}

	// Preload is a no-op when the proposal carries no ExecutionPlan.
	genByte := byte(fsm.Registry.Cache.CurrentGeneration() % 2)
	if err := fsm.Preload(proposal.GetExecutionPlan(), batch, genByte); err != nil {
		if invariant := planInvariantFailure(err); invariant != nil {
			// Malformed AttributeCoverage caught before any MirrorPreload
			// — no cache mutation landed. Surface as a business rejection
			// in the same shape as scope-level plan invariants so the
			// admission side can diagnose its bug.
			return &ApplyResult{
				ProposalID: proposal.GetId(),
				Error:      &domain.BusinessError{Err: invariant},
			}, nil
		}

		return nil, fmt.Errorf("raftIndex=%d: %w", raftIndex, err)
	}

	// Reset the reusable WriteSet up-front with proposal.GetDate() so the
	// technical-update phase queues its writes through the same overlay
	// the order phase will eventually drain via Merge. The Date will be
	// re-pointed to the HLC-advanced effective date below before
	// ProcessOrders runs (idempotency reads/writes use it; tech updates
	// do not).
	fsm.writeSet.Reset(proposal.GetDate())
	buffer := fsm.writeSet

	// scopeFactory is the Scope factory used by both ProcessOrders (one scope
	// per order, narrowed by Order.coverage_bits) and applyTechnicalUpdates
	// (one scope per TechnicalUpdate, narrowed by tu.coverage_bits). The
	// post-orders ValidateTransientVolumes uses scopeFactory(nil, nil) — full
	// proposal coverage — since the validation is cross-order by nature.
	scopeFactory := NewScopeFactory(buffer, proposal.GetExecutionPlan(), fsm.logger, fsm.preloadMissCounter, raftIndex)

	// Native policy controls are operational consensus state: no business log,
	// audit sequence, idempotency outcome or HLC advancement.
	var controlErr domain.Describable
	isControl := true
	switch control := proposal.GetPayload().(type) {
	case *raftcmdpb.Proposal_SetClusterPolicy:
		controlErr = fsm.processor.ProcessClusterPolicy(control.SetClusterPolicy, scopeFactory)
	case *raftcmdpb.Proposal_CapabilityActivation:
		switch {
		case control.CapabilityActivation.GetId() == uint32(capabilities.UnifiedClusterConfig) && fsm.State.ClusterPolicy.GetRevision() == 0:
			controlErr = &domain.ErrClusterPolicyInvalid{Detail: "unified cluster configuration requires a committed policy"}
		case control.CapabilityActivation.GetId() == uint32(capabilities.UnifiedClusterConfig) && fsm.State.LastClusterConfig == nil:
			controlErr = &domain.ErrClusterPolicyInvalid{Detail: "unified cluster configuration requires a committed legacy config"}
		default:
			controlErr = fsm.processor.ProcessCapabilityTransition(control.CapabilityActivation, scopeFactory)
		}
	default:
		isControl = false
	}
	if isControl {
		if controlErr != nil {
			result.Error = &domain.BusinessError{Err: controlErr}

			return result, nil
		}
		if err := buffer.Merge(batch, nil); err != nil {
			return nil, fmt.Errorf("merging cluster policy: %w", err)
		}
		// Activation is ordered after the legacy configuration entry on every
		// voter. Import that value into the existing policy revision, so the
		// upgrade itself does not consume an operator revision.
		// TODO(next RC): Remove this import only with a tested migration for
		// released states and a direct rolling path from every supported RC.
		if activation, ok := proposal.GetPayload().(*raftcmdpb.Proposal_CapabilityActivation); ok &&
			activation.CapabilityActivation.GetId() == uint32(capabilities.UnifiedClusterConfig) &&
			!fsm.State.ClusterPolicy.GetTechnicalConfigPresent() {
			imported := fsm.State.ClusterPolicy.CloneVT()
			imported.SetTechnicalConfig(fsm.State.LastClusterConfig)
			if err := SaveClusterPolicy(batch, imported); err != nil {
				return nil, fmt.Errorf("importing cluster config into policy: %w", err)
			}
			fsm.State.UpdateClusterPolicy(imported)
		}
		if control, ok := proposal.GetPayload().(*raftcmdpb.Proposal_SetClusterPolicy); ok &&
			control.SetClusterPolicy.GetPolicy().GetTechnicalConfigPresent() &&
			!fsm.State.LastClusterConfig.EqualVT(fsm.State.ClusterPolicy.TechnicalConfig()) {
			if err := fsm.applyClusterConfig(batch, raftIndex, fsm.State.ClusterPolicy.TechnicalConfig()); err != nil {
				return nil, fmt.Errorf("applying unified cluster configuration: %w", err)
			}
		}
		if limit := fsm.backupHistoryLimit(); limit != 0 {
			if err := fsm.Registry.BackupJobs.PruneHistory(batch, limit); err != nil {
				return nil, err
			}
		}

		return result, nil
	}

	if err := fsm.applyTechnicalUpdates(scopeFactory, batch, raftIndex, proposal); err != nil {
		if invariant := planInvariantFailure(err); invariant != nil {
			// Coverage miss or malformed execution plan in a TU handler
			// — same model as orders: surface as a business rejection,
			// not as an FSM-killing error. The overlay accumulated by
			// earlier TUs is discarded with the WriteSet when the
			// caller cancels the batch, so cache and Pebble stay in
			// lockstep for the next proposal. The audit chain is not
			// extended here: TU-only proposals don't appear in the
			// audit log at all, and a mixed proposal that fails before
			// reaching the orders phase already has its preload-miss
			// recorded by the gatedScope counter + structured log.
			return &ApplyResult{
				ProposalID: proposal.GetId(),
				Error:      &domain.BusinessError{Err: invariant},
			}, nil
		}

		// Backup lifecycle handlers (BackupOrder)
		// surface per-job rejections (ErrBackupInProgress, ErrBackupJobNotFound,
		// ErrBackupJobIDCollision, ErrBackupPublicationMustBeFenced) as typed
		// sentinels. The caller wants
		// these back as proposal-level errors (so the orchestrator can decide
		// whether to retry, abort, etc.) — same model as planInvariantFailure
		// above. Anything else returned from a TU handler is FSM-fatal.
		if errors.Is(err, ErrBackupInProgress) ||
			errors.Is(err, ErrBackupJobIDCollision) ||
			errors.Is(err, ErrBackupJobNotFound) ||
			errors.Is(err, ErrBackupPublicationMustBeFenced) {
			return &ApplyResult{
				ProposalID: proposal.GetId(),
				Error:      err,
			}, nil
		}

		return nil, err
	}

	if proposals.IntentCount(proposal) == 0 {
		// Technical-only proposal: still drain the overlay through Merge so
		// any tech-update writes (PutLedger, PutAccountMetadata, …) reach
		// the cache + Pebble. With no orders there is no log to append; the
		// audit-entry path is skipped entirely.
		if err := buffer.Merge(batch, nil); err != nil {
			return nil, fmt.Errorf("merging technical-update writes: %w", err)
		}

		return &ApplyResult{ProposalID: proposal.GetId()}, nil
	}

	// FSM-level maintenance mode check: reject proposals containing non-maintenance
	// orders that were admitted before maintenance mode was enabled but batched into
	// a Raft entry applied after the maintenance mode flag was set.
	if fsm.sharedState.MaintenanceMode() && !authorizedInMaintenanceMode(proposals.BatchOrders(proposal)) {
		// Proves the admitted-before/applied-after race is actually exercised:
		// this branch only fires when a write passed admission before the
		// maintenance flag flipped on but applies after.
		assert.Reachable("write rejected by FSM maintenance gate after flag flip", map[string]any{
			"proposalID": proposal.GetId(),
			"orderCount": proposals.IntentCount(proposal),
			"raftIndex":  raftIndex,
		})

		result.Error = &domain.BusinessError{Err: domain.ErrMaintenanceMode}

		return result, nil
	}

	// Compute the effective date using the HLC to guarantee monotonicity.
	// Keep the previous value: a proposal that returns without an audit entry
	// must not advance the durable clock, so an uncommitted rejection cannot
	// change the effective date of a later accepted proposal.
	previousTimestamp := fsm.State.LastAppliedTimestamp
	effectiveDate := &commonpb.Timestamp{Data: fsm.State.AdvanceHLC(proposal.GetDate().GetData())}

	// Freeze the retention window for any idempotency outcome this apply stores,
	// from the policy committed before this proposal. Computed once so the audit
	// entry (Idempotency.expires_at) and the stored value agree and neither reads
	// a node-local TTL. 0 = never expires.
	idempotencyExpiresAt := IdempotencyExpiresAt(effectiveDate.GetData(), fsm.State.ClusterPolicy.GetIdempotencyTtlMicros())

	// Re-point the WriteSet at the HLC-advanced effective date. The overlay
	// (Derived) populated by the technical-update phase is preserved — only
	// the timestamp field is rewired so order handlers see the monotonic
	// effective date (used by idempotency TTL checks and CreatedAt stamping).
	buffer.SetDate(effectiveDate)

	orders := proposals.BatchOrders(proposal)

	// The maintenance gate above is the only barrier between an
	// admitted-before/applied-after write and the ledger state. Re-check the
	// inverse immediately before orders mutate state: reaching this point
	// with maintenance active and a non-SetMaintenanceMode order means the
	// gate was bypassed. The flag is FSM-owned (write_set.go) and only
	// mutates when a WriteSet commits, so it cannot change between the gate
	// and here within the same sequential apply — this never fires on the
	// legitimate carve-out (an all-SetMaintenanceMode batch, e.g. flipping
	// the flag off while maintenance is active).
	if fsm.sharedState.MaintenanceMode() && !authorizedInMaintenanceMode(orders) {
		assert.Unreachable("non-maintenance order applied while maintenance mode active", map[string]any{
			"proposalID": proposal.GetId(),
			"orderCount": len(orders),
			"raftIndex":  raftIndex,
		})
	}

	// Classify a prior outcome before running business handlers. A replay
	// returns immediately; a key conflict continues to the failure audit path.
	idempotencyKey := proposal.GetIdempotency().GetKey()

	var (
		proposalHash []byte
		logs         []*raftcmdpb.CreatedLogOrReference
		err          domain.Describable
		replayed     bool
	)

	if idempotencyKey != "" {
		proposalHash = fsm.processor.HashProposal(proposal)

		if stored, ok := fsm.Registry.Idempotency.Get(idempotencyKey); ok &&
			!fsm.Registry.Idempotency.IsExpired(stored, effectiveDate.GetData()) {
			matchingHash := bytes.Equal(proposalHash, stored.GetHash())
			if assert.Enabled {
				details := map[string]any{"proposalId": proposal.GetId(), "raftIndex": raftIndex}
				assert.Sometimes(!matchingHash, "idempotency body conflict rejected", details)
				assert.Sometimes(matchingHash && stored.GetFailure() == nil, "successful idempotency outcome replayed", details)
			}
			switch {
			case !matchingHash:
				err = &domain.ErrIdempotencyKeyConflict{Key: idempotencyKey}
			case stored.GetFailure() != nil:
				replayed = true
				fr := stored.GetFailure()
				failure, validationErr := domain.FailureFactsFromDetails(fr.GetDetails())
				if validationErr != nil {
					return nil, fmt.Errorf("invalid stored idempotency failure: %w", validationErr)
				}
				message, _ := domain.RenderFailureFacts(failure)
				err = &domain.ReplayedFailure{
					ErrReason: domain.ReasonString(fr.GetReason()),
					Msg:       message,
					Details:   fr.GetDetails(),
				}
			default:
				replayed = true
				logs = make([]*raftcmdpb.CreatedLogOrReference, stored.GetLogCount())
				for i := range logs {
					logs[i] = &raftcmdpb.CreatedLogOrReference{
						Type: &raftcmdpb.CreatedLogOrReference_ReferenceSequence{
							ReferenceSequence: stored.GetFirstLogSequence() + uint64(i),
						},
					}
				}
			}
		}
	}

	// A replay of a recorded outcome returns it verbatim — no pipeline, no new
	// log, no audit entry. The original apply already committed its logs and
	// wrote its audit entry; re-recording would stretch the hash chain and
	// duplicate the order bytes on every retry. A conflict (same key, different
	// orders) is a fresh rejection, not a replay, so it still audits below.
	if replayed {
		fsm.State.LastAppliedTimestamp = previousTimestamp
		result.Replayed = true
		if err != nil {
			result.Error = &domain.BusinessError{Err: err}
		} else {
			result.Logs = logs
		}

		return result, nil
	}

	// Process the proposal unless the dedup gate rejected it as a conflict
	// (err set). Handlers see the gated Scope facade for state reads/writes;
	// cross-order signals (schedule, sink config, cleanup, ...) are derived
	// from the per-order log payloads via
	// WriteSet.Absorb. OrdersResult carries the per-order log slice plus the
	// derivations (createdLogs filter, min/max sequence) so applyProposal
	// never re-walks `logs` to rebuild them.
	var ordersResult *processing.OrdersResult
	if err == nil {
		ordersResult, err = fsm.processor.ProcessOrders(orders, scopeFactory, buffer, proposal.GetRequiredCapabilities())
		if ordersResult != nil {
			logs = ordersResult.Logs
		}
	}
	// A rejected internal proposal has no committed business verdict. Discard
	// the staged WriteSet and let the caller retry after its producer is fixed.
	// The error type owns this disposition; successes still take the normal
	// audited path, including historical cluster-policy orders.
	if _, uncommitted := errors.AsType[domain.UncommittedFailure](err); uncommitted {
		fsm.State.LastAppliedTimestamp = previousTimestamp
		result.Error = &domain.BusinessError{Err: err}

		return result, nil
	}

	// Pre-marshal each order once. The same byte slices are (a) bound in
	// the audit hash chain via buildPerItemPayload and (b) persisted to
	// AuditItem.SerializedOrder, so verifiers re-hash the exact bytes
	// captured at apply time instead of re-marshalling an Order proto.
	// This decouples chain verification from vtprotobuf and from the
	// Order proto schema.
	serializedOrders := marshalOrdersForAudit(orders)

	// Hash and persist the same serialized order bytes for both outcomes.
	writeAuditEntry := func(entry *auditpb.AuditEntry, logs []*raftcmdpb.CreatedLogOrReference, label string) error {
		return fsm.writeProposalAuditEntry(batch, proposal, effectiveDate, idempotencyExpiresAt, serializedOrders, entry, logs, label)
	}

	if err != nil {
		// FAILURE: write audit entry and return business error. Uncommitted
		// failures returned above; every remaining failure is an audited
		// business rejection by contract.
		audited, ok := errors.AsType[domain.SerializableError](err)
		if !ok {
			assert.Unreachable("non-auditable order failure reached the audit path", map[string]any{
				"raftIndex":  raftIndex,
				"proposalID": proposal.GetId(),
				"reason":     err.Reason(),
			})

			return nil, fmt.Errorf("invariant: order failure %q is neither uncommitted nor auditable (raft index %d, proposal %d): %w",
				err.Reason(), raftIndex, proposal.GetId(), err)
		}

		failureEntry := auditpb.AuditEntryFromVTPool()
		failureEntry.Outcome = &auditpb.AuditEntry_Failure{Failure: buildAuditFailure(audited)}
		appendErr := writeAuditEntry(failureEntry, nil, "failure")
		failureEntry.ReturnToVTPool()
		if appendErr != nil {
			return nil, appendErr
		}

		if recErr := fsm.recordIdempotencyFailure(batch, idempotencyKey, proposalHash, audited, effectiveDate.GetData(), idempotencyExpiresAt); recErr != nil {
			return nil, recErr
		}

		result.Error = &domain.BusinessError{Err: err}
		result.AuditEntryWritten = true

		return result, nil
	}

	// ValidateTransientVolumes runs after the per-order RestrictTo passes
	// ProcessOrders ran with per-order scopes; the proposal `scope` itself
	// was never narrowed, so the cross-order ledger probe below goes
	// through the proposal-wide coverage the proposer shipped.
	//
	// Validate transient volumes have zero balance. This is a business
	// error (rejected proposal), not a fatal FSM error, so it must be
	// checked before Commit.
	validateScope, scopeErr := scopeFactory.NewProposalScope()
	if scopeErr != nil {
		// Impossible after a successful Preload. Preload already ran
		// validatePlan over every AttributeCoverage in this immutable
		// ExecutionPlan (machine.go Preload), and applyAllPlans re-runs the
		// SAME check on the SAME plan. A failure here means pre-validation
		// and scope construction have diverged — an FSM invariant violation,
		// never a business outcome. Fail loudly: write no audit failure,
		// freeze no idempotency outcome, return no soft ApplyResult. The
		// caller cancels the Pebble batch and propagates, so nothing commits.
		assert.Unreachable("proposal scope construction failed after successful Preload", map[string]any{
			"raftIndex":  raftIndex,
			"proposalID": proposal.GetId(),
			"error":      scopeErr.Error(),
		})

		return nil, fmt.Errorf("invariant: proposal scope construction failed after Preload (raft index %d, proposal %d): %w",
			raftIndex, proposal.GetId(), scopeErr)
	}

	transientErr := buffer.ValidateTransientVolumes(validateScope)
	if transientErr == nil {
		transientErr = buffer.ensureAccountIncarnations(validateScope, ordersResult.MinLogSequence)
	}
	if transientErr == nil {
		transientErr = buffer.applyAccountTypeReclassification(validateScope, orders, logs, raftIndex-1)
	}

	if err := transientErr; err != nil {
		if _, uncommitted := errors.AsType[domain.UncommittedFailure](err); uncommitted {
			fsm.State.LastAppliedTimestamp = previousTimestamp
			result.Error = &domain.BusinessError{Err: err}

			return result, nil
		}
		audited, ok := errors.AsType[domain.SerializableError](err)
		if !ok {
			assert.Unreachable("non-auditable transient validation failure reached the audit path", map[string]any{
				"raftIndex":  raftIndex,
				"proposalID": proposal.GetId(),
				"reason":     err.Reason(),
			})

			return nil, fmt.Errorf("invariant: transient validation failure %q is neither uncommitted nor auditable (raft index %d, proposal %d): %w",
				err.Reason(), raftIndex, proposal.GetId(), err)
		}

		transientFailureEntry := auditpb.AuditEntryFromVTPool()
		transientFailureEntry.Outcome = &auditpb.AuditEntry_Failure{Failure: buildAuditFailure(audited)}
		appendErr := writeAuditEntry(transientFailureEntry, nil, "transient validation failure")
		transientFailureEntry.ReturnToVTPool()
		if appendErr != nil {
			return nil, appendErr
		}

		if recErr := fsm.recordIdempotencyFailure(batch, idempotencyKey, proposalHash, audited, effectiveDate.GetData(), idempotencyExpiresAt); recErr != nil {
			return nil, recErr
		}

		result.Error = &domain.BusinessError{Err: err}
		result.AuditEntryWritten = true

		return result, nil
	}

	// Commit the successful overlay to the cache and Pebble batch, then
	// append the audit and AppliedProposal records in key order.
	sinkConfigChanged := buffer.SinkConfigChanged()
	mirrorConfigChanged := buffer.MirrorConfigChanged()

	// Merge consumes the per-order log slice (CreatedLog or ReferenceSequence)
	// so it can inject Log.purged_volumes using per-order tracking before
	// AppendLogs runs.
	if err := buffer.Merge(batch, logs); err != nil {
		return nil, err
	}

	// CreatedLogs is accumulated during ProcessOrders' single pass — no
	// second walk over `logs` is needed.
	createdLogs := ordersResult.CreatedLogs

	// Freeze the proposal's success outcome under its idempotency key so a
	// duplicate replays the same committed logs instead of re-executing.
	// Sequences are contiguous, so (first, count) reconstructs every reference.
	if idempotencyKey != "" && len(createdLogs) > 0 {
		value := &commonpb.IdempotencyKeyValue{
			FirstLogSequence: createdLogs[0].GetSequence(),
			LogCount:         uint32(len(createdLogs)), // #nosec G115 -- The count is bounded by a single committed protobuf entry.
			Hash:             proposalHash,
			CreatedAt:        effectiveDate.GetData(),
			ExpiresAt:        idempotencyExpiresAt,
		}

		if saveErr := SaveIdempotencyKey(batch, idempotencyKey, value); saveErr != nil {
			return nil, fmt.Errorf("storing idempotency outcome: %w", saveErr)
		}

		fsm.Registry.Idempotency.Put(idempotencyKey, value)
	}

	// Update bloom filters with newly written keys (before batch.Commit).
	if fsm.BloomFilters != nil {
		fsm.BloomFilters.AddCanonicalKeys(buffer.BloomUpdates())
	}

	// Cross-check: volume deltas must match postings in the committed logs.
	if fsm.sentinelMode {
		if err := verifyVolumeDeltasMatchPostings(buffer.AllVolumeUpdates(), createdLogs); err != nil {
			return nil, fmt.Errorf("volume delta/posting cross-check failed at raft index %d: %w", raftIndex, err)
		}
	}

	// Collect ledger IDs for post-commit aggregated balance verification.
	// The check must run after batch.Commit() — reading from the sentinel reader
	// before commit sees stale committed state that excludes the current batch,
	// which produces false positives when batch boundaries differ across nodes.
	ledgerNames := collectLedgerNames(proposals.BatchOrders(proposal))

	// SUCCESS: emit batch-level side effects. The min/max sequence range
	// was accumulated during ProcessOrders — no second walk over `logs`.
	minLogSeq, maxLogSeq := ordersResult.MinLogSequence, ordersResult.MaxLogSequence

	auditSuccess := &auditpb.AuditSuccess{
		MinLogSequence: minLogSeq,
		MaxLogSequence: maxLogSeq,
	}

	// SUCCESS: write the audit entry first (advances State + writes audit
	// + audit items to the batch), then write the AppliedProposal record
	// (SubHistoryAppliedProposal = 0x04, after the audit entries at 0x02 /
	// 0x03 so the ZoneHistory Pebble writes stay monotonically increasing
	// on the sub-prefix dimension — preferred by the memtable skiplist).
	//
	// `auditEntry.GetSequence()` is set by writeAuditEntry to the
	// peeked NextAuditSequenceID, preserving the 1:1
	// AppliedProposal.sequence == AuditEntry.sequence invariant on the
	// success path. Failure paths write no AppliedProposal — the
	// sequence space has gaps that index builder cursors tolerate.
	//
	// Write-failure convention applies here too: if appendAppliedProposal
	// returns an error, the audit state has already advanced in-memory
	// (see writeAuditEntry). The convention is to let that error
	// propagate out of Run() and crash the process; a restart reloads
	// from Pebble and Raft redelivers. Tracked for hardening in EN-1330.
	auditEntry := auditpb.AuditEntryFromVTPool()
	auditEntry.Outcome = &auditpb.AuditEntry_Success{Success: auditSuccess}
	appendErr := writeAuditEntry(auditEntry, logs, "success")
	auditSequence := auditEntry.GetSequence()
	auditEntry.ReturnToVTPool()
	if appendErr != nil {
		return nil, appendErr
	}

	applied := proposalpb.AppliedProposalFromVTPool()
	applied.Sequence = auditSequence
	applied.MinLogSequence = minLogSeq
	applied.MaxLogSequence = maxLogSeq
	if tv := buffer.TransientVolumes(); len(tv) > 0 {
		applied.TransientVolumes = make(map[string]*proposalpb.TouchedVolumeList, len(tv))
		for ledgerName, volumes := range tv {
			applied.TransientVolumes[ledgerName] = &proposalpb.TouchedVolumeList{Volumes: volumes}
		}
	}
	appendErr = appendAppliedProposal(batch, applied)
	applied.ReturnToVTPool()
	if appendErr != nil {
		return nil, fmt.Errorf("appending applied proposal: %w", appendErr)
	}

	fsm.logsAppendedCounter.Add(ctx, int64(len(createdLogs)))

	// Detect query checkpoint create/delete for gating.
	// The processor that created / deleted the checkpoint also emits the id;
	// previously this was reconstructed by walking pendingQueryCheckpointSaves
	// and proposals.BatchOrders(proposal).
	queryCheckpointCreated := buffer.QueryCheckpointCreated()
	queryCheckpointDeleted := buffer.QueryCheckpointDeleted()

	return &ApplyResult{
		ProposalID:             proposal.GetId(),
		Logs:                   logs,
		AuditEntryWritten:      true,
		SinkConfigChanged:      sinkConfigChanged,
		MirrorConfigChanged:    mirrorConfigChanged,
		QueryCheckpointCreated: queryCheckpointCreated,
		QueryCheckpointDeleted: queryCheckpointDeleted,
		volumeUpdates:          buffer.KeptVolumeUpdates(),
		purgedVolumeKeys:       buffer.PurgedVolumeKeys(),
		deletedLedgerNames:     buffer.DeletedLedgerNames(),
		createdLogs:            createdLogs,
		ledgerNames:            ledgerNames,
		// Outcome facts for the commit-milestone properties, accumulated by
		// the pass that produced the logs rather than rebuilt by a second
		// walk over them here. Deliberately NOT behind assert.Enabled: a
		// field populated only in armed builds is a trap for the next caller
		// who reads it for something real, and the cost is nothing beside
		// the ~540ns SDK call it feeds.
		createdTransactions: ordersResult.CreatedTransactions,
		revertedTransaction: ordersResult.RevertedTransaction,
	}, nil
}

// writeProposalAuditEntry appends the hash-chain entry and its items to the
// current Pebble batch. Callers must propagate write failures: the in-memory
// audit state may already have advanced and recovery must replay the entry.
// EN-1330 tracks a transactional stage/commit rework for this failure window.
func (fsm *Machine) writeProposalAuditEntry(batch *dal.WriteSession, proposal *raftcmdpb.Proposal, effectiveDate *commonpb.Timestamp, idempotencyExpiresAt uint64, serializedOrders [][]byte, entry *auditpb.AuditEntry, logs []*raftcmdpb.CreatedLogOrReference, label string) error {
	orders := proposals.BatchOrders(proposal)
	// Sequence must be set BEFORE the header payload is built —
	// BuildHashedHeaderPayload binds entry.Sequence, and the
	// verifier rebuilds the payload from the persisted (non-zero)
	// sequence. Peek NextAuditSequenceID without mutating state;
	// the actual advance happens in AppendAuditEntry below, after
	// the hash is computed, so a partial failure while building the entry
	// does not leak a phantom sequence into FSMState.
	entry.Sequence = fsm.State.NextAuditSequenceID
	entry.Timestamp = effectiveDate
	entry.ProposalId = proposal.GetId()
	entry.OrderCount = uint32(len(proposals.BatchOrders(proposal))) // #nosec G115 -- The count is bounded by a single committed protobuf entry.
	entry.Ledgers = extractLedgers(orders)
	entry.HashVersion = uint32(fsm.State.HashGenerator.Algorithm()) // #nosec G115 -- HashAlgorithm uses nonnegative enum values.
	entry.CallerSnapshot = proposal.GetCallerSnapshot()
	// Batch identity, bound into the hash chain. For a keyed batch a fresh
	// Idempotency carries the client key plus the server-derived expires_at
	// (the outcome's retention window), so restore and the checker read the
	// expiry back from the chain without a node-local TTL. Signature stays
	// shared (ResetVT only nils it).
	if idem := proposal.GetIdempotency(); idem.GetKey() != "" {
		entry.Idempotency = &commonpb.Idempotency{Key: idem.GetKey(), ExpiresAt: idempotencyExpiresAt}
	}
	entry.Signature = proposal.GetSignature()
	entry.RequiredCapabilities = slices.Clone(proposal.GetRequiredCapabilities())

	items := buildAuditItems(serializedOrders, logs)

	// Hash pre-image: [header_payload || per_item_0 || ... ||
	// per_item_N-1] hashed alongside lastAuditHash. The verifier
	// rebuilds the same slices from the stored AuditEntry +
	// AuditItem fields via the same builders — never marshalling
	// anything, and never relying on a separately-persisted blob
	// (so a tampered typed field is structurally detectable).
	headerPayload, headerErr := BuildHashedHeaderPayload(entry)
	if headerErr != nil {
		return fmt.Errorf("building hashed header for %s: %w", label, headerErr)
	}

	hashSlices := make([][]byte, 0, 1+len(items))
	hashSlices = append(hashSlices, headerPayload)

	for _, item := range items {
		hashSlices = append(hashSlices, BuildPerItemPayload(item))
	}

	var auditHash []byte
	fsm.auditHashBuf, auditHash = fsm.State.HashGenerator.Compute(fsm.auditHashBuf, fsm.State.LastAuditHash, hashSlices)
	entry.Hash = auditHash

	// AppendAuditEntry validates that the peeked sequence matches
	// the actual next one (no concurrent mutation) and advances
	// LastAuditHash for the next entry.
	committedSeq, exhausted := fsm.State.AppendAuditEntry(auditHash)
	if exhausted != nil {
		return exhausted
	}

	if committedSeq != entry.GetSequence() {
		return fmt.Errorf("audit sequence race for %s: peeked %d, got %d", label, entry.GetSequence(), committedSeq)
	}

	// Items live under their own Pebble keys (SubHistoryAuditItem). The
	// AuditEntry value must never carry an embedded items list: the
	// chain does not hash entry.Items (each item is hashed via its
	// per-item payload from the separate keys), so a non-empty
	// embedded list would be a smuggling vector for content
	// returned through ListAuditEntries / GetAuditEntry without
	// being bound by the chain. Force it nil before persistence;
	// the checker also flags any non-empty value on read as a
	// defence-in-depth backstop.
	entry.Items = nil

	if appendErr := appendAuditEntries(batch, entry); appendErr != nil {
		return fmt.Errorf("appending audit entry for %s: %w", label, appendErr)
	}

	if appendErr := appendAuditItems(batch, entry.GetSequence(), items...); appendErr != nil {
		return fmt.Errorf("appending audit items for %s: %w", label, appendErr)
	}

	return nil
}

// recordIdempotencyFailure freezes a definitive business rejection against the
// proposal's idempotency key, so a duplicate (e.g. a retry across a leadership
// change) replays the same error instead of re-executing in a changed context.
// Written directly to the idempotency store + batch because the proposal's
// WriteSet is rolled back on failure; the batch is still committed (it carries
// the audit-failure entry). expiresAt feeds the eviction time index so frozen
// failures expire like successes; createdAt is the outcome's write time.
// proposalHash is the batch dedup hash, so a replay matches.
//
// No-op when there is no key, for non-business / retryable failures, for an
// already-replayed failure (re-recording would reset its expiry), and over a
// live (non-expired) prior outcome.
func (fsm *Machine) recordIdempotencyFailure(batch *dal.WriteSession, key string, proposalHash []byte, bizErr error, createdAt, expiresAt uint64) error {
	if key == "" {
		return nil
	}

	if _, ok := errors.AsType[*domain.ReplayedFailure](bizErr); ok {
		return nil
	}

	var d domain.SerializableError
	if !errors.As(bizErr, &d) || !domain.IsFreezableFailure(d.Kind()) {
		return nil
	}

	// Skip only when a live (non-expired) outcome already exists — never
	// overwrite a real result (a conflict holds the real outcome). An expired
	// entry not yet reclaimed by eviction counts as absent here, matching the
	// dedup gate, so a post-expiration failure still freezes.
	if existing, exists := fsm.Registry.Idempotency.Get(key); exists &&
		!fsm.Registry.Idempotency.IsExpired(existing, createdAt) {
		return nil
	}

	details := domain.TypedFailureOf(d)

	value := &commonpb.IdempotencyKeyValue{
		Hash:      proposalHash,
		CreatedAt: createdAt,
		ExpiresAt: expiresAt,
		Failure: &commonpb.IdempotencyFailure{
			Details: details,
		},
	}

	if err := SaveIdempotencyKey(batch, key, value); err != nil {
		return err
	}

	fsm.Registry.Idempotency.Put(key, value)

	return nil
}

// Close stops background work owned by the Machine (e.g. bloom populate).
func (fsm *Machine) Close() {
	fsm.cacheSnapshotter.Stop()
}

// StopBackgroundTasks interrupts background tasks (bloom restore) that may hold
// Pebble iterators. Must be called during shutdown, after the Raft node tasks
// are stopped and before the Pebble store is closed.
func (fsm *Machine) StopBackgroundTasks() {
	fsm.cacheSnapshotter.Stop()
}

// PauseBackgroundTasks quiesces restartable background tasks while a
// checkpoint replaces Pebble, without closing the Machine's ownership.
func (fsm *Machine) PauseBackgroundTasks() {
	fsm.cacheSnapshotter.Pause()
}

// DrainBackgroundChannels empties every background-request channel without
// blocking. Called by Synchronizer.SynchronizeWithLeader before the leader's
// checkpoint is installed: messages enqueued by the FSM hot path pre-sync
// reference sequence ranges and checkpoint paths that may no longer line up
// with the post-sync FSMState. Fresh requests are re-pushed by the
// per-worker reconciliation tickers once the sync is over.
func (fsm *Machine) DrainBackgroundChannels() {
	drainSignalChan(fsm.bloomRebuildCh)
}

// drainSignalChan drains a plain signal channel without blocking.
func drainSignalChan[T any](ch chan T) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// BloomRebuildCh returns the channel signalled when a bloom rebuild is
// required (e.g. cluster config change). The consumer (Recovery) owns the
// Pebble reader and invokes StartAsyncBloomPopulate; the Machine itself
// holds no reader and cannot trigger the rebuild directly.
func (fsm *Machine) BloomRebuildCh() <-chan string {
	return fsm.bloomRebuildCh
}

// QueryCheckpointSchedule returns the current query checkpoint schedule cron expression.
// Empty string means the schedule is disabled.
func (fsm *Machine) QueryCheckpointSchedule() string {
	fsm.mu.Lock()
	defer fsm.mu.Unlock()

	return fsm.State.QueryCheckpointSchedule
}

// SetQueryCheckpointSchedule updates the query checkpoint schedule and fires the changed signal.
// Must not be called from within ApplyEntries (use setQueryCheckpointSchedule instead).
func (fsm *Machine) SetQueryCheckpointSchedule(s string) {
	fsm.mu.Lock()
	defer fsm.mu.Unlock()

	fsm.setQueryCheckpointSchedule(s)
}

// setQueryCheckpointSchedule is the lock-free version for use within ApplyEntries
// where fsm.mu is already held.
func (fsm *Machine) setQueryCheckpointSchedule(s string) {
	fsm.State.QueryCheckpointSchedule = s
	fsm.queryCheckpointScheduleChanged.Notify()
}

// QueryCheckpointScheduleChanged returns the Signal that fires when the query checkpoint schedule changes.
func (fsm *Machine) QueryCheckpointScheduleChanged() signal.Signal {
	return fsm.queryCheckpointScheduleChanged
}

// PreparedBatch holds an uncommitted Pebble batch and all data needed for
// the post-commit phase. Created by PrepareEntries, consumed by CommitPreparedBatch.
// This separation enables pipelining: the applier can process batch N+1 while
// batch N's commit is in-flight.
type PreparedBatch struct {
	batch *dal.WriteSession
	// Result holds the per-entry apply results. Exported for the applier to read.
	Result *ApplyEntriesResult

	// State captured during prepare for post-commit use.
	lastAppliedIndex      uint64
	lastSequenceID        uint64
	sinkConfigChanged     bool
	mirrorConfigChanged   bool
	bloomReplacement      bool
	bloomReplacementEpoch uint64
	checkpointDeletes     []uint64

	// Sentinel data (captured during prepare, validated after commit).
	sentinelMode               bool
	sentinelUpdates            []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	sentinelLedgerNames        []string
	sentinelDeletedLedgerNames map[string]struct{}
	sentinelTracer             *SentinelTracer
	capabilityPolicy           *commonpb.ClusterPolicy

	entryCount int
}

// Close cancels the uncommitted batch. Must be called if CommitPreparedBatch
// will not be called (e.g. on error in the caller).
func (pb *PreparedBatch) Close() {
	if pb.batch != nil {
		_ = pb.batch.Cancel()
		pb.batch = nil
	}
}

type ApplyResult struct {
	// Replayed is set only by the idempotency gate for a recorded outcome.
	Replayed     bool
	ProposalID   uint64
	AppliedIndex uint64 // Raft index at which this entry was applied
	Logs         []*raftcmdpb.CreatedLogOrReference
	Error        error

	// AuditEntryWritten is true when an audit entry was appended for this
	// proposal — a success or a committed business-rule failure. It is false
	// for idempotency replays, stale proposals, and pre-commit rejections,
	// which write no entry.
	AuditEntryWritten   bool
	SinkConfigChanged   bool // True when events sink configuration changed
	MirrorConfigChanged bool // True when mirror ledger configuration changed

	// QueryCheckpointCreated holds the checkpoint ID when a CreateQueryCheckpoint
	// order was processed. Signals ApplyEntries to split the batch and create
	// physical Pebble checkpoints before continuing with remaining entries.
	QueryCheckpointCreated uint64

	// QueryCheckpointDeleted holds the checkpoint ID when a DeleteQueryCheckpoint
	// order was processed. Signals ApplyEntries to clean up physical files after commit.
	QueryCheckpointDeleted uint64

	// volumeUpdates and createdLogs are captured for post-commit verification.
	// Not exported because they are only used internally by ApplyEntries.
	volumeUpdates      []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	purgedVolumeKeys   []domain.VolumeKey // keys removed by ephemeral purge
	deletedLedgerNames []string           // ledgers removed by successful deletion cascades
	createdLogs        []*commonpb.Log
	ledgerNames        []string // ledger names touched by this proposal (for post-commit balance check)

	// Bounded outcome facts captured before the reusable WriteSet is reset.
	// These are observational only; they never enter the replicated contract.
	createdTransactions int
	revertedTransaction bool
}

type ApplyEntriesResult struct {
	// Results contains one ApplyResult per processed entry that carried a proposal.
	Results []ApplyResult

	// CheckpointRequired is true when the caller must create a Pebble checkpoint
	// before resuming entry processing (after a CreateQueryCheckpoint). The
	// triggering entry is always the last in the slice that produced this
	// result — callers must pre-split to maintain that invariant (see
	// state.ClassifyCheckpointOrderPosition).
	CheckpointRequired bool

	// QueryCheckpointID is set when the checkpoint was triggered by a
	// CreateQueryCheckpointOrder. The Applier uses this to create the main
	// store checkpoint. The read index checkpoint is created separately by
	// the index builder when it processes the log.
	QueryCheckpointID uint64
}
