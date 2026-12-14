package node

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"github.com/google/uuid"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

const (
	statusNormal             = iota
	statusGated              // maintenance task in progress, entries are spooled
	statusOutOfSync          // node needs leader sync
	statusInstallingSnapshot // processReadies is installing a snapshot, Run must not touch FSM
)

// gatingReason constants — stored in an atomic.Int32 for race-free observability.
const (
	gatingReasonNone            int32 = iota
	gatingReasonSyncing               // leader sync in progress
	gatingReasonSnapshotting          // checkpoint creation in progress
	gatingReasonQueryCheckpoint       // query-checkpoint in progress
)

var (
	// ErrNotLeader is returned when a leadership transfer is attempted on a non-leader node.
	ErrNotLeader = errors.New("this node is not the leader")

	// ErrLeadershipLost is returned to pending FSM futures whose proposals were
	// truncated by a later Raft term (issue #172). Distinct from ErrNotLeader
	// (returned synchronously when admission refuses a proposal on a
	// non-leader) and from raft.ErrProposalDropped (the proposal never reached
	// rawNode's log).
	ErrLeadershipLost = errors.New("leadership lost: proposal was truncated by a later term")

	// ErrUnknownTransferee is returned when the transferee is not a known cluster member.
	ErrUnknownTransferee = errors.New("transferee is not a known cluster member")

	// ErrTransferLeaderTimeout is returned when leadership transfer does not complete in time.
	ErrTransferLeaderTimeout = errors.New("leadership transfer timed out")

	// ErrNodeAlreadyInCluster is returned when trying to add a node that already exists.
	ErrNodeAlreadyInCluster = errors.New("node already in cluster")

	// ErrNodeStaleProgress (EN-1436) means the leader already replicated to
	// the node (Match > 0), but the caller cannot own that progress. A fresh-WAL
	// JoinAsLearner always rejects in this state, regardless of identity, to
	// prevent etcd-raft's "tocommit out of range" panic. Administrative
	// AddLearner rejects only a different identity; retrying the same active
	// identity remains idempotent with ErrNodeAlreadyInCluster. With Match == 0,
	// a different identity can instead refresh the row via ConfChangeUpdateNode.
	ErrNodeStaleProgress = errors.New("node already has stale raft progress on the leader")

	// ErrLearnerNotEligible is returned when trying to transfer leadership to a learner.
	ErrLearnerNotEligible = errors.New("learner nodes are not eligible for leadership")

	// ErrCannotRemoveSelf is returned when trying to remove the leader node itself.
	ErrCannotRemoveSelf = errors.New("cannot remove the leader node; transfer leadership first")

	// ErrNodeNotInCluster is returned when an operation targets a node that is
	// not a cluster member. RemoveNode and ForceRemoveNode do not return it:
	// they verify the absence and succeed.
	ErrNodeNotInCluster = errors.New("node is not a member of the cluster")

	// ErrForceRemovePendingConfChange is returned by RemoveNode and
	// ForceRemoveNode when the leader's log holds an unapplied ConfChange that
	// adds or promotes the target. Force removal bypasses the log, so that entry
	// could commit afterwards and re-add the node it just removed; for an absent
	// target, reporting it removed would let the caller delete a node that is
	// about to join.
	ErrForceRemovePendingConfChange = errors.New("an unapplied configuration change targets this node")

	// ErrNodeRemoved is returned by AddLearner / JoinAsLearner when the
	// (nodeID, instance_id) tuple is present in the removed-member
	// registry (EN-1045).
	ErrNodeRemoved = errors.New("node was previously removed from this cluster")

	// ErrNodeSyncing is returned by ReadIndexAndWait when the node is still catching up
	// (restoring a snapshot or replaying spool). Callers should forward the read to the leader.
	ErrNodeSyncing = errors.New("node is syncing")
)

// StaleRaftProgressReason is the machine-readable ErrorInfo reason attached to
// the FailedPrecondition status a leader returns when a JoinAsLearner call hits
// ErrNodeStaleProgress (EN-1436). The joining node matches on it to tell the
// stale-progress rejection apart from the removed-member blacklist rejection,
// which is also FailedPrecondition but calls for a different remediation.
const StaleRaftProgressReason = "STALE_RAFT_PROGRESS"

// clusterCommand represents an operation that must execute in the orchestrate loop
// because rawNode is not thread-safe. Implementations return an error via errCh.
type clusterCommand struct {
	fn    func() error
	errCh chan error
}

// terminalNodeError marks a command failure that leaves rawNode unsafe to use.
// The command's caller still receives the underlying error, while orchestrate
// treats the marker as a task failure and stops the node instead of accepting
// more work against state that cannot be recovered in place.
type terminalNodeError struct {
	cause error
}

func (e *terminalNodeError) Error() string {
	return e.cause.Error()
}

func (e *terminalNodeError) Unwrap() error {
	return e.cause
}

// execClusterCommand dispatches a function to the orchestrate loop and waits for
// its result. With waitForCompletion, cancellation is honored only until admission.
// ForceRemoveNode needs the definitive result after its irreversible live mutation
// so cancellation cannot release its caller before a terminal outcome is published.
// Run termination also releases waiters: its tasks have stopped, so a command
// that has no result can no longer execute its mutation.
func (node *Node) execClusterCommand(
	ctx context.Context,
	waitForCompletion bool,
	fn func() error,
) error {
	if err := node.terminalError(); err != nil {
		return err
	}

	cmd := &clusterCommand{
		fn:    fn,
		errCh: make(chan error, 1),
	}

	select {
	case <-node.runDone:
		return node.clusterCommandResultAfterStop(cmd)
	default:
	}

	select {
	case node.clusterCommandCh <- cmd:
	case <-node.terminalCh:
		return node.terminalErrorFromSignal()
	case <-node.runDone:
		return node.clusterCommandResultAfterStop(cmd)
	case <-ctx.Done():
		if err := node.terminalError(); err != nil {
			return err
		}

		return ctx.Err()
	}

	if waitForCompletion {
		select {
		case err := <-cmd.errCh:
			return err
		case <-node.terminalCh:
			return node.terminalErrorFromSignal()
		case <-node.runDone:
			return node.clusterCommandResultAfterStop(cmd)
		}
	}

	select {
	case err := <-cmd.errCh:
		return err
	case <-node.terminalCh:
		return node.terminalErrorFromSignal()
	case <-node.runDone:
		return node.clusterCommandResultAfterStop(cmd)
	case <-ctx.Done():
		if err := node.terminalError(); err != nil {
			return err
		}

		return ctx.Err()
	}
}

// clusterCommandResultAfterStop preserves a definitive result when Run exits
// before the waiter consumes it. Only a command without a result is stopped;
// an irreversible persistence failure always takes precedence.
func (node *Node) clusterCommandResultAfterStop(cmd *clusterCommand) error {
	if err := node.terminalError(); err != nil {
		return err
	}

	select {
	case err := <-cmd.errCh:
		return err
	default:
		return raft.ErrStopped
	}
}

func (node *Node) terminalError() error {
	if failure := node.terminalFailure.Load(); failure != nil {
		return failure
	}

	return nil
}

func (node *Node) terminalErrorFromSignal() error {
	err := node.terminalError()
	if err == nil {
		return errors.New("invariant: terminal signal closed without a node failure")
	}

	return err
}

// executeClusterCommand runs on the orchestrate goroutine. A terminal marker
// is published before the caller is released so no later command or proposal
// can be admitted in the interval before Run observes the task failure.
func (node *Node) executeClusterCommand(cmd *clusterCommand) error {
	err := cmd.fn()

	var terminalErr *terminalNodeError
	if errors.As(err, &terminalErr) {
		var rejected []*Proposal
		node.terminalOnce.Do(func() {
			node.terminalFailure.Store(terminalErr)

			// No proposal may race the terminal close and escape the drain.
			// Propose holds proposalAdmissionMu from its terminal check through
			// enqueue; after terminalFailure is stored, later admissions reject.
			node.proposalAdmissionMu.Lock()
			close(node.terminalCh)
			for {
				select {
				case proposal := <-node.proposeCh:
					rejected = append(rejected, proposal)
				default:
					node.proposalAdmissionMu.Unlock()

					return
				}
			}
		})

		for _, proposal := range rejected {
			node.rejectQueuedProposal(proposal, terminalErr)
		}

		node.logger.WithFields(map[string]any{
			"error":             terminalErr,
			"rejectedProposals": len(rejected),
		}).Errorf("Terminal Raft command failure; stopping node")
	}

	cmd.errCh <- err

	if terminalErr != nil {
		return terminalErr
	}

	return nil
}

// LocalResponses is the channel through which the Applier signals to the
// orchestrate goroutine that a batch of MsgStorageAppendResp /
// MsgStorageApplyResp messages should be Step()-ed back into rawNode
// (closing the loop on async-storage writes). Owned by an fx provider so
// both NewApplier (writer) and NewNode (reader) receive the same instance
// via constructor injection — no setters.
type LocalResponses chan []*raftpb.Message

// NewLocalResponses constructs the LocalResponses channel. Buffered at 64 to
// absorb a few Ready cycles' worth of responses without blocking processReady.
func NewLocalResponses() LocalResponses {
	return make(LocalResponses, 64)
}

// readyResult is sent from processReadies to orchestrate after a Ready has been
// persisted. It carries deferred rawNode operations that must execute in the
// orchestrate goroutine (rawNode is not thread-safe).
type readyResult struct {
	rd raft.Ready
	// snapshotApplied is true when a leader snapshot was installed; orchestrate
	// must refresh the ConfState shadow from it.
	snapshotApplied bool
	// snapshotRecipients are the peers this node (as leader) handed a MsgSnap
	// to the transport for; orchestrate must call rawNode.ReportSnapshot for
	// each of them. See finishReady.
	snapshotRecipients []uint64
	// confChanges are committed ConfChangeV2 entries extracted from rd.CommittedEntries;
	// orchestrate must call rawNode.ApplyConfChange for each. The entry index is
	// retained so callers can wait for the matching FSM batch to become durable.
	confChanges []committedConfChange
	// applyResponses are MsgStorageApplyResp messages collected from
	// LocalApplyThread messages in rd.Messages. They are handed to
	// applier.Submit in finishReady and Step()-ed back into rawNode by the
	// applier AFTER applyDecodedEntriesToFSM (or spool append) completes — bumping
	// raft.Applied in lockstep with FSM-applied. Used only when
	// AsyncStorageWrites is enabled.
	applyResponses []*raftpb.Message
}

type committedConfChange struct {
	index  uint64
	change *raftpb.ConfChangeV2
}

type pendingRemoval struct {
	instanceID     []byte
	committedIndex uint64
}

type pendingConfChange struct {
	nodeID        uint64
	expectedTypes []raftpb.ConfChangeType
	future        *futures.Future[uint64]
}

func (p *pendingConfChange) accepts(change *raftpb.ConfChangeSingle) bool {
	if change.GetNodeId() != p.nodeID {
		return false
	}

	return slices.Contains(p.expectedTypes, change.GetType())
}

type committedConfChangeFuture struct {
	future *futures.Future[uint64]
	index  uint64
}

// Node wraps raft.RawNode to provide an Apply() method similar to hashicorp/raft.
type Node struct {
	rawNode          *raft.RawNode
	logger           logging.Logger
	fsm              *state.Machine
	recovery         *state.Recovery
	synchronizer     *state.Synchronizer
	wal              wal.WAL
	transport        Transport
	config           NodeConfig
	proposeCh        chan *Proposal
	clusterCommandCh chan *clusterCommand
	confState        atomic.Pointer[raftpb.ConfState]
	lastSoftState    atomic.Pointer[raft.SoftState]
	// lastObservedTerm holds the highest Raft term this node has seen via
	// Ready (sourced from rd.HardState.Term, not rd.SoftState — SoftState has
	// no Term field). It is initialized from wal.InitialState() and updated
	// monotonically in processReady. Propose reads it atomically to tag each
	// pending FSM future, so a later term advance can fail futures whose
	// entries were truncated by the new leader (issue #172).
	lastObservedTerm atomic.Uint64
	// lastRaftApplied is advanced only after the orchestrate goroutine steps
	// MsgStorageApplyResp into RawNode. Maintenance must not compact entries
	// that RawNode can still scan while this cursor lags the FSM.
	lastRaftApplied atomic.Uint64
	observer        *Observer
	applier         *Applier

	readies         chan raft.Ready
	readyTerminated chan readyResult
	// readyEntriesInFlight holds the entries of the Ready handed to
	// processReadies until finishReady runs, which is after processReady has
	// appended them to the WAL. confChangeAwaitingReady records that RawNode
	// may hold a ConfChange entry that no Ready has carried yet. Together with
	// the WAL they let ForceRemoveNode see the leader's whole log tail; see
	// forceRemoveConflict. Only the orchestrate goroutine touches either.
	readyEntriesInFlight    []*raftpb.Entry
	confChangeAwaitingReady bool
	// Only the orchestrator reads these. A commit-advancing Ready can save a
	// new voter set before finishReady applies it to the live tracker.
	readyPersistsCommit bool
	lastReadyCommit     uint64
	// localResponseCh receives MsgStorageAppendResp / MsgStorageApplyResp
	// messages (and any msgsAfterAppend responses they carry) produced by the
	// async-storage path. The orchestrate goroutine drains it and Step()s each
	// message into rawNode (rawNode is not thread-safe; only orchestrate may
	// touch it). Used only when raft.Config.AsyncStorageWrites is true.
	localResponseCh LocalResponses
	tasks           *taskSet
	stopChannel     chan struct{}
	stopOnce        sync.Once
	runDone         chan struct{} // closed when Run() exits
	// terminalCh closes when an irreversible live Raft mutation could not be
	// durably established. New work is rejected immediately while the task
	// failure propagates through Run and terminates the process.
	terminalCh      chan struct{}
	terminalOnce    sync.Once
	terminalFailure atomic.Pointer[terminalNodeError]
	// proposalAdmissionMu makes the terminal check plus proposeCh enqueue
	// atomic with terminal publication and its queued-proposal drain.
	proposalAdmissionMu sync.Mutex
	// Every queued marker closes admission. A marker that Raft definitively
	// rejects releases its slot; an accepted marker keeps the gate closed while
	// consensus and FSM application are still pending.
	drainOutstanding uint64 // guarded by proposalAdmissionMu
	drainReleaseSeen uint64 // guarded by proposalAdmissionMu
	drainGeneration  uint64 // guarded by proposalAdmissionMu
	// proposalAdmission is the authoritative policy gate immediately before a
	// proposal enters the Raft queue. It is injected at construction so every
	// proposal producer shares the same serialized-boundary check.
	proposalAdmission ProposalAdmission
	// membership owns the Raft peer-address state (Pebble + in-memory
	// cache) and the OnSnapshotInstalled / WriteConfChange callbacks
	// wired into Applier and Machine. EN-1413.
	membership *membership.Membership
	// pendingConfChanges is keyed by the proposal-specific ID committed in
	// ConfChangeContext, never by node ID. A canceled proposal may commit late;
	// its entry must not resolve a newer, different operation for the same node.
	pendingConfChanges SyncMap[string, *pendingConfChange]

	// pendingRemovals closes the post-commit/pre-apply admission window. Once
	// Raft has removed a member, the same (nodeID, instanceID) must not be
	// re-admitted while its durable tombstone is still queued in the async FSM
	// applier. Entries are admission-only node-local guards; committed apply is
	// still deterministic and the replicated tombstone remains authoritative.
	// Distinct committed indexes for one ordinal coexist during follower replay.
	pendingRemovals pendingRemovalSet

	// confChangeMu serializes external ConfChange operations (AddLearner,
	// RemoveNode, PromoteLearner) so that only one proposal is in-flight at a
	// time. This avoids unnecessary retries caused by etcd/raft silently
	// dropping concurrent ConfChange proposals.
	confChangeMu membership.Coordinator

	// lastAutoPromote tracks the last time an auto-promotion was proposed for
	// each learner node. Used to rate-limit proposals and avoid spamming raft
	// when another ConfChange is pending. Accessed only from the orchestrate loop.
	lastAutoPromote map[uint64]time.Time

	// pendingReads tracks in-flight ReadIndex requests, keyed by the full opaque context.
	pendingReads *SyncMap[string, *readIndexRequest]

	// indexTracker provides an accurate prediction of the next Raft index.
	// Incremented by Propose() (all proposals) and processReady() (non-proposal
	// committed entries like no-ops and config changes).
	indexTracker *IndexTracker

	// leaderReady is ready when the new leader's FSM has caught up
	// with all committed entries from the previous term. Admission blocks
	// on its channel before pre-reads. On leadership gain it is replaced
	// with a fresh generation; a background goroutine marks it ready after
	// WaitForApplied reaches the index of the leader's no-op blank entry —
	// once that is applied, every preceding log entry is committed and
	// applied too, including anything the prior leader had applied.
	// Leadership loss cancels and joins the generation before publishing
	// the loss event, so an old generation cannot emit readiness afterward.
	leaderReady atomic.Pointer[leaderReadyGeneration]

	// lastCheckpointPersistedIndex tracks the persisted index at the time of the
	// last background Pebble checkpoint. doMaintenance skips checkpoint creation
	// when no new entries have been persisted since the previous checkpoint,
	// avoiding unnecessary I/O on the data volume.
	lastCheckpointPersistedIndex uint64

	// syncDonorAttempts counts the checkpoint-sync attempts of the current
	// out-of-sync episode and selects the donor of the next one (see
	// syncDonor). lastSyncAttempt spaces the attempts out. Both are touched
	// only by the processReadies goroutine.
	syncDonorAttempts uint64
	lastSyncAttempt   time.Time

	// Metrics (kept on Node: WAL/transport/orchestrate-related)
	processEntryHistogram             metric.Float64Histogram
	appendEntriesHistogram            metric.Float64Histogram
	leaderRegistration                metric.Registration
	committedEntriesPerReadyHistogram metric.Int64Histogram
	readyWaitDurationHistogram        metric.Float64Histogram
	readyTerminatedWaitHistogram      metric.Float64Histogram
	readIndexDurationHistogram        metric.Float64Histogram
	forceRemoveScanDurationHistogram  metric.Float64Histogram
}

// ProposalAdmission is the authoritative admission check applied immediately
// before a proposal is queued for Raft.
type ProposalAdmission func(context.Context, *Proposal) error

// NodeOption configures a Node dependency at construction time.
type NodeOption func(*Node)

// WithProposalAdmission installs the serialized-boundary proposal gate.
func WithProposalAdmission(admission ProposalAdmission) NodeOption {
	return func(node *Node) { node.proposalAdmission = admission }
}

// NewNode creates a new wrapper around a RawNode.
func NewNode(
	cfg NodeConfig,
	transport Transport,
	applier *Applier,
	logger logging.Logger,
	meter metric.Meter,
	wal wal.WAL,
	fsm *state.Machine,
	recovery *state.Recovery,
	synchronizer *state.Synchronizer,
	membership *membership.Membership,
	localResponses LocalResponses,
	opts ...NodeOption,
) (*Node, error) {
	if err := cfg.validateTickIntervals(); err != nil {
		return nil, err
	}

	cfg.SetDefaults()

	snapshot, err := wal.Snapshot()
	if err != nil {
		return nil, fmt.Errorf("reading snapshot: %w", err)
	}

	var initialConfState *raftpb.ConfState

	if len(snapshot.GetMetadata().GetConfState().GetVoters()) == 0 {
		logger.Infof("Fresh start: WAL has no ConfState voters, creating initial snapshot")

		// Check for RESTORED marker from a completed backup restore
		marker, err := ReadRestoredMarker(cfg.DataDir)
		if err != nil {
			return nil, fmt.Errorf("reading restored marker: %w", err)
		}

		if marker != nil {
			// Restore mode: bootstrap from restored data. The restored store
			// carries the genesis boundary PrepareForBackup established (the
			// checkpoint's applied index, >= 1), so the WAL snapshot below
			// lands there and the new log starts just above it: raft then has
			// to route any fresh peer through the snapshot → checkpoint-sync
			// path instead of "catching it up" by replaying the log onto an
			// empty store, which would miss the entire restored FSM genesis.
			// FSM counters (nextLedgerID, nextSequenceID, etc.) are recovered
			// from Pebble before creating the WAL snapshot.
			logger.WithFields(map[string]any{
				"lastAppliedIndex":     marker.LastAppliedIndex,
				"lastAppliedTimestamp": marker.LastAppliedTimestamp,
			}).Infof("Detected RESTORED marker, bootstrapping from restored data")

			if err := recovery.RecoverState(); err != nil {
				return nil, fmt.Errorf("recovering FSM state from store: %w", err)
			}

			// A snapshot at 0 is no snapshot: the new log would claim
			// completeness from index 1 and a fresh learner could be caught
			// up by plain log replay onto an empty store, missing the whole
			// restored genesis. PrepareForBackup guarantees a boundary >= 1;
			// a 0 here means a marker written by another tool or by hand.
			if marker.LastAppliedIndex == 0 {
				return nil, errors.New("invariant: RESTORED marker carries lastAppliedIndex 0; the restored genesis must occupy index >= 1 so joiners are forced through checkpoint sync — re-run restore finalize / store bootstrap to regenerate the marker")
			}

			// Raft paths compute boundary+1 (WAL FirstIndex, FSM gap check),
			// which would wrap. PrepareForBackup refuses this at finalize;
			// here it means a hand-written or corrupt marker.
			if marker.LastAppliedIndex == math.MaxUint64 {
				return nil, errors.New("invariant: RESTORED marker carries lastAppliedIndex MaxUint64 — corrupt marker; re-run restore finalize / store bootstrap to regenerate it")
			}

			initialConfState = &raftpb.ConfState{
				Voters: []uint64{cfg.NodeID},
			}

			if err := registerInitialPeers(membership, cfg, true); err != nil {
				return nil, err
			}

			if err := wal.CreateSnapshot(marker.LastAppliedIndex, initialConfState, nil); err != nil {
				return nil, fmt.Errorf("creating restore snapshot: %w", err)
			}

			if err := RemoveRestoredMarker(cfg.DataDir); err != nil {
				return nil, fmt.Errorf("removing restored marker: %w", err)
			}

			logger.Infof("Restored bootstrap complete, marker removed")
		} else {
			var (
				voters   []uint64
				learners []uint64
			)

			switch {
			case cfg.Bootstrap:
				// Bootstrap mode: this node + any known peers start as voters.
				voters = make([]uint64, 0, len(cfg.Peers)+1)

				voters = append(voters, cfg.NodeID)
				for _, peerEntry := range cfg.Peers {
					voters = append(voters, peerEntry.ID)
				}

				logger.WithFields(map[string]any{
					"voters": voters,
				}).Infof("Bootstrap mode: initializing as voter cluster")
			case len(cfg.Peers) > 0:
				// Join mode: existing peers are voters, self joins as learner.
				// The leader will add us via ConfChange after we start.
				voters = initialJoinVoters(cfg.Peers, cfg.NodeID)
				learners = []uint64{cfg.NodeID}
				logger.WithFields(map[string]any{
					"voters":   voters,
					"learners": learners,
				}).Infof("Join mode: initializing as learner, peers are voters")
			default:
				return nil, errors.New("first start requires --bootstrap or --join")
			}

			initialConfState = &raftpb.ConfState{
				Voters:   voters,
				Learners: learners,
			}
			if err := membership.MarkNativeFormat(); err != nil {
				return nil, fmt.Errorf("initializing membership format: %w", err)
			}

			// EN-1413: persist self (Bootstrap only — Join's self lands
			// later via the AddLearner ConfChange) + every cfg.Peers
			// entry BEFORE marking the cluster joined. This closes the
			// crash window where a node would restart with voter IDs in
			// the WAL ConfState but no peer addresses in Pebble — the
			// EN-1404-class failure where the bootstrap voter has no
			// durable address.
			if err := registerInitialPeers(membership, cfg, cfg.Bootstrap); err != nil {
				return nil, err
			}

			if err := wal.CreateSnapshot(0, initialConfState, nil); err != nil {
				return nil, fmt.Errorf("creating initial snapshot: %w", err)
			}

			// On bootstrap the node is, by definition, accepted by the
			// (single-voter) cluster the moment its initial snapshot is
			// persisted. Drop the CLUSTER_JOINED marker so the operator's
			// StatefulSet entrypoint treats subsequent restarts as pure
			// restarts. Joining nodes (--join path) write the marker
			// later, after tryAddLearner succeeds — see
			// internal/bootstrap/module.go.
			if cfg.Bootstrap {
				if err := wal.MarkClusterJoined(); err != nil {
					return nil, fmt.Errorf("marking cluster joined after bootstrap: %w", err)
				}
			}
		}
	} else {
		logger.WithFields(map[string]any{
			"snapshotIndex": snapshot.GetMetadata().GetIndex(),
			"snapshotTerm":  snapshot.GetMetadata().GetTerm(),
			"voters":        snapshot.GetMetadata().GetConfState().GetVoters(),
			"learners":      snapshot.GetMetadata().GetConfState().GetLearners(),
			"nodeID":        cfg.NodeID,
			"bootstrap":     cfg.Bootstrap,
			"peerCount":     len(cfg.Peers),
		}).Infof("Restart detected: WAL already has ConfState (not a fresh start)")

		// Peer addresses come from Pebble (loaded below into recoveredPeers).
		// The WAL snapshot payload no longer carries them, and we no longer
		// scan WAL entries to overlay newer peers. The snapshot bookkeeping
		// (FSM cache reset, snapshotIndex update) is still required on the
		// install path; that lives in Synchronizer.
		switch {
		case snapshot.GetMetadata().GetIndex() > 0:
			logger.WithFields(map[string]any{
				"index":        snapshot.GetMetadata().GetIndex(),
				"snapshotSize": len(snapshot.GetData()),
			}).Infof("Restoring Machine from snapshot")

			if err := synchronizer.InstallSnapshot(context.Background(), snapshot); err != nil {
				panic(err)
			}

			logger.Infof("Installed FSM snapshot (snapshotIndex set, cache reset)")
		default:
			logger.Infof("Empty snapshot found, starting with empty Machine")
		}

		logger.Infof("Finished restoring Machine from storage")

		_, initialConfState, err = wal.InitialState()
		if err != nil {
			return nil, err
		}

		// Safety check: verify that cfg.NodeID is present in the ConfState.
		// If it's not, the node-id or wal-dir was likely changed between restarts,
		// which would make this node invisible to the cluster.
		if !confStateContainsNode(initialConfState, cfg.NodeID) {
			return nil, fmt.Errorf(
				"node-id %d not found in WAL ConfState (voters=%v, learners=%v); "+
					"this usually means --node-id or --wal-dir was changed between restarts",
				cfg.NodeID, initialConfState.GetVoters(), initialConfState.GetLearners(),
			)
		}
	}

	// Force removal bypasses the Raft log. Its Pebble intent names the identity to
	// repair if ConfState was persisted but the Pebble batch was not.
	if err := recoverForceRemoveIntent(initialConfState, membership); err != nil {
		return nil, err
	}

	// Repair the local intent against the saved configuration first. Then
	// replay committed membership before Pebble or Raft consumes ConfState.
	if err := wal.RecoverConfState(); err != nil {
		return nil, fmt.Errorf("recovering committed membership: %w", err)
	}
	_, recoveredConfState, err := wal.InitialState()
	if err != nil {
		return nil, fmt.Errorf("loading recovered membership: %w", err)
	}
	if confStateContainsNode(initialConfState, cfg.NodeID) && !confStateContainsNode(recoveredConfState, cfg.NodeID) {
		return nil, fmt.Errorf("node-id %d was removed by committed membership replay", cfg.NodeID)
	}
	initialConfState = recoveredConfState

	// EN-1413: drop any Pebble peer row whose NodeID is no longer in the
	// durable ConfState. Covers two crash windows: an interrupted
	// ForceRemoveNode (ConfState updated, Unregister not yet committed)
	// and a backup that carried source-cluster peers across restore
	// without the matching ConfState entries.
	if err := membership.ReconcileAgainstConfState(initialConfState); err != nil {
		return nil, fmt.Errorf("reconciling peers against ConfState: %w", err)
	}

	// EN-1413: upsert self unconditionally so a changed AdvertiseAddr /
	// ServiceAdvertiseAddr (e.g. a pod restart with a new advertised
	// endpoint) overwrites the stale Pebble row. Without this, the
	// node's checkpoint streaming would teach peers to dial the old
	// address. PersistInitialPeers on the fresh-start branches already
	// writes self for Bootstrap/Restore, but the restart branch never
	// did — that's the gap the previous bootstrap hook used to cover
	// before transport wiring moved into Membership.
	if err := membership.Register(cfg.NodeID, cfg.AdvertiseAddr, cfg.ServiceAdvertiseAddr, cfg.InstanceID, slices.Clone(cfg.AdvertisedCapabilities)); err != nil {
		return nil, fmt.Errorf("refreshing self in peer store: %w", err)
	}

	node := &Node{
		logger:           logger,
		wal:              wal,
		transport:        transport,
		config:           cfg,
		proposeCh:        make(chan *Proposal, cfg.ProposeQueueCapacity),
		clusterCommandCh: make(chan *clusterCommand, 1),
		fsm:              fsm,
		recovery:         recovery,
		synchronizer:     synchronizer,
		applier:          applier,
		readies:          make(chan raft.Ready, 1),
		readyTerminated:  make(chan readyResult, 1),
		localResponseCh:  localResponses,
		tasks:            newTaskSet(),
		stopChannel:      make(chan struct{}),
		terminalCh:       make(chan struct{}),
		pendingReads:     &SyncMap[string, *readIndexRequest]{},
		membership:       membership,
		lastAutoPromote:  make(map[uint64]time.Time),
		indexTracker:     NewIndexTracker(initialIndex(wal)),
		observer:         NewNoOpObserver(),
	}
	for _, opt := range opts {
		opt(node)
	}
	node.confChangeMu.Configure(node.waitForPriorMembership, node.stopChannel, node.terminalCh)

	// Start ready: no leadership transition is in progress yet.
	node.leaderReady.Store(newCompletedLeaderReadyGeneration())

	logger.WithFields(map[string]any{
		"initialIndex": initialIndex(wal),
	}).Infof("IndexTracker initialized")

	// Seed lastObservedTerm from the persisted HardState so that any Propose
	// that lands before the first Ready already tags futures with the correct
	// term. This closes the term=0 startup window referenced by issue #172.
	if hs, _, hsErr := wal.InitialState(); hsErr == nil {
		node.lastObservedTerm.Store(hs.GetTerm())
	}

	node.confState.Store(initialConfState)

	// Initialize node metrics
	node.appendEntriesHistogram, err = meter.Float64Histogram("raft.append_entries.duration",
		metric.WithDescription("Time spending appending entries to wal"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0002, 0.0004, 0.0007, 0.001, 0.002, 0.003, 0.004, 0.005, 0.006, 0.007, 0.01, 0.05,
		),
	)
	if err != nil {
		panic(err)
	}

	node.processEntryHistogram, err = meter.Float64Histogram("raft.process_entry.duration",
		metric.WithDescription("Time spent processing ready from raft"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0002, 0.0004, 0.0007, 0.001, 0.002, 0.003, 0.004, 0.005, 0.006, 0.007, 0.01, 0.05,
		),
	)
	if err != nil {
		panic(err)
	}

	node.committedEntriesPerReadyHistogram, err = meter.Int64Histogram("raft.ready.committed_entries",
		metric.WithDescription("Number of committed entries per Ready"),
		metric.WithUnit("{entry}"),
		metric.WithExplicitBucketBoundaries(
			0, 1, 2, 3, 4, 5, 10, 20, 50, 100, 200, 500, 1000, 2000,
		),
	)
	if err != nil {
		panic(err)
	}

	// The leader is an attribute, not the gauge value: Raft node IDs span
	// uint64, which an int64 gauge cannot carry. Observing the current soft
	// state reports only the present leader, so a former leader's series
	// does not linger after an election.
	leaderGauge, err := meter.Int64ObservableGauge("raft.node.leader",
		metric.WithDescription("1 while this node recognises a Raft leader, identified by leader_id; 0 while none is known"),
	)
	if err != nil {
		panic(err)
	}
	node.leaderRegistration, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		ss := node.lastSoftState.Load()
		if ss == nil || ss.Lead == raft.None {
			o.ObserveInt64(leaderGauge, 0)

			return nil
		}
		o.ObserveInt64(leaderGauge, 1, metric.WithAttributes(attribute.String("leader_id", strconv.FormatUint(ss.Lead, 10))))

		return nil
	}, leaderGauge)
	if err != nil {
		panic(err)
	}

	node.readyWaitDurationHistogram, err = meter.Float64Histogram(
		"raft.node.ready.wait.duration",
		metric.WithDescription("Time spent waiting for a Ready from Raft"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1,
		),
	)
	if err != nil {
		panic(err)
	}

	node.readyTerminatedWaitHistogram, err = meter.Float64Histogram(
		"raft.node.ready_terminated.wait.duration",
		metric.WithDescription("Time spent waiting for orchestrate to consume readyTerminated"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1,
		),
	)
	if err != nil {
		panic(err)
	}

	node.readIndexDurationHistogram, err = meter.Float64Histogram(
		"raft.read_index.duration",
		metric.WithDescription("Time spent in ReadIndex+WaitForApplied for linearizable reads"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5,
		),
	)
	if err != nil {
		panic(err)
	}

	node.forceRemoveScanDurationHistogram, err = meter.Float64Histogram(
		"raft.force_remove.conflict_scan.duration",
		metric.WithDescription("Time a node removal spends checking the unapplied Raft log tail in one orchestrate pass"),
		metric.WithUnit("s"),
	)
	if err != nil {
		panic(err)
	}

	// The persisted cluster config (including its cache epoch), rather than
	// mutable learner/voter membership, proves that this member has a usable
	// join state. Raft may promote a learner before its first checkpoint sync;
	// conversely a synchronized member may still be a learner on restart.
	// A Raft snapshot may advance before the first checkpoint with a committed
	// cluster config is installed. Its index does not prove that replay can use
	// the donor's cache epoch. The sole bootstrap voter has no donor and
	// establishes the initial state itself.
	forceJoinCheckpoint := fsm.State.LastClusterConfig == nil &&
		(len(initialConfState.GetVoters()) > 1 || len(initialConfState.GetLearners()) > 0)
	storeUpToDate, err := applier.recoverAndReplay(context.Background(), forceJoinCheckpoint)
	if err != nil {
		return nil, err
	}

	if storeUpToDate {
		// EN-1413: WAL replay applied ConfChange entries directly to
		// Pebble via WriteConfChange (FSM hot path) but did NOT update
		// the in-memory Membership cache or transport — finishReady,
		// which owns those side effects on the normal Ready path, does
		// not run during replay. Without this catch-up the recovered
		// node would dial the pre-crash peer set (or miss a newly
		// added peer) until the next snapshot install or restart.
		// Skipped when the store is not up to date: SynchronizeWithLeader
		// will install a leader checkpoint and OnSnapshotInstalled will
		// rehydrate then.
		//
		// Replay can also rewrite the row of a node that ConfState no
		// longer contains: a refresh committed after ForceRemoveNode removed
		// its target, possibly with a new instance ID. Drop such rows of
		// removed nodes before Rehydrate loads Pebble into the cache and
		// transport.
		if err := membership.DropRemovedPeersAbsentFrom(initialConfState, applier.replayedAdditions); err != nil {
			return nil, fmt.Errorf("dropping replayed rows of removed peers: %w", err)
		}
		if err := membership.Rehydrate(); err != nil {
			return nil, fmt.Errorf("rehydrating membership after replay: %w", err)
		}

		// Early compaction: if the WAL has accumulated far more entries than the
		// compaction margin, create a snapshot and compact now to release memory
		// before the Raft node starts. Without this, the leader would try to
		// replicate tens of thousands of entries to lagging followers, causing OOM.
		compactStart := time.Now()

		if err := node.maybeCompactAtStartup(context.Background()); err != nil {
			return nil, fmt.Errorf("early compaction: %w", err)
		}

		if time.Since(compactStart) > 100*time.Millisecond {
			logger.WithFields(map[string]any{
				"duration": time.Since(compactStart).String(),
			}).Infof("Early compaction complete")
		}
	}

	return node, nil
}

// maybeCompactAtStartup creates a snapshot and compacts the WAL if entries have
// accumulated beyond the compaction margin. This prevents OOM during Raft
// replication: without compaction a leader with 50K+ WAL entries would try to
// send them all to lagging followers, exhausting memory.
func (node *Node) maybeCompactAtStartup(ctx context.Context) error {
	lastSnap, err := node.wal.Snapshot()
	if err != nil {
		return fmt.Errorf("reading snapshot: %w", err)
	}

	walLastIdx, err := node.wal.LastIndex()
	if err != nil {
		return fmt.Errorf("reading WAL last index: %w", err)
	}

	if walLastIdx <= lastSnap.GetMetadata().GetIndex()+node.applier.CompactionMargin() {
		return nil
	}

	appliedIndex, err := query.ReadLastAppliedIndex(node.applier.Store())
	if err != nil {
		return fmt.Errorf("reading applied index: %w", err)
	}

	// Only snapshot at the applied index (not walLastIdx) — the FSM may not
	// have processed every WAL entry yet.
	if appliedIndex <= lastSnap.GetMetadata().GetIndex() {
		return nil
	}

	node.logger.WithFields(map[string]any{
		"lastSnapshotIndex":  lastSnap.GetMetadata().GetIndex(),
		"walLastIndex":       walLastIdx,
		"appliedIndex":       appliedIndex,
		"entriesAccumulated": walLastIdx - lastSnap.GetMetadata().GetIndex(),
	}).Infof("WAL has excess entries, compacting before Raft start")

	compactionStart := time.Now()

	if err := node.wal.CreateSnapshot(appliedIndex, nil, nil); err != nil {
		return fmt.Errorf("saving snapshot: %w", err)
	}

	node.logger.WithFields(map[string]any{
		"appliedIndex": appliedIndex,
	}).Infof("Saved snapshot to WAL")

	if appliedIndex > node.applier.CompactionMargin() {
		compactIdx := appliedIndex - node.applier.CompactionMargin()
		compactStart := time.Now()

		err := node.wal.Compact(compactIdx)
		if err != nil && !errors.Is(err, raft.ErrCompacted) {
			node.logger.WithFields(map[string]any{"error": err}).Errorf("Early compaction failed")
		} else {
			node.logger.WithFields(map[string]any{
				"duration":     time.Since(compactStart).String(),
				"compactIndex": compactIdx,
			}).Infof("WAL compacted")
		}
	}

	node.logger.WithFields(map[string]any{
		"totalDuration": time.Since(compactionStart).String(),
	}).Infof("Early compaction completed")

	return nil
}

// runBackgroundMaintenance periodically creates WAL snapshots, compacts the WAL,
// and creates Pebble checkpoints. This replaces both the old triggerSnapshot
// mechanism (which used gating in the applier) and Store.RunBackgroundCheckpoints.
func (node *Node) runBackgroundMaintenance(ctx context.Context, stop chan struct{}) error {
	interval := node.config.MaintenanceInterval

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return nil
		case <-ticker.C:
			if err := node.doMaintenance(); err != nil {
				return err
			}
		}
	}
}

// doMaintenance logs and absorbs the failures it can retry on the next tick. It
// returns only what makes retrying pointless.
func (node *Node) doMaintenance() error {
	store := node.applier.Store()

	lastSnap, err := node.wal.Snapshot()
	if err != nil {
		node.logger.WithFields(map[string]any{"error": err}).Errorf("Background maintenance: failed to read WAL snapshot")

		return nil
	}

	capturedIndex := node.fsm.LastPersistedIndex()
	acknowledgedApplied := node.lastRaftApplied.Load()
	// A previous tick may have published a WAL snapshot while RawNode was
	// still waiting for its apply response. Keep ticking so compaction can
	// advance once that response is stepped by the orchestrator.
	if capturedIndex <= lastSnap.GetMetadata().GetIndex() && acknowledgedApplied <= lastSnap.GetMetadata().GetIndex() {
		compactTarget := min(capturedIndex, acknowledgedApplied)
		if compactTarget <= node.applier.CompactionMargin() {
			return nil
		}
		firstIndex, firstErr := node.wal.FirstIndex()
		if firstErr != nil || firstIndex > compactTarget-node.applier.CompactionMargin() {
			return nil
		}
	}

	// Capture lastPersistedIndex BEFORE calling SyncWAL. Reading first then
	// syncing guarantees the captured index is covered by the fsync: at the
	// moment we read N from lastPersistedIndex the corresponding batch has
	// already been written to Pebble's WAL (FSM publishes the index after
	// batch.Commit returns, see machine.go), so the subsequent SyncWAL makes
	// it durable. The reverse order (sync, then read) could capture an index
	// from a concurrent apply whose WAL record was written after our fsync.
	if capturedIndex > lastSnap.GetMetadata().GetIndex() {
		if err := store.SyncWAL(); err != nil {
			node.logger.WithFields(map[string]any{"error": err}).Errorf("Background maintenance: failed to sync Pebble WAL, skipping snapshot and checkpoint")

			return nil
		}
	}
	// Post-condition: every FSM batch with Raft index <= capturedIndex is
	// durable on disk. It is now safe to advance the Raft WAL snapshot.
	// Compaction below additionally waits for
	// the Raft-layer acknowledgement of the same entries.

	// 1. WAL snapshot + compact.
	snapshotUsable := capturedIndex <= lastSnap.GetMetadata().GetIndex()
	// Force removal publishes ConfState outside the Raft log. Keep its
	// ConfState update and this snapshot publication in the same critical
	// section so an older value cannot overwrite the removed membership.
	// A membership operation may be waiting on the orchestrator while Run
	// joins maintenance during shutdown. Retry on the next tick instead of
	// blocking task shutdown behind that operation.
	if !node.confChangeMu.TryLock() {
		return nil
	}
	err = node.wal.CreateSnapshot(capturedIndex, nil, nil)
	node.confChangeMu.Unlock()
	if err != nil {
		// The WAL directory is gone: every later acknowledgement is unrecoverable,
		// so the next tick has nothing to retry.
		if errors.Is(err, wal.ErrWALDirectoryMissing) {
			return fmt.Errorf("background maintenance: %w", err)
		}

		if !errors.Is(err, raft.ErrSnapOutOfDate) {
			node.logger.WithFields(map[string]any{"error": err}).Errorf("Background maintenance: failed to create WAL snapshot")
		} else {
			snapshotUsable = true
		}
	} else {
		snapshotUsable = true
	}

	// The FSM can publish an applied batch before the orchestrator steps its
	// MsgStorageApplyResp. Compact only behind the acknowledged Raft cursor,
	// preserving every entry RawNode may still request while scanning
	// unapplied configuration changes during an election.
	acknowledgedApplied = min(node.lastRaftApplied.Load(), capturedIndex)
	if snapshotUsable && acknowledgedApplied > node.applier.CompactionMargin() {
		compactIdx := acknowledgedApplied - node.applier.CompactionMargin()
		if err := node.wal.Compact(compactIdx); err != nil && !errors.Is(err, raft.ErrCompacted) {
			node.logger.WithFields(map[string]any{"error": err}).Errorf("Background maintenance: failed to compact WAL")
		}
	}

	// 2. Pebble checkpoint (for cold-restart DR — operator k8s bootstrap detection).
	// Independent of step 1: failures in the WAL snapshot/compact path must not
	// prevent the Pebble checkpoint from being attempted, and vice versa.
	if capturedIndex <= node.lastCheckpointPersistedIndex {
		return nil
	}

	if _, err := store.CreateSnapshot(); err != nil {
		node.logger.WithFields(map[string]any{"error": err}).Errorf("Background maintenance: failed to create Pebble checkpoint")

		return nil
	}

	node.lastCheckpointPersistedIndex = capturedIndex

	return nil
}

func (node *Node) Run(ctx context.Context, ready chan struct{}) error {
	return node.run(ctx, func() { close(ready) })
}

// run publishes readiness after starting the tasks and owns their shutdown.
func (node *Node) run(ctx context.Context, ready func()) error {
	node.runDone = make(chan struct{})
	defer close(node.runDone)
	// Stop reporting the leader once the node stops running. Unregister only
	// fails for a registration from another provider, which cannot happen
	// here, and shutdown must not fail on telemetry.
	defer func() {
		if node.leaderRegistration != nil {
			_ = node.leaderRegistration.Unregister()
		}
	}()

	// Determine the Applied index for raft.Config from the FSM's durable last
	// applied index (read from Pebble). doMaintenance calls Store.SyncWAL
	// before creating each Raft WAL snapshot, so under correct operation the
	// Raft WAL snapshot's Metadata.Index is always <= Pebble's durable
	// applied index. The check below is defense-in-depth: it catches a
	// pathological state (SyncWAL silently regressed, manual snapshot
	// creation outside doMaintenance, Pebble bug) before Raft starts, rather
	// than letting it manifest as silent data loss.
	applied := node.fsm.LastAppliedIndex()

	walSnap, err := node.wal.Snapshot()
	if err != nil {
		return fmt.Errorf("reading WAL snapshot for Applied: %w", err)
	}

	walFirstIdx, err := node.wal.FirstIndex()
	if err != nil {
		return fmt.Errorf("reading WAL first index: %w", err)
	}

	// If Pebble's durable applied index is below the WAL's first available
	// entry, the entries needed to catch the FSM up to walSnap.Metadata.Index
	// are gone from the Raft WAL — but that only means data loss when the
	// entries are also missing everywhere else. Two distinct paths reach here:
	//
	//  1. Genuine data loss (applier status != statusOutOfSync). The maintenance
	//     invariant (SyncWAL before Compact) was violated; Pebble's applied truly
	//     lags the WAL and no external replica has the missing entries. Refuse
	//     to start.
	//
	//  2. Crashed post-InstallSnapshot, pre-SynchronizeWithLeader (applier
	//     status == statusOutOfSync). The follower processed a MsgSnap from the
	//     leader: etcd-raft compacted the WAL to snapshotIndex synchronously
	//     (node.go processReady), but the async SynchronizeWithLeader that
	//     materialises the leader's checkpoint into Pebble had not completed
	//     when the process died. RecoverAndReplay detected the gap
	//     (LastAppliedIndex < SnapshotIndex) and flagged the applier
	//     out-of-sync. This state is self-healing: processReady will re-trigger
	//     SyncSnapshot on the next SoftState carrying a leader (node.go
	//     ready-loop). Cap Applied to walSnap.Metadata.Index so etcd-raft can
	//     boot — semantically consistent with State.SnapshotIndex, which
	//     synchronizer.InstallSnapshot already set to the same value.
	if applied+1 < walFirstIdx {
		if node.applier.Status() != statusOutOfSync {
			return fmt.Errorf(
				"durability gap exceeds WAL retention: Pebble applied=%d, WAL firstIndex=%d, "+
					"WAL snapshot=%d. The compaction margin was overrun before Pebble fsync'd. "+
					"Restore from a Pebble checkpoint or contact ops",
				applied, walFirstIdx, walSnap.GetMetadata().GetIndex(),
			)
		}

		node.logger.WithFields(map[string]any{
			"applied":          applied,
			"walFirstIndex":    walFirstIdx,
			"walSnapshotIndex": walSnap.GetMetadata().GetIndex(),
		}).Errorf(
			"Pebble applied lags WAL snapshot — previous process crashed between " +
				"InstallSnapshot and SynchronizeWithLeader completion; applier is " +
				"out-of-sync, will re-sync from leader",
		)

		applied = walSnap.GetMetadata().GetIndex()
	}

	if walSnap.GetMetadata().GetIndex() > applied {
		// Should not happen with SyncWAL in doMaintenance; log loudly so the
		// regression is visible. Raft can still recover via redelivery of
		// [Applied+1, Commit] in CommittedEntries.
		node.logger.WithFields(map[string]any{
			"storeApplied":   applied,
			"walSnapshotIdx": walSnap.GetMetadata().GetIndex(),
		}).Errorf("Pebble lags WAL snapshot — SyncWAL durability invariant violated, relying on Raft replay")
	}

	// Cap applied to the WAL's durable commit index. etcd's WAL skips fsync
	// for commit-only HardState updates (MustSync checks entries/term/vote,
	// not commit). A crash can lose uncommitted commit advances, leaving
	// Pebble's lastAppliedIndex ahead of the WAL's HardState.Commit. Raft
	// panics at startup if applied > committed. Capping here is safe because
	// the FSM's ApplyEntries skips entries whose index <= lastAppliedIndex
	// (loaded from Pebble), so re-delivered entries are no-ops.
	hardState, _, err := node.wal.InitialState()
	if err != nil {
		return fmt.Errorf("reading WAL initial state for Applied: %w", err)
	}

	if hardState.GetCommit() < applied {
		node.logger.WithFields(map[string]any{
			"storeApplied":     applied,
			"walDurableCommit": hardState.GetCommit(),
		}).Infof("Pebble applied ahead of WAL durable commit, capping Applied")

		applied = hardState.GetCommit()
	}

	// Initialize lastCheckpointPersistedIndex from the durable applied index.
	// Treating Applied as "at least as recent as the checkpoint we would
	// create now" prevents a redundant Pebble checkpoint on the very first
	// maintenance tick after restart.
	node.lastCheckpointPersistedIndex = applied

	raftConfig := &raft.Config{
		ID:                        node.config.NodeID,
		ElectionTick:              node.config.ElectionTick,
		HeartbeatTick:             node.config.HeartbeatTick,
		Storage:                   node.wal,
		MaxSizePerMsg:             node.config.MaxSizePerMsg,
		MaxInflightMsgs:           node.config.MaxInflightMsgs,
		Logger:                    NewLoggerAdapter(node.logger),
		DisableProposalForwarding: true,
		PreVote:                   true,
		// Tell raft which entries the FSM has already applied so that the first
		// Ready does not re-emit them in CommittedEntries. Without this, the
		// IndexTracker double-counts non-proposal WAL entries (ConfChange, no-ops)
		// because they are already accounted for by initialIndex(wal).
		Applied: applied,
		// AsyncStorageWrites: local storage messages ride in rd.Messages
		// (MsgStorageAppend for LocalAppendThread, MsgStorageApply for
		// LocalApplyThread) instead of the Ready's legacy fields. Their
		// embedded response messages must be Step()-ed back into rawNode
		// after the storage work completes; rawNode.Advance MUST NOT be
		// called.
		AsyncStorageWrites: true,
	}

	node.logger.WithFields(map[string]any{
		"id":              raftConfig.ID,
		"electionTick":    raftConfig.ElectionTick,
		"heartbeatTick":   raftConfig.HeartbeatTick,
		"maxSizePerMsg":   raftConfig.MaxSizePerMsg,
		"maxInflightMsgs": raftConfig.MaxInflightMsgs,
		"preVote":         raftConfig.PreVote,
	}).Infof("Starting raft node")

	node.rawNode, err = raft.NewRawNode(raftConfig)
	if err != nil {
		return fmt.Errorf("creating raw rawNode: %w", err)
	}
	// Seed from the effective cursor passed to RawNode. This includes the
	// durable HardState.Commit cap applied above when Pebble is ahead after a
	// crash; seeding from the uncapped FSM cursor would make maintenance believe
	// Raft had acknowledged entries it will replay first.
	node.lastRaftApplied.Store(applied)
	node.lastReadyCommit = hardState.GetCommit()

	status := node.rawNode.Status()

	// Log initial raft state for cluster join diagnostics
	node.logger.WithFields(map[string]any{
		"nodeID":    node.config.NodeID,
		"raftState": status.RaftState.String(),
		"lead":      status.Lead,
		"term":      status.HardState.GetTerm(),
		"commit":    status.HardState.GetCommit(),
		"vote":      status.HardState.GetVote(),
		"voters":    node.confState.Load().GetVoters(),
		"learners":  node.confState.Load().GetLearners(),
	}).Infof("Raft node created — initial state")

	node.tasks.add(newTask(node.orchestrate))
	node.tasks.add(newTask(node.applier.Run))
	node.tasks.add(newTask(node.processReadies))
	node.tasks.add(newTask(node.runBackgroundMaintenance))
	node.tasks.run(ctx)

	// Signal ready as soon as the raft loop is up.
	//
	// /readyz is documented as intentionally permissive (see
	// internal/adapter/http/handlers_health.go): "returns 200 once the local
	// Raft loop has started, regardless of whether a leader has been elected".
	// The signal here is what the fx OnStart hook wrapping node.Run is
	// blocked on (see bootstrap/module.go); fx runs OnStart hooks serially,
	// so nothing that comes after — most importantly the HTTP server hook
	// that opens port 9000 — starts until this closes.
	//
	// Blocking `ready` on FSM catch-up produced a design bug: a follower
	// booting with an out-of-sync applier (fresh Pebble, WAL compacted past
	// its snapshot — see the EN-1431 series) never catches up until
	// SynchronizeWithLeader completes, which for a 17 GiB checkpoint can
	// take multiple minutes. During that window the HTTP server never
	// started, /readyz refused connections, kubelet marked the pod
	// permanently not-ready, and the StatefulSet's OrderedReady rollout
	// stalled — even though raft, spool, and apply were all functioning
	// exactly as designed. The syncing follower IS ready in every sense
	// that matters at k8s scheduling level; write traffic is forwarded to
	// the leader and reads that need FSM state have their own gating.
	//
	// Downstream consumers that legitimately need the FSM caught up to a
	// specific index (index builder, event manager, cluster-config
	// reconciler) call fsm.WaitForApplied on demand rather than piggybacking
	// on node.Run's ready signal.
	ready()

	select {
	case <-node.stopChannel:
		err := node.tasks.stop()
		if err != nil {
			node.logger.Errorf("Error stopping task pool: %v", err)
		}

		// processReadies has exited and can no longer replace the generation.
		// Join its detached waiter and synchronous observer before FSM cleanup.
		node.leaderReady.Load().cancelAndWait()

		// Stop background bloom tasks that may hold Pebble iterators.
		// Must run after tasks.stop() (which stops the applier that can
		// trigger new bloom tasks) and before the fx hook closes the DB.
		node.fsm.StopBackgroundTasks()

		return nil
	case err := <-node.tasks.err():
		stopErr := node.tasks.stop()
		if stopErr != nil {
			node.logger.Errorf("Error stopping remaining tasks after failure: %v", stopErr)
		}

		node.leaderReady.Load().cancelAndWait()

		node.fsm.StopBackgroundTasks()

		return fmt.Errorf("task pool error: %w", err)
	}
}

func (node *Node) processReadies(ctx context.Context, stop chan struct{}) error {
	for {
		waitStart := time.Now()

		select {
		case rd := <-node.readies:
			node.readyWaitDurationHistogram.Record(context.Background(), time.Since(waitStart).Seconds())

			now := time.Now()
			result, err := node.processReady(ctx, stop, rd)
			node.processEntryHistogram.Record(context.Background(), time.Since(now).Seconds())

			if err != nil {
				return err
			}

			terminatedStart := time.Now()

			select {
			case node.readyTerminated <- result:
				node.readyTerminatedWaitHistogram.Record(context.Background(), time.Since(terminatedStart).Seconds())
			case <-stop:
				return nil
			}
		case <-stop:
			return nil
		}
	}
}

// processReady preserves Raft Ready ordering across the separate responsibilities.
// In particular, WAL persistence precedes snapshot installation and message sends.
func (node *Node) processReady(ctx context.Context, stop chan struct{}, rd raft.Ready) (readyResult, error) {
	if node.logger.Enabled(logging.TraceLevel) {
		node.logger.Tracef("Processing ready")
	}

	node.committedEntriesPerReadyHistogram.Record(context.Background(), int64(len(rd.CommittedEntries)))

	if err := node.processReadyLeadership(ctx, stop, rd); err != nil {
		return readyResult{}, err
	}
	node.retryReadySnapshotSync(stop, rd)
	node.resolveReadyReadStates(rd)
	if err := node.persistReady(ctx, rd); err != nil {
		return readyResult{}, err
	}

	result := readyResult{rd: rd}
	if err := node.installReadySnapshot(ctx, stop, rd, &result); err != nil {
		return readyResult{}, err
	}
	node.sendReadyMessages(stop, rd, &result)
	if err := node.collectReadyConfChanges(rd, &result); err != nil {
		return readyResult{}, err
	}

	return result, nil
}

func (node *Node) processReadyLeadership(ctx context.Context, stop chan struct{}, rd raft.Ready) error {
	if rd.SoftState != nil {
		ss := rd.SoftState
		actualNodeLastSoftState := node.lastSoftState.Load()
		wasLeader := actualNodeLastSoftState != nil && actualNodeLastSoftState.RaftState == raft.StateLeader
		isLeader := ss.RaftState == raft.StateLeader

		// Fail pending ReadIndex requests whenever the leader changes.
		// They were dispatched to the old leader and won't be answered.
		var previousLead uint64
		if actualNodeLastSoftState != nil {
			previousLead = actualNodeLastSoftState.Lead
		}

		if previousLead != ss.Lead {
			node.failAllPendingReads(ErrNotLeader)
		}

		if wasLeader != isLeader {
			// Use rd.HardState.Term instead of rawNode.Status().Term to avoid
			// calling rawNode from the processReadies goroutine (rawNode is not thread-safe).
			// v3.7: rd.HardState is a nil-able embedded pointer; use the getter for a nil-safe read.
			term := rd.GetTerm()
			logger := node.logger.WithFields(map[string]any{
				"lead": ss.Lead,
				"term": term,
			})

			// leadership loss
			if wasLeader && !isLeader {
				node.leaderReady.Load().cancelAndWait()

				logger.Infof("Leadership lost")
				details := map[string]any{
					"nodeID": node.config.NodeID,
					"lead":   ss.Lead,
					"term":   term,
				}
				lifecycle.SendEvent("leadership_lost", details)
				node.observer.Emit(LeadershipChangeEvent{IsLeader: false})
			}
			// acquire leadership
			if !wasLeader && isLeader {
				logger.Infof("Leadership gained")
				details := map[string]any{
					"nodeID": node.config.NodeID,
					"lead":   ss.Lead,
					"term":   term,
				}
				assert.Sometimes(true, "leadership gained", details)
				lifecycle.SendEvent("leadership_gained", details)
				node.observer.Emit(LeadershipChangeEvent{IsLeader: true})

				// Block admission until the FSM has applied all entries the
				// previous leader had applied. The target is the no-op blank
				// entry appended by raft on leadership gain (last of
				// rd.Entries): once it's committed (majority replication) and
				// applied, every preceding log entry is committed too (leader
				// completeness + the rule that commits always pass through a
				// current-term entry), including entries the old leader
				// applied whose commit broadcast never reached us.
				target, err := leadershipGainTarget(rd)
				if err != nil {
					emptyDetails := map[string]any{
						"nodeID": node.config.NodeID,
						"lead":   ss.Lead,
						"term":   term,
					}
					node.logger.WithFields(emptyDetails).Errorf("Leadership gained Ready has no entries — etcd/raft contract changed")
					assert.Unreachable("leadership gain Ready must carry the no-op blank entry", emptyDetails)
					lifecycle.SendEvent("leadership_gain_no_entries", emptyDetails)

					return fmt.Errorf("leadership gain (nodeID=%d term=%d): %w",
						node.config.NodeID, term, err)
				}

				generation := newLeaderReadyGeneration(ctx)
				node.leaderReady.Store(generation)

				node.applier.Drain(stop)

				go func() {
					err := generation.run(
						func(waitCtx context.Context) error {
							return node.fsm.WaitForApplied(waitCtx, target)
						},
						func() { node.observer.Emit(LeaderReadyEvent{Context: generation.ctx}) },
					)
					if err != nil && !errors.Is(err, context.Canceled) {
						node.logger.WithFields(map[string]any{
							"error":  err,
							"target": target,
						}).Errorf("Failed to wait for FSM catch-up after leadership gain")
					}
				}()
			}
		}

		node.lastSoftState.Store(ss)
	}

	return nil
}

// syncRetryInterval is the minimum spacing between two checkpoint-sync
// attempts of one out-of-sync episode. Readies arrive at heartbeat rate once
// a leader exists; without the spacing a fast-failing donor would be retried
// on every one of them, and a back-to-back Ready could enqueue a second
// request before Run has acknowledged the first, interrupting it.
const syncRetryInterval = time.Second

// syncDonor picks the peer to fetch a checkpoint from on the given attempt of
// an out-of-sync episode. Attempts rotate through the known leader first, then
// the other voters in ascending ID order, each peer once per round. The leader
// is not always a usable donor: it may be resynchronizing itself (it leads on
// its log while its store is behind) or unreachable while another voter holds
// the applied state, and a node that has just won an election while out of
// sync has no leader other than itself. The node is never its own donor.
// Returns 0 when no peer can serve.
func (node *Node) syncDonor(attempt uint64) uint64 {
	self := node.config.NodeID

	var lead uint64
	if ss := node.lastSoftState.Load(); ss != nil && ss.Lead != self {
		lead = ss.Lead
	}

	peers := slices.Sorted(slices.Values(node.confState.Load().GetVoters()))
	peers = slices.DeleteFunc(peers, func(id uint64) bool { return id == self || id == lead })
	if lead != 0 {
		peers = slices.Insert(peers, 0, lead)
	}

	if len(peers) == 0 {
		return 0
	}

	return peers[attempt%uint64(len(peers))]
}

func (node *Node) retryReadySnapshotSync(stop chan struct{}, rd raft.Ready) {
	// Trigger SyncSnapshot when the applier is out-of-sync. Reads lastSoftState
	// after the SoftState block above so both cases are covered by one
	// site: this Ready carries a fresh SoftState (Lead learned or changed),
	// or this Ready has none but a previous Ready already set lastSoftState.
	//
	// Without this fallback, a follower that booted through node.Run's
	// durability-gap recovery branch (Pebble empty, WAL compacted past
	// snapshot) stays statusOutOfSync forever: the applier spools every
	// MsgApp without applying to Pebble, so LastPersistedIndex never
	// advances, node.Run's WaitForApplied never returns, the readiness
	// probe never succeeds, and the Raft WAL grows unbounded (no
	// maintenance snapshot until LastPersistedIndex moves) until the WAL
	// PVC runs out of space. EN-1431 follow-up.
	//
	// Guarded on IsEmptySnap so we don't collide with the snapshot-processing
	// block below, which fires its own SyncSnapshot for the snapshot it
	// installs. TrySyncSnapshot is non-blocking so back-to-back
	// Readies can't stack duplicate syncLeader items (which would interrupt
	// an in-flight checkpoint fetch via taskExecutor.Interrupt()). The
	// applier's own status transition (statusOutOfSync -> statusGated)
	// makes subsequent Readies skip this block once the request is picked up.
	if !raft.IsEmptySnap(rd.Snapshot) || isStopping(stop) {
		return
	}

	switch node.applier.Status() {
	case statusNormal:
		node.syncDonorAttempts = 0

		return
	case statusOutOfSync:
	default:
		return
	}

	if time.Since(node.lastSyncAttempt) < syncRetryInterval {
		return
	}

	donor := node.syncDonor(node.syncDonorAttempts)
	if donor == 0 || !node.applier.TrySyncSnapshot(donor) {
		return
	}

	node.syncDonorAttempts++
	node.lastSyncAttempt = time.Now()
}

func (node *Node) resolveReadyReadStates(rd raft.Ready) {
	// Resolve pending ReadIndex requests from rd.ReadStates.
	for _, rs := range rd.ReadStates {
		reqID := string(rs.RequestCtx)
		req, loaded := node.pendingReads.Load(reqID)
		if !loaded {
			continue
		}

		node.pendingReads.Delete(reqID)
		req.future.Resolve(rs.Index, nil)
	}
}

func (node *Node) persistReady(ctx context.Context, rd raft.Ready) error {
	// A snapshot Ready must not advance the old WAL's commit past its log.
	// ApplySnapshot persists its HardState and suffix with the replacement WAL.
	if raft.IsEmptySnap(rd.Snapshot) {
		now := time.Now()
		if err := node.wal.AppendCommitted(rd.HardState, rd.Entries); err != nil {
			return fmt.Errorf("appending entries to storage: %w", err)
		}
		node.appendEntriesHistogram.Record(ctx, time.Since(now).Seconds())
	}

	// Track the highest term observed via HardState so Propose can tag each
	// future with the proposer's view of the current term (issue #172). Use a
	// monotonic CAS — terms only grow.
	if !raft.IsEmptyHardState(rd.HardState) {
		rdTerm := rd.GetTerm()
		for {
			cur := node.lastObservedTerm.Load()
			if cur >= rdTerm {
				break
			}

			if node.lastObservedTerm.CompareAndSwap(cur, rdTerm) {
				break
			}
		}
	}

	return nil
}

func (node *Node) installReadySnapshot(ctx context.Context, stop chan struct{}, rd raft.Ready, result *readyResult) error {
	if !raft.IsEmptySnap(rd.Snapshot) {
		snapshotStart := time.Now()

		snapshotDetails := map[string]any{
			"nodeID":       node.config.NodeID,
			"index":        rd.Snapshot.GetMetadata().GetIndex(),
			"snapshotSize": len(rd.Snapshot.GetData()),
		}
		node.logger.WithFields(snapshotDetails).Infof("Applying snapshot sent by leader")
		lifecycle.SendEvent("snapshot_received", snapshotDetails)

		// Ask the Run goroutine to drain all pending work, interrupt any
		// running maintenance task, and set statusInstallingSnapshot. This
		// is the single-writer protocol: only Run writes status, so there
		// is no race between status writes from processReadies and entry
		// processing in Run (which could trigger handleCheckpointRequired).
		//
		// After PrepareForSnapshotInstall returns, Run is idle and the
		// status is statusInstallingSnapshot — safe to write FSM fields.
		node.applier.PrepareForSnapshotInstall(stop)

		if err := node.wal.ApplySnapshot(rd.Snapshot, rd.HardState, rd.Entries); err != nil {
			return fmt.Errorf("applying snapshot to storage: %w", err)
		}

		if err := node.synchronizer.InstallSnapshot(ctx, rd.Snapshot); err != nil {
			return fmt.Errorf("installing snapshot: %w", err)
		}

		// Defer the ConfState refresh to the orchestrate goroutine.
		result.snapshotApplied = true

		node.logger.WithFields(map[string]any{
			"duration": time.Since(snapshotStart).String(),
			"index":    rd.Snapshot.GetMetadata().GetIndex(),
		}).Infof("Snapshot from leader applied, starting checkpoint sync")

		// The snapshot is already persisted in WAL at this point. If syncSnapshot
		// fails (network issue, leader unavailable, etc.), the node transitions to
		// statusOutOfSync and retryReadySnapshotSync tries the next donor, or
		// the restart check (isStoreUpToDate) does.
		// Skip sync if the node is shutting down — RestoreCheckpoint reopens the
		// Pebble DB, and background tasks (bloom restore) would create iterators
		// that outlive the DB.Close() in the fx shutdown hook.
		//
		// EN-1413: SyncSnapshot only enqueues the restore on the applier
		// and returns immediately; the actual RestoreCheckpoint runs in
		// the applier's Run goroutine. The OnSnapshotInstalled hook wired
		// in NewNode (node.reloadPeersFromStore) is what refreshes the
		// peer-address cache once Pebble has been swapped — do NOT call
		// peerStore.LoadAll here, it would read the pre-restore DB.
		if !isStopping(stop) {
			node.syncDonorAttempts = 0
			if donor := node.syncDonor(node.syncDonorAttempts); donor != 0 {
				node.syncDonorAttempts++
				node.lastSyncAttempt = time.Now()
				node.applier.SyncSnapshot(donor, stop)
			} else {
				node.logger.WithFields(map[string]any{
					"index": rd.Snapshot.GetMetadata().GetIndex(),
				}).Errorf("No peer can serve the checkpoint for the installed snapshot")
			}
		}
	}

	return nil
}

func (node *Node) sendReadyMessages(stop chan struct{}, rd raft.Ready, result *readyResult) {
	appendResponses, applyResponses, outbound := splitReadyMessages(node.config.NodeID, rd.Messages)
	result.applyResponses = applyResponses
	result.snapshotRecipients = snapshotRecipients(outbound)

	node.transport.Send(outbound)

	if len(appendResponses) > 0 {
		select {
		case node.localResponseCh <- appendResponses:
		case <-stop:
		}
	}
}

func (node *Node) collectReadyConfChanges(rd raft.Ready, result *readyResult) error {
	// Extract conf changes from committed entries. The actual rawNode.ApplyConfChange
	// calls are deferred to the orchestrate goroutine (rawNode is not thread-safe).
	for _, entry := range rd.CommittedEntries {
		cc, ok, err := membership.UnmarshalConfChangeV2(entry)
		if err != nil {
			return err
		}

		if ok {
			result.confChanges = append(result.confChanges, committedConfChange{
				index:  entry.GetIndex(),
				change: cc,
			})
		}
	}

	return nil
}

// finishReady completes processing of a Ready by applying deferred rawNode operations
// and post-processing. Must be called from the orchestrate goroutine.
func (node *Node) finishReady(result readyResult, stop chan struct{}) error {
	rd := result.rd
	// processReady appended these entries to the WAL before returning.
	node.readyEntriesInFlight = nil
	node.readyPersistsCommit = false

	// etcd/raft pauses replication to a peer while its Progress is in
	// StateSnapshot. It leaves that state only on MsgSnapStatus (raised by
	// the leader's ReportSnapshot) or on an acknowledgement at or past the
	// leader's first retained index. If the snapshot is lost (peer down,
	// stream reset) or acknowledged after the leader compacted beyond it,
	// neither happens and the peer never receives another entry while this
	// leader lasts. Report every sent snapshot as finished: the peer moves to
	// StateProbe, and ordinary probing either resumes appends or sends a
	// fresh snapshot. The MsgSnap carries no payload here (the checkpoint is
	// fetched out-of-band), so handing it to the transport is the send.
	// Non-leaders and peers no longer in StateSnapshot ignore the report.
	for _, peerID := range result.snapshotRecipients {
		node.rawNode.ReportSnapshot(peerID, raft.SnapshotFinish)
	}

	if result.snapshotApplied {
		node.recordRaftApplied(rd.Snapshot.GetMetadata().GetIndex())
		// Re-sync the in-memory ConfState shadow from the just-installed
		// snapshot. wal.ApplySnapshot already persisted the correct ConfState;
		// without this, the reconcile block below loads the stale shadow and
		// overwrites the WAL with it (EN-1278). Runs before the conf-change
		// loop so a combined snapshot+conf-change Ready still layers the delta
		// on top of the correct baseline.
		node.confState.Store(rd.Snapshot.GetMetadata().GetConfState())
	}

	// Apply conf changes (rawNode.ApplyConfChange must run in orchestrate goroutine).
	// Collect pending futures to resolve AFTER the WAL ConfState update, so
	// callers waiting on ConfChange commit (AddLearner, PromoteLearner, etc.)
	// don't resume before the WAL is consistent.
	var pendingFutures []committedConfChangeFuture

	for _, committed := range result.confChanges {
		cc := committed.change
		if err := membership.ValidateConfChangeIdentities(cc); err != nil {
			return err
		}
		node.logger.
			WithFields(map[string]any{"transition": cc.GetTransition().String()}).
			Infof("Applying configuration change")
		node.confState.Store(node.rawNode.ApplyConfChange(cc))

		// Mirror the committed ConfChange into the in-memory cache +
		// transport so the next Raft tick already sees the new address.
		// This precedes the asynchronous FSM submission below: Pebble may
		// still hold the previous row until WriteConfChange commits its batch.
		// A crash in that interval is repaired by committed-WAL replay and
		// Rehydrate. (rawNode.ApplyConfChange above makes Raft start
		// replicating to the new peer immediately, so the transport must be
		// wired before the next tick.)
		err := membership.WalkConfChangeContexts(cc, func(t raftpb.ConfChangeType, nodeID uint64, ctx *membership.ConfChangeContext) error {
			switch t {
			case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
				if ctx == nil {
					return fmt.Errorf("invariant: committed registration for node %d has no identity context", nodeID)
				}
				if t == raftpb.ConfChangeUpdateNode && !confStateHasMember(node.confState.Load(), nodeID) {
					// A refresh that committed after ForceRemoveNode removed
					// the node. Raft ignores it; keep the dead peer out of the
					// cache and transport. FSM apply still writes its row,
					// which startup drops through ReconcileAgainstConfState,
					// or DropRemovedPeersAbsentFrom when WAL replay rewrites it.
					return nil
				}
				if err := node.membership.Set(nodeID, ctx.RaftAddress, ctx.ServiceAddress, ctx.InstanceID, ctx.Capabilities); err != nil {
					return fmt.Errorf("invariant: applying membership cache update: %w", err)
				}
			case raftpb.ConfChangeRemoveNode:
				// Install admission protection as part of observing the commit,
				// before resolving (or discarding) the caller's future. The RPC
				// context may be canceled concurrently with future resolution;
				// protection must not depend on that caller reaching post-apply.
				if ctx == nil {
					return fmt.Errorf("invariant: committed removal for node %d has no identity context", nodeID)
				}
				if err := membership.ValidateInstanceID(ctx.InstanceID); err != nil {
					return fmt.Errorf("invariant: committed removal for node %d has invalid identity: %w", nodeID, err)
				}
				if _, err := node.trackCommittedRemoval(nodeID, ctx.InstanceID, committed.index); err != nil {
					return err
				}

				node.membership.Remove(nodeID)
			}

			return nil
		})
		if err != nil {
			return err
		}
		pending, err := node.takePendingConfChange(cc, committed.index)
		if err != nil {
			return err
		}
		if pending != nil {
			pendingFutures = append(pendingFutures, *pending)
		}

		// Emit the antithesis lifecycle ping for each committed change.
		for _, change := range cc.GetChanges() {
			lifecycle.SendEvent("conf_change_committed", map[string]any{
				"nodeID":     node.config.NodeID,
				"targetNode": change.GetNodeId(),
				"changeType": change.GetType().String(),
			})
		}
	}
	// Publish the live configuration at the exact logged membership index.
	// The committable suffix was persisted before RawNode's tracker changed.
	if len(result.confChanges) > 0 {
		last := result.confChanges[len(result.confChanges)-1].index
		if err := node.wal.UpdateSnapshotConfStateAt(node.confState.Load(), last); err != nil {
			return fmt.Errorf("updating snapshot ConfState: %w", err)
		}
	}

	// Resolve pending ConfChange futures now that WAL is consistent.
	for _, pending := range pendingFutures {
		pending.future.Resolve(pending.index, nil)
	}

	// Update the IndexTracker to reflect the latest committed index.
	//
	// When the node is the leader, Advance (monotonically increasing) is
	// sufficient because every local log entry was counted by Increment.
	//
	// When the node is NOT the leader, the tracker may be inflated: proposals
	// that were accepted by rawNode.Propose while leader but never committed
	// (log truncated after leadership loss) leave permanent upward drift.
	// Advance cannot correct this because it only increases. Instead, use
	// Correct to force-set the tracker to lastCommitted+1. This is safe
	// because admission is only routed to the leader, so a non-leader's
	// proposeCh is always empty.
	if len(rd.CommittedEntries) > 0 {
		lastCommitted := rd.CommittedEntries[len(rd.CommittedEntries)-1].GetIndex()
		before := node.indexTracker.Next()

		ss := node.lastSoftState.Load()
		isLeader := ss != nil && ss.RaftState == raft.StateLeader

		if isLeader {
			node.indexTracker.Advance(lastCommitted + 1)
		} else {
			node.indexTracker.Correct(lastCommitted + 1)
		}

		after := node.indexTracker.Next()
		if before != after && node.logger.Enabled(logging.DebugLevel) {
			node.logger.WithFields(map[string]any{
				"lastCommitted":  lastCommitted,
				"trackerBefore":  before,
				"trackerAfter":   after,
				"committedCount": len(rd.CommittedEntries),
				"isLeader":       isLeader,
			}).Debugf("IndexTracker updated in finishReady")
		}
	}

	// Submit committed entries to the Applier for async FSM application.
	// applyResponses (MsgStorageApplyResp) are deferred to the applier: they
	// are Step()-ed back into rawNode only after applyDecodedEntriesToFSM (or the
	// spool append) completes, so raft.Applied tracks FSM-applied.
	//
	// The guard is CommittedEntries-only by design. etcd/raft only emits
	// MsgStorageApply (source of applyResponses) when CommittedEntries > 0
	// (rawnode.go's needStorageApplyMsg). So `len(applyResponses) > 0 &&
	// len(CommittedEntries) == 0` is unreachable — a defensive OR would only
	// hide a future contract violation, since applyDecodedEntriesToFSM's decode+loop
	// would silently drop responses when entries is empty (CLAUDE.md #7).
	if len(rd.CommittedEntries) > 0 {
		node.applier.Submit(rd.CommittedEntries, node.confState.Load(), result.applyResponses, stop)
	}

	return nil
}

// takePendingConfChange correlates a committed entry with the exact local
// proposal that created it. nodeID alone is insufficient: a canceled proposal
// can commit after another operation for the same node has installed its
// waiter. The committed ProposalID plus node/type validation prevents the stale
// entry from resolving that newer operation.
func (node *Node) takePendingConfChange(cc *raftpb.ConfChangeV2, index uint64) (*committedConfChangeFuture, error) {
	proposalID, err := membership.ConfChangeProposalID(cc)
	if err != nil {
		return nil, fmt.Errorf("invariant: decoding ConfChange proposal ID: %w", err)
	}
	if proposalID == "" {
		return nil, nil
	}

	changes := cc.GetChanges()
	if len(changes) != 1 {
		return nil, fmt.Errorf(
			"invariant: correlated ConfChange proposal %q contains %d changes; local proposals must contain exactly one",
			proposalID,
			len(changes),
		)
	}

	pending, ok := node.pendingConfChanges.Load(proposalID)
	if !ok {
		// The caller may have canceled after proposing. Its committed effect is
		// still applied, but there is no longer a local waiter to resolve.
		return nil, nil
	}

	if !pending.accepts(changes[0]) {
		return nil, fmt.Errorf(
			"invariant: ConfChange proposal %q committed unexpected change %s for node %d",
			proposalID,
			changes[0].GetType(),
			changes[0].GetNodeId(),
		)
	}

	if !node.pendingConfChanges.CompareAndDelete(proposalID, pending) {
		return nil, nil
	}

	return &committedConfChangeFuture{
		future: pending.future,
		index:  index,
	}, nil
}

// splitReadyMessages classifies rd.Messages under AsyncStorageWrites into
// three flows:
//
//   - appendResponses: MsgStorageAppend.Responses whose To == nodeID (self-
//     directed acks — MsgStorageAppendResp + the leader's self-MsgAppResp).
//     They must be Step()-ed back into rawNode by the orchestrate goroutine
//     once the WAL append is durable (which it already is by the time this
//     runs).
//   - applyResponses: MsgStorageApply.Responses. Always self-directed
//     (newStorageApplyRespMsg sets To: r.id), so no split needed. They ride
//     via readyResult.applyResponses through applier.Submit and fire from
//     runCommitter after CommitPreparedBatch — aligning raft.Applied with
//     FSM-applied.
//   - outbound: everything else. This includes peer-directed messages that
//     were held back until durable inside MsgStorageAppend.Responses (a
//     follower's MsgAppResp, vote responses — see raft.go's msgsAfterAppend
//     path), as well as regular MsgApp / MsgHeartbeat / MsgVote already in
//     rd.Messages. All flow out through the transport.
//
// Pure function; called by processReady but split out so the self/peer
// split invariant (missing it broke cluster formation on the first attempt)
// stays testable without spinning up a full Node.
func splitReadyMessages(nodeID uint64, msgs []*raftpb.Message) (appendResponses, applyResponses, outbound []*raftpb.Message) {
	for _, m := range msgs {
		switch m.GetTo() {
		case raft.LocalAppendThread:
			for _, resp := range m.GetResponses() {
				if resp.GetTo() == nodeID {
					appendResponses = append(appendResponses, resp)
				} else {
					outbound = append(outbound, resp)
				}
			}
		case raft.LocalApplyThread:
			applyResponses = append(applyResponses, m.GetResponses()...)
		default:
			outbound = append(outbound, m)
		}
	}

	return appendResponses, applyResponses, outbound
}

// snapshotRecipients returns the destination of every outbound MsgSnap.
func snapshotRecipients(outbound []*raftpb.Message) []uint64 {
	var recipients []uint64
	for _, m := range outbound {
		if m.GetType() == raftpb.MsgSnap {
			recipients = append(recipients, m.GetTo())
		}
	}

	return recipients
}

// isStopping returns true if the stop channel has been closed or a signal is pending.
func isStopping(stop chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// shouldTickRaft returns true if the orchestrate loop should call
// rawNode.Tick() for the given applier status.
//
// Tick MUST keep firing during statusGated. The applier enters statusGated
// for query checkpoints — on the leader AND on followers. Suppressing Tick
// on the leader means no MsgHeartbeat is emitted for the entire duration of
// a checkpoint, and any checkpoint longer than the election timeout
// (default 1s) lets followers depose the leader on every checkpoint (#316).
//
// Tick MUST also keep firing during statusOutOfSync. Only the store is behind
// there; the Raft log is complete and durable, and elections are decided on
// the log alone. A voter that withholds its ticks never times out and never
// campaigns, so when the voters holding the newest log are the out-of-sync
// ones, no candidate with an older log can win and the cluster stays
// leaderless. Everything that needs the store is gated on its own: admission
// and membership changes wait for leaderReady, event sinks and mirrors start
// on LeaderReadyEvent, ReadIndex refuses while out of sync, and MsgTimeoutNow
// is dropped outside statusNormal.
//
// statusInstallingSnapshot is the only exception: processReadies is rewriting
// the WAL snapshot under the applier, and Run leaves the status within the
// same Ready.
func shouldTickRaft(status int32) bool {
	return status != statusInstallingSnapshot
}

func (node *Node) orchestrate(ctx context.Context, stop chan struct{}) error {
	tickInterval := node.config.TickInterval
	if tickInterval == 0 {
		tickInterval = 100 * time.Millisecond
	}

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	processingTickInterval := node.config.ProcessingTickInterval
	if processingTickInterval == 0 {
		processingTickInterval = tickInterval / 10
	}

	processingTick := time.NewTicker(processingTickInterval)
	defer processingTick.Stop()

	// Helper to process a batch of messages.
	// Filters out MsgTimeoutNow while the node is syncing to prevent a
	// not-yet-caught-up node from being forced into leadership.
	stepMessages := func(msgs []*raftpb.Message) error {
		for _, msg := range msgs {
			s := node.applier.Status()
			msgType := msg.GetType()
			if msgType == raftpb.MsgTimeoutNow && s != statusNormal {
				node.logger.Infof("Rejecting MsgTimeoutNow while syncing")

				continue
			}

			// Diagnostic: log messages stepped while a Ready is being processed,
			// as they can mutate rawNode state before Advance is called.
			if node.readyTerminated != nil && (msgType == raftpb.MsgApp || msgType == raftpb.MsgSnap) && node.logger.Enabled(logging.DebugLevel) {
				node.logger.WithFields(map[string]any{
					"type":       msgType.String(),
					"from":       msg.GetFrom(),
					"term":       msg.GetTerm(),
					"logTerm":    msg.GetLogTerm(),
					"index":      msg.GetIndex(),
					"commit":     msg.GetCommit(),
					"entryCount": len(msg.GetEntries()),
				}).Debugf("Stepping MsgApp/MsgSnap while Ready in flight")
			}

			if msgType == raftpb.MsgApp && entriesContainConfChange(msg.GetEntries()) {
				node.confChangeAwaitingReady = true
			}

			err := node.rawNode.Step(msg)
			if err != nil {
				if errors.Is(err, raft.ErrStepPeerNotFound) {
					if node.logger.Enabled(logging.TraceLevel) {
						node.logger.Tracef("Ignoring message from unknown peer %d (type=%s)", msg.GetFrom(), msgType)
					}

					continue
				}

				return err
			}
		}

		return nil
	}

	// Check HasReady immediately after stepping messages to avoid the
	// processingTick delay (~10ms) in the commit pipeline. Without this,
	// follower responses that make entries committable aren't detected
	// until the next processingTick, adding up to 10ms to every commit cycle.
	maybeCreateReady := func() {
		if node.readyTerminated == nil && node.rawNode.HasReady() {
			node.readyTerminated = make(chan readyResult, 1)

			processingTick.Stop()

			node.emitReady()
		}
	}

	// stepResponses drains a batch from node.localResponseCh: it Steps the
	// responses back into rawNode (bumping Applied for the batch that
	// runCommitter just committed) and then checks whether the new state
	// unlocks another Ready cycle. Broken out because the orchestrate select
	// arms drain localResponseCh from three different priority tiers, and
	// having one function makes it impossible for those three sites to drift
	// in error handling.
	stepResponses := func(msgs []*raftpb.Message) error {
		if err := stepMessages(msgs); err != nil {
			return err
		}
		for _, msg := range msgs {
			node.recordRaftApplyResponse(msg)
		}

		maybeCreateReady()

		return nil
	}

	for {
		select {
		case <-ticker.C:
			status := node.applier.Status()
			if shouldTickRaft(status) {
				node.rawNode.Tick()
			}

			// Learner promotion proposes a ConfChange; keep it strictly to
			// the normal path so we don't try to drive cluster topology
			// while a maintenance window is open.
			if status == statusNormal && node.config.AutoPromoteThreshold > 0 {
				if err := node.checkAndPromoteLearners(); err != nil {
					return err
				}
			}
		case msgs := <-node.transport.RecvHighPriority():
			err := stepMessages(msgs)
			if err != nil {
				return err
			}

			maybeCreateReady()
		case msgs := <-node.localResponseCh:
			if err := stepResponses(msgs); err != nil {
				return err
			}
		case <-stop:
			node.logger.Infof("Stopping readyLoop as context was cancelled")
			node.applier.Interrupt()

			return nil
		default:
			select {
			case msgs := <-node.transport.RecvHighPriority():
				err := stepMessages(msgs)
				if err != nil {
					return err
				}

				maybeCreateReady()
			case msgs := <-node.localResponseCh:
				if err := stepResponses(msgs); err != nil {
					return err
				}
			case msgs := <-node.transport.RecvMediumPriority():
				err := stepMessages(msgs)
				if err != nil {
					return err
				}

				maybeCreateReady()
			case p := <-node.proposeCh:
				node.handleProposal(p)
			case cmd := <-node.clusterCommandCh:
				if err := node.executeClusterCommand(cmd); err != nil {
					return err
				}
			default:
				select {
				case result := <-node.readyTerminated:
					if err := node.finishReady(result, stop); err != nil {
						return err
					}

					// Diagnostic: log the applied cursor that Advance will
					// pass to raftLog.appliedTo, so we can trace regressions.
					if len(result.rd.CommittedEntries) > 0 && node.logger.Enabled(logging.TraceLevel) {
						cursor := result.rd.CommittedEntries[len(result.rd.CommittedEntries)-1].Index
						status := node.rawNode.Status()
						node.logger.WithFields(map[string]any{
							"appliedCursor":  cursor,
							"raftApplied":    status.Applied,
							"raftCommitted":  status.Commit,
							"committedCount": len(result.rd.CommittedEntries),
							"firstCommitted": result.rd.CommittedEntries[0].GetIndex(),
							"hasSnapshot":    !raft.IsEmptySnap(result.rd.Snapshot),
							"snapshotIndex":  result.rd.Snapshot.GetMetadata().GetIndex(),
						}).Tracef("Pre-Advance diagnostic")
					}

					// AsyncStorageWrites: Advance must not be called (panics).
					// Raft tracks ready acceptance via the response messages
					// Step()-ed back through localResponseCh.

					if node.rawNode.HasReady() {
						node.emitReady()
					} else {
						processingTick.Reset(processingTickInterval)

						node.readyTerminated = nil
					}
				case <-processingTick.C:
					if !node.rawNode.HasReady() {
						continue
					}

					node.readyTerminated = make(chan readyResult, 1)

					processingTick.Stop()

					node.emitReady()
				case <-stop:
					node.logger.Infof("Stopping readyLoop as context was cancelled")
					node.applier.Interrupt()

					return nil
				case nodeID := <-node.transport.Unreachable():
					node.rawNode.ReportUnreachable(nodeID)
				case msgs := <-node.transport.RecvHighPriority():
					err := stepMessages(msgs)
					if err != nil {
						return err
					}

					maybeCreateReady()
				case msgs := <-node.localResponseCh:
					if err := stepResponses(msgs); err != nil {
						return err
					}
				case msgs := <-node.transport.RecvMediumPriority():
					err := stepMessages(msgs)
					if err != nil {
						return err
					}

					maybeCreateReady()
				case msgs := <-node.transport.RecvLowPriority():
					err := stepMessages(msgs)
					if err != nil {
						return err
					}

					maybeCreateReady()
				case p := <-node.proposeCh:
					node.handleProposal(p)
				case cmd := <-node.clusterCommandCh:
					if err := node.executeClusterCommand(cmd); err != nil {
						return err
					}
				case err := <-node.applier.TaskError():
					return fmt.Errorf("task executor error: %w", err)
				}
			}
		}
	}
}

// emitReady hands the next Ready to processReadies. The caller has already
// set readyTerminated. Must be called from the orchestrate goroutine.
func (node *Node) emitReady() {
	rd := node.rawNode.Ready()
	node.readyEntriesInFlight = rd.Entries
	node.readyPersistsCommit = rd.GetCommit() > node.lastReadyCommit || !raft.IsEmptySnap(rd.Snapshot)
	node.lastReadyCommit = max(node.lastReadyCommit, rd.GetCommit(), rd.Snapshot.GetMetadata().GetIndex())
	// A Ready carries every entry RawNode has not handed out yet.
	node.confChangeAwaitingReady = false
	node.readies <- rd
}

// proposeConfChange proposes cc and records that its entry is not yet visible
// to forceRemoveConflict. Must be called from the orchestrate goroutine.
func (node *Node) proposeConfChange(cc raftpb.ConfChangeI) error {
	node.confChangeAwaitingReady = true

	return node.rawNode.ProposeConfChange(cc)
}

func confStateHasMember(cs *raftpb.ConfState, nodeID uint64) bool {
	return slices.Contains(cs.GetVoters(), nodeID) || slices.Contains(cs.GetLearners(), nodeID)
}

func entriesContainConfChange(entries []*raftpb.Entry) bool {
	for _, entry := range entries {
		if entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2 {
			return true
		}
	}

	return false
}

// recordRaftApplied publishes the highest apply cursor acknowledged by
// RawNode. It is intentionally monotonic because response batches can be
// observed together after the FSM has already advanced further.
func (node *Node) recordRaftApplied(index uint64) {
	for {
		current := node.lastRaftApplied.Load()
		if current >= index || node.lastRaftApplied.CompareAndSwap(current, index) {
			return
		}
	}
}

func (node *Node) recordRaftApplyResponse(msg *raftpb.Message) {
	if msg.GetType() != raftpb.MsgStorageApplyResp {
		return
	}
	index := msg.GetIndex()
	if index == 0 && len(msg.GetEntries()) > 0 {
		index = msg.GetEntries()[len(msg.GetEntries())-1].GetIndex()
	}
	if index > 0 {
		node.recordRaftApplied(index)
	}
}

// handleTransferLeader validates preconditions and calls rawNode.TransferLeader.
// Must be called from the orchestrate loop (rawNode is not thread-safe).
func (node *Node) handleTransferLeader(transferee uint64) error {
	status := node.rawNode.Status()

	if status.RaftState != raft.StateLeader {
		return ErrNotLeader
	}

	prog, ok := status.Progress[transferee]
	if !ok {
		return ErrUnknownTransferee
	}

	if prog.IsLearner {
		return ErrLearnerNotEligible
	}

	node.rawNode.TransferLeader(transferee)

	return nil
}

// TransferLeader initiates a leadership transfer to the given node.
// It dispatches the request to the orchestrate loop (since rawNode is not thread-safe)
// and then polls lastSoftState to confirm the leader has changed.
func (node *Node) TransferLeader(ctx context.Context, transferee uint64) error {
	// No-op if transferee is this node and we're already leader
	if transferee == node.config.NodeID && node.IsLeader() {
		return nil
	}

	err := node.execClusterCommand(ctx, false, func() error {
		return node.handleTransferLeader(transferee)
	})
	if err != nil {
		return err
	}

	// Poll lastSoftState to confirm the leader has changed
	timeout := max(time.Duration(2*node.config.ElectionTick)*node.config.TickInterval, 2*time.Second)

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()

	for {
		select {
		case <-deadline.C:
			return ErrTransferLeaderTimeout
		case <-poll.C:
			ss := node.lastSoftState.Load()
			if ss != nil && ss.Lead == transferee {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Propose implements the Proposer interface.
//
// Increment is performed BEFORE the channel send to prevent a race with
// finishReady's Advance: after the proposeCh rendezvous, the readyLoop can
// commit the entry and call Advance(lastCommitted+1) before the caller's
// goroutine resumes. If Increment ran after the send, both Advance and
// Increment would advance the tracker for the same entry, causing a permanent
// +1 inflation that shifts preload boundaries.
//
// The send blocks until either the proposeCh has capacity or the context is
// cancelled. This applies natural backpressure when the pipeline is full
// instead of failing fast.
const proposeTimeout = 10 * time.Millisecond

func (node *Node) Propose(ctx context.Context, proposal *Proposal) (*futures.Future[state.ApplyResult], error) {
	node.proposalAdmissionMu.Lock()
	defer node.proposalAdmissionMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := node.terminalError(); err != nil {
		return nil, err
	}
	if node.fsm != nil {
		if released := node.fsm.DrainReleaseIndex(); released > node.drainReleaseSeen {
			node.drainReleaseSeen = released
			node.drainGeneration++
			node.drainOutstanding = 0
		}
	}
	if !proposal.drainMarker && !proposal.releaseMarker && !proposal.membershipBarrier {
		var drainIndex uint64
		if node.fsm != nil {
			_, drainIndex = node.fsm.Drain()
		}
		if drainIndex != 0 || node.drainOutstanding != 0 {
			return nil, domain.ErrMaintenanceMode
		}
	}

	// Evaluate the authoritative policy gate while proposalAdmissionMu and the
	// IndexTracker guard are held by the caller. A rejected proposal therefore
	// never consumes a predicted Raft index and can never leave a hole for the
	// proposals already queued behind it. Policy-changing proposals use the
	// same canonical runner, so this is also their serialization point.
	if node.proposalAdmission != nil {
		if err := node.proposalAdmission(ctx, proposal); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Create a separate future for Machine results.
	// The proposal's embedded Future is for Raft consensus (resolved by rawNode.Propose).
	// The fsmFuture is for Machine processing (resolved when entry is applied).
	fsmFuture := futures.New[state.ApplyResult]()

	// Tag the future with the term observed by this goroutine. lastObservedTerm
	// lags the actual rawNode term (it is updated only in processReady), so the
	// captured value is a lower bound on the real proposal term. The lower
	// bound is safe: FailFuturesBelowTerm only fires once a strictly higher
	// term has been APPLIED locally, which is unambiguous evidence the
	// proposal was truncated.
	proposalTerm := node.lastObservedTerm.Load()
	if proposal.drainMarker {
		generation := node.drainGeneration
		node.applier.StoreFutureWithDrop(proposal.commandID, proposalTerm, fsmFuture, func() { node.releaseDroppedDrain(generation) })
	} else {
		node.applier.StoreFuture(proposal.commandID, proposalTerm, fsmFuture)
	}

	// Pre-increment before the channel send. All callers hold the tracker's
	// mutex, so this is serialized with other proposals and with Decrement.
	node.indexTracker.Increment(1)

	// Bound only the queue wait. The store-backed admission check above may
	// outlast this budget; caller cancellation is checked after it returns.
	enqueueCtx, cancel := context.WithTimeout(ctx, proposeTimeout)
	defer cancel()
	select {
	case node.proposeCh <- proposal:
		if proposal.drainMarker {
			node.drainOutstanding++
		}

		return fsmFuture, nil
	case <-enqueueCtx.Done():
		// Roll back the pre-increment. Use RollbackIncrement (no mutex)
		// because the caller already holds the tracker lock.
		node.indexTracker.RollbackIncrement(1)
		node.applier.DeleteFuture(proposal.commandID)

		return nil, enqueueCtx.Err()
	}
}

// rejectQueuedProposal resolves a proposal drained during terminal shutdown.
// Normal capability rejection happens before index reservation in Propose and
// never reaches the queue.
func (node *Node) rejectQueuedProposal(proposal *Proposal, err error) {
	node.indexTracker.Decrement(1)
	node.applier.ResolveDroppedFuture(proposal.commandID, err)
	proposal.Resolve(nil, err)
}

// releaseDroppedDrain runs only when a marker was rejected before append or
// definitively truncated by a later term. A lost response is not evidence
// that the cutoff was not committed, so it retains its slot.
func (node *Node) releaseDroppedDrain(generation uint64) {
	node.proposalAdmissionMu.Lock()
	defer node.proposalAdmissionMu.Unlock()
	if generation == node.drainGeneration && node.drainOutstanding > 0 {
		node.drainOutstanding--
	}
}

// handleProposal sends a proposal to rawNode and rolls back the IndexTracker
// if Raft drops the proposal (e.g. the node is no longer leader).
// Must be called from the readyLoop goroutine.
func (node *Node) handleProposal(p *Proposal) {
	var err error
	if p.expectedTerm != 0 {
		status := node.rawNode.Status()
		if status.GetTerm() != p.expectedTerm || status.RaftState != raft.StateLeader {
			err = ErrLeadershipLost
		}
	}
	if err == nil {
		err = node.rawNode.Propose(p.data)
	}
	if err != nil {
		// The IndexTracker was optimistically incremented in Propose().
		// Since Raft rejected this proposal, no log entry was created—
		// decrement to keep the tracker accurate.
		prev := node.indexTracker.Next()
		node.indexTracker.Decrement(1)
		node.logger.WithFields(map[string]any{
			"error":         err,
			"trackerBefore": prev,
			"trackerAfter":  node.indexTracker.Next(),
		}).Errorf("Proposal dropped, IndexTracker decremented")

		// The FSM future stored at Propose time would otherwise leak until
		// a later term advance reclaims it via FailFuturesBelowTerm. Resolve
		// it immediately so the caller's fsmFuture.Wait() unblocks with the
		// drop error.
		node.applier.ResolveDroppedFuture(p.commandID, err)
	}
	p.Resolve(nil, err)
}

// IndexTracker returns the shared index tracker for accurate Raft index prediction.
func (node *Node) IndexTracker() *IndexTracker {
	return node.indexTracker
}

// InitialIndex returns the next Raft index at node creation time.
//
// Deprecated: use IndexTracker().Next() instead.
func (node *Node) InitialIndex() uint64 {
	return initialIndex(node.wal)
}

// initialIndex computes the first index that will be assigned by Raft.
func initialIndex(w wal.WAL) uint64 {
	ret, err := w.LastIndex()
	if err != nil {
		panic(err)
	}

	return ret + 1
}

func (node *Node) IsLeader() bool {
	lastSoftState := node.lastSoftState.Load()
	if lastSoftState == nil {
		return false
	}

	return lastSoftState.RaftState == raft.StateLeader
}

func (node *Node) GetLeader() uint64 {
	lastSoftState := node.lastSoftState.Load()
	if lastSoftState == nil {
		return 0
	}

	return lastSoftState.Lead
}

// GetNodeID returns the ID of this node.
func (node *Node) GetNodeID() uint64 {
	return node.config.NodeID
}

// MemberIDs returns every node in the committed Raft configuration. Joint
// consensus keeps outgoing voters and learners-next active until the transition
// finishes, so they remain members for health polling as well.
func (node *Node) MemberIDs() []uint64 {
	confState := node.confState.Load()
	if confState == nil {
		return nil
	}

	members := make(map[uint64]struct{})
	for _, ids := range [][]uint64{
		confState.GetVoters(),
		confState.GetLearners(),
		confState.GetVotersOutgoing(),
		confState.GetLearnersNext(),
	} {
		for _, id := range ids {
			members[id] = struct{}{}
		}
	}

	ids := make([]uint64, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	return ids
}

// CapabilityMembers returns a lock-consistent membership evidence snapshot for
// admission. Missing durable rows are represented as unreachable members so
// activation cannot proceed on an incomplete directory.
func (node *Node) CapabilityMembers() []capabilities.Member {
	confState := node.confState.Load()
	if confState == nil {
		return nil
	}
	addresses := node.membership.PeerAddresses()
	roles := capabilityMemberRoles(confState)
	result := make([]capabilities.Member, 0, len(roles))
	for id, role := range roles {
		peer, ok := addresses[id]
		member := capabilities.Member{NodeID: id, Role: role, Reachable: ok && peer.RaftAddress != "" && peer.ServiceAddress != ""}
		if ok {
			member.InstanceID = peer.InstanceID
			member.Capabilities = make([]capabilities.CapabilityID, len(peer.Capabilities))
			for i, capabilityID := range peer.Capabilities {
				member.Capabilities[i] = capabilities.CapabilityID(capabilityID)
			}
		}
		result = append(result, member)
	}
	slices.SortFunc(result, func(a, b capabilities.Member) int {
		if a.NodeID < b.NodeID {
			return -1
		}
		if a.NodeID > b.NodeID {
			return 1
		}

		return 0
	})

	return result
}

func capabilityMemberRoles(confState *raftpb.ConfState) map[uint64]capabilities.MemberRole {
	roles := make(map[uint64]capabilities.MemberRole)
	for _, ids := range [][]uint64{
		confState.GetVoters(),
		confState.GetVotersOutgoing(),
	} {
		for _, id := range ids {
			roles[id] = capabilities.Voter
		}
	}
	for _, ids := range [][]uint64{
		confState.GetLearners(),
		confState.GetLearnersNext(),
	} {
		for _, id := range ids {
			roles[id] = capabilities.Learner
		}
	}

	return roles
}

// Logger returns the node's logger.
func (node *Node) Logger() logging.Logger {
	return node.logger
}

// isLeaderReady reports, without blocking, whether the current readiness
// generation has completed. Work on the orchestrate loop uses it to skip
// store-dependent steps until the FSM has caught up.
func (node *Node) isLeaderReady() bool {
	generation := node.leaderReady.Load()
	if generation == nil {
		return true
	}

	select {
	case <-generation.ready:
		return true
	default:
		return false
	}
}

// WaitLeaderReady blocks until the leader's FSM has caught up after a
// leadership transition. During steady-state the channel is already
// closed, so this returns immediately.
func (node *Node) WaitLeaderReady(ctx context.Context) error {
	generation := node.leaderReady.Load()
	if generation == nil {
		return nil
	}

	select {
	case <-generation.ready:
		return nil
	case <-generation.lost:
		return ErrNotLeader
	case <-ctx.Done():
		return ctx.Err()
	}
}

// LastPersistedIndex returns the FSM's last persisted Raft index.
func (node *Node) LastPersistedIndex() uint64 {
	return node.fsm.LastPersistedIndex()
}

// GetConfiguredPeers returns the leader's configured members with their
// registered addresses and identities. The Raft Status and the membership
// address cache are captured atomically under the membership read lock: while
// the lock is held, a concurrent Rehydrate / OnSnapshotInstalled cannot
// swap the cache, so rawNode.Status() (safe on the orchestrate goroutine) and
// the address lookup observe the same consistent snapshot. Followers return an
// empty list, as they do not expose the leader's progress view.
func (node *Node) GetConfiguredPeers(ctx context.Context) ([]Peer, error) {
	var peers []Peer

	err := node.execClusterCommand(ctx, false, func() error {
		return node.membership.WithPeerAddresses(func(addresses map[uint64]membership.ConfChangeContext) error {
			status := node.rawNode.Status()
			if status.RaftState != raft.StateLeader {
				return nil
			}

			peers = make([]Peer, 0, len(status.Progress))
			for nodeID := range status.Progress {
				address, ok := addresses[nodeID]
				if !ok {
					return fmt.Errorf("invariant: cluster member %d has no membership row", nodeID)
				}
				if err := membership.ValidateInstanceID(address.InstanceID); err != nil {
					return fmt.Errorf("invariant: cluster member %d has invalid identity: %w", nodeID, err)
				}

				peers = append(peers, Peer{
					ID:             nodeID,
					Address:        address.RaftAddress,
					ServiceAddress: address.ServiceAddress,
					InstanceID:     bytes.Clone(address.InstanceID),
					Capabilities:   append([]uint32(nil), address.Capabilities...),
				})
			}

			return nil
		})
	})
	if err != nil {
		return nil, err
	}

	return peers, nil
}

// GetClusterState returns the current state of the Raft cluster.
// The rawNode.Status() call is dispatched to the orchestrate goroutine
// because rawNode is not thread-safe. lastPersistedIndex is sampled in the
// SAME closure to eliminate the OUTER temporal race: without it, status was
// captured on the orchestrate goroutine and LastPersistedIndex was loaded
// much later on the caller goroutine, with arbitrary cross-goroutine work
// (further Ready cycles, commits) interleaving — leading to a larger skew
// between the two reported cursors.
//
// Under AsyncStorageWrites the two cursors are close but still advance on
// distinct goroutines: `status.Applied` is bumped when the orchestrate
// goroutine Step()s a MsgStorageApplyResp; `LastPersistedIndex` is bumped
// by Machine.publishApplied inside runCommitter's CommitPreparedBatch call,
// just before the response that carries that index is emitted on the sink.
// Ordering is publishApplied(I) → response send → orchestrate Step →
// rawNode.Applied = I. So this closure can run in the window between the
// FSM publish and the raft-side Step and observe lpi = I, Applied = I-1
// — but the reverse (Applied ahead of persisted) no longer happens.
func (node *Node) GetClusterState(ctx context.Context) (*clusterpb.ClusterState, error) {
	var (
		status             raft.Status
		lastPersistedIndex uint64
	)

	err := node.execClusterCommand(ctx, false, func() error {
		status = node.rawNode.Status()
		lastPersistedIndex = node.fsm.LastPersistedIndex()

		return nil
	})
	if err != nil {
		return nil, err
	}

	// Get leader
	leaderID := status.Lead

	stateStr := strings.TrimPrefix(status.RaftState.String(), "State")

	// Build progress information map and nodes list only if this node is the leader
	var nodes []*clusterpb.NodeInfo

	progress := make(map[uint64]*clusterpb.ProgressInfo)

	if status.RaftState == raft.StateLeader {
		// Build progress information map first
		for id, prog := range status.Progress {
			// Convert StateType to string
			stateStr := "Unknown"

			switch prog.State {
			case tracker.StateProbe:
				stateStr = "Probe"
			case tracker.StateReplicate:
				stateStr = "Replicate"
			case tracker.StateSnapshot:
				stateStr = "Snapshot"
			}

			progress[id] = &clusterpb.ProgressInfo{
				Match:            prog.Match,
				Next:             prog.Next,
				State:            stateStr,
				PendingSnapshot:  prog.PendingSnapshot,
				RecentActive:     prog.RecentActive,
				MsgAppFlowPaused: prog.MsgAppFlowPaused,
				IsPaused:         prog.IsPaused(),
				IsLearner:        prog.IsLearner,
			}
		}

		// Build nodes list with progress information
		nodes = make([]*clusterpb.NodeInfo, 0, len(status.Progress))
		for id, prog := range status.Progress {
			suffrage := "Voter"
			if prog.IsLearner {
				suffrage = "Learner"
			}

			nodeInfo := &clusterpb.NodeInfo{
				Id:       id,
				Suffrage: suffrage,
			}

			if progressInfo, ok := progress[id]; ok {
				nodeInfo.Progress = progressInfo
			}

			nodes = append(nodes, nodeInfo)
		}
	}

	// Get HardState for Term, Commit, Vote
	hardState, _, err := node.wal.InitialState()
	if err != nil {
		return nil, fmt.Errorf("getting initial state: %w", err)
	}

	// Get last index from storage
	lastIndex, err := node.wal.LastIndex()
	if err != nil {
		return nil, fmt.Errorf("getting last index: %w", err)
	}

	// Build complete Raft status.
	//
	// `Applied` is the Raft-layer cursor: bumped when the orchestrate
	// goroutine Step()s the MsgStorageApplyResp for the batch (fired from
	// runCommitter after CommitPreparedBatch succeeds).
	// `LastPersistedIndex` is the durable FSM-side cursor: bumped by
	// Machine.publishApplied inside CommitPreparedBatch, immediately after
	// pb.batch.Commit() returns and before runCommitter emits the response.
	//
	// Under AsyncStorageWrites both are downstream of the same
	// CommitPreparedBatch call and advance in tight lockstep: `Applied`
	// arrives a channel-hop + orchestrate Step after `LastPersistedIndex`,
	// never before. So `LastPersistedIndex >= Applied` in this snapshot.
	//
	// Anything that reads from Pebble (stale-consistency GetAccount, test
	// oracles, cross-node identity comparisons) SHOULD still gate on
	// LastPersistedIndex — it is the durable-in-Pebble contract by name,
	// which is what those readers actually need. Gating on Applied works
	// too now, but couples the reader to a Raft-consensus cursor when the
	// semantic they want is "is Pebble caught up".
	raftStatus := &clusterpb.RaftStatus{
		State:              stateStr,
		Term:               hardState.GetTerm(),
		Leader:             leaderID,
		Applied:            status.Applied,
		Commit:             hardState.GetCommit(),
		LastIndex:          lastIndex,
		Vote:               hardState.GetVote(),
		Progress:           progress,
		LastPersistedIndex: lastPersistedIndex,
	}

	clusterState := &clusterpb.ClusterState{
		State:      stateStr,
		Leader:     leaderID,
		Nodes:      nodes,
		LocalNode:  node.config.NodeID,
		RaftStatus: raftStatus,
	}

	// Populate local sync progress
	clusterState.SyncProgress = &clusterpb.SyncProgress{
		Status: node.applier.StatusString(),
	}
	if sp := node.applier.GetSyncProgress(); sp != nil {
		clusterState.SyncProgress.BytesReceived = sp.BytesReceived()
		clusterState.SyncProgress.BytesTotal = sp.BytesTotal()
	}

	return clusterState, nil
}

// IsHealthy returns true if the rawNode is connected to the cluster (leader or follower).
func (node *Node) IsHealthy() bool {
	ss := node.lastSoftState.Load()
	if ss == nil {
		return false
	}
	// Node is healthy if it's a leader or follower
	return ss.RaftState == raft.StateLeader || ss.RaftState == raft.StateFollower
}

// IsStarted returns true once the rawNode loop has produced a soft state,
// regardless of the current Raft role (PreCandidate, Candidate, Follower,
// Leader). It is a weaker liveness signal than IsHealthy and is intended for
// the StatefulSet readiness gate: a node that has started its Raft loop is
// ready to participate in elections and accept peer traffic, even when quorum
// is not yet established. Decoupling the StatefulSet OrderedReady gate from
// quorum availability is what prevents the cold-start deadlock where pod-0
// blocks indefinitely waiting for a leader that cannot be elected until
// pod-1 and pod-2 are launched.
func (node *Node) IsStarted() bool {
	return node.lastSoftState.Load() != nil
}

// pickBestTransferee selects the follower with the highest Match index (most synchronized).
// Must be dispatched via execClusterCommand because rawNode is not thread-safe.
func (node *Node) pickBestTransferee(ctx context.Context) (uint64, error) {
	var best uint64

	err := node.execClusterCommand(ctx, false, func() error {
		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}

		var bestMatch uint64

		for id, prog := range status.Progress {
			if id == node.config.NodeID {
				continue
			}
			// Skip learner nodes – they cannot become leader
			if prog.IsLearner {
				continue
			}

			if prog.Match > bestMatch {
				bestMatch = prog.Match
				best = id
			}
		}

		return nil
	})

	return best, err
}

// tryTransferLeadershipBeforeShutdown attempts a best-effort leadership transfer
// before shutting down. If the transfer fails for any reason, the shutdown continues
// normally and the cluster will elect a new leader via the standard election mechanism.
func (node *Node) tryTransferLeadershipBeforeShutdown(ctx context.Context) {
	transferee, err := node.pickBestTransferee(ctx)
	if err != nil || transferee == 0 {
		node.logger.Infof("No eligible transferee, skipping pre-shutdown leadership transfer")

		return
	}

	node.logger.WithFields(map[string]any{"transferee": transferee}).
		Infof("Attempting leadership transfer before shutdown")

	if err := node.TransferLeader(ctx, transferee); err != nil {
		node.logger.WithFields(map[string]any{"error": err}).
			Errorf("Pre-shutdown leadership transfer failed, proceeding with normal shutdown")

		return
	}

	node.logger.Infof("Leadership transferred successfully before shutdown")
}

// Stop requests task shutdown after a best-effort leadership transfer. The
// context bounds transfer and waiting, but cannot abandon the shutdown request.
// A nil result means Run has joined its tasks and leader-ready callback and
// stopped FSM background work.
func (node *Node) Stop(ctx context.Context) error {
	node.logger.Infof("Stopping node")

	// If Run has already exited, skip the leadership transfer and stop request.
	select {
	case <-node.runDone:
		node.logger.Infof("Run already exited, nothing to stop")

		return nil
	default:
	}

	if node.IsLeader() {
		node.tryTransferLeadershipBeforeShutdown(ctx)
	}

	// Publish a persistent request even if the caller's deadline expired during
	// transfer or Run has not reached its outer select yet. Run owns task stop
	// and drain; cancelling its context is not a substitute for this signal.
	node.stopOnce.Do(func() { close(node.stopChannel) })

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-node.runDone:
		return nil
	}
}

// SetObserver sets the observer that receives events emitted by the node.
func (node *Node) SetObserver(obs *Observer) {
	node.observer = obs
}

// proposeConfChangeAndWait proposes a ConfChange via the orchestrate loop and
// waits for its durable commit notification. The caller owns one pending waiter
// for the entire logical operation. Returns (index, true, nil) on notification,
// (0, false, nil) when the retry timer expires before notification, or
// (0, false, err) on error.
// The proposeFn is dispatched via execClusterCommand (rawNode is not thread-safe).
func (node *Node) proposeConfChangeAndWait(
	ctx context.Context,
	proposalID string,
	pending *pendingConfChange,
	proposeFn func() error,
	timeout time.Duration,
) (uint64, bool, error) {
	err := node.execClusterCommand(ctx, false, func() error {
		current, ok := node.pendingConfChanges.Load(proposalID)
		if !ok {
			// finishReady consumed this operation's waiter at commit. A retry
			// queued during WAL persistence must await that same future rather
			// than revalidate or propose the already-committed change.
			return nil
		}
		if current != pending {
			return fmt.Errorf("invariant: ConfChange proposal %q has a different waiter", proposalID)
		}

		return proposeFn()
	})
	if err != nil {
		return 0, false, err
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	committedIndex, err := pending.future.Wait(timeoutCtx)
	if err != nil {
		// A timeout permits another attempt, which rechecks on the orchestrator
		// whether this operation already committed before proposing again.
		if timeoutCtx.Err() != nil && ctx.Err() == nil {
			return 0, false, nil
		}

		return 0, false, err
	}

	return committedIndex, true, nil
}

// retryConfChange acquires confChangeMu and retries a ConfChange proposal until
// it commits or the context is cancelled. etcd/raft silently drops ConfChange
// proposals when another is pending; this method handles that transparently.
//
// Proposals wait for leader readiness first: the removed-member registry and
// instance identities checked before proposing live in the store, and a leader
// elected while its store is behind its Raft log (see shouldTickRaft) restores
// them only once its FSM has caught up. ForceRemoveNode does not pass through
// here and keeps working without a quorum: it cancels the change in progress
// with membership.ErrConfChangePreempted instead of waiting for its commit. The
// preempted entry stays in the log and may commit as soon as force removal
// shrinks the voter set; ForceRemoveNode refuses to remove a node that such an
// entry would add or promote.
//
// Every successful return is gated on the correlated entry's durable local FSM
// application while confChangeMu is still held. The future in finishReady
// resolves after the ConfState WAL update but before the async applier has
// processed the entry, so commit alone is not a sufficient response boundary.
// With no hook, retryConfChange supplies the common applied-index barrier used
// by addition and promotion. A postApplyFn replaces that default and must
// establish at least the same barrier before any operation-specific checks;
// RemoveNode does so while also verifying the RemovedMemberEntry tombstone
// before a racing JoinAsLearner's blacklist re-check runs (EN-1045).
func (node *Node) retryConfChange(
	ctx context.Context,
	proposalID string,
	nodeID uint64,
	name string,
	expectedTypes []raftpb.ConfChangeType,
	proposeFn func() error,
	postApplyFn func(ctx context.Context, committedIndex uint64) error,
) error {
	return node.retryConfChangeThen(ctx, proposalID, nodeID, name, expectedTypes, proposeFn, postApplyFn, nil)
}

// retryConfChangeThen is retryConfChange with an onAbsent hook. When proposeFn
// returns ErrNodeNotInCluster, a non-nil onAbsent replaces that error and runs
// while confChangeMu is still held.
func (node *Node) retryConfChangeThen(
	ctx context.Context,
	proposalID string,
	nodeID uint64,
	name string,
	expectedTypes []raftpb.ConfChangeType,
	proposeFn func() error,
	postApplyFn func(ctx context.Context, committedIndex uint64) error,
	onAbsent func(ctx context.Context) error,
) error {
	if err := node.WaitLeaderReady(ctx); err != nil {
		return err
	}

	// The change cannot commit without a quorum, so ForceRemoveNode may cancel
	// it to restore one; see membership.Coordinator.
	callerCtx := ctx
	ctx, unlock := node.confChangeMu.LockPreemptible(callerCtx)
	defer unlock()

	err := node.retryConfChangeLocked(ctx, proposalID, nodeID, name, expectedTypes, proposeFn, postApplyFn)
	if onAbsent != nil && errors.Is(err, ErrNodeNotInCluster) {
		err = onAbsent(ctx)
	}
	if err != nil && callerCtx.Err() == nil && errors.Is(context.Cause(ctx), membership.ErrConfChangePreempted) {
		return fmt.Errorf("%s: %w: %w", name, membership.ErrConfChangePreempted, err)
	}

	return err
}

// retryConfChangeLocked runs the retryConfChange proposal loop while the caller
// holds confChangeMu.
func (node *Node) retryConfChangeLocked(
	ctx context.Context,
	proposalID string,
	nodeID uint64,
	name string,
	expectedTypes []raftpb.ConfChangeType,
	proposeFn func() error,
	postApplyFn func(ctx context.Context, committedIndex uint64) error,
) error {
	// The timer retries proposals that Raft may have dropped, not the logical
	// operation. Keep its waiter even after finishReady consumes the map entry
	// and while WAL persistence still delays resolution of the original future.
	pending := &pendingConfChange{
		nodeID:        nodeID,
		expectedTypes: append([]raftpb.ConfChangeType(nil), expectedTypes...),
		future:        futures.New[uint64](),
	}
	node.pendingConfChanges.Store(proposalID, pending)
	defer node.pendingConfChanges.CompareAndDelete(proposalID, pending)

	retryInterval := max(node.config.TickInterval*time.Duration(node.config.HeartbeatTick)*3, 500*time.Millisecond)

	for {
		committedIndex, committed, err := node.proposeConfChangeAndWait(
			ctx,
			proposalID,
			pending,
			proposeFn,
			retryInterval,
		)
		if err != nil {
			return err
		}

		if committed {
			return node.completeCommittedConfChange(ctx, committedIndex, postApplyFn)
		}

		node.logger.WithFields(map[string]any{
			"nodeID": nodeID,
		}).Infof("%s: retrying (previous proposal likely dropped due to pending ConfChange)", name)
	}
}

// completeCommittedConfChange establishes the common success boundary for
// normal membership changes. A nil operation-specific hook waits for the
// correlated Raft index to be durable in the local FSM. A hook replaces that
// default because removal needs to wrap post-commit wait failures and verify its
// tombstone. A cancelled wait returns an error even though the ConfChange is
// already committed and may apply later.
func (node *Node) completeCommittedConfChange(
	ctx context.Context,
	committedIndex uint64,
	postApplyFn func(ctx context.Context, committedIndex uint64) error,
) error {
	if postApplyFn != nil {
		return postApplyFn(ctx, committedIndex)
	}

	return node.fsm.WaitForApplied(ctx, committedIndex)
}

// existingLearnerAction is the decision AddLearner takes when the leader
// already tracks the joining nodeID in its raft Progress.
type existingLearnerAction int

const (
	// existingLearnerStaleProgress: the leader has already replicated log
	// entries to this node (Match > 0) AND the caller is either a fresh-WAL
	// JoinAsLearner or an administrative AddLearner with a different identity.
	// Neither can own the replication progress associated with the existing
	// member. Reject before replacing its identity or resuming replication.
	existingLearnerStaleProgress existingLearnerAction = iota
	// existingLearnerAlreadyInCluster: an idempotent join — nothing to do.
	// Covers a matching stored identity with no replicated progress, and an
	// administrative AddLearner retry for the same active member identity.
	existingLearnerAlreadyInCluster
	// existingLearnerNeedsRefresh: Match == 0 but the stored instance_id
	// differs from the caller's — refresh the peer row via
	// ConfChangeUpdateNode. This is safe only before any entry was replicated.
	existingLearnerNeedsRefresh
)

// classifyExistingLearner decides what AddLearner must do when the leader's
// Progress already carries the joining nodeID (EN-1436).
//
// JoinAsLearner is a pod booting with a fresh, empty WAL: if the leader has
// already replicated to this nodeID (Match > 0), the next MsgApp would drive
// "tocommit out of range", so we reject and point the operator at remove-node
// --force. The Match > 0 check precedes the identity comparison so it fires on
// BOTH the identical-identity rejoin and the fresh-identity (WAL-wiped) rejoin.
//
// Administrative calls also carry the target's identity. A retry with the
// same active identity remains idempotent; a different active identity is
// rejected as stale progress because rewriting that row would attach a fresh
// process to replication state it does not own.
func classifyExistingLearner(match uint64, existingInstanceID, incomingInstanceID []byte, bootJoin bool) existingLearnerAction {
	if match > 0 && (bootJoin || !bytes.Equal(existingInstanceID, incomingInstanceID)) {
		return existingLearnerStaleProgress
	}

	if !bytes.Equal(existingInstanceID, incomingInstanceID) {
		return existingLearnerNeedsRefresh
	}

	return existingLearnerAlreadyInCluster
}

// AddLearner proposes adding a non-voting learner node to the Raft cluster.
// The call blocks until the ConfChange is committed through Raft consensus and
// the correlated entry is durably applied to the local FSM.
// instanceID is the target's required 16-byte persisted identity. It travels
// in the marshaled ConfChangeContext so every node's FSM apply lands the same
// PeerAddress row (EN-1045).
//
// When the peer already exists in Raft with Match == 0 and the supplied
// identity differs, this method proposes ConfChangeUpdateNode. Once any log
// entry has been replicated, an identity change is rejected as stale state.
//
// EN-1436: the separate JoinAsLearner bootstrap path rejects any non-zero
// Progress.Match, even for the same identity, because its caller has an empty
// WAL. Administrative AddLearner retries with the same active identity instead
// return ErrNodeAlreadyInCluster. Both paths require a 16-byte instanceID;
// the explicit call path selects the admission semantics.
//
// Must be called on the leader.
// AddLearner proposes a learner registration carrying the caller's capability
// proof. The proof is persisted with the peer identity and is required by the
// active capability policy.
func (node *Node) AddLearner(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	return node.addLearnerWithCapabilities(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs, false)
}

// WithStableDrainMembership serializes a drain capability preflight and its
// marker with external Raft membership changes. The callback must not call a
// membership operation, which would acquire confChangeMu again.
//
// The barrier below and the callback's preflight can wait as long as a quorum
// loss, so ForceRemoveNode may preempt them: fn runs under a context it
// cancels. fn passes lock to BeginDrain or EndDrain, which call Submit right
// before proposing the marker and Release once it is queued. From then on
// the queued marker fences consensus-based membership changes
// (drainActiveOrPending), so the marker's consensus wait does not block
// ForceRemoveNode when the quorum is lost. When Submit fails, the marker is
// not proposed.
func (node *Node) WithStableDrainMembership(ctx context.Context, fn func(ctx context.Context, lock *membership.SubmitLock) error) error {
	lock, err := node.confChangeMu.LockPreemptibleUntilSubmit(ctx)
	if err != nil {
		return err
	}
	defer lock.Close()
	holderCtx := lock.Context()
	if err := holderCtx.Err(); err != nil {
		return membership.PreemptionError(ctx, holderCtx, err)
	}
	// A caller can cancel after a ConfChange was accepted but before it
	// applied, releasing confChangeMu. This ordered empty entry settles any
	// such earlier change before the capability snapshot is taken.
	if err := node.waitForPriorMembership(holderCtx); err != nil {
		return membership.PreemptionError(ctx, holderCtx, err)
	}

	if err := fn(holderCtx, lock); err != nil {
		return membership.PreemptionError(ctx, holderCtx, err)
	}

	return nil
}

// MembershipCoordinator returns the shared guard for membership changes and
// capability policy activation.
func (node *Node) MembershipCoordinator() *membership.Coordinator {
	return &node.confChangeMu
}

// JoinAsLearner is the bootstrap admission path for a process with an empty
// WAL. It deliberately keeps EN-1436's stricter stale-progress handling
// separate from administrative AddLearner retries and carries the joining
// node's capability evidence.
func (node *Node) JoinAsLearner(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	return node.addLearnerWithCapabilities(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs, true)
}

// RefreshMembership proposes a committed UpdateNode for an existing member.
// Unlike JoinAsLearner, this path is used by a node with an already populated
// WAL after a normal restart. It requires the same persisted instance identity
// and replaces the committed endpoint/capability evidence through Raft.
// Must be called on the leader.
func (node *Node) RefreshMembership(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	if err := membership.ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("invalid member identity: %w", err)
	}
	proposalID := uuid.NewString()
	ccCtx, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{
		RaftAddress:    raftAddr,
		ServiceAddress: serviceAddr,
		InstanceID:     instanceID,
		Capabilities:   append([]uint32(nil), capabilityIDs...),
		ProposalID:     proposalID,
	})
	if err != nil {
		return fmt.Errorf("marshaling membership refresh context: %w", err)
	}

	return node.retryConfChange(ctx, proposalID, nodeID, "RefreshMembership", []raftpb.ConfChangeType{
		raftpb.ConfChangeUpdateNode,
	}, func() error {
		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}

		if _, ok := status.Progress[nodeID]; !ok {
			return ErrNodeNotInCluster
		}

		existing, ok := node.membership.GetInstanceID(nodeID)
		if !ok {
			return fmt.Errorf("member %d has no persisted identity", nodeID)
		}
		if err := membership.ValidateInstanceID(existing); err != nil {
			return fmt.Errorf("member %d has invalid persisted identity: %w", nodeID, err)
		}
		if !bytes.Equal(existing, instanceID) {
			return fmt.Errorf("member %d identity does not match the active incarnation", nodeID)
		}

		if err := node.membership.ValidateTransitionEvidence(&membership.ConfChangeContext{
			RaftAddress:    raftAddr,
			ServiceAddress: serviceAddr,
			InstanceID:     instanceID,
			Capabilities:   capabilityIDs,
		}); err != nil {
			return err
		}

		if node.isRemovalPending(nodeID, instanceID) {
			return ErrNodeRemoved
		}
		removed, checkErr := node.membership.IsRemoved(nodeID, instanceID)
		if checkErr != nil {
			return fmt.Errorf("checking removed-member registry for %d: %w", nodeID, checkErr)
		}
		if removed {
			return ErrNodeRemoved
		}

		return node.proposeConfChange(&raftpb.ConfChangeV2{
			Changes: []*raftpb.ConfChangeSingle{{
				Type:   new(raftpb.ConfChangeUpdateNode),
				NodeId: new(nodeID),
			}},
			Context: ccCtx,
		})
	}, nil)
}

// RefreshSelfMembership commits the leader's own support before activation,
// including on a single-member restart with no remote refresh endpoint.
func (node *Node) RefreshSelfMembership(ctx context.Context, capabilityIDs []uint32) error {
	current := node.membership.PeerAddresses()[node.config.NodeID]
	if bytes.Equal(current.InstanceID, node.config.InstanceID) && slices.Equal(current.Capabilities, capabilityIDs) {
		return nil
	}

	return node.RefreshMembership(ctx, node.config.NodeID, node.config.AdvertiseAddr, node.config.ServiceAdvertiseAddr, node.config.InstanceID, capabilityIDs)
}

// SetCapabilityGate updates the leader-side membership admission gate from a
// committed ClusterPolicy projection.
func (node *Node) SetCapabilityGate(required []uint32) error {
	return node.membership.SetCapabilityGate(required)
}

// addLearner is kept as a compatibility shim for package-local tests and
// callers that exercise the pre-evidence admission path directly.
func (node *Node) addLearner(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, bootJoin bool) error {
	return node.addLearnerWithCapabilities(ctx, nodeID, raftAddr, serviceAddr, instanceID, nil, bootJoin)
}

func (node *Node) addLearnerWithCapabilities(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32, bootJoin bool) error {
	if err := membership.ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("invalid learner identity: %w", err)
	}
	proposalID := uuid.NewString()
	ccCtx, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{
		RaftAddress:    raftAddr,
		ServiceAddress: serviceAddr,
		InstanceID:     instanceID,
		Capabilities:   append([]uint32(nil), capabilityIDs...),
		ProposalID:     proposalID,
	})
	if err != nil {
		return fmt.Errorf("marshaling conf change context: %w", err)
	}

	return node.retryConfChange(ctx, proposalID, nodeID, "AddLearner", []raftpb.ConfChangeType{
		raftpb.ConfChangeAddLearnerNode,
		raftpb.ConfChangeUpdateNode,
	}, func() error {
		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		// Revalidate immediately before RawNode.Propose: policy activation may
		// have changed while the request waited for the serialized ConfChange
		// boundary.
		if err := node.membership.ValidateTransitionEvidence(&membership.ConfChangeContext{
			RaftAddress:    raftAddr,
			ServiceAddress: serviceAddr,
			InstanceID:     instanceID,
			Capabilities:   capabilityIDs,
		}); err != nil {
			return err
		}

		// EN-1045 defense against a race between JoinAsLearner admission
		// (Pebble IsRemoved check) and RemoveNode commit: re-check the
		// blacklist here, inside the confChangeMu-serialized path. Any
		// prior RemoveNode has fully applied by now (retryConfChange
		// waits for commit and records an admission barrier until apply),
		// so a removal committed in the interval cannot be missed even if
		// its tombstone is still queued behind the async applier.
		if node.isRemovalPending(nodeID, instanceID) {
			return ErrNodeRemoved
		}

		removed, checkErr := node.membership.IsRemoved(nodeID, instanceID)
		if checkErr != nil {
			return fmt.Errorf("checking removed-member registry for %d: %w", nodeID, checkErr)
		}

		if removed {
			return ErrNodeRemoved
		}

		if prog, ok := status.Progress[nodeID]; ok {
			existing, hasRow := node.membership.GetInstanceID(nodeID)
			if !hasRow {
				return fmt.Errorf("invariant: raft member %d has no membership row", nodeID)
			}
			if err := membership.ValidateInstanceID(existing); err != nil {
				return fmt.Errorf("invariant: raft member %d has invalid identity: %w", nodeID, err)
			}

			switch classifyExistingLearner(prog.Match, existing, instanceID, bootJoin) {
			case existingLearnerStaleProgress:
				return ErrNodeStaleProgress
			case existingLearnerAlreadyInCluster:
				return ErrNodeAlreadyInCluster
			case existingLearnerNeedsRefresh:
				if node.drainActiveOrPending() {
					return domain.ErrMaintenanceMode
				}

				return node.proposeConfChange(&raftpb.ConfChangeV2{
					Changes: []*raftpb.ConfChangeSingle{{
						Type:   new(raftpb.ConfChangeUpdateNode),
						NodeId: new(nodeID),
					}},
					Context: ccCtx,
				})
			}
		}
		if node.drainActiveOrPending() {
			return domain.ErrMaintenanceMode
		}

		return node.proposeConfChange(&raftpb.ConfChangeV2{
			Changes: []*raftpb.ConfChangeSingle{{
				Type:   new(raftpb.ConfChangeAddLearnerNode),
				NodeId: new(nodeID),
			}},
			Context: ccCtx,
		})
	}, nil)
}

// PromoteLearner proposes promoting a learner node to a full voter.
// The call blocks until the ConfChange is committed through Raft consensus and
// the correlated entry is durably applied to the local FSM.
// Must be called on the leader.
func (node *Node) PromoteLearner(ctx context.Context, nodeID uint64) error {
	proposalID := uuid.NewString()

	return node.retryConfChange(ctx, proposalID, nodeID, "PromoteLearner", []raftpb.ConfChangeType{
		raftpb.ConfChangeAddNode,
	}, func() error {
		if node.drainActiveOrPending() {
			return domain.ErrMaintenanceMode
		}
		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}

		prog, ok := status.Progress[nodeID]
		if !ok {
			return fmt.Errorf("node %d is not a known cluster member", nodeID)
		}

		if !prog.IsLearner {
			return fmt.Errorf("node %d is already a voter", nodeID)
		}

		ccCtx, err := node.promotionContext(nodeID, proposalID)
		if err != nil {
			return err
		}
		promotionCtx, decodeErr := membership.UnmarshalConfChangeContext(ccCtx)
		if decodeErr != nil {
			return fmt.Errorf("decoding learner membership evidence: %w", decodeErr)
		}
		if err := node.membership.ValidateTransitionEvidence(&promotionCtx); err != nil {
			return err
		}

		return node.proposeConfChange(&raftpb.ConfChangeV2{
			Changes: []*raftpb.ConfChangeSingle{{
				Type:   new(raftpb.ConfChangeAddNode),
				NodeId: new(nodeID),
			}},
			Context: ccCtx,
		})
	}, nil)
}

// promotionContext captures the registered learner payload on the orchestrate
// goroutine. Both promotion paths commit this data so apply needs no cache read.
func (node *Node) promotionContext(nodeID uint64, proposalID string) ([]byte, error) {
	peer, ok := node.membership.PeerAddresses()[nodeID]
	if !ok {
		return nil, fmt.Errorf("invariant: learner %d has no membership row", nodeID)
	}
	if peer.RaftAddress == "" || peer.ServiceAddress == "" {
		return nil, fmt.Errorf("invariant: learner %d requires raft and service addresses", nodeID)
	}
	if err := membership.ValidateInstanceID(peer.InstanceID); err != nil {
		return nil, fmt.Errorf("invariant: learner %d has invalid identity: %w", nodeID, err)
	}
	peer.ProposalID = proposalID

	return membership.MarshalConfChangeContext(peer)
}

// RemoveNode proposes removing a node (voter or learner) from the Raft cluster.
// The call blocks until the ConfChange is committed through Raft consensus.
// Must be called on the leader. Cannot remove the leader itself.
//
// EN-1045: the removed peer's instance_id (looked up from Membership) is
// packed into the ConfChange context so every node's FSM apply lands a
// matching RemovedMemberEntry atomically with the peer row delete — a
// still-alive pod at the same nodeID cannot silently rejoin and be
// auto-promoted after this ConfChange commits.
func (node *Node) RemoveNode(ctx context.Context, nodeID uint64) error {
	proposalID := uuid.NewString()

	// The target's identity is captured INSIDE the propose closure below,
	// after confChangeMu has been acquired. Reading it outside would race
	// with a concurrent ConfChangeUpdateNode (reprovisioned learner
	// refresh) that mutates the Membership row: we'd blacklist the stale
	// identity and let the current pod rejoin freely.
	var capturedInstanceID []byte

	proposeFn := func() error {
		if node.drainActiveOrPending() {
			return domain.ErrMaintenanceMode
		}
		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}

		if nodeID == node.config.NodeID {
			return ErrCannotRemoveSelf
		}

		if _, ok := status.Progress[nodeID]; !ok {
			return ErrNodeNotInCluster
		}

		// Look up the target's identity from the in-memory Membership
		// cache (updated by finishReady when the prior ConfChange
		// resolved its future). We're inside the confChangeMu-
		// serialized path, so no other ConfChangeUpdateNode can race
		// with this read — any pending refresh from a reprovisioned
		// learner has fully applied before this closure runs.
		instanceID, hasIdentity := node.membership.GetInstanceID(nodeID)
		if !hasIdentity {
			return fmt.Errorf("invariant: raft member %d has no membership row", nodeID)
		}
		if err := membership.ValidateInstanceID(instanceID); err != nil {
			return fmt.Errorf("invariant: raft member %d has invalid identity: %w", nodeID, err)
		}
		capturedInstanceID = instanceID

		confChangeCtx := membership.ConfChangeContext{
			InstanceID: instanceID,
			ProposalID: proposalID,
		}

		ccCtx, err := membership.MarshalConfChangeContext(confChangeCtx)
		if err != nil {
			return fmt.Errorf("marshaling remove-node context for %d: %w", nodeID, err)
		}

		return node.proposeConfChange(&raftpb.ConfChangeV2{
			Changes: []*raftpb.ConfChangeSingle{{
				Type:   new(raftpb.ConfChangeRemoveNode),
				NodeId: new(nodeID),
			}},
			Context: ccCtx,
		})
	}

	// EN-1045: after the ConfChange commits (raft-level), also wait for
	// the async applier to persist the matching FSM batch before releasing
	// confChangeMu. Every removal waits for the peer-row deletion and matching
	// RemovedMemberEntry tombstone in the same batch. Waiting closes a TOCTOU race where a
	// concurrent JoinAsLearner acquiring the mutex next would otherwise
	// re-check the blacklist before that tombstone is durable.
	postApplyFn := func(ctx context.Context, committedIndex uint64) error {
		return node.waitForRemovalApplied(ctx, nodeID, capturedInstanceID, committedIndex)
	}

	// An absent target is already removed once no unapplied entry would add
	// it; a node that is still joining must not be reported removed.
	onAbsent := func(ctx context.Context) error {
		return node.confirmRemovedLocked(ctx, nodeID)
	}

	return node.retryConfChangeThen(
		ctx,
		proposalID,
		nodeID,
		"RemoveNode",
		[]raftpb.ConfChangeType{raftpb.ConfChangeRemoveNode},
		proposeFn,
		postApplyFn,
		onAbsent,
	)
}

// waitForRemovalApplied bridges the gap between Raft commit and durable FSM
// apply. The committed entry index is the explicit durability barrier: once
// WaitForApplied returns, the Pebble batch containing the peer deletion is
// visible together with the matching RemovedMemberEntry. This avoids a wall-clock timeout whose expiry could
// incorrectly imply that the already-committed Raft mutation failed.
//
// pendingRemovals remains set if the RPC context
// is cancelled before apply. AddLearner and auto-promotion consult it, so the
// removed live pod cannot silently rejoin during the post-commit/pre-apply
// window.
func (node *Node) waitForRemovalApplied(ctx context.Context, nodeID uint64, instanceID []byte, committedIndex uint64) error {
	if err := membership.ValidateInstanceID(instanceID); err != nil {
		return &RemoveNodeCommittedError{
			NodeID:         nodeID,
			CommittedIndex: committedIndex,
			Cause:          fmt.Errorf("invalid removed-member identity: %w", err),
		}
	}

	pending, err := node.trackCommittedRemoval(nodeID, instanceID, committedIndex)
	if err != nil {
		return &RemoveNodeCommittedError{
			NodeID:         nodeID,
			CommittedIndex: committedIndex,
			Cause:          err,
		}
	}

	node.logger.WithFields(map[string]any{
		"removedNodeID": nodeID,
		"raftIndex":     committedIndex,
	}).Infof("RemoveNode committed; waiting for durable FSM application")

	if err := node.fsm.WaitForApplied(ctx, committedIndex); err != nil {
		node.logger.WithFields(map[string]any{
			"error":         err,
			"removedNodeID": nodeID,
			"raftIndex":     committedIndex,
		}).Errorf("RemoveNode committed but durable FSM application is still pending")

		return &RemoveNodeCommittedError{
			NodeID:         nodeID,
			CommittedIndex: committedIndex,
			Cause:          err,
		}
	}

	if _, err := node.verifyAndClearPendingRemoval(nodeID, pending); err != nil {
		node.logger.WithFields(map[string]any{
			"error":         err,
			"removedNodeID": nodeID,
			"raftIndex":     committedIndex,
		}).Errorf("RemoveNode committed and applied but tombstone verification failed")

		return &RemoveNodeCommittedError{
			NodeID:         nodeID,
			CommittedIndex: committedIndex,
			Cause:          err,
		}
	}

	node.logger.WithFields(map[string]any{
		"removedNodeID": nodeID,
		"raftIndex":     committedIndex,
	}).Infof("RemoveNode tombstone applied")

	return nil
}

// trackCommittedRemoval installs the node-local admission barrier at commit
// observation time and starts lifecycle-bound cleanup immediately. This makes
// protection independent of whether the originating RPC is still waiting.
func (node *Node) trackCommittedRemoval(nodeID uint64, instanceID []byte, committedIndex uint64) (*pendingRemoval, error) {
	pending := &pendingRemoval{
		instanceID:     bytes.Clone(instanceID),
		committedIndex: committedIndex,
	}

	actual, loaded := node.pendingRemovals.loadOrStore(nodeID, pending)
	if loaded {
		if actual.committedIndex != committedIndex || !bytes.Equal(actual.instanceID, instanceID) {
			return nil, fmt.Errorf(
				"invariant: committed removal for node %d at index %d conflicts with pending removal at index %d",
				nodeID,
				committedIndex,
				actual.committedIndex,
			)
		}

		return actual, nil
	}

	node.schedulePendingRemovalCleanup(nodeID, pending)

	return pending, nil
}

func (node *Node) verifyRemovalTombstone(nodeID uint64, instanceID []byte) error {
	removed, err := node.membership.IsRemoved(nodeID, instanceID)
	if err != nil {
		return fmt.Errorf("verifying removed-member tombstone: %w", err)
	}
	if !removed {
		return errors.New("invariant: applied removal is missing its removed-member tombstone")
	}

	return nil
}

// verifyAndClearPendingRemoval keeps tombstone verification and barrier
// release in one operation so neither the foreground nor background path can
// accidentally clear admission protection based only on an applied index.
func (node *Node) verifyAndClearPendingRemoval(nodeID uint64, pending *pendingRemoval) (bool, error) {
	if err := node.verifyRemovalTombstone(nodeID, pending.instanceID); err != nil {
		return false, err
	}

	return node.pendingRemovals.compareAndDelete(nodeID, pending), nil
}

// schedulePendingRemovalCleanup keeps the admission barrier independent from
// the RPC lifecycle. Once the committed removal is durable, the replicated
// tombstone becomes authoritative and the node-local guard must be cleared so
// a later deliberate tombstone removal can re-admit the same identity. Deleting
// only the exact event pointer prevents older cleanup from releasing another
// removal's protection at a reused node ID or committed index.
func (node *Node) schedulePendingRemovalCleanup(nodeID uint64, pending *pendingRemoval) {
	cleanupCtx, cancel := context.WithCancel(context.Background())

	if node.runDone != nil {
		go func() {
			select {
			case <-node.runDone:
				cancel()
			case <-cleanupCtx.Done():
			}
		}()
	}

	go func() {
		defer cancel()

		if err := node.fsm.WaitForApplied(cleanupCtx, pending.committedIndex); err != nil {
			node.logger.WithFields(map[string]any{
				"error":         err,
				"removedNodeID": nodeID,
				"raftIndex":     pending.committedIndex,
			}).Infof("Stopped waiting to clear pending removal barrier")

			return
		}

		cleared, err := node.verifyAndClearPendingRemoval(nodeID, pending)
		if err != nil {
			node.logger.WithFields(map[string]any{
				"error":         err,
				"removedNodeID": nodeID,
				"raftIndex":     pending.committedIndex,
			}).Errorf("Durable removal applied but background tombstone verification failed")

			return
		}

		if cleared {
			node.logger.WithFields(map[string]any{
				"removedNodeID": nodeID,
				"raftIndex":     pending.committedIndex,
			}).Infof("Durable removal applied; cleared pending admission barrier")
		}
	}()
}

// isRemovalPending reports whether the same member identity has a committed
// removal whose tombstone has not yet become durable. After a cancelled RPC,
// the entry remains until the background waiter observes the committed index:
// failing closed is required because an apply delay must never let the removed
// live pod rejoin. The replicated tombstone is authoritative after that point.
func (node *Node) isRemovalPending(nodeID uint64, instanceID []byte) bool {
	return node.pendingRemovals.contains(nodeID, instanceID)
}

// ForceRemoveNode removes a node from the Raft cluster by directly applying a
// ConfChange without going through Raft consensus. This bypasses the log
// replication path entirely, so it works even when quorum is lost (e.g. the
// node being removed is down and the cluster can't reach majority).
//
// WARNING: This is unsafe for normal operations. Only use it for permanently
// unreachable nodes where consensus-based removal would block indefinitely.
// The caller must ensure the removed node will never rejoin with stale state.
//
// EN-1045: the removed peer's required instance_id is written to a
// RemovedMemberEntry atomically with the peer row delete — a still-alive pod
// at that (nodeID, instance_id) cannot silently rejoin even by racing back
// before the StatefulSet shrinks. Followers converge via the next snapshot.
//
// Must be called on the leader.
//
// A consensus-based membership change waiting for a lost quorum would hold
// confChangeMu forever, so this call cancels it rather than waiting for it.
// It still waits for a pending cluster policy apply.
//
// Cancelling a change does not remove its entry from the log. Shrinking the
// voter set can make the leader alone a quorum, so that entry may commit
// right after this call. The call therefore refuses with
// ErrForceRemovePendingConfChange while an unapplied entry would add or
// promote nodeID; see forceRemoveConflict.
//
// A node absent from the configuration is already removed: the call returns
// nil without any mutation once the same scan finds no unapplied entry that
// would add it.
func (node *Node) ForceRemoveNode(ctx context.Context, nodeID uint64) error {
	if err := node.confChangeMu.LockPreempting(ctx); err != nil {
		return err
	}
	defer node.confChangeMu.Unlock()

	var scan forceRemoveScan

	return scanLogTail(ctx, func() error {
		return node.forceRemoveLocked(ctx, nodeID, &scan)
	})
}

// scanLogTail calls pass until it stops returning errForceRemoveScanIncomplete
// or errForceRemoveLogUnsettled. Each pass runs one bounded orchestrate
// command; a pass that needs to wait for Ready processing waits
// forceRemoveSettlePollInterval before the next.
func scanLogTail(ctx context.Context, pass func() error) error {
	for {
		err := pass()
		if errors.Is(err, errForceRemoveScanIncomplete) {
			// Each pass reads a bounded part of the log tail so the Raft
			// loop keeps running; the next pass resumes after it.
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}

			continue
		}
		if !errors.Is(err, errForceRemoveLogUnsettled) {
			return err
		}

		// Let the orchestrator finish the Ready before retrying.
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(forceRemoveSettlePollInterval):
		}
	}
}

// confirmRemovedLocked verifies that nodeID is absent from the Raft
// configuration and that no unapplied entry would add it, while the caller
// holds confChangeMu. It returns ErrForceRemovePendingConfChange otherwise.
//
// A local check alone could come from a partitioned former leader whose peers
// have since added the node, so a clean first check is confirmed by a quorum
// ReadIndex. The call then waits for the read index and every entry committed
// at the first check to apply locally, so a removal that committed just before
// has written its tombstone, and checks again on the confirmed log. A pending
// addition fails fast in the first check, even without a quorum.
func (node *Node) confirmRemovedLocked(ctx context.Context, nodeID uint64) error {
	var scan forceRemoveScan
	check := func() (uint64, error) {
		var committed uint64
		err := scanLogTail(ctx, func() error {
			return node.execClusterCommand(ctx, true, func() error {
				status := node.rawNode.Status()
				if status.RaftState != raft.StateLeader {
					return ErrNotLeader
				}
				if err := node.forceRemoveConflict(nodeID, status.GetTerm(), &scan); err != nil {
					return err
				}
				if _, ok := status.Progress[nodeID]; ok {
					return fmt.Errorf("%w: node %d joined the configuration while its removal was checked; retry",
						ErrForceRemovePendingConfChange, nodeID)
				}
				committed = status.GetCommit()

				return nil
			})
		})

		return committed, err
	}

	committed, err := check()
	if err != nil {
		return err
	}
	readIndex, err := node.ReadIndex(ctx)
	if err != nil {
		return fmt.Errorf("confirming leadership before reporting node %d removed: %w", nodeID, err)
	}
	if err := node.fsm.WaitForApplied(ctx, max(committed, readIndex)); err != nil {
		return fmt.Errorf("waiting for committed membership changes to apply: %w", err)
	}
	_, err = check()

	return err
}

// forceRemoveSettlePollInterval paces ForceRemoveNode while a proposed
// ConfChange has not reached a Ready yet.
const forceRemoveSettlePollInterval = 10 * time.Millisecond

// forceRemoveScanBatchBytes bounds each batch of forceRemoveConflict: one WAL
// read, or one slice of the in-flight Ready by payload bytes.
const forceRemoveScanBatchBytes = 4 << 20

// forceRemoveScanBatchEntries bounds a slice of the in-flight Ready by entry
// count. Checking an in-flight entry costs a type check, plus a decode for a
// ConfChange, so a Ready of many small entries is bounded by count.
const forceRemoveScanBatchEntries = 1 << 14

// forceRemoveScanBatchesPerPass bounds the batches of one forceRemoveConflict
// call, WAL reads and in-flight Ready slices together, and so the time it
// holds the orchestrate goroutine: at most about 16 MiB of WAL entries, or
// 64Ki in-flight entries.
const forceRemoveScanBatchesPerPass = 4

// errForceRemoveScanIncomplete means the pass reached its read budget before
// the end of the log tail; ForceRemoveNode calls again to resume the scan.
var errForceRemoveScanIncomplete = errors.New("raft log tail scan incomplete")

// forceRemoveScan carries the progress of the log tail scan across the
// orchestrate passes of one ForceRemoveNode call. Entries below next were
// checked during term. A leader only appends to its log during its term, so
// they are rescanned only after a term change.
type forceRemoveScan struct {
	term uint64
	next uint64
	// batches, batchBytes and batchEntries override
	// forceRemoveScanBatchesPerPass, forceRemoveScanBatchBytes and
	// forceRemoveScanBatchEntries in tests.
	batches      int
	batchBytes   uint64
	batchEntries int
}

// errForceRemoveLogUnsettled means the leader has not finished persisting a
// Ready or applying its membership; ForceRemoveNode retries.
var errForceRemoveLogUnsettled = errors.New("raft log tail not yet handed to storage")

func (node *Node) forceRemoveLocked(ctx context.Context, nodeID uint64, scan *forceRemoveScan) error {
	return node.execClusterCommand(ctx, true, func() error {
		status := node.rawNode.Status()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}

		if nodeID == node.config.NodeID {
			return ErrCannotRemoveSelf
		}

		if err := node.forceRemoveConflict(nodeID, status.GetTerm(), scan); err != nil {
			return err
		}

		if _, ok := status.Progress[nodeID]; !ok {
			// Already absent, and no unapplied entry would add it.
			return nil
		}

		// A forced removal must compose with the live tracker. A Ready
		// advancing commit can already have saved a different configuration,
		// or can still be writing it on the storage goroutine.
		if node.readyPersistsCommit || node.wal.HasPendingConfState() {
			return errForceRemoveLogUnsettled
		}

		// Look up the target peer's identity before applying the
		// ConfChange — Membership.GetInstanceID reads the in-memory
		// cache populated at boot from Pebble. Validate before mutating
		// RawNode because an identity-less configured member is an
		// invariant violation, not a removable compatibility case.
		instanceID, hasIdentity := node.membership.GetInstanceID(nodeID)
		if !hasIdentity {
			return fmt.Errorf("invariant: raft member %d has no membership row", nodeID)
		}
		if err := membership.ValidateInstanceID(instanceID); err != nil {
			return fmt.Errorf("invariant: raft member %d has invalid identity: %w", nodeID, err)
		}
		removedAt := uint64(time.Now().UnixMicro())
		if err := node.membership.PeerStore().WriteForceRemoveIntent(nodeID, instanceID, removedAt); err != nil {
			return fmt.Errorf("persisting force-remove intent: %w", err)
		}

		// Apply the ConfChange directly (bypasses consensus).
		cc := &raftpb.ConfChangeV2{
			Changes: []*raftpb.ConfChangeSingle{{
				Type:   new(raftpb.ConfChangeRemoveNode),
				NodeId: new(nodeID),
			}},
		}
		cs := node.rawNode.ApplyConfChange(cc)
		node.confState.Store(cs)

		// Order matters here. ForceRemoveNode bypasses the Raft log, so
		// there is no EntryConfChange the FSM replay can re-apply on
		// restart to reconcile a mismatch between WAL ConfState and the
		// Pebble peer row. Persist the ConfState first so any crash
		// between the two durable writes lands on the safe side: the
		// restored cluster has the peer removed from its voter set,
		// with a possibly-stale (harmless) Pebble row that LoadAll picks
		// up but the raft state machine ignores. The opposite order
		// would leave a configured voter with no dialable address.
		// EN-1413.
		err := node.wal.UpdateSnapshotConfState(cs)
		if err != nil {
			// ApplyConfChange has already replaced etcd/raft's active tracker
			// and removed the peer's Progress. The library has no rollback
			// primitive; applying an AddNode would create new progress rather
			// than restore the previous replication state. Continuing would use
			// a quorum that restart might not reconstruct, so fail-stop is the only
			// safe recovery contract.
			return &terminalNodeError{cause: fmt.Errorf("persisting confstate after force-remove: %w", err)}
		}

		// EN-1045: land the blacklist entry atomically with the peer
		// row delete in a single Pebble batch.
		node.proposalAdmissionMu.Lock()
		defer node.proposalAdmissionMu.Unlock()
		if err := node.membership.CompleteForceRemove(nodeID, instanceID, removedAt); err != nil {
			// ConfState is already durable and the removed identity has no
			// tombstone. Stop admission until startup can repair the stale row.
			return &terminalNodeError{cause: fmt.Errorf("force-remove atomic batch: %w", err)}
		}
		node.logger.WithFields(map[string]any{
			"removedNodeID": nodeID,
			"voters":        cs.GetVoters(),
			"learners":      cs.GetLearners(),
			"blacklisted":   true,
		}).Infof("Force-removed node (bypassed consensus)")

		// UnregisterAndBlacklist above already wired the peer out of
		// transport / service pool, so no observer event is needed.

		return nil
	})
}

// forceRemoveConflict rejects a force removal of nodeID while an unapplied
// ConfChange entry would add or promote it. Such an entry could commit once
// force removal shrinks the voter set and put the node back into the Raft
// configuration. The check cannot be made at apply time instead: the
// force-removal tombstone is local to the leader until a snapshot carries it,
// so followers would apply the same entry differently.
//
// Other changes targeting nodeID stay allowed. A late RemoveNode is ignored by
// Raft for an absent member, and its tombstone fences the same identity. A
// late UpdateNode leaves the Raft configuration unchanged; it only rewrites the
// peer row, which finishReady keeps out of the cache and transport and startup
// drops through ReconcileAgainstConfState, or DropRemovedPeersAbsentFrom when
// WAL replay rewrites it. Refusing it could block recovery
// forever: a voter refreshes its own row after a restart, and when that voter
// is needed for the quorum no other removal lets the refresh commit.
//
// It scans the whole unapplied log tail: the WAL from the Raft applied index,
// which follows FSM application, plus the entries of the Ready being
// persisted. It returns errForceRemoveLogUnsettled while RawNode may hold a
// ConfChange no Ready has carried. One call checks at most
// forceRemoveScanBatchesPerPass batches, WAL reads and slices of the
// in-flight Ready together; when the budget runs out it records the next
// index to check in scan and returns errForceRemoveScanIncomplete. A leader
// only appends to its log within a term, so the index cursor covers both
// sources. Only
// the call that reaches the end of the log returns nil, so the caller writes
// its intent in that same orchestrate pass. Must be called from the
// orchestrate goroutine.
func (node *Node) forceRemoveConflict(nodeID, term uint64, scan *forceRemoveScan) error {
	if node.confChangeAwaitingReady {
		return errForceRemoveLogUnsettled
	}
	if node.forceRemoveScanDurationHistogram != nil {
		start := time.Now()
		defer func() {
			node.forceRemoveScanDurationHistogram.Record(context.Background(), time.Since(start).Seconds())
		}()
	}
	if scan.term != term {
		scan.term = term
		scan.next = 0
	}
	batches := scan.batches
	if batches <= 0 {
		batches = forceRemoveScanBatchesPerPass
	}
	batchBytes := scan.batchBytes
	if batchBytes == 0 {
		batchBytes = forceRemoveScanBatchBytes
	}
	batchEntries := scan.batchEntries
	if batchEntries <= 0 {
		batchEntries = forceRemoveScanBatchEntries
	}

	first, err := node.wal.FirstIndex()
	if err != nil {
		return fmt.Errorf("reading raft log start: %w", err)
	}
	last, err := node.wal.LastIndex()
	if err != nil {
		return fmt.Errorf("reading raft log end: %w", err)
	}
	for lo := max(first, node.lastRaftApplied.Load()+1, scan.next); lo <= last; batches-- {
		if batches == 0 {
			scan.next = lo

			return errForceRemoveScanIncomplete
		}
		entries, err := node.wal.Entries(lo, last+1, batchBytes)
		if err != nil {
			return fmt.Errorf("reading raft log [%d, %d]: %w", lo, last, err)
		}
		if len(entries) == 0 {
			return fmt.Errorf("invariant: raft log returned no entries for [%d, %d]", lo, last)
		}
		if err := checkForceRemoveConflict(entries, nodeID); err != nil {
			return err
		}
		lo = entries[len(entries)-1].GetIndex() + 1
	}
	scan.next = max(scan.next, last+1)

	// The Ready being persisted may hold entries the WAL does not return yet.
	inFlight := node.readyEntriesInFlight
	i, _ := slices.BinarySearchFunc(inFlight, max(scan.next, node.lastRaftApplied.Load()+1), func(entry *raftpb.Entry, index uint64) int {
		return cmp.Compare(entry.GetIndex(), index)
	})
	for i < len(inFlight) {
		if batches == 0 {
			scan.next = inFlight[i].GetIndex()

			return errForceRemoveScanIncomplete
		}
		end, size := i, uint64(0)
		for end < len(inFlight) && end-i < batchEntries && (end == i || size+uint64(len(inFlight[end].GetData())) <= batchBytes) {
			size += uint64(len(inFlight[end].GetData()))
			end++
		}
		if err := checkForceRemoveConflict(inFlight[i:end], nodeID); err != nil {
			return err
		}
		i = end
		batches--
	}
	if len(inFlight) > 0 {
		scan.next = max(scan.next, inFlight[len(inFlight)-1].GetIndex()+1)
	}

	return nil
}

// checkForceRemoveConflict returns ErrForceRemovePendingConfChange when an
// entry adds or promotes nodeID.
func checkForceRemoveConflict(entries []*raftpb.Entry, nodeID uint64) error {
	for _, entry := range entries {
		cc, ok, err := membership.UnmarshalConfChangeV2(entry)
		if err != nil {
			return fmt.Errorf("decoding raft log entry %d: %w", entry.GetIndex(), err)
		}
		if !ok {
			continue
		}
		for _, change := range cc.GetChanges() {
			if change.GetNodeId() != nodeID {
				continue
			}
			if change.GetType() != raftpb.ConfChangeAddNode && change.GetType() != raftpb.ConfChangeAddLearnerNode {
				continue
			}

			return fmt.Errorf(
				"%w: %s of node %d at log index %d; force-remove the other unreachable voters so it can commit and apply, then retry",
				ErrForceRemovePendingConfChange, change.GetType(), nodeID, entry.GetIndex(),
			)
		}
	}

	return nil
}

// checkAndPromoteLearners checks all learner nodes and promotes those that are
// caught up (within AutoPromoteThreshold of the commit index).
// Must be called from the orchestrate loop (rawNode is not thread-safe).
func (node *Node) checkAndPromoteLearners() error {
	// Skip if an external ConfChange operation (AddLearner, RemoveNode, etc.)
	// is in-flight. etcd/raft would silently drop our proposal anyway.
	if !node.confChangeMu.TryLock() {
		return nil
	}
	defer node.confChangeMu.Unlock()

	status := node.rawNode.Status()
	if status.RaftState != raft.StateLeader {
		return nil
	}

	// The registry and identity checks below read the store, which a leader
	// elected while out of sync restores only once its FSM has caught up.
	if !node.isLeaderReady() {
		return nil
	}
	if node.drainActiveOrPending() {
		return nil
	}

	now := time.Now()

	// Rate-limit: don't re-propose promotion for the same learner within this interval.
	const autoPromoteRetryInterval = 2 * time.Second

	for id, prog := range status.Progress {
		if !prog.IsLearner {
			// Node was promoted (or removed), clean up tracking.
			delete(node.lastAutoPromote, id)

			continue
		}

		if !prog.RecentActive || prog.Match == 0 {
			continue
		}

		if prog.Match+node.config.AutoPromoteThreshold >= status.GetCommit() {
			if lastAttempt, ok := node.lastAutoPromote[id]; ok {
				if now.Sub(lastAttempt) < autoPromoteRetryInterval {
					continue
				}
			}

			// EN-1045: refuse to promote a learner whose (nodeID,
			// instance_id) has been blacklisted. Belt-and-suspenders
			// check — JoinAsLearner admission should have refused
			// this rejoin earlier. Missing or invalid identity is an
			// impossible configured-member state and must fail loudly.
			instanceID, hasIdentity := node.membership.GetInstanceID(id)
			if !hasIdentity {
				return fmt.Errorf("invariant: learner %d has no membership row", id)
			}
			if err := membership.ValidateInstanceID(instanceID); err != nil {
				return fmt.Errorf("invariant: learner %d has invalid identity: %w", id, err)
			}

			if node.isRemovalPending(id, instanceID) {
				node.logger.WithFields(map[string]any{
					"node_id":    id,
					"instanceID": hex.EncodeToString(instanceID),
				}).Infof("Auto-promote: refusing learner with committed removal pending FSM apply")

				continue
			}

			removed, checkErr := node.membership.IsRemoved(id, instanceID)
			if checkErr != nil {
				node.logger.WithFields(map[string]any{
					"node_id": id,
					"error":   checkErr,
				}).Errorf("Auto-promote: reading removed-member registry failed; skipping promotion this tick")

				continue
			}

			if removed {
				node.logger.WithFields(map[string]any{
					"node_id":    id,
					"instanceID": hex.EncodeToString(instanceID),
				}).Infof("Auto-promote: refusing blacklisted learner (EN-1045); removed identity cannot rejoin; provision a replacement with a new WAL and instance ID")

				continue
			}

			node.lastAutoPromote[id] = now
			node.logger.WithFields(map[string]any{
				"node_id":   id,
				"match":     prog.Match,
				"commit":    status.HardState.GetCommit(),
				"threshold": node.config.AutoPromoteThreshold,
			}).Infof("Auto-promoting learner to voter")

			ccCtx, err := node.promotionContext(id, "")
			if err != nil {
				return err
			}

			cc := &raftpb.ConfChangeV2{
				Context: ccCtx,
				Changes: []*raftpb.ConfChangeSingle{
					{
						Type:   new(raftpb.ConfChangeAddNode),
						NodeId: new(id),
					},
				},
			}

			err = node.proposeConfChange(cc)
			if err != nil {
				node.logger.WithFields(map[string]any{
					"node_id": id,
					"error":   err,
				}).Errorf("Failed to propose learner promotion")
			}

			// Only propose one promotion per tick to avoid multiple concurrent proposals.
			return nil
		}
	}

	return nil
}

// confStateContainsNode returns true if nodeID appears in the ConfState's
// Voters or Learners list.
func confStateContainsNode(cs *raftpb.ConfState, nodeID uint64) bool {
	if cs == nil {
		return false
	}

	if slices.Contains(cs.GetVoters(), nodeID) {
		return true
	}

	return slices.Contains(cs.GetLearners(), nodeID)
}

// initialJoinVoters returns the voter list for the join-mode initial WAL
// snapshot. It maps every peer discovered from the existing cluster to its
// ID and excludes self.
//
// The exclusion matters when this node was previously a cluster member and
// is now rejoining with fresh WAL — e.g. after a scale-down/scale-up cycle
// that removed its Pod but left the leader's status.Progress carrying the
// node ID from an earlier auto-promote. discoverPeersFromCluster echoes
// whatever the leader's Progress contains, so self can appear in cfg.Peers.
// Passing that ID both here (as voter) AND to cfg.NodeID's Learners entry
// produces the raft-invalid ConfState `Voters=[..., self], Learners=[self]`:
// on the next boot, raft.newRaft's assertConfStatesEquivalent detects the
// mismatch between the snapshot's ConfState and the tracker-restored
// equivalent (which normalises self into voters only) and panics with
// "ConfStates not equivalent after sorting", producing a permanent
// CrashLoopBackOff that no amount of retries recovers from.
func initialJoinVoters(peers []Peer, selfID uint64) []uint64 {
	voters := make([]uint64, 0, len(peers))
	for _, p := range peers {
		if p.ID == selfID {
			continue
		}

		voters = append(voters, p.ID)
	}

	return voters
}

// registerInitialPeers writes cfg.Peers (and self when includeSelf is
// true) into Membership before the WAL snapshot / CLUSTER_JOINED marker
// lands, so a crash cannot leave a durable ConfState without the
// matching peer addresses in Pebble (EN-1413).
//
// includeSelf is true for Bootstrap and Restore; false for Join
// (self's address lands later via the AddLearner ConfChange applied
// through WriteConfChange).
func registerInitialPeers(m *membership.Membership, cfg NodeConfig, includeSelf bool) error {
	peers := make([]membership.InitialPeer, 0, len(cfg.Peers)+1)
	if includeSelf {
		peers = append(peers, membership.InitialPeer{
			NodeID: cfg.NodeID, RaftAddress: cfg.AdvertiseAddr,
			ServiceAddress: cfg.ServiceAdvertiseAddr, InstanceID: cfg.InstanceID,
			Capabilities: slices.Clone(cfg.AdvertisedCapabilities),
		})
	}

	// Peer discovery carries the durable identity of every configured member;
	// never create an address-only membership row.
	for _, p := range cfg.Peers {
		peers = append(peers, membership.InitialPeer{
			NodeID: p.ID, RaftAddress: p.Address,
			ServiceAddress: p.ServiceAddress, InstanceID: p.InstanceID,
			Capabilities: p.Capabilities,
		})
	}

	return m.RegisterInitialPeers(peers)
}
