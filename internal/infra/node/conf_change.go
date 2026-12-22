package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
)

var errConfChangeAdmissionBusy = errors.New("membership admission is busy")

// confChangeSubmission tracks the only ordinary proposal that can be pending
// on this leader. A nil accepted future means a Ready already proved the
// ConfChange was appended. A nil return from RawNode.ProposeConfChange alone
// cannot prove that: etcd/raft may append an empty normal entry instead.
type confChangeSubmission struct {
	proposalID string
	pending    *pendingConfChange
	term       uint64
	accepted   *futures.Future[bool]
}

func (node *Node) observeConfChangeSubmission(entries []*raftpb.Entry) {
	submission := node.confChangeSubmission
	if submission == nil {
		return
	}
	current, ok := node.pendingConfChanges.Load(submission.proposalID)
	if !ok || current != submission.pending {
		node.confChangeSubmission = nil

		return
	}
	status := node.rawNode.BasicStatus()
	if status.RaftState != raft.StateLeader || status.GetTerm() != submission.term {
		// The prior term no longer owns admission. Its entry can still
		// commit, ordered before the next leader's readiness barrier.
		node.confChangeSubmission = nil
		if submission.accepted != nil {
			submission.accepted.Resolve(false, ErrNotLeader)
		} else if node.pendingConfChanges.CompareAndDelete(submission.proposalID, submission.pending) {
			submission.pending.future.Resolve(0, ErrNotLeader)
		}

		return
	}
	if submission.accepted == nil {
		return
	}

	for _, entry := range entries {
		cc, ok, err := membership.UnmarshalConfChangeV2(entry)
		if err != nil {
			node.confChangeSubmission = nil
			submission.accepted.Resolve(false, fmt.Errorf("observing ConfChange submission: %w", err))

			return
		}
		if !ok {
			continue
		}
		id, err := membership.ConfChangeProposalID(cc)
		if err != nil {
			node.confChangeSubmission = nil
			submission.accepted.Resolve(false, fmt.Errorf("observing ConfChange submission: %w", err))

			return
		}
		if id == submission.proposalID {
			submission.accepted.Resolve(true, nil)
			submission.accepted = nil

			return
		}
	}
	// The first Ready after submission carries all newly appended entries.
	// No matching entry means this attempt can safely be retried.
	node.confChangeSubmission = nil
	submission.accepted.Resolve(false, nil)
}

// Verify readiness against RawNode's term. A previous generation can still
// appear ready before processReadies observes a new leader.
func (node *Node) isMembershipLeaderReady(term uint64) bool {
	generation := node.leaderReady.Load()
	if generation == nil {
		return true
	}
	if generation.term != term || generation.ctx.Err() != nil {
		return false
	}
	select {
	case <-generation.ready:
		return true
	default:
		return false
	}
}

func (node *Node) retryConfChange(
	ctx context.Context,
	proposalID string,
	nodeID uint64,
	name string,
	expectedTypes []raftpb.ConfChangeType,
	proposeFn func() error,
	postApplyFn func(context.Context, uint64) error,
) error {
	return node.retryConfChangeThen(ctx, proposalID, nodeID, name, expectedTypes, proposeFn, postApplyFn, nil)
}

func (node *Node) retryConfChangeThen(
	ctx context.Context,
	proposalID string,
	nodeID uint64,
	name string,
	expectedTypes []raftpb.ConfChangeType,
	proposeFn func() error,
	postApplyFn func(context.Context, uint64) error,
	onAbsent func(context.Context) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := node.WaitLeaderReady(ctx); err != nil {
		return err
	}
	if !node.confChangeMu.TryReserveOrdinary() {
		// An absent target with a pending addition has a definitive conflict,
		// even while that addition owns the reservation and has no quorum.
		if onAbsent != nil {
			if err := node.checkContendedRemoval(ctx, nodeID); err != nil {
				return err
			}
		}
		if err := node.confChangeMu.ReserveOrdinary(ctx); err != nil {
			return err
		}
	}

	pending := &pendingConfChange{
		nodeID:        nodeID,
		expectedTypes: slices.Clone(expectedTypes),
		future:        futures.New[uint64](),
	}
	result := make(chan error, 1)
	go func() {
		err := node.runOrdinaryConfChange(ctx, proposalID, name, pending, proposeFn, postApplyFn, onAbsent)
		node.confChangeMu.ReleaseOrdinary()
		result <- err
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		// Future.Wait still returns a completed commit notification after
		// cancellation. Preserve the removal RPC's committed-index detail
		// while the worker keeps the reservation through tombstone apply.
		if slices.Contains(expectedTypes, raftpb.ConfChangeRemoveNode) {
			if index, err := pending.future.Wait(ctx); err == nil {
				return &RemoveNodeCommittedError{
					NodeID: nodeID, CommittedIndex: index, Cause: ctx.Err(),
				}
			}
		}

		return ctx.Err()
	}
}

func (node *Node) runOrdinaryConfChange(
	callerCtx context.Context,
	proposalID string,
	name string,
	pending *pendingConfChange,
	proposeFn func() error,
	postApplyFn func(context.Context, uint64) error,
	onAbsent func(context.Context) error,
) error {
	node.pendingConfChanges.Store(proposalID, pending)
	defer node.pendingConfChanges.CompareAndDelete(proposalID, pending)
	// Once the orchestrator submits a proposal, the caller no longer owns
	// the reservation. Run termination or a terminal failure ends that wait.
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(callerCtx))
	defer cancel(nil)
	go func() {
		select {
		case <-node.runDone:
			cancel(raft.ErrStopped)
		case <-node.terminalCh:
			cancel(node.terminalErrorFromSignal())
		case <-ctx.Done():
		}
	}()

	for {
		accepted := futures.New[bool]()
		err := node.execClusterCommand(callerCtx, true, func() error {
			if err := callerCtx.Err(); err != nil {
				return err
			}
			// The force scan may dispatch its next pass to this same loop.
			// A blocking lock here would deadlock against that dispatch.
			if !node.confChangeMu.TryLock() {
				return errConfChangeAdmissionBusy
			}
			defer node.confChangeMu.Unlock()
			status := node.rawNode.BasicStatus()
			if status.RaftState != raft.StateLeader || !node.isMembershipLeaderReady(status.GetTerm()) {
				return ErrNotLeader
			}
			if err := proposeFn(); err != nil {
				return err
			}
			node.confChangeSubmission = &confChangeSubmission{
				proposalID: proposalID,
				pending:    pending,
				term:       status.GetTerm(),
				accepted:   accepted,
			}

			return nil
		})
		switch {
		case onAbsent != nil && errors.Is(err, ErrNodeNotInCluster):
			return onAbsent(callerCtx)
		case errors.Is(err, errConfChangeAdmissionBusy):
			if err := waitConfChangeRetry(callerCtx, ctx, 10*time.Millisecond); err != nil {
				return err
			}

			continue
		case err != nil:
			return err
		}

		appended, err := accepted.Wait(ctx)
		if err != nil {
			return confChangeWaitError(ctx, err)
		}
		if appended {
			index, err := pending.future.Wait(ctx)
			if err != nil {
				return confChangeWaitError(ctx, err)
			}

			err = confChangeWaitError(ctx, node.completeCommittedConfChange(ctx, index, postApplyFn))
			if err != nil && slices.Contains(pending.expectedTypes, raftpb.ConfChangeRemoveNode) {
				if _, alreadyWrapped := errors.AsType[*RemoveNodeCommittedError](err); !alreadyWrapped {
					return &RemoveNodeCommittedError{NodeID: pending.nodeID, CommittedIndex: index, Cause: err}
				}
			}

			return err
		}

		node.logger.WithFields(map[string]any{"nodeID": pending.nodeID}).Infof("%s: retrying after Raft rejected the configuration change", name)
		retry := max(node.config.TickInterval*time.Duration(node.config.HeartbeatTick)*3, 500*time.Millisecond)
		if err := waitConfChangeRetry(callerCtx, ctx, retry); err != nil {
			return err
		}
	}
}

func confChangeWaitError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return context.Cause(ctx)
	}

	return err
}

func waitConfChangeRetry(callerCtx, operationCtx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-callerCtx.Done():
		return callerCtx.Err()
	case <-operationCtx.Done():
		return context.Cause(operationCtx)
	case <-timer.C:
		return nil
	}
}

// checkContendedRemoval can only give a negative answer. A successful removal
// of an absent node still requires the reservation and a quorum ReadIndex.
func (node *Node) checkContendedRemoval(ctx context.Context, nodeID uint64) error {
	var scan forceRemoveScan

	return scanLogTail(ctx, func() error {
		return node.execClusterCommand(ctx, true, func() error {
			status := node.rawNode.BasicStatus()
			if status.RaftState != raft.StateLeader {
				return ErrNotLeader
			}
			if confStateHasMember(node.confState.Load(), nodeID) {
				return nil
			}

			return node.forceRemoveConflict(nodeID, status.GetTerm(), &scan)
		})
	})
}
