package node

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// EndDrain releases the membership lock once its release marker is queued, so
// another caller can begin a new epoch right after the release applies. The
// first caller must still report its applied release instead of
// ErrNoActiveDrain.
func TestEndDrainReportsItsReleaseAfterANewEpochBegins(t *testing.T) {
	t.Parallel()

	n, setup := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 1)
	n.indexTracker = NewIndexTracker(1)
	n.fsm.State.DrainState = &raftcmdpb.DrainState{Epoch: "a", Members: []uint64{1, 2}}
	setup.sharedState.SetDrain("a", 1)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	type outcome struct {
		decision *raftcmdpb.DrainState
		err      error
	}
	done := make(chan outcome, 1)
	go func() {
		decision, err := n.EndDrain(ctx, "a", 0, nil)
		done <- outcome{decision, err}
	}()

	var release *Proposal
	select {
	case release = <-n.proposeCh:
	case <-ctx.Done():
		t.Fatal("EndDrain did not queue its release")
	}
	// The release applies at index 3, then epoch b begins at index 5 before
	// the first caller reads the decision.
	n.fsm.State.DrainState = &raftcmdpb.DrainState{Epoch: "b", Index: 5, Members: []uint64{1}, PriorEpochs: []string{"a"}}
	release.Resolve(uint64(3), nil)
	pending, ok := n.applier.futures.LoadAndDelete(release.commandID)
	require.True(t, ok)
	pending.future.Resolve(state.ApplyResult{AppliedIndex: 3}, nil)

	got := <-done
	require.NoError(t, got.err)
	require.Equal(t, "a", got.decision.GetEpoch())
	require.EqualValues(t, 3, got.decision.GetReleasedIndex())
	require.Equal(t, []uint64{1, 2}, got.decision.GetMembers())
}

func TestDrainProducersEmitNativeTechnicalPayloads(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*Node)
		propose func(context.Context, *Node) error
		check   func(*testing.T, *raftcmdpb.TechnicalUpdate)
	}{
		{
			name: "marker",
			propose: func(ctx context.Context, n *Node) error {
				_, err := n.BeginDrain(ctx, "epoch", []uint64{1, 2}, 0, nil)

				return err
			},
			check: func(t *testing.T, update *raftcmdpb.TechnicalUpdate) {
				require.Equal(t, "epoch", update.GetDrainMarker().GetEpoch())
				require.Equal(t, []uint64{1, 2}, update.GetDrainMarker().GetMembers())
			},
		},
		{
			name: "release",
			prepare: func(n *Node) {
				n.fsm.State.DrainState = &raftcmdpb.DrainState{Epoch: "epoch"}
			},
			propose: func(ctx context.Context, n *Node) error {
				_, err := n.EndDrain(ctx, "epoch", 0, nil)

				return err
			},
			check: func(t *testing.T, update *raftcmdpb.TechnicalUpdate) {
				require.Equal(t, "epoch", update.GetDrainRelease().GetEpoch())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, _ := newTestMaintenanceNode(t)
			n.proposeCh = make(chan *Proposal, 1)
			n.indexTracker = NewIndexTracker(1)
			if tc.prepare != nil {
				tc.prepare(n)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- tc.propose(ctx, n) }()

			var proposal *Proposal
			select {
			case proposal = <-n.proposeCh:
			case <-time.After(5 * time.Second):
				t.Fatal("drain producer did not enqueue a proposal")
			}
			var wire raftcmdpb.Proposal
			require.NoError(t, wire.UnmarshalVT(proposal.Data()))
			require.NotNil(t, wire.GetBatch())
			require.Empty(t, wire.GetOrders())
			require.Empty(t, wire.GetTechnicalUpdates())
			require.Len(t, wire.GetBatch().GetTechnicalUpdates(), 1)
			tc.check(t, wire.GetBatch().GetTechnicalUpdates()[0])
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
		})
	}
}

func TestProposeRejectsAfterDrainEnqueue(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.drainOutstanding = 1
	_, err := n.Propose(t.Context(), newProposal(1, []byte("business"), nil))
	require.ErrorIs(t, err, domain.ErrMaintenanceMode)
}

func TestDrainProposalRejectsPreflightFromPriorLeadershipTerm(t *testing.T) {
	t.Parallel()
	n, setup := newTestMaintenanceNode(t)
	rn, err := raft.NewRawNode(&raft.Config{
		ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: setup.wal,
		MaxSizePerMsg: 1024 * 1024, MaxInflightMsgs: 256,
		Logger: NewLoggerAdapter(logging.Testing()),
	})
	require.NoError(t, err)
	n.rawNode = rn
	n.logger = logging.Testing()
	n.proposeCh = make(chan *Proposal, 1)
	n.indexTracker = NewIndexTracker(1)
	require.NoError(t, rn.Campaign())
	for rn.HasReady() {
		ready := rn.Ready()
		require.NoError(t, setup.wal.Append(ready.HardState, ready.Entries))
		rn.Advance(ready)
	}
	preflightTerm := rn.Status().GetTerm()
	require.Equal(t, raft.StateLeader, rn.Status().RaftState)

	// The original preflight captured member 1. A higher-term leader takes
	// over, adds member 2, then this node wins leadership again.
	require.NoError(t, rn.Step(&raftpb.Message{
		Type: new(raftpb.MsgHeartbeat), From: new(uint64(2)), To: new(uint64(1)),
		Term: new(preflightTerm + 1),
	}))
	rn.ApplyConfChange(&raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{{
		Type: new(raftpb.ConfChangeAddLearnerNode), NodeId: new(uint64(2)),
	}}})
	require.NoError(t, rn.Campaign())
	for rn.HasReady() {
		ready := rn.Ready()
		require.NoError(t, setup.wal.Append(ready.HardState, ready.Entries))
		rn.Advance(ready)
	}
	require.Equal(t, raft.StateLeader, rn.Status().RaftState)
	require.Greater(t, rn.Status().GetTerm(), preflightTerm)
	require.Contains(t, rn.Status().Progress, uint64(2))
	require.False(t, rn.HasReady())

	marker := newProposal(1, []byte("stale drain marker for member 1"), nil)
	marker.drainMarker = true
	marker.expectedTerm = preflightTerm
	n.indexTracker.Lock()
	future, err := n.Propose(t.Context(), marker)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	require.Same(t, marker, <-n.proposeCh)
	n.handleProposal(marker)
	_, err = marker.Wait(t.Context())
	require.ErrorIs(t, err, ErrLeadershipLost)
	_, err = future.Wait(t.Context())
	require.ErrorIs(t, err, ErrLeadershipLost)
	require.False(t, n.drainActiveOrPending())
	require.False(t, rn.HasReady(), "stale marker must not enter the Raft log")

	release := newProposal(2, []byte("stale release marker"), nil)
	release.releaseMarker = true
	release.expectedTerm = preflightTerm
	n.indexTracker.Lock()
	releaseFuture, err := n.Propose(t.Context(), release)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	require.Same(t, release, <-n.proposeCh)
	n.handleProposal(release)
	_, err = release.Wait(t.Context())
	require.ErrorIs(t, err, ErrLeadershipLost)
	_, err = releaseFuture.Wait(t.Context())
	require.ErrorIs(t, err, ErrLeadershipLost)
	require.False(t, rn.HasReady(), "stale release must not enter the Raft log")
}

func TestMembershipFenceOutlivesTimedOutDrainCaller(t *testing.T) {
	t.Parallel()
	n, setup := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 1)
	n.indexTracker = NewIndexTracker(1)
	marker := newProposal(1, []byte("drain marker"), nil)
	marker.drainMarker = true
	n.indexTracker.Lock()
	future, err := n.Propose(t.Context(), marker)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = future.Wait(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, n.drainActiveOrPending(), "membership must stay fenced after caller cancellation")
	n.applier.ResolveDroppedFuture(marker.commandID, ErrNotLeader)
	require.False(t, n.drainActiveOrPending(), "definitive drop releases the fence")
	n.drainOutstanding = 1
	setup.sharedState.SetDrainReleased(7)
	require.False(t, n.drainActiveOrPending(), "applied release supersedes an old latch")
}

func TestStableDrainMembershipWaitsForConfChangeAndHonorsCancellation(t *testing.T) {
	t.Parallel()
	n := &Node{}
	n.confChangeMu.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := n.WithStableDrainMembership(ctx, func(context.Context, *membership.SubmitLock) error {
		t.Fatal("callback ran before membership change completed")

		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	n.confChangeMu.Unlock()
}

// A drain marker queued before the quorum is lost cannot commit until a force
// removal restores the quorum, so its consensus wait must not hold the
// membership lock. The queued marker keeps fencing consensus-based membership
// changes by itself, and the drain caller keeps waiting for its marker.
func TestDrainReleasesMembershipLockOnceMarkerIsQueued(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		prepare func(*Node, *testApplierSetup)
		propose func(context.Context, *Node, *membership.SubmitLock) error
	}{
		{
			name: "marker",
			propose: func(ctx context.Context, n *Node, lock *membership.SubmitLock) error {
				_, err := n.BeginDrain(ctx, "epoch", []uint64{1, 2}, 0, lock)

				return err
			},
		},
		{
			name: "release",
			// The applied marker, visible to admission, fences membership
			// until the release applies.
			prepare: func(n *Node, setup *testApplierSetup) {
				n.fsm.State.DrainState = &raftcmdpb.DrainState{Epoch: "epoch"}
				setup.sharedState.SetDrain("epoch", 1)
			},
			propose: func(ctx context.Context, n *Node, lock *membership.SubmitLock) error {
				_, err := n.EndDrain(ctx, "epoch", 0, lock)

				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			n, setup := newTestMaintenanceNode(t)
			n.proposeCh = make(chan *Proposal, 1)
			n.indexTracker = NewIndexTracker(1)
			if tc.prepare != nil {
				tc.prepare(n, setup)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			lock, err := n.confChangeMu.LockPreemptibleUntilSubmit(ctx)
			require.NoError(t, err)
			drainCtx, cancelDrain := context.WithCancel(lock.Context())
			defer cancelDrain()
			done := make(chan error, 1)
			go func() { done <- tc.propose(drainCtx, n, lock) }()

			// Nobody resolves the queued marker, as without a quorum.
			select {
			case <-n.proposeCh:
			case err := <-done:
				t.Fatalf("drain returned before queuing its marker: %v", err)
			case <-ctx.Done():
				t.Fatal("drain did not queue its marker")
			}

			// ForceRemoveNode acquires the lock this way.
			forceCtx, forceCancel := context.WithTimeout(ctx, 5*time.Second)
			defer forceCancel()
			require.NoError(t, n.confChangeMu.LockPreempting(forceCtx),
				"a queued drain marker must not hold the membership lock against force removal")
			require.NoError(t, lock.Context().Err(), "the submitted drain must not be preempted")
			require.True(t, n.drainActiveOrPending(), "the queued marker must keep fencing membership changes")
			select {
			case err := <-done:
				t.Fatalf("drain stopped waiting for its marker: %v", err)
			default:
			}
			n.confChangeMu.Unlock()

			cancelDrain()
			require.ErrorIs(t, <-done, context.Canceled)
			lock.Close()
			require.True(t, n.confChangeMu.TryLock(), "Close after Release must not unlock twice")
			n.confChangeMu.Unlock()
		})
	}
}

func TestReleaseMarkerCanCrossClosedAdmission(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 1)
	n.indexTracker = NewIndexTracker(1)
	n.drainOutstanding = 1
	release := newProposal(1, []byte("release"), nil)
	release.releaseMarker = true
	n.indexTracker.Lock()
	_, err := n.Propose(t.Context(), release)
	n.indexTracker.Unlock()
	require.NoError(t, err)
}

func TestDroppedDrainMarkerReopensAdmission(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 3)
	n.indexTracker = NewIndexTracker(1)
	first := newProposal(1, []byte("first marker"), nil)
	first.drainMarker = true
	n.indexTracker.Lock()
	_, err := n.Propose(t.Context(), first)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	second := newProposal(2, []byte("second marker"), nil)
	second.drainMarker = true
	n.indexTracker.Lock()
	secondFuture, err := n.Propose(t.Context(), second)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	n.applier.ResolveDroppedFuture(first.commandID, ErrNotLeader)
	_, err = n.Propose(t.Context(), newProposal(1, []byte("still blocked"), nil))
	require.ErrorIs(t, err, domain.ErrMaintenanceMode)
	// The original RPC may have timed out. The applier still owns the
	// callback, so a later-term truncation releases the remaining slot.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = secondFuture.Wait(canceled)
	require.ErrorIs(t, err, context.Canceled)
	n.applier.FailFuturesBelowTerm(1, ErrLeadershipLost)
	_, err = secondFuture.Wait(t.Context())
	require.ErrorIs(t, err, ErrLeadershipLost)
	n.indexTracker.Lock()
	_, err = n.Propose(t.Context(), newProposal(3, []byte("admitted after definitive drops"), nil))
	n.indexTracker.Unlock()
	require.NoError(t, err)
}

func TestRejectedQueuedDrainMarkerReopensAdmission(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 2)
	n.indexTracker = NewIndexTracker(1)
	marker := newProposal(1, []byte("drain marker"), nil)
	marker.drainMarker = true
	n.indexTracker.Lock()
	_, err := n.Propose(t.Context(), marker)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	require.Same(t, marker, <-n.proposeCh)
	n.rejectQueuedProposal(marker, ErrNotLeader)
	n.indexTracker.Lock()
	_, err = n.Propose(t.Context(), newProposal(2, []byte("business after drop"), nil))
	n.indexTracker.Unlock()
	require.NoError(t, err)
}

func TestDrainEnqueueOrdersInFlightProposals(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 3)
	n.indexTracker = NewIndexTracker(1)
	pre := newProposal(1, []byte("already admitted"), nil)
	n.indexTracker.Lock()
	_, err := n.Propose(t.Context(), pre)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	marker := newProposal(2, []byte("drain marker"), nil)
	marker.drainMarker = true
	n.indexTracker.Lock()
	_, err = n.Propose(t.Context(), marker)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	_, err = n.Propose(t.Context(), newProposal(3, []byte("later write"), nil))
	require.ErrorIs(t, err, domain.ErrMaintenanceMode)
	require.Same(t, pre, <-n.proposeCh)
	require.Same(t, marker, <-n.proposeCh)
	require.Empty(t, n.proposeCh)
}

func TestOldDrainDropCannotOpenNewEpoch(t *testing.T) {
	t.Parallel()
	n, setup := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 3)
	n.indexTracker = NewIndexTracker(1)
	old := newProposal(1, []byte("old marker"), nil)
	old.drainMarker = true
	n.indexTracker.Lock()
	_, err := n.Propose(t.Context(), old)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	setup.sharedState.SetDrainReleased(7)
	newMarker := newProposal(2, []byte("new marker"), nil)
	newMarker.drainMarker = true
	n.indexTracker.Lock()
	_, err = n.Propose(t.Context(), newMarker)
	n.indexTracker.Unlock()
	require.NoError(t, err)
	n.applier.ResolveDroppedFuture(old.commandID, ErrNotLeader)
	_, err = n.Propose(t.Context(), newProposal(3, []byte("must stay closed"), nil))
	require.ErrorIs(t, err, domain.ErrMaintenanceMode)
	n.applier.ResolveDroppedFuture(newMarker.commandID, ErrNotLeader)
	n.indexTracker.Lock()
	_, err = n.Propose(t.Context(), newProposal(4, []byte("new marker dropped"), nil))
	n.indexTracker.Unlock()
	require.NoError(t, err)
}
