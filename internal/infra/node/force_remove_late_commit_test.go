package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// TestForceRemoveNodeRefusesTargetOfUnappliedPromotion runs the real Run,
// Ready, WAL and FSM pipeline through a quorum loss with a promotion left in
// the leader's log. Voters are {1,2} and node 2 never answers, so promoting
// learner 3 cannot commit. Force-removing 3 first would let that promotion
// commit once 2 is removed too, re-adding 3 as a voter with a tombstone. The
// guard refuses it; the documented order then recovers the cluster.
func TestForceRemoveNodeRefusesTargetOfUnappliedPromotion(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	n, setup, m := startForceRemoveLateCommitNode(ctx, t)
	instance2 := []byte("0000000000000002")
	instance3 := []byte("0000000000000003")
	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", instance2, nil))
	require.NoError(t, n.AddLearner(ctx, 3, "node-3:7000", "node-3:8000", instance3, nil))

	// The sole voter commits the promotion of 2 alone. Node 2 never answers,
	// so the cluster has now lost its quorum.
	require.NoError(t, n.PromoteLearner(ctx, 2))
	require.ElementsMatch(t, []uint64{1, 2}, n.confState.Load().GetVoters())

	promotion := make(chan error, 1)
	go func() { promotion <- n.PromoteLearner(ctx, 3) }()
	promotionIndex := waitForConfChangeInWAL(t, n, raftpb.ConfChangeAddNode, 3)

	err := n.ForceRemoveNode(ctx, 3)
	require.ErrorIs(t, err, ErrForceRemovePendingConfChange,
		"force-removing the target of an unapplied promotion must be refused")
	require.ErrorContains(t, err, "ConfChangeAddNode of node 3")
	removed, err := m.IsRemoved(3, instance3)
	require.NoError(t, err)
	require.False(t, removed, "a refused force removal must not write a tombstone")

	select {
	case err := <-promotion:
		t.Fatalf("refused force removal ended pending promotion: %v", err)
	default:
	}

	// Removing the other unreachable voter makes node 1 a quorum. The
	// same promotion caller receives the committed and applied result.
	require.NoError(t, n.ForceRemoveNode(ctx, 2))
	require.NoError(t, receiveForceRemoveError(t, promotion))
	require.GreaterOrEqual(t, setup.fsm.LastPersistedIndex(), promotionIndex)
	require.ElementsMatch(t, []uint64{1, 3}, n.confState.Load().GetVoters())
	_, registered := m.PeerAddresses()[3]
	require.True(t, registered, "the late promotion must keep node 3's peer row")

	// Node 3 is now an unreachable voter with nothing pending, so the
	// operator's retry succeeds once the promotion has applied.
	require.NoError(t, forceRemoveOnceApplied(ctx, t, n, 3))

	require.ElementsMatch(t, []uint64{1}, n.confState.Load().GetVoters())
	_, confState, err := setup.wal.InitialState()
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{1}, confState.GetVoters())
	require.Empty(t, confState.GetLearners())
	_, registered = m.PeerAddresses()[3]
	require.False(t, registered)
	removed, err = m.IsRemoved(3, instance3)
	require.NoError(t, err)
	require.True(t, removed)

	// The single remaining voter serves quorum operations again.
	readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
	defer readCancel()
	_, err = n.ReadIndex(readCtx)
	require.NoError(t, err)
}

// startForceRemoveLateCommitNode runs a sole-voter node through the real Run,
// Ready, WAL and FSM pipeline with ConfChanges applied to its membership.
// Remote peers never answer.
func startForceRemoveLateCommitNode(ctx context.Context, t *testing.T) (*Node, *testApplierSetup, *membership.Membership) {
	t.Helper()

	var m *membership.Membership
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		return m.WriteConfChange(entry, session)
	})
	var err error
	m, err = membership.NewMembership(membership.NewPeerStore(setup.store), noopMemTransport{}, noopMemPool{},
		1, "node-1:7000", "node-1:8000", []byte("0000000000000001"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	n, err := NewNode(
		NodeConfig{
			NodeID:                 1,
			WalDir:                 setup.walDir,
			AdvertiseAddr:          "node-1:7000",
			ServiceAdvertiseAddr:   "node-1:8000",
			InstanceID:             []byte("0000000000000001"),
			TickInterval:           time.Millisecond,
			ProcessingTickInterval: time.Millisecond,
			MaintenanceInterval:    time.Hour,
		},
		newForceRemoveTransport(t), setup.applier, logging.Testing(),
		noop.NewMeterProvider().Meter("force-remove-late-commit"), setup.wal, setup.fsm,
		setup.applier.recovery, setup.applier.synchronizer,
		m, setup.responseSink,
	)
	require.NoError(t, err)

	ready := make(chan struct{})
	runErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Run outlives the test deadline until cleanup stops the node.
		runErr <- n.Run(context.WithoutCancel(ctx), ready)
	}()
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		require.NoError(t, n.Stop(stopCtx))
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Node.Run did not finish shutdown")
		}
	})
	select {
	case <-ready:
	case err := <-runErr:
		t.Fatalf("Node.Run exited before readiness: %v", err)
	case <-ctx.Done():
		t.Fatal("Node.Run did not become ready")
	}
	require.Eventually(t, n.IsLeader, 5*time.Second, time.Millisecond)

	return n, setup, m
}

// TestForceRemoveNodeAllowsTargetOfUnappliedRefresh covers the refresh a voter
// proposes for itself after a restart. With voters {1,2} and node 2 dead before
// its refresh commits, no other removal can let that refresh commit, so
// refusing it would block recovery forever. The late refresh leaves the Raft
// configuration unchanged and must not wire the removed node back.
func TestForceRemoveNodeAllowsTargetOfUnappliedRefresh(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	n, setup, m := startForceRemoveLateCommitNode(ctx, t)
	instance2 := []byte("0000000000000002")
	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", instance2, nil))
	require.NoError(t, n.PromoteLearner(ctx, 2))
	require.ElementsMatch(t, []uint64{1, 2}, n.confState.Load().GetVoters())

	refresh := make(chan error, 1)
	go func() {
		refresh <- n.RefreshMembership(ctx, 2, "node-2:7001", "node-2:8001", instance2, nil)
	}()
	refreshIndex := waitForConfChangeInWAL(t, n, raftpb.ConfChangeUpdateNode, 2)

	require.NoError(t, n.ForceRemoveNode(ctx, 2))
	require.NoError(t, receiveForceRemoveError(t, refresh))
	require.GreaterOrEqual(t, setup.fsm.LastPersistedIndex(), refreshIndex)
	require.ElementsMatch(t, []uint64{1}, n.confState.Load().GetVoters())
	require.Empty(t, n.confState.Load().GetLearners())
	_, wired := m.PeerAddresses()[2]
	require.False(t, wired, "a late refresh must not wire the force-removed node back")
	removed, err := m.IsRemoved(2, instance2)
	require.NoError(t, err)
	require.True(t, removed)

	readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
	defer readCancel()
	_, err = n.ReadIndex(readCtx)
	require.NoError(t, err)
}

// TestRemoveNodeVerifiesAbsence covers a target that is not in the Raft
// configuration yet. The operator removes the highest ordinal first and treats
// success as proof the node is gone. A pending learner addition must therefore
// be refused, or it commits after the other dead voters are removed and leaves
// a learner whose pod was deleted. With nothing pending, removal of an absent
// node succeeds without mutating anything.
func TestRemoveNodeVerifiesAbsence(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	n, setup, m := startForceRemoveLateCommitNode(ctx, t)
	require.NoError(t, n.RemoveNode(ctx, 9), "consensus removal of an absent node with nothing pending succeeds")
	require.NoError(t, n.ForceRemoveNode(ctx, 9), "force removal of an absent node with nothing pending succeeds")

	instance2 := []byte("0000000000000002")
	instance3 := []byte("0000000000000003")
	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", instance2, nil))
	require.NoError(t, n.PromoteLearner(ctx, 2))
	require.ElementsMatch(t, []uint64{1, 2}, n.confState.Load().GetVoters())

	// Node 2 never answers, so the learner addition of 3 cannot commit.
	addition := make(chan error, 1)
	go func() { addition <- n.AddLearner(ctx, 3, "node-3:7000", "node-3:8000", instance3, nil) }()
	additionIndex := waitForConfChangeInWAL(t, n, raftpb.ConfChangeAddLearnerNode, 3)

	err := n.ForceRemoveNode(ctx, 3)
	require.ErrorIs(t, err, ErrForceRemovePendingConfChange, "an absent node about to be added is not removed")
	require.ErrorContains(t, err, "ConfChangeAddLearnerNode of node 3")
	select {
	case err := <-addition:
		t.Fatalf("refused force removal ended pending addition: %v", err)
	default:
	}
	removed, err := m.IsRemoved(3, instance3)
	require.NoError(t, err)
	require.False(t, removed)

	// The consensus path refuses from its local check, without waiting for
	// the quorum its ReadIndex would need.
	removeCtx, removeCancel := context.WithTimeout(ctx, 5*time.Second)
	err = n.RemoveNode(removeCtx, 3)
	removeCancel()
	require.ErrorIs(t, err, ErrForceRemovePendingConfChange)

	// Removing the dead voter lets the addition commit; node 3 becomes a
	// learner and can then be removed.
	require.NoError(t, n.ForceRemoveNode(ctx, 2))
	require.NoError(t, receiveForceRemoveError(t, addition))
	require.GreaterOrEqual(t, setup.fsm.LastPersistedIndex(), additionIndex)
	require.Contains(t, n.confState.Load().GetLearners(), uint64(3))
	require.NoError(t, forceRemoveOnceApplied(ctx, t, n, 3))
	require.Empty(t, n.confState.Load().GetLearners())
	removed, err = m.IsRemoved(3, instance3)
	require.NoError(t, err)
	require.True(t, removed)
	require.NoError(t, n.ForceRemoveNode(ctx, 3), "repeating a completed removal succeeds")
}

// forceRemoveOnceApplied retries ForceRemoveNode while it reports a pending
// ConfChange. A ConfChange caller returns once the FSM applies the entry, but
// the scan treats it as pending until RawNode acknowledges that apply.
func forceRemoveOnceApplied(ctx context.Context, t *testing.T, n *Node, nodeID uint64) error {
	t.Helper()

	var err error
	require.Eventually(t, func() bool {
		err = n.ForceRemoveNode(ctx, nodeID)

		return !errors.Is(err, ErrForceRemovePendingConfChange)
	}, 10*time.Second, 10*time.Millisecond)

	return err
}

// waitForConfChangeInWAL returns the index of the first WAL entry proposing
// changeType for nodeID.
func waitForConfChangeInWAL(t *testing.T, n *Node, changeType raftpb.ConfChangeType, nodeID uint64) uint64 {
	t.Helper()

	var (
		index   uint64
		scanErr error
	)
	find := func() (uint64, error) {
		first, err := n.wal.FirstIndex()
		if err != nil {
			return 0, err
		}
		last, err := n.wal.LastIndex()
		if err != nil {
			return 0, err
		}
		if last < first {
			return 0, nil
		}
		entries, err := n.wal.Entries(first, last+1, ^uint64(0))
		if err != nil {
			return 0, err
		}
		for _, entry := range entries {
			cc, ok, err := membership.UnmarshalConfChangeV2(entry)
			if err != nil {
				return 0, err
			}
			if !ok {
				continue
			}
			for _, change := range cc.GetChanges() {
				if change.GetType() == changeType && change.GetNodeId() == nodeID {
					return entry.GetIndex(), nil
				}
			}
		}

		return 0, nil
	}
	require.Eventually(t, func() bool {
		index, scanErr = find()

		return scanErr != nil || index != 0
	}, 10*time.Second, time.Millisecond, "%s of node %d never reached the WAL", changeType, nodeID)
	require.NoError(t, scanErr)

	return index
}

// A leader can stop owning a reservation even though the next leader may
// still commit its entry. Verify both the RPC result and the retained suffix.
func TestConfChangeReservationEndsWhenLeaderStepsDown(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	n, setup, _ := startForceRemoveLateCommitNode(ctx, t)
	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", []byte("0000000000000002"), nil))
	require.NoError(t, n.PromoteLearner(ctx, 2))
	result := make(chan error, 1)
	go func() {
		result <- n.AddLearner(ctx, 3, "node-3:7000", "node-3:8000", []byte("0000000000000003"), nil)
	}()
	index := waitForConfChangeInWAL(t, n, raftpb.ConfChangeAddLearnerNode, 3)
	require.False(t, n.confChangeMu.TryReserveOrdinary(), "the uncommitted addition owns the reservation")

	require.NoError(t, n.execClusterCommand(ctx, true, func() error {
		status := n.rawNode.BasicStatus()
		heartbeat := msgWithIndex(raftpb.MsgHeartbeat, 2, 1, 0)
		heartbeat.Term = new(status.GetTerm() + 1)
		heartbeat.Commit = new(status.GetCommit())

		return n.rawNode.Step(heartbeat)
	}))

	require.ErrorIs(t, receiveForceRemoveError(t, result), ErrNotLeader)
	require.True(t, n.confChangeMu.TryReserveOrdinary(), "the previous leader released its reservation")
	n.confChangeMu.ReleaseOrdinary()
	require.Less(t, setup.fsm.LastPersistedIndex(), index)
	entries, err := n.wal.Entries(index, index+1, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, raftpb.EntryConfChangeV2, entries[0].GetType())
}
