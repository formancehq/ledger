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

	m := newTestMembership(t)
	instance2 := []byte("0000000000000002")
	instance3 := []byte("0000000000000003")
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		return m.WriteConfChange(entry, session)
	})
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
		runErr <- n.Run(context.Background(), ready)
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
	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", instance2, nil))
	require.NoError(t, n.AddLearner(ctx, 3, "node-3:7000", "node-3:8000", instance3, nil))

	// The sole voter commits the promotion of 2 alone. Node 2 never answers,
	// so the cluster has now lost its quorum.
	require.NoError(t, n.PromoteLearner(ctx, 2))
	require.ElementsMatch(t, []uint64{1, 2}, n.confState.Load().GetVoters())

	promotion := make(chan error, 1)
	go func() { promotion <- n.PromoteLearner(ctx, 3) }()
	promotionIndex := waitForConfChangeInWAL(t, n, raftpb.ConfChangeAddNode, 3)

	err = n.ForceRemoveNode(ctx, 3)
	require.ErrorIs(t, err, ErrForceRemovePendingConfChange,
		"force-removing the target of an unapplied promotion must be refused")
	require.ErrorContains(t, err, "ConfChangeAddNode of node 3")
	removed, err := m.IsRemoved(3, instance3)
	require.NoError(t, err)
	require.False(t, removed, "a refused force removal must not write a tombstone")

	// The refused call still preempted the promotion's caller; the entry
	// remains in the log.
	select {
	case err := <-promotion:
		require.ErrorIs(t, err, membership.ErrConfChangePreempted)
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("PromoteLearner was not preempted")
	}

	// Removing the other unreachable voter makes node 1 a quorum. The
	// preempted promotion then commits and applies without a waiter.
	require.NoError(t, n.ForceRemoveNode(ctx, 2))
	require.Eventually(t, func() bool {
		return setup.fsm.LastPersistedIndex() >= promotionIndex
	}, 10*time.Second, time.Millisecond, "the preempted promotion did not apply after quorum shrank")
	require.ElementsMatch(t, []uint64{1, 3}, n.confState.Load().GetVoters())
	_, registered := m.PeerAddresses()[3]
	require.True(t, registered, "the late promotion must keep node 3's peer row")

	// Node 3 is now an unreachable voter with nothing pending, so the
	// operator's retry succeeds once the promotion has applied.
	require.Eventually(t, func() bool {
		err := n.ForceRemoveNode(ctx, 3)
		if errors.Is(err, ErrForceRemovePendingConfChange) {
			return false
		}
		require.NoError(t, err)

		return true
	}, 10*time.Second, 10*time.Millisecond)

	require.ElementsMatch(t, []uint64{1}, n.confState.Load().GetVoters())
	snapshot, err := setup.wal.Snapshot()
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{1}, snapshot.GetMetadata().GetConfState().GetVoters())
	require.Empty(t, snapshot.GetMetadata().GetConfState().GetLearners())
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

// waitForConfChangeInWAL returns the index of the first WAL entry proposing
// changeType for nodeID.
func waitForConfChangeInWAL(t *testing.T, n *Node, changeType raftpb.ConfChangeType, nodeID uint64) uint64 {
	t.Helper()

	var index uint64
	require.Eventually(t, func() bool {
		first, err := n.wal.FirstIndex()
		require.NoError(t, err)
		last, err := n.wal.LastIndex()
		require.NoError(t, err)
		if last < first {
			return false
		}
		entries, err := n.wal.Entries(first, last+1, ^uint64(0))
		require.NoError(t, err)
		for _, entry := range entries {
			cc, ok, err := membership.UnmarshalConfChangeV2(entry)
			require.NoError(t, err)
			if !ok {
				continue
			}
			for _, change := range cc.GetChanges() {
				if change.GetType() == changeType && change.GetNodeId() == nodeID {
					index = entry.GetIndex()

					return true
				}
			}
		}

		return false
	}, 10*time.Second, time.Millisecond, "%s of node %d never reached the WAL", changeType, nodeID)

	return index
}
