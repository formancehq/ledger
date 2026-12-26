package node

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestReplicateForcedRemovalsWaitsForLeaderReady(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		n := newConfiguredPeersTestNode(t)
		n.lastSoftState.Store(&raft.SoftState{Lead: 1, RaftState: raft.StateLeader})
		cs := &raftpb.ConfState{Voters: []uint64{1}}
		n.confState.Store(cs)
		require.NoError(t, n.wal.PersistForcedConfState(cs, &raftcmdpb.RemovedMemberEntry{
			NodeId: 2, InstanceId: []byte("0000000000000002"), Reason: "force",
		}))
		generation := pendingLeaderReady(t, n)

		result := make(chan error, 1)
		go func() { result <- n.ReplicateForcedRemovals(t.Context()) }()
		synctest.Wait()
		require.Empty(t, result)

		generation.cancelAndWait()
		require.ErrorIs(t, receiveForceRemoveError(t, result), ErrNotLeader)
		require.Len(t, n.wal.PendingForcedRemovals(), 1)
	})
}

func TestReplicateForcedRemovalFencesOrdinalUntilCommit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	n, setup, m := startForceRemoveLateCommitNode(ctx, t)
	oldIdentity := []byte("0000000000000002")
	newIdentity := []byte("1000000000000002")

	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", oldIdentity, nil))
	require.NoError(t, n.PromoteLearner(ctx, 2))
	promotionIndex := waitForConfChangeInWAL(t, n, raftpb.ConfChangeAddNode, 2)
	// PromoteLearner can return before RawNode acknowledges the apply.
	// ForceRemoveNode still treats the promotion as pending until that acknowledgment.
	require.Eventually(t, func() bool {
		return n.lastRaftApplied.Load() >= promotionIndex
	}, 5*time.Second, time.Millisecond, "Raft did not acknowledge promotion at index %d", promotionIndex)
	// The second voter never responds. Removing it locally restores quorum.
	require.NoError(t, n.ForceRemoveNode(ctx, 2))
	require.Equal(t, []uint64{1}, n.confState.Load().GetVoters())
	pending := n.wal.PendingForcedRemovals()
	require.Len(t, pending, 1)
	require.Equal(t, uint64(2), pending[0].GetNodeId())
	require.Equal(t, oldIdentity, pending[0].GetInstanceId())
	require.ErrorIs(t, n.AddLearner(ctx, 2, "new:7000", "new:8000", newIdentity, nil), ErrForceRemovalReplicationPending)

	require.EventuallyWithT(t, func(t *assert.CollectT) {
		require.NoError(t, n.ReplicateForcedRemovals(ctx))
		require.Empty(t, n.wal.PendingForcedRemovals())
	}, 10*time.Second, 10*time.Millisecond)
	confirmed := waitForConfChangeInWAL(t, n, raftpb.ConfChangeRemoveNode, 2)
	require.NoError(t, setup.fsm.WaitForApplied(ctx, confirmed))
	pending = n.wal.PendingForcedRemovals()
	require.Empty(t, pending)
	removed, err := m.IsRemoved(2, oldIdentity)
	require.NoError(t, err)
	require.True(t, removed, "replication must keep the original incarnation fenced")
	require.NoError(t, n.AddLearner(ctx, 2, "new:7000", "new:8000", newIdentity, nil))
	require.Equal(t, []uint64{2}, n.confState.Load().GetLearners())
}

func TestReplicateForcedRemovalsSkipsConfiguredReplacement(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	n, _, peers := startForceRemoveLateCommitNode(ctx, t)
	oldIdentity := []byte("0000000000000002")
	newIdentity := []byte("1000000000000002")
	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", oldIdentity, nil))
	require.NoError(t, n.ForceRemoveNode(ctx, 2))

	// Simulate replay of a replacement admitted by a leader that had never
	// seen the local force-removal record. Bypass this leader's admission gate.
	payload, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{
		RaftAddress: "replacement:7000", ServiceAddress: "replacement:8000", InstanceID: newIdentity,
	})
	require.NoError(t, err)
	require.NoError(t, n.execClusterCommand(ctx, false, func() error {
		return n.proposeConfChange(&raftpb.ConfChangeV2{
			Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeAddLearnerNode), NodeId: new(uint64(2))}},
			Context: payload,
		})
	}))
	require.EventuallyWithT(t, func(t *assert.CollectT) {
		identity, ok := peers.GetInstanceID(2)
		require.True(t, ok)
		require.Equal(t, newIdentity, identity)
	}, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, n.ReplicateForcedRemovals(ctx))
	require.Equal(t, []uint64{2}, n.confState.Load().GetLearners())
	require.Len(t, n.wal.PendingForcedRemovals(), 1, "an active replacement must not receive a confirming removal")
}
