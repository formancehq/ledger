package node

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestReplicateForcedRemovalFencesOrdinalUntilCommit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	n, setup, m := startForceRemoveLateCommitNode(ctx, t)
	oldIdentity := []byte("0000000000000002")
	newIdentity := []byte("1000000000000002")

	require.NoError(t, n.AddLearner(ctx, 2, "node-2:7000", "node-2:8000", oldIdentity, nil))
	require.NoError(t, n.PromoteLearner(ctx, 2))
	// The second voter never responds. Removing it locally restores quorum.
	require.NoError(t, n.ForceRemoveNode(ctx, 2))
	require.Equal(t, []uint64{1}, n.confState.Load().GetVoters())
	pending, err := m.PeerStore().PendingForceRemovals()
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, uint64(2), pending[0].NodeID)
	require.Equal(t, oldIdentity, pending[0].InstanceID)
	require.ErrorIs(t, n.AddLearner(ctx, 2, "new:7000", "new:8000", newIdentity, nil), ErrForceRemovalReplicationPending)

	require.NoError(t, n.ReplicateForcedRemovals(ctx))
	confirmed := waitForConfChangeInWAL(t, n, raftpb.ConfChangeRemoveNode, 2)
	require.NoError(t, setup.fsm.WaitForApplied(ctx, confirmed))
	pending, err = m.PeerStore().PendingForceRemovals()
	require.NoError(t, err)
	require.Empty(t, pending)
	removed, err := m.IsRemoved(2, oldIdentity)
	require.NoError(t, err)
	require.True(t, removed, "replication must keep the original incarnation fenced")
	require.NoError(t, n.AddLearner(ctx, 2, "new:7000", "new:8000", newIdentity, nil))
	require.Equal(t, []uint64{2}, n.confState.Load().GetLearners())
}
