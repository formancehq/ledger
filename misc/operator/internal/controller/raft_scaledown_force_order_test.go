package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// The leader refuses to force-remove a node whose pending promotion would
// re-add it, until the other crashed voters are gone and the promotion
// applies. The highest ordinal comes first, so failing fast would retry the
// refused node forever.
func TestForceRemoveCrashedNodesDefersRefusedNode(t *testing.T) {
	t.Parallel()

	refused := errors.New("an unapplied configuration change targets this node")
	removed := map[int32]bool{}
	var calls []int32
	remove := func(nodeID int32) error {
		calls = append(calls, nodeID)
		if nodeID == 3 && !removed[2] {
			return refused
		}
		removed[nodeID] = true

		return nil
	}

	err := forceRemoveCrashedNodes(context.Background(), []nodeToRemove{
		{ordinal: 2, nodeID: 3, crashed: true},
		{ordinal: 1, nodeID: 2, crashed: true},
	}, remove)
	require.NoError(t, err)
	require.Equal(t, []int32{3, 2, 3}, calls)
	require.True(t, removed[2])
	require.True(t, removed[3])
}

func TestForceRemoveCrashedNodesReturnsPersistentFailure(t *testing.T) {
	t.Parallel()

	persistent := errors.New("leader unavailable")
	var calls []int32
	err := forceRemoveCrashedNodes(context.Background(), []nodeToRemove{
		{ordinal: 2, nodeID: 3, crashed: true},
		{ordinal: 1, nodeID: 2, crashed: true},
	}, func(nodeID int32) error {
		calls = append(calls, nodeID)
		if nodeID == 3 {
			return persistent
		}

		return nil
	})
	require.ErrorIs(t, err, persistent)
	require.Equal(t, []int32{3, 2, 3}, calls, "the other node is still removed and the failure retried once")
}

// A retry can only succeed after another crashed node is removed, so a pass
// without any removal returns the first error instead of repeating it.
func TestForceRemoveCrashedNodesDoesNotRetryWithoutProgress(t *testing.T) {
	t.Parallel()

	refused := errors.New("an unapplied configuration change targets this node")
	var calls []int32
	err := forceRemoveCrashedNodes(context.Background(), []nodeToRemove{
		{ordinal: 2, nodeID: 3, crashed: true},
	}, func(nodeID int32) error {
		calls = append(calls, nodeID)

		return refused
	})
	require.ErrorIs(t, err, refused)
	require.Equal(t, []int32{3}, calls)
}
