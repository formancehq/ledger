package check

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAuditPointEvidencePreservesClaimAndRevertOrdering(t *testing.T) {
	t.Parallel()

	bound := newChainBoundState()
	bound.logEvidence.replay = newTestReplayStore(t)

	// A replay-confirmed claim can be found after a later provisional
	// claim. Its earlier sequence must win, independent of write order.
	require.NoError(t, bound.observeClaim("L", "ref", 40))
	require.NoError(t, bound.observeClaim("L", "ref", 20))
	require.NoError(t, bound.observeClaim("L", "ref", 30))
	seq, found, err := bound.referenceClaim("L", "ref")
	require.NoError(t, err)
	require.True(t, found)
	require.EqualValues(t, 20, seq)

	// Owner and revert witnesses deliberately retain the first observation.
	require.NoError(t, bound.observeOwner("L", "ref", 0))
	require.NoError(t, bound.observeOwner("L", "ref", 2))
	require.NoError(t, bound.observeOwner("L", "ref", 1))
	owner, err := bound.referenceOwner("L", "ref")
	require.NoError(t, err)
	require.EqualValues(t, 2, owner)

	require.NoError(t, bound.observeRevert("L", 5, 40))
	require.NoError(t, bound.observeRevert("L", 5, 20))
	seq, found, err = bound.firstRevert("L", 5)
	require.NoError(t, err)
	require.True(t, found)
	require.EqualValues(t, 40, seq)

	_, found, err = bound.firstRevert("other", 5)
	require.NoError(t, err)
	require.False(t, found)
}
