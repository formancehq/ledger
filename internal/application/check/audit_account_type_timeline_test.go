package check

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAuditAccountTypeTimelinePreservesAppendOrder(t *testing.T) {
	t.Parallel()

	bound := newChainBoundState()
	bound.logEvidence.replay = newTestReplayStore(t)
	require.NoError(t, bound.appendAccountType("L", "customer", 10, true))
	require.NoError(t, bound.appendAccountType("L", "customer", 30, true))
	require.NoError(t, bound.appendAccountType("L", "customer-x", 30, true))
	require.NoError(t, bound.appendAccountType("L", "customer", 20, false))

	before, err := bound.accountTypeBefore("L", "customer", 20)
	require.NoError(t, err)
	require.True(t, before, "the current mutation is excluded")

	after, err := bound.accountTypeBefore("L", "customer", 31)
	require.NoError(t, err)
	require.False(t, after, "a later append must dominate even with an older log sequence")

	other, err := bound.accountTypeBefore("L", "customer-x", 31)
	require.NoError(t, err)
	require.True(t, other, "truncating one timeline must not affect another")
}
