package check

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAuditMetadataTimelineReadsStrictPredecessorAfterReconciliation(t *testing.T) {
	t.Parallel()

	bound := newChainBoundState()
	bound.logEvidence.replay = newTestReplayStore(t)
	const ledger, target, key = "L", "a:account", "class"
	// Replay reconciliation can append an earlier write after the order
	// fold has already reached the end of the proposal.
	require.NoError(t, bound.appendMetadata(ledger, target, key, 30, true))
	require.NoError(t, bound.appendMetadata(ledger, target, key, 10, true))
	require.NoError(t, bound.appendMetadata(ledger, target, key, 20, true))
	require.NoError(t, bound.appendMetadata(ledger, target, key, 20, false))

	check := func(at uint64, expected bool) {
		t.Helper()
		present, err := bound.metadataBefore(ledger, target, key, at)
		require.NoError(t, err)
		require.Equal(t, expected, present, "before log %d", at)
	}

	check(10, false) // Equal sequence is not a prior witness.
	check(20, true)
	check(30, false)
	check(31, true)

	// A speculative mutation and its later replacement at the same
	// sequence must both disappear if that order was skipped.
	require.NoError(t, bound.removeMetadata(ledger, target, key, 20))
	check(30, true)

	present, err := bound.metadataBefore(ledger, target, key+"x", 31)
	require.NoError(t, err)
	require.False(t, present, "a preceding physical key of another identity cannot satisfy this witness")
}
