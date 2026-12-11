package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestBloomRevision(t *testing.T) {
	t.Parallel()

	rev, ok := bloomRevision("ok 7")
	require.True(t, ok)
	require.Equal(t, uint64(7), rev)

	for _, line := range []string{"ok", "ok 0", "ok x", "err", "invariant: malformed bloom request", ""} {
		_, ok := bloomRevision(line)
		require.False(t, ok, line)
	}
}

func TestBloomChangePolicyMatches(t *testing.T) {
	t.Parallel()

	policy := &commonpb.ClusterPolicy{
		Revision:     2,
		BloomVolumes: &commonpb.BloomTypeConfig{ExpectedKeys: 500_000, FpRate: 0.05},
	}

	require.True(t, bloomChange{category: "volumes", expectedKeys: 500_000, fpRate: "0.05"}.policyMatches(policy))
	require.False(t, bloomChange{category: "volumes", expectedKeys: 500_000, fpRate: "0.01"}.policyMatches(policy))
	require.False(t, bloomChange{category: "volumes", expectedKeys: 1_000_000, fpRate: "0.05"}.policyMatches(policy))
	require.True(t, bloomChange{category: "transactions", expectedKeys: 0, fpRate: "0.01"}.policyMatches(policy), "an absent filter is disabled")
	require.False(t, bloomChange{category: "volumes", expectedKeys: 0, fpRate: "0.01"}.policyMatches(policy))
	require.False(t, bloomChange{category: "ledgers", expectedKeys: 0, fpRate: "0.01"}.policyMatches(policy), "unknown category")
}
