package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"hegel.dev/go/hegel"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

func TestBloomMatches(t *testing.T) {
	t.Parallel()

	policy := &commonpb.ClusterPolicy{
		Revision:     2,
		BloomVolumes: &commonpb.BloomTypeConfig{ExpectedKeys: 500_000, FpRate: 0.05},
	}

	require.True(t, bloomMatches(bloomConfig(policy, "volumes"), 500_000, "0.05"))
	require.False(t, bloomMatches(bloomConfig(policy, "volumes"), 500_000, "0.01"))
	require.False(t, bloomMatches(bloomConfig(policy, "volumes"), 1_000_000, "0.05"))
	require.True(t, bloomMatches(bloomConfig(policy, "transactions"), 0, "0.01"), "an absent filter is disabled")
	require.False(t, bloomMatches(bloomConfig(policy, "volumes"), 0, "0.01"))
	for _, category := range bloomCategories {
		require.NotPanics(t, func() { bloomConfig(policy, category) }, category)
	}
}

func TestGenPolicyChange(t *testing.T) {
	t.Parallel()

	current := oracle.ClusterPolicy{Revision: 4, QueryCheckpointLimit: 10, Metadata: oracle.MetadataLimits{
		MaxEntries: 128, MaxKeyBytes: 256, MaxValueBytes: 16 << 10, MaxEntityBytes: 64 << 10, MaxCommandBytes: 1 << 20,
	}}
	tech := technicalSettings{rotationThreshold: 50, hashAlgorithm: commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3, backupHistoryLimit: 100}
	used := []uint64{24 * microsPerHour}
	settings := map[string]bool{}

	hegel.Test(t, func(ht *hegel.T) {
		src := generation.NewSource(ht)
		for range 2000 {
			checkGeneratedChange(t, genPolicyChange(src, current, tech, used), tech, used, settings)
		}
	}, hegel.WithTestCases(1), hegel.WithDatabase(""), hegel.WithBackend(hegel.BackendURandom))

	require.Equal(t, map[string]bool{
		"bloom": true, "idempotency": true, "query": true, "metadata": true,
		"rotation": true, "hash": true, "backup": true,
	}, settings)
}

func checkGeneratedChange(t *testing.T, change policyChange, tech technicalSettings, used []uint64, settings map[string]bool) {
	t.Helper()
	{
		settings[strings.Split(change.setting, "-")[0]] = true
		require.Equal(t, uint64(5), change.policy.Revision)
		require.True(t, strings.HasPrefix(change.request(), "policy 5 "+change.setting), change.request())

		m := change.policy.Metadata
		require.LessOrEqual(t, m.MaxKeyBytes, m.MaxEntityBytes)
		require.LessOrEqual(t, m.MaxValueBytes, m.MaxEntityBytes)
		require.LessOrEqual(t, m.MaxEntityBytes, m.MaxCommandBytes)
		require.NotZero(t, change.policy.QueryCheckpointLimit)

		if change.setting == "idempotency-ttl" {
			require.False(t, slices.Contains(used, change.ttl), "a TTL is never reused")
			require.True(t, change.matches(&commonpb.ClusterPolicy{IdempotencyTtlMicros: change.ttl}))
		}
		switch change.setting {
		case "rotation-threshold":
			require.NotEqual(t, tech.rotationThreshold, change.technical.rotationThreshold)
			require.True(t, change.matches(&commonpb.ClusterPolicy{RotationThreshold: change.technical.rotationThreshold}))
			require.False(t, change.matches(&commonpb.ClusterPolicy{RotationThreshold: tech.rotationThreshold}))
		case "hash-algorithm":
			require.Equal(t, []string{"xxh3"}, change.args)
			require.True(t, change.matches(&commonpb.ClusterPolicy{HashAlgorithm: commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3}))
			require.False(t, change.matches(&commonpb.ClusterPolicy{HashAlgorithm: tech.hashAlgorithm}))
		case "backup-history-limit":
			require.NotEqual(t, tech.backupHistoryLimit, change.technical.backupHistoryLimit)
			require.True(t, change.matches(&commonpb.ClusterPolicy{BackupHistoryLimit: change.technical.backupHistoryLimit}))
			require.False(t, change.matches(&commonpb.ClusterPolicy{BackupHistoryLimit: tech.backupHistoryLimit}))
		default:
			require.Equal(t, tech, change.technical, "only a technical change moves a technical setting")
		}
		if change.setting == "metadata-limits" || change.setting == "query-checkpoint-limit" {
			committed := &commonpb.ClusterPolicy{
				Revision:                    5,
				QueryCheckpointLimit:        change.policy.QueryCheckpointLimit,
				MetadataMaxEntriesPerEntity: m.MaxEntries, MetadataMaxKeyBytes: m.MaxKeyBytes,
				MetadataMaxValueBytes: m.MaxValueBytes, MetadataMaxEntityBytes: m.MaxEntityBytes,
				MetadataMaxCommandBytes: m.MaxCommandBytes,
			}
			require.True(t, change.matches(committed))
			committed.QueryCheckpointLimit++
			require.False(t, change.matches(committed))
		}
	}
}

func metadataSave(addr, key string) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: "L",
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{AddMetadata: &commonpb.SaveMetadataCommand{
			Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: addr}}},
			Metadata: map[string]*commonpb.MetadataValue{key: commonpb.NewStringValue("v")},
		}}},
	}}}
}

func pendingTightening(ticket uint64) *pendingPolicy {
	return &pendingPolicy{ticket: ticket, change: policyChange{policy: oracle.ClusterPolicy{Revision: 2, Metadata: oracle.MetadataLimits{
		MaxEntries: 4, MaxKeyBytes: 1, MaxValueBytes: 4, MaxEntityBytes: 8, MaxCommandBytes: 16,
	}}}}
}

func pendingHead(ticket, observeTicket uint64, bulk oracle.Bulk) *pendingObservation {
	return &pendingObservation{obs: observation{ticket: ticket, observeTicket: observeTicket, bulk: bulk}}
}

func TestPlacePendingPolicy(t *testing.T) {
	t.Parallel()

	loose := oracle.NewGlobalState().WithPolicy(oracle.ClusterPolicy{Revision: 1, Metadata: oracle.MetadataLimits{
		MaxEntries: 4, MaxKeyBytes: 8, MaxValueBytes: 4, MaxEntityBytes: 8, MaxCommandBytes: 16,
	}})
	longKey := oracle.Bulk{Requests: []*servicepb.Request{metadataSave("a:1", "kk")}}

	t.Run("a success both policies explain leaves the change pending", func(t *testing.T) {
		t.Parallel()
		c := &Checker{modelState: loose, pendingPolicy: pendingTightening(5)}
		c.placePendingPolicy(pendingHead(6, 7, oracle.Bulk{}))
		require.NotNil(t, c.pendingPolicy)
	})

	t.Run("a success only the old policy explains leaves it pending", func(t *testing.T) {
		t.Parallel()
		c := &Checker{modelState: loose, pendingPolicy: pendingTightening(5)}
		c.placePendingPolicy(pendingHead(6, 7, longKey))
		require.NotNil(t, c.pendingPolicy)
		require.Equal(t, uint64(1), c.modelState.Policy().Revision)
	})

	tight := oracle.NewGlobalState().WithPolicy(oracle.ClusterPolicy{Revision: 1, Metadata: pendingTightening(0).change.policy.Metadata})
	loosening := func(ticket uint64) *pendingPolicy {
		p := pendingTightening(ticket)
		p.change.policy.Metadata.MaxKeyBytes = 8

		return p
	}

	t.Run("a success only the new policy explains places it first", func(t *testing.T) {
		t.Parallel()
		c := &Checker{modelState: tight, pendingPolicy: loosening(5)}
		c.placePendingPolicy(pendingHead(6, 7, longKey))
		require.Nil(t, c.pendingPolicy)
		require.Equal(t, uint64(2), c.modelState.Policy().Revision)
	})

	t.Run("a success observed before the request cannot follow it", func(t *testing.T) {
		t.Parallel()
		c := &Checker{modelState: tight, pendingPolicy: loosening(5)}
		c.placePendingPolicy(pendingHead(3, 4, longKey))
		require.NotNil(t, c.pendingPolicy)
	})

	t.Run("a bulk dispatched after the confirmation follows the change", func(t *testing.T) {
		t.Parallel()
		p := pendingTightening(5)
		p.confirmedAt = 8
		c := &Checker{modelState: loose, pendingPolicy: p}
		c.placePendingPolicy(pendingHead(9, 10, oracle.Bulk{}))
		require.Nil(t, c.pendingPolicy)
	})
}

func TestSettlePendingPolicy(t *testing.T) {
	t.Parallel()

	newChecker := func() *Checker {
		p := pendingTightening(5)
		p.confirmedAt = 8

		return &Checker{
			modelState:    oracle.NewGlobalState(),
			pendingPolicy: p,
			inflight:      map[uint64]oracle.Bulk{},
			reads:         map[uint64]struct{}{},
		}
	}

	c := newChecker()
	c.inflight[7] = oracle.Bulk{}
	c.settlePendingPolicy()
	require.NotNil(t, c.pendingPolicy, "a bulk dispatched before the confirmation may still precede the change")

	c = newChecker()
	c.pending = []*pendingObservation{pendingHead(6, 9, oracle.Bulk{})}
	c.settlePendingPolicy()
	require.NotNil(t, c.pendingPolicy, "a buffered success dispatched before the confirmation is still undecided")

	c = newChecker()
	c.inflight[9] = oracle.Bulk{}
	c.settlePendingPolicy()
	require.Nil(t, c.pendingPolicy)
	require.Equal(t, uint64(2), c.modelState.Policy().Revision)
}
