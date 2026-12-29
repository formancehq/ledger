package state

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// TestCacheDivergenceAfterRestoreThenRestart reproduces the Antithesis
// restore-cycle divergence: a cluster bootstrapped from a restored checkpoint
// (cache zone wiped, applied index preserved, generation realigned from the
// applied index) keeps applying entries, then one node restarts before the
// first post-restore rotation. The restarted node must restore the same cache
// generations as the node that never restarted.
func TestCacheDivergenceAfterRestoreThenRestart(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		preRestoreTxs int
		restoreGen    uint64
	}{
		{name: "odd restore generation", preRestoreTxs: 14, restoreGen: 1},
		{name: "even restore generation", preRestoreTxs: 24, restoreGen: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runRestoreThenRestartScenario(t, tc.preRestoreTxs, tc.restoreGen)
		})
	}
}

func runRestoreThenRestartScenario(t *testing.T, preRestoreTxs int, restoreGen uint64) {
	t.Helper()

	const threshold = 10
	const ledgerA = "ledger-a"
	const ledgerB = "ledger-b"

	leader, leaderStore, _ := newTestMachineWithThreshold(t, threshold)
	follower, followerStore, _ := newTestMachineWithThreshold(t, threshold)
	installTestClusterPolicy(leader)
	installTestClusterPolicy(follower)
	ctx := context.Background()

	nextIndex := uint64(1)

	applyOnBoth := func(t *testing.T, orders ...*raftcmdpb.Order) string {
		t.Helper()

		proposal := buildProposalWithLeaderPreloads(t, leader, leaderStore, nextIndex, threshold, orders...)
		proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes,
			deleteLedgerPlans(t, leader, leaderStore, nextIndex, orders...)...)
		entry := mustMakeEntry(t, nextIndex, proposal)

		resultL, err := leader.ApplyEntries(ctx, leaderStore, entry)
		require.NoError(t, err, "leader apply entry %d", nextIndex)

		resultF, err := follower.ApplyEntries(ctx, followerStore, entry)
		require.NoError(t, err, "follower apply entry %d", nextIndex)

		leaderErr := resultErrorString(resultL)
		followerErr := resultErrorString(resultF)
		require.Equalf(t, leaderErr, followerErr, "DIVERGENCE at entry %d", nextIndex)

		nextIndex++

		return leaderErr
	}
	mustApplyOnBoth := func(t *testing.T, orders ...*raftcmdpb.Order) {
		t.Helper()
		require.Empty(t, applyOnBoth(t, orders...), "entry %d must apply", nextIndex)
	}

	mustApplyOnBoth(t, createLedgerOrder(ledgerA))
	for range preRestoreTxs {
		mustApplyOnBoth(t, createTransactionOrder(ledgerA, true, newPosting("world", "users:a", "COIN", 100)))
	}
	restoreIndex := nextIndex - 1

	// Backup + cross-cluster restore of both stores, then the restored boot
	// path: cache reset + RestoreFromStore realigns the generation from the
	// applied index because the cache meta key is gone.
	for _, store := range []*dal.Store{leaderStore, followerStore} {
		require.NoError(t, attributes.PrepareForBackup(store))
	}
	for _, m := range []struct {
		machine *Machine
		store   *dal.Store
	}{{leader, leaderStore}, {follower, followerStore}} {
		m.machine.Registry.Cache.Reset()
		require.NoError(t, m.machine.cacheSnapshotter.RestoreFromStore(m.store))
	}
	require.Equal(t, restoreGen, leader.Registry.Cache.CurrentGeneration(), "restore index %d", restoreIndex)
	require.Equal(t, restoreGen, follower.Registry.Cache.CurrentGeneration())

	// Post-restore writes in the restored generation: create and soft-delete
	// ledger B, fund another account on ledger A.
	mustApplyOnBoth(t, createLedgerOrder(ledgerB))
	mustApplyOnBoth(t, deleteLedgerOrder(ledgerB))
	mustApplyOnBoth(t, createTransactionOrder(ledgerA, true, newPosting("world", "users:b", "COIN", 100)))

	describe := func(m *Machine) string {
		return fmt.Sprintf("gen=%d bases=%d/%d ledgers gen0=%d gen1=%d volumes gen0=%d gen1=%d",
			m.Registry.Cache.CurrentGeneration(), m.Registry.Cache.BaseIndex.Gen0, m.Registry.Cache.BaseIndex.Gen1,
			m.Registry.Cache.Ledgers.Gen0().Size(), m.Registry.Cache.Ledgers.Gen1().Size(),
			m.Registry.Cache.Volumes.Gen0().Size(), m.Registry.Cache.Volumes.Gen1().Size())
	}
	t.Logf("leader before follower restart: %s", describe(leader))

	// Follower restarts before the first post-restore rotation.
	follower.Registry.Cache.Reset()
	require.NoError(t, follower.cacheSnapshotter.RestoreFromStore(followerStore))
	t.Logf("follower after restart:         %s", describe(follower))

	require.Equal(t, leader.Registry.Cache.CurrentGeneration(), follower.Registry.Cache.CurrentGeneration())
	require.Equal(t, describe(leader), describe(follower),
		"restarted node must restore the same cache generations as the live node")

	// Cross the next rotation with leader-computed preloads, then re-create
	// the soft-deleted ledger: both nodes must reject it as deleted.
	for nextIndex <= (restoreGen+1)*threshold+2 {
		mustApplyOnBoth(t, createTransactionOrder(ledgerA, true, newPosting("users:a", "users:b", "COIN", 1)))
	}
	require.Greater(t, leader.Registry.Cache.CurrentGeneration(), restoreGen)

	leaderErr := applyOnBoth(t, createLedgerOrder(ledgerB))
	require.Equal(t, (&domain.ErrLedgerDeleted{Name: ledgerB}).Error(), leaderErr)

	verifyVolumeConsistency(t, leader, leaderStore, follower, followerStore)
}

// deleteLedgerPlans declares, from the leader's cache view, the LedgerInfo and
// Boundary coverage a DeleteLedger order reads; buildProposalWithLeaderPreloads
// only covers CreateLedger and Apply orders.
func deleteLedgerPlans(t *testing.T, leader *Machine, leaderStore *dal.Store, nextIndex uint64, orders ...*raftcmdpb.Order) []*raftcmdpb.AttributeCoverage {
	t.Helper()

	handle, err := leaderStore.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()

	var plans []*raftcmdpb.AttributeCoverage
	for _, order := range orders {
		ls := order.GetLedgerScoped()
		if ls == nil || ls.GetDeleteLedger() == nil {
			continue
		}
		canonical := domain.LedgerKey{Name: ls.GetLedger()}.Bytes()
		id, tag := attributes.MakeKey(canonical)
		attrID := &raftcmdpb.AttributeID{Id: id[:], Tag: tag}

		if leader.Registry.Cache.Ledgers.CheckCache(nextIndex, id) == cache.CacheHit {
			plans = append(plans, declareTestPlan(id, dal.SubAttrLedger))
		} else {
			info, err := leader.Registry.Attrs.Ledger.Get(handle, canonical)
			require.NoError(t, err)
			require.NotNil(t, info)
			plans = append(plans, preloadTestPlan(attrID, dal.SubAttrLedger, rawPreloadNoT(dal.SubAttrLedger, info)))
		}

		if leader.Registry.Cache.Boundaries.CheckCache(nextIndex, id) == cache.CacheHit {
			plans = append(plans, declareTestPlan(id, dal.SubAttrBoundary))
		} else {
			boundaries, err := leader.Registry.Attrs.Boundary.Get(handle, canonical)
			require.NoError(t, err)
			if boundaries != nil {
				plans = append(plans, preloadTestPlan(attrID, dal.SubAttrBoundary, rawPreloadNoT(dal.SubAttrBoundary, boundaries)))
			} else {
				plans = append(plans, declareTestPlan(id, dal.SubAttrBoundary))
			}
		}
	}

	return plans
}
