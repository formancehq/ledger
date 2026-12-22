package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestWaitForRemovalAppliedKeepsAdmissionBarrierAfterCallerStopsWaiting(t *testing.T) {
	t.Parallel()

	setup := newTestApplierSetup(t)
	runDone := make(chan struct{})
	t.Cleanup(func() { close(runDone) })

	n := &Node{
		fsm:        setup.fsm,
		membership: newTestMembership(t),
		logger:     logging.Testing(),
		runDone:    runDone,
	}

	instanceID := []byte("0123456789abcdef")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := n.waitForRemovalApplied(ctx, 3, instanceID, 42)
	var committedErr *RemoveNodeCommittedError
	require.ErrorAs(t, err, &committedErr)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, uint64(3), committedErr.NodeID)
	require.Equal(t, uint64(42), committedErr.CommittedIndex)
	require.Equal(
		t,
		"node 3 removal committed at raft index 42; durable FSM application is still pending",
		committedErr.Error(),
	)

	pending, ok := n.pendingRemovals.load(3, 42)
	require.True(t, ok)
	require.Equal(t, instanceID, pending.instanceID)
	require.Equal(t, uint64(42), pending.committedIndex)
	require.True(t, n.isRemovalPending(3, instanceID),
		"the removed live pod must remain blocked until the tombstone's FSM index is durable")

	otherInstance := []byte("fedcba9876543210")
	require.False(t, n.isRemovalPending(3, otherInstance),
		"a fresh pod identity at the reused ordinal is not covered by the old removal barrier")
	require.False(t, errors.Is(err, ErrNodeNotInCluster))
}

func TestTrackCommittedRemovalClearsBarrierAfterDurableApplyWithoutCaller(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		setup := newTestApplierSetup(t)
		runDone := make(chan struct{})
		t.Cleanup(func() { close(runDone) })
		m := newTestMembership(t)
		instanceID := []byte("0123456789abcdef")
		require.NoError(t, m.UnregisterAndBlacklist(3, instanceID, 1))

		n := &Node{
			fsm:        setup.fsm,
			membership: m,
			logger:     logging.Testing(),
			runDone:    runDone,
		}

		_, err := n.trackCommittedRemoval(3, instanceID, 1)
		require.NoError(t, err)
		require.True(t, n.isRemovalPending(3, instanceID))

		entry, _ := makeCreateLedgerEntry(t, 1, "removal-barrier-cleanup")
		setup.applyEntry(t, context.Background(), entry)

		// The background waiter has either cleared the barrier or is parked.
		synctest.Wait()
		_, pending := n.pendingRemovals.load(3, 1)
		require.False(t, pending, "the node-local barrier must be cleared after the committed index is durable")
	})
}

func TestVerifyAndClearPendingRemovalRetainsBarrierWithoutTombstone(t *testing.T) {
	t.Parallel()

	n := &Node{
		membership: newTestMembership(t),
	}
	pending := &pendingRemoval{
		instanceID:     []byte("0123456789abcdef"),
		committedIndex: 1,
	}
	n.pendingRemovals.loadOrStore(3, pending)

	cleared, err := n.verifyAndClearPendingRemoval(3, pending)
	require.ErrorContains(t, err, "invariant")
	require.False(t, cleared)
	require.True(t, n.isRemovalPending(3, pending.instanceID),
		"a missing tombstone must retain the admission barrier")
}

func TestWaitForRemovalAppliedWithoutInstanceIDFailsLoudly(t *testing.T) {
	t.Parallel()

	setup := newTestApplierSetup(t)
	n := &Node{
		fsm:        setup.fsm,
		membership: newTestMembership(t),
		logger:     logging.Testing(),
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := n.waitForRemovalApplied(ctx, 3, nil, 42)
	var committedErr *RemoveNodeCommittedError
	require.ErrorAs(t, err, &committedErr)
	require.Equal(t, uint64(3), committedErr.NodeID)
	require.Equal(t, uint64(42), committedErr.CommittedIndex)
	require.ErrorContains(t, committedErr.Cause, "instance_id must be 16 bytes")

	_, pending := n.pendingRemovals.load(3, 42)
	require.False(t, pending, "an invalid committed removal must not install an unusable barrier")
}

func TestWaitForRemovalAppliedVerifiesTombstoneAfterDurableApply(t *testing.T) {
	t.Parallel()

	setup := newTestApplierSetup(t)
	m := newTestMembership(t)
	instanceID := []byte("0123456789abcdef")
	require.NoError(t, m.UnregisterAndBlacklist(3, instanceID, 1))

	n := &Node{
		fsm:        setup.fsm,
		membership: m,
		logger:     logging.Testing(),
	}

	require.NoError(t, n.waitForRemovalApplied(context.Background(), 3, instanceID, 0))

	_, pending := n.pendingRemovals.load(3, 0)
	require.False(t, pending, "the admission barrier is cleared after durable tombstone verification")
}

func TestWaitForRemovalAppliedRejectsMissingTombstoneAfterDurableApply(t *testing.T) {
	t.Parallel()

	setup := newTestApplierSetup(t)
	n := &Node{
		fsm:        setup.fsm,
		membership: newTestMembership(t),
		logger:     logging.Testing(),
	}

	err := n.waitForRemovalApplied(
		context.Background(),
		3,
		[]byte("0123456789abcdef"),
		0,
	)
	var committedErr *RemoveNodeCommittedError
	require.ErrorAs(t, err, &committedErr)
	require.Equal(t, uint64(0), committedErr.CommittedIndex)
	require.ErrorContains(t, committedErr.Cause, "missing its removed-member tombstone")
	require.True(t, n.isRemovalPending(3, []byte("0123456789abcdef")),
		"an invariant failure must retain the admission barrier")
}

func TestTrackCommittedRemovalReusesExactBarrierAndRejectsConflictingIdentity(t *testing.T) {
	t.Parallel()

	instanceID := []byte("0123456789abcdef")
	pending := &pendingRemoval{
		instanceID:     instanceID,
		committedIndex: 42,
	}
	n := &Node{}
	n.pendingRemovals.loadOrStore(3, pending)

	actual, err := n.trackCommittedRemoval(3, instanceID, 42)
	require.NoError(t, err)
	require.Same(t, pending, actual)

	for name, conflict := range map[string]struct {
		instanceID     []byte
		committedIndex uint64
	}{
		"instance identity": {
			instanceID:     []byte("fedcba9876543210"),
			committedIndex: 42,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			actual, err := n.trackCommittedRemoval(3, conflict.instanceID, conflict.committedIndex)
			require.Nil(t, actual)
			require.ErrorContains(t, err, "conflicts with pending removal at index 42")
		})
	}
}

func TestRemoveNodeKeepsCommitDetailWhenCallerCancelsBeforeApply(t *testing.T) {
	t.Parallel()
	n := newConfiguredPeersTestNode(t)
	n.logger = logging.Testing()
	n.config.NodeID = 1
	n.runDone = make(chan struct{})
	t.Cleanup(func() { close(n.runDone) })
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		return n.membership.WriteConfChange(entry, session)
	})
	n.fsm = setup.fsm
	n.applier = setup.applier
	addresses := n.membership.PeerAddresses()
	var err error
	n.membership, err = membership.NewMembership(membership.NewPeerStore(setup.store), noopMemTransport{}, noopMemPool{}, 1,
		"self:7777", "self:8888", []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	for id, peer := range addresses {
		require.NoError(t, n.membership.Register(id, peer.RaftAddress, peer.ServiceAddress, peer.InstanceID, peer.Capabilities))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	results := make(chan error, 1)
	go func() { results <- n.RemoveNode(ctx, 2) }()
	cmd := <-n.clusterCommandCh
	err = cmd.fn()
	cmd.errCh <- err
	require.NoError(t, err)
	ready := n.rawNode.Ready()
	n.observeConfChangeSubmission(ready.Entries)
	require.Len(t, ready.Entries, 1)
	entry := ready.Entries[0]
	cc, ok, err := membership.UnmarshalConfChangeV2(entry)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, n.wal.Append(ready.HardState, ready.Entries))
	// The leader counts its own append only after the entry is durable.
	n.rawNode.Advance(ready)
	require.True(t, n.rawNode.HasReady())
	committedReady := n.rawNode.Ready()
	require.Len(t, committedReady.CommittedEntries, 1)
	require.Equal(t, entry.GetIndex(), committedReady.CommittedEntries[0].GetIndex())
	require.Equal(t, entry.GetIndex(), committedReady.GetCommit())
	require.NoError(t, n.wal.Append(committedReady.HardState, committedReady.Entries))
	require.NoError(t, n.finishReady(readyResult{confChanges: []committedConfChange{
		{index: entry.GetIndex(), change: cc},
	}}, make(chan struct{})))

	cancel()
	var committed *RemoveNodeCommittedError
	require.ErrorAs(t, receiveForceRemoveError(t, results), &committed)
	require.Equal(t, uint64(2), committed.NodeID)
	require.Equal(t, entry.GetIndex(), committed.CommittedIndex)
	require.ErrorIs(t, committed, context.Canceled)
	require.False(t, n.confChangeMu.TryReserveOrdinary(), "the tombstone is still pending")

	entries, err := n.wal.Entries(1, entry.GetIndex()+1, ^uint64(0))
	require.NoError(t, err)
	_, err = setup.fsm.ApplyEntries(t.Context(), setup.store, entries...)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		if !n.confChangeMu.TryReserveOrdinary() {
			return false
		}
		n.confChangeMu.ReleaseOrdinary()

		return true
	}, time.Second, time.Millisecond)
	require.NoError(t, n.verifyRemovalTombstone(2, []byte("peer-instance-id")))
}
