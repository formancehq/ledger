package node

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
)

func TestRemoveNodeKeepsCommitDetailWhenCallerCancelsBeforeApply(t *testing.T) {
	t.Parallel()
	n := newConfiguredPeersTestNode(t)
	n.logger = logging.Testing()
	n.config.NodeID = 1
	n.runDone = make(chan struct{})
	t.Cleanup(func() { close(n.runDone) })
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), membership.ValidateConfChange)
	n.fsm = setup.fsm
	n.applier = setup.applier
	addresses := n.membership.PeerAddresses()
	var err error
	n.membership, err = membership.NewMembership(n.wal, noopMemTransport{}, noopMemPool{}, 1, []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	for id, peer := range addresses {
		require.NoError(t, n.membership.Set(id, peer.RaftAddress, peer.ServiceAddress, peer.InstanceID, peer.Capabilities))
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
