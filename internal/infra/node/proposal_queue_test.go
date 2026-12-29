package node

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProposeFullQueueStillHasBoundedWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		n := newProposalQueueTestNode()
		n.proposeCh <- newProposal(44, []byte("queued"), nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := n.Propose(ctx, newProposal(45, []byte("blocked"), nil))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, ctx.Err(), "the caller's deadline should remain available")
		require.Equal(t, uint64(1), n.indexTracker.Next())
	})
}

func TestProposeRejectsCancelledCallerBeforeIndexReservation(t *testing.T) {
	t.Parallel()
	n := newProposalQueueTestNode()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := n.Propose(ctx, newProposal(47, []byte("cancelled"), nil))
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, n.proposeCh)
	require.Equal(t, uint64(1), n.indexTracker.Next())
}

func newProposalQueueTestNode() *Node {
	return &Node{
		proposeCh:    make(chan *Proposal, 1),
		indexTracker: NewIndexTracker(1),
		applier: &Applier{
			futures: &SyncMap[uint64, *pendingApplyFuture]{},
		},
	}
}
