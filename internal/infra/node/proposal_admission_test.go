package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProposeAppliesAdmissionBeforeIndexReservation(t *testing.T) {
	rejected := errors.New("capability policy changed before Raft proposal")

	n := &Node{
		indexTracker: NewIndexTracker(10),
		proposalAdmission: func(context.Context, *Proposal) error {
			return rejected
		},
	}

	proposal := newProposal(42, []byte("proposal"), nil)
	_, err := n.Propose(context.Background(), proposal)
	require.ErrorIs(t, err, rejected)
	require.Equal(t, uint64(10), n.indexTracker.Next())
}

func TestProposeAdmissionDoesNotConsumeQueueDeadline(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 1)
	n.indexTracker = NewIndexTracker(1)
	synctest.Test(t, func(t *testing.T) {
		n.proposalAdmission = func(ctx context.Context, _ *Proposal) error {
			// A store-backed policy read can take longer than the enqueue budget.
			// It must still use the caller's deadline, not the queue's deadline.
			<-time.After(20 * time.Millisecond)

			return ctx.Err()
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		proposal := newProposal(43, []byte("proposal"), nil)
		_, err := n.Propose(ctx, proposal)
		require.NoError(t, err)
		require.Same(t, proposal, <-n.proposeCh)
	})
}

func TestProposeFullQueueStillHasBoundedWait(t *testing.T) {
	t.Parallel()
	n, _ := newTestMaintenanceNode(t)
	n.proposeCh = make(chan *Proposal, 1)
	n.proposeCh <- newProposal(44, []byte("queued"), nil)
	n.indexTracker = NewIndexTracker(1)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := n.Propose(ctx, newProposal(45, []byte("blocked"), nil))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, ctx.Err(), "the caller's deadline should remain available")
	require.Equal(t, uint64(1), n.indexTracker.Next())
}
