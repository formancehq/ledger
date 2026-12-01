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
	synctest.Test(t, func(t *testing.T) {
		n := newProposalAdmissionTestNode()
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
	synctest.Test(t, func(t *testing.T) {
		n := newProposalAdmissionTestNode()
		n.proposeCh <- newProposal(44, []byte("queued"), nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := n.Propose(ctx, newProposal(45, []byte("blocked"), nil))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, ctx.Err(), "the caller's deadline should remain available")
		require.Equal(t, uint64(1), n.indexTracker.Next())
	})
}

func TestProposeRejectsCallerExpiryDuringAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		n := newProposalAdmissionTestNode()
		n.proposalAdmission = func(context.Context, *Proposal) error {
			// The production policy read does not interrupt itself on cancellation.
			<-time.After(20 * time.Millisecond)

			return nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		_, err := n.Propose(ctx, newProposal(46, []byte("expired"), nil))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, n.proposeCh)
		require.Equal(t, uint64(1), n.indexTracker.Next())
	})
}

func TestProposeSkipsAdmissionForCancelledCaller(t *testing.T) {
	t.Parallel()
	n := newProposalAdmissionTestNode()
	called := false
	n.proposalAdmission = func(context.Context, *Proposal) error {
		called = true

		return nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := n.Propose(ctx, newProposal(47, []byte("cancelled"), nil))
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, called)
	require.Empty(t, n.proposeCh)
	require.Equal(t, uint64(1), n.indexTracker.Next())
}

func newProposalAdmissionTestNode() *Node {
	return &Node{
		proposeCh:    make(chan *Proposal, 1),
		indexTracker: NewIndexTracker(1),
		applier: &Applier{
			futures: &SyncMap[uint64, *pendingApplyFuture]{},
		},
	}
}
