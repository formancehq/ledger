package node

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestConfChangeCancellationBeforeDispatchDoesNotSubmit(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		n := &Node{clusterCommandCh: make(chan *clusterCommand, 1)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			result <- n.retryConfChange(ctx, "pending-refresh", 1, "RefreshMembership",
				[]raftpb.ConfChangeType{raftpb.ConfChangeUpdateNode},
				func() error {
					t.Error("canceled command attempted to propose")

					return nil
				}, nil)
		}()

		cmd := <-n.clusterCommandCh
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		err := cmd.fn()
		require.ErrorIs(t, err, context.Canceled)
		cmd.errCh <- err
		synctest.Wait()
		require.True(t, n.confChangeMu.TryReserveOrdinary())
		n.confChangeMu.ReleaseOrdinary()
	})
}

func TestConfChangeCancellationWhileQueuedForReservation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		n := &Node{clusterCommandCh: make(chan *clusterCommand, 1)}
		require.NoError(t, n.confChangeMu.ReserveOrdinary(t.Context()))
		defer n.confChangeMu.ReleaseOrdinary()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		err := n.retryConfChange(ctx, "queued", 1, "RefreshMembership",
			[]raftpb.ConfChangeType{raftpb.ConfChangeUpdateNode},
			func() error {
				t.Error("queued command attempted to propose")

				return nil
			}, nil)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, n.clusterCommandCh)
	})
}
