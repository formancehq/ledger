package node

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
)

// A consensus-based membership change waiting for a lost quorum must not block
// the emergency force path that restores the quorum. Before preemption, the
// capability activation reconciler's RefreshSelfMembership held confChangeMu
// with no deadline and ForceRemoveNode queued behind it forever.
func TestForceRemoveNodePreemptsPendingConfChange(t *testing.T) {
	t.Parallel()

	// Real time: a goroutine blocked on sync.Mutex is not durably blocked, so a
	// synctest bubble would hang instead of failing on a regression.
	n := &Node{
		clusterCommandCh: make(chan *clusterCommand),
		terminalCh:       make(chan struct{}),
		runDone:          make(chan struct{}),
		logger:           logging.Testing(),
	}

	// The orchestrator acknowledges every command without running it. The
	// pending change therefore never commits, as without a quorum, and the
	// force command completes once admitted.
	admitted := make(chan struct{}, 1)
	stopOrchestrator := make(chan struct{})
	orchestratorDone := make(chan struct{})
	go func() {
		defer close(orchestratorDone)
		for {
			select {
			case cmd := <-n.clusterCommandCh:
				select {
				case admitted <- struct{}{}:
				default:
				}
				cmd.errCh <- nil
			case <-stopOrchestrator:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stopOrchestrator)
		<-orchestratorDone
	})

	// The caller has no deadline, like the reconciler's worker context.
	pendingErr := make(chan error, 1)
	go func() {
		pendingErr <- n.retryConfChange(context.Background(), "pending-refresh", 1, "RefreshMembership",
			[]raftpb.ConfChangeType{raftpb.ConfChangeUpdateNode},
			func() error { return nil }, nil)
	}()
	select {
	case <-admitted:
	case err := <-pendingErr:
		t.Fatalf("pending ConfChange returned before proposing: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("pending ConfChange did not propose")
	}
	// The holder takes the lock before it submits its first command.
	require.False(t, n.confChangeMu.TryLock(), "the pending ConfChange must hold the membership lock")

	forceErr := make(chan error, 1)
	go func() { forceErr <- n.ForceRemoveNode(context.Background(), 2) }()
	select {
	case err := <-forceErr:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("ForceRemoveNode blocked behind a ConfChange waiting for quorum")
	}

	select {
	case err := <-pendingErr:
		require.ErrorIs(t, err, membership.ErrConfChangePreempted)
		require.ErrorIs(t, err, context.Canceled, "preemption must stay retryable for gRPC callers")
	case <-time.After(5 * time.Second):
		t.Fatal("preempted ConfChange did not return")
	}
	require.True(t, n.confChangeMu.TryLock(), "both operations must release the membership lock")
	n.confChangeMu.Unlock()
}

// The preemption cause must not hide a cancellation the caller requested.
func TestRetryConfChangeReportsCallerCancellationWithoutPreemption(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		n := &Node{
			clusterCommandCh: make(chan *clusterCommand, 1),
			terminalCh:       make(chan struct{}),
			runDone:          make(chan struct{}),
			logger:           logging.Testing(),
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := n.retryConfChange(ctx, "cancelled", 1, "RefreshMembership",
			[]raftpb.ConfChangeType{raftpb.ConfChangeUpdateNode},
			func() error { return nil }, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, membership.ErrConfChangePreempted)
	})
}
