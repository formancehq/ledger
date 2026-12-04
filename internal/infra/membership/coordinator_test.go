package membership

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLockPreemptingCancelsPreemptibleHolder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		holderCtx, unlock := c.LockPreemptible(context.Background())

		// The holder models a ConfChange waiting for a quorum that never
		// returns: it releases the lock only once it is cancelled.
		released := make(chan struct{})
		go func() {
			defer close(released)
			<-holderCtx.Done()
			unlock()
		}()

		require.NoError(t, c.LockPreempting(context.Background()))
		<-released
		require.ErrorIs(t, context.Cause(holderCtx), ErrConfChangePreempted)
		c.Unlock()
	})
}

func TestLockPreemptingCancelsHolderAcquiredAfterFirstAttempt(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		// A non-preemptible owner holds the lock first, so the first preemption
		// attempt finds nothing to cancel.
		c.Lock()

		acquired := make(chan error, 1)
		go func() { acquired <- c.LockPreempting(context.Background()) }()
		synctest.Wait()

		// The owner hands the lock to a preemptible change before the force path
		// retries. The retry must cancel the new holder too.
		holderReady := make(chan context.Context, 1)
		go func() {
			holderCtx, unlock := c.LockPreemptible(context.Background())
			holderReady <- holderCtx
			<-holderCtx.Done()
			unlock()
		}()
		c.Unlock()

		holderCtx := <-holderReady
		require.NoError(t, <-acquired)
		require.ErrorIs(t, context.Cause(holderCtx), ErrConfChangePreempted)
		c.Unlock()
	})
}

func TestLockPreemptingWaitsForNonPreemptibleHolder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		// Cluster policy holders keep membership locked until apply.
		release, err := c.AcquireClusterPolicy(context.Background())
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.ErrorIs(t, c.LockPreempting(ctx), context.DeadlineExceeded)

		release(nil)
		require.NoError(t, c.LockPreempting(context.Background()))
		c.Unlock()
	})
}

func TestLockPreemptibleUnlockClearsHolder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		holderCtx, unlock := c.LockPreemptible(context.Background())
		unlock()

		// A finished holder is not cancelled by a later force path.
		require.NoError(t, c.LockPreempting(context.Background()))
		require.ErrorIs(t, holderCtx.Err(), context.Canceled)
		require.NotErrorIs(t, context.Cause(holderCtx), ErrConfChangePreempted, "a released holder must not report preemption")
		c.Unlock()
	})
}
