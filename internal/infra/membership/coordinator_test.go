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
		lock, err := c.LockPreemptibleUntilSubmit(t.Context())
		require.NoError(t, err)
		holderCtx, unlock := lock.Context(), lock.Close

		// The holder models a drain preflight waiting for a quorum that never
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
			lock, err := c.LockPreemptibleUntilSubmit(t.Context())
			require.NoError(t, err)
			holderReady <- lock.Context()
			<-lock.Context().Done()
			lock.Close()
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
		lock, err := c.LockPreemptibleUntilSubmit(t.Context())
		require.NoError(t, err)
		holderCtx := lock.Context()
		lock.Close()

		// A finished holder is not cancelled by a later force path.
		require.NoError(t, c.LockPreempting(context.Background()))
		require.ErrorIs(t, holderCtx.Err(), context.Canceled)
		require.NotErrorIs(t, context.Cause(holderCtx), ErrConfChangePreempted, "a released holder must not report preemption")
		c.Unlock()
	})
}

// A capability activation waiting for its membership barrier during a quorum
// loss has submitted nothing yet, so force removal cancels it.
func TestLockPreemptingCancelsClusterPolicyBeforeSubmission(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		barrierStarted := make(chan struct{})
		c.Configure(func(ctx context.Context) error {
			close(barrierStarted)
			<-ctx.Done()

			return ctx.Err()
		}, nil, nil)

		acquired := make(chan error, 1)
		go func() {
			release, err := c.AcquireClusterPolicy(context.Background())
			if release != nil {
				release(nil)
			}
			acquired <- err
		}()
		<-barrierStarted

		require.NoError(t, c.LockPreempting(context.Background()))
		err := <-acquired
		require.ErrorIs(t, err, ErrConfChangePreempted)
		require.ErrorIs(t, err, context.Canceled)
		c.Unlock()
	})
}

// After submit the holder keeps the lock; a preemption that won the race
// makes submit fail so the caller never proposes.
func TestLockPreemptibleUntilSubmit(t *testing.T) {
	t.Parallel()

	t.Run("submitted holder is not preemptible", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var c Coordinator
			lock, err := c.LockPreemptibleUntilSubmit(context.Background())
			require.NoError(t, err)
			require.NoError(t, lock.Submit())

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			require.ErrorIs(t, c.LockPreempting(ctx), context.DeadlineExceeded)
			require.NoError(t, lock.Context().Err())

			lock.Close()
			require.Error(t, lock.Context().Err(), "Close cancels the holder context")
			require.NoError(t, c.LockPreempting(context.Background()))
			c.Unlock()
		})
	})

	t.Run("submit after preemption fails", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var c Coordinator
			lock, err := c.LockPreemptibleUntilSubmit(context.Background())
			require.NoError(t, err)

			acquired := make(chan error, 1)
			go func() { acquired <- c.LockPreempting(context.Background()) }()
			<-lock.Context().Done()
			require.ErrorIs(t, lock.Submit(), ErrConfChangePreempted)
			lock.Close()
			require.NoError(t, <-acquired)
			c.Unlock()
		})
	})

	t.Run("release frees the lock and keeps the holder context", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var c Coordinator
			lock, err := c.LockPreemptibleUntilSubmit(context.Background())
			require.NoError(t, err)
			require.NoError(t, lock.Submit())

			lock.Release()
			lock.Release()
			require.NoError(t, lock.Context().Err(), "a released holder keeps waiting under its context")
			require.NoError(t, c.LockPreempting(context.Background()))
			require.NoError(t, lock.Context().Err(), "a released holder is not preempted")
			c.Unlock()

			lock.Close()
			require.Error(t, lock.Context().Err())
			require.True(t, c.TryLock(), "Close after Release must not unlock twice")
			c.Unlock()
		})
	})
}

// A force removal whose own request already ended must not cancel another
// operation.
func TestLockPreemptingDoesNotPreemptAfterCancellation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		lock, err := c.LockPreemptibleUntilSubmit(t.Context())
		require.NoError(t, err)
		holderCtx := lock.Context()
		defer lock.Close()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, c.LockPreempting(ctx), context.Canceled)
		require.NoError(t, holderCtx.Err(), "a cancelled force path must not preempt the holder")
	})
}
