package membership

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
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

func TestForceRemovalPreemptsClusterPolicyBeforeSubmission(t *testing.T) {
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

		forceRelease, err := c.AcquireForceRemoval(context.Background())
		require.NoError(t, err)
		require.ErrorIs(t, <-acquired, ErrConfChangePreempted)
		forceRelease()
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

// firstErrObservedContext signals only after the force path has read the
// request's initial cancellation state. The caller cancels after that read,
// while holderMu is still held by the test.
type firstErrObservedContext struct {
	context.Context

	firstErrChecked chan struct{}
	once            sync.Once
}

func (c *firstErrObservedContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.firstErrChecked) })

	return err
}

func TestForceRemovalDoesNotPreemptAfterCancellation(t *testing.T) {
	t.Parallel()

	var c Coordinator
	lock, err := c.LockPreemptibleUntilSubmit(context.Background())
	require.NoError(t, err)
	holderCtx := lock.Context()
	defer lock.Close()

	c.holderMu.Lock()
	requestCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &firstErrObservedContext{Context: requestCtx, firstErrChecked: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		release, err := c.AcquireForceRemoval(ctx)
		if release != nil {
			release()
		}
		result <- err
	}()
	select {
	case <-ctx.firstErrChecked:
	case <-time.After(time.Second):
		t.Fatal("force removal never passed its initial cancellation check")
	}
	cancel()
	c.holderMu.Unlock()

	require.ErrorIs(t, <-result, context.Canceled)
	require.NoError(t, holderCtx.Err(), "a cancelled force request must not preempt the holder")
}

func TestForceRemovalPassesPendingPolicyWithoutReleasingItsFence(t *testing.T) {
	for _, policyCompletesFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "removal completes first", true: "policy completes first"}[policyCompletesFirst], func(t *testing.T) {
			c := &Coordinator{}
			policyRelease, err := c.AcquireClusterPolicy(t.Context())
			require.NoError(t, err)
			future := futures.New[state.ApplyResult]()
			policyRelease(future)
			resolve := sync.OnceFunc(func() { future.Resolve(state.ApplyResult{}, nil) })
			defer resolve()

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			forceRelease, err := c.AcquireForceRemoval(ctx)
			require.NoError(t, err, "force removal must not wait for policy apply after quorum loss")
			require.False(t, c.TryLock(), "ordinary membership must remain fenced")

			if policyCompletesFirst {
				resolve()
				require.Eventually(t, func() bool {
					c.stateMu.Lock()
					defer c.stateMu.Unlock()

					return c.policyReleasePending
				}, time.Second, time.Millisecond)
				require.False(t, c.TryLock(), "policy apply must not release the fence during removal")
				forceRelease()
			} else {
				forceRelease()
				require.False(t, c.TryLock(), "removal must not release a pending policy fence")
				resolve()
			}
			require.Eventually(t, func() bool {
				if !c.TryLock() {
					return false
				}
				c.Unlock()

				return true
			}, time.Second, time.Millisecond)
		})
	}
}

func TestForceRemovalWaitsForOrdinaryMembership(t *testing.T) {
	c := &Coordinator{}
	c.Lock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	release, err := c.AcquireForceRemoval(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, release)
	c.Unlock()
}
