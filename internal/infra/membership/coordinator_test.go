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

func TestOrdinaryReservationLetsForcePassButFencesPolicy(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		releaseOrdinary, err := c.AcquireOrdinary(t.Context())
		require.NoError(t, err)
		require.False(t, c.TryLockOrdinary())

		// The admission lock is free while the ordinary operation waits for
		// Raft. Emergency removal can use it without cancelling that waiter.
		releaseForce, err := c.AcquireForceRemoval(t.Context())
		require.NoError(t, err)
		releaseForce()

		policyCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err = c.AcquireClusterPolicy(policyCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		releaseOrdinary()
		policyRelease, err := c.AcquireClusterPolicy(t.Context())
		require.NoError(t, err)
		policyRelease(nil)
	})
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
