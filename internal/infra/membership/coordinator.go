package membership

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
)

// ErrConfChangePreempted is the cancellation cause of an operation whose
// membership lock was reclaimed by an emergency force path before it submitted
// its change: a consensus-based membership change, or a capability activation
// or drain marker still waiting on its preconditions. An entry it already
// proposed, such as a ConfChange or a membership barrier, may still commit
// later if quorum returns; callers treat it like any other cancelled wait and
// may retry.
var ErrConfChangePreempted = errors.New("membership change preempted by force removal")

// preemptPollInterval bounds how long a preempting caller waits between
// cancelling the current holder and retrying the lock.
const preemptPollInterval = 10 * time.Millisecond

// Coordinator serializes Raft membership changes with cluster policy updates.
// Its lock is held until a proposed policy has applied.
//
// Consensus-based membership changes hold the lock until their ConfChange
// commits, which never happens without a quorum. They acquire it through
// LockPreemptible so the emergency force path, which must work without a
// quorum, can cancel them with LockPreempting instead of queueing behind them.
//
// Cluster policy and drain holders first wait for prior membership changes to
// apply, and drain also queries every member. Those waits can last as long as
// the quorum loss, so the holder stays preemptible until it submits its own
// entry (LockPreemptibleUntilSubmit). After submission it is not preemptible:
// membership stays locked until a submitted capability activation applies.
type Coordinator struct {
	sync.Mutex

	waitForPriorMembership func(context.Context) error
	stop                   <-chan struct{}
	terminal               <-chan struct{}

	// holderMu guards preempt, the cancel function of the current preemptible
	// holder, or nil when the lock is free or held by a non-preemptible owner.
	holderMu sync.Mutex
	preempt  context.CancelCauseFunc
}

// LockPreemptible acquires the lock for a consensus-based membership change.
// The returned context is cancelled with ErrConfChangePreempted when
// LockPreempting needs the lock. The caller must run its change under the
// returned context and call unlock exactly once.
func (c *Coordinator) LockPreemptible(ctx context.Context) (context.Context, func()) {
	c.Lock()
	holderCtx, cancel := context.WithCancelCause(ctx)
	c.holderMu.Lock()
	c.preempt = cancel
	c.holderMu.Unlock()

	return holderCtx, func() {
		c.holderMu.Lock()
		c.preempt = nil
		c.holderMu.Unlock()
		cancel(nil)
		c.Unlock()
	}
}

// LockPreemptibleUntilSubmit acquires the lock for an operation that waits on
// preconditions before submitting its own entry. Until submit returns nil, the
// returned context is cancelled with ErrConfChangePreempted when
// LockPreempting needs the lock. submit makes the holder non-preemptible, or
// returns the preemption or cancellation that already happened; the caller
// then releases the lock without submitting. The caller must run its
// pre-submission waits under the returned context and call unlock exactly
// once.
func (c *Coordinator) LockPreemptibleUntilSubmit(ctx context.Context) (context.Context, func() error, func(), error) {
	holderCtx, submit, cancel, err := c.lockUntilSubmit(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	return holderCtx, submit, func() {
		c.clearPreempt()
		cancel(nil)
		c.Unlock()
	}, nil
}

func (c *Coordinator) lockUntilSubmit(ctx context.Context) (context.Context, func() error, context.CancelCauseFunc, error) {
	for !c.TryLock() {
		select {
		case <-ctx.Done():
			return nil, nil, nil, ctx.Err()
		case <-time.After(preemptPollInterval):
		}
	}
	holderCtx, cancel := context.WithCancelCause(ctx)
	c.holderMu.Lock()
	c.preempt = cancel
	c.holderMu.Unlock()

	submit := func() error {
		c.holderMu.Lock()
		defer c.holderMu.Unlock()
		if err := holderCtx.Err(); err != nil {
			return PreemptionError(ctx, holderCtx, err)
		}
		c.preempt = nil

		return nil
	}

	return holderCtx, submit, cancel, nil
}

func (c *Coordinator) clearPreempt() {
	c.holderMu.Lock()
	c.preempt = nil
	c.holderMu.Unlock()
}

// PreemptionError marks err as ErrConfChangePreempted when holderCtx was
// cancelled by LockPreempting and not by the caller's own ctx.
func PreemptionError(ctx, holderCtx context.Context, err error) error {
	if ctx.Err() == nil && errors.Is(context.Cause(holderCtx), ErrConfChangePreempted) && !errors.Is(err, ErrConfChangePreempted) {
		return fmt.Errorf("%w: %w", ErrConfChangePreempted, err)
	}

	return err
}

// LockPreempting acquires the lock for an emergency membership change that
// must not wait for a quorum. While the lock is busy it cancels any
// preemptible holder, including one that acquired the lock after a previous
// attempt, and keeps waiting for non-preemptible holders. It returns the
// context error if ctx ends first, and never cancels a holder once ctx has
// ended.
func (c *Coordinator) LockPreempting(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for !c.TryLock() {
		// Check the request under holderMu, right before preempting, so an
		// ended force request does not cancel a holder.
		c.holderMu.Lock()
		if err := ctx.Err(); err != nil {
			c.holderMu.Unlock()

			return err
		}
		if c.preempt != nil {
			c.preempt(ErrConfChangePreempted)
		}
		c.holderMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(preemptPollInterval):
		}
	}

	return nil
}

// Configure connects the Raft barrier and lifecycle signals before the coordinator is used.
func (c *Coordinator) Configure(waitForPriorMembership func(context.Context) error, stop, terminal <-chan struct{}) {
	c.waitForPriorMembership = waitForPriorMembership
	c.stop = stop
	c.terminal = terminal
}

// AcquireClusterPolicy locks membership for a capability activation. The wait
// for prior membership changes is preemptible; the holder becomes
// non-preemptible when this returns, right before the caller proposes the
// activation. The returned release keeps the lock until the proposed
// activation applies, or releases it at once for a nil future.
func (c *Coordinator) AcquireClusterPolicy(ctx context.Context) (func(*futures.Future[state.ApplyResult]), error) {
	holderCtx, submit, cancel, err := c.lockUntilSubmit(ctx)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (func(*futures.Future[state.ApplyResult]), error) {
		c.clearPreempt()
		cancel(nil)
		c.Unlock()

		return nil, err
	}
	if c.waitForPriorMembership != nil {
		if err := c.waitForPriorMembership(holderCtx); err != nil {
			return fail(PreemptionError(ctx, holderCtx, err))
		}
	}
	if err := submit(); err != nil {
		return fail(err)
	}

	return func(future *futures.Future[state.ApplyResult]) {
		cancel(nil)
		c.releaseAfter(future)
	}, nil
}

func (c *Coordinator) releaseAfter(future *futures.Future[state.ApplyResult]) {
	if future == nil {
		c.Unlock()

		return
	}
	go func() {
		defer c.Unlock()
		waitCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			select {
			case <-c.stop:
				cancel()
			case <-c.terminal:
				cancel()
			case <-waitCtx.Done():
			}
		}()
		_, _ = future.Wait(waitCtx)
	}()
}
