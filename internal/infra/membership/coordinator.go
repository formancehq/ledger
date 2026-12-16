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

// ErrConfChangePreempted identifies a capability activation or drain preflight
// interrupted by emergency removal. An earlier membership barrier may still
// commit when quorum returns.
var ErrConfChangePreempted = errors.New("membership change preempted by force removal")

// preemptPollInterval bounds how long a preempting caller waits between
// cancelling the current holder and retrying the lock.
const preemptPollInterval = 10 * time.Millisecond

// Coordinator serializes Raft membership changes with cluster policy updates.
// Its lock is held until a proposed policy has applied.
//
// The ordinary reservation spans a consensus-based membership change.
// The emergency force path takes only Mutex, which ordinary changes take
// briefly on the Raft loop when deciding whether to submit a proposal.
//
// Cluster policy and drain holders first wait for prior membership changes to
// apply, and drain also queries every member. Those waits can last as long as
// the quorum loss, so the holder stays preemptible until it submits its own
// entry (LockPreemptibleUntilSubmit). After submission it is not preemptible:
// membership stays locked until a submitted capability activation applies. A
// drain releases the lock once its marker is queued, because the queued
// marker then fences consensus-based membership changes on its own.
type Coordinator struct {
	sync.Mutex

	ordinaryOnce sync.Once
	ordinary     chan struct{}

	waitForPriorMembership func(context.Context) error
	stop                   <-chan struct{}
	terminal               <-chan struct{}

	// holderMu guards preempt, the cancel function of the current preemptible
	// holder, or nil when the lock is free or held by a non-preemptible owner.
	holderMu sync.Mutex
	preempt  context.CancelCauseFunc
}

// TryReserveOrdinary reserves the next ordinary membership operation.
func (c *Coordinator) TryReserveOrdinary() bool {
	c.ordinaryOnce.Do(c.initOrdinary)
	select {
	case c.ordinary <- struct{}{}:
		return true
	default:
		return false
	}
}

func (c *Coordinator) ReserveOrdinary(ctx context.Context) error {
	c.ordinaryOnce.Do(c.initOrdinary)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.ordinary <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		c.ReleaseOrdinary()

		return err
	}

	return nil
}

func (c *Coordinator) ReleaseOrdinary() {
	<-c.ordinary
}

func (c *Coordinator) initOrdinary() {
	c.ordinary = make(chan struct{}, 1)
}

// TryLockOrdinary acquires both fences without blocking the Raft loop or
// maintenance while a membership operation or emergency removal is in flight.
func (c *Coordinator) TryLockOrdinary() bool {
	if !c.TryReserveOrdinary() {
		return false
	}
	if !c.TryLock() {
		c.ReleaseOrdinary()

		return false
	}

	return true
}

func (c *Coordinator) UnlockOrdinary() {
	c.Unlock()
	c.ReleaseOrdinary()
}

func lockContext(ctx context.Context, mu *sync.Mutex) error {
	for !mu.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(preemptPollInterval):
		}
	}
	if err := ctx.Err(); err != nil {
		mu.Unlock()

		return err
	}

	return nil
}

// SubmitLock is the membership lock of an operation that waits on
// preconditions before submitting its own entry. It is preemptible until
// Submit returns nil.
type SubmitLock struct {
	c        *Coordinator
	ctx      context.Context
	submit   func() error
	cancel   context.CancelCauseFunc
	released bool
}

// LockPreemptibleUntilSubmit acquires the lock for an operation that waits on
// preconditions before submitting its own entry. Until Submit returns nil, the
// lock's context is cancelled with ErrConfChangePreempted when LockPreempting
// needs the lock. The caller must run its pre-submission waits under
// Context() and call Close exactly once. A SubmitLock is used by one
// goroutine.
func (c *Coordinator) LockPreemptibleUntilSubmit(ctx context.Context) (*SubmitLock, error) {
	holderCtx, submit, cancel, err := c.lockUntilSubmit(ctx)
	if err != nil {
		return nil, err
	}

	return &SubmitLock{c: c, ctx: holderCtx, submit: submit, cancel: cancel}, nil
}

// Context returns the holder context. Preemption cancels it before Submit;
// Close cancels it. Release leaves it running.
func (l *SubmitLock) Context() context.Context {
	return l.ctx
}

// Submit makes the holder non-preemptible, or returns the preemption or
// cancellation that already happened; the caller then closes the lock
// without submitting.
func (l *SubmitLock) Submit() error {
	return l.submit()
}

// Release unlocks the coordinator once the submitted entry no longer needs
// it, while the caller keeps waiting under Context(). It is idempotent.
func (l *SubmitLock) Release() {
	if l.released {
		return
	}
	l.released = true
	l.c.clearPreempt()
	l.c.UnlockOrdinary()
}

// Close releases the lock if Release has not, then cancels Context().
func (l *SubmitLock) Close() {
	l.Release()
	l.cancel(nil)
}

func (c *Coordinator) lockUntilSubmit(ctx context.Context) (context.Context, func() error, context.CancelCauseFunc, error) {
	if err := c.ReserveOrdinary(ctx); err != nil {
		return nil, nil, nil, err
	}
	if err := lockContext(ctx, &c.Mutex); err != nil {
		c.ReleaseOrdinary()

		return nil, nil, nil, err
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
		c.UnlockOrdinary()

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
		c.UnlockOrdinary()

		return
	}
	go func() {
		defer c.UnlockOrdinary()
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
