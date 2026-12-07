package membership

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
)

// ErrConfChangePreempted is the cancellation cause of a consensus-based
// membership change whose lock was reclaimed by an emergency force path. The
// change may still commit later if quorum returns; callers treat it like any
// other cancelled wait and may retry.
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
// Cluster policy holders are not cancelled: emergency removal may pass one
// while preserving its fence for ordinary membership changes.
type Coordinator struct {
	sync.Mutex

	stateMu              sync.Mutex
	forceRemovalMu       sync.Mutex
	policyActive         bool
	policyReleasePending bool
	forceActive          bool
	forcePending         bool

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

// LockPreempting acquires the lock for an emergency membership change that
// must not wait for a quorum. While the lock is busy it cancels any
// preemptible holder, including one that acquired the lock after a previous
// attempt, and keeps waiting for non-preemptible holders. It returns the
// context error if ctx ends first.
func (c *Coordinator) LockPreempting(ctx context.Context) error {
	for !c.TryLock() {
		c.holderMu.Lock()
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

func (c *Coordinator) AcquireClusterPolicy(ctx context.Context) (func(*futures.Future[state.ApplyResult]), error) {
	for {
		if c.TryLock() {
			c.stateMu.Lock()
			if !c.forcePending {
				c.policyActive = true
				c.stateMu.Unlock()

				break
			}
			c.stateMu.Unlock()
			c.Unlock()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if c.waitForPriorMembership != nil {
		if err := c.waitForPriorMembership(ctx); err != nil {
			c.finishPolicy()

			return nil, err
		}
	}

	return c.releaseAfter, nil
}

func (c *Coordinator) releaseAfter(future *futures.Future[state.ApplyResult]) {
	if future == nil {
		c.finishPolicy()

		return
	}
	go func() {
		defer c.finishPolicy()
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

func (c *Coordinator) finishPolicy() {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	c.policyActive = false
	if c.forceActive {
		// Keep ordinary membership changes and WAL maintenance fenced until
		// the emergency removal has finished, even if policy apply completes.
		c.policyReleasePending = true

		return
	}
	c.Unlock()
}

// AcquireForceRemoval lets an emergency direct removal pass a policy proposal
// waiting for Raft apply. Once quorum is lost, that proposal cannot apply until
// removal restores it. Removing a member cannot invalidate a capability that
// was already safe for the larger member set. A consensus-based membership
// change is cancelled so it releases the lock; WAL maintenance remains fenced.
func (c *Coordinator) AcquireForceRemoval(ctx context.Context) (func(), error) {
	for !c.forceRemovalMu.TryLock() {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}

	c.stateMu.Lock()
	c.forcePending = true
	c.stateMu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			c.stateMu.Lock()
			c.forcePending = false
			c.stateMu.Unlock()
			c.forceRemovalMu.Unlock()

			return nil, err
		}
		if c.TryLock() {
			c.stateMu.Lock()
			c.forcePending = false
			c.stateMu.Unlock()

			return func() {
				c.Unlock()
				c.forceRemovalMu.Unlock()
			}, nil
		}
		c.stateMu.Lock()
		if c.policyActive {
			c.forcePending = false
			c.forceActive = true
			c.stateMu.Unlock()

			return func() {
				c.stateMu.Lock()
				c.forceActive = false
				if c.policyReleasePending {
					c.policyReleasePending = false
					c.Unlock()
				}
				c.stateMu.Unlock()
				c.forceRemovalMu.Unlock()
			}, nil
		}
		c.stateMu.Unlock()
		c.holderMu.Lock()
		if c.preempt != nil {
			c.preempt(ErrConfChangePreempted)
		}
		c.holderMu.Unlock()
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Millisecond):
		}
	}
}
