package node

import (
	"context"
	"sync"
)

type leaderReadyGeneration struct {
	ready    chan struct{}
	lost     chan struct{}
	done     chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once
	mu       sync.Mutex
	lease    *LeadershipLease
}

func newLeaderReadyGeneration(parent context.Context) *leaderReadyGeneration {
	ctx, cancel := context.WithCancel(parent)

	return &leaderReadyGeneration{
		ready:  make(chan struct{}),
		lost:   make(chan struct{}),
		done:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
}

func newCompletedLeaderReadyGeneration() *leaderReadyGeneration {
	generation := newLeaderReadyGeneration(context.Background())
	close(generation.ready)
	close(generation.done)

	return generation
}

func (generation *leaderReadyGeneration) run(
	wait func(context.Context) error,
	emit func(),
) error {
	defer close(generation.done)

	if err := wait(generation.ctx); err != nil {
		return err
	}

	// Recheck cancellation after the FSM wait, before publishing readiness.
	// cancelAndWait joins done, ensuring publication and its synchronous
	// callback finish before leadership loss or terminal node shutdown completes.
	generation.mu.Lock()
	defer generation.mu.Unlock()

	if err := generation.ctx.Err(); err != nil {
		return err
	}

	if generation.lease != nil {
		// Only the channel publication needs the lease gate. Observers may
		// block and must run after releasing it so revocation can cancel
		// their context; cancelAndWait still orders the loss event after them.
		if !generation.lease.Authorize(func() { close(generation.ready) }) {
			return context.Canceled
		}
	} else {
		close(generation.ready)
	}
	emit()

	return nil
}

func (generation *leaderReadyGeneration) cancelAndWait() {
	generation.stopOnce.Do(func() {
		generation.cancel()
		close(generation.lost)
	})
	// run closes done only after publication and its synchronous callback
	// finish. This join orders them before leadership loss or terminal shutdown;
	// cancelAndWait does not acquire the publication lock.
	<-generation.done
}
