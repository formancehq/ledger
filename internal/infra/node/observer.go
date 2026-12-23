package node

import "context"

// LeadershipChangeEvent is emitted when the node's leadership status changes.
// Emitted synchronously in the Raft processing loop, BEFORE the FSM catches up.
type LeadershipChangeEvent struct {
	IsLeader bool
}

// LeaderReadyEvent is emitted after a node becomes leader AND the FSM has
// caught up with all committed entries. At this point, the Pebble state is
// up to date and it is safe to read persisted config and propose updates.
type LeaderReadyEvent struct {
	// Context is cancelled on leadership loss or terminal node shutdown.
	// Synchronous observers must use it for blocking work so the generation
	// can join them before releasing their dependencies.
	Context context.Context
}

// ForcedRemovalPersistedEvent is emitted after the local WAL write and after
// releasing membership admission. Observers can wake reconciliation.
type ForcedRemovalPersistedEvent struct{}

// EventHandler is a callback invoked synchronously for each emitted event.
// Consumers use a type switch on the event to handle concrete types.
type EventHandler func(event any)

// Observer dispatches events synchronously on the emitting goroutine.
type Observer struct {
	handler EventHandler
}

// NewObserver creates an Observer that forwards every event to handler.
func NewObserver(handler EventHandler) *Observer {
	return &Observer{handler: handler}
}

// NewNoOpObserver creates an Observer that silently discards all events.
func NewNoOpObserver() *Observer {
	return &Observer{handler: func(any) {}}
}

// Emit invokes the handler synchronously with the given event.
func (o *Observer) Emit(event any) {
	o.handler(event)
}
