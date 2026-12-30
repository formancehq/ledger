package main

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// readAt names the states a read may have observed: the candidate bases at its
// response high-water, each resolved at the query checkpoint the read targeted.
// Checkpoint 0 reads the live state.
type readAt struct {
	maxTicket  uint64
	checkpoint uint64
}

// stateAt resolves a read's checkpoint on one candidate base: the base itself
// for a live read, else the state the checkpoint froze. ok=false when the base
// never created that checkpoint.
func stateAt(base oracle.GlobalState, checkpoint uint64) (oracle.GlobalState, bool) {
	if checkpoint == 0 {
		return base, true
	}

	return base.QueryCheckpointState(checkpoint)
}

// readStates visits the state each candidate base resolves the read at;
// returning true stops the search. Caller holds c.mu.
func (c *Checker) readStates(at readAt, visit func(oracle.GlobalState) bool) {
	c.candidateBases(at.maxTicket, func(base oracle.GlobalState) bool {
		state, ok := stateAt(base, at.checkpoint)

		return ok && visit(state)
	})
}

// checkpointCreated reports whether some candidate base created the read's
// checkpoint. Caller holds c.mu.
func (c *Checker) checkpointCreated(at readAt) bool {
	created := false
	c.readStates(at, func(oracle.GlobalState) bool {
		created = true

		return true
	})

	return created
}

// matchesRead is matchesModel over the states a read resolves to. Acquires
// c.mu.
func (c *Checker) matchesRead(at readAt, label string, matcher func(oracle.GlobalState) bool) bool {
	c.mu.Lock()
	matched := false
	c.readStates(at, func(state oracle.GlobalState) bool {
		matched = matcher(state)

		return matched
	})
	c.mu.Unlock()

	if matched {
		dbgf("%s OK", label)
		if at.checkpoint != 0 {
			noteCheckpointCoverage(checkpointReadCoverage)
		}
	} else {
		dbgf("%s FINDING", label)
	}

	return matched
}

// checkpointAbsent reports whether err is the NotFound of a checkpoint some
// candidate base does not register: not created yet, or already deleted. That
// explains the NotFound whatever the read targeted inside the checkpoint.
// Acquires c.mu.
func (c *Checker) checkpointAbsent(at readAt, err error) bool {
	if at.checkpoint == 0 || status.Code(err) != codes.NotFound {
		return false
	}

	c.mu.Lock()
	absent, deletedEverywhere := false, true
	c.candidateBases(at.maxTicket, func(base oracle.GlobalState) bool {
		_, created := base.QueryCheckpointState(at.checkpoint)
		registered := base.QueryCheckpointExists(at.checkpoint)
		absent = absent || !registered
		deletedEverywhere = deletedEverywhere && created && !registered

		return false
	})
	c.mu.Unlock()

	// Read inputs come from the frozen state, so a NotFound from a checkpoint
	// every base has deleted is nearly always the deletion's.
	if absent && deletedEverywhere {
		noteCheckpointCoverage(checkpointDeletedReadCoverage)
	}

	return absent
}

// pickReadCheckpoint draws the checkpoint a read targets and the state to pick
// its other inputs from. Nominally one read in four targets a checkpoint: any
// ID up to the next unassigned one, so registered, deleted and never-created
// checkpoints are all read. A known checkpoint's inputs come from its frozen
// state, so the read mostly lands on data it holds. Caller holds c.mu.
func (c *Checker) pickReadCheckpoint(src *generation.Source) (uint64, oracle.GlobalState) {
	if !oneIn(src, 4) {
		return 0, c.modelState
	}

	checkpoint := 1 + src.Uint64Range(0, c.modelState.NextQueryCheckpointID()-1)
	if frozen, ok := c.modelState.QueryCheckpointState(checkpoint); ok {
		return checkpoint, frozen
	}

	return checkpoint, c.modelState
}
