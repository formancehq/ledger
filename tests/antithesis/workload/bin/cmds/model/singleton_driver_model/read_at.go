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

// checkpointServed reports whether a successful read could have come from
// the checkpoint it targeted: the live state, or a checkpoint some candidate
// base created. Acquires c.mu.
func (c *Checker) checkpointServed(at readAt) bool {
	if at.checkpoint == 0 {
		return true
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	return c.checkpointCreated(at)
}

// matchesRead is matchesModel over the states a read resolves to. Acquires
// c.mu.
func (c *Checker) matchesRead(at readAt, label string, matcher func(oracle.GlobalState) bool) bool {
	return c.matchesReadRows(at, label, 0, matcher)
}

// matchesReadRows is matchesRead for a response carrying rows records the
// matcher compared; a match with at least one is a frozen read (noteFrozenRead).
// Acquires c.mu.
func (c *Checker) matchesReadRows(at readAt, label string, rows int, matcher func(oracle.GlobalState) bool) bool {
	c.mu.Lock()
	matched := false
	c.readStates(at, func(state oracle.GlobalState) bool {
		matched = matcher(state)

		return matched
	})
	c.mu.Unlock()

	if matched {
		dbgf("%s OK", label)
		if rows > 0 {
			noteFrozenRead(at)
		}
	} else {
		dbgf("%s FINDING", label)
	}

	return matched
}

// noteFrozenRead credits a checkpoint read whose returned records matched the
// frozen state; negative outcomes and empty pages verify no data.
func noteFrozenRead(at readAt) {
	if at.checkpoint != 0 {
		noteCheckpointCoverage(checkpointReadCoverage)
	}
}

// boolRows counts the single record a point read returned when found.
func boolRows(found bool) int {
	if found {
		return 1
	}

	return 0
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
// its other inputs from. Nominally one read in four targets a checkpoint:
// registered, deleted and never-created IDs are weighted apart (12:5:3), so a
// long history of deleted checkpoints does not crowd out the registered ones.
// An empty kind falls back to the never-created ID. A known checkpoint's inputs
// come from its frozen state, so the read mostly lands on data it holds. Caller
// holds c.mu.
func (c *Checker) pickReadCheckpoint(src *generation.Source) (uint64, oracle.GlobalState) {
	if !oneIn(src, 4) {
		return 0, c.modelState
	}

	next := c.modelState.NextQueryCheckpointID()
	registered := c.modelState.QueryCheckpointIDs()
	deleted := next - 1 - modelCount(len(registered))

	checkpoint := next
	switch kind := src.Intn(20); {
	case kind < 12 && len(registered) > 0:
		checkpoint = generation.Choice(src, registered)
	case kind >= 12 && kind < 17 && deleted > 0:
		// The rank-th deleted ID: skip the registered ones at or below it.
		checkpoint = 1 + src.Uint64Range(0, deleted-1)
		for _, live := range registered {
			if live <= checkpoint {
				checkpoint++
			}
		}
	}

	if frozen, ok := c.modelState.QueryCheckpointState(checkpoint); ok {
		return checkpoint, frozen
	}

	return checkpoint, c.modelState
}
