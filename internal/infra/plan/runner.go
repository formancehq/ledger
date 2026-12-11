package plan

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/pkg/proposals"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Sentinel errors returned by Run to let callers distinguish which
// phase failed without parsing error strings. Errors from
// proposer.Propose are returned bare (no wrapping) so callers can
// attribute them to Raft-queue diagnostics.
var (
	ErrMarshalProposal                 = errors.New("marshaling proposal")
	ErrAcquireProposalGuard            = errors.New("acquiring proposal guard")
	ErrIncompleteCoverage              = errors.New("incomplete execution plan coverage")
	ErrUnsupportedTechnicalComposition = errors.New("unsupported technical-update composition")
)

// Proposer is the canonical interface for submitting a built Raft
// proposal. Implemented by *node.Node. Run holds the IndexTracker
// mutex itself around the Propose call (both on the slow path via
// ProposalGuard and on the no-preload fast path), so wrapper
// implementations must not re-acquire that lock.
type Proposer interface {
	Propose(ctx context.Context, proposal *node.Proposal) (*futures.Future[state.ApplyResult], error)
}

// RunResult carries the outcome of Run plus per-phase timing and
// rebuild signaling. Callers use the timings to drive their own
// metrics (admission and mirror each emit different histograms /
// counters for the same underlying phases).
//
// On a proposer.Propose failure Run returns a NON-nil RunResult *together
// with* the error: the propose phase was entered, so the result carries
// LockHeldDuration/ProposeStartTime/ProposeDuration for the caller's
// phase-histogram accounting. In that case the result is timing-only —
// Proposal/FSMFuture are nil and the guard is already fully released, so the
// caller must NOT read Proposal/FSMFuture or release the guard. Errors that
// occur BEFORE the propose starts (marshal, guard acquisition) still return
// (nil, err): that phase was never entered and must not be recorded.
type RunResult struct {
	// Proposal is the *node.Proposal that was submitted. Its embedded
	// future resolves when Raft accepts the proposal; call
	// Proposal.Wait() to block on Raft acceptance.
	Proposal *node.Proposal

	// FSMFuture resolves to the FSM apply result once the proposal
	// is applied. Call FSMFuture.Wait() after Proposal.Wait() to
	// block on FSM apply.
	FSMFuture *futures.Future[state.ApplyResult]

	// Guard exposes loader-cleanup. The proposal-lock side is already
	// released by Run before returning; the caller must invoke
	// ReleaseLoaders at the appropriate time (immediately for
	// single-shot callers, deferred until FSM apply for admission's
	// loader dedup across concurrent admissions).
	Guard *ProposalGuard

	// Rebuilt is true when AcquireProposalGuard detected a next-index
	// generation shift between Build and lock acquisition and
	// rebuilt the ExecutionPlan under the lock. Callers can surface this
	// as a counter to track contention.
	Rebuilt bool

	// LockHeldDuration is the time spent holding the proposal lock —
	// from AcquireProposalGuard start through proposer.Propose return.
	// This is what admission's "proposal guard duration" metric
	// measures: the contended portion of the path.
	LockHeldDuration time.Duration

	// ProposeDuration is the proposer.Propose call alone (Raft queue
	// insertion + initial replication, not FSM apply).
	ProposeDuration time.Duration

	// ProposeStartTime marks the wall-clock instant right before the
	// proposer.Propose call. Callers that want a "Propose + Wait"
	// metric (the time from queue insertion through Raft commit) record
	// time.Since(result.ProposeStartTime) after Proposal.Wait() returns.
	ProposeStartTime time.Time
}

// prepareProposal serializes the capability marker selected by the producer
// during order preparation. A later activation cannot change this command.
func (p *Builder) prepareProposal(cmd *raftcmdpb.Proposal) (*node.Proposal, error) {
	return node.NewProposal(cmd.GetId(), cmd)
}

// Run is the single canonical "attach preload + assign bits + propose"
// path shared by admission, mirror, the events emitter, backup workers,
// and every other proposer.
//
// The caller is responsible for:
//   - Calling Build with the slice of WriteOperations the proposal
//     carries (emitting whatever metrics it likes around that call).
//   - Finalizing the command via the finalizeFn callback (caller-specific
//     instrumentation like commandSize.Record).
//   - Releasing the loaders via guard.ReleaseLoaders() at the
//     appropriate time.
//
// Run assigns coverage_bits (and production_bits when a productions
// assigner was attached via WithProductions) on each operation right
// before every finalizeFn invocation — both on the happy path and on the
// rare rebuild path under the proposal guard. The caller's finalizeFn
// must not touch those fields.
//
// On the happy path Run:
//  1. attaches build.ExecutionPlan to cmd,
//  2. iterates build.operations to assign coverage bits over plans,
//  3. invokes the productions assigner if any,
//  4. finalizes cmd before proposal construction,
//  5. marshals the proposal before acquiring the proposal guard,
//  6. acquires the proposal guard (IndexTracker mutex),
//  7. patches PredictedIndex from the tracker's next index,
//  8. re-runs steps 2-4 + marshal if the next-index generation shifted,
//  9. submits the proposal via proposer.Propose,
//
// 10. releases the proposal-lock side of the guard.
//
// PredictedIndex is always set. It is a no-cost backstop: the FSM
// rejects with ErrStaleProposal if the actual Raft index doesn't
// match, catching cases where the tracker inflated due to a dropped
// proposal (e.g. leadership transition).
func (p *Builder) Run(
	ctx context.Context,
	cmd *raftcmdpb.Proposal,
	build *BuildResult,
	finalizeFn func(*raftcmdpb.Proposal) error,
	proposer Proposer,
) (*RunResult, error) {
	// Operational updates write directly to the shared apply batch. Only
	// MirrorSync stages its effects in the business WriteSet, so it is the
	// only update allowed alongside orders. Reject unsupported compositions
	// before serialization or Raft submission; committed entries retain their
	// existing interpreter during replay.
	updates := proposals.TechnicalUpdates(cmd)
	if len(updates) > 1 || (len(updates) == 1 && len(proposals.BatchOrders(cmd)) > 0 && updates[0].GetMirrorSync() == nil) {
		build.ReleaseLoaders()

		return nil, ErrUnsupportedTechnicalComposition
	}

	// Guarantee a unique command ID. The applier keys FSM futures by
	// `cmd.Id` (used by the node proposal factory); two in-flight
	// proposals sharing Id=0 would overwrite each other in
	// `Applier.StoreFuture`, hanging one waiter and routing the apply
	// result to the wrong caller. Several technical callers build
	// `&raftcmdpb.Proposal{...}` directly without going through
	// `commands.NewCommand`, so the runner backstops here rather than
	// requiring discipline at every call site.
	if cmd.GetId() == 0 {
		cmd.Id = commands.GenerateRandomID()
	}

	// Fast path: when the aggregated cache-attribute needs are empty
	// (technical updates whose handlers only write — EventsSink,
	// IdempotencyEviction, ClusterConfig — as well as orders that
	// only touch the IdempotencyStore such as maintenance, signing,
	// schedule operations), the generation revalidation under
	// AcquireProposalGuard has nothing to revalidate. Skip the guard
	// and only hold the tracker mutex long enough to inject
	// PredictedIndex and push into Raft's queue.
	//
	// Gating on AttributeKeysCount (not TotalKeys) so an idempotent
	// no-read order — whose Coverage carry IdempotencyKeys but no cache
	// attribute — also takes the fast path. Otherwise the slow path
	// would serialize a cache_epoch on cmd, and a cluster-config
	// cache reset between Build and apply would spuriously reject the
	// proposal as stale even though it never consulted the cache.
	if build.aggregate.AttributeKeysCount() == 0 {
		return p.runWithoutPreload(ctx, cmd, build, finalizeFn, proposer)
	}

	cmd.ExecutionPlan = build.ExecutionPlan
	if err := build.applyBits(cmd, build.ExecutionPlan.GetAttributes()); err != nil {
		build.ReleaseLoaders()

		return nil, fmt.Errorf("%w: %w", ErrIncompleteCoverage, err)
	}

	if err := finalizeFn(cmd); err != nil {
		build.ReleaseLoaders()

		return nil, fmt.Errorf("%w: %w", ErrMarshalProposal, err)
	}

	// Serialize the full payload before taking the shared proposal lock. The
	// predicted index is zero at this point and is patched below once the
	// tracker guard is held.
	cmd.PredictedIndex = 0
	proposal, err := p.prepareProposal(cmd)
	if err != nil {
		build.ReleaseLoaders()

		return nil, fmt.Errorf("%w: %w", ErrMarshalProposal, err)
	}
	guardStart := time.Now()

	updatedPreloads, guard, err := p.AcquireProposalGuard(build)
	if err != nil {
		if guard != nil {
			guard.ReleaseAll()
		} else {
			// AcquireProposalGuard failed before building a guard, so
			// nobody owns the loaders we just acquired. Release them
			// directly to avoid pinning loader/cache references.
			build.ReleaseLoaders()
		}

		return nil, fmt.Errorf("%w: %w", ErrAcquireProposalGuard, err)
	}

	result := &RunResult{Guard: guard}

	if updatedPreloads != nil {
		// Rare: next-index generation shifted between Build
		// and AcquireProposalGuard. The ExecutionPlan was rebuilt under
		// the proposal lock; re-assign bits + re-marshal the entire
		// Proposal because the rebuild changes preload boundaries and
		// possibly values.
		result.Rebuilt = true
		cmd.ExecutionPlan = updatedPreloads
		if err := build.applyBits(cmd, updatedPreloads.GetAttributes()); err != nil {
			guard.ReleaseAll()

			return nil, fmt.Errorf("%w: %w", ErrIncompleteCoverage, err)
		}

		if err := finalizeFn(cmd); err != nil {
			guard.ReleaseAll()

			return nil, fmt.Errorf("%w (under guard): %w", ErrMarshalProposal, err)
		}

		proposal, err = p.prepareProposal(cmd)
		if err != nil {
			guard.ReleaseAll()

			return nil, fmt.Errorf("%w (under guard): %w", ErrMarshalProposal, err)
		}
	}

	proposal.SetPredictedIndex(p.TrackerNext())

	result.ProposeStartTime = time.Now()
	fsmFuture, err := proposer.Propose(ctx, proposal)
	result.ProposeDuration = time.Since(result.ProposeStartTime)

	if err != nil {
		// The propose phase was entered (ProposeStartTime is set) and the guard
		// was held right up to this failure, so record both durations on the
		// result before releasing. Returning the result — not nil — lets the
		// caller observe the propose/guard phase histograms it entered, keeping
		// them aligned with the total command.duration population even when
		// Propose fails (queue full / shutdown). The guard is fully released
		// here, so the returned result is timing-only for the caller.
		result.LockHeldDuration = time.Since(guardStart)
		guard.ReleaseAll()

		return result, err
	}

	guard.Release()
	result.LockHeldDuration = time.Since(guardStart)
	result.Proposal = proposal
	result.FSMFuture = fsmFuture

	return result, nil
}

// applyBits is the per-marshal hook that flows the proposal's final
// AttributeCoverage slice into every WriteOperation's coverage bitset and
// records each operation's observed absences on the plan entries. Run calls
// this once on the happy path and again on the rare rebuild under guard.
//
// The planLookupKey→position index is built ONCE per call and reused
// across every operation: a proposal's plans slice is identical for
// all operations in the batch, so rebuilding the map per operation
// costs O(N·P) runtime.mapassign for N orders × P plans where O(P)
// suffices.
func (b *BuildResult) applyBits(_ *raftcmdpb.Proposal, plans []*raftcmdpb.AttributeCoverage) error {
	var (
		index     map[planLookupKey]uint32
		planCount = len(plans)
	)

	if planCount > 0 {
		index = buildPlanIndex(plans)
	}

	for _, op := range b.operations {
		if op.Target == nil {
			continue
		}

		bits, err := checkedBitsForNeeds(op.Coverage, plans, index)
		if err != nil {
			return err
		}
		*op.Target = bits
	}

	return b.bindAbsences(plans, index)
}

// bindAbsences lists, on each entry of a freshly built plan, the positions
// of the operations whose planning observed its key as absent. Positions are
// appended in operation order, so each list is strictly increasing.
func (b *BuildResult) bindAbsences(plans []*raftcmdpb.AttributeCoverage, index map[planLookupKey]uint32) error {
	for position, op := range b.operations {
		if op.Coverage == nil {
			continue
		}
		for _, absent := range op.Coverage.Absent {
			planPosition, ok := index[planLookupKey{id: absent.ID, attrCode: absent.AttrCode}]
			if !ok || int(planPosition) >= len(plans) {
				return fmt.Errorf("execution plan omits expected-absent attribute code 0x%x id %x", absent.AttrCode, absent.ID)
			}
			plan := plans[planPosition]
			plan.ExpectedAbsentForOrders = append(plan.ExpectedAbsentForOrders, uint32(position)) // #nosec G115 -- a batch holds far fewer than 2^32 operations.
		}
	}

	return nil
}

// runWithoutPreload is the no-preload fast path of Run. It fires when
// the aggregated needs are empty: there is nothing preloaded so no
// generation revalidation can be wrong, and AcquireProposalGuard would
// do nothing useful. The tracker mutex is held only long enough to
// inject PredictedIndex and push the proposal into Raft's queue.
//
// Returns a RunResult whose Guard wraps build.token so the caller's
// usual ReleaseLoaders() still works uniformly. build.token is typically
// the empty token from a zero-Coverage Build, so ReleaseLoaders is a no-op
// — but symmetry with the slow path keeps the call sites simple.
func (p *Builder) runWithoutPreload(
	ctx context.Context,
	cmd *raftcmdpb.Proposal,
	build *BuildResult,
	finalizeFn func(*raftcmdpb.Proposal) error,
	proposer Proposer,
) (*RunResult, error) {
	// The empty-needs path reads nothing from the cache, so neither
	// the AttributeCoverage slice nor the CacheEpoch must ride on the
	// proposal — both would only trip checkStaleProposal on a
	// cluster-config cache reset between Build and apply. But we
	// keep IdempotencyKeys: machine.Preload applies them to the
	// IdempotencyStore on every node, and dropping them would let an
	// idempotent no-read order (maintenance, signing, etc.) apply
	// twice when the FSM's in-memory map does not already hold the
	// persisted duplicate.
	//
	// Read the keys from build.ExecutionPlan, not cmd.ExecutionPlan:
	// the slow path's `cmd.ExecutionPlan = build.ExecutionPlan`
	// assignment happens after the fast-path branch fires, so the
	// fresh keys Build just resolved live on build.ExecutionPlan
	// only. Reading cmd here would drop them and let a duplicate
	// idempotent order apply twice.
	if idem := build.ExecutionPlan.GetIdempotencyKeys(); len(idem) > 0 {
		cmd.ExecutionPlan = &raftcmdpb.ExecutionPlan{
			IdempotencyKeys: idem,
		}
	} else {
		cmd.ExecutionPlan = nil
	}
	if err := build.applyBits(cmd, nil); err != nil {
		build.ReleaseLoaders()

		return nil, fmt.Errorf("%w: %w", ErrIncompleteCoverage, err)
	}

	if err := finalizeFn(cmd); err != nil {
		build.ReleaseLoaders()

		return nil, fmt.Errorf("%w: %w", ErrMarshalProposal, err)
	}

	// Marshal before taking the tracker lock; only the bounded predicted-index
	// append below belongs in the critical section.
	cmd.PredictedIndex = 0
	proposal, err := p.prepareProposal(cmd)
	if err != nil {
		build.ReleaseLoaders()

		return nil, fmt.Errorf("%w: %w", ErrMarshalProposal, err)
	}
	guard := &ProposalGuard{p: p, token: build.token}

	lockStart := time.Now()

	p.LockTracker()

	proposal.SetPredictedIndex(p.TrackerNext())

	proposeStart := time.Now()
	fsmFuture, err := proposer.Propose(ctx, proposal)
	proposeDuration := time.Since(proposeStart)

	lockHeld := time.Since(lockStart)

	p.UnlockTracker()

	if err != nil {
		guard.ReleaseLoaders()

		// Mirror the slow path: the propose phase was entered, so return a
		// timing-only result (guard already released) alongside the error so the
		// caller can record the propose/guard phase it entered.
		return &RunResult{
			LockHeldDuration: lockHeld,
			ProposeStartTime: proposeStart,
			ProposeDuration:  proposeDuration,
		}, err
	}

	return &RunResult{
		Proposal:         proposal,
		FSMFuture:        fsmFuture,
		Guard:            guard,
		LockHeldDuration: lockHeld,
		ProposeStartTime: proposeStart,
		ProposeDuration:  proposeDuration,
	}, nil
}
