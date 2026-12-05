package admission

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/health"
	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

var tracer = otel.Tracer("admission")

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source admission.go -destination proposer_generated_test.go -typed -package admission . Proposer
type Proposer interface {
	Propose(context.Context, *node.Proposal) (*futures.Future[state.ApplyResult], error)
	InitialIndex() uint64
}

// Admission handles the admission of orders into the Raft cluster.
// It is responsible for preloading volumes and proposing commands.
type Admission struct {
	store                 *dal.Store
	logger                logging.Logger
	proposer              Proposer
	membershipCoordinator *membership.Coordinator
	writeGate             health.WriteGate
	keyStore              *keystore.KeyStore
	sharedState           *state.SharedState
	builder               *plan.Builder
	attrs                 *attributes.Attributes
	numscriptCache        *numscript.NumscriptCache
	waitLeaderReady       func(context.Context) error
	// auditProjectionState is node-local admission state. It may reject a
	// checkpoint proposal before Raft, but never affects deterministic apply.
	auditProjectionState func() (disabled, rebuilding bool)

	// clusterPolicyCommitted latches once the replicated cluster policy is
	// observed committed (revision > 0). The steady-state write path then skips
	// the store read; the poll in waitClusterPolicyReady runs only during the
	// startup window before a fresh leader's reconciler commits the policy.
	clusterPolicyCommitted atomic.Bool
	auditKeyCommitted      atomic.Bool

	// Metrics (noop when metricsEnabled is false)
	metricsEnabled                 bool
	commandDurationHistogram       metric.Float64Histogram
	commandSizeHistogram           metric.Int64Histogram
	proposeQueueLoadHistogram      metric.Int64Histogram
	proposeQueueInflight           atomic.Int32
	proposeQueueFullCounter        metric.Int64Counter
	proposeDurationHistogram       metric.Float64Histogram
	fsmFutureWaitHistogram         metric.Float64Histogram
	proposalGuardDurationHistogram metric.Float64Histogram
	proposalGuardRebuildCounter    metric.Int64Counter
	preloadDurationHistogram       metric.Float64Histogram
	preloadCounter                 metric.Int64Counter
	preloadKeysNeededCounter       metric.Int64Counter
	preloadCacheHitsCounter        metric.Int64Counter
	missingCallerCounter           metric.Int64Counter
	callerSubjectEmptyCounter      metric.Int64Counter
	actionCounter                  metric.Int64Counter
	actionErrorsCounter            metric.Int64Counter

	// Per-phase histograms — decompose command.duration into
	// resolve_batch (signature verify) + orders_prep (orders + coverage
	// extraction) + scripts (numscript resolution + coverage enrichment) +
	// response_resolution (idempotent-replay log reads after FSM apply).
	// The remaining phases (preload build, propose, fsm wait) already have
	// their own histograms above.
	resolveBatchDurationHistogram       metric.Float64Histogram
	ordersPreparationDurationHistogram  metric.Float64Histogram
	scriptsDurationHistogram            metric.Float64Histogram
	responseResolutionDurationHistogram metric.Float64Histogram
}

// phaseBucketBoundaries are the explicit bucket boundaries, in seconds, for the
// µs-scale per-phase histograms (resolve_batch, orders_preparation, scripts,
// response_resolution). The fast phases run in the single-digit-µs range
// (resolve_batch ~2.4µs, scripts ~0.7µs — see ADR 0002), so the first positive
// boundary must be ~1µs: a coarser first bucket (e.g. 100µs) would collapse
// every sub-100µs observation into one bucket, and histogram_quantile would
// then interpolate all percentiles linearly across [0,100µs) — a meaningless
// panel. The upper boundaries keep the range wide enough to catch orders_prep
// (~215µs) and pathological stalls.
var phaseBucketBoundaries = []float64{
	0, 0.000001, 0.000005, 0.00001, 0.000025, 0.00005, 0.0001, 0.0005, 0.002, 0.01, 0.05, 0.2, 1,
}

// NewAdmission creates a new Admission handler.
// WithMetrics enables admission metrics. By default metrics are disabled
// (noop) to avoid contention under high concurrency.
func WithMetrics() func(*Admission) {
	return func(a *Admission) {
		a.metricsEnabled = true
	}
}

// WithAuditProjectionState prevents every admission trigger (public Apply,
// ClusterService and the automatic scheduler) from committing a query
// checkpoint whose audit projection cannot be materialized on this node.
func WithAuditProjectionState(state func() (disabled, rebuilding bool)) func(*Admission) {
	return func(a *Admission) {
		a.auditProjectionState = state
	}
}

func NewAdmission(
	store *dal.Store,
	logger logging.Logger,
	proposer Proposer,
	membershipCoordinator *membership.Coordinator,
	builder *plan.Builder,
	meterProvider metric.MeterProvider,
	writeGate health.WriteGate,
	keyStore *keystore.KeyStore,
	sharedState *state.SharedState,
	attrs *attributes.Attributes,
	numscriptCache *numscript.NumscriptCache,
	waitLeaderReady func(context.Context) error,
	opts ...func(*Admission),
) *Admission {
	a := &Admission{
		store:                 store,
		logger:                logger,
		proposer:              proposer,
		membershipCoordinator: membershipCoordinator,
		builder:               builder,
		writeGate:             writeGate,
		keyStore:              keyStore,
		sharedState:           sharedState,
		attrs:                 attrs,
		numscriptCache:        numscriptCache,
		waitLeaderReady:       waitLeaderReady,
	}
	for _, opt := range opts {
		opt(a)
	}

	// Use noop meter when metrics are disabled to eliminate contention
	// from OTel histogram/counter internals under high concurrency.
	var meter metric.Meter
	if a.metricsEnabled {
		meter = meterProvider.Meter("admission")
	} else {
		meter = noop.Meter{}
	}

	commandDurationHistogram, err := meter.Float64Histogram(
		"admission.command.duration",
		metric.WithDescription("Total time to resolve a command, from batch resolution through future resolution (excludes the write-gate and leader-readiness waits). Decomposes into the resolve_batch, orders_preparation, scripts, preload, propose, fsm_future.wait, and response_resolution phase histograms. response_resolution covers the post-apply log reads (ReadLogBySequence) done for idempotent replays, so command.duration is fully accounted for even on the replay path."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.001, 0.005, 0.02, 0.1, 0.5, 2,
		),
	)
	if err != nil {
		panic(err)
	}

	commandSizeHistogram, err := meter.Int64Histogram(
		"admission.command.size",
		metric.WithDescription("Size of marshalled Raft commands in bytes"),
		metric.WithUnit("By"),
		metric.WithExplicitBucketBoundaries(
			0, 512, 2048, 8192, 32768, 131072, 524288,
		),
	)
	if err != nil {
		panic(err)
	}

	proposeQueueLoadHistogram, err := meter.Int64Histogram(
		"admission.propose_queue.load",
		metric.WithDescription("Propose queue load"),
		metric.WithUnit("{proposal}"),
	)
	if err != nil {
		panic(err)
	}

	proposeQueueFullCounter, err := meter.Int64Counter(
		"admission.propose_queue.overflows",
		metric.WithDescription("Number of times the propose queue was full"),
		metric.WithUnit("{proposal}"),
	)
	if err != nil {
		panic(err)
	}

	proposeDurationHistogram, err := meter.Float64Histogram(
		"admission.propose.duration",
		metric.WithDescription("Time waiting for Raft to accept and replicate a proposal (Propose + Wait)"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.001, 0.005, 0.02, 0.1, 0.5, 2,
		),
	)
	if err != nil {
		panic(err)
	}

	fsmFutureWaitHistogram, err := meter.Float64Histogram(
		"admission.fsm_future.wait.duration",
		metric.WithDescription("Time waiting for FSM to apply the command after Raft acceptance. Spikes here indicate gating or pipeline stalls."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.001, 0.005, 0.02, 0.1, 0.5, 2,
		),
	)
	if err != nil {
		panic(err)
	}

	proposalGuardDurationHistogram, err := meter.Float64Histogram(
		"admission.proposal_guard.duration",
		metric.WithDescription("Time from requesting the proposal guard until Propose returns: lock wait plus hold"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.002, 0.01, 0.05, 0.2, 1,
		),
	)
	if err != nil {
		panic(err)
	}

	proposalGuardRebuildCounter, err := meter.Int64Counter(
		"admission.proposal_guard.rebuilds",
		metric.WithDescription("Number of times the proposal guard had to rebuild preloads due to boundary shift"),
		metric.WithUnit("{rebuild}"),
	)
	if err != nil {
		panic(err)
	}

	preloadDurationHistogram, err := meter.Float64Histogram(
		"admission.preload.duration",
		metric.WithDescription("Time spent loading preload values from store"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.002, 0.01, 0.05, 0.2, 1,
		),
	)
	if err != nil {
		panic(err)
	}

	preloadCounter, err := meter.Int64Counter(
		"admission.preloads",
		metric.WithDescription("Total number of preload operations from store"),
		metric.WithUnit("{preload}"),
	)
	if err != nil {
		panic(err)
	}

	preloadKeysNeededCounter, err := meter.Int64Counter(
		"admission.preload.keys_needed",
		metric.WithDescription("Total number of keys that needed resolving during preload"),
		metric.WithUnit("{key}"),
	)
	if err != nil {
		panic(err)
	}

	preloadCacheHitsCounter, err := meter.Int64Counter(
		"admission.preload.cache_hits",
		metric.WithDescription("Total number of keys found guaranteed in cache (no store read needed)"),
		metric.WithUnit("{key}"),
	)
	if err != nil {
		panic(err)
	}

	actionCounter, err := meter.Int64Counter(
		"admission.actions",
		metric.WithDescription("Total number of orders (actions) admission processed, tagged by order_type. Counts every order attempted in the batch; not gated on the FSM apply outcome."),
		metric.WithUnit("{action}"),
	)
	if err != nil {
		panic(err)
	}

	actionErrorsCounter, err := meter.Int64Counter(
		"admission.action.errors",
		metric.WithDescription("Number of orders (actions) whose admission batch ended in error, tagged by order_type. A strict subset of admission.actions."),
		metric.WithUnit("{action}"),
	)
	if err != nil {
		panic(err)
	}

	missingCallerCounter, err := meter.Int64Counter(
		"admission.audit.missing_caller.writes",
		metric.WithDescription("Committed writes with a missing caller snapshot or unset principal"),
		metric.WithUnit("{write}"),
	)
	if err != nil {
		panic(err)
	}

	callerSubjectEmptyCounter, err := meter.Int64Counter(
		"admission.audit.empty_caller_subject.writes",
		metric.WithDescription("Committed user writes whose caller has a source but an empty subject (e.g. Ed25519 token without sub)"),
		metric.WithUnit("{write}"),
	)
	if err != nil {
		panic(err)
	}

	resolveBatchDurationHistogram, err := meter.Float64Histogram(
		"admission.resolve_batch.duration",
		metric.WithDescription("Time spent verifying batch signature and unmarshaling the trusted ApplyBatch"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(phaseBucketBoundaries...),
	)
	if err != nil {
		panic(err)
	}

	ordersPreparationDurationHistogram, err := meter.Float64Histogram(
		"admission.orders_preparation.duration",
		metric.WithDescription("Time spent converting requests to orders and extracting preload needs (excludes script-dependent needs)"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(phaseBucketBoundaries...),
	)
	if err != nil {
		panic(err)
	}

	scriptsDurationHistogram, err := meter.Float64Histogram(
		"admission.script.duration",
		metric.WithDescription("Time spent resolving Numscript references and enriching preload needs with script-discovered volumes/metadata"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(phaseBucketBoundaries...),
	)
	if err != nil {
		panic(err)
	}

	responseResolutionDurationHistogram, err := meter.Float64Histogram(
		"admission.response_resolution.duration",
		metric.WithDescription("Time spent resolving FSM results into concrete logs after apply, including the ReadLogBySequence reads done for idempotent replays (ReferenceSequence entries). Zero for the common create path; non-zero only when the FSM returns replay references."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(phaseBucketBoundaries...),
	)
	if err != nil {
		panic(err)
	}

	a.commandDurationHistogram = commandDurationHistogram
	a.commandSizeHistogram = commandSizeHistogram
	a.proposeQueueLoadHistogram = proposeQueueLoadHistogram
	a.proposeQueueFullCounter = proposeQueueFullCounter
	a.proposeDurationHistogram = proposeDurationHistogram
	a.fsmFutureWaitHistogram = fsmFutureWaitHistogram
	a.proposalGuardDurationHistogram = proposalGuardDurationHistogram
	a.proposalGuardRebuildCounter = proposalGuardRebuildCounter
	a.preloadDurationHistogram = preloadDurationHistogram
	a.preloadCounter = preloadCounter
	a.preloadKeysNeededCounter = preloadKeysNeededCounter
	a.preloadCacheHitsCounter = preloadCacheHitsCounter
	a.missingCallerCounter = missingCallerCounter
	a.callerSubjectEmptyCounter = callerSubjectEmptyCounter
	a.actionCounter = actionCounter
	a.actionErrorsCounter = actionErrorsCounter
	a.resolveBatchDurationHistogram = resolveBatchDurationHistogram
	a.ordersPreparationDurationHistogram = ordersPreparationDurationHistogram
	a.scriptsDurationHistogram = scriptsDurationHistogram
	a.responseResolutionDurationHistogram = responseResolutionDurationHistogram

	return a
}

// observeCallerSnapshot retains post-commit diagnostics as a defense-in-depth
// check. Admission and the FSM reject malformed snapshots before this point.
func (a *Admission) observeCallerSnapshot(ctx context.Context, snap *commonpb.CallerSnapshot) {
	if snap == nil || snap.GetPrincipal() == nil {
		a.logger.Errorf("committed write has a missing caller snapshot or unset principal: audit entry will be unattributed")
		a.missingCallerCounter.Add(ctx, 1)

		return
	}

	id := snap.GetAuthenticated().GetIdentity()
	switch id.GetSource().(type) {
	case *commonpb.CallerIdentity_KeyId, *commonpb.CallerIdentity_Issuer:
		if id.GetSubject() == "" {
			a.logger.Infof("committed write caller has a source but an empty subject: audit entry identifies the caller only by source")
			a.callerSubjectEmptyCounter.Add(ctx, 1)
		}
	}
}

// recordActionOutcome tallies the per-order admission counters at the single
// Admit exit. It runs as a deferred call registered only once the batch's orders
// have been built, so pre-order (structural) failures — bad signature,
// maintenance mode, request-to-order conversion — carry no order_type and are
// intentionally excluded.
//
// admission.actions counts every order attempted, regardless of outcome.
// A batch is one atomic Raft command with a single outcome, so on failure
// (*errp != nil) every order in the batch is counted as errored under its own
// order_type: none of them applied. That keeps admission.action.errors a
// strict subset of admission.actions (error rate ∈ [0, 1]). order_type
// reuses domain.AuditOrderType so the labels stay consistent with the audit
// filter DSL (EN-1305 / EN-1582). Recording stays on the admission path; the FSM
// apply path is never touched.
func (a *Admission) recordActionOutcome(ctx context.Context, orders []*raftcmdpb.Order, errp *error) {
	failed := *errp != nil
	for _, order := range orders {
		attrs := metric.WithAttributes(attribute.String("order_type", domain.AuditOrderType(order)))
		a.actionCounter.Add(ctx, 1, attrs)
		if failed {
			a.actionErrorsCounter.Add(ctx, 1, attrs)
		}
	}
}

// recordPhaseOnExit starts timing a phase and returns an idempotent stop
// function that records the elapsed duration into hist exactly once.
//
// A phase's duration histogram must cover the SAME request population as
// admission.command.duration (which is deferred and fires on every return,
// including failed commands). If we only Record() after the phase's work
// succeeds, a command that fails mid-phase is counted by command.duration but
// not by the phase histogram, so the advertised decomposition is misleading on
// the error population. To keep the populations aligned:
//
//   - the caller `defer stop()` immediately after entering the phase, so an
//     early error return still records the phase it actually entered;
//   - the caller also calls stop() explicitly at the phase's normal end, so
//     the success-path measurement stops at the true phase boundary rather than
//     at function return.
//
// stop() is idempotent (guarded by a bool), so the explicit success-path call
// and the deferred call never double-count. Phases that were never entered (we
// returned before calling recordPhaseOnExit) record nothing — no spurious
// zero-duration observation.
func (a *Admission) recordPhaseOnExit(ctx context.Context, hist metric.Float64Histogram) func() {
	start := time.Now()
	recorded := false

	return func() {
		if recorded {
			return
		}
		recorded = true
		hist.Record(ctx, time.Since(start).Seconds())
	}
}

// Admit implements the ctrl.Admission interface.
// Preload Strategy for Volumes:
// 1. Volumes transition from store to cache after rotation at index R
// 2. For operations at nextIndex N, a volume V is guaranteed in cache if N > R(V)
// 3. When not guaranteed, load base value from store at boundary B(nextIndex)
// 4. For volumes not guaranteed in cache, load base values from store at B(nextIndex)
// 5. Propose command with Preload containing base values.
func (a *Admission) Admit(ctx context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
	return a.admit(ctx, func(ctx context.Context, caller *commonpb.CallerSnapshot) (*preparedAdmission, error) {
		return a.prepareExecutionBatch(ctx, caller, req)
	}, a.proposeAdmission)
}

// AdmitClusterPolicy admits the leader's internal cluster-policy reconciliation
// without routing an internal command through the public Apply envelope.
func (a *Admission) AdmitClusterPolicy(ctx context.Context, policy *commonpb.ClusterPolicy) (*domain.ApplyResult, error) {
	if policy == nil {
		return nil, errors.New("cluster policy must not be nil")
	}

	return a.admit(ctx, func(ctx context.Context, caller *commonpb.CallerSnapshot) (*preparedAdmission, error) {
		return a.prepareClusterPolicy(ctx, caller, policy)
	}, a.proposeClusterPolicy)
}

func (a *Admission) AdmitCapabilityTransition(ctx context.Context, transition *commonpb.CapabilityActivation) (*domain.ApplyResult, error) {
	if transition == nil || transition.GetId() == 0 {
		return nil, errors.New("capability transition requires a non-zero id")
	}
	if !transition.GetActive() {
		return nil, errors.New("capability transition must activate")
	}

	return a.admit(ctx, func(ctx context.Context, caller *commonpb.CallerSnapshot) (*preparedAdmission, error) {
		command := commands.NewCommand()
		command.Payload = &raftcmdpb.Proposal_CapabilityActivation{CapabilityActivation: transition.CloneVT()}

		return a.prepareControl(ctx, caller, command)
	}, a.proposeClusterPolicy)
}

type preparedAdmission struct {
	command *raftcmdpb.Proposal
	build   *plan.BuildResult
	orders  []*raftcmdpb.Order
}

type preparedBatchOrders struct {
	orders               []*raftcmdpb.Order
	needs                *plan.Coverage
	perOrder             []*plan.Coverage
	requiredCapabilities []uint32
}

func (a *Admission) prepareExecutionBatch(ctx context.Context, caller *commonpb.CallerSnapshot, req *servicepb.ApplyRequest) (*preparedAdmission, error) {
	batch, err := a.prepareExecutionBatchAdmission(ctx, req)
	if err != nil {
		return nil, err
	}

	batchOrders, err := a.prepareBatchOrders(ctx, batch)
	prepared := &preparedAdmission{}
	if batchOrders != nil {
		prepared.orders = batchOrders.orders
	}
	if err != nil {
		return prepared, err
	}

	prepared.command, prepared.build, err = a.buildExecutionBatchPreload(ctx, caller, batch, batchOrders)

	return prepared, err
}

func (a *Admission) prepareClusterPolicy(ctx context.Context, caller *commonpb.CallerSnapshot, policy *commonpb.ClusterPolicy) (*preparedAdmission, error) {
	command := commands.NewCommand()
	configuration := policy.CloneVT()
	configuration.CapabilityActivations = nil
	command.Payload = &raftcmdpb.Proposal_SetClusterPolicy{
		SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: configuration, ConfigurationOnly: true},
	}

	return a.prepareControl(ctx, caller, command)
}

func (a *Admission) prepareControl(ctx context.Context, caller *commonpb.CallerSnapshot, command *raftcmdpb.Proposal) (*preparedAdmission, error) {
	if err := a.checkAdmissionMaintenance(true); err != nil {
		return nil, err
	}
	command.CallerSnapshot = caller

	// A policy control has no orders or FSM cache reads. It still receives an
	// empty execution plan so the shared guarded proposer can stamp its index.
	build, err := a.buildPreload(ctx, command, plan.NewCoverage(), nil)
	if err != nil {
		return nil, err
	}

	return &preparedAdmission{command: command, build: build}, nil
}

type admissionPropose func(context.Context, *raftcmdpb.Proposal, *plan.BuildResult) (*futures.Future[state.ApplyResult], func(), error)

func (a *Admission) admit(ctx context.Context, prepare func(context.Context, *commonpb.CallerSnapshot) (*preparedAdmission, error), propose admissionPropose) (response *domain.ApplyResult, err error) {
	caller, err := auth.ResolveCallerAttribution(ctx)
	if err != nil {
		invalid, ok := errors.AsType[*domain.ErrInvalidCallerAttribution](err)
		if !ok {
			return nil, fmt.Errorf("resolving caller attribution: %w", err)
		}

		return nil, invalid
	}

	if err := a.writeGate.CheckWritesAllowed(); err != nil {
		return nil, err
	}

	// Wait for the FSM to be caught up after a leadership transition.
	// This ensures admission pre-reads (revert postings, numscript resolution)
	// see all committed entries from the previous leader.
	if err := a.waitLeaderReady(ctx); err != nil {
		return nil, fmt.Errorf("waiting for leader readiness: %w", err)
	}

	// Exclude caller, write-gate, and leader-readiness waits from command duration.
	start := time.Now()
	defer func() {
		a.commandDurationHistogram.Record(ctx, time.Since(start).Seconds())
	}()

	var orders []*raftcmdpb.Order
	defer func() {
		if orders != nil {
			a.recordActionOutcome(ctx, orders, &err)
		}
	}()
	for {
		prepared, prepareErr := prepare(ctx, caller.Snapshot())
		if prepared != nil {
			orders = prepared.orders
		}
		if prepareErr != nil {
			return nil, prepareErr
		}
		fsmFuture, cleanup, proposeErr := propose(ctx, prepared.command, prepared.build)
		if proposeErr != nil {
			if !errors.Is(proposeErr, capabilities.ErrActivationPending) {
				return nil, proposeErr
			}
			timer := time.NewTimer(clusterPolicyReadyPollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()

				return nil, fmt.Errorf("waiting for capability activation: %w", ctx.Err())
			case <-timer.C:
			}
			if err := a.writeGate.CheckWritesAllowed(); err != nil {
				return nil, err
			}
			if err := a.waitLeaderReady(ctx); err != nil {
				return nil, err
			}

			continue
		}
		defer cleanup()

		return a.resolveAdmissionResult(ctx, prepared.command, fsmFuture)
	}
}

func (a *Admission) proposeClusterPolicy(ctx context.Context, command *raftcmdpb.Proposal, build *plan.BuildResult) (*futures.Future[state.ApplyResult], func(), error) {
	// Fence membership before the proposal guard locks the index tracker.
	if a.membershipCoordinator == nil {
		return nil, nil, errors.New("cluster policy admission has no membership coordinator")
	}
	release, err := a.membershipCoordinator.AcquireClusterPolicy(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("fencing membership for cluster policy: %w", err)
	}
	future, cleanup, err := a.proposeAdmission(ctx, command, build)
	release(future)

	return future, cleanup, err
}

func (a *Admission) prepareExecutionBatchAdmission(ctx context.Context, req *servicepb.ApplyRequest) (verifiedBatch, error) {
	batch, err := a.resolveExecutionBatch(ctx, req)
	if err != nil {
		return verifiedBatch{}, err
	}
	if err := a.checkAdmissionMaintenance(allRequestsAreMaintenanceMode(batch.requests)); err != nil {
		return verifiedBatch{}, err
	}

	if err := a.checkQueryCheckpointProjectionReady(batch.requests); err != nil {
		return verifiedBatch{}, err
	}

	// Only audited execution batches need the replicated audit key and policy.
	if err := a.waitAuditKeyReady(ctx); err != nil {
		return verifiedBatch{}, err
	}
	if err := a.waitClusterPolicyReady(ctx); err != nil {
		return verifiedBatch{}, err
	}

	return batch, nil
}

func (a *Admission) resolveExecutionBatch(ctx context.Context, req *servicepb.ApplyRequest) (verifiedBatch, error) {
	ctx, sigSpan := tracer.Start(ctx, "admission.verify_signatures")
	defer sigSpan.End()

	resolveBatchStart := time.Now()
	batch, err := a.resolveBatch(ctx, req)
	a.resolveBatchDurationHistogram.Record(ctx, time.Since(resolveBatchStart).Seconds())
	if err != nil {
		return verifiedBatch{}, err
	}

	return batch, nil
}

func (a *Admission) checkAdmissionMaintenance(allowInMaintenance bool) error {
	if _, index := a.sharedState.Drain(); index != 0 {
		return ErrMaintenanceMode
	}

	// Maintenance blocks business requests; SetMaintenanceMode batches and
	// internal policy reconciliation are allowed by their callers.
	if a.sharedState.MaintenanceMode() && !allowInMaintenance {
		return ErrMaintenanceMode
	}

	return nil
}

func (a *Admission) prepareBatchOrders(ctx context.Context, batch verifiedBatch) (*preparedBatchOrders, error) {
	// Fix the committed activation snapshot before converting requests to orders.
	// Idempotency and signature are batch-level now
	// (carried on the Proposal), so orders no longer hold either.
	//
	// stopOrdersPrep records on every exit from this phase (see
	// recordPhaseOnExit) so a command that fails in requestsToOrders or
	// extractPreloadNeeds is still counted by the orders_preparation histogram,
	// keeping it aligned with command.duration's population.
	stopOrdersPrep := a.recordPhaseOnExit(ctx, a.ordersPreparationDurationHistogram)
	defer stopOrdersPrep()

	policy, err := query.ReadClusterPolicy(a.store)
	if err != nil {
		return nil, fmt.Errorf("reading committed capability policy: %w", err)
	}
	orders, overlay, err := a.requestsToOrders(ctx, batch.requests, batch.sig)
	if err != nil {
		return nil, fmt.Errorf("converting requests to orders: %w", err)
	}
	prepared := &preparedBatchOrders{orders: orders}

	// Step 1: Extract preload needs and capabilities in one order traversal.
	a.collectPreloadNeeds(prepared, overlay, capabilities.ActiveIDs(policy))

	// The batch idempotency key is preloaded once for the whole proposal. It
	// rides on the first order's needs — idempotency keys are not coverage-gated
	// (machine.Preload installs them unconditionally), so any order carries it
	// and the FSM's per-proposal dedup check finds it. Empty key = no idempotency.
	if batch.key != "" && len(orders) > 0 {
		prepared.needs.AddIdempotencyKey(batch.key)
		prepared.perOrder[0].AddIdempotencyKey(batch.key)
	}

	// Orders-preparation phase ends here on the success path; record now so the
	// measurement stops at the true boundary. The deferred stop above becomes a
	// no-op (idempotent).
	stopOrdersPrep()

	// Step 2: Resolve script references and discover script dependencies.
	// This enriches needs with volumes/metadata discovered from scripts.
	//
	// stopScripts, like stopOrdersPrep, records on every exit so a command that
	// fails in resolveScriptsAndEnrichNeeds is still counted by the scripts
	// histogram.
	stopScripts := a.recordPhaseOnExit(ctx, a.scriptsDurationHistogram)
	defer stopScripts()

	if err := a.resolveScriptsAndEnrichNeeds(ctx, orders, overlay, prepared.needs, prepared.perOrder, batch.key != ""); err != nil {
		return prepared, err
	}
	stopScripts()

	return prepared, nil
}

func (a *Admission) buildExecutionBatchPreload(ctx context.Context, caller *commonpb.CallerSnapshot, batch verifiedBatch, prepared *preparedBatchOrders) (*raftcmdpb.Proposal, *plan.BuildResult, error) {
	// Step 3-5: Build preloads via shared Builder (no lock)
	cmd := commands.NewCommand(prepared.orders...)
	cmd.RequiredCapabilities = prepared.requiredCapabilities
	cmd.CallerSnapshot = caller
	if batch.key != "" {
		cmd.Idempotency = &commonpb.Idempotency{Key: batch.key}
	}
	cmd.Signature = batch.sig

	// Build the per-order WriteOperation slice. Each operation carries
	// its Coverage (for preload aggregation) and a Target pointer that
	// the runner writes the computed bitset into at marshal time —
	// pointer over closure avoids one heap alloc per order (the
	// captured index).
	operations := make([]plan.WriteOperation, len(prepared.orders))
	cmdOrders := cmd.GetBatch().GetOrders()
	for i := range prepared.orders {
		// coverage_bits lives on OrderTechnical, which may already exist from the
		// inputs-resolution-hash pass above; orderTechnical is nil-safe either
		// way, so Build can be pointed straight at the field it fills.
		operations[i] = plan.WriteOperation{
			Coverage: prepared.perOrder[i],
			Target:   &orderTechnical(cmdOrders[i]).CoverageBits,
		}
	}
	build, err := a.buildPreload(ctx, cmd, prepared.needs, operations)
	if err == nil {
		build.SetAbsenceExpectations(plan.AbsenceExpectations(prepared.perOrder))
	}

	return cmd, build, err
}

func (a *Admission) buildPreload(ctx context.Context, cmd *raftcmdpb.Proposal, needs *plan.Coverage, operations []plan.WriteOperation) (*plan.BuildResult, error) {
	ctx, preloadSpan := tracer.Start(ctx, "admission.preload",
		trace.WithAttributes(
			attribute.Int("preload.attributes_total", needs.AttributeKeysCount()),
			attribute.Int("preload.idempotency_keys", len(needs.IdempotencyKeys)),
		))

	preloadStart := time.Now()
	// The producer supplies the aggregate coverage and per-operation targets.
	// A policy control supplies empty coverage and no operations.
	build, err := a.builder.Build(needs, operations)
	a.preloadDurationHistogram.Record(ctx, time.Since(preloadStart).Seconds())
	if err != nil {
		preloadSpan.End()
		build.ReleaseLoaders()

		return nil, fmt.Errorf("building preloads: %w", err)
	}

	totalKeys := int64(needs.TotalKeys())

	var storeReads int64
	for _, plan := range build.ExecutionPlan.GetAttributes() {
		if plan.GetValue() != nil {
			storeReads++
		}
	}

	cacheHits := totalKeys - storeReads

	a.preloadCounter.Add(ctx, 1)
	a.preloadKeysNeededCounter.Add(ctx, totalKeys)
	a.preloadCacheHitsCounter.Add(ctx, cacheHits)

	cmd.ExecutionPlan = build.ExecutionPlan

	preloadSpan.End()

	return build, nil
}

func (a *Admission) proposeAdmission(ctx context.Context, cmd *raftcmdpb.Proposal, build *plan.BuildResult) (*futures.Future[state.ApplyResult], func(), error) {
	// Step 5: Marshal + acquire proposal guard + set PredictedIndex
	// + propose, all via the shared preload runner. The runner also
	// patches PredictedIndex onto the pre-marshaled buffer (or
	// re-marshals on the rare boundary-shift rebuild).
	//
	// Per-order coverage bits depend on the final AttributeCoverage slice
	// (positions in cmd.ExecutionPlan.Attributes), and AcquireProposalGuard may
	// swap cmd.ExecutionPlan for a rebuilt ExecutionPlan on a generation shift.
	// Compute the bits before final proposal construction so every rebuild sees the
	// current Preload — the runner calls finalizeFn again after the
	// rebuild, keeping bits and plans in sync.
	ctx, proposeSpan := tracer.Start(ctx, "admission.propose")

	runResult, err := a.builder.Run(
		ctx, cmd, build,
		func(c *raftcmdpb.Proposal) error {
			// Coverage and productions are already assigned by the
			// runner before this callback runs. The node proposal factory
			// performs the canonical serialization; this callback only
			// records the final command size.
			a.commandSizeHistogram.Record(ctx, int64(c.SizeVT()))

			return nil
		},
		a.proposer,
	)
	if err != nil {
		proposeSpan.End()

		// Record the propose/guard phase histograms when the propose was
		// actually entered. On a proposer.Propose failure (queue full / shutdown)
		// Run returns a non-nil, timing-only runResult: the guard was held and
		// Propose was attempted, so those phases belong in their histograms to
		// stay aligned with command.duration's population. Marshal / guard-acquire
		// failures return a nil runResult (the propose never started), so this
		// block is skipped and nothing is recorded — the "only record entered
		// phases" discipline. The guard is already released by Run in this case,
		// so we only read timing here.
		if runResult != nil {
			a.proposalGuardDurationHistogram.Record(ctx, runResult.LockHeldDuration.Seconds())
			a.proposeDurationHistogram.Record(ctx, runResult.ProposeDuration.Seconds())
		}
		if errors.Is(err, capabilities.ErrActivationPending) || errors.Is(err, capabilities.ErrCapabilityUnsupported) {
			return nil, nil, err
		}

		// Distinguish proposer error (queue full / shutdown) from
		// marshal / guard errors via the runner's phase sentinels.
		// The marshal and guard wrappers carry their own diagnostic
		// already; the bare propose error is the queue-full case.
		if !errors.Is(err, plan.ErrMarshalProposal) && !errors.Is(err, plan.ErrAcquireProposalGuard) {
			a.logger.WithFields(map[string]any{
				"channel": "raft.node.propose",
			}).Errorf("Proposal failed: %v", err)
			a.proposeQueueFullCounter.Add(context.Background(), 1)
		}

		return nil, nil, err
	}

	if runResult.Rebuilt {
		a.proposalGuardRebuildCounter.Add(ctx, 1)
	}

	a.proposalGuardDurationHistogram.Record(ctx, runResult.LockHeldDuration.Seconds())
	a.proposeQueueLoadHistogram.Record(context.Background(), int64(a.proposeQueueInflight.Add(1)))

	guard := runResult.Guard
	fsmFuture := runResult.FSMFuture
	proposal := runResult.Proposal

	// Old semantic preserved: "admission.propose.duration" measures
	// Propose + Wait combined (queue insertion through Raft commit
	// acceptance). The runner exposes ProposeStartTime so we can compute this
	// without holding our own timer.
	//
	// recordProposeDuration is called on BOTH the proposal.Wait error path and
	// the success path, so a proposal that is accepted-then-fails-in-Wait is
	// still counted by the propose histogram (the propose+wait time elapsed
	// regardless of outcome). It is NOT recorded on the earlier builder.Run
	// error path above: if Run fails, ProposeStartTime is unset (the propose
	// never started — marshal/guard failure), and that phase was genuinely
	// never entered, so it must record nothing rather than a bogus
	// time.Since(zero).
	recordProposeDuration := func() {
		a.proposeDurationHistogram.Record(ctx, time.Since(runResult.ProposeStartTime).Seconds())
	}

	if _, err := proposal.Wait(ctx); err != nil {
		recordProposeDuration()
		proposeSpan.End()
		guard.ReleaseLoaders()
		a.proposeQueueInflight.Add(-1)

		// The proposal was already enqueued. Keep its completion handle so
		// capability activation retains the membership fence after cancellation.
		return fsmFuture, nil, err
	}

	recordProposeDuration()
	proposeSpan.End()

	// Keep loaders alive until the FSM future has resolved.
	cleanup := func() {
		guard.ReleaseLoaders()
		a.proposeQueueInflight.Add(-1)
	}

	return fsmFuture, cleanup, nil
}

func (a *Admission) resolveAdmissionResult(ctx context.Context, cmd *raftcmdpb.Proposal, fsmFuture *futures.Future[state.ApplyResult]) (*domain.ApplyResult, error) {
	// Wait for FSM to apply the command
	ctx, fsmSpan := tracer.Start(ctx, "admission.fsm_wait")
	defer fsmSpan.End()

	// stopFSMWait records on every exit from the FSM-wait phase, so a command
	// whose fsmFuture.Wait returns an error (context cancellation, apply
	// rejection) is still counted by the fsm_future.wait histogram — the wait
	// happened and consumed time regardless of the outcome.
	stopFSMWait := a.recordPhaseOnExit(ctx, a.fsmFutureWaitHistogram)
	defer stopFSMWait()

	result, err := fsmFuture.Wait(ctx)

	// Observe caller attribution only when the FSM actually wrote an audit
	// entry for this proposal — a success or a committed business-rule failure.
	// Replays, stale proposals, and pre-commit rejections write no entry, so the
	// caller snapshot they carry was never recorded and must not be counted.
	if result.AuditEntryWritten {
		a.observeCallerSnapshot(ctx, cmd.GetCallerSnapshot())
	}

	if err != nil {
		return nil, err
	}

	stopFSMWait()

	// Resolve CreatedLogOrReference entries into concrete logs.
	// Created logs are returned directly; reference sequences (idempotent responses)
	// are fetched from PebbleDB here on the parallel path, outside the FSM hot path.
	// This ReadLogBySequence work is deferred until after Wait returns and no other
	// phase measures it, so time it here — response_resolution is the phase that
	// keeps command.duration fully decomposed on the idempotent-replay path.
	responseResolutionStart := time.Now()
	defer func() {
		a.responseResolutionDurationHistogram.Record(ctx, time.Since(responseResolutionStart).Seconds())
	}()

	logs := make([]*commonpb.Log, len(result.Logs))

	// A referenced log is resolved from the permanent log history. The read
	// needs a read handle, which the raw store is not; open one lazily, only
	// on the replay path.
	var handle *dal.ReadHandle
	defer func() {
		if handle != nil {
			_ = handle.Close()
		}
	}()

	for i, logOrRef := range result.Logs {
		if created := logOrRef.GetCreatedLog(); created != nil {
			logs[i] = created

			continue
		}

		refSeq := logOrRef.GetReferenceSequence()
		if refSeq == 0 {
			continue
		}

		if handle == nil {
			handle, err = a.store.NewReadHandle()
			if err != nil {
				return nil, fmt.Errorf("opening read handle for idempotent response: %w", err)
			}
		}

		log, fetchErr := query.ReadLogBySequence(ctx, handle, refSeq)
		if fetchErr != nil {
			return nil, fmt.Errorf("fetching referenced log %d for idempotent response: %w", refSeq, fetchErr)
		}
		if log == nil {
			return nil, fmt.Errorf("fetching referenced log %d for idempotent response: references missing log", refSeq)
		}

		logs[i] = log
	}

	return &domain.ApplyResult{Logs: logs, Replayed: result.Replayed}, nil
}

func (a *Admission) checkQueryCheckpointProjectionReady(reqs []*servicepb.Request) error {
	if a.auditProjectionState == nil {
		return nil
	}

	for _, req := range reqs {
		if req.GetCreateQueryCheckpoint() == nil {
			continue
		}

		disabled, rebuilding := a.auditProjectionState()
		if disabled {
			return &domain.BusinessError{Err: domain.ErrAuditDisabled}
		}
		if rebuilding {
			return &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit (rebuilding)"}}
		}

		return nil
	}

	return nil
}

// Barrier proposes a no-op command through Raft and waits for it to be applied.
// When Barrier returns, all previously proposed entries are guaranteed applied
// due to Raft log ordering. Returns the Raft commit index at which the barrier was applied.
func (a *Admission) Barrier(ctx context.Context) (uint64, error) {
	// Barrier proposes a no-op entry that still appends to the Raft WAL and
	// consumes consensus capacity like a write, so it must honor the same
	// write gate as Admit. Without this, a disk-full leader would keep growing
	// the WAL via Barrier even while normal writes return WRITES_BLOCKED_DISK_FULL.
	if err := a.writeGate.CheckWritesAllowed(); err != nil {
		return 0, err
	}

	cmd := commands.NewCommand() // no orders = no-op
	// A barrier has no capability-dependent orders; the factory only
	// serializes the command.
	a.commandSizeHistogram.Record(ctx, int64(cmd.SizeVT()))
	proposal, err := node.NewProposal(cmd.GetId(), cmd)
	if err != nil {
		return 0, fmt.Errorf("marshaling barrier command: %w", err)
	}

	// Lock the tracker to serialize the Increment with guarded proposals,
	// preventing preload boundary mismatches in the FSM.
	a.builder.LockTracker()
	fsmFuture, err := a.proposer.Propose(ctx, proposal)
	a.builder.UnlockTracker()

	if err != nil {
		return 0, err
	}

	if _, err := proposal.Wait(ctx); err != nil {
		return 0, err
	}

	result, err := fsmFuture.Wait(ctx)
	if err != nil {
		return 0, err
	}

	// A successfully resolved barrier future must carry the Raft index of its
	// own no-op entry; zero means the futures bookkeeping resolved the wrong
	// entry (applier ownership transfer) and the caller would treat an
	// unpositioned barrier as a valid quiescence point.
	if result.AppliedIndex == 0 {
		assert.Unreachable("barrier future resolved with zero applied index", map[string]any{
			"commandId": cmd.GetId(),
		})
	}

	return result.AppliedIndex, nil
}

// verifiedBatch is the trusted content of an ApplyRequest after signature
// verification: the ordered requests, the batch idempotency key, and the
// signing envelope (nil if unsigned), propagated onto the Proposal for audit.
type verifiedBatch struct {
	requests []*servicepb.Request
	key      string
	sig      *signaturepb.SignedApplyBatch
}

// resolveBatch verifies the batch signature (if any), unwraps the trusted
// ApplyBatch, and validates the idempotency key. A signed batch is opaque: the
// signature is verified against the payload bytes and the trusted batch is
// unmarshaled from them — the server never re-serializes. An unsigned batch is
// admitted only when signatures are not required (or for signing bootstrap).
func (a *Admission) resolveBatch(ctx context.Context, req *servicepb.ApplyRequest) (verifiedBatch, error) {
	switch v := req.GetVariant().(type) {
	case *servicepb.ApplyRequest_Signed:
		sb := v.Signed

		pubKey := a.keyStore.GetPublicKey(sb.GetKeyId())
		if pubKey == nil {
			return verifiedBatch{}, fmt.Errorf("%w: %s", signing.ErrUnknownKeyID, sb.GetKeyId())
		}

		if err := signing.Verify(sb, pubKey); err != nil {
			return verifiedBatch{}, err
		}

		batch, err := signing.ExtractBatch(sb)
		if err != nil {
			return verifiedBatch{}, fmt.Errorf("extracting signed batch: %w", err)
		}

		if err := validateIdempotencyKey(batch.GetIdempotencyKey()); err != nil {
			return verifiedBatch{}, err
		}

		return verifiedBatch{requests: batch.GetRequests(), key: batch.GetIdempotencyKey(), sig: sb}, nil
	case *servicepb.ApplyRequest_Unsigned:
		batch := v.Unsigned
		if batch == nil {
			return verifiedBatch{}, fmt.Errorf("%w: empty unsigned batch", signing.ErrMissingSignature)
		}

		if err := a.authorizeUnsignedBatch(ctx, batch.GetRequests()); err != nil {
			return verifiedBatch{}, err
		}

		if err := validateIdempotencyKey(batch.GetIdempotencyKey()); err != nil {
			return verifiedBatch{}, err
		}

		return verifiedBatch{requests: batch.GetRequests(), key: batch.GetIdempotencyKey()}, nil
	default:
		return verifiedBatch{}, fmt.Errorf("%w: apply request has no variant", signing.ErrMissingSignature)
	}
}

// authorizeUnsignedBatch enforces the unsigned-request policy across the whole
// batch: every request must be admissible without a signature. Bootstrap logic:
//   - RegisterSigningKey is allowed unsigned when no keys exist yet (bootstrap)
//   - all other signing-management requests require a signature once keys exist
//   - regular requests check the requireSignatures flag
func (a *Admission) authorizeUnsignedBatch(ctx context.Context, reqs []*servicepb.Request) error {
	// Leader-internal proposals (the query-checkpoint scheduler) travel
	// through admission unsigned under a system
	// actor set only by server-internal code. RequireSignatures authenticates
	// client writes; the leader's own audited proposals are inside the trust
	// boundary and would otherwise be permanently rejected on a signed cluster.
	if auth.IsSystemActor(ctx) {
		return nil
	}

	for _, req := range reqs {
		if isSigningManagementRequest(req) {
			// HasUndecodableRows closes the bootstrap window on a store whose signing
			// rows exist but did not decode. Such a cluster is NOT fresh: recovery
			// skips those rows, so with every row corrupt the key store is empty and
			// HasKeys alone cannot tell the two situations apart. Whoever corrupted the rows would otherwise register
			// their own key unsigned through this very exception — and that
			// registration, taking the normal path, would be AUDITED, so the checker
			// would see a legitimately chain-bound key and report only the corrupt row
			// it replaced. Fail closed instead: signing management then needs a
			// signature nobody can produce until an operator restores the rows, which
			// is the correct outcome for a store in that state.
			if isRegisterSigningKeyRequest(req) && !a.keyStore.HasKeys() && !a.keyStore.HasUndecodableRows() {
				continue
			}

			return signing.ErrMissingSignature
		}

		if a.sharedState.RequireSignatures() {
			return signing.ErrMissingSignature
		}
	}

	return nil
}

// validateIdempotencyKey enforces the length and UTF-8 bounds on a batch key.
func validateIdempotencyKey(key string) error {
	if key == "" {
		return nil
	}

	if len(key) > maxIdempotencyKeyLength {
		return ErrIdempotencyKeyTooLong
	}

	if !utf8.ValidString(key) {
		return ErrIdempotencyKeyInvalidUTF8
	}

	return nil
}

// isSigningManagementRequest returns true if the request is a signing key
// management operation (register, revoke, or config change).
func isSigningManagementRequest(req *servicepb.Request) bool {
	switch req.GetType().(type) {
	case *servicepb.Request_RegisterSigningKey,
		*servicepb.Request_RevokeSigningKey,
		*servicepb.Request_SetSigningConfig:
		return true
	}

	return false
}

// isRegisterSigningKeyRequest returns true if the request is specifically
// a RegisterSigningKey request.
func isRegisterSigningKeyRequest(req *servicepb.Request) bool {
	_, ok := req.GetType().(*servicepb.Request_RegisterSigningKey)

	return ok
}

const maxIdempotencyKeyLength = 256

// ErrIdempotencyKeyTooLong is returned when an idempotency key exceeds the maximum length.
type errIdempotencyKeyTooLong struct{}

func (errIdempotencyKeyTooLong) Error() string {
	return "idempotency key exceeds maximum length of 256 characters"
}
func (errIdempotencyKeyTooLong) Kind() domain.ErrorKind { return domain.KindValidation }

// The three admission guards in this file are domain.Classifiable and nothing
// more. Each used to carry the generic VALIDATION reason, which duplicated its
// kind without adding information, and none of them can reach the FSM — they
// reject the request before a proposal exists, so there is no audit context to
// serialise and no frozen outcome to replay.
var ErrIdempotencyKeyTooLong domain.Classifiable = errIdempotencyKeyTooLong{}

// ErrIdempotencyKeyInvalidUTF8 is returned when an idempotency key contains invalid UTF-8.
type errIdempotencyKeyInvalidUTF8 struct{}

func (errIdempotencyKeyInvalidUTF8) Error() string          { return "idempotency key contains invalid UTF-8" }
func (errIdempotencyKeyInvalidUTF8) Kind() domain.ErrorKind { return domain.KindValidation }

var ErrIdempotencyKeyInvalidUTF8 domain.Classifiable = errIdempotencyKeyInvalidUTF8{}

// ErrMaintenanceMode is returned when maintenance mode is active and the request is not a maintenance mode toggle.
// Distinct from domain.ErrMaintenanceMode (FSM-level): this one is admission-level (caller hit the gate before the
// proposal entered the Raft pipeline) and shares the same Kind/Reason wire contract.
var ErrMaintenanceMode = domain.ErrMaintenanceMode

// ErrCheckpointOrderNotLast is returned when a bulk request mixes a checkpoint
// trigger (CreateQueryCheckpoint) with any non-trigger order
// AND the trigger does not occupy the last slot. The FSM commits the batch as
// a single atomic unit, so a trigger order must always be last — otherwise it
// would force a mid-batch commit that races the pipelined committer.
type errCheckpointOrderNotLast struct{}

func (errCheckpointOrderNotLast) Error() string {
	return "checkpoint trigger (CreateQueryCheckpoint) must be the last order in a bulk request"
}
func (errCheckpointOrderNotLast) Kind() domain.ErrorKind { return domain.KindValidation }

var ErrCheckpointOrderNotLast domain.Classifiable = errCheckpointOrderNotLast{}

// allRequestsAreMaintenanceMode returns true if every request in the batch is a SetMaintenanceMode request.
func allRequestsAreMaintenanceMode(reqs []*servicepb.Request) bool {
	for _, req := range reqs {
		if _, ok := req.GetType().(*servicepb.Request_SetMaintenanceMode); !ok {
			return false
		}
	}

	return true
}

// clusterPolicyReadyPollInterval bounds how long a business write lags the
// commit of the replicated cluster policy during the startup window.
const clusterPolicyReadyPollInterval = 25 * time.Millisecond

func (a *Admission) waitAuditKeyReady(ctx context.Context) error {
	if a.auditKeyCommitted.Load() {
		return nil
	}
	ticker := time.NewTicker(clusterPolicyReadyPollInterval)
	defer ticker.Stop()
	for {
		key, err := query.ReadAuditKey(a.store)
		if err != nil {
			return fmt.Errorf("reading audit key for write readiness: %w", err)
		}
		if key != nil {
			a.auditKeyCommitted.Store(true)

			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for audit key readiness: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// waitClusterPolicyReady blocks until the replicated cluster policy is committed
// (revision > 0), the cluster-wide precondition for business writes. It latches
// on first success, so the steady-state path is a single atomic load; the poll
// runs only during the startup window before a fresh leader's reconciler commits
// the policy. A restarted node that already carries a committed policy latches on
// the first read and never blocks.
func (a *Admission) waitClusterPolicyReady(ctx context.Context) error {
	if a.clusterPolicyCommitted.Load() {
		return nil
	}

	ticker := time.NewTicker(clusterPolicyReadyPollInterval)
	defer ticker.Stop()

	for {
		policy, err := query.ReadClusterPolicy(a.store)
		if err != nil {
			return fmt.Errorf("reading cluster policy for write readiness: %w", err)
		}

		if policy.GetRevision() > 0 {
			a.clusterPolicyCommitted.Store(true)

			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for cluster policy readiness: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// wrapLedgerScoped sets order.Type to a LedgerScopedOrder wrapper carrying the
// given ledger name and payload variant. The helper exists to keep the request
// dispatch readable — the unexported payload interface forces callers to build
// the wrapper struct in-place.
func wrapLedgerScoped(order *raftcmdpb.Order, ls *raftcmdpb.LedgerScopedOrder) {
	order.Type = &raftcmdpb.Order_LedgerScoped{LedgerScoped: ls}
}

// wrapSystemScoped sets order.Type to a SystemScopedOrder wrapper carrying
// the given payload variant.
func wrapSystemScoped(order *raftcmdpb.Order, ss *raftcmdpb.SystemScopedOrder) {
	order.Type = &raftcmdpb.Order_SystemScoped{SystemScoped: ss}
}

// addVolumeNeed adds a (account, asset, color) volume key to the preload
// needs. The empty color is the uncolored bucket; colored postings must
// request their own bucket so the FSM doesn't error.
//
// Since EN-1378 a declared-but-absent volume key resolves to a `Declare`
// plan (pure coverage, no FSM-side cache mutation); the FSM-side
// `Scope.GetVolume` returns `domain.ErrNotFound` and callers treat it
// as a fresh zero balance (see `processing.readVolumeOrZero`). A
// `*state.ErrCoverageMiss` (admission contract violation — need never
// declared) stays distinct and propagates verbatim through
// `domain.StoreFailure`, so the audit chain records `COVERAGE_MISS`
// rather than a storage fault (EN-1379).
func addVolumeNeed(p *plan.Coverage, ledgerName, account, asset, color string) {
	p.Add(dal.SubAttrVolume, domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: account},
		Asset:      asset,
		Color:      color,
	}.Bytes())
}

// addTransactionTargetNeeds preloads the TransactionState entry for a
// TargetTransaction so the FSM can read it from cache.
func addTransactionTargetNeeds(p *plan.Coverage, ledgerName string, txID uint64) {
	p.Add(dal.SubAttrTransaction, domain.TransactionKey{
		LedgerName: ledgerName,
		ID:         txID,
	}.Bytes())
}

// extractLedgerScopedNeeds populates the preload Coverage for a ledger-scoped
// order. The ledger lives once on the wrapper; every payload variant reads it
// from there instead of carrying its own field.
func extractLedgerScopedNeeds(p *plan.Coverage, ls *raftcmdpb.LedgerScopedOrder, overlay *bulkOverlay) {
	ledgerName := ls.GetLedger()
	ledgerKey := domain.LedgerKey{Name: ledgerName}

	ledgerBytes := ledgerKey.Bytes()

	switch payload := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_CreateLedger:
		p.Add(dal.SubAttrLedger, ledgerBytes)
	case *raftcmdpb.LedgerScopedOrder_DeleteLedger:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		// processDeleteLedger deletes the Boundary through the gated
		// Scope (Scope.Boundaries().Delete with the command-envelope key),
		// so this SubAttrBoundary declaration is consumed on the gated
		// path and the coverage gate IS enforced on the cascade
		// (invariants #6 and #9). The delete flushes at Merge to
		// KeyStore.Tombstone, which still
		// lazy-fabricates a Gen0 tombstone from Gen1's tag if a concurrent
		// write raced with the rotation.
		p.Add(dal.SubAttrBoundary, ledgerBytes)
	case *raftcmdpb.LedgerScopedOrder_PromoteLedger:
		p.Add(dal.SubAttrLedger, ledgerBytes)
	case *raftcmdpb.LedgerScopedOrder_MirrorIngest:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		p.Add(dal.SubAttrBoundary, ledgerBytes)

		mi := payload.MirrorIngest

		var postings []*commonpb.Posting
		if ct := mi.GetEntry().GetCreatedTransaction(); ct != nil {
			postings = ct.GetPostings()
		} else if rt := mi.GetEntry().GetRevertedTransaction(); rt != nil {
			postings = rt.GetReversePostings()
		}

		for _, posting := range postings {
			addVolumeNeed(p, ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor())
			addVolumeNeed(p, ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor())
		}

		if ct := mi.GetEntry().GetCreatedTransaction(); ct != nil {
			for account, mm := range ct.GetAccountMetadata() {
				for key := range mm.GetValues() {
					p.Add(dal.SubAttrMetadata, domain.MetadataKey{
						AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: account},
						Key:        key,
					}.Bytes())
				}
			}
		}

		if sm := mi.GetEntry().GetSavedMetadata(); sm != nil {
			switch target := sm.GetTarget().GetTarget().(type) {
			case *commonpb.Target_Account:
				for key := range sm.GetMetadata() {
					p.Add(dal.SubAttrMetadata, domain.MetadataKey{
						AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: target.Account.GetAddr()},
						Key:        key,
					}.Bytes())
				}
			case *commonpb.Target_TransactionId:
				addTransactionTargetNeeds(p, ledgerName, target.TransactionId)
			}
		}

		if dm := mi.GetEntry().GetDeletedMetadata(); dm != nil {
			switch target := dm.GetTarget().GetTarget().(type) {
			case *commonpb.Target_Account:
				// Mirror-ingested v2 DELETE_METADATA log applies via
				// processMirrorDeletedMetadata → AccountMetadata.Delete
				// → KeyStore.Tombstone. Declare coverage; Tombstone
				// lazy-fabricates a Gen0 tombstone from Gen1's tag when
				// only Gen1 has the entry.
				p.Add(dal.SubAttrMetadata, domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: target.Account.GetAddr()},
					Key:        dm.GetKey(),
				}.Bytes())
			case *commonpb.Target_TransactionId:
				// Transaction metadata lives inside the TransactionState
				// map — no strict-tombstone path, no extra coverage needed.
				addTransactionTargetNeeds(p, ledgerName, target.TransactionId)
			}
		}

		if rt := mi.GetEntry().GetRevertedTransaction(); rt != nil {
			addTransactionTargetNeeds(p, ledgerName, rt.GetRevertedTransactionId())
		}
	case *raftcmdpb.LedgerScopedOrder_CreatePreparedQuery:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		p.Add(dal.SubAttrPreparedQuery, domain.PreparedQueryKey{LedgerName: ledgerName, Name: payload.CreatePreparedQuery.GetQuery().GetName()}.Bytes())
	case *raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		p.Add(dal.SubAttrPreparedQuery, domain.PreparedQueryKey{LedgerName: ledgerName, Name: payload.UpdatePreparedQuery.GetName()}.Bytes())
	case *raftcmdpb.LedgerScopedOrder_DeletePreparedQuery:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		// processDeletePreparedQuery calls PreparedQueries.Delete →
		// KeyStore.Tombstone. Declare coverage; Tombstone lazy-
		// fabricates a Gen0 tombstone from Gen1's tag if a concurrent
		// Create + rotation raced with admission.
		p.Add(dal.SubAttrPreparedQuery, domain.PreparedQueryKey{LedgerName: ledgerName, Name: payload.DeletePreparedQuery.GetName()}.Bytes())
	case *raftcmdpb.LedgerScopedOrder_SaveNumscript:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		// Save reads the latest pointer (to keep it at the greatest semver) and
		// the target version's content (immutability check). Version is always an
		// explicit semver in this model.
		p.Add(dal.SubAttrNumscriptVersion, domain.NumscriptVersionKey{LedgerName: ledgerName, Name: payload.SaveNumscript.GetName()}.Bytes())
		p.Add(dal.SubAttrNumscriptContent, domain.NumscriptEntryKey{LedgerName: ledgerName, Name: payload.SaveNumscript.GetName(), Version: payload.SaveNumscript.GetVersion()}.Bytes())
	case *raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		for key := range payload.SaveLedgerMetadata.GetMetadata() {
			p.Add(dal.SubAttrLedgerMetadata, domain.LedgerMetadataKey{LedgerName: ledgerName, Key: key}.Bytes())
		}
	case *raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata:
		p.Add(dal.SubAttrLedger, ledgerBytes)
		// Delete's apply calls KeyStore.Tombstone.
		// Declare coverage (invariant #6 / #9); Tombstone lazy-
		// fabricates a Gen0 tombstone from Gen1's tag if a concurrent
		// Save + rotation raced with admission.
		p.Add(dal.SubAttrLedgerMetadata, domain.LedgerMetadataKey{LedgerName: ledgerName, Key: payload.DeleteLedgerMetadata.GetKey()}.Bytes())
	case *raftcmdpb.LedgerScopedOrder_Apply:
		p.Add(dal.SubAttrBoundary, ledgerBytes)
		p.Add(dal.SubAttrLedger, ledgerBytes)

		switch applyData := payload.Apply.GetData().(type) {
		case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
			if ref := applyData.ExecuteNumscript.GetReference(); ref != "" {
				p.Add(dal.SubAttrReference, domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: ref}.Bytes())
			}
			for account, mm := range applyData.ExecuteNumscript.GetAccountMetadata() {
				for key := range mm.GetValues() {
					p.Add(dal.SubAttrMetadata, domain.MetadataKey{
						AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: account}, Key: key,
					}.Bytes())
				}
			}
		case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
			if applyData.CreateTransaction.GetReference() != "" {
				p.Add(dal.SubAttrReference, domain.TransactionReferenceKey{
					LedgerName: ledgerName,
					Reference:  applyData.CreateTransaction.GetReference(),
				}.Bytes())
			}

			// Caller-supplied account metadata always preloads here,
			// regardless of whether the transaction is posting-based or
			// script-based. processCreateTransaction reads previous values
			// to compute previousAccountMetadata for index replay, so the
			// keys must be in the preload set even when the postings
			// themselves are discovered later by the script pass.
			for account, mm := range applyData.CreateTransaction.GetAccountMetadata() {
				for key := range mm.GetValues() {
					p.Add(dal.SubAttrMetadata, domain.MetadataKey{
						AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: account},
						Key:        key,
					}.Bytes())
				}
			}

			// Volumes for script-based orders are discovered in a separate
			// pass (resolveScriptsAndEnrichNeeds) after extractPreloadNeeds
			// returns. Skip the posting-driven volume preload for those.
			scriptBacked := applyData.CreateTransaction.GetNumscriptReference() != nil ||
				(applyData.CreateTransaction.GetScript() != nil &&
					applyData.CreateTransaction.GetScript().GetPlain() != "" &&
					len(applyData.CreateTransaction.GetPostings()) == 0)

			if !scriptBacked {
				for _, posting := range applyData.CreateTransaction.GetPostings() {
					addVolumeNeed(p, ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor())
					addVolumeNeed(p, ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor())
				}
			}

		case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
			addTransactionTargetNeeds(p, ledgerName, applyData.RevertTransaction.GetTransactionId())

			// The reversed postings touch the same accounts as the original;
			// admission resolved them at order-build time into the overlay
			// sidecar (the order itself carries only caller intent).
			//
			// When the target was observed absent there is nothing to declare.
			// That observation is bound into the order's revert_target_digest,
			// so if apply finds the transaction after all it rejects the order
			// before reading an undeclared volume instead of tripping the
			// coverage gate.
			// No state test: the loop declares one need per stored posting, and
			// only a present observation ever carries any, so unobserved and
			// absent both fall through declaring nothing. bindRevertTargetDigest
			// refuses the unobserved case before the order can reach Raft.
			observation := overlay.revertTarget(ledgerName, applyData.RevertTransaction)
			for _, posting := range observation.postings {
				addVolumeNeed(p, ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor())
				addVolumeNeed(p, ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor())
			}

		case *raftcmdpb.LedgerApplyOrder_AddMetadata:
			if target, ok := applyData.AddMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); ok {
				for key := range applyData.AddMetadata.GetMetadata() {
					p.Add(dal.SubAttrMetadata, domain.MetadataKey{
						AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: target.Account.GetAddr()},
						Key:        key,
					}.Bytes())
				}
			}

			if tx, ok := applyData.AddMetadata.GetTarget().GetTarget().(*commonpb.Target_TransactionId); ok {
				addTransactionTargetNeeds(p, ledgerName, tx.TransactionId)
			}

		case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
			if target, ok := applyData.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); ok {
				// Account-metadata Delete's apply routes through
				// KeyStore.Tombstone. Declare
				// coverage (invariant #6 / #9); Tombstone lazy-
				// fabricates a Gen0 tombstone from Gen1's tag if a
				// concurrent Save + rotation raced with admission.
				p.Add(dal.SubAttrMetadata, domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: target.Account.GetAddr()},
					Key:        applyData.DeleteMetadata.GetKey(),
				}.Bytes())
			}

			if tx, ok := applyData.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_TransactionId); ok {
				// Transaction metadata lives inside the transaction state
				// (a TransactionState.Metadata map, not a separate cache
				// attribute), so strict-tombstone does not apply.
				addTransactionTargetNeeds(p, ledgerName, tx.TransactionId)
			}

		case *raftcmdpb.LedgerApplyOrder_CreateIndex:
			// processCreateIndex reads the registry to reject duplicates.
			// Declare and preload the key for deterministic existence checks,
			// including when another creation commits before this proposal.
			p.Add(dal.SubAttrIndex, domain.IndexKey{LedgerName: ledgerName, Canonical: indexes.Canonical(applyData.CreateIndex.GetId())}.Bytes())

		case *raftcmdpb.LedgerApplyOrder_DropIndex:
			// processDropIndex calls DeleteIndex unconditionally.
			// indexes.Remove → w.Delete → KeyStore.Tombstone.
			// Declare coverage; Tombstone lazy-fabricates a Gen0
			// tombstone from Gen1's tag across a
			// CreateIndex→DropIndex race.
			p.Add(dal.SubAttrIndex, domain.IndexKey{
				LedgerName: ledgerName,
				Canonical:  indexes.Canonical(applyData.DropIndex.GetId()),
			}.Bytes())

		case *raftcmdpb.LedgerApplyOrder_SetMetadataFieldType:
			// Schema changes bump the matching metadata index entry's
			// forward_encoding_version; preload so
			// processSetMetadataFieldType finds the current row.
			p.Add(dal.SubAttrIndex, domain.IndexKey{
				LedgerName: ledgerName,
				Canonical:  indexes.Canonical(indexes.MetadataID(applyData.SetMetadataFieldType.GetTargetType(), applyData.SetMetadataFieldType.GetKey())),
			}.Bytes())

		case *raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType:
			// Removing a schema field cascades into dropping the index;
			// processRemoveMetadataFieldType probes the registry first.
			// The cascade Find→indexes.Remove reaches Tombstone on hit.
			// Declare coverage; Tombstone lazy-fabricates a Gen0
			// tombstone from Gen1's tag across a
			// CreateIndex→RemoveMetadataFieldType race.
			p.Add(dal.SubAttrIndex, domain.IndexKey{
				LedgerName: ledgerName,
				Canonical:  indexes.Canonical(indexes.MetadataID(applyData.RemoveMetadataFieldType.GetTargetType(), applyData.RemoveMetadataFieldType.GetKey())),
			}.Bytes())
		}
	default:
		// Loud failure for an unmapped ledger-scoped payload. The processor
		// dispatch's matching default catches the case where no handler
		// exists; this branch catches the more dangerous asymmetry: a new
		// payload variant *with* a handler whose preload-needs case is
		// missing. Per invariant 6 the FSM apply path would then read a key
		// that was never seeded, which under invariant 7 must surface
		// loudly rather than degrade to a silent cache miss (a no-op that
		// desyncs nodes).
		assert.Unreachable("admission: unmapped LedgerScopedOrder payload in extractLedgerScopedNeeds — add a needs case", map[string]any{
			"payload_type": fmt.Sprintf("%T", ls.GetPayload()),
			"ledger":       ledgerName,
		})
	}
}

// extractSystemScopedNeeds populates the preload Coverage for a system-scoped
// order. Only sink-config orders contribute preload keys today; every other
// variant is enumerated as an explicit no-op so adding a new payload
// without a matching case here trips the loud default — matching the
// invariant-7 contract that an unmapped wrapper variant must fail loudly
// rather than degrade to a silent cache miss at apply time.
func extractSystemScopedNeeds(p *plan.Coverage, ss *raftcmdpb.SystemScopedOrder) {
	switch payload := ss.GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_AddEventsSink:
		p.Add(dal.SubAttrSinkConfig, domain.SinkConfigKey{Name: payload.AddEventsSink.GetConfig().GetName()}.Bytes())
	case *raftcmdpb.SystemScopedOrder_RemoveEventsSink:
		// LogPayload_RemovedEventsSink cascades via WriteSet.Absorb into
		// b.Derived.SinkConfigs.Delete(...) directly (NOT via
		// gatedAccessor.Delete — the Absorb path calls the concrete
		// DerivedKeyStore), then flushes at Merge to KeyStore.Tombstone.
		// The coverage gate is therefore NOT enforced
		// on this cascade; the SinkConfig preload declared here is what
		// makes the FSM's cache read horizon match admission's intent
		// under invariant #6. Tombstone lazy-fabricates a Gen0 tombstone
		// from Gen1's tag across an Add→Remove race.
		p.Add(dal.SubAttrSinkConfig, domain.SinkConfigKey{Name: payload.RemoveEventsSink.GetName()}.Bytes())

	// Explicit no-op cases: every other system-scoped variant intentionally
	// touches no cache attribute. Listed individually (not lumped into
	// default) so the compiler/test layer flags new variants — see default
	// below.
	case *raftcmdpb.SystemScopedOrder_RegisterSigningKey,
		*raftcmdpb.SystemScopedOrder_RevokeSigningKey,
		*raftcmdpb.SystemScopedOrder_SetSigningConfig,
		*raftcmdpb.SystemScopedOrder_SetMaintenanceMode,
		*raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint,
		*raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint,
		*raftcmdpb.SystemScopedOrder_SetQueryCheckpointSchedule,
		*raftcmdpb.SystemScopedOrder_DeleteQueryCheckpointSchedule,
		*raftcmdpb.SystemScopedOrder_SetClusterPolicy:
		// Nothing to preload; payload identifier silenced via underscore
		// — the case exists purely so the default catches genuinely new
		// variants.
		_ = payload

	default:
		assert.Unreachable("admission: unmapped SystemScopedOrder payload in extractSystemScopedNeeds — add an explicit case (preload or no-op)", map[string]any{
			"payload_type": fmt.Sprintf("%T", ss.GetPayload()),
		})
	}
}

// collectPreloadNeeds records coverage and capability dependencies in one pass.
func (a *Admission) collectPreloadNeeds(prepared *preparedBatchOrders, overlay *bulkOverlay, activeCapabilities []uint32) {
	orders := prepared.orders
	aggregate := plan.NewCoverage()
	perOrder := make([]*plan.Coverage, len(orders))

	for orderIdx, order := range orders {
		p := plan.NewCoverage()

		switch orderType := order.GetType().(type) {
		case *raftcmdpb.Order_LedgerScoped:
			extractLedgerScopedNeeds(p, orderType.LedgerScoped, overlay)
		case *raftcmdpb.Order_SystemScoped:
			extractSystemScopedNeeds(p, orderType.SystemScoped)
		}
		if slices.Contains(activeCapabilities, uint32(capabilities.StrictAccountTypes)) &&
			!slices.Contains(prepared.requiredCapabilities, uint32(capabilities.StrictAccountTypes)) && capabilities.RequiresStrictAccountTypes(order) {
			prepared.requiredCapabilities = append(prepared.requiredCapabilities, uint32(capabilities.StrictAccountTypes))
		}
		if slices.Contains(activeCapabilities, uint32(capabilities.StrictSigningKeyCreate)) &&
			!slices.Contains(prepared.requiredCapabilities, uint32(capabilities.StrictSigningKeyCreate)) && capabilities.RequiresStrictSigningKeyCreate(order) {
			prepared.requiredCapabilities = append(prepared.requiredCapabilities, uint32(capabilities.StrictSigningKeyCreate))
		}
		if capabilities.RequiresRevertReversePostingOrder(order) && !slices.Contains(prepared.requiredCapabilities, uint32(capabilities.RevertReversePostingOrder)) {
			prepared.requiredCapabilities = append(prepared.requiredCapabilities, uint32(capabilities.RevertReversePostingOrder))
		}

		perOrder[orderIdx] = p
		aggregate.Merge(p)
	}

	prepared.needs = aggregate
	prepared.perOrder = perOrder
	slices.Sort(prepared.requiredCapabilities)
}

// orderTechnical returns the order's OrderTechnical sub-message, creating it on
// first use.
//
// Every admission-derived technical field goes through it — coverage bits, the
// inputs-resolution hash, the preload-unavailable marker, the revert-target
// digest — so the passes can run in any order and a new field cannot forget the
// nil guard. Writing here does not touch the order's logical identity:
// OrderTechnical is excluded wholesale from the idempotency and business-intent
// hashes, which is what makes it the one mutation invariant #10 permits on an
// accepted order before audit capture.
func orderTechnical(order *raftcmdpb.Order) *raftcmdpb.OrderTechnical {
	if order.GetTechnical() == nil {
		order.Technical = &raftcmdpb.OrderTechnical{}
	}

	return order.GetTechnical()
}

// markPreloadUnavailable stamps the OrderTechnical PreloadUnavailable flag — the
// only mutation permitted on an accepted order before audit capture (invariant
// #10 exempts OrderTechnical) — and reports forwarded=true so the caller
// forwards the order to the FSM replay gate.
func (a *Admission) markPreloadUnavailable(order *raftcmdpb.Order) bool {
	orderTechnical(order).PreloadUnavailable = true

	return true
}

// describableCause returns the Describable a resolution failure wraps, so the
// terminal inline/exact branch can surface the real numscript error rather than
// the generic ErrDependencyDiscoveryFailed. errors.As walks through the
// DependencyResolutionError's Unwrap to the underlying cause.
func describableCause(cause error) (domain.Describable, bool) {
	if d, ok := errors.AsType[domain.Describable](cause); ok {
		return d, true
	}

	return nil, false
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// planningFailureIsTerminal reports a planning failure admission refuses even
// for an order the FSM could skip: a host-context error, or a recovered
// Numscript panic, which must surface loudly (invariant #7).
func planningFailureIsTerminal(err error) bool {
	return isContextError(err) || numscript.IsPanic(err)
}

// classifyResolutionFailure decides what to do when admission cannot build the
// preload for an order (discovery/skip-prediction failed against current state).
// With an idempotency key present the failure is NOT authoritative — the batch
// may be a replay of a frozen outcome, and only the FSM (log-ordered) can decide.
// So we mark the order preload_unavailable and forward it: the FSM replays a
// frozen outcome if one exists, else rejects with the retryable, non-frozen
// ERROR_REASON_PRELOAD_UNAVAILABLE. Without a key there is no replay to preserve,
// so we keep the cheap fail-fast (returns a terminal error).
//
// refIsLatest is true only for a `latest` numscript reference selector, whose
// resolution could differ from a previously-saved version that already produced
// the frozen outcome; an inline script or an exact immutable version is
// deterministic. It is a standalone method (not a closure) so the classification
// is directly unit-testable with synthetic causes (panic, cancellation, …) that
// are impractical to trigger through the real-store resolution path.
func (a *Admission) classifyResolutionFailure(order *raftcmdpb.Order, cause error, refIsLatest, hasIdempotencyKey bool) (forwarded bool, err error) {
	// A recovered numscript-library panic is a "should not happen" (invariant
	// #7): it must surface loudly, never be masked as a retryable
	// preload-unavailable. It is also deterministic (same script → same panic),
	// so forwarding it would loop forever once an idempotency key is present.
	// It is KindInternal (so the freezable check below would let it through)
	// and errors.As on the DependencyResolutionError wrapper would unwrap past
	// it — hence the explicit guard here, before both checks.
	if numscript.IsPanic(cause) {
		if pd, ok := errors.AsType[domain.Describable](cause); ok {
			return false, &domain.BusinessError{Err: pd}
		}

		return false, &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
	}

	// Context cancellation / deadline is a genuine host condition, never a
	// retryable business outcome — surface it loudly, never soften to
	// PRELOAD_UNAVAILABLE (EN-1557, invariant #7). Checked before the freezable
	// and provenance branches: a ctx error is neither, and the errors.As unwrap
	// below would happily walk past it to the inner cause.
	if isContextError(cause) {
		return false, &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
	}

	// A definitive, deterministic rejection is NOT a preparation gap: the
	// script could never have succeeded — a parse error, a validation failure,
	// an unsupported scope-qualified write, an unsupported asset-scaling source
	// (ErrNumscriptScalingUnsupported), a missing ledger, and so on — so there
	// is no frozen outcome to replay and re-running always fails identically.
	// Surface the real error rather than forwarding it as a retryable
	// preload-unavailable (which would spin forever, since no retry can
	// succeed). IsFreezableFailure captures exactly this "definitive &
	// deterministic" class (validation, parse, not-found, already-exists,
	// conflict, precondition). Scaling reaches this branch even when a prior
	// successful balance()/meta() read set MutableReadAttempted, because the
	// freezable check runs before the provenance branch (EN-1557).
	var d domain.Describable
	if errors.As(cause, &d) && domain.IsFreezableFailure(d.Kind()) {
		// Terminating on a freezable failure is sound only when the script content
		// is immutable (inline or exact version): re-running is guaranteed to fail
		// identically, so there is no frozen outcome to preserve. A `latest`
		// reference under an idempotency key can resolve to a DIFFERENT version
		// than the one that produced a frozen outcome on the original keyed
		// attempt (the idempotency hash binds the reference `name`+`latest`, not
		// the resolved content), so terminating here would deny the FSM its replay
		// of that frozen outcome — an idempotency violation (EN-1557). Let that one
		// case fall through to the refIsLatest forward branch below. Without a key
		// there is no frozen outcome to preserve, so keep the precise terminal
		// error even for `latest`.
		//
		// A precondition failure after a mutable balance/metadata read depends on
		// state that may have changed since the key's original attempt (a
		// meta()-referenced key deleted after an earlier success), so under a key
		// it falls through to the provenance branch below, which forwards it.
		dre, hasProvenance := errors.AsType[*numscript.DependencyResolutionError](cause)
		stateDependent := d.Kind() == domain.KindPrecondition && hasProvenance && dre.MutableReadAttempted

		if !hasIdempotencyKey || (!refIsLatest && !stateDependent) {
			return false, &domain.BusinessError{Err: d}
		}
	}

	// Provenance-based classification (EN-1557). A DependencyResolutionError
	// carries whether resolution attempted a mutable balance/metadata read
	// before failing, letting us tell a state-dependent failure from a
	// deterministic one when the error kind alone cannot (KindInternal library
	// residue, or a precondition failure after a mutable read under a key).
	if dre, ok := errors.AsType[*numscript.DependencyResolutionError](cause); ok {
		if dre.MutableReadAttempted {
			// State-dependent: current state made resolution fail. With an
			// idempotency key the batch may replay a frozen outcome, so forward;
			// without one there is no replay to preserve, so fail fast.
			if !hasIdempotencyKey {
				return false, &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
			}

			return a.markPreloadUnavailable(order), nil
		}

		// No mutable read was attempted. A `latest` selector may resolve to a
		// different, previously-saved version that produced the frozen outcome,
		// so it stays forwardable under a key. An inline script or an exact
		// immutable version is deterministic: it can never succeed on retry, so
		// terminate now (surface the cause) — the EN-1557 fix that stops the
		// PRELOAD_UNAVAILABLE retry loop.
		if refIsLatest {
			if !hasIdempotencyKey {
				return false, &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
			}

			return a.markPreloadUnavailable(order), nil
		}

		if surfaced, ok := describableCause(cause); ok {
			return false, &domain.BusinessError{Err: surfaced}
		}

		return false, &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
	}

	// No provenance (e.g. a predictOrderSkip cause carries no
	// DependencyResolutionError): preserve the prior behavior — fail fast
	// without a key, forward under one.
	if !hasIdempotencyKey {
		return false, &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
	}

	return a.markPreloadUnavailable(order), nil
}

// resolveScriptsAndEnrichNeeds resolves ScriptReferences and discovers volume/metadata
// dependencies from all script-based CreateTransaction orders. It enriches the given
// Coverage with the discovered dependencies so that a single Build call covers everything.
//
// This runs after extractPreloadNeeds (which preloads caller-supplied accountMetadata
// keys but skips posting-driven volumes for script-based orders) and before Build.
func (a *Admission) resolveScriptsAndEnrichNeeds(ctx context.Context, orders []*raftcmdpb.Order, overlay *bulkOverlay, p *plan.Coverage, perOrder []*plan.Coverage, hasIdempotencyKey bool) error {
	// effects accumulates the state changes of orders already processed in this
	// atomic batch so each subsequent order resolves against the state the FSM
	// will see when it reaches that order — pre-batch storage plus predecessors'
	// writes (EN-1406 P1-1). The FSM applies batch orders sequentially against a
	// single mutated WriteSet; without this, an order whose balance()/meta()
	// depends on an earlier order in the same batch would hash stale at admission
	// and be rejected as STALE_INPUTS_RESOLUTION on every retry.
	effects := newBatchEffects()

	for orderIdx, order := range orders {
		ls := order.GetLedgerScoped()
		if ls == nil {
			continue
		}

		applyPayload, ok := ls.GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply)
		if !ok {
			continue
		}

		ledgerName := ls.GetLedger()

		// Skip parity with the FSM: ProcessOrders drops a skip-tolerant order's
		// overlay when the sub-processor hits a whitelisted skippable error
		// (matchOrderSkip), so that order applies NO state change. Admission must
		// mirror that decision here — a predecessor predicted to skip contributes
		// nothing to the batch overlay, or a later Numscript's
		// inputs_resolution_hash would embed the phantom effects of an order the
		// FSM actually dropped and be rejected STALE_INPUTS_RESOLUTION forever
		// (EN-1406). The prediction is a pure function of the order plus the
		// resolved batch state layered over Pebble.
		skip, err := a.predictOrderSkip(order, ledgerName, effects)
		if err != nil {
			// skip-prediction failure is not a resolution failure; no DependencyResolutionError, so refIsLatest is irrelevant
			if forwarded, ferr := a.classifyResolutionFailure(order, err, false, hasIdempotencyKey); ferr != nil {
				return ferr
			} else if forwarded {
				continue
			}
		}

		// Every preceding mutating order's effect must be folded into the batch
		// overlay so a later balance()/meta() resolves against the state the FSM
		// will see when it reaches that order (EN-1406 P1). Non-CreateTransaction
		// mutating orders (revert, metadata add/delete) carry no script to
		// resolve — fold their effects and move on. A predecessor that would be
		// skipped folds nothing (skip parity above).
		switch applyData := applyPayload.Apply.GetData().(type) {
		case *raftcmdpb.LedgerApplyOrder_CreateTransaction, *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
			// Handled below (script resolution + effect folding). A predicted
			// skip is planned like any other script, because only the FSM
			// decides the skip. It contributes no effects.
		case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
			if skip {
				continue
			}

			// A revert applies each original posting reversed (original
			// destination becomes source, original source becomes
			// destination — see processRevertTransaction), so the net balance
			// delta is the inverse of the original: source +amount, dest
			// −amount relative to the original posting. The postings come from
			// the sidecar admission filled at order-build time, not the order.
			//
			// A target admission observed as absent contributes nothing: apply
			// will reject this order — as not-found, as a stale observation, or
			// as a target this batch creates — so it neither moves balances nor
			// marks the transaction reverted. Folding it as a zero-delta revert
			// would leave the effect accumulator claiming a reversion that never
			// happens, and mispredict a later order in the same batch.
			observation := overlay.revertTarget(ledgerName, applyData.RevertTransaction)
			if !observation.found() {
				continue
			}

			for _, posting := range observation.postings {
				amount := posting.GetAmount().ToBigInt()
				effects.addBalanceDelta(
					domain.NewVolumeKey(ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor()),
					amount,
				)
				effects.addBalanceDelta(
					domain.NewVolumeKey(ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor()),
					new(big.Int).Neg(amount),
				)
			}

			// Record the reverted tx so a later same-batch revert of it is
			// predicted to skip (TRANSACTION_ALREADY_REVERTED), matching the
			// FSM's mutated reversion bitset.
			effects.recordReverted(revertTargetKey(ledgerName, applyData.RevertTransaction))

			continue
		case *raftcmdpb.LedgerApplyOrder_AddMetadata:
			if skip {
				continue
			}

			// Only account-targeted metadata is observable by a later meta();
			// transaction-targeted metadata is not.
			if acct, isAcct := applyData.AddMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); isAcct {
				for k, v := range applyData.AddMetadata.GetMetadata() {
					effects.setMetadata(domain.MetadataKey{
						AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: acct.Account.GetAddr()},
						Key:        k,
					}, commonpb.MetadataValueToString(v))
				}
			}

			continue
		case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
			if skip {
				continue
			}

			// A preceding account-metadata delete tombstones the key so a
			// later meta() resolves absent, matching the FSM's post-delete state.
			if acct, isAcct := applyData.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); isAcct {
				effects.deleteMetadata(domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: acct.Account.GetAddr()},
					Key:        applyData.DeleteMetadata.GetKey(),
				})
			}

			continue
		default:
			// Non-mutating or non-account-state orders (index, account-type,
			// enforcement mode) leave no balance/metadata trace a later script
			// could read.
			continue
		}

		var createTx *raftcmdpb.LedgerApplyOrder_CreateTransaction
		switch data := applyPayload.Apply.GetData().(type) {
		case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
			createTx = data
		case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
			execution := data.ExecuteNumscript
			createTx = &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Script: execution.GetScript(), NumscriptReference: execution.GetNumscriptReference(),
				Timestamp: execution.GetTimestamp(), Metadata: execution.GetMetadata(),
				AccountMetadata: execution.GetAccountMetadata(), Reference: execution.GetReference(),
			}}
		}

		// Script-discovered keys belong to this order's coverage. perOrder
		// is initialized by extractPreloadNeeds with one entry per input
		// order, so the index lookup is safe.
		orderNeeds := perOrder[orderIdx]

		var scriptText string
		var scriptVars map[string]string
		isReference := false

		// Resolve ScriptReference for planning only (parse, dependency discovery,
		// preload). The accepted order is NOT mutated — its selector ("latest" or
		// an exact semver) is audited as-is and re-resolved by the FSM at apply.
		var (
			resolvedVersion string
			refName         string
			refIsLatest     bool
		)

		if ref := createTx.CreateTransaction.GetNumscriptReference(); ref != nil && ref.GetName() != "" {
			// The selector is already gated structurally (validateOrderContent),
			// so it is either "latest" or a full semver here.
			content, rv, err := a.resolveNumscriptReference(overlay, ledgerName, ref.GetName(), ref.GetVersion())
			if notFound, missing := errors.AsType[*domain.ErrNumscriptNotFound](err); missing {
				// The library is mutable replicated state (a ledger delete purges
				// it), so the definitive refusal belongs to the FSM after
				// idempotency lookup: a fresh refusal is audited, a retry replays.
				// Declare exactly what its resolution reads, bind the missing key
				// to the order and plan nothing else: the FSM refuses as stale,
				// rather than execute, if a save commits before apply.
				declareMissingNumscriptReference(p, orderNeeds, ledgerName, ref.GetName(), notFound.Version, ref.GetVersion() == "latest")

				continue
			}

			if err != nil {
				return err
			}

			scriptText = content
			scriptVars = ref.GetVars()
			resolvedVersion = rv
			refName = ref.GetName()
			refIsLatest = ref.GetVersion() == "latest"
			isReference = true
		} else if createTx.CreateTransaction.GetScript() != nil &&
			createTx.CreateTransaction.GetScript().GetPlain() != "" &&
			len(createTx.CreateTransaction.GetPostings()) == 0 {
			// Inline script
			script := createTx.CreateTransaction.GetScript()
			scriptText = script.GetPlain()
			scriptVars = script.GetVars()
		} else {
			if skip {
				continue
			}

			// Postings-only — its preload keys are handled by extractPreloadNeeds,
			// but its balance effects still feed later orders' resolution in this
			// batch (EN-1406 P1-1), so fold them into the accumulator before moving
			// on. balance = input − output: source −amount, destination +amount.
			for _, posting := range createTx.CreateTransaction.GetPostings() {
				amount := posting.GetAmount().ToBigInt()
				effects.addBalanceDelta(
					domain.NewVolumeKey(ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor()),
					new(big.Int).Neg(amount),
				)
				effects.addBalanceDelta(
					domain.NewVolumeKey(ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor()),
					amount,
				)
			}

			// Caller-supplied account metadata on a postings-only order is also a
			// write a later meta() could read.
			foldCallerAccountMetadata(effects, ledgerName, createTx.CreateTransaction)

			// Record this create's transaction reference (if any) so a later
			// same-batch create carrying the same reference is predicted to skip
			// (TRANSACTION_REFERENCE_CONFLICT). A postings-only create registers
			// its reference exactly as the FSM will (processCreateTransaction
			// stores it in TransactionReferences), identically to the scripted
			// path below — otherwise the later duplicate would be folded as if it
			// applied, poisoning the inputs-resolution hash with phantom state.
			if txRef := createTx.CreateTransaction.GetReference(); txRef != "" {
				effects.recordReference(domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: txRef})
			}

			continue
		}

		valueSource := &admissionValueSource{admission: a, ledgerName: ledgerName, effects: effects}

		discovered, err := numscript.DiscoverNumscriptDependencies(
			a.numscriptCache,
			scriptText,
			scriptVars,
			ledgerName,
			valueSource,
			createTx.CreateTransaction.GetForce(),
		)
		if err != nil {
			// Discovery couldn't resolve the script against current state (e.g. an
			// idempotent retry whose `meta(@cfg,"dest")` account was deleted after
			// the original success). This is a preparation gap, NOT an authoritative
			// verdict: with an idempotency key the batch may be a replay of a frozen
			// outcome, and only the FSM (log-ordered) can decide. When the failure is
			// state-dependent, classifyResolutionFailure marks the order
			// preload_unavailable and forwards it — the FSM replays the
			// frozen outcome, or rejects with the retryable, non-frozen
			// ERROR_REASON_PRELOAD_UNAVAILABLE. Without a key there is no replay to
			// preserve, so it fails fast (DEPENDENCY_DISCOVERY_FAILED). See EN-1406.
			//
			// An order the FSM can skip before it reaches the script is never
			// refused here. Whether the reference exists is the FSM's call, so
			// the failure is forwarded with the inputs planning read: apply
			// skips the order, or re-plans it and reaches this same failure.
			terminal := planningFailureIsTerminal(err)
			fsmDecides := skip && !terminal
			if !fsmDecides {
				_, ferr := a.classifyResolutionFailure(order, err, refIsLatest, hasIdempotencyKey)
				if ferr == nil {
					continue
				}

				if !hasIdempotencyKey || !skipsOnReferenceConflict(applyPayload.Apply) || terminal {
					return ferr
				}
			}

			orderTechnical(order).NumscriptPlanningFailed = true
		}

		declareScriptCoverage(p, orderNeeds, discovered)

		// Bind the resolved inputs to the order's technical sub-message. The
		// FSM re-resolves against preloaded values and rejects with
		// ErrStaleInputsResolution if the hash differs (inputs changed between
		// admission and apply). Nil for fully-static scripts (nothing read) —
		// the FSM then skips the check. Technical is created nil-safely and
		// shared with the coverage-bits pass (order-independent).
		orderTechnical(order).InputsResolutionHash = discovered.InputsHash

		// For references: preload the content for the version admission observed
		// (the discovered greatest for "latest", or the exact semver). The FSM
		// resolves the reference from the dual-gen cache. If a "latest" ref's
		// greatest advanced since planning, the FSM's read of the newer version's
		// content is not covered and surfaces as a retryable stale proposal.
		if isReference {
			declareNumscriptReferenceCoverage(p, orderNeeds, ledgerName, refName, resolvedVersion, refIsLatest)
		}

		// Skip parity: an order the FSM drops, or one that can only fail, leaves
		// no trace for later orders of the batch.
		if skip || err != nil {
			continue
		}

		// Fold this script's effects into the batch accumulator so a later
		// order in the same atomic batch resolves against them (EN-1406 P1-1).
		effects.mergeDiscovery(discovered.NetBalanceDeltas, discovered.MetadataWrites)

		// Caller-supplied account metadata is folded AFTER the script's writes
		// because the FSM merges it with precedence over set_account_meta
		// (processCreateTransaction: "order metadata takes precedence over
		// script metadata"). A later meta() must therefore see the caller value,
		// not the script value, for the same key.
		foldCallerAccountMetadata(effects, ledgerName, createTx.CreateTransaction)

		// A script with discovered volume effects will create a transaction
		// and persist its reference, so a later same-batch create carrying the
		// same reference is predicted to skip (TRANSACTION_REFERENCE_CONFLICT).
		// A script with metadata effects only must not claim the reference: the
		// metadata-only FSM path rejects references and writes no reference row.
		if len(discovered.NetBalanceDeltas) > 0 {
			if txRef := createTx.CreateTransaction.GetReference(); txRef != "" {
				effects.recordReference(domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: txRef})
			}
		}
	}

	return nil
}

// declareScriptCoverage declares every key a script's planning read or will
// write, proposal-wide and for its own order.
func declareScriptCoverage(p, orderNeeds *plan.Coverage, discovered *numscript.DiscoveryResult) {
	// Volume reads and writes both need preloading: the FSM apply path
	// reads every touched source balance and mutates both source and
	// destination volumes. The union is preloaded so every read/mutate
	// resolves from cache. #1560 (EN-1406) threads color: a discovered key
	// may carry a non-empty key.Color, so preloading passes it through to
	// the segregated (account, asset, color) bucket. Scope-qualified
	// balances are still rejected upstream.
	for key := range discovered.ReadVolumes {
		addVolumeNeed(p, key.LedgerName, key.Account, key.Asset, key.Color)
		addVolumeNeed(orderNeeds, key.LedgerName, key.Account, key.Asset, key.Color)
	}

	for key := range discovered.WriteVolumes {
		addVolumeNeed(p, key.LedgerName, key.Account, key.Asset, key.Color)
		addVolumeNeed(orderNeeds, key.LedgerName, key.Account, key.Asset, key.Color)
	}

	// Metadata reads must be preloaded so the FSM's stale-inputs
	// re-resolution (which reads meta() through the coverage gate) and
	// the metadata read on the apply path resolve from cache. Metadata
	// writes must be preloaded too: the apply path captures the
	// previous value before writing (indexbuilder relies on it, #186)
	// via a coverage-gated read.
	for key := range discovered.ReadMetadata {
		canonical := key.Bytes()
		p.Add(dal.SubAttrMetadata, canonical)
		orderNeeds.Add(dal.SubAttrMetadata, canonical)
	}

	for key := range discovered.WriteMetadata {
		canonical := key.Bytes()
		p.Add(dal.SubAttrMetadata, canonical)
		orderNeeds.Add(dal.SubAttrMetadata, canonical)
	}
}

// declareNumscriptReferenceCoverage declares the library reads the FSM makes to
// resolve a reference: the content of the version admission observed and, for a
// "latest" selector, the per-name pointer. An empty version means admission
// observed no version at all, so the FSM stops at the pointer.
func declareNumscriptReferenceCoverage(p, orderNeeds *plan.Coverage, ledgerName, name, version string, isLatest bool) {
	if version != "" {
		contentKey := domain.NumscriptEntryKey{LedgerName: ledgerName, Name: name, Version: version}.Bytes()
		p.Add(dal.SubAttrNumscriptContent, contentKey)
		orderNeeds.Add(dal.SubAttrNumscriptContent, contentKey)
	}

	if isLatest {
		pointerKey := domain.NumscriptVersionKey{LedgerName: ledgerName, Name: name}.Bytes()
		p.Add(dal.SubAttrNumscriptVersion, pointerKey)
		orderNeeds.Add(dal.SubAttrNumscriptVersion, pointerKey)
	}
}

// declareMissingNumscriptReference declares the reads that resolve a reference
// admission observed as missing and binds the missing key to the order: the
// observed version's content or, when "latest" found no version, the pointer.
func declareMissingNumscriptReference(p, orderNeeds *plan.Coverage, ledgerName, name, version string, isLatest bool) {
	declareNumscriptReferenceCoverage(p, orderNeeds, ledgerName, name, version, isLatest)
	if version == "" {
		orderNeeds.ExpectAbsent(dal.SubAttrNumscriptVersion, domain.NumscriptVersionKey{LedgerName: ledgerName, Name: name}.Bytes())

		return
	}
	orderNeeds.ExpectAbsent(dal.SubAttrNumscriptContent, domain.NumscriptEntryKey{LedgerName: ledgerName, Name: name, Version: version}.Bytes())
}

// requestToOrder converts one wire request into the corresponding Raft order.
// The family converters keep each protobuf request-to-payload mapping explicit.
// Validation remains after conversion so every family uses the same storage rules.
func (a *Admission) requestToOrder(ctx context.Context, req *servicepb.Request, batchSig *signaturepb.SignedApplyBatch, overlay *bulkOverlay) (*raftcmdpb.Order, error) {
	order := &raftcmdpb.Order{}
	if update, ok := req.GetType().(*servicepb.Request_UpdatePreparedQuery); ok {
		if update.UpdatePreparedQuery == nil || update.UpdatePreparedQuery.Target == nil {
			return nil, domain.ErrPreparedQueryTargetRequired
		}
	}

	if apply, ok := req.GetType().(*servicepb.Request_Apply); ok {
		if err := a.applyRequestToOrder(ctx, order, apply.Apply, overlay); err != nil {
			return nil, err
		}
	} else if !a.ledgerRequestToOrder(order, req, overlay) && !a.systemRequestToOrder(order, req, batchSig, overlay) {
		return nil, fmt.Errorf("unsupported request type: %T", req.GetType())
	}
	// Validate storage-safety invariants (null bytes in ledger names, metadata keys, etc.)
	if err := validateOrder(order); err != nil {
		return nil, err
	}

	return order, nil
}

// applyRequestToOrder handles Apply's admission checks before wrapping its
// action. convertApplyRequest retains the action-level protobuf mapping.
func (a *Admission) applyRequestToOrder(ctx context.Context, order *raftcmdpb.Order, apply *servicepb.LedgerApplyRequest, overlay *bulkOverlay) error {
	// Validate and extract the per-order skippable_reasons opt-in
	// from the public payload BEFORE constructing the raft Order, so
	// a bad whitelist gets a clear admission rejection instead of a
	// silent FSM-side defense.
	skippable, err := extractSkippableReasonsFromApply(apply)
	if err != nil {
		return err
	}

	applyOrder, err := a.convertApplyRequest(ctx, apply, overlay)
	if err != nil {
		return err
	}

	applyOrder.SkippableReasons = skippable

	// Bind what the revert-target lookup above observed. The FSM re-derives
	// this digest from the transaction state it already reads through the
	// coverage gate; a mismatch means admission declared coverage against a
	// view apply does not share, and the order is rejected before it can
	// read an undeclared volume.
	if err := bindRevertTargetDigest(order, apply.GetLedger(), applyOrder, overlay); err != nil {
		return err
	}

	wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
		Ledger: apply.GetLedger(),
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{
			Apply: applyOrder,
		},
	})

	return nil
}

// ledgerRequestToOrder handles ledger-scoped requests other than Apply. It
// records SaveNumscript in the overlay for later requests in the same batch.
func (a *Admission) ledgerRequestToOrder(order *raftcmdpb.Order, req *servicepb.Request, overlay *bulkOverlay) bool {
	switch reqType := req.GetType().(type) {
	case *servicepb.Request_CreateLedger:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.CreateLedger.GetName(),
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
				CreateLedger: &raftcmdpb.CreateLedgerOrder{
					InitialSchema:          reqType.CreateLedger.GetInitialSchema(),
					Metadata:               reqType.CreateLedger.GetMetadata(),
					Mode:                   reqType.CreateLedger.GetMode(),
					MirrorSource:           reqType.CreateLedger.GetMirrorSource(),
					AccountTypes:           reqType.CreateLedger.GetAccountTypes(),
					DefaultEnforcementMode: reqType.CreateLedger.GetDefaultEnforcementMode(),
				},
			},
		})
	case *servicepb.Request_DeleteLedger:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DeleteLedger.GetName(),
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{
				DeleteLedger: &raftcmdpb.DeleteLedgerOrder{},
			},
		})
	case *servicepb.Request_PromoteLedger:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.PromoteLedger.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_PromoteLedger{
				PromoteLedger: &raftcmdpb.PromoteLedgerOrder{},
			},
		})
	case *servicepb.Request_CreatePreparedQuery:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.CreatePreparedQuery.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
				CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
					Query: reqType.CreatePreparedQuery.GetQuery(),
				},
			},
		})
	case *servicepb.Request_UpdatePreparedQuery:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.UpdatePreparedQuery.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{
				UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{
					Name:   reqType.UpdatePreparedQuery.GetName(),
					Filter: reqType.UpdatePreparedQuery.GetFilter(),
					Target: reqType.UpdatePreparedQuery.GetTarget().Enum(),
				},
			},
		})
	case *servicepb.Request_DeletePreparedQuery:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DeletePreparedQuery.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_DeletePreparedQuery{
				DeletePreparedQuery: &raftcmdpb.DeletePreparedQueryOrder{
					Name: reqType.DeletePreparedQuery.GetName(),
				},
			},
		})
	case *servicepb.Request_SetMetadataFieldType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SetMetadataFieldType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_SetMetadataFieldType{
						SetMetadataFieldType: &raftcmdpb.SetMetadataFieldTypeOrder{
							TargetType: reqType.SetMetadataFieldType.GetTargetType(),
							Key:        reqType.SetMetadataFieldType.GetKey(),
							Type:       reqType.SetMetadataFieldType.GetType(),
						},
					},
				},
			},
		})
	case *servicepb.Request_RemoveMetadataFieldType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.RemoveMetadataFieldType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType{
						RemoveMetadataFieldType: &raftcmdpb.RemoveMetadataFieldTypeOrder{
							TargetType: reqType.RemoveMetadataFieldType.GetTargetType(),
							Key:        reqType.RemoveMetadataFieldType.GetKey(),
						},
					},
				},
			},
		})
	case *servicepb.Request_CreateIndex:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.CreateIndex.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{CreateIndex: &raftcmdpb.CreateIndexOrder{
						Id: reqType.CreateIndex.GetId(),
					}},
				},
			},
		})
	case *servicepb.Request_DropIndex:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DropIndex.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_DropIndex{DropIndex: &raftcmdpb.DropIndexOrder{
						Id: reqType.DropIndex.GetId(),
					}},
				},
			},
		})
	case *servicepb.Request_SaveNumscript:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SaveNumscript.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_SaveNumscript{
				SaveNumscript: &raftcmdpb.SaveNumscriptOrder{
					Name:        reqType.SaveNumscript.GetName(),
					Content:     reqType.SaveNumscript.GetContent(),
					Version:     reqType.SaveNumscript.GetVersion(),
					Description: reqType.SaveNumscript.GetDescription(),
				},
			},
		})

		overlay.recordNumscriptSave(
			reqType.SaveNumscript.GetLedger(),
			reqType.SaveNumscript.GetName(),
			reqType.SaveNumscript.GetVersion(),
			reqType.SaveNumscript.GetContent(),
		)
	case *servicepb.Request_AddAccountType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.AddAccountType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{
						AddAccountType: &raftcmdpb.AddAccountTypeOrder{
							AccountType: reqType.AddAccountType.GetAccountType(),
						},
					},
				},
			},
		})
	case *servicepb.Request_RemoveAccountType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.RemoveAccountType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{
						RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{
							Name: reqType.RemoveAccountType.GetName(),
						},
					},
				},
			},
		})
	case *servicepb.Request_SetDefaultEnforcementMode:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SetDefaultEnforcementMode.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_UpdateDefaultEnforcementMode{
						UpdateDefaultEnforcementMode: &raftcmdpb.UpdateDefaultEnforcementModeOrder{
							EnforcementMode: reqType.SetDefaultEnforcementMode.GetEnforcementMode(),
						},
					},
				},
			},
		})
	case *servicepb.Request_SaveLedgerMetadata:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SaveLedgerMetadata.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata{
				SaveLedgerMetadata: &raftcmdpb.SaveLedgerMetadataOrder{
					Metadata: reqType.SaveLedgerMetadata.GetMetadata(),
				},
			},
		})
	case *servicepb.Request_DeleteLedgerMetadata:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DeleteLedgerMetadata.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata{
				DeleteLedgerMetadata: &raftcmdpb.DeleteLedgerMetadataOrder{
					Key: reqType.DeleteLedgerMetadata.GetKey(),
				},
			},
		})
	default:
		return false
	}

	return true
}

// systemRequestToOrder handles cluster-wide requests. Signing-key parentage
// comes from the batch signature; sink changes update the intra-batch overlay.
func (a *Admission) systemRequestToOrder(order *raftcmdpb.Order, req *servicepb.Request, batchSig *signaturepb.SignedApplyBatch, overlay *bulkOverlay) bool {
	switch reqType := req.GetType().(type) {
	case *servicepb.Request_RegisterSigningKey:
		var parentKeyID string
		if batchSig != nil {
			parentKeyID = batchSig.GetKeyId()
		}

		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{
				RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
					KeyId:       reqType.RegisterSigningKey.GetKeyId(),
					PublicKey:   reqType.RegisterSigningKey.GetPublicKey(),
					ParentKeyId: parentKeyID,
				},
			},
		})
	case *servicepb.Request_RevokeSigningKey:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{
				RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{
					KeyId:   reqType.RevokeSigningKey.GetKeyId(),
					Cascade: reqType.RevokeSigningKey.GetCascade(),
				},
			},
		})
	case *servicepb.Request_SetSigningConfig:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetSigningConfig{
				SetSigningConfig: &raftcmdpb.SetSigningConfigOrder{
					RequireSignatures: reqType.SetSigningConfig.GetRequireSignatures(),
				},
			},
		})
	case *servicepb.Request_AddEventsSink:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_AddEventsSink{
				AddEventsSink: &raftcmdpb.AddEventsSinkOrder{
					Config: reqType.AddEventsSink.GetConfig(),
				},
			},
		})

		overlay.sinks.Put(reqType.AddEventsSink.GetConfig().GetName(), reqType.AddEventsSink.GetConfig())
	case *servicepb.Request_RemoveEventsSink:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RemoveEventsSink{
				RemoveEventsSink: &raftcmdpb.RemoveEventsSinkOrder{
					Name:         reqType.RemoveEventsSink.GetName(),
					ControllerId: reqType.RemoveEventsSink.GetControllerId(),
				},
			},
		})

		overlay.sinks.Delete(reqType.RemoveEventsSink.GetName())
	case *servicepb.Request_SetMaintenanceMode:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetMaintenanceMode{
				SetMaintenanceMode: &raftcmdpb.SetMaintenanceModeOrder{
					Enabled: reqType.SetMaintenanceMode.GetEnabled(),
				},
			},
		})
	case *servicepb.Request_CreateQueryCheckpoint:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
			},
		})
	case *servicepb.Request_DeleteQueryCheckpoint:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint{
				DeleteQueryCheckpoint: &raftcmdpb.DeleteQueryCheckpointOrder{
					CheckpointId: reqType.DeleteQueryCheckpoint.GetCheckpointId(),
				},
			},
		})
	case *servicepb.Request_SetQueryCheckpointSchedule:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetQueryCheckpointSchedule{
				SetQueryCheckpointSchedule: &raftcmdpb.SetQueryCheckpointScheduleOrder{
					Cron: reqType.SetQueryCheckpointSchedule.GetCron(),
				},
			},
		})
	case *servicepb.Request_DeleteQueryCheckpointSchedule:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_DeleteQueryCheckpointSchedule{
				DeleteQueryCheckpointSchedule: &raftcmdpb.DeleteQueryCheckpointScheduleOrder{},
			},
		})
	default:
		return false
	}

	return true
}

// convertApplyRequest converts a servicepb.LedgerApplyRequest to a
// raftcmdpb.LedgerApplyOrder payload. The ledger name lives on the
// surrounding LedgerScopedOrder wrapper; callers must set it there.
func (a *Admission) convertApplyRequest(ctx context.Context, apply *servicepb.LedgerApplyRequest, overlay *bulkOverlay) (*raftcmdpb.LedgerApplyOrder, error) {
	order := &raftcmdpb.LedgerApplyOrder{}

	switch data := apply.GetAction().GetData().(type) {
	case *servicepb.LedgerAction_CreateTransaction:
		ct := data.CreateTransaction
		script := ct.GetScript()

		var numscriptRef *raftcmdpb.NumscriptReference

		// ScriptReference validation: reject if both script content and reference are set.
		// Content resolution is deferred to extractPreloadNeeds.
		if ct.GetScriptReference() != nil {
			if script != nil && script.GetPlain() != "" {
				return nil, &domain.BusinessError{
					Err: domain.ErrScriptAndReferenceConflict,
				}
			}

			// Pass vars through; content will be resolved in resolveScriptsAndEnrichNeeds
			script = &commonpb.Script{
				Vars: ct.GetScriptReference().GetVars(),
			}

			numscriptRef = &raftcmdpb.NumscriptReference{
				Name:    ct.GetScriptReference().GetName(),
				Version: ct.GetScriptReference().GetVersion(),
				Vars:    ct.GetScriptReference().GetVars(),
			}
		}

		order.Data = &raftcmdpb.LedgerApplyOrder_CreateTransaction{
			CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Postings:           ct.GetPostings(),
				Script:             script,
				Timestamp:          ct.GetTimestamp(),
				Reference:          ct.GetReference(),
				Metadata:           ct.GetMetadata(),
				AccountMetadata:    ct.GetAccountMetadata(),
				Force:              ct.GetForce(),
				NumscriptReference: numscriptRef,
			},
		}
	case *servicepb.LedgerAction_ExecuteNumscript:
		execution := data.ExecuteNumscript
		if execution.GetScript() != nil && execution.GetScriptReference() != nil {
			return nil, &domain.BusinessError{Err: domain.ErrScriptAndReferenceConflict}
		}
		var ref *raftcmdpb.NumscriptReference
		if source := execution.GetScriptReference(); source != nil {
			ref = &raftcmdpb.NumscriptReference{Name: source.GetName(), Version: source.GetVersion(), Vars: source.GetVars()}
		}
		order.Data = &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &raftcmdpb.ExecuteNumscriptOrder{
			Script: execution.GetScript(), NumscriptReference: ref, Timestamp: execution.GetTimestamp(),
			Metadata: execution.GetMetadata(), AccountMetadata: execution.GetAccountMetadata(),
			Reference: execution.GetReference(),
		}}
	case *servicepb.LedgerAction_AddMetadata:
		order.Data = &raftcmdpb.LedgerApplyOrder_AddMetadata{
			AddMetadata: &raftcmdpb.SaveMetadataOrder{
				Target:   data.AddMetadata.GetTarget(),
				Metadata: data.AddMetadata.GetMetadata(),
			},
		}
	case *servicepb.LedgerAction_DeleteMetadata:
		order.Data = &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
			DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
				Target: data.DeleteMetadata.GetTarget(),
				Key:    data.DeleteMetadata.GetKey(),
			},
		}
	case *servicepb.LedgerAction_AddAccountType:
		order.Data = &raftcmdpb.LedgerApplyOrder_AddAccountType{
			AddAccountType: &raftcmdpb.AddAccountTypeOrder{
				AccountType: data.AddAccountType.GetAccountType(),
			},
		}
	case *servicepb.LedgerAction_RemoveAccountType:
		order.Data = &raftcmdpb.LedgerApplyOrder_RemoveAccountType{
			RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{
				Name: data.RemoveAccountType.GetName(),
			},
		}
	case *servicepb.LedgerAction_SetDefaultEnforcementMode:
		order.Data = &raftcmdpb.LedgerApplyOrder_UpdateDefaultEnforcementMode{
			UpdateDefaultEnforcementMode: &raftcmdpb.UpdateDefaultEnforcementModeOrder{
				EnforcementMode: data.SetDefaultEnforcementMode.GetEnforcementMode(),
			},
		}
	case *servicepb.LedgerAction_RevertTransaction:
		// Resolve the target transaction id. When the caller supplied a
		// reference, look it up in the store; Revert never resolves against
		// the current batch because that would require reading writes that
		// have not been committed yet.
		txID, err := a.resolveRevertTarget(ctx, apply.GetLedger(), data.RevertTransaction)
		if err != nil {
			return nil, err
		}

		// Observe the target so admission can declare volume coverage for each
		// posting account (invariant #9 — the FSM's applyPosting call reads
		// Volumes().Get through the coverage gate). The observation is recorded
		// in the overlay sidecar for the preload, intra-bulk effect and
		// digest-binding passes, NOT attached to the order: the FSM re-derives
		// the postings from the coverage-gated TransactionState, so the
		// audit-bound order carries caller intent but no state-derived target
		// postings. The proposal's RequiredCapabilities declares posting order.
		//
		// A miss (missing ledger or missing tx) is an absent observation, not an
		// error, and the proposal still enters Raft; the FSM apply is the audit
		// authority for the resulting business rejection (invariant #8) —
		// processApply.loadBoundaries audits missing ledgers,
		// processRevertTransaction's boundary check audits missing txs.
		observation, err := a.observeRevertTarget(apply.GetLedger(), txID)
		if err != nil {
			return nil, fmt.Errorf("observing revert target: %w", err)
		}

		revert := &raftcmdpb.RevertTransactionOrder{
			TransactionId:   txID,
			Force:           data.RevertTransaction.GetForce(),
			AtEffectiveDate: data.RevertTransaction.GetAtEffectiveDate(),
			Metadata:        data.RevertTransaction.GetMetadata(),
		}
		overlay.recordRevertTarget(apply.GetLedger(), revert, observation)

		order.Data = &raftcmdpb.LedgerApplyOrder_RevertTransaction{RevertTransaction: revert}
	default:
		return nil, fmt.Errorf("unsupported apply data type: %T", apply.GetAction().GetData())
	}

	return order, nil
}

// resolveNumscriptReference resolves a numscript reference for planning (parse,
// dependency discovery, preload). It resolves against both the intra-bulk
// overlay and Pebble, always preferring the greater persisted version so an
// overlay save at a lower version can never hide a greater committed one.
// ErrNumscriptNotFound carries the version observed as missing, empty when a
// "latest" selector found no version.
func (a *Admission) resolveNumscriptReference(overlay *bulkOverlay, ledgerName string, name, version string) (string, string, error) {
	nsHandle, handleErr := a.store.NewDirectReadHandle()
	if handleErr != nil {
		return "", "", fmt.Errorf("creating read handle: %w", handleErr)
	}
	defer func() { _ = nsHandle.Close() }()

	if version == "latest" {
		// Greatest = max(in-bulk greatest, persisted greatest).
		greatest := ""
		if ov, ok := overlay.numscriptLatest.Get(numscriptNameKey{Ledger: ledgerName, Name: name}); ok {
			greatest = ov
		}

		persisted, perr := query.ReadNumscriptLatestVersion(a.attrs.NumscriptVersion, nsHandle, ledgerName, name)
		if perr != nil {
			return "", "", fmt.Errorf("reading numscript latest %q: %w", name, perr)
		}

		if greaterSemver(persisted, greatest) {
			greatest = persisted
		}

		if greatest == "" {
			return "", "", &domain.BusinessError{Err: &domain.ErrNumscriptNotFound{Name: name}}
		}

		// Content for the greatest: overlay entry (in-bulk save) or Pebble.
		if content, ok := overlay.numscriptEntries.Get(numscriptEntryKey{Ledger: ledgerName, Name: name, Version: greatest}); ok {
			return content, greatest, nil
		}

		version = greatest
	} else if content, ok := overlay.numscriptEntries.Get(numscriptEntryKey{Ledger: ledgerName, Name: name, Version: version}); ok {
		// Exact selector saved earlier in the same bulk, not yet in Pebble.
		return content, version, nil
	}

	info, err := query.ReadNumscript(a.attrs.NumscriptVersion, a.attrs.NumscriptContent, nsHandle, ledgerName, name, version)
	if err != nil {
		return "", "", fmt.Errorf("reading numscript %q: %w", name, err)
	}

	if info == nil {
		return "", "", &domain.BusinessError{Err: &domain.ErrNumscriptNotFound{Name: name, Version: version}}
	}

	return info.GetContent(), info.GetVersion(), nil
}

func (a *Admission) requestsToOrders(ctx context.Context, reqs []*servicepb.Request, batchSig *signaturepb.SignedApplyBatch) ([]*raftcmdpb.Order, *bulkOverlay, error) {
	overlay := newBulkOverlay()
	orders := make([]*raftcmdpb.Order, len(reqs))

	for i, req := range reqs {
		order, err := a.requestToOrder(ctx, req, batchSig, overlay)
		if err != nil {
			return nil, nil, fmt.Errorf("converting request %d: %w", i, err)
		}

		orders[i] = order
	}

	if state.ClassifyCheckpointOrderPosition(orders) == state.CheckpointOrderInvalid {
		return nil, nil, ErrCheckpointOrderNotLast
	}

	return orders, overlay, nil
}

// resolveRevertTarget returns the target transaction id of a Revert action.
func (a *Admission) resolveRevertTarget(_ context.Context, _ string, payload *servicepb.RevertTransactionPayload) (uint64, error) {
	id := payload.GetTransactionId()
	if id == 0 {
		return 0, &domain.BusinessError{Err: domain.ErrTransactionTargetMissing}
	}

	return id, nil
}

// observeRevertTarget reads the target transaction's postings directly
// from the Transaction attribute (single Pebble point read, no log scan).
// Admission needs them to declare volume coverage for the reversed
// postings' accounts (invariant #9). A missing ledger or missing tx is
// NOT a business rejection here — invariant #8 says every business
// decision must appear in the audit chain, and only the FSM apply path
// writes audit entries. On ErrNotFound the fetch returns an absent
// observation and the proposal proceeds; the FSM apply's processApply →
// loadBoundaries audits ErrLedgerNotFound, processRevertTransaction's
// `txID >= boundaries.GetNextTransactionId()` check audits
// ErrTransactionNotFound.
//
// It returns the observation rather than (postings, found) so no call site can
// keep the postings and drop the presence bit: the two are one fact, and an
// absent target must stay distinguishable from a present one for the digest
// bound into the order (see domain.RevertTargetDigest).
func (a *Admission) observeRevertTarget(ledgerName string, transactionID uint64) (revertTargetObservation, error) {
	canonical := domain.TransactionKey{LedgerName: ledgerName, ID: transactionID}.Bytes()

	state, err := a.attrs.Transaction.Get(a.store, canonical)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return absentRevertTarget(), nil
		}

		return revertTargetObservation{}, fmt.Errorf("reading transaction state: %w", err)
	}

	if state == nil {
		return absentRevertTarget(), nil
	}

	return presentRevertTarget(state.GetPostings()), nil
}
