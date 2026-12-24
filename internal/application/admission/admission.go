package admission

import (
	"context"
	"errors"
	"fmt"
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
	preparationMetrics                  preparationMetrics
	preparationSample                   atomic.Uint64
	preparationWireSample               atomic.Uint64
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
		metric.WithDescription("Time spent in ordered batch preparation, including Numscript resolution, projected effects and dependency coverage"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(phaseBucketBoundaries...),
	)
	if err != nil {
		panic(err)
	}

	a.preparationMetrics, err = newPreparationMetrics(meter)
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
	}, a.proposeExecutionBatch)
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
	orders   []*raftcmdpb.Order
	needs    *plan.Coverage
	perOrder []*plan.Coverage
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
		if failure, oversized := errors.AsType[*domain.ErrExecutionPlanTooLarge](err); oversized && batch.key != "" && batchOrders != nil {
			prepared.command = newExecutionBatchCommand(caller, batch, batchOrders.orders)
			prepared.build, err = a.buildPlanLimitPreload(ctx, prepared.command, failure)
		}

		return prepared, err
	}

	prepared.command, prepared.build, err = a.buildExecutionBatchPreload(ctx, caller, batch, batchOrders)
	if failure, oversized := errors.AsType[*domain.ErrExecutionPlanTooLarge](err); oversized && batch.key != "" {
		prepared.build, err = a.buildPlanLimitPreload(ctx, prepared.command, failure)
	}

	return prepared, err
}

// buildPlanLimitPreload keeps the original hashable intent and reloads only
// the key. It is called before enqueueing, after the full plan's loaders have
// been released. The FSM alone decides whether the key has a retained outcome.
func (a *Admission) buildPlanLimitPreload(ctx context.Context, cmd *raftcmdpb.Proposal, failure *domain.ErrExecutionPlanTooLarge) (*plan.BuildResult, error) {
	batch := cmd.GetBatch()
	for _, order := range batch.GetOrders() {
		order.Technical = nil
	}
	batch.PlanLimitExceeded = failure.ToProto()
	needs := plan.NewCoverage()
	needs.AddIdempotencyKey(cmd.GetIdempotency().GetKey())

	return a.buildPreload(ctx, cmd, needs, nil)
}

func (a *Admission) proposeExecutionBatch(ctx context.Context, cmd *raftcmdpb.Proposal, build *plan.BuildResult) (*futures.Future[state.ApplyResult], func(), error) {
	future, cleanup, err := a.proposeAdmission(ctx, cmd, build)
	if !errors.Is(err, plan.ErrMarshalProposal) || cmd.GetIdempotency().GetKey() == "" || cmd.GetBatch().GetPlanLimitExceeded() != nil {
		return future, cleanup, err
	}
	failure, oversized := errors.AsType[*domain.ErrExecutionPlanTooLarge](err)
	if !oversized {
		return future, cleanup, err
	}

	// The size check can fail on the original serialization or on a guarded
	// cache-generation rebuild. Run released the old guard on both paths.
	fallback, err := a.buildPlanLimitPreload(ctx, cmd, failure)
	if err != nil {
		return nil, nil, err
	}

	return a.proposeAdmission(ctx, cmd, fallback)
}

func (a *Admission) prepareClusterPolicy(ctx context.Context, caller *commonpb.CallerSnapshot, policy *commonpb.ClusterPolicy) (*preparedAdmission, error) {
	command := commands.NewCommand()
	configuration := policy.CloneVT()
	command.Payload = &raftcmdpb.Proposal_SetClusterPolicy{
		SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: configuration},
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
	prepared, prepareErr := prepare(ctx, caller.Snapshot())
	if prepared != nil {
		orders = prepared.orders
	}
	if prepareErr != nil {
		return nil, prepareErr
	}
	fsmFuture, cleanup, proposeErr := propose(ctx, prepared.command, prepared.build)
	if proposeErr != nil {
		return nil, proposeErr
	}
	defer cleanup()

	return a.resolveAdmissionResult(ctx, prepared.command, fsmFuture)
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
	// Idempotency and signature are batch-level now
	// (carried on the Proposal), so orders no longer hold either.
	//
	// stopOrdersPrep records on every exit from this phase (see
	// recordPhaseOnExit) so a command that fails in requestsToOrders or
	// extractPreloadNeeds is still counted by the orders_preparation histogram,
	// keeping it aligned with command.duration's population.
	stopOrdersPrep := a.recordPhaseOnExit(ctx, a.ordersPreparationDurationHistogram)
	defer stopOrdersPrep()

	var measurements *preparationMeasurements
	if a.metricsEnabled && (a.preparationSample.Add(1)-1)%32 == 0 {
		measurements = &preparationMeasurements{}
	}
	conversionStart := measurements.start()
	orders, err := a.requestsToOrders(ctx, batch.requests, batch.sig)
	if err != nil {
		return nil, fmt.Errorf("converting requests to orders: %w", err)
	}
	if measurements != nil {
		measurements.conversion = time.Since(conversionStart)
		defer a.preparationMetrics.record(ctx, measurements, orders)
	}
	prepared := &preparedBatchOrders{orders: orders}

	// Step 1: Extract preload needs.
	coverageStart := measurements.start()
	a.collectPreloadNeeds(prepared)
	// The batch idempotency key is preloaded once for the whole proposal. It
	// rides on the first order's needs — idempotency keys are not coverage-gated
	// (machine.Preload installs them unconditionally), so any order carries it
	// and the FSM's per-proposal dedup check finds it. Empty key = no idempotency.
	if batch.key != "" && len(orders) > 0 {
		prepared.perOrder[0].AddIdempotencyKey(batch.key)
	}

	// Orders-preparation phase ends here on the success path; record now so the
	// measurement stops at the true boundary. The deferred stop above becomes a
	// no-op (idempotent).
	stopOrdersPrep()
	if measurements != nil {
		measurements.coverage = time.Since(coverageStart)
	}

	// Step 2: Resolve script references and discover script dependencies.
	// This enriches needs with volumes/metadata discovered from scripts.
	//
	// stopScripts, like stopOrdersPrep, records on every exit so a command that
	// fails in prepareOrderEffects is still counted by the scripts
	// histogram.
	stopScripts := a.recordPhaseOnExit(ctx, a.scriptsDurationHistogram)
	defer stopScripts()

	if err := a.prepareOrderEffects(orders, newNumscriptLibraryOverlay(), prepared.perOrder, batch.key != "", measurements, true); err != nil {
		return prepared, err
	}
	stopScripts()
	prepared.needs = aggregateOrderCoverage(prepared.perOrder)

	return prepared, nil
}

func newExecutionBatchCommand(caller *commonpb.CallerSnapshot, batch verifiedBatch, orders []*raftcmdpb.Order) *raftcmdpb.Proposal {
	cmd := commands.NewCommand(orders...)
	cmd.CallerSnapshot = caller
	if batch.key != "" {
		cmd.Idempotency = &commonpb.Idempotency{Key: batch.key}
	}
	cmd.Signature = batch.sig

	return cmd
}

func (a *Admission) buildExecutionBatchPreload(ctx context.Context, caller *commonpb.CallerSnapshot, batch verifiedBatch, prepared *preparedBatchOrders) (*raftcmdpb.Proposal, *plan.BuildResult, error) {
	cmd := newExecutionBatchCommand(caller, batch, prepared.orders)

	// Build the per-order WriteOperation slice. Each operation carries
	// its Coverage (for preload aggregation) and a Target pointer that
	// the runner writes the computed bitset into at marshal time —
	// pointer over closure avoids one heap alloc per order (the
	// captured index).
	operations := make([]plan.WriteOperation, len(prepared.orders))
	cmdOrders := cmd.GetBatch().GetOrders()
	for i := range prepared.orders {
		// AdditionalAccesses live on the journal, which may already exist from the
		// script input checkpoint pass above; orderTechnical is nil-safe either
		// way, so Build can be pointed straight at the field it fills.
		operations[i] = plan.WriteOperation{
			Coverage: prepared.perOrder[i],
			Target:   orderTechnical(cmdOrders[i]).EnsureJournal(),
		}
	}
	build, err := a.buildPreload(ctx, cmd, prepared.needs, operations)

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
	// Per-order access declarations depend on the final AttributeCoverage slice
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
			// performs canonical serialization after these size measurements.
			a.commandSizeHistogram.Record(ctx, int64(c.SizeVT()))
			if a.metricsEnabled && c.GetBatch() != nil && (a.preparationWireSample.Add(1)-1)%32 == 0 {
				a.preparationMetrics.recordJournalSize(ctx, c.GetBatch().GetOrders())
			}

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

		// The proposal was already enqueued. Keep its completion handle so the
		// caller can observe its final outcome after cancellation.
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

	// Open a primary read handle only if the result has historical references.
	var handle *dal.ReadHandle
	defer func() {
		if handle != nil {
			_ = handle.Close()
		}
	}()
	logs, err := resolveResponseLogs(ctx, result.Logs, func() (dal.PebbleReader, error) {
		var openErr error
		handle, openErr = a.store.NewReadHandle()

		return handle, openErr
	})
	if err != nil {
		return nil, err
	}

	return &domain.ApplyResult{Logs: logs, Replayed: result.Replayed}, nil
}

func resolveResponseLogs(
	ctx context.Context,
	results []*raftcmdpb.CreatedLogOrReference,
	openReader func() (dal.PebbleReader, error),
) ([]*commonpb.Log, error) {
	logs := make([]*commonpb.Log, len(results))
	var reader dal.PebbleReader
	for i, logOrRef := range results {
		if created := logOrRef.GetCreatedLog(); created != nil {
			logs[i] = created

			continue
		}

		refSeq := logOrRef.GetReferenceSequence()
		if refSeq == 0 {
			continue
		}

		if reader == nil {
			handle, err := openReader()
			if err != nil {
				return nil, fmt.Errorf("opening read handle for idempotent response: %w", err)
			}
			reader = handle
		}

		log, err := query.ReadLogBySequence(ctx, reader, refSeq)
		if err != nil {
			return nil, fmt.Errorf("fetching referenced log %d for idempotent response: %w", refSeq, err)
		}
		if log == nil {
			return nil, fmt.Errorf("fetching referenced log %d for idempotent response: references missing log", refSeq)
		}

		logs[i] = log
	}

	return logs, nil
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

		key, found := a.keyStore.GetKey(sb.GetKeyId())
		if !found {
			return verifiedBatch{}, fmt.Errorf("%w: %s", signing.ErrUnknownKeyID, sb.GetKeyId())
		}
		if key.Algorithm != sb.GetAlgorithm() {
			return verifiedBatch{}, fmt.Errorf("%w: key %s", signing.ErrKeyAlgorithmMismatch, sb.GetKeyId())
		}

		if err := signing.Verify(sb, key.Bytes); err != nil {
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
