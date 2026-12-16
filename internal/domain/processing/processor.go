package processing

import (
	"errors"
	"fmt"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/zeebo/blake3"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/pkg/proposals"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

type RequestProcessor struct {
	numscriptCache     *numscript.NumscriptCache
	hashBuf            []byte // reusable buffer for idempotency hash serialization
	compiledTypesCache map[string][]accounttype.CompiledType
	assetCache         map[string]cachedAssetPrecision // per-batch cache for ParseAssetPrecision

}

// Context bundles per-batch shared state (caches, ledger metadata) and
// per-order/per-apply state (Scope, Boundaries, LedgerInfo) that every
// handler receives uniformly. The dispatcher (RequestProcessor) is the
// only producer; handlers read what they need from ctx and nothing else.
//
// The wrapper-level ledger name is NOT stored on Context: ledger-scoped
// processors take it as an explicit first parameter, system-scoped
// processors don't take it at all. Keeping it out of Context avoids a
// per-order field that is always empty for half the dispatch table.
//
// Per-order fields (Scope) are set by ProcessOrder before invoking the
// dispatcher; per-apply fields (Boundaries, LedgerInfo) are set by
// processApply / processMirrorIngest before dispatching to their
// apply-child handlers. Per-batch fields (caches) are owned by the
// *RequestProcessor and live for the lifetime of a ProcessOrders call.
type Context struct {
	// auditReplay executes recorded business intent without operational quotas.
	auditReplay bool

	// Metadata budget is shared by all orders in one atomic proposal.
	metadataBudget *commandMetadataBudget

	// Per-order — set by the dispatcher before calling the handler.
	Scope Scope
	// PreparationReads verifies the logical reads bound by admission.
	PreparationReads *domain.PreparationReadJournal

	// PreparationOutcome selects execution, re-planning, or a preparation failure.
	PreparationOutcome raftcmdpb.PreparationReadJournal_Outcome
	preparationLimit   *raftcmdpb.ExecutionPlanLimit
	expectedOutputs    domain.PreparedExecutionOutputs

	// batchInitialNextTxID is the NextTransactionId each ledger carried before
	// this batch mutated it, captured by processApply on the first *apply* order
	// for that ledger. A revert whose target id is at or above this value targets
	// a transaction the batch itself creates, which admission could not observe —
	// see processRevertTransaction. Derived from committed state, so every
	// replica computes the same value.
	//
	// Mirror ingest also advances NextTransactionId (processMirrorFillGap,
	// processMirrorCreatedTransaction, processMirrorRevertedTransaction) and
	// records no horizon. That is sound because the two can never touch the same
	// ledger: processMirrorIngest refuses a ledger not in MIRROR mode, and
	// processApply refuses a revert on one that is (isMirrorSafeApply whitelists
	// only schema operations). A mirror revert is dispatched to
	// processMirrorRevertedTransaction and never reaches the observation check.
	// It is that mode split, not an apply-only monopoly on the counter, that
	// makes the missing horizon unreachable — widen either side and this must be
	// captured in processMirrorIngest too.
	batchInitialNextTxID map[string]uint64

	// Per-apply — set by processApply / processMirrorIngest before
	// dispatching to apply-child handlers; nil/empty otherwise.
	// LedgerInfo is the immutable reader view: read-only child handlers
	// consume it directly and only configuration-mutating handlers call
	// Mutate() to acquire an owned clone.
	Boundaries *raftcmdpb.LedgerBoundaries
	LedgerInfo commonpb.LedgerInfoReader

	// Per-batch — owned by *RequestProcessor; passed by reference so
	// handlers see the same cache across orders. NumscriptCache lives
	// for the lifetime of the processor; CompiledTypes and AssetCache
	// are cleared at each ProcessOrders call.
	NumscriptCache *numscript.NumscriptCache
	CompiledTypes  map[string][]accounttype.CompiledType
	AssetCache     map[string]cachedAssetPrecision
}

// stampTransactionUpdate records the scope date as the last update of an
// existing transaction.
func (ctx *Context) stampTransactionUpdate(state *commonpb.TransactionState) {
	state.UpdatedAt = ctx.Scope.GetDate().Mutate()
}

// stampTransactionUpdateAt is stampTransactionUpdate with the source date of
// a mirror ingest.
func (ctx *Context) stampTransactionUpdateAt(state *commonpb.TransactionState, sourceDate *commonpb.Timestamp) {
	state.UpdatedAt = sourceDate.CloneVT()
}

// NewRequestProcessor creates a new RequestProcessor with the given meter.
// If meter is nil, a noop meter is used. numscriptCacheSize controls the
// maximum number of parsed scripts kept in the LRU cache (0 = default 1024).
func NewRequestProcessor(m metric.Meter, numscriptCacheSize int) (*RequestProcessor, error) {
	if m == nil {
		m = noop.Meter{}
	}

	cache := numscript.NewNumscriptCache(numscriptCacheSize)

	err := cache.InitCacheMetrics(m)
	if err != nil {
		return nil, fmt.Errorf("creating numscript cache metrics: %w", err)
	}

	return &RequestProcessor{
		numscriptCache:     cache,
		hashBuf:            make([]byte, 0, 1024),
		compiledTypesCache: make(map[string][]accounttype.CompiledType),
		assetCache:         make(map[string]cachedAssetPrecision),
	}, nil
}

// compiledTypesFor returns compiled account types for the given ledger,
// using the per-batch cache to avoid redundant ParsePattern calls
// across orders. The cache map is mutated in place. Free function (not
// a method on RequestProcessor) so handlers reach for it via explicit
// parameter — see the isolation goal of the processor refactor.
func compiledTypesFor(cache map[string][]accounttype.CompiledType, ledger string, info commonpb.LedgerInfoReader) []accounttype.CompiledType {
	if info == nil || info.GetAccountTypes().Len() == 0 {
		return nil
	}

	if cached, ok := cache[ledger]; ok {
		return cached
	}

	compiled := accounttype.CompileTypesReader(info.GetAccountTypes())
	cache[ledger] = compiled

	return compiled
}

// invalidateCompiledTypes drops the cached entry for ledger so the next
// compiledTypesFor recompiles. Free function for the same reason as
// compiledTypesFor above.
func invalidateCompiledTypes(cache map[string][]accounttype.CompiledType, ledger string) {
	delete(cache, ledger)
}

// OrdersResult bundles the per-order log slice and the derived values
// applyProposal would otherwise rebuild by walking it again
// (extractLogSequenceRange, the createdLogs filter). Accumulating these
// during ProcessOrders' single pass eliminates the redundant post-orders
// walks on the FSM hot path.
type OrdersResult struct {
	// Logs has one entry per input order. Today every entry is a
	// CreatedLog: per-batch idempotency moved out of ProcessOrders into
	// the FSM apply path (which short-circuits replays before calling
	// the processor), so ReferenceSequence entries are no longer produced
	// here. The slice type is kept for proto compatibility.
	Logs []*raftcmdpb.CreatedLogOrReference

	// CreatedLogs is the parallel slice of just the created logs in
	// payload form. With idempotency out of ProcessOrders this is a
	// trivial fold over Logs, but exposing it as a field lets
	// applyProposal skip the rebuild walk.
	CreatedLogs []*commonpb.Log

	// MinLogSequence / MaxLogSequence are the min/max sequence among
	// CreatedLogs. Both are 0 when CreatedLogs is empty.
	MinLogSequence uint64
	MaxLogSequence uint64

	// CreatedTransactions / RevertedTransaction describe what the batch
	// actually did, for the commit-milestone properties applyProposal
	// reports. They are accumulated in the pass that produces the logs,
	// for the same reason as the fields above: applyProposal used to walk
	// CreatedLogs a second time to rebuild them, testing the same payload
	// kinds this loop has already looked at. One walk, one definition of
	// what a transaction-bearing log is.
	CreatedTransactions int
	RevertedTransaction bool
}

// recordCreatedLog appends a created log and updates every derivation
// applyProposal would otherwise rebuild by walking CreatedLogs a second time.
// It reports whether the log carries a transaction effect, which the caller
// counts as staged work for the rejection property.
//
// Every append to CreatedLogs goes through here. The skip path appends a log
// whose payload is an OrderSkipped variant, so it contributes nothing to the
// counters today — but that is a property of the oneof, not something the
// caller should have to know, and the second walk this replaces was immune to
// the question by construction.
func (r *OrdersResult) recordCreatedLog(log *commonpb.Log) bool {
	r.CreatedLogs = append(r.CreatedLogs, log)

	sequence := log.GetSequence()
	if r.MinLogSequence == 0 || sequence < r.MinLogSequence {
		r.MinLogSequence = sequence
	}

	if sequence > r.MaxLogSequence {
		r.MaxLogSequence = sequence
	}

	data := log.GetPayload().GetApply().GetLog().GetData()
	created := data.GetCreatedTransaction() != nil
	reverted := data.GetRevertedTransaction() != nil

	if created {
		r.CreatedTransactions++
	}

	if reverted {
		r.RevertedTransaction = true
	}

	return created || reverted
}

// ProcessOrders processes a list of orders and returns the resulting logs
// plus the derived accumulators applyProposal needs (created-log filter,
// min/max sequence range). scopeFactory is invoked once per order to
// build an independent gatedScope whose coverage map is the union of:
//   - the AttributePlans flagged by order.coverage_bits, and
//   - the resolved Productions flagged by order.production_bits.
//
// Successive calls return independent scopes — the previous scope's
// coverage map is never mutated. Per-order isolation is therefore
// structural: order N's scope cannot read keys declared by order M.
func (p *RequestProcessor) ProcessOrders(orders []*raftcmdpb.Order, scopeFactory ScopeFactory, sink SignalSink) (*OrdersResult, domain.Describable) {
	return p.processOrders(orders, scopeFactory, sink, false)
}

// ProcessAuditedOrders replays recorded business effects without operational quotas.
func (p *RequestProcessor) ProcessAuditedOrders(orders []*raftcmdpb.Order, scopeFactory ScopeFactory, sink SignalSink) (*OrdersResult, domain.Describable) {
	return p.processOrders(orders, scopeFactory, sink, true)
}

func (p *RequestProcessor) processOrders(orders []*raftcmdpb.Order, scopeFactory ScopeFactory, sink SignalSink, auditReplay bool) (*OrdersResult, domain.Describable) {
	clear(p.compiledTypesCache)
	clear(p.assetCache)

	// Build the per-call Context once with the persistent caches. Per-order
	// fields (Scope, Ledger) are reset by ProcessOrder before dispatch;
	// per-apply fields (Boundaries, LedgerInfo) are populated by the apply
	// orchestrators.
	ctx := &Context{
		auditReplay:          auditReplay,
		NumscriptCache:       p.numscriptCache,
		CompiledTypes:        p.compiledTypesCache,
		AssetCache:           p.assetCache,
		batchInitialNextTxID: make(map[string]uint64),
	}

	ctx.metadataBudget = &commandMetadataBudget{}
	for _, order := range orders {
		ctx.metadataBudget.bytes += domain.OrderMetadataSize(order)
	}

	result := &OrdersResult{
		Logs: make([]*raftcmdpb.CreatedLogOrReference, len(orders)),
	}
	logs := result.Logs
	stagedTransactions := 0

	for i, order := range orders {
		// Admission forwarded this order without a preload only so the FSM
		// dedup gate could replay an earlier outcome under the batch's key.
		// Reaching it means every earlier order applied and there is nothing
		// to replay: fail here, in sequence, so an earlier order's definitive
		// rejection wins over this preparation gap. An order that can skip on
		// its transaction reference goes on to its handler, which checks the
		// reference and then fails the same way: that check reads only keys
		// the request itself declares.
		journal := order.GetTechnical().GetPreparationReadJournal()
		if !auditReplay && journal.GetOutcome() == raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
			if failure := preparationGapVerdict(order, journal); failure != nil {
				return nil, failure
			}
		}

		orderScope, scopeErr := scopeFactory.NewScope(order.GetTechnical().GetCoverageBits())
		if scopeErr != nil {
			// Invariant violation surfaced by the FSM: the execution plan
			// shipped by admission is structurally inconsistent. Detected
			// BEFORE any cache mutation lands so the proposal is rejected
			// cleanly and the next one can apply. NewScope's contract is
			// to return *ErrInvalidExecutionPlan only.
			var invalid *domain.ErrInvalidExecutionPlan
			if !errors.As(scopeErr, &invalid) {
				return nil, &domain.ErrInvalidExecutionPlan{Reason_: scopeErr.Error()}
			}

			return nil, invalid
		}

		// Tag subsequent volume touches with this order's index so the
		// WriteSet can compute per-log purged volumes at Merge time
		// (see Log.purged_volumes). Scopes that don't implement
		// OrderTagger (mocks, recovery, technical-only flows) skip the
		// tagging silently — those code paths don't need the per-log
		// accounting.
		if tagger, ok := orderScope.(OrderTagger); ok {
			tagger.BeginOrder(i)
		}

		// Per-order rollback for orders that opt in via skippable_reasons:
		// every Scope mutation made by the sub-processor goes through an
		// orderOverlayScope that buffers writes locally. If ProcessOrders
		// later converts the failure into an OrderSkippedLog, the overlay
		// is dropped without Commit() and the parent state stays untouched
		// — the order is effectively rolled back. Orders without
		// skippable_reasons retain the historical zero-overhead path.
		//
		// The overlay is wrapped in a skipSafeScope: any mutation whose
		// effect the overlay does NOT buffer (signing keys, maintenance
		// mode, numscript library, query-checkpoint
		// state) panics via trapUnbuffered rather than silently leaking to
		// the parent — assert.Unreachable is layered on top so the same
		// call surfaces as a first-class finding under Antithesis, but
		// the panic is the hard-stop that catches the invariant outside
		// Antithesis where the SDK's assert.Unreachable is a no-op.
		// skipSafeScope does not embed Scope, so a future method added to
		// the interface fails to compile until it is explicitly
		// classified there.
		processScope := orderScope

		var overlay *orderOverlayScope
		if len(orderSkippableReasons(order)) > 0 {
			overlay = newOrderOverlayScope(orderScope)
			processScope = newSkipSafeScope(overlay)
		}

		payload, err := p.processOrder(order, processScope, ctx)
		if err != nil {
			if skippedPayload, matched := matchOrderSkip(order, err); matched {
				// Drop the overlay (no Commit) → all writes the sub-
				// processor staged are rolled back atomically. The
				// boundary slot (NextLogId / Date) IS consumed on the
				// PARENT scope so the skip log gets a per-ledger id
				// and date like every other ledger log — the read-side
				// index keys per-ledger logs by (ledger, log_id) and
				// silently overwrites if every skip lands at id 0.
				if err := assignSkipLogIDAndDate(orderScope, order, skippedPayload); err != nil {
					return nil, err
				}

				nextSequenceID, sequenceErr := orderScope.IncrementNextSequenceID()
				if sequenceErr != nil {
					return nil, sequenceErr
				}
				skipLog := &commonpb.Log{
					Sequence: nextSequenceID,
					Payload:  skippedPayload,
				}
				logs[i] = &raftcmdpb.CreatedLogOrReference{
					Type: &raftcmdpb.CreatedLogOrReference_CreatedLog{
						CreatedLog: skipLog,
					},
				}

				sink.Absorb(order, skipLog)

				if result.recordCreatedLog(skipLog) {
					stagedTransactions++
				}

				continue
			}

			if assert.Enabled {
				assert.Sometimes(stagedTransactions > 0, "atomic proposal rejected after staging an earlier transaction", map[string]any{
					"orderCount": len(orders), "failingOrderIndex": i, "stagedTransactions": stagedTransactions,
				})
			}

			return nil, err
		}

		// No-log outcome: a processor may deterministically decide the order
		// produces no fresh ledger log while still succeeding (payload==nil,
		// err==nil). The only such case today is an idempotent mirror replay
		// (processMirrorIngest guards on LastMirrorV2LogId), which mutates
		// nothing and must leave no audit-visible log. Skip the log slot
		// entirely — do NOT consume a sequence id, absorb into the sink, or
		// append a degenerate Log{Payload:nil}. The nil slot mirrors the
		// idempotency-replay ReferenceSequence path and is skipped identically
		// by WriteSet.Merge (GetCreatedLog()==nil).
		//
		// Any overlay staged by such an order is dropped without Commit(): a
		// no-log outcome makes no persistent mutation, so there is nothing to
		// flush. (Mirror ingest declares no skippable_reasons, so no overlay is
		// created here in practice.)
		if payload == nil {
			continue
		}

		if overlay != nil {
			if err := overlay.Commit(); err != nil {
				// Coverage-miss surfaced by a staged Delete (invariant #6):
				// the FSM apply path must not silently drop tombstones —
				// route through StoreFailure so a coverage miss reaches the
				// audit chain under its own reason and anything else fails
				// loudly as a storage fault (mirrors buildPostCommitVolumes
				// / applyPosting).
				return nil, domain.StoreFailure("committing order overlay", err)
			}
		}

		nextSequenceID, sequenceErr := orderScope.IncrementNextSequenceID()
		if sequenceErr != nil {
			return nil, sequenceErr
		}
		log := &commonpb.Log{
			Sequence: nextSequenceID,
			Payload:  payload,
		}

		logs[i] = &raftcmdpb.CreatedLogOrReference{
			Type: &raftcmdpb.CreatedLogOrReference_CreatedLog{
				CreatedLog: log,
			},
		}

		// Absorb the (order, log) pair into the sink in the same
		// per-order pass that produced the log — no second walk over
		// `logs`. Processors stay focused on (a) mutating state via
		// Scope and (b) returning the log; the sink interprets the
		// log payload and updates whatever cross-order accumulator
		// the framework needs.
		sink.Absorb(order, log)

		// Accumulate the derivations applyProposal previously rebuilt
		// by walking the log slice again (createdLogs filter +
		// extractLogSequenceRange + the outcome counters).
		if result.recordCreatedLog(log) {
			stagedTransactions++
		}
	}

	return result, nil
}

// HashProposal returns the idempotency hash of a proposal: a blake3 digest over
// its orders' content hashes, in order. Because the orders' composition and
// ordering are folded in, a retry of the SAME atomic batch hashes identically,
// while a differently-composed batch (e.g. a lone re-submission of one order)
// hashes differently. The FSM dedups and freezes a proposal under this hash.
// Single-threaded apply only (reuses p.hashBuf via computeOrderHash).
func (p *RequestProcessor) HashProposal(proposal *raftcmdpb.Proposal) []byte {
	h := blake3.New()
	for _, order := range proposals.BatchOrders(proposal) {
		var oh []byte
		oh, p.hashBuf = hashOrder(order, p.hashBuf)
		_, _ = h.Write(oh)
	}

	return h.Sum(nil)
}

// HashOrders is the allocation-per-call form of HashProposal, for callers that
// do not have a reusable buffer — the integrity checker re-derives a frozen
// proposal's hash from its persisted audit orders. It must stay byte-identical
// to HashProposal so the recomputed hash matches what the FSM stored.
func HashOrders(orders []*raftcmdpb.Order) []byte {
	h := blake3.New()

	var buf []byte

	for _, order := range orders {
		var oh []byte
		oh, buf = hashOrder(order, buf)
		_, _ = h.Write(oh)
	}

	return h.Sum(nil)
}

// MarshalOrderBusinessIntent returns the deterministic wire bytes of an order's
// business intent: the order with its OrderTechnical sub-message excluded. This
// defines what the audit hash chain (AuditItem.serialized_order) and the
// order-based idempotency hash bind. Proposal-level metadata is outside
// these bytes.
//
// Execution metadata normally lives on OrderTechnical, which is excluded so the
// SAME logical request always serializes identically (idempotency dedup / replay
// must match across retries).
// OrderTechnical carries:
//
//   - coverage_bits: admission rebuilds it from the proposal-wide ExecutionPlan,
//     so the same order in a different batch would otherwise serialize differently.
//   - preparation_read_journal: ordered admission-time read evidence used
//     by new orders to detect a change before the next dependent query.
//
// out is marshalled into buf[:0] (grown as needed) and returned; reuse it as buf
// on the next call to amortize allocations. Pass nil to allocate a fresh slice
// the caller can retain (the audit path stores one slice per order). Single-
// threaded apply only: it transiently nils order.Technical, marshals, then
// restores, leaving the live order byte-identical — mirroring the historical
// hashOrder behaviour and safe because the FSM apply path is the sole caller.
func MarshalOrderBusinessIntent(order *raftcmdpb.Order, buf []byte) []byte {
	savedTechnical := order.GetTechnical()
	order.Technical = nil

	out := order.MarshalDeterministicVT(buf[:0])

	order.Technical = savedTechnical

	return out
}

// hashOrder computes the request identity used for idempotency. Revert posting
// order is declared on the proposal, outside the order's business-intent hash,
// so an RC.4 request retried after upgrade still matches its frozen outcome.
func hashOrder(order *raftcmdpb.Order, buf []byte) (hash []byte, grownBuf []byte) {
	buf = MarshalOrderBusinessIntent(order, buf)

	sum := blake3.Sum256(buf)

	return sum[:], buf
}

// ProcessOrder processes an Order and returns the resulting LogPayload.
// Dispatch is two-level: first the wrapper (ledger-scoped vs system-scoped),
// then the payload inside the wrapper. The wrapper-level split is the
// structural invariant that lets the audit log attribute each entry to a
// ledger via a single accessor.
//
// This entry point is kept for callers that don't already hold a Context
// (tests, recovery flows). It allocates a transient Context wrapping the
// processor's per-batch caches and forwards to processOrder.
func (p *RequestProcessor) ProcessOrder(order *raftcmdpb.Order, s Scope) (*commonpb.LogPayload, domain.Describable) {
	ctx := &Context{
		metadataBudget:       &commandMetadataBudget{bytes: domain.OrderMetadataSize(order)},
		NumscriptCache:       p.numscriptCache,
		CompiledTypes:        p.compiledTypesCache,
		AssetCache:           p.assetCache,
		batchInitialNextTxID: make(map[string]uint64),
	}

	return p.processOrder(order, s, ctx)
}

// processOrder is the internal dispatcher: it stages per-order ctx.Scope
// (and clears per-apply fields) before delegating to a wrapper-level
// dispatcher. The ledger name is passed explicitly to ledger-scoped
// handlers; system-scoped handlers don't receive it.
func (p *RequestProcessor) processOrder(order *raftcmdpb.Order, s Scope, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	ctx.Scope = s
	ctx.PreparationOutcome = raftcmdpb.PreparationReadJournal_READY
	ctx.PreparationReads = nil
	ctx.preparationLimit = nil
	ctx.expectedOutputs = nil
	if journal := order.GetTechnical().GetPreparationReadJournal(); journal != nil && !ctx.auditReplay {
		apply := order.GetLedgerScoped().GetApply()
		create := apply.GetCreateTransaction()
		execute := apply.GetExecuteNumscript()
		scripted := create.GetNumscriptReference() != nil ||
			(len(create.GetPostings()) == 0 && create.GetScript().GetPlain() != "") ||
			execute.GetNumscriptReference() != nil || execute.GetScript().GetPlain() != ""
		ctx.PreparationOutcome = journal.GetOutcome()
		if journal.GetLimitExceeded() != nil && ctx.PreparationOutcome != raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED {
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "preparation journal carries an unexpected read limit"}
		}
		if len(journal.GetExpectedOutputs()) != 0 && ctx.PreparationOutcome != raftcmdpb.PreparationReadJournal_EXECUTION_READY &&
			ctx.PreparationOutcome != raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "only a VM execution journal can carry expected outputs"}
		}
		switch ctx.PreparationOutcome {
		case raftcmdpb.PreparationReadJournal_READY:
			if scripted || apply.GetRevertTransaction() != nil {
				ctx.PreparationReads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
			} else if len(journal.GetReads()) != 0 {
				return nil, &domain.ErrInvalidExecutionPlan{Reason_: "direct order carries unexpected preparation reads"}
			}
		case raftcmdpb.PreparationReadJournal_EXECUTION_READY:
			if !scripted {
				return nil, &domain.ErrInvalidExecutionPlan{Reason_: "only scripted orders can carry a VM execution journal"}
			}
			ctx.expectedOutputs = journal.GetExpectedOutputs()
			if !ctx.expectedOutputs.IsCanonical() {
				return nil, &domain.ErrInvalidExecutionPlan{Reason_: "invalid expected output fingerprints"}
			}
			ctx.PreparationReads = domain.VerifyPreparationReadsStrictly(journal.GetReads())
		case raftcmdpb.PreparationReadJournal_REPLAN:
			if !scripted {
				return nil, &domain.ErrInvalidExecutionPlan{Reason_: "only scripted orders can request re-planning"}
			}
			ctx.PreparationReads = domain.VerifyPreparationPrefix(journal.GetReads())
		case raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE:
			if failure := preparationGapVerdict(order, journal); failure != nil {
				return nil, failure
			}
		case raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED:
			if !scripted || len(journal.GetReads()) != 0 || journal.GetLimitExceeded() == nil {
				return nil, &domain.ErrInvalidExecutionPlan{Reason_: "invalid preparation read limit journal"}
			}
			ctx.preparationLimit = journal.GetLimitExceeded()
		default:
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "unknown preparation journal outcome"}
		}
	}
	// Reset per-apply fields — only processApply/processMirrorIngest set them.
	ctx.Boundaries = nil
	ctx.LedgerInfo = nil

	switch orderType := order.GetType().(type) {
	case *raftcmdpb.Order_LedgerScoped:
		return processLedgerScoped(orderType.LedgerScoped, ctx)
	case *raftcmdpb.Order_SystemScoped:
		return processSystemScoped(orderType.SystemScoped, ctx)
	default:
		return nil, &domain.ErrInvalidOrderType{TypeName: fmt.Sprintf("%T", order.GetType())}
	}
}

// preparationGapVerdict rejects a gap before any scoped reads. An order
// eligible to skip on its reference reaches that check first.
func preparationGapVerdict(order *raftcmdpb.Order, journal *raftcmdpb.PreparationReadJournal) domain.Describable {
	if len(journal.GetReads()) != 0 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preload-unavailable journal carries preparation reads"}
	}
	if len(journal.GetExpectedOutputs()) != 0 {
		return &domain.ErrInvalidExecutionPlan{Reason_: "preload-unavailable journal carries expected outputs"}
	}
	if !skipsOnReferenceConflict(order) {
		return domain.ErrPreloadUnavailable
	}

	return nil
}

// processLedgerScoped dispatches a ledger-scoped order payload. It
// extracts the wrapper-level ledger name once and passes it explicitly
// to each handler — keeping ctx free of an "always present for half the
// dispatch table" field.
func processLedgerScoped(ls *raftcmdpb.LedgerScopedOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	ledger := ls.GetLedger()
	switch payload := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_Apply:
		return processApply(ledger, payload.Apply, ctx)
	case *raftcmdpb.LedgerScopedOrder_CreateLedger:
		return processCreateLedger(ledger, payload.CreateLedger, ctx)
	case *raftcmdpb.LedgerScopedOrder_DeleteLedger:
		return processDeleteLedger(ledger, ctx)
	case *raftcmdpb.LedgerScopedOrder_MirrorIngest:
		return processMirrorIngest(ledger, payload.MirrorIngest, ctx)
	case *raftcmdpb.LedgerScopedOrder_PromoteLedger:
		return processPromoteLedger(ledger, ctx)
	case *raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata:
		return processAddLedgerMetadata(ledger, payload.SaveLedgerMetadata, ctx)
	case *raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata:
		return processDeleteLedgerMetadata(ledger, payload.DeleteLedgerMetadata, ctx)
	case *raftcmdpb.LedgerScopedOrder_SaveNumscript:
		return processSaveNumscript(ledger, payload.SaveNumscript, ctx)
	case *raftcmdpb.LedgerScopedOrder_CreatePreparedQuery:
		return processCreatePreparedQuery(ledger, payload.CreatePreparedQuery, ctx)
	case *raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery:
		return processUpdatePreparedQuery(ledger, payload.UpdatePreparedQuery, ctx)
	case *raftcmdpb.LedgerScopedOrder_DeletePreparedQuery:
		return processDeletePreparedQuery(ledger, payload.DeletePreparedQuery, ctx)
	default:
		return nil, &domain.ErrInvalidOrderType{TypeName: fmt.Sprintf("%T", ls.GetPayload())}
	}
}

// processSystemScoped dispatches a system-scoped order payload. These commands
// affect cluster or global state and are never attributed to a single ledger.
func processSystemScoped(ss *raftcmdpb.SystemScopedOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	switch payload := ss.GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_RegisterSigningKey:
		return processRegisterSigningKey(payload.RegisterSigningKey, ctx)
	case *raftcmdpb.SystemScopedOrder_RevokeSigningKey:
		return processRevokeSigningKey(payload.RevokeSigningKey, ctx)
	case *raftcmdpb.SystemScopedOrder_SetSigningConfig:
		return processSetSigningConfig(payload.SetSigningConfig, ctx)
	case *raftcmdpb.SystemScopedOrder_SetMaintenanceMode:
		return processSetMaintenanceMode(payload.SetMaintenanceMode, ctx)
	case *raftcmdpb.SystemScopedOrder_AddEventsSink:
		return processAddEventsSink(payload.AddEventsSink, ctx)
	case *raftcmdpb.SystemScopedOrder_RemoveEventsSink:
		return processRemoveEventsSink(payload.RemoveEventsSink, ctx)
	case *raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint:
		return processCreateQueryCheckpoint(payload.CreateQueryCheckpoint, ctx)
	case *raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint:
		return processDeleteQueryCheckpoint(payload.DeleteQueryCheckpoint, ctx)
	case *raftcmdpb.SystemScopedOrder_SetQueryCheckpointSchedule:
		return processSetQueryCheckpointSchedule(payload.SetQueryCheckpointSchedule, ctx)
	case *raftcmdpb.SystemScopedOrder_DeleteQueryCheckpointSchedule:
		return processDeleteQueryCheckpointSchedule(ctx)
	case *raftcmdpb.SystemScopedOrder_CreateBucketIndex:
		return processCreateBucketIndex(payload.CreateBucketIndex, ctx.Scope)
	case *raftcmdpb.SystemScopedOrder_DropBucketIndex:
		return processDropBucketIndex(payload.DropBucketIndex, ctx.Scope)
	default:
		return nil, &domain.ErrInvalidOrderType{TypeName: fmt.Sprintf("%T", ss.GetPayload())}
	}
}
