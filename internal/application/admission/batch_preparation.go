package admission

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/formancehq/ledger/v3/internal/application/coverage"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// orderTechnical returns the order's OrderTechnical sub-message, creating it on
// first use.
//
// Every admission-derived technical field goes through it, including coverage
// bits and the preparation journal, so the passes can run in any order. Writing here does not touch the order's logical identity:
// OrderTechnical is excluded wholesale from the idempotency and business-intent
// hashes, which is what makes it the one mutation invariant #10 permits on an
// accepted order before audit capture.
func orderTechnical(order *raftcmdpb.Order) *raftcmdpb.OrderTechnical {
	if order.GetTechnical() == nil {
		order.Technical = &raftcmdpb.OrderTechnical{}
	}

	return order.GetTechnical()
}

// recordPreparationReads extends the order's trace in execution order.
func recordPreparationReads(order *raftcmdpb.Order, reads [][]byte, outcome raftcmdpb.PreparationReadJournal_Outcome) {
	technical := orderTechnical(order)
	if technical.GetPreparationReadJournal() == nil {
		technical.PreparationReadJournal = &raftcmdpb.PreparationReadJournal{}
	}
	journal := technical.GetPreparationReadJournal()
	journal.Reads = append(journal.Reads, reads...)
	journal.Outcome = outcome
}

// markPreparationReadLimit preserves the order's prologue and any earlier
// orders. Later orders only need preparation if this one can be skipped.
func markPreparationReadLimit(order *raftcmdpb.Order, failure *domain.ErrExecutionPlanTooLarge) bool {
	recordPreparationReads(order, nil, raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED)
	order.GetTechnical().GetPreparationReadJournal().LimitExceeded = failure.ToProto()

	return domain.SkipsOnReferenceConflict(order)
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

// preparationFailure preserves a classified business error and wraps other
// planning failures for the API.
func preparationFailure(cause error) error {
	if d, ok := errors.AsType[domain.Describable](cause); ok && !isContextError(cause) && (numscript.IsPanic(cause) || domain.IsFreezableFailure(d.Kind())) {
		return &domain.BusinessError{Err: d}
	}

	return &domain.BusinessError{Err: &domain.ErrDependencyDiscoveryFailed{Cause: cause}}
}

// preparationReadFailure refuses unavailable inputs before submission.
func preparationReadFailure(cause error) error {
	if planningFailureIsTerminal(cause) {
		return preparationFailure(cause)
	}

	return &domain.BusinessError{Err: errPreloadUnavailable}
}

// validateBatchNumscriptCompilation checks all static admission refusals before
// state-dependent preparation can stop the scan. A keyed reference skip and
// a library selector are decided with the FSM's current state.
func (a *Admission) validateBatchNumscriptCompilation(orders []*raftcmdpb.Order, hasIdempotencyKey bool) (map[int]*numscript.CompiledScript, error) {
	var compiled map[int]*numscript.CompiledScript
	for i, order := range orders {
		ls := order.GetLedgerScoped()
		if save := ls.GetSaveNumscript(); save != nil {
			if err := a.numscriptCache.ValidateSaveCompilation(save.GetContent()); err != nil {
				return nil, &domain.BusinessError{Err: err}
			}

			continue
		}

		apply := ls.GetApply()
		intent, ok := domain.ExecutionIntentFor(apply)
		if !ok || intent.Source() != domain.ExecutionInlineScript {
			continue
		}
		if hasIdempotencyKey && intent.ReferenceConflictIsSkippable(apply.GetSkippableReasons()) {
			continue
		}

		script := intent.Script
		program, err := numscript.CompileFromText(a.numscriptCache, script.GetPlain(), script.GetVars())
		if err != nil {
			return nil, &domain.BusinessError{Err: err}
		}

		if compiled == nil {
			compiled = make(map[int]*numscript.CompiledScript)
		}
		compiled[i] = program
	}

	return compiled, nil
}

// prepareOrderEffects discovers script dependencies and projects earlier
// order effects for the preparation of later orders in the batch.
func (a *Admission) prepareOrderEffects(orders []*raftcmdpb.Order, overlay *numscriptLibraryOverlay, perOrder []*plan.Coverage, hasIdempotencyKey bool, measurements *preparationMeasurements) error {
	if measurements != nil {
		started := time.Now()
		defer func() {
			measurements.prediction = time.Since(started) - measurements.compilation - measurements.ledger - measurements.catalogAndSystem
		}()
	}
	start := measurements.start()
	compiled, err := a.validateBatchNumscriptCompilation(orders, hasIdempotencyKey)
	if measurements != nil {
		measurements.compilation = time.Since(start)
	}
	if err != nil {
		return err
	}

	// effects accumulates the state changes of orders already processed in this
	// atomic batch so each subsequent order resolves against the state the FSM
	// will see when it reaches that order — pre-batch storage plus predecessors'
	// writes (EN-1406 P1-1). The FSM applies batch orders sequentially against a
	// single mutated WriteSet; without this, an order whose balance()/meta()
	// depends on an earlier order in the same batch would hash stale at admission
	// and be rejected as STALE_INPUTS_RESOLUTION on every retry.
	view := &preparationView{admission: a, measurements: measurements}
	defer view.close()

	batch := batchPreparation{effects: newBatchEffects(), library: overlay}

	for orderIdx, order := range orders {
		if err := batch.prepareFixed(view, order); err != nil {
			return err
		}

		ls := order.GetLedgerScoped()
		if ls == nil {
			continue
		}

		// A reference resolves against the saves before it in the batch, as
		// the FSM applies them. A later save must not hide an absence.
		if ls.GetSaveNumscript() != nil {
			if err := view.prepareNumscriptSave(order, batch.library, &batch.readBudget, perOrder[orderIdx]); err != nil {
				return err
			}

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
		// input verification would bind the phantom effects of an order the
		// FSM actually dropped and be rejected STALE_INPUTS_RESOLUTION forever
		// (EN-1406). The prediction is a pure function of the order plus the
		// resolved batch state layered over Pebble.
		skip, err := view.predictOrderSkip(order, ledgerName, batch.effects)
		if err != nil {
			return preparationReadFailure(err)
		}

		// Every preceding mutating order's effect must be folded into the batch
		// overlay so a later balance()/meta() resolves against the state the FSM
		// will see when it reaches that order (EN-1406 P1). Non-CreateTransaction
		// mutating orders (revert, metadata add/delete) carry no script to
		// resolve — fold their effects and move on. A predecessor that would be
		// skipped folds nothing (skip parity above).
		switch applyData := applyPayload.Apply.GetData().(type) {
		case *raftcmdpb.LedgerApplyOrder_CreateTransaction, *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
			if skip {
				// The reference check precedes all posting and metadata reads.
				// Retain the ledger, boundaries, reference and idempotency keys.
				needs := perOrder[orderIdx]
				delete(needs.Attributes, dal.SubAttrVolume)
				delete(needs.Attributes, dal.SubAttrMetadata)
				delete(needs.Attributes, dal.SubAttrAccountIncarnation)

				continue
			}
		case *raftcmdpb.LedgerApplyOrder_RevertTransaction:
			// A predicted repeat skip needs no target or volume read. Any
			// preceding revert of this target either succeeds, confirms it
			// was already reverted, or aborts the batch.
			if skip {
				continue
			}

			addTransactionTargetNeeds(perOrder[orderIdx], ledgerName, applyData.RevertTransaction.GetTransactionId())
			key := domain.TransactionKey{LedgerName: ledgerName, ID: applyData.RevertTransaction.GetTransactionId()}
			postings, err := view.prepareRevertTarget(key, order)
			if err != nil {
				return fmt.Errorf("observing revert target: %w", err)
			}

			// An absent target or inconsistent empty state contributes no effect.
			// The FSM owns the resulting business or invariant verdict.
			if len(postings) != 0 {
				coverage.AddPostingNeeds(perOrder[orderIdx], ledgerName, postings)
				batch.effects.addPostings(ledgerName, postings, true)
				batch.effects.recordReverted(key)
			}

			continue
		case *raftcmdpb.LedgerApplyOrder_AddMetadata:
			// Only account-targeted metadata is observable by a later meta();
			// transaction-targeted metadata is not.
			if acct, isAcct := applyData.AddMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); isAcct {
				batch.effects.addAccountMetadata(ledgerName, acct.Account.GetAddr(), applyData.AddMetadata.GetMetadata())
			}

			continue
		case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
			// Every path that reaches the next order leaves the key absent:
			// a successful delete removes it and a missing-key skip confirms
			// absence. Keep the metadata coverage for apply's current-state check.
			if acct, isAcct := applyData.DeleteMetadata.GetTarget().GetTarget().(*commonpb.Target_Account); isAcct {
				batch.effects.deleteMetadata(domain.MetadataKey{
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

		intent, _ := domain.ExecutionIntentFor(applyPayload.Apply)

		// The collector initializes one coverage set per input order.
		orderNeeds := perOrder[orderIdx]

		var scriptText string
		var scriptVars map[string]string
		ref := intent.NumscriptReference
		var resolvedVersion string
		journal := batch.readBudget.NewJournal()
		outcome := raftcmdpb.PreparationReadJournal_READY

		// Resolve ScriptReference for planning only (parse, dependency discovery,
		// preload). The accepted order is NOT mutated — its selector ("latest" or
		// an exact semver) is audited as-is and re-resolved by the FSM at apply.

		switch intent.Source() {
		case domain.ExecutionLibraryScript:
			// The selector is already gated structurally (validateOrderContent),
			// so it is either "latest" or a full semver here.
			content, rv, err := view.resolveNumscriptReference(batch.library, ledgerName, ref.GetName(), ref.GetVersion(), &journal)
			if notFound, missing := errors.AsType[*domain.ErrNumscriptNotFound](err); missing {
				// The library is mutable replicated state (a ledger delete purges
				// it), so the definitive refusal belongs to the FSM after
				// idempotency lookup: a fresh refusal is audited, a retry replays.
				// Declare only its selector reads and bind their observations. A
				// save before apply makes this journal stale before execution.
				declareNumscriptReferenceCoverage(orderNeeds, ledgerName, ref.GetName(), notFound.Version, ref.GetVersion() == "latest")
				recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)

				continue
			}

			if err != nil {
				if failure, oversized := errors.AsType[*domain.ErrExecutionPlanTooLarge](err); oversized {
					if !markPreparationReadLimit(order, failure) {
						return nil
					}

					continue
				}

				return err
			}

			scriptText = content
			scriptVars = ref.GetVars()
			resolvedVersion = rv
		case domain.ExecutionInlineScript:
			scriptText = intent.Script.GetPlain()
			scriptVars = intent.Script.GetVars()
		case domain.ExecutionPostings:
			// Postings-only — its preload keys are handled by extractPreloadNeeds,
			// but its balance effects still feed later orders' resolution in this
			// batch (EN-1406 P1-1), so fold them into the accumulator before moving
			// on. balance = input − output: source −amount, destination +amount.
			batch.effects.addPostings(ledgerName, intent.Postings, false)

			// Caller-supplied account metadata on a postings-only order is also a
			// write a later meta() could read.
			for account, metadata := range intent.AccountMetadata {
				batch.effects.addAccountMetadata(ledgerName, account, metadata.GetValues())
			}

			// Record this create's transaction reference (if any) so a later
			// same-batch create carrying the same reference is predicted to skip
			// (TRANSACTION_REFERENCE_CONFLICT). A postings-only create registers
			// its reference exactly as the FSM will (processCreateTransaction
			// stores it in TransactionReferences), identically to the scripted
			// path below — otherwise the later duplicate would be folded as if it
			// applied, poisoning the input checkpoints with phantom state.
			if txRef := intent.Reference; txRef != "" {
				batch.effects.recordReference(domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: txRef})
			}

			continue
		}

		valueSource := &admissionValueSource{view: view, ledgerName: ledgerName, effects: batch.effects}

		var discovered *numscript.DiscoveryResult
		if program := compiled[orderIdx]; program != nil {
			discovered, err = program.PrepareDependencies(ledgerName, valueSource, intent.Force, &journal)
		} else {
			discovered, err = numscript.PrepareNumscriptDependencies(
				a.numscriptCache,
				scriptText,
				scriptVars,
				ledgerName,
				valueSource,
				intent.Force,
				&journal,
			)
		}
		if err != nil {
			if failure, oversized := errors.AsType[*domain.ErrExecutionPlanTooLarge](err); oversized {
				if !markPreparationReadLimit(order, failure) {
					return nil
				}

				continue
			}

			if _, readFailed := errors.AsType[*numscript.SimulationReadError](err); readFailed {
				return preparationReadFailure(err)
			}

			// A completed VM read can yield a business failure, including a
			// missing or invalid meta() value. Such failures are kept in the
			// prepared execution and decided by apply on its current inputs.
			//
			// Admission answers a failure itself only when the FSM would reach
			// the same failure in every state where the key is not frozen. Two
			// orders fall outside that under a key, and are forwarded with the
			// inputs planning read so apply re-plans them:
			//   - an order the FSM can skip before it reaches the script;
			//   - a library reference, whose content is stored state. A version
			//     missing on one attempt (a frozen NUMSCRIPT_NOT_FOUND) can exist
			//     on the next;
			canVerifyFailure := hasIdempotencyKey && (ref != nil || intent.ReferenceConflictIsSkippable(applyPayload.Apply.GetSkippableReasons()))
			if planningFailureIsTerminal(err) || !canVerifyFailure {
				return preparationFailure(err)
			}

			outcome = raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE
		}

		declareScriptCoverage(orderNeeds, ledgerName, discovered)

		recordPreparationReads(order, journal.Reads(), outcome)

		// For references: preload the content for the version admission observed
		// (the discovered greatest for "latest", or the exact semver). The FSM
		// verifies the selector against the dual-gen cache. If "latest"
		// advanced since planning, apply retries before reading its content.
		if ref != nil {
			declareNumscriptReferenceCoverage(orderNeeds, ledgerName, ref.GetName(), resolvedVersion, ref.GetVersion() == "latest")
		}

		// A failed execution contributes no effects to later preparation.
		if err != nil || discovered.ExecutionFailed {
			continue
		}

		kind, failure := intent.ClassifyOutput(discovered.Output)
		if failure != nil {
			// The FSM decides the verdict and journal consumption at apply.
			continue
		}

		// Fold this script's effects into the batch accumulator so a later
		// order in the same atomic batch resolves against them (EN-1406 P1-1).
		for key, delta := range discovered.NetBalanceDeltas {
			batch.effects.addBalanceDelta(key, delta)
		}
		for account, metadata := range domain.MergeAccountMetadata(discovered.AccountMetadata, intent.AccountMetadata) {
			batch.effects.addAccountMetadata(ledgerName, account, metadata.GetValues())
		}

		if kind == domain.ExecutionResultTransaction && intent.Reference != "" {
			batch.effects.recordReference(domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: intent.Reference})
		}
	}

	return nil
}

// batchPreparation owns all speculative mutations and the read budget for
// one ordered pass. The preparation view owns the durable snapshot.
type batchPreparation struct {
	effects    *batchEffects
	library    *numscriptLibraryOverlay
	ledger     ledgerPreparation
	catalog    catalogPreparation
	system     systemPreparation
	readBudget domain.PreparationReadBudget
}

func (b *batchPreparation) prepareFixed(view *preparationView, order *raftcmdpb.Order) error {
	start := view.measurements.start()
	err := b.ledger.prepare(view, order, &b.readBudget)
	if view.measurements != nil {
		view.measurements.ledger += time.Since(start)
	}
	if err != nil {
		return err
	}

	start = view.measurements.start()
	err = b.catalog.prepare(view, order, &b.readBudget)
	if err == nil {
		err = b.system.prepare(view, order, &b.readBudget)
	}
	if view.measurements != nil {
		view.measurements.catalogAndSystem += time.Since(start)
	}

	return err
}

// declareScriptCoverage declares every key a script read or may write.
func declareScriptCoverage(orderNeeds *plan.Coverage, ledgerName string, discovered *numscript.DiscoveryResult) {
	// Volume reads and writes both need preloading: the FSM apply path
	// reads every touched source balance and mutates both source and
	// destination volumes. The union is preloaded so every read/mutate
	// resolves from cache. #1560 (EN-1406) threads color: a discovered key
	// may carry a non-empty key.Color, so preloading passes it through to
	// the segregated (account, asset, color) bucket. Scope-qualified
	// balances are still rejected upstream.
	for key := range discovered.ReadVolumes {
		addVolumeNeed(orderNeeds, key.LedgerName, key.Account, key.Asset, key.Color)
	}

	for key := range discovered.WriteVolumes {
		addVolumeNeed(orderNeeds, key.LedgerName, key.Account, key.Asset, key.Color)
	}

	// meta() needs covered values in memory. Admission also declares
	// predicted metadata destinations and their account incarnations.
	// The FSM stages metadata assignments directly; the indexer resolves
	// the previous value from its reverse map.
	for key := range discovered.ReadMetadata {
		addAccountMetadataNeed(orderNeeds, key.LedgerName, key.Account, key.Key)
	}

	for account, metadata := range discovered.AccountMetadata {
		for key := range metadata.GetValues() {
			addAccountMetadataNeed(orderNeeds, ledgerName, account, key)
		}
	}
}

// declareNumscriptReferenceCoverage declares the library reads the FSM makes to
// resolve a reference: the content of the version admission observed and, for a
// "latest" selector, the per-name pointer. An empty version means admission
// observed no version at all, so the FSM stops at the pointer.
func declareNumscriptReferenceCoverage(orderNeeds *plan.Coverage, ledgerName, name, version string, isLatest bool) {
	if version != "" {
		contentKey := domain.NumscriptEntryKey{LedgerName: ledgerName, Name: name, Version: version}.Bytes()
		orderNeeds.Add(dal.SubAttrNumscriptContent, contentKey)
	}

	if isLatest {
		pointerKey := domain.NumscriptVersionKey{LedgerName: ledgerName, Name: name}.Bytes()
		orderNeeds.Add(dal.SubAttrNumscriptVersion, pointerKey)
	}
}

// requestToOrder converts one wire request into the corresponding Raft order.
// The family converters keep each protobuf request-to-payload mapping explicit.
// Validation remains after conversion so every family uses the same storage rules.
