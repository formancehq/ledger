package processing

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func processCreateTransaction(ledger string, order *raftcmdpb.CreateTransactionOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	staged, err := stageLedgerExecution(ledger, order, order.GetPostings(), order.GetForce(), ctx)
	if err != nil {
		return nil, err
	}
	if len(staged.result.Postings) == 0 {
		return nil, domain.ErrEmptyTransaction
	}

	return processProducedTransaction(ledger, order, ctx, staged)
}

func processExecuteNumscript(ledger string, execution *raftcmdpb.ExecuteNumscriptOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	staged, err := stageLedgerExecution(ledger, execution, nil, false, ctx)
	if err != nil {
		return nil, err
	}
	if len(staged.result.Postings) == 0 {
		if (len(staged.result.TransactionMetadata) > 0 || len(execution.GetMetadata()) > 0) && (hasScriptAccountMetadataUpdates(staged.result.AccountsMetadata) || hasAccountMetadataUpdates(execution.GetAccountMetadata())) {
			return nil, domain.ErrMetadataOnlyTransactionMetadata
		}
		if hasScriptAccountMetadataUpdates(staged.result.AccountsMetadata) || hasAccountMetadataUpdates(execution.GetAccountMetadata()) {
			return processMetadataOnly(ledger, execution, staged.result, ctx)
		}

		return nil, domain.ErrEmptyTransaction
	}

	return processProducedTransaction(ledger, execution, ctx, staged)
}

// The two orders share script, metadata and reference semantics. Postings and
// force belong only to CreateTransactionOrder and are passed separately.
type ledgerExecutionOrder interface {
	GetScript() *commonpb.Script
	GetNumscriptReference() *raftcmdpb.NumscriptReference
	GetTimestamp() *commonpb.Timestamp
	GetReference() string
	GetMetadata() map[string]*commonpb.MetadataValue
	GetAccountMetadata() map[string]*commonpb.MetadataMap
}

type stagedLedgerExecution struct {
	result                *produceResult
	nextTransactionID     uint64
	advancedTransactionID uint64
	metadataOnlyCandidate bool
}

func usesScriptPreparation(order ledgerExecutionOrder, postings []*commonpb.Posting) bool {
	return order.GetNumscriptReference() != nil || (len(postings) == 0 && order.GetScript().GetPlain() != "")
}

func stageLedgerExecution(ledger string, order ledgerExecutionOrder, postings []*commonpb.Posting, force bool, ctx *Context) (*stagedLedgerExecution, domain.Describable) {
	scripted := usesScriptPreparation(order, postings)
	if !scripted {
		if failure := ctx.preparation.complete(); failure != nil {
			return nil, failure
		}
	}

	if len(order.GetReference()) > domain.MaxTransactionReferenceLength {
		return nil, ctx.preparation.handledFailure(domain.ErrTransactionReferenceTooLong)
	}
	boundaries := ctx.Boundaries
	s := ctx.Scope

	// Check transaction reference uniqueness if reference is provided.
	// This block is the strict prologue of the processor — no Scope.Put*
	// runs before it. That dry prologue is what makes it safe for
	// ProcessOrders to convert ErrTransactionReferenceConflict into an
	// OrderSkippedLog when the caller opted in via Order.skippable_reasons
	// (see processor_skippable.go for the per-reason audit log).
	if order.GetReference() != "" {
		refKey := domain.TransactionReferenceKey{LedgerName: ledger, Reference: order.GetReference()}

		existingRef, err := s.TransactionReferences().Get(refKey)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return nil, domain.StoreFailure("checking transaction reference", err)
		}

		if existingRef != nil {
			return nil, ctx.preparation.handledFailure(&domain.ErrTransactionReferenceConflict{
				Ledger:                ledger,
				Reference:             order.GetReference(),
				ExistingTransactionID: existingRef.GetTransactionId(),
			})
		}
	}

	// A conflict can decide the order before a deferred preparation failure.
	if ctx.preparation.outcome == raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE {
		return nil, domain.ErrPreloadUnavailable
	}
	if limit := ctx.preparation.readLimit; limit != nil {
		return nil, domain.ExecutionPlanLimitVerdict(limit)
	}

	if !ctx.auditReplay && scripted && ctx.preparation.reads == nil {
		return nil, &domain.ErrInvalidExecutionPlan{Reason_: "scripted order carries no preparation journal"}
	}

	// Resolve script reference: load content from the preloaded cache. The
	// audited order keeps its selector ("latest" or an exact semver); "latest"
	// is resolved here, at apply time, to the greatest stored semver.
	var script *commonpb.Script
	if ref := order.GetNumscriptReference(); ref != nil {
		name := ref.GetName()
		version := ref.GetVersion()

		if version == "latest" {
			key := domain.NumscriptVersionKey{LedgerName: ledger, Name: name}
			greatest, journalErr, readErr := domain.ReadPreparationAttribute(ctx.preparation.reads, dal.SubAttrNumscriptVersion, key,
				func() (string, error) { return s.GetNumscriptLatestVersion(ledger, name) },
				func(version string) (string, bool) { return version, version != "" })
			if journalErr != nil {
				return nil, journalErr
			}
			if readErr != nil {
				return nil, domain.StoreFailure(fmt.Sprintf("resolving latest numscript %q", name), readErr)
			}
			if greatest == "" {
				if err := ctx.preparation.reads.Complete(); err != nil {
					return nil, err
				}

				return nil, &domain.ErrNumscriptNotFound{Name: name}
			}

			version = greatest
		}

		key := domain.NumscriptEntryKey{LedgerName: ledger, Name: name, Version: version}
		info, journalErr, readErr := domain.ReadPreparationAttribute(ctx.preparation.reads, dal.SubAttrNumscriptContent, key,
			func() (commonpb.NumscriptInfoReader, error) { return s.ResolveNumscriptContent(ledger, name, version) },
			func(info commonpb.NumscriptInfoReader) (string, bool) {
				if info == nil {
					return "", false
				}

				return info.GetContent(), true
			})
		if journalErr != nil {
			return nil, journalErr
		}
		if readErr != nil {
			return nil, domain.StoreFailure(fmt.Sprintf("resolving numscript %q v%s", name, version), readErr)
		}
		if info == nil {
			if err := ctx.preparation.reads.Complete(); err != nil {
				return nil, err
			}

			return nil, &domain.ErrNumscriptNotFound{Name: name, Version: version}
		}
		script = &commonpb.Script{
			Plain: info.GetContent(),
			Vars:  ref.GetVars(),
		}
	} else {
		script = order.GetScript()
	}

	isNumscript := script != nil && script.GetPlain() != ""

	// The persisted boundary stores the next allocatable ID. MaxUint64 itself
	// is therefore not allocatable: advancing it would wrap the boundary to zero
	// and make existing transaction keys reusable (EN-1860). For ordinary
	// transaction candidates, check before the posting producer stages any
	// volume mutation. Script candidates with no declared postings defer this
	// check until the producer confirms whether the script is metadata-only;
	// the proposal scope rolls back staged mutations if it turns out to be a
	// transaction and the sequence is exhausted.
	metadataOnlyCandidate := isNumscript && len(postings) == 0
	var nextTransactionID, advancedTransactionID uint64
	if !metadataOnlyCandidate {
		nextTransactionID = boundaries.GetNextTransactionId()
		advanced, exhausted := domain.CheckedNextSequence(nextTransactionID, domain.SequenceCounterTransactionID)
		if exhausted != nil {
			return nil, exhausted
		}
		advancedTransactionID = advanced
	}

	if ctx.preparation.outcome == raftcmdpb.PreparationReadJournal_REPLAN {
		failure := replanFailedScript(s, ctx.NumscriptCache, ledger, force, script, ctx.preparation.reads)

		return nil, ctx.preparation.handledFailure(failure)
	}

	// Produce postings (handles balance checks and buffer updates)
	var result *produceResult
	var err domain.Describable
	if isNumscript {
		producer := &numscriptPostingProducer{
			cache:       ctx.NumscriptCache,
			ledgerName:  ledger,
			assetCache:  ctx.AssetCache,
			preparation: ctx.preparation,
		}
		result, err = producer.produceExecution(s, ledger, force, script)
	} else {
		producer := &stdPostingProducer{assetCache: ctx.AssetCache}
		result, err = producer.producePostings(s, ledger, postings, force)
	}
	if err != nil {
		return nil, err
	}

	return &stagedLedgerExecution{result: result, nextTransactionID: nextTransactionID, advancedTransactionID: advancedTransactionID, metadataOnlyCandidate: metadataOnlyCandidate}, nil
}

func processProducedTransaction(ledger string, order ledgerExecutionOrder, ctx *Context, staged *stagedLedgerExecution) (*commonpb.LedgerLogPayload, domain.Describable) {
	result := staged.result
	boundaries := ctx.Boundaries
	s := ctx.Scope
	info := ctx.LedgerInfo
	nextTransactionID := staged.nextTransactionID
	advancedTransactionID := staged.advancedTransactionID
	if staged.metadataOnlyCandidate {
		nextTransactionID = boundaries.GetNextTransactionId()
		var exhausted *domain.ErrSequenceExhausted
		advancedTransactionID, exhausted = domain.CheckedNextSequence(nextTransactionID, domain.SequenceCounterTransactionID)
		if exhausted != nil {
			return nil, exhausted
		}
	}

	boundaries.NextTransactionId = advancedTransactionID

	// posting_count, numscript_execution_count, revert_count, reference_count
	// are no longer maintained on LedgerBoundaries — they are derived from the
	// audit chain by internal/application/usagebuilder and served by the
	// LedgerStats handler out of usagestore. See EN-1420.

	// Use the user-provided timestamp, or fall back to the command date.
	// The effective timestamp is recorded on TransactionState so reverts can
	// honor at_effective_date without re-reading the original log from Pebble.
	timestamp := order.GetTimestamp()
	if timestamp == nil {
		timestamp = s.GetDate().Mutate()
	}

	txKey := domain.TransactionKey{LedgerName: ledger, ID: nextTransactionID}
	txState := &commonpb.TransactionState{
		CreatedByLog: s.GetNextSequenceID(),
		Timestamp:    timestamp,
		Postings:     result.Postings,
	}

	// Validate account addresses in resolved postings (covers Numscript-resolved addresses).
	if err := validatePostings(result.Postings); err != nil {
		return nil, err
	}

	// Validate postings against account types.
	if compiled := compiledTypesFor(ctx.CompiledTypes, ledger, info); len(compiled) > 0 {
		if typeErr := validatePostingsAgainstAccountTypes(result.Postings, compiled, info.GetDefaultEnforcementMode()); typeErr != nil {
			return nil, typeErr
		}
	}

	// Merge script metadata under caller metadata (caller wins collisions)
	// into a map independent of order.Metadata: the audit chain captures the
	// accepted order bytes, so Numscript output must never be written back
	// into the caller-owned order map.
	finalMetadata := order.GetMetadata()

	if len(result.TransactionMetadata) > 0 {
		merged := make(map[string]*commonpb.MetadataValue, len(finalMetadata)+len(result.TransactionMetadata))
		maps.Copy(merged, result.TransactionMetadata)
		maps.Copy(merged, finalMetadata)
		finalMetadata = merged
	}

	// Bound the MERGED map, not the caller's. Admission already checked what the
	// caller sent and the producer checked each Numscript key/value shape, but
	// neither sees the union: two individually-legal halves can push one
	// transaction past the entity ceiling. The ceilings come from the committed
	// cluster policy through the Scope — never from node-local configuration,
	// which would make this committed entry apply differently per node
	// (invariant #2).
	limits := ctx.metadataLimits()

	if metaErr := limits.ValidateMap(finalMetadata); metaErr != nil {
		return nil, metaErr
	}

	if len(finalMetadata) > 0 {
		// Stored values are immutable. Coercion to declared_type happens at read.
		txState.Metadata = finalMetadata
	}

	s.TransactionStates().Put(txKey, txState)

	// Merge account metadata from script output and order.
	// Order metadata takes precedence over script metadata (same key → order wins).
	accountMetadata := mergeAccountMetadata(result.AccountsMetadata, order.GetAccountMetadata())

	// Same reasoning as the transaction map above, per account. Checked in its
	// own pass — and reporting the lexicographically smallest offending account
	// — so the rejection does not depend on Go map iteration order: this runs
	// inside apply, where a per-node choice of error would diverge the audit
	// chain.
	if metaErr := validateMergedAccountMetadata(accountMetadata, limits); metaErr != nil {
		return nil, metaErr
	}

	// Admission can only count caller input. Replace this transaction's input
	// contribution with its merged output in the proposal-wide budget, retaining
	// every other order's input and the output of earlier scripts.
	inputBytes := transactionMetadataSize(order.GetMetadata(), order.GetAccountMetadata())
	if ctx.metadataBudget == nil {
		// Direct handler callers execute a single transaction.
		ctx.metadataBudget = &commandMetadataBudget{bytes: inputBytes}
	}
	total := ctx.metadataBudget.bytes + transactionMetadataSize(finalMetadata, accountMetadata) - inputBytes
	if metaErr := limits.ValidateCommandBytes(total); metaErr != nil {
		return nil, metaErr
	}

	// Select the address failure before writing any account metadata. Its typed
	// details enter the audit chain, so first-error map iteration would fork
	// replicas even though the proposal's business writes are rolled back.
	if err := validateTransactionAccountMetadataAddresses(ledger, accountMetadata, ctx); err != nil {
		return nil, err
	}

	if err := writeExecutionAccountMetadata(ledger, accountMetadata, result.AccountsMetadata, ctx); err != nil {
		return nil, err
	}

	// Store transaction reference if provided
	if order.GetReference() != "" {
		s.TransactionReferences().Put(
			domain.TransactionReferenceKey{LedgerName: ledger, Reference: order.GetReference()},
			&commonpb.TransactionReferenceValue{TransactionId: nextTransactionID},
		)
	}

	// Post-commit volumes are part of every persisted transaction: compute
	// them unconditionally from the volume state after this transaction's
	// postings applied (before proposal-level persistence handling).
	postCommitVolumes, pcvErr := buildPostCommitVolumes(s, ledger, result.Postings)
	if pcvErr != nil {
		return nil, pcvErr
	}

	ctx.metadataBudget.bytes = total

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{
					Postings:          result.Postings,
					Metadata:          finalMetadata,
					Timestamp:         timestamp,
					Reference:         order.GetReference(),
					Id:                nextTransactionID,
					InsertedAt:        s.GetDate().Mutate(),
					UpdatedAt:         s.GetDate().Mutate(),
					PostCommitVolumes: postCommitVolumes,
				},
				AccountMetadata: accountMetadata,
			},
		},
	}, nil
}

// processMetadataOnly applies account metadata emitted by a Numscript without
// allocating a transaction ID or creating TransactionState. It deliberately
// shares the producer and validation path with normal transaction creation, so
// script execution, metadata limits, address validation, and proposal rollback
// retain the same semantics.
func processMetadataOnly(ledger string, order ledgerExecutionOrder, result *produceResult, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	if len(result.Postings) > 0 {
		return nil, domain.ErrPostingsAndScriptConflict
	}

	accountMetadata := mergeAccountMetadata(result.AccountsMetadata, order.GetAccountMetadata())
	if !hasAccountMetadataUpdates(accountMetadata) {
		return nil, domain.ErrEmptyTransaction
	}
	if order.GetReference() != "" {
		return nil, domain.ErrMetadataOnlyReference
	}

	limits := ctx.metadataLimits()
	if metaErr := validateMergedAccountMetadata(accountMetadata, limits); metaErr != nil {
		return nil, metaErr
	}
	inputBytes := transactionMetadataSize(order.GetMetadata(), order.GetAccountMetadata())
	if ctx.metadataBudget == nil {
		ctx.metadataBudget = &commandMetadataBudget{bytes: inputBytes}
	}
	total := ctx.metadataBudget.bytes + transactionMetadataSize(nil, accountMetadata) - inputBytes
	if metaErr := limits.ValidateCommandBytes(total); metaErr != nil {
		return nil, metaErr
	}
	if err := validateTransactionAccountMetadataAddresses(ledger, accountMetadata, ctx); err != nil {
		return nil, err
	}
	if err := writeExecutionAccountMetadata(ledger, accountMetadata, result.AccountsMetadata, ctx); err != nil {
		return nil, err
	}
	ctx.metadataBudget.bytes = total

	return &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: accountMetadata}}}, nil
}

// Check each metadata write in canonical order. The indexer resolves the
// previous value from its reverse map.
func writeExecutionAccountMetadata(
	ledger string,
	metadata map[string]*commonpb.MetadataMap,
	script map[string]map[string]*commonpb.MetadataValue,
	ctx *Context,
) domain.Describable {
	if !ctx.preparation.reads.HasCoveredReads() {
		for account, mm := range metadata {
			for key, value := range mm.GetValues() {
				ctx.Scope.AccountMetadata().Put(domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledger, Account: account},
					Key:        key,
				}, value)
			}
		}

		return nil
	}

	inputChanged := ctx.preparation.reads.CoveredInputChanged()
	for _, account := range slices.Sorted(maps.Keys(metadata)) {
		values := metadata[account].GetValues()
		for _, key := range slices.Sorted(maps.Keys(values)) {
			metaKey := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Key: key}
			if _, scripted := script[account][key]; scripted && inputChanged &&
				ctx.preparation.isNewUncoveredOutput(ctx.Scope, dal.SubAttrMetadata, metaKey, metaKey.AccountKey) {
				return domain.ErrStaleInputsResolution
			}
			// Put stages a write. Surface missing coverage here before a
			// later effect can change the verdict.
			if err := ctx.Scope.CheckCoverage(dal.SubAttrMetadata, metaKey); err != nil {
				return domain.StoreFailure("checking execution metadata coverage", err)
			}
			ctx.Scope.AccountMetadata().Put(metaKey, values[key])
		}
	}

	return nil
}

func validateTransactionAccountMetadataAddresses(ledger string, metadata map[string]*commonpb.MetadataMap, ctx *Context) domain.Describable {
	compiled := compiledTypesFor(ctx.CompiledTypes, ledger, ctx.LedgerInfo)
	for _, account := range slices.Sorted(maps.Keys(metadata)) {
		if err := domain.ValidateAccountAddress(account); err != nil {
			return err
		}
		if err := validateAccountAgainstAccountTypes(account, compiled, ctx.LedgerInfo.GetDefaultEnforcementMode()); err != nil {
			return err
		}
	}

	return nil
}

// Caller supplied keys take precedence over keys emitted by the script.
func mergeAccountMetadata(script map[string]map[string]*commonpb.MetadataValue, caller map[string]*commonpb.MetadataMap) map[string]*commonpb.MetadataMap {
	if len(script) == 0 && len(caller) == 0 {
		return nil
	}
	merged := make(map[string]*commonpb.MetadataMap, len(script)+len(caller))
	for account, values := range script {
		merged[account] = &commonpb.MetadataMap{Values: values}
	}
	for account, values := range caller {
		if existing := merged[account]; existing != nil {
			combined := maps.Clone(existing.GetValues())
			maps.Copy(combined, values.GetValues())
			merged[account] = &commonpb.MetadataMap{Values: combined}
		} else {
			merged[account] = values
		}
	}

	return merged
}

func hasAccountMetadataUpdates(accountMetadata map[string]*commonpb.MetadataMap) bool {
	for _, metadata := range accountMetadata {
		if metadata != nil && len(metadata.GetValues()) > 0 {
			return true
		}
	}

	return false
}

func hasScriptAccountMetadataUpdates(accountMetadata map[string]map[string]*commonpb.MetadataValue) bool {
	for _, metadata := range accountMetadata {
		if len(metadata) > 0 {
			return true
		}
	}

	return false
}

// validateMergedAccountMetadata checks every account's merged metadata map
// against the size contract and reports the lexicographically smallest
// offending account. Selecting the smallest — rather than whichever account
// iteration reaches first — is what makes the rejection deterministic: this runs
// inside FSM apply, so two nodes iterating the same map in different orders must
// still produce the identical error (invariant #2), and the failure is
// hash-bound into the audit chain.
func validateMergedAccountMetadata(
	accountMetadata map[string]*commonpb.MetadataMap,
	limits domain.MetadataLimits,
) domain.Describable {
	var (
		worstAccount string
		worstErr     domain.Describable
	)

	for account, mm := range accountMetadata {
		err := limits.ValidateMap(mm.GetValues())
		if err == nil {
			continue
		}

		if worstErr == nil || account < worstAccount {
			worstAccount, worstErr = account, err
		}
	}

	if worstErr == nil {
		return nil
	}
	audited, ok := worstErr.(domain.SerializableError)
	if !ok {
		return worstErr
	}

	return &domain.ErrAccountValidation{Account: worstAccount, Cause: audited}
}

// validatePostings checks that all account addresses and assets in the postings
// contain only allowed characters. This runs after Numscript resolution so it
// covers both explicit and script-resolved values.
func validatePostings(postings []*commonpb.Posting) domain.SerializableError {
	for _, p := range postings {
		if err := domain.ValidateAccountAddress(p.GetSource()); err != nil {
			return err
		}

		if err := domain.ValidateAccountAddress(p.GetDestination()); err != nil {
			return err
		}

		if err := domain.ValidateAsset(p.GetAsset()); err != nil {
			return err
		}

		if err := domain.ValidateColor(p.GetColor()); err != nil {
			return err
		}
	}

	return nil
}

// produceResult holds the result of producing postings from an order.
// It includes the postings and any metadata set by the script.
type produceResult struct {
	Postings            []*commonpb.Posting
	TransactionMetadata map[string]*commonpb.MetadataValue            // Metadata from set_tx_meta in Numscript
	AccountsMetadata    map[string]map[string]*commonpb.MetadataValue // Metadata from set_account_meta in Numscript
}

type stdPostingProducer struct {
	assetCache map[string]cachedAssetPrecision
}

func (p *stdPostingProducer) producePostings(s Scope, ledger string, postings []*commonpb.Posting, force bool) (*produceResult, domain.Describable) {
	for _, posting := range postings {
		// Skip balance check when Force is true
		err := applyPosting(s, ledger, posting, force, p.assetCache)
		if err != nil {
			return nil, err
		}
	}

	return &produceResult{
		Postings:            postings,
		TransactionMetadata: nil, // No script metadata for standard postings
	}, nil
}

// commandMetadataBudget starts with all caller-supplied metadata in a proposal.
// Successful transaction merges add only their generated contribution: caller
// values win collisions, so the merged map never removes caller bytes.
type commandMetadataBudget struct {
	bytes uint64
}

func transactionMetadataSize(metadata map[string]*commonpb.MetadataValue, accounts map[string]*commonpb.MetadataMap) uint64 {
	total := domain.MetadataMapSize(metadata)
	for _, mm := range accounts {
		total += domain.MetadataMapSize(mm.GetValues())
	}

	return total
}
