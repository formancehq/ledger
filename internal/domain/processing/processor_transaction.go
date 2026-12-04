package processing

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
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
		// A script deletion is an account-metadata effect like a write: a
		// script that only deletes keys takes the metadata-only path.
		updatesAccountMetadata := hasScriptAccountMetadataUpdates(staged.result.AccountsMetadata) ||
			len(staged.result.AccountsMetadataDeleted) > 0 ||
			hasAccountMetadataUpdates(execution.GetAccountMetadata())
		if (len(staged.result.TransactionMetadata) > 0 || len(execution.GetMetadata()) > 0) && updatesAccountMetadata {
			return nil, domain.ErrMetadataOnlyTransactionMetadata
		}
		if updatesAccountMetadata {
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

func stageLedgerExecution(ledger string, order ledgerExecutionOrder, postings []*commonpb.Posting, force bool, ctx *Context) (*stagedLedgerExecution, domain.Describable) {
	if len(order.GetReference()) > domain.MaxTransactionReferenceLength {
		return nil, domain.ErrTransactionReferenceTooLong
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
			return nil, &domain.ErrTransactionReferenceConflict{
				Ledger:                ledger,
				Reference:             order.GetReference(),
				ExistingTransactionID: existingRef.GetTransactionId(),
			}
		}
	}

	// Resolve script reference: load content from the preloaded cache. The
	// audited order keeps its selector ("latest" or an exact semver); "latest"
	// is resolved here, at apply time, to the greatest stored semver.
	var script *commonpb.Script
	if ref := order.GetNumscriptReference(); ref != nil {
		name := ref.GetName()
		version := ref.GetVersion()

		if version == "latest" {
			greatest, gErr := s.GetNumscriptLatestVersion(ledger, name)
			if gErr != nil {
				return nil, domain.StoreFailure(fmt.Sprintf("resolving latest numscript %q", name), gErr)
			}

			if greatest == "" {
				return nil, &domain.ErrNumscriptNotFound{Name: name}
			}

			// Admission preloaded the content for the version it observed as the
			// greatest. If the greatest advanced since planning (a concurrent
			// save committed first), that content key is not covered — reject as
			// stale so the retry re-plans against the new greatest.
			if s.CheckCoverage(dal.SubAttrNumscriptContent, domain.NumscriptEntryKey{LedgerName: ledger, Name: name, Version: greatest}) != nil {
				return nil, domain.ErrStaleProposal
			}

			version = greatest
		}

		info, err := s.ResolveNumscriptContent(ledger, name, version)
		if err != nil {
			return nil, domain.StoreFailure(fmt.Sprintf("resolving numscript %q v%s", name, version), err)
		}

		if info == nil {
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

	// Produce postings (handles balance checks and buffer updates)
	var result *produceResult
	var err domain.Describable
	if isNumscript {
		producer := &numscriptPostingProducer{
			cache:                ctx.NumscriptCache,
			ledgerName:           ledger,
			assetCache:           ctx.AssetCache,
			inputsResolutionHash: ctx.InputsResolutionHash,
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

	deletedAccountMetadata := scriptAccountMetadataDeletions(result.AccountsMetadataDeleted, accountMetadata)
	if err := domain.ValidateAccountMetadataAddresses(deletedAccountMetadata); err != nil {
		return nil, err
	}

	// Stored values are immutable; the FSM does not coerce on write and no
	// longer captures previous values into the log. The indexer resolves
	// the old encoded value via the reverse map on overwrite.
	for account, mm := range accountMetadata {
		for key, value := range mm.GetValues() {
			metaKey := domain.MetadataKey{
				AccountKey: domain.AccountKey{LedgerName: ledger, Account: account},
				Key:        key,
			}

			s.AccountMetadata().Put(metaKey, value)
		}
	}

	if err := deleteAccountMetadata(s, ledger, deletedAccountMetadata); err != nil {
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
	// postings applied (before any proposal-level ephemeral purge).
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
				AccountMetadata:        accountMetadata,
				DeletedAccountMetadata: deletedAccountMetadata,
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
	deletedAccountMetadata := scriptAccountMetadataDeletions(result.AccountsMetadataDeleted, accountMetadata)
	if !hasAccountMetadataUpdates(accountMetadata) && len(deletedAccountMetadata) == 0 {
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
	if err := domain.ValidateAccountMetadataAddresses(deletedAccountMetadata); err != nil {
		return nil, err
	}
	for account, mm := range accountMetadata {
		for key, value := range mm.GetValues() {
			ctx.Scope.AccountMetadata().Put(domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Key: key}, value)
		}
	}
	if err := deleteAccountMetadata(ctx.Scope, ledger, deletedAccountMetadata); err != nil {
		return nil, err
	}
	ctx.metadataBudget.bytes = total

	return &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{
		AccountMetadata:        accountMetadata,
		DeletedAccountMetadata: deletedAccountMetadata,
	}}}, nil
}

func validateTransactionAccountMetadataAddresses(ledger string, metadata map[string]*commonpb.MetadataMap, ctx *Context) domain.Describable {
	if !ctx.hasCapability(capabilities.StrictAccountTypes) {
		return domain.ValidateAccountMetadataAddresses(metadata)
	}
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
			maps.Copy(existing.GetValues(), values.GetValues())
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

// scriptAccountMetadataDeletions returns the account-metadata keys a script
// deleted, minus every key this transaction also sets: caller metadata wins
// over a script deletion, as it wins over a script write. Keys are sorted so
// the logged list is identical on every node.
func scriptAccountMetadataDeletions(
	deleted map[string]map[string]struct{},
	accountMetadata map[string]*commonpb.MetadataMap,
) map[string]*commonpb.MetadataKeys {
	var result map[string]*commonpb.MetadataKeys
	for account, keys := range deleted {
		var kept []string
		for key := range keys {
			if _, set := accountMetadata[account].GetValues()[key]; !set {
				kept = append(kept, key)
			}
		}

		if len(kept) == 0 {
			continue
		}

		slices.Sort(kept)

		if result == nil {
			result = make(map[string]*commonpb.MetadataKeys)
		}

		result[account] = &commonpb.MetadataKeys{Keys: kept}
	}

	return result
}

// deleteAccountMetadata removes the keys a script deleted. Deleting an absent
// key is a no-op. Accounts are visited in sorted order so a failure is the
// same on every node.
func deleteAccountMetadata(s Scope, ledger string, deleted map[string]*commonpb.MetadataKeys) domain.Describable {
	for _, account := range slices.Sorted(maps.Keys(deleted)) {
		for _, key := range deleted[account].GetKeys() {
			metaKey := domain.MetadataKey{
				AccountKey: domain.AccountKey{LedgerName: ledger, Account: account},
				Key:        key,
			}

			if err := s.AccountMetadata().Delete(metaKey); err != nil {
				return domain.StoreFailure("deleting account metadata", err)
			}
		}
	}

	return nil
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
	Postings                []*commonpb.Posting
	TransactionMetadata     map[string]*commonpb.MetadataValue            // Metadata from set_tx_meta in Numscript
	AccountsMetadata        map[string]map[string]*commonpb.MetadataValue // Metadata from set_account_meta in Numscript
	AccountsMetadataDeleted map[string]map[string]struct{}                // Keys from delete_account_metadata in Numscript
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
