package numscript

import (
	"errors"

	"github.com/holiman/uint256"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// DiscoveryResult holds the Ledger keys observed while preparing a script
// and the predicted effects for later orders in the batch.
//
// ReadVolumes are (account, asset, color) balances the script's resolution
// consulted (bounded sources, capped/allotment amounts, balance()/overdraft() in
// vars or selectors). WriteVolumes are (account, asset, color) keys the script
// credits or debits (sources — including unbounded ones — and destinations); a
// colored posting resolves its own segregated bucket. A key can be in both.
// Admission preloads the union so the FSM apply path can read/mutate every
// touched volume from cache.
//
// ReadMetadata are (account, key) metadata entries meta() consulted;
// AccountMetadata is the projected set_account_meta output.
//
// Effects capture what this script WOULD do to state, evaluated against the same
// source. They let a later order in the SAME atomic batch resolve against the
// state its predecessors will leave behind (EN-1406 P1-1): the FSM applies batch
// orders sequentially against a mutated WriteSet, so admission must resolve each
// order against pre-batch storage PLUS the accumulated effects of the orders
// ahead of it — otherwise a balance()/meta() that depends on an earlier order
// hashes stale and is rejected forever. VolumeDeltas holds the two cumulative counter increments per volume key.
type DiscoveryResult struct {
	ReadVolumes     map[domain.VolumeKey]struct{}
	WriteVolumes    map[domain.VolumeKey]struct{}
	ReadMetadata    map[domain.MetadataKey]struct{}
	AccountMetadata map[string]*commonpb.MetadataMap

	VolumeDeltas    map[domain.VolumeKey]*domain.VolumeDelta
	Output          domain.ExecutionOutput
	ExecutionFailed bool
}

// PrepareNumscriptDependencies discovers what the VM reads and the keys
// needed to apply its outputs. It also predicts effects for later orders.
func PrepareNumscriptDependencies(
	cache *NumscriptCache,
	script string,
	vars map[string]string,
	ledgerName string,
	source ValueSource,
	force bool,
	journal *domain.PreparationReadJournal,
) (*DiscoveryResult, error) {
	compiled, err := CompileFromText(cache, script, vars)
	if err != nil {
		return &DiscoveryResult{}, err
	}

	return compiled.PrepareDependencies(ledgerName, source, force, journal)
}

// PrepareDependencies simulates a script whose source and arguments have been compiled.
func (compiled *CompiledScript) PrepareDependencies(
	ledgerName string,
	source ValueSource,
	force bool,
	journal *domain.PreparationReadJournal,
) (*DiscoveryResult, error) {
	result := &DiscoveryResult{
		ReadVolumes:  make(map[domain.VolumeKey]struct{}),
		WriteVolumes: make(map[domain.VolumeKey]struct{}),
		ReadMetadata: make(map[domain.MetadataKey]struct{}),
	}

	reads := &preparationValueSource{source: source, ledger: ledgerName, journal: journal, discovery: result}
	executed, execErr := execCompiledScript(compiled, NewVMStore(reads, force))
	if IsPanic(execErr) {
		return result, execErr
	}
	if _, oversized := errors.AsType[*domain.ErrExecutionPlanTooLarge](execErr); oversized {
		return result, execErr
	}
	if reads.readError != nil {
		return result, &SimulationReadError{Cause: reads.readError}
	}
	if execErr != nil {
		// Business failures are decided by the FSM using its current inputs.
		result.ExecutionFailed = true

		return result, nil
	}

	// Only the valid posting prefix can reach the volume gate. Metadata is
	// staged after all script metadata rows have been validated by the FSM.
	if !collectPostingEffects(result, ledgerName, executed.Postings) {
		result.VolumeDeltas = nil
		result.ExecutionFailed = true

		return result, nil
	}
	metadata, failure := ProjectAccountMetadata(executed.AccountsMetadata)
	if failure != nil {
		result.VolumeDeltas = nil
		result.ExecutionFailed = true

		return result, nil
	}
	result.AccountMetadata = metadata
	result.Output = domain.ExecutionOutput{
		HasPostings:            len(executed.Postings) > 0,
		HasTransactionMetadata: len(executed.Metadata) > 0,
		HasAccountMetadata:     len(result.AccountMetadata) > 0,
	}

	return result, nil
}

func collectPostingEffects(result *DiscoveryResult, ledgerName string, postings []numscriptlib.Posting) bool {
	result.VolumeDeltas = make(map[domain.VolumeKey]*domain.VolumeDelta)
	failure := WalkPostings(ledgerName, postings, func(effect PostingProjection, _ uint256.Int) domain.Describable {
		domain.AccumulatePosting(result.VolumeDeltas, effect.Debit, effect.Credit, effect.Amount)
		result.WriteVolumes[effect.Debit] = struct{}{}
		result.WriteVolumes[effect.Credit] = struct{}{}

		return nil
	})

	return failure == nil
}
