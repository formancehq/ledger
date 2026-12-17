package numscript

import (
	"errors"
	"math/big"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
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
// WriteMetadata are entries set_account_meta will write.
//
// Effects capture what this script WOULD do to state, evaluated against the same
// source. They let a later order in the SAME atomic batch resolve against the
// state its predecessors will leave behind (EN-1406 P1-1): the FSM applies batch
// orders sequentially against a mutated WriteSet, so admission must resolve each
// order against pre-batch storage PLUS the accumulated effects of the orders
// ahead of it — otherwise a balance()/meta() that depends on an earlier order
// hashes stale and is rejected forever. NetBalanceDeltas is keyed by
// (ledger, account, asset, color) and holds (input−output) deltas — the same
// quantity balance() returns for that color bucket. MetadataWrites holds the raw
// values set_account_meta wrote.
type DiscoveryResult struct {
	ReadVolumes   map[domain.VolumeKey]struct{}
	WriteVolumes  map[domain.VolumeKey]struct{}
	ReadMetadata  map[domain.MetadataKey]struct{}
	WriteMetadata map[domain.MetadataKey]struct{}

	NetBalanceDeltas map[domain.VolumeKey]*big.Int
	MetadataWrites   map[domain.MetadataKey]string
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
		ReadVolumes:   make(map[domain.VolumeKey]struct{}),
		WriteVolumes:  make(map[domain.VolumeKey]struct{}),
		ReadMetadata:  make(map[domain.MetadataKey]struct{}),
		WriteMetadata: make(map[domain.MetadataKey]struct{}),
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
		var failure *domain.ErrNumscriptExecution
		if errors.As(execErr, &failure) &&
			(failure.Details.GetNumscriptMetadataNotFound() != nil || failure.Details.GetNumscriptBadMetaValue() != nil) {
			return result, &DependencyResolutionError{Cause: execErr, MutableReadAttempted: reads.mutableReadAttempted}
		}

		// Business failures are decided by the FSM using its current inputs.
		return result, nil
	}

	// Only the valid posting prefix can reach the volume gate. Metadata is
	// staged after all script metadata rows have been validated by the FSM.
	validEffects := true
	for i, posting := range executed.Postings {
		if posting.SourceScope != "" || posting.DestinationScope != "" {
			executed.Postings = executed.Postings[:i]
			validEffects = false

			break
		}
	}
	for _, row := range executed.AccountsMetadata {
		if row.Scope != "" {
			validEffects = false

			break
		}
	}
	if !validEffects {
		executed.AccountsMetadata = nil
	}
	collectExecutionEffects(result, ledgerName, executed)
	if !validEffects {
		result.NetBalanceDeltas = nil
		result.MetadataWrites = nil
	}

	return result, nil
}

func collectExecutionEffects(result *DiscoveryResult, ledgerName string, execResult numscriptlib.ExecutionResult) {
	result.NetBalanceDeltas = make(map[domain.VolumeKey]*big.Int)
	for _, posting := range execResult.Postings {
		if posting.Amount == nil {
			continue
		}
		// balance = input − output. Source is debited (balance −amount), the
		// destination is credited (balance +amount). Color IS modelled, so the
		// delta lands on the posting's segregated (account, asset, color) bucket.
		srcKey := domain.NewVolumeKey(ledgerName, posting.Source, posting.Asset, posting.Color)
		addBalanceDelta(result.NetBalanceDeltas, srcKey, new(big.Int).Neg(posting.Amount))

		dstKey := domain.NewVolumeKey(ledgerName, posting.Destination, posting.Asset, posting.Color)
		addBalanceDelta(result.NetBalanceDeltas, dstKey, posting.Amount)
		result.WriteVolumes[srcKey] = struct{}{}
		result.WriteVolumes[dstKey] = struct{}{}
	}

	if len(execResult.AccountsMetadata) > 0 {
		result.MetadataWrites = make(map[domain.MetadataKey]string, len(execResult.AccountsMetadata))
		for _, row := range execResult.AccountsMetadata {
			// The library renders metadata values to their stored string form.
			key := domain.MetadataKey{
				AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: row.Account},
				Key:        row.Key,
			}
			result.MetadataWrites[key] = row.Value
			result.WriteMetadata[key] = struct{}{}
		}
	}
}

// addBalanceDelta accumulates delta into m[key], allocating a fresh big.Int the
// first time so callers' amounts are never aliased.
func addBalanceDelta(m map[domain.VolumeKey]*big.Int, key domain.VolumeKey, delta *big.Int) {
	if existing, ok := m[key]; ok {
		existing.Add(existing, delta)

		return
	}

	m[key] = new(big.Int).Set(delta)
}
