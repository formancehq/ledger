package numscript

import (
	"context"
	"maps"
	"math/big"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// DiscoveryResult holds the Ledger-shaped dependency set resolved from a
// Numscript script via the upstream ResolveDependencies API, plus the
// stale-inputs hash binding the balance/metadata values that resolution read.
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
// WriteMetadata are entries set_account_meta writes. Only reads must be
// preloaded for the FSM; writes are tracked for coverage of the metadata the
// apply path will mutate.
//
// Checkpoints is empty when resolution read no balance or metadata (a fully
// static script): there are no inputs to bind, so no stale check is needed.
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
	// Checkpoints chain sorted batches of new resolution inputs.
	Checkpoints [][]byte
	// MutableReadAttempted reports that resolution asked the source for a
	// balance or metadata value. A forced balance is not one.
	MutableReadAttempted bool

	NetBalanceDeltas map[domain.VolumeKey]*big.Int
	MetadataWrites   map[domain.MetadataKey]string
}

// DiscoverNumscriptDependencies statically resolves the accounts, assets and
// metadata a Numscript script reads and writes, resolving var origins and
// posting selectors against the given ValueSource. It replaces the previous
// emulation-based discovery: oneof branches are fully explored, multi-send is
// supported, and meta() is honoured (its reads become metadata dependencies).
//
// The ValueSource must expose admission-time state (Pebble snapshot). Its reads
// are bound into DiscoveryResult.Checkpoints so the FSM can detect changed
// inputs before following a dependent read (domain.ErrStaleInputsResolution).
//
// force mirrors the transaction's force flag: with force the resolver sees
// unlimited balances, so bounded sources still resolve but no real balance is
// consulted.
//
// A failure still returns a result: the dependency sets and Checkpoints
// established before the failure, with no effects. Re-running the script over
// the same values for those keys fails the same way, which is what lets the
// FSM reproduce an admission-time failure from declared coverage alone.
func DiscoverNumscriptDependencies(
	cache *NumscriptCache,
	script string,
	vars map[string]string,
	ledgerName string,
	source ValueSource,
	force bool,
) (*DiscoveryResult, error) {
	return discoverNumscriptDependencies(cache, script, vars, ledgerName, source, force, nil, true)
}

// DiscoverNumscriptDependenciesWithoutEffects is DiscoverNumscriptDependencies
// for an order whose effects no later order observes: the script is resolved
// and compiled but not executed, and the result carries no effects.
func DiscoverNumscriptDependenciesWithoutEffects(
	cache *NumscriptCache,
	script string,
	vars map[string]string,
	ledgerName string,
	source ValueSource,
	force bool,
) (*DiscoveryResult, error) {
	return discoverNumscriptDependencies(cache, script, vars, ledgerName, source, force, nil, false)
}

// RediscoverNumscriptDependencies repeats a discovery whose inputs admission
// bound into expected. A query batch whose checkpoint differs fails with
// domain.ErrStaleInputsResolution before the next dependent query. The
// returned Checkpoints are then a prefix of expected.
func RediscoverNumscriptDependencies(
	cache *NumscriptCache,
	script string,
	vars map[string]string,
	ledgerName string,
	source ValueSource,
	force bool,
	expected [][]byte,
) (*DiscoveryResult, error) {
	if expected == nil {
		expected = [][]byte{}
	}

	return discoverNumscriptDependencies(cache, script, vars, ledgerName, source, force, expected, true)
}

func discoverNumscriptDependencies(
	cache *NumscriptCache,
	script string,
	vars map[string]string,
	ledgerName string,
	source ValueSource,
	force bool,
	expected [][]byte,
	effects bool,
) (*DiscoveryResult, error) {
	entry := cache.getOrParseEntry(script)
	if entry.script.err != nil {
		return &DiscoveryResult{}, entry.script.err
	}

	parsed := entry.script.program

	variablesMap := make(numscriptlib.VariablesMap, len(vars))
	maps.Copy(variablesMap, vars)

	checkpointing := NewCheckpointStore(NewStore(source, force), expected, force)

	resolved, err := SafeResolveDependencies(parsed, context.Background(), variablesMap, checkpointing)
	if err != nil {
		readVolumes, readMetadata := checkpointing.ReadKeys(ledgerName)

		return &DiscoveryResult{
			ReadVolumes:          readVolumes,
			ReadMetadata:         readMetadata,
			Checkpoints:          checkpointing.Checkpoints(),
			MutableReadAttempted: checkpointing.MutableReadAttempted(),
		}, &DependencyResolutionError{
			Cause:                err,
			MutableReadAttempted: checkpointing.MutableReadAttempted(),
		}
	}

	result := &DiscoveryResult{
		ReadVolumes:   make(map[domain.VolumeKey]struct{}, len(resolved.AccountsReads)),
		WriteVolumes:  make(map[domain.VolumeKey]struct{}, len(resolved.AccountsWrites)),
		ReadMetadata:  make(map[domain.MetadataKey]struct{}, len(resolved.MetaReads)),
		WriteMetadata: make(map[domain.MetadataKey]struct{}, len(resolved.MetaWrites)),
		Checkpoints:   checkpointing.Checkpoints(),

		MutableReadAttempted: checkpointing.MutableReadAttempted(),
	}

	// Ledger volumes are keyed by (ledger, account, asset, color): color IS a
	// volume dimension, so a colored read dependency preloads its own segregated
	// bucket. Scope is not modelled — but a scope-qualified read is already
	// rejected by the Store during SafeResolveDependencies above, so no extra
	// guard is needed here.
	for dep := range resolved.AccountsReads {
		result.ReadVolumes[domain.NewVolumeKey(ledgerName, dep.Account, dep.Asset, dep.Color)] = struct{}{}
	}

	// Scope-qualified WRITE dependencies are rejected. Writes are recorded
	// without touching the Store, so a scoped destination would otherwise be
	// silently collapsed onto the unscoped (account, asset) volume — a silent
	// semantic loss, since Ledger account volumes and metadata have no scope
	// dimension. Color is modelled, so a colored write preloads its own
	// segregated bucket.
	scopedWrite := false

	for dep := range resolved.AccountsWrites {
		if dep.Scope != "" {
			scopedWrite = true

			continue
		}
		result.WriteVolumes[domain.NewVolumeKey(ledgerName, dep.Account, dep.Asset, dep.Color)] = struct{}{}
	}

	for dep := range resolved.MetaReads {
		result.ReadMetadata[domain.MetadataKey{
			AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: dep.Account},
			Key:        dep.Key,
		}] = struct{}{}
	}

	for dep := range resolved.MetaWrites {
		if dep.Scope != "" {
			scopedWrite = true

			continue
		}
		result.WriteMetadata[domain.MetadataKey{
			AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: dep.Account},
			Key:        dep.Key,
		}] = struct{}{}
	}

	// Compile after resolution, so a script resolution rejects (e.g. asset
	// scaling, a scope-qualified read) keeps its specific error. A compile
	// failure is returned bare, not as a DependencyResolutionError: it depends
	// only on the script and vars, never on state, so admission terminates it
	// as a freezable validation failure (or surfaces a panic loudly).
	compiled, compileErr := compileScript(entry, vars)
	if compileErr != nil {
		return result, compileErr
	}

	if scopedWrite {
		return result, domain.ErrScopedBalanceUnsupported
	}

	if !effects {
		return result, nil
	}

	// Compute this script's effects (net balance deltas + metadata writes) by
	// executing it against the same source. A later order in the same atomic
	// batch resolves against pre-batch storage plus these effects, mirroring the
	// FSM's sequential apply over a mutated WriteSet (EN-1406 P1-1). It runs the
	// locally compiled script on the VM — the engine the FSM uses — so the
	// predicted effects match the FSM when both see the same state.
	//
	// Effects are best-effort: a runtime failure here (insufficient funds against
	// admission-time state, overflow, …) is NOT an admission rejection. Balance
	// enforcement is the FSM's authoritative job — admission's contract is to
	// preload the right keys and bind the input checkpoints, both already done
	// above. If the script can't execute against the state visible now, it simply
	// contributes no intra-batch effects; the order is still proposed and the FSM
	// produces the definitive outcome (and the stale-inputs hash catches any
	// divergence between admission-time and apply-time state). Running the check
	// here as a hard reject would prematurely fail orders that the FSM would
	// accept once earlier same-batch or concurrent orders have moved balances.
	execResult, execErr := execCompiledScript(compiled, NewVMStore(source, force))
	if execErr != nil {
		// A recovered numscript-library panic is a "should not happen"
		// (CLAUDE.md invariant #7) and must surface loudly — exactly like the
		// SafeResolveDependencies path above and the FSM re-resolution
		// (processor_transaction_numscript.go). Only genuine runtime failures
		// (insufficient funds against admission-time state, overflow, …) stay
		// best-effort here: admission's contract is preload + input checkpoints,
		// and the FSM produces the authoritative outcome.
		if IsPanic(execErr) {
			return result, execErr
		}

		return result, nil
	}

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
	}

	if len(execResult.AccountsMetadata) > 0 {
		result.MetadataWrites = make(map[domain.MetadataKey]string, len(execResult.AccountsMetadata))
		for _, row := range execResult.AccountsMetadata {
			// The library renders metadata values to their stored string form.
			result.MetadataWrites[domain.MetadataKey{
				AccountKey: domain.AccountKey{LedgerName: ledgerName, Account: row.Account},
				Key:        row.Key,
			}] = row.Value
		}
	}

	return result, nil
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
