package state

import (
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Recovery owns the Pebble read capability used to hydrate / re-hydrate a
// Machine from the main store (boot, post-follower-sync, leadership-acquired
// dispatch). It is the only type in this package that retains a
// dal.RecoveryReader, so the hot-path Machine receiver has no field or method
// through which it can read Pebble.
//
// The bodies of RecoverState / RestoreCacheFromStore live here rather than
// as private methods on Machine: the code is colocated with the capability
// it uses, and a future contributor reading machine.go won't find any read
// primitive to pull from.
type Recovery struct {
	apply            *Machine
	reader           dal.RecoveryReader
	onStateRecovered func(*FSMState) error
}

// RecoveryOption customizes the post-recovery hooks without coupling the
// state package to any of its runtime consumers.
type RecoveryOption func(*Recovery)

// WithStateRecovered registers a hook invoked after the FSM and its
// in-memory trackers have been rebuilt. Runtime consumers use this to
// republish derived state (for example, the membership capability gate) after
// boot or snapshot recovery.
func WithStateRecovered(hook func(*FSMState) error) RecoveryOption {
	return func(recovery *Recovery) {
		recovery.onStateRecovered = hook
	}
}

// NewRecovery wires a Recovery onto an existing Machine. The reader is held
// only on the Recovery, never on the Machine.
func NewRecovery(apply *Machine, reader dal.RecoveryReader, opts ...RecoveryOption) *Recovery {
	recovery := &Recovery{apply: apply, reader: reader}
	for _, opt := range opts {
		opt(recovery)
	}

	return recovery
}

// RecoverState rebuilds the Machine from the Pebble data store, in three
// visible phases:
//
//  1. Load: read every FSMState field into a fresh struct via
//     LoadFSMStateFromStore. Any failure returns before the Machine is
//     mutated — the previous state stays intact.
//  2. Swap: atomically install the loaded state into the Machine via
//     RestoreState, preserving SnapshotIndex (in-memory only, carried from
//     the previous value — set by InstallSnapshot on followers, zero at
//     boot).
//  3. Reset sub-trackers: Registry.Reversions, KeyStore,
//     SharedState, Registry.Cache settings, Registry.Idempotency. These
//     are not part of FSMState; they are reset from the same handle so the
//     Machine ends up coherent.
//
// Called on restart and after follower sync (Synchronizer.SynchronizeWithLeader).
func (r *Recovery) RecoverState() error {
	// Create a ReadHandle for functions that need iterator access (PebbleReader).
	// Get-only calls use r.reader directly (PebbleGetter).
	handle, err := r.reader.NewDirectReadHandle()
	if err != nil {
		return fmt.Errorf("creating read handle for recovery: %w", err)
	}

	defer func() { _ = handle.Close() }()

	// Phase 1: load a fresh FSMState in its entirety. Any error returns
	// before we touch the Machine.
	newState, err := LoadFSMStateFromStore(r.reader, handle)
	if err != nil {
		return err
	}
	if capabilities.UnifiedClusterConfigActive(newState.ClusterPolicy) {
		committed := newState.ClusterPolicy.TechnicalConfig()
		if committed == nil || newState.LastClusterConfig == nil || !committed.EqualVT(newState.LastClusterConfig) {
			return errors.New("recovering unified cluster configuration: policy and derived cluster state disagree")
		}
	}

	// SnapshotIndex is in-memory only and must survive the swap (set by
	// InstallSnapshot on follower sync; zero at fresh boot).
	newState.SnapshotIndex = r.apply.State.SnapshotIndex

	// Phase 2: atomic swap.
	r.apply.RestoreState(newState)
	// The checkpoint may come from a node with different local flags or Bloom
	// dimensions. Install the committed shape before cache restore and WAL replay.
	if r.apply.BloomFilters != nil {
		r.apply.BloomFilters.Rebuild(newState.LastClusterConfig)
	}

	// Route through publishApplied rather than a bare Store: RecoverState also
	// runs at runtime (SynchronizeWithLeader), where a silent advance of
	// lastPersistedIndex would strand any blocked WaitForApplied caller — the
	// lost-wakeup shape of #327.
	r.apply.publishApplied(newState.LastAppliedIndex)

	// Phase 3: rebuild sub-trackers (not part of FSMState).
	reversions, malformedReversions, err := query.ReadReversions(handle)
	if err != nil {
		return fmt.Errorf("recovering reversions: %w", err)
	}

	// Only SaveReversionWord produces these rows, so a malformed one means
	// corruption or tampering. Boot proceeds on the decodable words — the
	// checker reports malformed rows as integrity events — but never silently.
	for _, m := range malformedReversions {
		r.apply.logger.Errorf("malformed reversion row at key %x skipped during recovery: %s", m.Key, m.Reason)
	}

	r.apply.Registry.Reversions = reversions

	if r.apply.keyStore != nil {
		r.apply.keyStore.Reset()

		signingKeys, malformedSigningKeys, err := query.ReadSigningKeys(handle)
		if err != nil {
			return fmt.Errorf("loading signing keys: %w", err)
		}

		// Both signing-key writers produce complete rows, so a malformed one
		// means corruption or tampering. Boot
		// proceeds on the decodable keys — the checker reports malformed rows as
		// integrity events — but never silently: a dropped key stops authorizing
		// requests signed with it.
		for _, m := range malformedSigningKeys {
			r.apply.logger.Errorf("malformed signing key row %q at key %x skipped during recovery (value %d bytes): %s",
				m.KeyID, m.Key, m.ValueLength, m.Reason)
		}

		// Recorded on the key store, not just logged: if EVERY row was malformed
		// the store ends up with no usable key, which is indistinguishable from a
		// fresh cluster by HasKeys alone — and admission opens the unsigned
		// RegisterSigningKey bootstrap exception on exactly that condition. Whoever
		// corrupted the rows could then register their own key unsigned and, because
		// that registration goes through the normal path, have it AUDITED: the
		// checker would see a legitimately chain-bound key and flag only the corrupt
		// row it replaced. Marking the store keeps the gate shut.
		r.apply.keyStore.MarkUndecodableRows(len(malformedSigningKeys))

		for keyID, entry := range signingKeys {
			r.apply.keyStore.AddKey(keyID, keystore.PublicKey{
				Algorithm: entry.Algorithm,
				Bytes:     entry.PublicKey,
			}, entry.ParentKeyID)
		}
	}

	r.apply.sharedState.Reset()

	requireSig, err := query.ReadSigningConfig(r.reader)
	if err != nil {
		return fmt.Errorf("loading signing config: %w", err)
	}

	r.apply.sharedState.SetRequireSignatures(requireSig)

	maintenanceMode, err := query.ReadMaintenanceMode(r.reader)
	if err != nil {
		return fmt.Errorf("loading maintenance mode: %w", err)
	}

	r.apply.sharedState.SetMaintenanceMode(maintenanceMode)
	if newState.DrainState != nil {
		if newState.DrainState.GetReleasedIndex() != 0 {
			r.apply.sharedState.SetDrainReleased(newState.DrainState.GetReleasedIndex())
		} else {
			r.apply.sharedState.SetDrain(newState.DrainState.GetEpoch(), newState.DrainState.GetIndex())
		}
	}

	if newState.LastClusterConfig != nil {
		r.apply.Registry.Cache.SetGenerationThreshold(newState.LastClusterConfig.GetRotationThreshold())
		// Epoch is never 0 in the running cache (cache.New initializes it to 1).
		// Persisted clusterState from before that change may still carry 0 —
		// bump it up so the staleness check never sees a zero live epoch (#302).
		persistedEpoch := newState.CacheEpoch
		if persistedEpoch == 0 {
			persistedEpoch = 1
		}

		r.apply.Registry.Cache.SetEpoch(persistedEpoch)
	}

	// Rebuild the idempotency bridge from Pebble. Without this, a node that
	// restarts loses every idempotency key whose surrounding proposal already
	// landed in Pebble — replays would then be accepted as new work until the
	// in-memory bridge naturally refilled. See issue #300.
	r.apply.Registry.Idempotency.Reset()

	if err := r.apply.Registry.Idempotency.RestoreFromStore(handle); err != nil {
		return fmt.Errorf("recovering idempotency bridge: %w", err)
	}

	r.apply.logger.WithFields(map[string]any{
		"nextSequenceID":        newState.NextSequenceID,
		"nextAuditSequenceID":   newState.NextAuditSequenceID,
		"nextQueryCheckpointID": newState.NextQueryCheckpointID,
		"hasAuditHash":          len(newState.LastAuditHash) > 0,
		"reversionLedgers":      len(reversions),
	}).Infof("Recovered FSM state from store")

	if r.onStateRecovered != nil {
		if err := r.onStateRecovered(newState); err != nil {
			return fmt.Errorf("publishing derived state after recovery: %w", err)
		}
	}

	return nil
}

// RestoreCacheFromStore re-hydrates the in-memory cache from the 0xFF zone in
// Pebble. The cache snapshotter holds its own read capability scoped to
// restore.
func (r *Recovery) RestoreCacheFromStore() error {
	if err := r.apply.cacheSnapshotter.RestoreFromStore(r.reader); err != nil {
		return err
	}

	if r.apply.sentinelMode {
		r.apply.cacheSnapshotter.verifyCacheRestoreCoherence()
	}

	return nil
}

// ResumeBackgroundTasks reopens background work after follower checkpoint
// replacement. Recovery supplies the reader required by any Bloom population
// that RestoreCacheFromStore deferred while the snapshotter was paused.
func (r *Recovery) ResumeBackgroundTasks() {
	r.apply.cacheSnapshotter.Resume(r.reader)
}

// DispatchBloomRebuilds consumes the Machine's bloom-rebuild signal channel
// and triggers an async bloom populate using Recovery's reader. The Machine
// hot path emits on the channel when a cluster-config change requires a
// rebuild; it does not invoke StartAsyncBloomPopulate directly because it
// does not hold a Pebble reader.
//
// Returns when stop is closed; intended to be run as a goroutine by the
// bootstrap lifecycle (similar to other background dispatchers).
func (r *Recovery) DispatchBloomRebuilds(stop <-chan struct{}) {
	ch := r.apply.BloomRebuildCh()
	for {
		select {
		case <-stop:
			return
		case reason, ok := <-ch:
			if !ok {
				return
			}

			r.apply.cacheSnapshotter.StartAsyncBloomPopulate(r.reader, reason)
		}
	}
}
