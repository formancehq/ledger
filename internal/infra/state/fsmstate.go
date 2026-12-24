package state

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// FSMState groups the mutable FSM-level state fields that the apply path
// writes and Recovery reads back from Pebble at boot or post-sync. It is
// held as Machine.State and is the explicit contract between the two:
// Recovery mutates r.apply.State.X; the hot path reads fsm.State.X.
//
// Fields that are conceptually "state of the FSM" live here. Capability
// objects (queryCheckpoints, sentinel, cacheSnapshotter), in-memory plumbing
// (channels, mutexes, metrics), and shared sub-trackers (Registry,
// KeyStore, SharedState, BloomFilters) remain on Machine — they are not
// recovered from Pebble at boot and have their own lifecycles.
type FSMState struct {
	// MirrorPromotion records the replicated source observation for each live
	// mirror. It is rebuilt from the existing per-ledger rows on recovery and
	// advanced only by committed MirrorSyncUpdate entries.
	MirrorPromotion map[string]mirrorPromotionState
	// Raft / apply progress.
	LastAppliedIndex     uint64
	LastAppliedTimestamp uint64
	SnapshotIndex        uint64
	// DrainState is the active or most recently released shutdown epoch. It
	// is recovered from the main store before admission can reopen after restart.
	DrainState *raftcmdpb.DrainState

	// LastIdempotencyEvictionCutoff is the monotonic high-water scan horizon
	// (wall-clock microseconds — the leader's eviction cutoff, not an HLC
	// timestamp) of every applied IdempotencyEviction. It bounds what the leader
	// has scanned, not what is provably evicted: entries beyond one tick's
	// maxEvictionBatchSize stay live below the cutoff until a later tick. The
	// preload re-injection gate reads it only to skip re-injecting an
	// already-scanned outcome; a still-live one is always in Registry.Idempotency,
	// so that skip is a no-op (see applyIdempotencyEviction).
	LastIdempotencyEvictionCutoff uint64

	// Sequence counters bumped on every apply.
	NextSequenceID        uint64
	NextAuditSequenceID   uint64
	NextLedgerID          uint32
	NextQueryCheckpointID uint64

	// Audit chain: rolling hash of the last persisted audit entry.
	LastAuditHash []byte

	// Pending work derived from durable state.
	QueryCheckpointSchedule string

	// LiveQueryCheckpointIDs is the set of query-checkpoint IDs currently live,
	// recovered by scanning the SubBucketQueryCheckpoint rows at boot and updated
	// by the create/delete handlers. The FSM reads it to enforce the policy cap
	// and reject deletes of non-live IDs deterministically, without a Pebble read
	// on the apply path.
	LiveQueryCheckpointIDs map[uint64]struct{}

	// Last cluster config applied + derived hash generator. Persisted under
	// ZoneClusterRetained so it survives restarts.
	LastClusterConfig *commonpb.ClusterConfig
	HashGenerator     processing.HashGenerator

	// CacheEpoch is the persisted cache epoch read alongside LastClusterConfig.
	// Carried in FSMState so that LoadFSMStateFromStore performs exactly one
	// cluster-state read per recovery; consumers (Registry.Cache.SetEpoch) read
	// the value from the swapped state instead of issuing a second Pebble Get.
	CacheEpoch uint64

	// ClusterPolicy is the applied Raft-replicated cluster policy. Persisted
	// under ZoneClusterRetained so it survives restarts and rides inside snapshots and
	// backups. Never nil: NewFSMState seeds the revision-0 default so the apply
	// path and the readiness gate can read it before any policy is committed.
	ClusterPolicy *commonpb.ClusterPolicy
	// CapabilityState is independently replicated and does not consume a policy revision.
	CapabilityState *commonpb.CapabilityState

	// AuditKey is the once-committed secret shared by Raft replicas and
	// restored with the audit history. Empty only before initialization.
	AuditKey string
}

// NewFSMState builds a fresh FSMState. Counters start at their canonical
// initial values; the map is allocated empty.
func NewFSMState(auditKey string) *FSMState {
	s := &FSMState{
		NextSequenceID:         1,
		NextAuditSequenceID:    1,
		NextLedgerID:           1,
		AuditKey:               auditKey,
		ClusterPolicy:          &commonpb.ClusterPolicy{},
		CapabilityState:        &commonpb.CapabilityState{},
		LiveQueryCheckpointIDs: map[uint64]struct{}{},
		MirrorPromotion:        map[string]mirrorPromotionState{},
	}
	if auditKey != "" {
		s.HashGenerator = processing.NewHashGenerator(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3, auditKey)
	}

	return s
}

// InstallAuditKey is called only after the replicated initialization has been
// staged in the same durable batch. A later proposal cannot rotate the key.
func (s *FSMState) InstallAuditKey(key []byte) {
	s.AuditKey = string(key)
	algorithm := commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3
	if s.LastClusterConfig != nil {
		algorithm = s.LastClusterConfig.GetHashAlgorithm()
	}
	s.HashGenerator = processing.NewHashGenerator(algorithm, s.AuditKey)
}

// UpdateClusterPolicy installs policy as the applied cluster policy. Revision
// monotonicity is enforced by the caller (the FSM apply path) before this runs.
func (s *FSMState) UpdateClusterPolicy(policy *commonpb.ClusterPolicy) {
	s.ClusterPolicy = policy
}

// AdvanceHLC enforces Hybrid Logical Clock monotonicity over LastAppliedTimestamp.
// If proposalDate is strictly ahead of the current clock, it is adopted as-is;
// otherwise the clock is incremented by one tick so the returned value is
// strictly greater than the previous one. Returns the effective timestamp.
func (s *FSMState) AdvanceHLC(proposalDate uint64) uint64 {
	if proposalDate > s.LastAppliedTimestamp {
		s.LastAppliedTimestamp = proposalDate
	} else {
		s.LastAppliedTimestamp++
	}

	return s.LastAppliedTimestamp
}

// UpdateClusterConfig installs cfg as the current cluster config and, if the
// hash algorithm changed, rebuilds HashGenerator so future audit-chain hashes
// use the new algorithm. Centralising the rule here guarantees that no call
// site can swap LastClusterConfig without re-deriving HashGenerator.
func (s *FSMState) UpdateClusterConfig(cfg *commonpb.ClusterConfig) {
	if s.HashGenerator != nil && cfg.GetHashAlgorithm() != s.HashGenerator.Algorithm() {
		s.HashGenerator = processing.NewHashGenerator(cfg.GetHashAlgorithm(), s.AuditKey)
	}

	s.LastClusterConfig = cfg
}

// AppendAuditEntry commits a new audit-chain entry: the caller-computed hash
// becomes LastAuditHash and the sequence counter advances by one. Returns the
// sequence number the entry should carry (the value before the bump). Tying
// the hash and the sequence to a single method prevents call sites from
// advancing one without the other.
func (s *FSMState) AppendAuditEntry(hash []byte) (uint64, *domain.ErrSequenceExhausted) {
	sequence := s.NextAuditSequenceID
	next, exhausted := domain.CheckedNextSequence(sequence, domain.SequenceCounterAudit)
	if exhausted != nil {
		return 0, exhausted
	}

	s.LastAuditHash = hash
	s.NextAuditSequenceID = next

	return sequence, nil
}

// LoadFSMStateFromStore reads every FSM-level field that lives in FSMState
// from the main Pebble store, returning a fully-hydrated value ready to be
// swapped into a Machine via Machine.RestoreState. Sub-trackers (
// Registry.Reversions, KeyStore, SharedState, Registry.Cache settings,
// Registry.Idempotency) are out of scope — they have their own lifecycles
// and are reset separately by the caller.
//
// SnapshotIndex is in-memory only and NOT loaded here: the caller (Recovery
// at boot, Synchronizer at install-snapshot) carries the right value across
// the swap. The audit key is read from the committed store, never from local
// cluster configuration.
//
// Used by Recovery.RecoverState (boot and post-follower-sync) so the load
// is atomic: any error returns before the Machine is touched, leaving the
// current state intact instead of half-written.
func LoadFSMStateFromStore(reader dal.RecoveryReader, handle *dal.ReadHandle) (*FSMState, error) {
	s := NewFSMState("")

	lastAppliedIndex, err := query.ReadLastAppliedIndex(reader)
	if err != nil {
		return nil, fmt.Errorf("reading last applied index: %w", err)
	}

	s.LastAppliedIndex = lastAppliedIndex
	drainState, err := query.ReadDrainState(reader)
	if err != nil {
		return nil, fmt.Errorf("reading drain state: %w", err)
	}
	s.DrainState = drainState

	lastSeq, err := query.ReadLastSequence(handle)
	if err != nil {
		return nil, fmt.Errorf("reading last sequence: %w", err)
	}

	if lastSeq > 0 {
		next, exhausted := domain.CheckedNextSequence(lastSeq, domain.SequenceCounterLog)
		if exhausted != nil {
			return nil, fmt.Errorf("recovering next log sequence: %w", exhausted)
		}

		s.NextSequenceID = next
	}

	lastAuditEntry, err := query.ReadLastAuditEntry(handle)
	if err != nil {
		return nil, fmt.Errorf("reading last audit entry: %w", err)
	}

	if lastAuditEntry != nil {
		next, exhausted := domain.CheckedNextSequence(lastAuditEntry.GetSequence(), domain.SequenceCounterAudit)
		if exhausted != nil {
			return nil, fmt.Errorf("recovering next audit sequence: %w", exhausted)
		}

		s.LastAuditHash = lastAuditEntry.GetHash()
		s.NextAuditSequenceID = next
	}

	key, err := query.ReadAuditKey(reader)
	if err != nil {
		return nil, fmt.Errorf("reading audit key: %w", err)
	}
	if key == nil && lastAuditEntry != nil {
		return nil, errors.New("audit key missing while history exists")
	}
	if key != nil {
		s.InstallAuditKey(key)
	}
	if lastAuditEntry != nil {
		if err := verifyAuditKeyAgainstGenesis(handle, s.AuditKey); err != nil {
			return nil, fmt.Errorf("audit key does not verify genesis: %w", err)
		}
	}

	nextQCPID, err := query.ReadNextQueryCheckpointID(reader)
	if err != nil {
		return nil, fmt.Errorf("reading next query checkpoint ID: %w", err)
	}

	s.NextQueryCheckpointID = nextQCPID

	liveCheckpoints, err := query.ReadLiveQueryCheckpointIDs(handle)
	if err != nil {
		return nil, fmt.Errorf("reading live query checkpoint IDs: %w", err)
	}

	s.LiveQueryCheckpointIDs = liveCheckpoints

	qcpSchedule, err := query.ReadQueryCheckpointSchedule(reader)
	if err != nil {
		return nil, fmt.Errorf("reading query checkpoint schedule: %w", err)
	}

	s.QueryCheckpointSchedule = qcpSchedule

	lastAppliedTimestamp, err := query.ReadLastAppliedTimestamp(reader)
	if err != nil {
		return nil, fmt.Errorf("reading last applied timestamp: %w", err)
	}

	s.LastAppliedTimestamp = lastAppliedTimestamp

	lastIdempotencyEvictionCutoff, err := query.ReadLastIdempotencyEvictionCutoff(reader)
	if err != nil {
		return nil, fmt.Errorf("reading last idempotency eviction cutoff: %w", err)
	}

	s.LastIdempotencyEvictionCutoff = lastIdempotencyEvictionCutoff

	nextLedgerID, err := query.ReadNextLedgerID(reader)
	if err != nil {
		return nil, fmt.Errorf("reading next ledger ID: %w", err)
	}

	s.NextLedgerID = nextLedgerID

	clusterState, err := query.ReadClusterState(reader)
	if err != nil {
		return nil, fmt.Errorf("reading cluster state: %w", err)
	}

	if clusterState != nil {
		s.LastClusterConfig = clusterState.GetConfig()
		if s.HashGenerator != nil {
			s.HashGenerator = processing.NewHashGenerator(clusterState.GetConfig().GetHashAlgorithm(), s.AuditKey)
		}
		s.CacheEpoch = clusterState.GetCacheEpoch()
	}

	clusterPolicy, err := query.ReadClusterPolicy(reader)
	if err != nil {
		return nil, fmt.Errorf("reading cluster policy: %w", err)
	}

	if clusterPolicy != nil {
		s.ClusterPolicy = clusterPolicy
	}
	capabilityState, err := query.ReadCapabilityState(reader)
	if err != nil {
		return nil, fmt.Errorf("reading capability state: %w", err)
	}
	if capabilityState != nil {
		s.CapabilityState = capabilityState
	}
	mirrors, err := query.ReadMirrorLedgers(context.Background(), handle)
	if err != nil {
		return nil, fmt.Errorf("reading mirror ledgers for FSM state: %w", err)
	}
	for _, mirror := range mirrors {
		name := mirror.GetName()
		head, err := query.ReadMirrorSourceHead(handle, name)
		if err != nil {
			return nil, fmt.Errorf("reading mirror source head for %q: %w", name, err)
		}
		status, err := query.ReadMirrorStatus(handle, name)
		if err != nil {
			return nil, fmt.Errorf("reading mirror sync status for %q: %w", name, err)
		}
		s.MirrorPromotion[name] = mirrorPromotionState{Head: head, SyncError: status != nil}
	}

	return s, nil
}

type mirrorPromotionState struct {
	Head      uint64
	SyncError bool
}

// verifyAuditKeyAgainstGenesis checks the committed root of the chain at
// recovery without replaying the whole history. It rejects a replaced key
// before the node can append under a different secret. Full-history integrity
// remains the checker's job.
func verifyAuditKeyAgainstGenesis(handle *dal.ReadHandle, auditKey string) error {
	entry, err := query.ReadAuditEntry(context.Background(), handle, 1)
	if err != nil {
		return fmt.Errorf("reading first audit entry: %w", err)
	}
	logs := query.NewAuditLogReader(handle)
	defer func() { _ = logs.Close() }()
	if err := logs.Verify(context.Background(), entry); err != nil {
		return fmt.Errorf("verifying first audit effects: %w", err)
	}
	items, err := query.ReadAuditItems(context.Background(), handle, 1)
	if err != nil {
		return fmt.Errorf("reading first audit items: %w", err)
	}
	if len(items) != int(entry.GetOrderCount()) {
		return fmt.Errorf("first audit entry has %d items, expected %d", len(items), entry.GetOrderCount())
	}
	header, err := BuildHashedHeaderPayload(entry)
	if err != nil {
		return fmt.Errorf("building first audit header: %w", err)
	}
	parts := make([][]byte, 0, 1+len(items))
	parts = append(parts, header)
	for _, item := range items {
		parts = append(parts, BuildPerItemPayload(item))
	}
	gen := processing.NewHashGenerator(commonpb.HashAlgorithm(entry.GetHashVersion()), auditKey) // #nosec G115 -- The persisted hash version represents a small HashAlgorithm enum value.
	_, computed := gen.Compute(nil, nil, parts)
	if !bytes.Equal(computed, entry.GetHash()) {
		return errors.New("first audit hash mismatch")
	}

	return nil
}
