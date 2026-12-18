package state

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// signingKeyUpdate represents a pending signing key change to be applied during Merge.
type signingKeyUpdate struct {
	keyID       string
	algorithm   signaturepb.Algorithm
	publicKey   []byte // nil for removals
	parentKeyID string
	remove      bool
}

// signingConfigUpdate represents a pending require-signatures change.
type signingConfigUpdate struct {
	requireSignatures bool
}

// maintenanceModeUpdate represents a pending maintenance mode change.
type maintenanceModeUpdate struct {
	enabled bool
}

// clusterPolicyUpdate represents a pending cluster-policy change.
type clusterPolicyUpdate struct {
	policy *commonpb.ClusterPolicy
}

type WriteSet struct {
	fsm                 *Machine
	attrs               *attributes.Attributes
	Date                *commonpb.Timestamp
	NextSequenceID      uint64
	NextAuditSequenceID uint64
	// LastAuditHash is the audit chain head as this proposal began — the
	// predecessor of the entry this proposal writes.
	LastAuditHash         []byte
	NextLedgerID          uint32
	NextQueryCheckpointID uint64

	Derived                       *DerivedRegistry
	pendingSigningKeyUpdates      []signingKeyUpdate
	pendingSigningConfigUpdate    *signingConfigUpdate
	pendingMaintenanceModeUpdate  *maintenanceModeUpdate
	pendingClusterPolicyUpdate    *clusterPolicyUpdate
	pendingCapabilityStateUpdate  *commonpb.CapabilityState
	queryCheckpointScheduleUpdate *string
	sinkConfigChanged             bool

	// pendingMirrorSyncs queues mirror source-head / status writes
	// produced by applyMirrorSyncUpdate. The ingestion position is not
	// among them — since EN-1513 it lives solely in
	// LedgerBoundaries.last_mirror_v2_log_id. They are drained into
	// the Pebble batch by Merge, which only runs when ProcessOrders +
	// ValidateTransientVolumes succeed — so a business-rejected order
	// in the same proposal as a mirror-sync TU never reports progress
	// for a batch that never applied (mirror worker bundles ingest
	// orders + the TU in a single proposal; without this gate it would
	// commit via the failure audit batch path and the ledger would
	// report a source head and a cleared error the batch never earned).
	pendingMirrorSyncs []MirrorSyncWrite

	// deletedLedgers holds ledger names scheduled for data cleanup during Merge.
	deletedLedgers []string

	// allVolumeUpdates holds the pre-purge logical updates — kept + purged +
	// transient — for the delta/posting cross-check, which needs the purged
	// ephemeral entries and the transient ones too. Keep in step with
	// AllVolumeUpdates and the sentinel section of deterministic-fsm.md.
	allVolumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]

	// keptVolumeUpdates excludes ephemeral purged entries (for post-commit Pebble verification).
	keptVolumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]

	// purgedVolumeKeys holds keys of volumes removed by ephemeral purge.
	// Used to exclude these from cross-entry post-commit verification.
	purgedVolumeKeys []domain.VolumeKey

	// transientVolumes holds unique transient (account, asset) volumes per
	// ledger, populated during Merge for inclusion in the AppliedProposal
	// entry. The asset dimension is preserved so a multi-asset account is
	// correctly described when only some of its assets are transient.
	transientVolumes map[string][]*commonpb.TouchedVolume

	// gatedLedgerTypes holds the account types ValidateTransientVolumes
	// resolved through the gated Scope, keyed by ledger name. partitionVolumes
	// consumes it at Merge time so volume classification is driven by
	// proposal-declared, coverage-gated data instead of a raw parent-cache
	// read (invariant #9).
	//
	// Both consumers walk the same key set: DirtyValues() returns the very map
	// Derived.Volumes.Merge() drains into volumeUpdates, and the only four
	// volume writers (processor_posting.go, processor_transaction_numscript.go)
	// live on the order path, which always runs ValidateTransientVolumes first
	// (machine.go:1539 before machine.go:1568). A technical-only proposal has
	// no orders, hence no volume updates, so the absence of an entry at Merge
	// time is impossible by design rather than an expected miss.
	gatedLedgerTypes     map[string]gatedLedgerType
	incarnationsEnabled  bool
	closedAccounts       []accountClosure
	ephemeral            *ephemeralIncarnations
	futureEphemeralTypes map[string][]accounttype.CompiledType
	volumeChartLedger    string
	volumeChart          []accounttype.CompiledType
	volumeCandidates     map[domain.AccountKey]bool

	// firstUsages holds, per account written by this proposal's logs, the
	// earliest effective date of those writes (domain.VisitAccountWrites).
	firstUsages map[domain.AccountKey]*commonpb.Timestamp

	// purgedByLog[i] is the deduplicated list of (account, asset) volumes
	// drained to zero (had a prior non-zero balance, now zero and evicted
	// from Pebble) by the log produced by order i. DISJOINT from
	// newKeptByLog and ephemeralByLog. Injected into each
	// LedgerLog.purged_volumes before AppendLogs.
	purgedByLog [][]*commonpb.TouchedVolume

	// newKeptByLog[i] is the deduplicated list of (account, asset) volumes
	// whose persistent entry was newly created by order i AND survived
	// past commit. DISJOINT from purgedByLog and ephemeralByLog. Injected
	// into each LedgerLog.new_kept_volumes before AppendLogs. Feeds the
	// usagebuilder's VolumeCount projection.
	newKeptByLog [][]*commonpb.TouchedVolume

	// ephemeralByLog[i] is the deduplicated list of (account, asset)
	// volumes that were both newly created AND purged by order i — pure
	// ephemeral. DISJOINT from purgedByLog and newKeptByLog. Injected
	// into each LedgerLog.ephemeral_volumes before AppendLogs. Consumed
	// by the index builder (skip acct->tx mappings) alongside
	// purgedByLog; contributes 0 to VolumeCount.
	ephemeralByLog [][]*commonpb.TouchedVolume

	// bloomUpdates collects canonical keys per attribute type during Merge
	// for bloom filter updates before batch.Commit().
	bloomUpdates bloom.BloomUpdates

	// Pending query checkpoint changes for Merge.
	pendingQueryCheckpointSaves   []*raftcmdpb.QueryCheckpointState
	pendingQueryCheckpointDeletes []uint64

	// mirrorConfigChanged is true when a processor emitted a mirror-config
	// change (CreateLedger Mirror or PromoteLedger). Read by applyProposal
	// to populate ApplyResult.MirrorConfigChanged in O(1) instead of by
	// walking proposal.GetBatch().GetOrders().
	mirrorConfigChanged bool

	// queryCheckpointCreated is the single creation trigger for this proposal
	// (zero when none). Absorb sets it from the CreatedQueryCheckpoint log.
	queryCheckpointCreated uint64

	// Per-kind accessors — instantiated once at NewWriteSet and reused
	// across proposals. The Derived stores they wrap are reset between
	// proposals but the accessor pointers stay valid. Volumes wraps the
	// raw store in a recorderAccessor: every Put records the touched key
	// under the current slot (set via BeginOrder) so Merge can compute
	// the per-log subset of purged ephemeral accounts (purgedByLog).
	ledgers               *rawAccessor[domain.LedgerKey, *commonpb.LedgerInfo, commonpb.LedgerInfoReader]
	boundaries            *rawAccessor[domain.LedgerKey, *raftcmdpb.LedgerBoundaries, raftcmdpb.LedgerBoundariesReader]
	volumes               *recorderAccessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]
	accountMetadata       *recorderAccessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader]
	ledgerMetadata        *rawAccessor[domain.LedgerMetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader]
	transactionReferences *rawAccessor[domain.TransactionReferenceKey, *commonpb.TransactionReferenceValue, commonpb.TransactionReferenceValueReader]
	transactionStates     *rawAccessor[domain.TransactionKey, *commonpb.TransactionState, commonpb.TransactionStateReader]
	preparedQueries       *rawAccessor[domain.PreparedQueryKey, *commonpb.PreparedQuery, commonpb.PreparedQueryReader]
	indexes               *rawAccessor[domain.IndexKey, *commonpb.Index, commonpb.IndexReader]
}

// MirrorSyncWrite captures one queued mirror-sync update. applyMirrorSyncUpdate
// builds it from a TechnicalUpdate_MirrorSync; Merge drains the queue into
// the Pebble batch via SetMirrorSourceHead / SetMirrorStatus /
// clearMirrorStatus. A zero-valued SourceLogCount means "no write" for that
// field (matches the proto convention used by MirrorSyncUpdate).
//
// There is deliberately no ingestion cursor here: the applied position lives
// solely in LedgerBoundaries.last_mirror_v2_log_id (EN-1513).
type MirrorSyncWrite struct {
	LedgerName     string
	SourceLogCount uint64
	ClearError     bool
	Error          *commonpb.MirrorSyncError
}

// QueueMirrorSync enqueues a mirror-sync write so it lands in Pebble only if
// the proposal's orders + transient-volume validation succeed (Merge is the
// commit gate). See pendingMirrorSyncs for context.
func (b *WriteSet) QueueMirrorSync(w MirrorSyncWrite) {
	b.pendingMirrorSyncs = append(b.pendingMirrorSyncs, w)
}

type mergeDirtyWord struct {
	ledgerName string
	wordIndex  uint64
}

// mergeDrained holds the overlay output until every zone has been flushed.
// Keeping one snapshot makes overlay dependencies and write order explicit.
type mergeDrained struct {
	ledgerUpdates             []attributes.Update[domain.LedgerKey, *commonpb.LedgerInfo]
	ledgerDeletions           []attributes.Deletion[domain.LedgerKey]
	volumeUpdates             []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	partResult                volumePartitionResult
	metadataUpdates           []attributes.Update[domain.MetadataKey, *commonpb.MetadataValue]
	metadataDeletions         []attributes.Deletion[domain.MetadataKey]
	referenceUpdates          []attributes.Update[domain.TransactionReferenceKey, *commonpb.TransactionReferenceValue]
	referenceDeletions        []attributes.Deletion[domain.TransactionReferenceKey]
	boundaryUpdates           []attributes.Update[domain.LedgerKey, *raftcmdpb.LedgerBoundaries]
	boundaryDeletions         []attributes.Deletion[domain.LedgerKey]
	transactionUpdates        []attributes.Update[domain.TransactionKey, *commonpb.TransactionState]
	transactionDeletions      []attributes.Deletion[domain.TransactionKey]
	ledgerMetadataUpdates     []attributes.Update[domain.LedgerMetadataKey, *commonpb.MetadataValue]
	ledgerMetadataDeletions   []attributes.Deletion[domain.LedgerMetadataKey]
	sinkConfigUpdates         []attributes.Update[domain.SinkConfigKey, *commonpb.SinkConfig]
	sinkConfigDeletions       []attributes.Deletion[domain.SinkConfigKey]
	numscriptVersionUpdates   []attributes.Update[domain.NumscriptVersionKey, *commonpb.NumscriptVersionValue]
	numscriptVersionDeletions []attributes.Deletion[domain.NumscriptVersionKey]
	numscriptContentUpdates   []attributes.Update[domain.NumscriptEntryKey, *commonpb.NumscriptInfo]
	numscriptContentDeletions []attributes.Deletion[domain.NumscriptEntryKey]
	preparedQueryUpdates      []attributes.Update[domain.PreparedQueryKey, *commonpb.PreparedQuery]
	preparedQueryDeletions    []attributes.Deletion[domain.PreparedQueryKey]
	indexUpdates              []attributes.Update[domain.IndexKey, *commonpb.Index]
	incarnationUpdates        []attributes.Update[domain.AccountKey, *commonpb.AccountIncarnation]
	incarnationDeletions      []attributes.Deletion[domain.AccountKey]
	indexDeletions            []attributes.Deletion[domain.IndexKey]
}

// Merge drains the WriteSet's accumulated overlay into the Pebble batch and
// applies the side effects of the proposal. `logsOrRefs` is the per-order
// output of processor.ProcessOrders (one entry per order: either a freshly
// created log or a reference back to an idempotency-matched prior log).
// Merge filters out the ReferenceSequence entries, injects the per-log
// purged_volumes subset (see purgedByLog), and writes the resulting logs to
// Pebble via AppendLogs. Pass nil when the proposal produced no orders
// (technical-only path).
//
// Merge is structured in four phases so Pebble keys are written in
// monotonically increasing order, keeping the memtable skiplist on its fast
// path and improving SST layout on flush. The phases are:
//
//  1. Overlay drain (no Pebble writes) — call derived.Merge() on each
//     DerivedKeyStore in its established order; partition volumes after
//     draining the volume overlay.
//  2. Cross-zone in-memory side effects — invariant checks, transient volume
//     collection, in-memory bitset mutation (SetReverted), purged-by-log
//     computation and per-log PurgedVolumes injection.
//  3. Pebble flush in zone+sub-prefix monotone order:
//     ZoneAttributes (0x01) + ZoneCache (0x02), sub-prefix monotone:
//     SubAttrVolume (01) → Metadata (02) → Transaction (03) → Ledger (04)
//     → Boundary (05) → Reference (06) → LedgerMetadata (07) → SinkConfig
//     (08) → NumscriptVersion (09) → NumscriptContent (0A) → PreparedQuery
//     (0B) → Index (0C). Cache writes are emitted paired with the attribute writes via
//     mergeSimpleWithCache so the marshaled value bytes are shared.
//     ZonePerLedger (0x03): SubPLReversions (01) → MirrorSourceHead (04) →
//     MirrorStatus (06). Sub-prefix 05 is reserved and unused (EN-1513).
//     ZoneHistory (0x04): SubHistoryLog (01) via AppendLogs. SubHistoryAudit (02),
//     AuditItem (03) and AppliedProposal (04) are written by applyProposal
//     after Merge returns, preserving the global History ordering.
//     ZoneIdempotency (0x05).
//     ZoneGlobal (0x06): LedgerInfo (03) → SigningKey (04) → SigningConfig
//     (05) → MaintenanceMode (09) → ClusterPolicy (13) →
//     QueryCheckpoint (0A) → NextQueryCheckpointID (0B) →
//     QueryCheckpointSchedule (0D) → NextLedgerID (10).
//     ClusterPolicy's existing placement is a sub-prefix back-step; it is
//     retained here to preserve its in-memory mutation timing.
//  4. Deleted-ledger range deletes and in-memory FSM state finalisation —
//     deletedLedgers use DeleteRange (range tombstones live in a
//     separate skiplist and do not affect point-write monotonicity).
//
// New write sites must follow the relevant zone and sub-prefix. Route a new
// write through its zone helper rather than appending it after finalization.
func (b *WriteSet) Merge(batch *dal.WriteSession, logsOrRefs []*raftcmdpb.CreatedLogOrReference) error {
	// A generation byte is shared by every attribute/cache flush in this batch.
	genByte := byte(b.fsm.Registry.Cache.CurrentGeneration() % 2)
	d, err := b.drainDerived()
	if err != nil {
		return err
	}
	dirtyWords, createdLogs, err := b.prepareMerge(d, logsOrRefs)
	if err != nil {
		return err
	}
	purgedAccounts := make(map[domain.AccountKey]struct{}, len(b.closedAccounts))
	for _, account := range b.closedAccounts {
		if _, purged := purgedAccounts[account.AccountKey]; purged {
			continue
		}
		purgedAccounts[account.AccountKey] = struct{}{}
		if err := deleteAccountCurrentAttributes(batch, account.AccountKey); err != nil {
			return fmt.Errorf("purging ephemeral account %q: %w", account.Account, err)
		}
	}
	if err := b.flushAttributes(batch, genByte, d); err != nil {
		return err
	}
	if err := b.flushPerLedger(batch, dirtyWords); err != nil {
		return err
	}
	// History logs precede the later history rows written by applyProposal.
	if err := AppendLogs(batch, createdLogs); err != nil {
		return fmt.Errorf("failed appending pending logs: %w", err)
	}
	if err := b.Derived.Idempotency.Merge(batch); err != nil {
		return fmt.Errorf("failed to merge idempotency keys: %w", err)
	}
	if err := b.flushGlobal(batch, d); err != nil {
		return err
	}

	return b.finalizeMerge(batch)
}

// drainDerived merges overlays in their existing dependency order; it writes no Pebble keys.
func (b *WriteSet) drainDerived() (d mergeDrained, err error) {
	d.ledgerUpdates, d.ledgerDeletions, err = b.Derived.Ledgers.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge ledgers: %w", err)
	}

	if b.ephemeral != nil {
		for key := range b.Derived.Volumes.DirtyDeletions() {
			if b.ephemeral.accounts[key.AccountKey] != nil {
				delete(b.Derived.Volumes.DirtyDeletions(), key)
			}
		}
	}
	d.volumeUpdates, _, err = b.Derived.Volumes.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge volumes: %w", err)
	}
	// Partition volumes by persistence mode: normal (kept), ephemeral (purged), transient (skipped).
	d.partResult, err = b.partitionVolumes(d.volumeUpdates)
	if err != nil {
		return d, fmt.Errorf("partitioning volumes: %w", err)
	}
	if b.ephemeral != nil {
		for _, update := range b.ephemeral.purged {
			if _, _, err := b.fsm.Registry.Volumes.KeyStore().PutWithID(update.CanonicalKey, attributes.IDWithTag{ID: update.ID, Tag: update.Tag}, update.New); err != nil {
				return d, err
			}
			d.partResult.purged = append(d.partResult.purged, update)
		}
	}
	if b.incarnationsEnabled {
		part := b.ordinaryPartition(d.partResult)
		if err := b.adjustIncarnationVolumeCounts(part); err != nil {
			return d, fmt.Errorf("adjusting account incarnation volume counts: %w", err)
		}
	}
	if len(b.closedAccounts) > 0 {
		closed := make(map[domain.AccountKey]struct{}, len(b.closedAccounts))
		for _, account := range b.closedAccounts {
			closed[account.AccountKey] = struct{}{}
		}
		// The account range tombstone below removes both old and newly staged
		// primary metadata. Do not merge new metadata under the absent
		// incarnation's canonical cache identity: that would revive it on a
		// later re-fund.
		for key := range b.Derived.AccountMetadata.DirtyValues() {
			if _, ok := closed[key.AccountKey]; ok && !b.tracksEphemeral(key.AccountKey) {
				delete(b.Derived.AccountMetadata.DirtyValues(), key)
			}
		}
		for key := range b.Derived.AccountMetadata.DirtyDeletions() {
			if _, ok := closed[key.AccountKey]; ok && !b.tracksEphemeral(key.AccountKey) {
				delete(b.Derived.AccountMetadata.DirtyDeletions(), key)
			}
		}
	}
	d.incarnationUpdates, d.incarnationDeletions, err = b.Derived.AccountIncarnations.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge account incarnations: %w", err)
	}

	d.metadataUpdates, d.metadataDeletions, err = b.Derived.AccountMetadata.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge account metadata: %w", err)
	}

	d.referenceUpdates, d.referenceDeletions, err = b.Derived.References.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge references: %w", err)
	}

	// No boundary-counter mutation here anymore: every per-ledger counter
	// moved to the usagebuilder subsystem (EN-1420 / EN-1422). LedgerBoundaries
	// carries only the two ID generators now, and they are mutated by the
	// posting producers directly on the boundaries reader.
	//
	// The `new_volumes` list is computed post-merge alongside `purged_volumes`
	// — see the log-injection block below.

	d.boundaryUpdates, d.boundaryDeletions, err = b.Derived.Boundaries.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge boundaries: %w", err)
	}

	d.transactionUpdates, d.transactionDeletions, err = b.Derived.Transactions.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge transactions: %w", err)
	}

	d.ledgerMetadataUpdates, d.ledgerMetadataDeletions, err = b.Derived.LedgerMetadata.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge ledger metadata: %w", err)
	}

	d.sinkConfigUpdates, d.sinkConfigDeletions, err = b.Derived.SinkConfigs.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge sink configs: %w", err)
	}

	d.numscriptVersionUpdates, d.numscriptVersionDeletions, err = b.Derived.NumscriptVersions.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge numscript versions: %w", err)
	}

	d.numscriptContentUpdates, d.numscriptContentDeletions, err = b.Derived.NumscriptContents.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge numscript contents: %w", err)
	}

	d.preparedQueryUpdates, d.preparedQueryDeletions, err = b.Derived.PreparedQueries.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge prepared queries: %w", err)
	}

	d.indexUpdates, d.indexDeletions, err = b.Derived.Indexes.Merge()
	if err != nil {
		return d, fmt.Errorf("failed to merge indexes: %w", err)
	}

	return d, nil
}

// prepareMerge checks accounting, updates in-memory state, and annotates fresh logs.
func (b *WriteSet) prepareMerge(d mergeDrained, logsOrRefs []*raftcmdpb.CreatedLogOrReference) ([]mergeDirtyWord, []*commonpb.Log, error) {
	if err := b.checkAndRecordVolumes(d); err != nil {
		return nil, nil, err
	}
	// Flush pending reversions to the authoritative in-memory bitset and
	// collect the per-word dirty list. The Pebble writes for these dirty
	// words happen in phase 3 (ZonePerLedger drain).
	var dirtyWords []mergeDirtyWord

	for _, txKey := range b.Derived.PendingReversions {
		wi := b.fsm.Registry.SetReverted(txKey)
		dirtyWords = append(dirtyWords, mergeDirtyWord{ledgerName: txKey.LedgerName, wordIndex: wi})
	}

	createdLogs, err := b.annotateLogs(d.partResult, logsOrRefs)
	if err != nil {
		return nil, nil, err
	}

	return dirtyWords, createdLogs, nil
}

// checkAndRecordVolumes validates the logical and persisted partitions before any Pebble write.
func (b *WriteSet) checkAndRecordVolumes(d mergeDrained) error {
	// Trace volume partitions for sentinel diagnostics.
	if b.fsm.sentinelMode {
		b.fsm.sentinelTracer.TraceVolumeUpdates(d.partResult.kept, d.partResult.transient, d.partResult.purged)
	}

	// Collect unique transient (account, asset) volumes per ledger for the
	// AppliedProposal entry. Purged volumes are not aggregated here — the
	// per-log subset is computed below via buildPurgedByLog and injected
	// into each LedgerLog.purged_volumes.
	if len(d.partResult.transient) > 0 {
		b.transientVolumes = collectUniqueVolumes(d.partResult.transient)
	}

	logicalUpdates := b.logicalVolumeUpdates(d.volumeUpdates)
	logicalPart := b.ordinaryPartition(d.partResult)
	// Defensive check: double-entry invariant (on all updates, including purged).
	if err := checkDoubleEntryInvariant(logicalUpdates); err != nil {
		assert.Unreachable("all volume updates conserve double entry", map[string]any{
			"updates": len(d.volumeUpdates), "error": err.Error(),
		})

		return err
	}

	// Defensive check: persisted volume deltas must be balanced.
	// This includes kept volumes (written to Pebble) and ephemeral purged volumes
	// (deleted from Pebble, but their deltas must still balance).
	// Transient volumes are excluded: they are never written to Pebble and their
	// individual zero-balance is verified separately by ValidateTransientVolumes.
	if b.fsm.sentinelMode {
		persistedUpdates := make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(d.partResult.kept)+len(d.partResult.purged))
		persistedUpdates = append(persistedUpdates, logicalPart.kept...)
		persistedUpdates = append(persistedUpdates, logicalPart.purged...)
		if b.ephemeral != nil {
			persistedUpdates = append(persistedUpdates, b.ephemeral.persisted...)
		}
		if err := checkDoubleEntryInvariant(persistedUpdates); err != nil {
			assert.Unreachable("persisted volume updates conserve double entry", map[string]any{
				"updates": len(persistedUpdates), "error": err.Error(),
			})

			for _, u := range persistedUpdates {
				var oldIn, oldOut string
				if u.Old.IsDefined() && u.Old.Value() != nil {
					oldIn = u.Old.Value().GetInput().ToBigInt().String()
					oldOut = u.Old.Value().GetOutput().ToBigInt().String()
				}

				b.fsm.logger.WithFields(map[string]any{
					"ledger":    u.Key.LedgerName,
					"account":   u.Key.Account,
					"asset":     u.Key.Asset,
					"color":     u.Key.Color,
					"oldInput":  oldIn,
					"oldOutput": oldOut,
					"newInput":  u.New.GetInput().ToBigInt().String(),
					"newOutput": u.New.GetOutput().ToBigInt().String(),
				}).Errorf("PERSISTED VOLUME UPDATE at invariant violation")
			}

			for _, u := range d.partResult.transient {
				b.fsm.logger.WithFields(map[string]any{
					"ledger":  u.Key.LedgerName,
					"account": u.Key.Account,
					"asset":   u.Key.Asset,
					"color":   u.Key.Color,
					"input":   u.New.GetInput().ToBigInt().String(),
					"output":  u.New.GetOutput().ToBigInt().String(),
				}).Errorf("TRANSIENT VOLUME at invariant violation")
			}

			return fmt.Errorf("persisted double-entry invariant violated (transient excluded): %w", err)
		}
	}

	// Defensive check: volumes must never decrease (stale base detection).
	if b.fsm.sentinelMode {
		if err := verifyVolumeUpdateMonotonicity(logicalUpdates); err != nil {
			return err
		}
	}

	// Store both sets: all updates for delta/posting cross-check (needs purged
	// entries too), and kept-only for post-commit Pebble verification (purged
	// entries are intentionally deleted from Pebble by applyEphemeralPurge).
	b.allVolumeUpdates = logicalUpdates
	b.keptVolumeUpdates = d.partResult.kept

	// Fresh slice each Merge: exposed via ApplyResult and read later by
	// deduplicateVolumeUpdates, so it must not alias a reused buffer.
	b.purgedVolumeKeys = make([]domain.VolumeKey, len(d.partResult.purged))
	for i, purged := range d.partResult.purged {
		b.purgedVolumeKeys[i] = purged.Key
	}

	return nil
}

// annotateLogs maps per-order volume changes onto fresh logs, skipping replays.
func (b *WriteSet) annotateLogs(partResult volumePartitionResult, logsOrRefs []*raftcmdpb.CreatedLogOrReference) ([]*commonpb.Log, error) {
	// Build createdLogs (skipping idempotency replays) and inject the
	// per-log volume annotation lists before persisting. Three disjoint
	// sets — draining-purged, new-kept, and pure-ephemeral — are
	// intersected with each order's touched volume slots to produce the
	// per-log subsets. Order-indexed so the mapping uses the loop's i,
	// not the createdLogs append index.
	//
	// The three-way split (vs. the earlier two-list encoding that
	// duplicated ephemeral tuples across new_volumes and purged_volumes)
	// keeps ephemeral-heavy workloads from paying 2× bytes on the log
	// payload — see EN-1422.
	partResult = b.ordinaryPartition(partResult)
	ephemeralSet, drainingSet := splitPurged(partResult.purged)
	newKeptSet := makeNewKeptKeySet(partResult.kept)

	slots := b.volumes.Slots()
	b.purgedByLog = buildTouchedByLog(slots, drainingSet)
	b.newKeptByLog = buildTouchedByLog(slots, newKeptSet)
	b.ephemeralByLog = buildTouchedByLog(slots, ephemeralSet)

	createdLogs := make([]*commonpb.Log, 0, len(logsOrRefs))
	for i, lr := range logsOrRefs {
		log := lr.GetCreatedLog()
		if log == nil {
			// Idempotency replay (ReferenceSequence) — no fresh log to
			// persist, and the prior log already carries any purged
			// accounts from its original batch.
			continue
		}

		hasPurged := i < len(b.purgedByLog) && len(b.purgedByLog[i]) > 0
		hasNewKept := i < len(b.newKeptByLog) && len(b.newKeptByLog[i]) > 0
		hasEphemeral := i < len(b.ephemeralByLog) && len(b.ephemeralByLog[i]) > 0

		if hasPurged || hasNewKept || hasEphemeral {
			apply := log.GetPayload().GetApply()
			if apply == nil {
				return nil, fmt.Errorf("invariant: order %d produced volume annotations but its log payload is not an ApplyLedgerLog (payload=%T)",
					i, log.GetPayload())
			}
			ledgerLog := apply.GetLog()
			if ledgerLog == nil {
				return nil, fmt.Errorf("invariant: order %d produced volume annotations but its ApplyLedgerLog carries no LedgerLog", i)
			}
			if hasPurged {
				ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, b.purgedByLog[i]...)
			}
			if hasNewKept {
				ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, b.newKeptByLog[i]...)
			}
			if hasEphemeral {
				ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, b.ephemeralByLog[i]...)
			}
		}

		if b.ephemeral != nil {
			if ledgerLog := log.GetPayload().GetApply().GetLog(); ledgerLog != nil {
				compare := func(a, c *commonpb.TouchedVolume) int {
					return cmp.Or(cmp.Compare(a.GetAccount(), c.GetAccount()), cmp.Compare(a.GetAsset(), c.GetAsset()), cmp.Compare(a.GetColor(), c.GetColor()))
				}
				slices.SortFunc(ledgerLog.GetNewKeptVolumes(), compare)
				slices.SortFunc(ledgerLog.GetPurgedVolumes(), compare)
				slices.SortFunc(ledgerLog.GetEphemeralVolumes(), compare)
			}
		}

		createdLogs = append(createdLogs, log)
	}
	if len(b.closedAccounts) > 0 {
		lastApply := make(map[string]*commonpb.LedgerLog)
		for _, log := range createdLogs {
			if apply := log.GetPayload().GetApply(); apply != nil && apply.GetLog() != nil {
				lastApply[apply.GetLedgerName()] = apply.GetLog()
			}
		}
		for _, account := range b.closedAccounts {
			if b.tracksEphemeral(account.AccountKey) {
				continue
			}
			ledgerLog := lastApply[account.LedgerName]
			if ledgerLog == nil {
				return nil, fmt.Errorf("invariant: purged account %q has no ledger log in its proposal", account.Account)
			}
			ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, account.Account)
		}
	}

	return createdLogs, nil
}

func (b *WriteSet) flushAttributes(batch *dal.WriteSession, genByte byte, d mergeDrained) error {
	// ZoneAttributes (0x01) + ZoneCache (0x02), sub-prefix monotone.

	if err := b.flushVolumes(batch, genByte, d.partResult); err != nil {
		return err
	}

	// SubAttrMetadata (0x02)
	if err := flushAttributeAndCache(b.attrs.Metadata, batch, genByte, dal.SubAttrMetadata, d.metadataUpdates, d.metadataDeletions, &b.bloomUpdates.Metadata, "account metadata"); err != nil {
		return err
	}

	// SubAttrTransaction (0x03)
	if err := flushAttributeAndCache(b.attrs.Transaction, batch, genByte, dal.SubAttrTransaction, d.transactionUpdates, d.transactionDeletions, &b.bloomUpdates.Transactions, "transactions"); err != nil {
		return err
	}

	// SubAttrLedger (0x04)
	if err := flushAttributeAndCache(b.attrs.Ledger, batch, genByte, dal.SubAttrLedger, d.ledgerUpdates, d.ledgerDeletions, &b.bloomUpdates.Ledgers, "ledgers"); err != nil {
		return err
	}

	// SubAttrBoundary (0x05)
	if err := flushAttributeAndCache(b.attrs.Boundary, batch, genByte, dal.SubAttrBoundary, d.boundaryUpdates, d.boundaryDeletions, &b.bloomUpdates.Boundaries, "boundaries"); err != nil {
		return err
	}

	// SubAttrReference (0x06)
	if err := flushAttributeAndCache(b.attrs.References, batch, genByte, dal.SubAttrReference, d.referenceUpdates, d.referenceDeletions, &b.bloomUpdates.References, "references"); err != nil {
		return err
	}

	// SubAttrLedgerMetadata (0x07)
	if err := flushAttributeAndCache(b.attrs.LedgerMetadata, batch, genByte, dal.SubAttrLedgerMetadata, d.ledgerMetadataUpdates, d.ledgerMetadataDeletions, &b.bloomUpdates.LedgerMetadata, "ledger metadata"); err != nil {
		return err
	}

	// SubAttrSinkConfig (0x08)
	if err := flushAttributeAndCache(b.attrs.SinkConfig, batch, genByte, dal.SubAttrSinkConfig, d.sinkConfigUpdates, d.sinkConfigDeletions, &b.bloomUpdates.SinkConfigs, "sink configs"); err != nil {
		return err
	}

	// SubAttrNumscriptVersion (0x09)
	if err := flushAttributeAndCache(b.attrs.NumscriptVersion, batch, genByte, dal.SubAttrNumscriptVersion, d.numscriptVersionUpdates, d.numscriptVersionDeletions, &b.bloomUpdates.NumscriptVersions, "numscript versions"); err != nil {
		return err
	}

	// SubAttrNumscriptContent (0x0A)
	if err := flushAttributeAndCache(b.attrs.NumscriptContent, batch, genByte, dal.SubAttrNumscriptContent, d.numscriptContentUpdates, d.numscriptContentDeletions, &b.bloomUpdates.NumscriptContents, "numscript contents"); err != nil {
		return err
	}

	// SubAttrPreparedQuery (0x0B)
	if err := flushAttributeAndCache(b.attrs.PreparedQuery, batch, genByte, dal.SubAttrPreparedQuery, d.preparedQueryUpdates, d.preparedQueryDeletions, &b.bloomUpdates.PreparedQueries, "prepared queries"); err != nil {
		return err
	}

	// SubAttrIndex (0x0C) — bucket-scoped index registry (per-ledger or bucket).
	if err := flushAttributeAndCache(b.attrs.Index, batch, genByte, dal.SubAttrIndex, d.indexUpdates, d.indexDeletions, &b.bloomUpdates.Indexes, "indexes"); err != nil {
		return err
	}
	if err := flushAttributeAndCache(b.attrs.AccountIncarnation, batch, genByte, dal.SubAttrAccountIncarnation, d.incarnationUpdates, d.incarnationDeletions, nil, "account incarnations"); err != nil {
		return err
	}

	return nil
}

// flushVolumes applies kept, purged, and transient cells in their original order.
func (b *WriteSet) flushVolumes(batch *dal.WriteSession, genByte byte, partResult volumePartitionResult) error {
	// SubAttrVolume (0x01): kept go through mergeSimpleWithCache + bloom;
	// purged go through applyEphemeralPurge (attribute Delete + cache tombstone);
	// transient go through tombstoneVolumeCache (cache absence, no Pebble attribute
	// write).
	if err := mergeSimpleWithCache(b.attrs.Volume, batch, genByte, dal.SubAttrVolume, partResult.kept); err != nil {
		return fmt.Errorf("failed merging volume attributes: %w", err)
	}

	for _, update := range partResult.kept {
		primaryID, _ := attributes.MakeKey(update.CanonicalKey)
		b.bloomUpdates.Volumes = append(b.bloomUpdates.Volumes, primaryID)
	}

	if err := b.applyEphemeralPurge(batch, genByte, partResult.purged); err != nil {
		return fmt.Errorf("failed purging ephemeral volumes: %w", err)
	}

	// Transient volumes are NOT written to 0xF1 (attributes). The in-memory
	// KeyStore and 0xFF cache are tombstoned — reads synthesize {0, 0}, matching
	// the documented "never persisted, must be zero at end of batch" semantic.
	// Writing the cumulative update.New here would silently accumulate across
	// batches: the next GetVolume would return the prior cumulative value,
	// causing PCVs on re-touched transient cells to drift. A populated cache
	// entry (rather than a delete) is still required for any co-batched
	// proposal admitted with CacheHit.
	if err := b.tombstoneVolumeCache(batch, genByte, partResult.transient); err != nil {
		return fmt.Errorf("failed tombstoning transient volumes in cache: %w", err)
	}

	return nil
}

func (b *WriteSet) flushPerLedger(batch *dal.WriteSession, dirtyWords []mergeDirtyWord) error {
	// ZonePerLedger (0x03), sub-prefix monotone.

	// SubPLReversions (0x01)
	for _, dw := range dirtyWords {
		word := b.fsm.Registry.Reversions[dw.ledgerName].Word(dw.wordIndex)
		if err := SaveReversionWord(batch, dw.ledgerName, dw.wordIndex, word); err != nil {
			return fmt.Errorf("saving reversion word for %q: %w", dw.ledgerName, err)
		}
	}

	// SubPLMirrorSourceHead (0x04), MirrorStatus (0x06) — two sub-prefixes
	// drained in order, one pass each (0x05 is reserved/unused since
	// EN-1513). Keys within a
	// sub-prefix sort by ledger name (not sorted here — the monotonicity
	// contract is at the (zone, sub) granularity only).
	for _, w := range b.pendingMirrorSyncs {
		if w.SourceLogCount > 0 {
			if err := SetMirrorSourceHead(batch, w.LedgerName, w.SourceLogCount); err != nil {
				return fmt.Errorf("setting mirror source head for %q: %w", w.LedgerName, err)
			}
		}
	}

	for _, w := range b.pendingMirrorSyncs {
		if w.ClearError {
			if err := clearMirrorStatus(batch, w.LedgerName); err != nil {
				return fmt.Errorf("clearing mirror status for %q: %w", w.LedgerName, err)
			}
		} else if w.Error != nil {
			if err := SetMirrorStatus(batch, w.LedgerName, w.Error); err != nil {
				return fmt.Errorf("setting mirror status for %q: %w", w.LedgerName, err)
			}
		}
	}

	return nil
}

func (b *WriteSet) flushGlobal(batch *dal.WriteSession, d mergeDrained) error {
	// ZoneGlobal (0x06), sub-prefix monotone.

	// SubGlobLedgerInfo (0x03)
	for _, update := range d.ledgerUpdates {
		// Key off the canonical attribute key, not update.New.GetName(): this
		// row and the SubAttrLedger attribute/cache row above are flushed from
		// the same ledger updates, so deriving one key from the payload
		// and the other from the canonical key would let a divergent
		// LedgerInfo.name split them apart.
		if err := SaveLedger(batch, string(update.CanonicalKey), update.New); err != nil {
			return fmt.Errorf("failed to save ledger: %w", err)
		}
	}

	// SubGlobSigningKey (0x04) — Pebble write
	// paired with in-memory keyStore
	// mutation; a batch.Commit failure leaves the keyStore mutated and
	// unsynced with Pebble, matching the prior behaviour.
	for _, update := range b.pendingSigningKeyUpdates {
		if update.remove {
			err := DeleteSigningKey(batch, update.keyID)
			if err != nil {
				return fmt.Errorf("deleting signing key: %w", err)
			}

			if b.fsm.keyStore != nil {
				b.fsm.keyStore.RemovePublicKey(update.keyID)
			}
		} else {
			if err := SaveSigningKey(batch, update.keyID, keystore.PublicKey{
				Algorithm: update.algorithm, Bytes: update.publicKey,
			}, update.parentKeyID); err != nil {
				return fmt.Errorf("saving signing key: %w", err)
			}

			if b.fsm.keyStore != nil {
				b.fsm.keyStore.AddKey(update.keyID, keystore.PublicKey{
					Algorithm: update.algorithm, Bytes: update.publicKey,
				}, update.parentKeyID)
			}
		}
	}

	// SubGlobSigningConfig (0x05)
	if b.pendingSigningConfigUpdate != nil {
		err := SaveSigningConfig(batch, b.pendingSigningConfigUpdate.requireSignatures)
		if err != nil {
			return fmt.Errorf("saving signing config: %w", err)
		}

		b.fsm.sharedState.SetRequireSignatures(b.pendingSigningConfigUpdate.requireSignatures)
	}

	// SubGlobMaintenanceMode (0x09)
	if b.pendingMaintenanceModeUpdate != nil {
		err := SaveMaintenanceMode(batch, b.pendingMaintenanceModeUpdate.enabled)
		if err != nil {
			return fmt.Errorf("saving maintenance mode: %w", err)
		}

		b.fsm.sharedState.SetMaintenanceMode(b.pendingMaintenanceModeUpdate.enabled)
	}

	// SubGlobClusterPolicy (0x13)
	if b.pendingClusterPolicyUpdate != nil {
		err := SaveClusterPolicy(batch, b.pendingClusterPolicyUpdate.policy)
		if err != nil {
			return fmt.Errorf("saving cluster policy: %w", err)
		}

		b.fsm.State.UpdateClusterPolicy(b.pendingClusterPolicyUpdate.policy)
	}
	if b.pendingCapabilityStateUpdate != nil {
		if err := SaveCapabilityState(batch, b.pendingCapabilityStateUpdate); err != nil {
			return fmt.Errorf("saving capability state: %w", err)
		}
		b.fsm.State.CapabilityState = b.pendingCapabilityStateUpdate
	}

	// SubGlobQueryCheckpoint (0x0A) — saves then deletes, both on the same
	// sub-prefix. The (checkpoint_id BE 8) tail keeps per-call ordering
	// deterministic; the contract is at zone+sub only.
	for _, cp := range b.pendingQueryCheckpointSaves {
		if err := SaveQueryCheckpoint(batch, cp); err != nil {
			return fmt.Errorf("saving query checkpoint %d: %w", cp.GetCheckpointId(), err)
		}
	}

	for _, cpID := range b.pendingQueryCheckpointDeletes {
		if err := DeleteQueryCheckpointFromBatch(batch, cpID); err != nil {
			return fmt.Errorf("deleting query checkpoint %d: %w", cpID, err)
		}
	}

	// Keep the in-memory live-ID set in lockstep with the persisted rows so the
	// next proposal's cap/existence checks see this proposal's effect.
	for _, cp := range b.pendingQueryCheckpointSaves {
		b.fsm.State.LiveQueryCheckpointIDs[cp.GetCheckpointId()] = struct{}{}
	}

	for _, cpID := range b.pendingQueryCheckpointDeletes {
		delete(b.fsm.State.LiveQueryCheckpointIDs, cpID)
	}

	// SubGlobNextQueryCheckpointID (0x0B)
	if b.NextQueryCheckpointID != b.fsm.State.NextQueryCheckpointID {
		if err := StoreNextQueryCheckpointID(batch, b.NextQueryCheckpointID); err != nil {
			return fmt.Errorf("storing next query checkpoint ID: %w", err)
		}
	}

	// SubGlobQueryCheckpointSchedule (0x0D)
	if b.queryCheckpointScheduleUpdate != nil {
		if *b.queryCheckpointScheduleUpdate == "" {
			err := DeleteQueryCheckpointScheduleFromBatch(batch)
			if err != nil {
				return fmt.Errorf("deleting query checkpoint schedule: %w", err)
			}
		} else {
			err := SaveQueryCheckpointSchedule(batch, *b.queryCheckpointScheduleUpdate)
			if err != nil {
				return fmt.Errorf("saving query checkpoint schedule: %w", err)
			}
		}

		b.fsm.setQueryCheckpointSchedule(*b.queryCheckpointScheduleUpdate)
	}

	// SubGlobNextLedgerID (0x10)
	if b.NextLedgerID != b.fsm.State.NextLedgerID {
		if err := StoreNextLedgerID(batch, b.NextLedgerID); err != nil {
			return fmt.Errorf("storing next ledger ID: %w", err)
		}
	}

	return nil
}

func (b *WriteSet) finalizeMerge(batch *dal.WriteSession) error {
	// Range tombstones use a separate skiplist. The bounded trailing point
	// deletes retain the original cleanup sequence and failure behavior.
	// Physically remove ledger-owned projections in the same apply that
	// records the deletion. The Boundary deletion itself was already queued
	// by processDeleteLedger through the gated Scope (Derived.Boundaries
	// overlay, flushed in phase 3 above); the global log/audit history for
	// the ledger stays.
	for _, ledgerName := range b.deletedLedgers {
		if _, err := b.getLedgerData(ledgerName); err != nil {
			// The ledger name comes from a DeleteLedger order the
			// processor already validated against b.GetLedger — a
			// miss here means the WriteSet's view of ledgers became
			// inconsistent between order processing and Merge. Fail
			// loudly instead of skipping the cleanup.
			return fmt.Errorf("invariant: pending ledger deletion for %q but ledger not in WriteSet view", ledgerName)
		}

		if err := DeleteLedgerData(batch, ledgerName); err != nil {
			return fmt.Errorf("deleting ledger data for %q: %w", ledgerName, err)
		}

		// Clean in-memory reversion bitset and Pebble words — not needed after deletion.
		delete(b.fsm.Registry.Reversions, ledgerName)

		if err := DeleteReversionsByLedger(batch, ledgerName); err != nil {
			return fmt.Errorf("deleting reversions for %q: %w", ledgerName, err)
		}
	}

	// In-memory FSM state finalisation.
	b.fsm.State.NextSequenceID = b.NextSequenceID
	b.fsm.State.NextLedgerID = b.NextLedgerID
	b.fsm.State.NextQueryCheckpointID = b.NextQueryCheckpointID

	return nil
}

func NewWriteSet(fsm *Machine) *WriteSet {
	ws := &WriteSet{
		fsm:     fsm,
		attrs:   fsm.Registry.Attrs,
		Derived: NewDerivedRegistry(fsm.Registry),
	}

	ws.ledgers = newRawAccessor[domain.LedgerKey, *commonpb.LedgerInfo, commonpb.LedgerInfoReader](ws.Derived.Ledgers)
	ws.boundaries = newRawAccessor[domain.LedgerKey, *raftcmdpb.LedgerBoundaries, raftcmdpb.LedgerBoundariesReader](ws.Derived.Boundaries)
	ws.volumes = newRecorderAccessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader](
		newRawAccessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader](ws.Derived.Volumes),
	)
	ws.accountMetadata = newRecorderAccessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader](newRawAccessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader](ws.Derived.AccountMetadata))
	ws.ledgerMetadata = newRawAccessor[domain.LedgerMetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader](ws.Derived.LedgerMetadata)
	ws.transactionReferences = newRawAccessor[domain.TransactionReferenceKey, *commonpb.TransactionReferenceValue, commonpb.TransactionReferenceValueReader](ws.Derived.References)
	ws.transactionStates = newRawAccessor[domain.TransactionKey, *commonpb.TransactionState, commonpb.TransactionStateReader](ws.Derived.Transactions)
	ws.preparedQueries = newRawAccessor[domain.PreparedQueryKey, *commonpb.PreparedQuery, commonpb.PreparedQueryReader](ws.Derived.PreparedQueries)
	ws.indexes = newRawAccessor[domain.IndexKey, *commonpb.Index, commonpb.IndexReader](ws.Derived.Indexes)

	return ws
}

// Reset prepares the WriteSet for a new proposal, clearing all per-proposal
// state while preserving allocated maps and slice backing arrays. The
// coverage gate lives one layer up on gatedScope; WriteSet itself is the
// raw engine (Derived → KeyStore → cache).
func (b *WriteSet) Reset(at *commonpb.Timestamp) {
	b.Date = at
	b.NextSequenceID = b.fsm.State.NextSequenceID
	b.NextAuditSequenceID = b.fsm.State.NextAuditSequenceID
	b.LastAuditHash = b.fsm.State.LastAuditHash
	b.NextLedgerID = b.fsm.State.NextLedgerID
	b.NextQueryCheckpointID = b.fsm.State.NextQueryCheckpointID
	b.Derived.Reset()

	b.pendingSigningKeyUpdates = b.pendingSigningKeyUpdates[:0]
	b.pendingSigningConfigUpdate = nil
	b.pendingMaintenanceModeUpdate = nil
	b.pendingClusterPolicyUpdate = nil
	b.pendingCapabilityStateUpdate = nil
	b.queryCheckpointScheduleUpdate = nil
	b.sinkConfigChanged = false
	b.pendingMirrorSyncs = b.pendingMirrorSyncs[:0]
	b.deletedLedgers = b.deletedLedgers[:0]
	b.allVolumeUpdates = b.allVolumeUpdates[:0]
	b.keptVolumeUpdates = b.keptVolumeUpdates[:0]
	b.transientVolumes = nil
	b.gatedLedgerTypes = nil
	b.incarnationsEnabled = false
	b.ephemeral = nil
	b.futureEphemeralTypes = nil
	b.volumeChartLedger = ""
	b.volumeChart = nil
	clear(b.volumeCandidates)
	clear(b.firstUsages)
	b.closedAccounts = b.closedAccounts[:0]
	b.volumes.Reset()
	b.accountMetadata.Reset()
	for i := range b.purgedByLog {
		b.purgedByLog[i] = nil
	}
	b.purgedByLog = b.purgedByLog[:0]
	b.bloomUpdates.Reset()
	b.pendingQueryCheckpointSaves = b.pendingQueryCheckpointSaves[:0]
	b.pendingQueryCheckpointDeletes = b.pendingQueryCheckpointDeletes[:0]
	b.mirrorConfigChanged = false
	b.queryCheckpointCreated = 0
}

// CompleteOrder implements processing.SignalSink. First usages must be absorbed
// before closure clears their proposal-local state. Skips have no business
// effects to finalize; all other effects remain proposal-local until Merge.
func (b *WriteSet) CompleteOrder(scope processing.Scope, order *raftcmdpb.Order, log *commonpb.Log) domain.Describable {
	b.Absorb(order, log)
	if log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
		return nil
	}

	return b.finishEphemeralIncarnations(scope, log)
}

// Absorb records the log-derived cross-order signals. It maps the log payload a
// processor just produced onto the WriteSet's cross-order accumulators
// (sink-config tracking, lifecycle flags, schedule updates, ledger
// cleanup). Called by ProcessOrders right after each (order, log) pair
// is produced; the log IS the source of truth for what the framework
// should signal — there is no second vocabulary to keep in sync.
// Payload types not listed here have no cross-order signal (Apply,
// SaveLedgerMetadata, signing, maintenance, …) — their state changes flow through the Scope
// mutations the processor already did.
//
// Hot-path note: zero allocation per signal; the (order, log) pointers
// already exist and the dispatch is a single type switch.
func (b *WriteSet) Absorb(order *raftcmdpb.Order, log *commonpb.Log) {
	switch p := log.GetPayload().GetType().(type) {
	case *commonpb.LogPayload_Apply:
		b.absorbFirstUsages(p.Apply)
	case *commonpb.LogPayload_AddedEventsSink:
		cfg := p.AddedEventsSink.GetConfig()
		b.Derived.SinkConfigs.Put(domain.SinkConfigKey{Name: cfg.GetName()}, cfg)
		b.sinkConfigChanged = true
	case *commonpb.LogPayload_RemovedEventsSink:
		b.Derived.SinkConfigs.Delete(domain.SinkConfigKey{Name: p.RemovedEventsSink.GetName()})
		b.sinkConfigChanged = true
	case *commonpb.LogPayload_SetQueryCheckpointSchedule:
		cron := p.SetQueryCheckpointSchedule.GetCron()
		b.queryCheckpointScheduleUpdate = &cron
	case *commonpb.LogPayload_DeleteQueryCheckpointSchedule:
		empty := ""
		b.queryCheckpointScheduleUpdate = &empty
	case *commonpb.LogPayload_DeleteLedger:
		// Only the cleanup signal is recorded here (drives the phase-4
		// range deletes). The Boundary deletion happens in processDeleteLedger
		// through the gated Scope with the command-envelope key, so the
		// SubAttrBoundary coverage is consumed on the gated path instead
		// of via this raw, ungated overlay delete (invariant #9).
		b.deletedLedgers = append(b.deletedLedgers, p.DeleteLedger.GetName())
		// Deleting a mirror ledger reshapes the worker set exactly as
		// promoting one does: ReadMirrorLedgers filters DeletedAt == nil, so
		// the ledger drops out of the desired set and reconcile must stop its
		// worker. Without this the ConfigChanged notification never fires
		// (machine.go only raises it for sink/mirror config changes) and the
		// worker keeps polling the v2 source and proposing ingests the FSM
		// rejects, until an unrelated reconcile happens to run.
		//
		// Set unconditionally rather than only for mirror ledgers: the mode
		// lives on LedgerInfo, not on DeletedLedgerLog or the order, and
		// reaching into Derived.Ledgers here would re-introduce the raw,
		// ungated overlay access this case was deliberately moved away from
		// (invariant #9). A deletion of a non-mirror ledger therefore costs one
		// spurious reconcile in every ConfigChanged consumer — signal.FanOut
		// dispatches to all of them, so it is a read handle each, not one
		// overall. Idempotent, and ledger deletion is rare.
		b.mirrorConfigChanged = true
	case *commonpb.LogPayload_CreateLedger:
		// Only mirror creations reshape the mirror worker set. Reading
		// order.Mode matches the legacy hasMirrorConfigChange walk and
		// is robust to future log-shape changes.
		if ls := order.GetLedgerScoped(); ls != nil {
			if cl, ok := ls.GetPayload().(*raftcmdpb.LedgerScopedOrder_CreateLedger); ok &&
				cl.CreateLedger.GetMode() == commonpb.LedgerMode_LEDGER_MODE_MIRROR {
				b.mirrorConfigChanged = true
			}
		}
	case *commonpb.LogPayload_PromoteLedger:
		// Promoting a mirror to normal reshapes the mirror worker set
		// the same way a fresh mirror creation does.
		b.mirrorConfigChanged = true
	case *commonpb.LogPayload_CreatedQueryCheckpoint:
		// CreateQueryCheckpoint is also a checkpoint-trigger order, so
		// at most one per proposal — the assignment matches the legacy
		// walk that iterated pendingQueryCheckpointSaves and took the
		// last seen id.
		b.queryCheckpointCreated = p.CreatedQueryCheckpoint.GetCheckpointId()
	}
}

// MirrorConfigChanged reports whether a change that reshapes the mirror worker
// set (mirror CreateLedger, PromoteLedger, or any DeleteLedger) was absorbed
// during this proposal.
func (b *WriteSet) MirrorConfigChanged() bool {
	return b.mirrorConfigChanged
}

// QueryCheckpointCreated returns the id of the query checkpoint
// created during this proposal (zero when none).
func (b *WriteSet) QueryCheckpointCreated() uint64 {
	return b.queryCheckpointCreated
}

// snapshotQueryCheckpointDeletes owns the IDs needed for post-commit cleanup.
// The next proposal can reset and overwrite the pending deletes before commit.
func (b *WriteSet) snapshotQueryCheckpointDeletes() []uint64 {
	return slices.Clone(b.pendingQueryCheckpointDeletes)
}

// Engine surface: the per-kind Accessor methods, plus the hetero counter,
// signing-key and bool-state methods. The Accessor methods are
// overridden on gatedScope to layer the coverage gate; the hetero methods
// pass through *WriteSet directly via embedding. The coverage gate
// method (CheckCoverage) is deliberately absent here — it lives on
// gatedScope so a future engine implementation cannot accidentally route
// around the gate.

// Ledgers returns the bare ledger accessor — no coverage gate.
func (b *WriteSet) Ledgers() processing.Accessor[domain.LedgerKey, *commonpb.LedgerInfo, commonpb.LedgerInfoReader] {
	return b.ledgers
}

// Boundaries returns the bare boundaries accessor — no coverage gate.
func (b *WriteSet) Boundaries() processing.Accessor[domain.LedgerKey, *raftcmdpb.LedgerBoundaries, raftcmdpb.LedgerBoundariesReader] {
	return b.boundaries
}

// Volumes returns the volume accessor whose Put records the per-order
// touch slot consumed by Merge.
func (b *WriteSet) Volumes() processing.Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader] {
	return b.volumes
}

// AccountMetadata returns the bare account-metadata accessor.
func (b *WriteSet) AccountMetadata() processing.Accessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader] {
	return b.accountMetadata
}

// LedgerMetadata returns the bare ledger-metadata accessor.
func (b *WriteSet) LedgerMetadata() processing.Accessor[domain.LedgerMetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader] {
	return b.ledgerMetadata
}

// TransactionReferences returns the bare transaction-reference accessor.
func (b *WriteSet) TransactionReferences() processing.Accessor[domain.TransactionReferenceKey, *commonpb.TransactionReferenceValue, commonpb.TransactionReferenceValueReader] {
	return b.transactionReferences
}

// TransactionStates returns the bare transaction-state accessor.
func (b *WriteSet) TransactionStates() processing.Accessor[domain.TransactionKey, *commonpb.TransactionState, commonpb.TransactionStateReader] {
	return b.transactionStates
}

// PreparedQueries returns the bare prepared-query accessor.
func (b *WriteSet) PreparedQueries() processing.Accessor[domain.PreparedQueryKey, *commonpb.PreparedQuery, commonpb.PreparedQueryReader] {
	return b.preparedQueries
}

// Indexes returns the bare index-registry accessor.
func (b *WriteSet) Indexes() processing.Accessor[domain.IndexKey, *commonpb.Index, commonpb.IndexReader] {
	return b.indexes
}

// getLedgerData is the internal accessor that returns the underlying
// *LedgerInfo pointer. It exists so paths inside the state package
// (Merge, ephemeral purge) can avoid the AsReader/Mutate clone round-trip
// the Scope-facing accessor would otherwise impose. External callers MUST
// go through Ledgers().Get — only state-package code is trusted not to
// mutate the cache pointer in place.
func (b *WriteSet) getLedgerData(name string) (*commonpb.LedgerInfo, error) {
	info, err := b.Derived.Ledgers.Get(domain.LedgerKey{Name: name})
	if err != nil {
		return nil, err
	}

	if info == nil {
		return nil, domain.ErrNotFound
	}

	return info, nil
}

// ResolveNumscriptContent stays as a discrete method on Scope — its
// (ledgerName, name, version) signature does not fit the Accessor trio.
func (b *WriteSet) ResolveNumscriptContent(ledgerName string, name, version string) (commonpb.NumscriptInfoReader, error) {
	info, err := b.Derived.NumscriptContents.Get(domain.NumscriptEntryKey{LedgerName: ledgerName, Name: name, Version: version})
	// Treat a cache miss as "doesn't exist" — same pattern as GetPreparedQuery
	// and GetNumscriptLatestVersion. Admission emits a Declare plan for absent
	// NumscriptContent keys (EN-1378), so the Derived store returns ErrNotFound
	// for a never-recorded script; the caller (processCreateTransaction) checks
	// `info == nil` to surface ErrNumscriptNotFound, not ErrStorageOperation.
	if errors.Is(err, domain.ErrNotFound) {
		return nil, nil
	}

	if err != nil || info == nil {
		return nil, err
	}

	return info.AsReader(), nil
}

// BeginOrder tags subsequent PutVolume calls with the given zero-based order
// index. Called by ProcessOrders before each handler invocation so the
// WriteSet can attribute volume touches to the order that produced them. See
// purgedByLog for how the recorded touches are consumed at Merge time.
func (b *WriteSet) BeginOrder(orderIndex int) {
	b.volumeChartLedger = ""
	b.volumeChart = nil
	clear(b.volumeCandidates)
	if b.ephemeral != nil {
		clear(b.ephemeral.writes)
	}
	b.volumes.BeginSlot(orderIndex)
	b.accountMetadata.BeginSlot(orderIndex)
}

// storageFault pairs a "should-not-happen" storage/coverage failure hit during
// transient validation with the dirty-volume key that produced it, so
// ValidateTransientVolumes can pick a deterministic one (smallest key) to
// surface even though DirtyValues() ranges in Go's randomized map order.
type storageFault struct {
	key domain.VolumeKey
	err domain.Describable
}

// compareVolumeKeys orders volume keys by (Account, Asset, Color, LedgerName).
// Account and Asset are what the returned error carries; Color segregates the
// per-bucket balances that share an (account, asset) under color-of-money;
// LedgerName is the final tiebreaker giving a total order (map keys are unique
// on all four, so ties never occur) so the winner is fully defined when two
// ledgers share an (account, asset, color).
func compareVolumeKeys(a, b domain.VolumeKey) int {
	return cmp.Or(
		cmp.Compare(a.Account, b.Account),
		cmp.Compare(a.Asset, b.Asset),
		cmp.Compare(a.Color, b.Color),
		cmp.Compare(a.LedgerName, b.LedgerName),
	)
}

// gatedLedgerType records one ledger's account types as resolved through the
// gated Scope. found distinguishes "the gate resolved this ledger to
// ErrNotFound" (a genuine absence, compiled is nil) from "no entry at all"
// (the gated pass never covered this key) — a distinction partitionVolumes
// needs, since only the latter is an invariant violation.
type gatedLedgerType struct {
	compiled []accounttype.CompiledType
	found    bool
}

// ValidateTransientVolumes checks that all transient account volumes have zero balance.
// Must be called after ProcessOrders and before Commit, so that failures are
// treated as business errors (rejected proposals) rather than fatal FSM errors.
//
// The end-of-batch zero-balance check only applies when the base volume (before
// this batch) is itself zero-balance or absent — the steady-state transient case.
// Pre-existing non-zero volumes (from before the transient pattern started matching
// the account) are exempt: partitionVolumes routes those batches to the ephemeral-
// mirror lifecycle (kept while unbalanced, purged once the running cumulative
// returns to zero), so a balance check here would double-up with that flow.
//
// The scope parameter is the gated processing.Scope the rest of the proposal
// used — coverage checks on ledger reads here go through the same gate as
// every handler-level read so a missing ledger declaration surfaces as
// *ErrCoverageMiss instead of an opaque "ledger not found" skip.
func (b *WriteSet) ValidateTransientVolumes(scope processing.Scope) domain.Describable {
	// Published on the WriteSet rather than kept local: partitionVolumes
	// consumes it at Merge time so the same gated resolution drives both the
	// zero-balance assertion here and the persistence classification there,
	// with a single ledger read per proposal.
	b.gatedLedgerTypes = make(map[string]gatedLedgerType)

	var (
		storageFaults []storageFault
		offenders     []domain.VolumeKey
	)
	for key, vol := range b.Derived.Volumes.DirtyValues() {
		entry, ok := b.gatedLedgerTypes[key.LedgerName]
		if !ok {
			info, err := scope.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
			if errors.Is(err, domain.ErrNotFound) {
				// Record the gate's verdict (found:false) instead of just
				// skipping: partitionVolumes must be able to tell this genuine
				// absence apart from a key the gated pass never covered.
				b.gatedLedgerTypes[key.LedgerName] = gatedLedgerType{}

				continue
			}

			if err != nil {
				storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("loading ledger for transient volume validation", err)})

				continue
			}

			entry = gatedLedgerType{
				compiled: accounttype.CompileTypes(info.Mutate().GetAccountTypes()),
				found:    true,
			}
			b.gatedLedgerTypes[key.LedgerName] = entry
		}

		if !entry.found {
			continue
		}

		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, entry.compiled); matched != nil {
			persistence = matched.GetPersistence()
		}
		if b.tracksEphemeral(key.AccountKey) {
			cell, ok := b.ephemeral.accounts[key.AccountKey].volumes[key]
			if !ok {
				return domain.StoreFailure("validating ephemeral volume", errors.New("invariant: tracked volume has no incarnation transition"))
			}
			persistence = cell.persistence
		}
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			continue
		}

		// Check if the parent KeyStore has a pre-existing non-zero volume.
		// If so, the account had volumes before being marked transient —
		// skip the zero-balance assertion.
		//
		// We need the BASE volume (pre-batch), not the in-batch overlay.
		// Both the volume and its account incarnation are declared before
		// resolving the lifetime-scoped cache identity.
		if err := scope.CheckCoverage(dal.SubAttrVolume, key); err != nil {
			storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("coverage check on transient base volume", err)})

			continue
		}
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key.AccountKey); err != nil {
			storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("coverage check on transient base incarnation", err)})

			continue
		}

		if b.tracksEphemeral(key.AccountKey) {
			// A per-order purge ends the old cell's exemption even when its
			// pre-proposal cache entry is still present under the same owner.
			if b.ephemeral.accounts[key.AccountKey].volumes[key].transientExempt {
				continue
			}
		} else {
			baseVol, baseErr := b.Derived.Volumes.GetBase(key)
			if baseErr != nil && !errors.Is(baseErr, domain.ErrNotFound) {
				// A non-ErrNotFound fault means the base read failed — the
				// zero-balance assertion below would run on an unread base and
				// mis-decide the proposal. Surface it loudly rather than
				// silently treating the base as absent (invariant #7).
				storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("reading transient base volume", baseErr)})

				continue
			}

			if baseErr == nil && !isVolumeZeroBalance(baseVol) {
				// Pre-existing non-zero base — exempt from the end-of-batch
				// zero-balance assertion (handled by the ephemeral-mirror flow).
				continue
			}
		}

		// ErrNotFound or a nil-and-zero base: steady-state transient — the
		// cumulative must be back to zero by end of batch.
		if !isVolumeZeroBalance(vol) {
			offenders = append(offenders, key)
		}
	}

	// A storage/coverage fault means the check could not run correctly for at
	// least one key, so surface it ahead of any business offender. Pick the
	// (Account, Asset, Color, LedgerName)-smallest so the choice is
	// deterministic (compareVolumeKeys — same order both call sites use).
	if len(storageFaults) > 0 {
		return slices.MinFunc(storageFaults, func(a, b storageFault) int {
			return compareVolumeKeys(a.key, b.key)
		}).err
	}

	if len(offenders) == 0 {
		return nil
	}

	// One error listing every offending account, sorted by (Account, Asset,
	// Color, LedgerName) and deduplicated to (Account, Asset, Color)
	// granularity — the identity the error exposes. Color is part of the
	// identity: two color buckets of the same (account, asset) are distinct
	// transient cells and must not fuse into one offender (matches the
	// checker's exclusion set, which keys on Color — checker.go). Sorting
	// only the offenders (usually zero) keeps the byte-determinism guarantee
	// off the happy path.
	slices.SortFunc(offenders, compareVolumeKeys)
	accounts := make([]domain.AccountAssetKey, 0, len(offenders))
	for _, key := range offenders {
		account := domain.AccountAssetKey{Account: key.Account, Asset: key.Asset, Color: key.Color}
		if n := len(accounts); n > 0 && accounts[n-1] == account {
			continue
		}

		accounts = append(accounts, account)
	}

	return &domain.ErrTransientAccountNonZero{Accounts: accounts}
}

// GetReverted is the bool-valued reversion probe — stays discrete (no Reader).
func (b *WriteSet) GetReverted(key domain.TransactionKey) (bool, error) {
	return b.Derived.GetReverted(key), nil
}

// PutReverted records a reversion in the pending bitset. Idempotent under
// reverted=false (the FSM never un-reverts).
func (b *WriteSet) PutReverted(key domain.TransactionKey, reverted bool) {
	if reverted {
		b.Derived.PutReverted(key)
	}
}

// GetIdempotencyKey reads through the idempotency overlay with TTL
// filtering. Not part of the Scope contract — production code goes
// through fsm.Registry.Idempotency directly — but exposed on the
// WriteSet so unit tests can drive the overlay end-to-end.
func (b *WriteSet) GetIdempotencyKey(key domain.IdempotencyKey) (commonpb.IdempotencyKeyValueReader, error) {
	value, err := b.Derived.Idempotency.Get(key.Key)
	if err != nil || value == nil {
		return nil, err
	}

	if b.fsm.Registry.Idempotency.IsExpired(value, b.Date.GetData()) {
		return nil, nil
	}

	return value.AsReader(), nil
}

// PutIdempotencyKey stamps the proposal HLC and writes through the
// idempotency overlay. Not part of the Scope contract; kept on the
// WriteSet for parity with GetIdempotencyKey and the unit tests.
func (b *WriteSet) PutIdempotencyKey(key domain.IdempotencyKey, value *commonpb.IdempotencyKeyValue) {
	value.CreatedAt = b.Date.GetData() // HLC timestamp
	b.Derived.Idempotency.Put(key.Key, value)
}

func (b *WriteSet) AddSigningKey(keyID string, algorithm signaturepb.Algorithm, publicKey []byte, parentKeyID string) {
	b.pendingSigningKeyUpdates = append(b.pendingSigningKeyUpdates, signingKeyUpdate{
		keyID:       keyID,
		algorithm:   algorithm,
		publicKey:   publicKey,
		parentKeyID: parentKeyID,
	})
}

func (b *WriteSet) RemoveSigningKey(keyID string) {
	b.pendingSigningKeyUpdates = append(b.pendingSigningKeyUpdates, signingKeyUpdate{
		keyID:  keyID,
		remove: true,
	})
}

// HasSigningKey observes the ordered proposal overlay before committed state.
func (b *WriteSet) HasSigningKey(keyID string) bool {
	for _, update := range slices.Backward(b.pendingSigningKeyUpdates) {
		if update.keyID == keyID {
			return !update.remove
		}
	}

	return b.fsm.keyStore.HasKey(keyID)
}

// effectiveSigningKey is one key ID's state after the proposal's pending updates
// are folded: the parent it ends up under, or the fact that it ends up removed.
type effectiveSigningKey struct {
	parentKeyID string
	removed     bool
}

// effectiveSigningKeys folds pendingSigningKeyUpdates in slice order, the last
// entry for a key ID winning, so a caller sees the state Merge will produce.
//
// Order is the whole point. The slice mixes additions and removals, and a key ID
// may appear several times in a historical proposal — registration was an upsert, so
// [remove C, save C under P] leaves C under P while the reverse leaves C gone.
// Merge replays the slice top to bottom, so only a positional fold agrees with
// what the proposal actually commits.
func (b *WriteSet) effectiveSigningKeys() map[string]effectiveSigningKey {
	effective := make(map[string]effectiveSigningKey, len(b.pendingSigningKeyUpdates))

	for _, update := range b.pendingSigningKeyUpdates {
		effective[update.keyID] = effectiveSigningKey{
			parentKeyID: update.parentKeyID,
			removed:     update.remove,
		}
	}

	return effective
}

// GetSigningKeyChildren returns the key IDs whose parent is keyID in the state
// the proposal has built so far: the committed children it has not touched, plus
// every key whose folded parent is keyID.
//
// The result feeds the revocation cascade, and hence the chain-hashed
// RevokedSigningKeyLog.cascaded_key_ids, so it must be identical on every replica
// (invariant #2). Both halves are ordered without a sort: keystore.GetChildren
// returns sorted committed children, and the pending half walks
// pendingSigningKeyUpdates, whose order is fixed by the applied proposal.
func (b *WriteSet) GetSigningKeyChildren(keyID string) []string {
	effective := b.effectiveSigningKeys()

	var children []string

	// A key the proposal touched is answered by the fold below, whatever its
	// committed parent was, so the two halves cannot both yield it.
	for _, child := range b.fsm.keyStore.GetChildren(keyID) {
		if _, touched := effective[child]; !touched {
			children = append(children, child)
		}
	}

	seen := make(map[string]struct{}, len(effective))

	for _, update := range b.pendingSigningKeyUpdates {
		if _, done := seen[update.keyID]; done {
			continue
		}

		seen[update.keyID] = struct{}{}

		if state := effective[update.keyID]; !state.removed && state.parentKeyID == keyID {
			children = append(children, update.keyID)
		}
	}

	return children
}

func (b *WriteSet) SetRequireSignatures(require bool) {
	b.pendingSigningConfigUpdate = &signingConfigUpdate{
		requireSignatures: require,
	}
}

func (b *WriteSet) SetMaintenanceMode(enabled bool) {
	b.pendingMaintenanceModeUpdate = &maintenanceModeUpdate{
		enabled: enabled,
	}
}

// GetClusterPolicy returns the effective cluster policy for the revision check:
// the update staged earlier in this proposal if any, otherwise the committed
// policy in FSMState. Never nil (NewFSMState seeds the default).
func (b *WriteSet) GetClusterPolicy() *commonpb.ClusterPolicy {
	if b.pendingClusterPolicyUpdate != nil {
		return b.pendingClusterPolicyUpdate.policy
	}

	return b.fsm.State.ClusterPolicy
}

func (b *WriteSet) SetClusterPolicy(policy *commonpb.ClusterPolicy) {
	b.pendingClusterPolicyUpdate = &clusterPolicyUpdate{
		policy: policy,
	}
}

func (b *WriteSet) GetCapabilityState() *commonpb.CapabilityState {
	if b.pendingCapabilityStateUpdate != nil {
		return b.pendingCapabilityStateUpdate
	}

	return b.fsm.State.CapabilityState
}

func (b *WriteSet) SetCapabilityState(state *commonpb.CapabilityState) {
	b.pendingCapabilityStateUpdate = state
}

func (b *WriteSet) GetSinkConfig(name string) (commonpb.SinkConfigReader, error) {
	cfg, err := b.Derived.SinkConfigs.Get(domain.SinkConfigKey{Name: name})
	// A cache miss is the documented "no sink config" outcome; any other
	// error is a real storage/cache fault and must surface (invariant #7).
	if errors.Is(err, domain.ErrNotFound) {
		return nil, nil
	}

	if err != nil || cfg == nil {
		return nil, err
	}

	return cfg.AsReader(), nil
}

func (b *WriteSet) SinkConfigChanged() bool {
	return b.sinkConfigChanged
}

// AllVolumeUpdates returns pre-purge logical updates (kept + purged + transient) captured during Merge.
// Used for delta/posting cross-check which needs purged ephemeral entries too.
func (b *WriteSet) AllVolumeUpdates() []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	return b.allVolumeUpdates
}

// KeptVolumeUpdates returns only kept volume updates (excluding ephemeral purges).
// Used for post-commit Pebble verification where purged entries are intentionally absent.
func (b *WriteSet) KeptVolumeUpdates() []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	return b.keptVolumeUpdates
}

func (b *WriteSet) GetNextSequenceID() uint64 {
	return b.NextSequenceID
}

func (b *WriteSet) GetNextAuditSequenceID() uint64 {
	return b.NextAuditSequenceID
}

func (b *WriteSet) GetLastAuditHash() []byte {
	return b.LastAuditHash
}

func (b *WriteSet) IncrementNextSequenceID() (uint64, domain.Describable) {
	id := b.NextSequenceID
	next, exhausted := domain.CheckedNextSequence(id, domain.SequenceCounterLog)
	if exhausted != nil {
		return 0, exhausted
	}

	b.NextSequenceID = next

	return id, nil
}

func (b *WriteSet) GetNextLedgerID() uint32 {
	return b.NextLedgerID
}

func (b *WriteSet) IncrementNextLedgerID() uint32 {
	id := b.NextLedgerID
	b.NextLedgerID++

	return id
}

func (b *WriteSet) GetDate() commonpb.TimestampReader {
	if b.Date == nil {
		return nil
	}

	return b.Date.AsReader()
}

// GetRaftIndex returns zero for bare recovery/test scopes. Production apply
// uses gatedScope, which overrides this with the committed entry index.
func (b *WriteSet) GetRaftIndex() uint64 { return 0 }

// SetDate updates the proposal date late in the apply cycle. The technical-
// update phase runs with `proposal.GetDate()` (raw, no HLC advance); when
// orders follow, applyProposal computes the HLC-advanced effective date and
// pushes it here so order handlers see the monotonic timestamp. The overlay
// (Derived) is preserved — only the timestamp field is rewired.
func (b *WriteSet) SetDate(date *commonpb.Timestamp) {
	b.Date = date
}

// addVolumeSideDelta extracts the net delta for one side (input or output) of a VolumePair update.
// Known values are always non-nil (preloaders send explicit 0).
// Uses the provided tmp and scratch uint256.Ints for intermediate computations to avoid heap allocations.
func addVolumeSideDelta(acc *uint256.Int, tmp *uint256.Int, scratch *uint256.Int, newKnown, oldKnown *commonpb.Uint256) {
	newKnown.IntoUint256(tmp)

	if oldKnown != nil {
		oldKnown.IntoUint256(scratch)
		tmp.Sub(tmp, scratch)
	}

	acc.Add(acc, tmp)
}

// checkDoubleEntryInvariant verifies that the sum of input deltas equals the sum of output deltas.
// This is a fundamental accounting invariant: every posting moves the same amount from a source
// account (output) to a destination account (input), so the totals must always balance.
func checkDoubleEntryInvariant(
	volumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair],
) error {
	var (
		inputSum  uint256.Int
		outputSum uint256.Int
		tmp       uint256.Int
		scratch   uint256.Int
	)

	for _, update := range volumeUpdates {
		var oldInput, oldOutput *commonpb.Uint256

		if update.Old.IsDefined() {
			if old := update.Old.Value(); old != nil {
				oldInput = old.GetInput()
				oldOutput = old.GetOutput()
			}
		}

		addVolumeSideDelta(&inputSum, &tmp, &scratch, update.New.GetInput(), oldInput)
		addVolumeSideDelta(&outputSum, &tmp, &scratch, update.New.GetOutput(), oldOutput)
	}

	if !inputSum.Eq(&outputSum) {
		return &ErrDoubleEntryInvariantViolated{
			InputSum:  inputSum.Dec(),
			OutputSum: outputSum.Dec(),
		}
	}

	return nil
}

// Numscript library operations

func (b *WriteSet) GetNumscriptLatestVersion(ledgerName string, name string) (string, error) {
	val, err := b.Derived.NumscriptVersions.Get(domain.NumscriptVersionKey{LedgerName: ledgerName, Name: name})
	// Treat a cache miss as "doesn't exist" — same pattern as GetPreparedQuery.
	// Admission emits a Declare plan for absent NumscriptVersion keys (no
	// typed-nil cache injection); the FSM-side Derived store consequently
	// returns ErrNotFound, which is the legitimate "no version recorded yet"
	// signal — not a storage failure callers should surface as ErrStorageOperation.
	if errors.Is(err, domain.ErrNotFound) {
		return "", nil
	}

	if err != nil || val == nil {
		return "", err
	}

	return val.GetVersion(), nil
}

func (b *WriteSet) PutNumscript(ledgerName string, info *commonpb.NumscriptInfo) {
	b.Derived.NumscriptVersions.Put(domain.NumscriptVersionKey{LedgerName: ledgerName, Name: info.GetName()}, &commonpb.NumscriptVersionValue{Version: info.GetVersion()})
	b.Derived.NumscriptContents.Put(domain.NumscriptEntryKey{LedgerName: ledgerName, Name: info.GetName(), Version: info.GetVersion()}, info)
}

// SetNumscriptLatestVersion sets the per-name latest pointer. Used by save to
// keep the pointer at the greatest stored semver when versions are added out
// of order.
func (b *WriteSet) SetNumscriptLatestVersion(ledgerName string, name, version string) {
	b.Derived.NumscriptVersions.Put(domain.NumscriptVersionKey{LedgerName: ledgerName, Name: name}, &commonpb.NumscriptVersionValue{Version: version})
}

func (b *WriteSet) NumscriptVersionExists(ledgerName string, name, version string) (bool, error) {
	info, err := b.Derived.NumscriptContents.Get(domain.NumscriptEntryKey{LedgerName: ledgerName, Name: name, Version: version})
	// A cache miss is the documented "version does not exist" outcome
	// (admission ensures preloading). Any other error is a real
	// storage/cache fault and must surface so the caller does not treat a
	// transient failure as absence and write a duplicate (invariant #7).
	if errors.Is(err, domain.ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	return info != nil, nil
}

func (b *WriteSet) GetNextQueryCheckpointID() uint64 {
	return b.NextQueryCheckpointID
}

func (b *WriteSet) IncrementNextQueryCheckpointID() uint64 {
	id := b.NextQueryCheckpointID
	b.NextQueryCheckpointID++

	return id
}

// SaveQueryCheckpoint stores a query checkpoint for Merge.
func (b *WriteSet) SaveQueryCheckpoint(cp *raftcmdpb.QueryCheckpointState) {
	b.pendingQueryCheckpointSaves = append(b.pendingQueryCheckpointSaves, cp)
}

// DeleteQueryCheckpoint marks a query checkpoint for deletion during Merge.
func (b *WriteSet) DeleteQueryCheckpoint(checkpointID uint64) {
	b.pendingQueryCheckpointDeletes = append(b.pendingQueryCheckpointDeletes, checkpointID)
}

// LiveQueryCheckpointCount returns how many query checkpoints would be live if
// this proposal committed now: the recovered set with this proposal's staged
// creates added and staged deletes removed. A staged delete of a checkpoint
// created earlier in the same proposal nets to zero, so the effective set is
// computed directly rather than counting saves and deletes independently. Used
// by the create handler to enforce the replicated policy cap.
func (b *WriteSet) LiveQueryCheckpointCount() uint64 {
	live := make(map[uint64]struct{}, len(b.fsm.State.LiveQueryCheckpointIDs)+len(b.pendingQueryCheckpointSaves))
	for id := range b.fsm.State.LiveQueryCheckpointIDs {
		live[id] = struct{}{}
	}

	for _, cp := range b.pendingQueryCheckpointSaves {
		live[cp.GetCheckpointId()] = struct{}{}
	}

	for _, id := range b.pendingQueryCheckpointDeletes {
		delete(live, id)
	}

	return uint64(len(live))
}

// QueryCheckpointExists reports whether the checkpoint id is live, accounting
// for this proposal's staged creates/deletes (staged wins over the recovered
// set). Used by the delete handler to reject a non-live id.
func (b *WriteSet) QueryCheckpointExists(id uint64) bool {
	if slices.Contains(b.pendingQueryCheckpointDeletes, id) {
		return false
	}

	for _, cp := range b.pendingQueryCheckpointSaves {
		if cp.GetCheckpointId() == id {
			return true
		}
	}

	_, ok := b.fsm.State.LiveQueryCheckpointIDs[id]

	return ok
}

// BloomUpdates returns the canonical keys collected during Merge for bloom filter updates.
func (b *WriteSet) BloomUpdates() *bloom.BloomUpdates {
	return &b.bloomUpdates
}

// PurgedVolumeKeys returns the keys of volumes that were purged by ephemeral purge.
// Used to exclude these keys from post-commit Pebble verification when a later entry
// in the same ApplyEntries batch purges a volume that was written by an earlier entry.
func (b *WriteSet) PurgedVolumeKeys() []domain.VolumeKey {
	return b.purgedVolumeKeys
}

// DeletedLedgerNames captures the successful deletion cascades for post-commit
// verification. ApplyResults outlive Reset, which reuses deletedLedgers' backing
// array, so the result must own its slice.
func (b *WriteSet) DeletedLedgerNames() []string {
	return slices.Clone(b.deletedLedgers)
}

// TransientVolumes returns the unique transient (account, asset, color)
// volumes per ledger, collected during Merge from the transient volume
// partition.
func (b *WriteSet) TransientVolumes() map[string][]*commonpb.TouchedVolume {
	return b.transientVolumes
}

// collectUniqueVolumes extracts unique (account, asset, color) tuples per
// ledger from volume updates and emits them as deterministically-ordered
// commonpb.TouchedVolume slices. Color is part of the identity so two color
// buckets of the same (account, asset) stay distinct in the audit log.
func collectUniqueVolumes(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) map[string][]*commonpb.TouchedVolume {
	type accAssetColor struct{ Account, Asset, Color string }
	seen := make(map[string]map[accAssetColor]struct{})

	for _, update := range updates {
		ledgerName := update.Key.LedgerName
		k := accAssetColor{Account: update.Key.Account, Asset: update.Key.Asset, Color: update.Key.Color}

		if seen[ledgerName] == nil {
			seen[ledgerName] = make(map[accAssetColor]struct{})
		}

		seen[ledgerName][k] = struct{}{}
	}

	result := make(map[string][]*commonpb.TouchedVolume, len(seen))
	for ledgerName, vols := range seen {
		list := make([]accAssetColor, 0, len(vols))
		for k := range vols {
			list = append(list, k)
		}

		sort.Slice(list, func(a, b int) bool {
			if list[a].Account != list[b].Account {
				return list[a].Account < list[b].Account
			}
			if list[a].Asset != list[b].Asset {
				return list[a].Asset < list[b].Asset
			}

			return list[a].Color < list[b].Color
		})

		out := make([]*commonpb.TouchedVolume, len(list))
		for i, k := range list {
			out[i] = &commonpb.TouchedVolume{Account: k.Account, Asset: k.Asset, Color: k.Color}
		}

		result[ledgerName] = out
	}

	return result
}

// WriteSet is the raw engine — it does NOT implement processing.Scope by
// itself (no CheckCoverage). Handlers always see a gatedScope wrapping
// a *WriteSet (built via NewScopeFactory). Keeping the coverage concept
// off the engine means a future engine implementation (or a test fake)
// cannot accidentally route around the gate.
