package dal

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/wal"
	"github.com/dustin/go-humanize"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/invariants"

	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
)

// ErrStoreClosed is returned when a store operation is attempted after the
// Pebble database has been closed. This prevents panics during shutdown races.
var ErrStoreClosed = errors.New("store closed")

const (
	liveDir = "live"
	// liveStagingDir is where RestoreCheckpoint builds the new database
	// before publishing it. Hard-link, pebble.Open, persisted-config
	// rewrite, flush, and re-checkpoint all happen inside `live.staging/`.
	// Only once every post-open step succeeds do we `rename(live.staging,
	// live)` — that rename is the single atomic commit point of the
	// restore. Until it happens, `live/` does not exist, so a crash
	// anywhere in the build phase is unambiguous on the next boot: the
	// presence of `live/` means "restore committed", its absence (with
	// `live.discard/` present) means "restore aborted, revert to discard".
	liveStagingDir = "live.staging"
	// liveDiscardDir is the rename-aside name used by RestoreCheckpoint as
	// a rollback point. The restore renames `live/` -> `live.discard/`
	// before building the new database under `live.staging/`. If any step
	// fails before the staging->live publish, we drop staging and rename
	// `live.discard/` back to `live/`. After a successful publish the
	// `live.discard/` directory is removed.
	liveDiscardDir          = "live.discard"
	checkpointsDir          = "checkpoints"
	temporaryCheckpointsDir = "tmp"
	// incomingCheckpointDir sits at the dataDir top level (sibling of
	// checkpointsDir) so that checkpointsDir contains only numbered
	// checkpoint dirs. Same filesystem → ActivateIncomingRestore's
	// Rename(incoming, checkpoints/<id>) stays atomic.
	incomingCheckpointDir = "incoming-checkpoint"
)

// ScanLatestCheckpointID scans the checkpoints directory and returns the highest
// numeric checkpoint ID found and whether any checkpoint exists.
func ScanLatestCheckpointID(dataDir string) (latestID uint64, found bool, err error) {
	dir := filepath.Join(dataDir, checkpointsDir)

	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}

		return 0, false, fmt.Errorf("reading checkpoints directory: %w", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		id, err := strconv.ParseUint(entry.Name(), 10, 64)
		if err != nil {
			// Defensive: no producer writes non-numeric children to
			// checkpointsDir, but tolerate foreign artifacts (.DS_Store,
			// editor scratch files) instead of failing boot.
			continue
		}

		if !found || id > latestID {
			latestID = id
			found = true
		}
	}

	return latestID, found, nil
}

// PendingRestoreCheckpoint reports whether normal startup would seed the live
// store from checkpoint 0. An existing live store or its rollback copy wins
// over a checkpoint, just as in NewStore.
func PendingRestoreCheckpoint(dataDir string) (bool, error) {
	for _, name := range []string{liveDir, liveDiscardDir} {
		if _, err := os.Stat(filepath.Join(dataDir, name)); err == nil {
			return false, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("checking %s directory: %w", name, err)
		}
	}

	id, found, err := ScanLatestCheckpointID(dataDir)

	return found && id == 0, err
}

// ValidateFreshRestoreTarget reports whether dataDir is safe to restore into,
// reclaiming the one tolerable leftover. A restore stages a checkpoint and a
// RESTORED marker; the next boot aligns the new raft log's WAL snapshot with
// the store the marker describes. Normal startup prefers an existing live/
// database over checkpoints, so restoring into a dir that already carries one
// (or leftovers of an in-flight RestoreCheckpoint) would boot the STALE store
// under the marker's boundary — a silent store/marker misalignment.
//
// The tolerated exception: exactly checkpoints/0 with no live database and —
// the caller must have verified this first — no RESTORED marker. Only a
// finalize that died between checkpoint placement and its marker (the
// restore's commit point) produces that state; the orphan is removed so the
// restore can run again instead of being permanently refused. Any other
// checkpoint layout is refused.
func ValidateFreshRestoreTarget(dataDir string) error {
	for _, dir := range []string{liveDir, liveStagingDir, liveDiscardDir} {
		if _, err := os.Stat(filepath.Join(dataDir, dir)); err == nil {
			return fmt.Errorf("restore requires a fresh data directory: %s/ already exists in %s", dir, dataDir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("checking %s directory: %w", dir, err)
		}
	}

	latestID, hasCheckpoint, err := ScanLatestCheckpointID(dataDir)
	if err != nil {
		return fmt.Errorf("scanning data directory: %w", err)
	}

	if !hasCheckpoint {
		return nil
	}

	if latestID != 0 {
		return fmt.Errorf("restore requires a fresh data directory: checkpoints already exist in %s", dataDir)
	}

	if err := os.RemoveAll(filepath.Join(dataDir, checkpointsDir)); err != nil {
		return fmt.Errorf("reclaiming half-finalized restore checkpoint: %w", err)
	}

	return nil
}

// Store is a Pebble implementation of dal.Store
// It stores balances and account metadata.
type Store struct {
	dbMu              sync.RWMutex // protects DB lifecycle (RestoreCheckpoint, Close)
	incarnationMu     sync.Mutex   // serializes first creation of the local SST namespace ID
	snapshotMu        sync.Mutex   // serializes checkpoint creation (currentCheckPoint counter)
	db                *pebble.DB
	opts              *pebble.Options
	logger            logging.Logger
	dataDir           string
	currentCheckPoint uint64
	oldestCheckpoint  uint64
	maxCheckpoints    int
	stallState        *WriteStallState
	iopsCounters      *IOPSCounters
	sstPrehasher      *sstPrehasher

	queryCheckpointMu       sync.Mutex
	queryCheckpointReaders  map[uint64]uint64
	deletedQueryCheckpoints map[uint64]struct{}
}

// getDB returns the current pebble.DB.
// Callers that create iterators (NewIter) must hold
// dbMu.RLock to prevent RestoreCheckpoint/Close from closing the DB
// between the read and the iterator creation.
func (s *Store) getDB() *pebble.DB {
	return s.db
}

// WriteStallWaitCh returns a channel that blocks while Pebble is in a write stall.
// When not stalled, the channel is already closed (non-blocking).
// Safe to call on stores opened read-only (returns a pre-closed channel).
func (s *Store) WriteStallWaitCh() <-chan struct{} {
	if s.stallState == nil {
		ch := make(chan struct{})
		close(ch)

		return ch
	}

	return s.stallState.WaitCh()
}

// IsWriteStalled returns true if Pebble is currently in a write stall.
// Safe to call on stores opened read-only (always returns false).
func (s *Store) IsWriteStalled() bool {
	if s.stallState == nil {
		return false
	}

	return s.stallState.IsStalled()
}

// Key prefixes for Pebble storage. Every key starts with a 2-byte prefix:
// [zone_byte][sub_prefix_byte][...payload...].
//
// Zone bytes (first byte of every key):
//
//	0x01  Attributes   — derived data (volumes, metadata, transactions, ...).
//	0x02  Cache        — in-memory cache snapshot persisted before checkpoints.
//	0x03  Per-ledger   — per-ledger config/state (prepared queries, reversions, mirror).
//	0x04  History            — permanent history (log references and audit entries/items).
//	0x05  Idempotency        — TTL-managed idempotency keys (evicted by Raft command).
//	0x06  Global             — state retained across a cross-cluster restore.
//	0x07  ClusterTransient   — FSM-tracked state that has no meaning after restore (backup jobs, future ephemeral state).
//	0x08  ClusterPersistent  — durable node/cluster-local state, discarded on cross-cluster restore.
//	0x09  Bucket             — reserved for bucket-prefixed keys.
//	0x0A..0xFF               — reserved for future zones.

// Zone bytes — first byte of every Pebble key.
const (
	ZoneAttributes  byte = 0x01
	ZoneCache       byte = 0x02
	ZonePerLedger   byte = 0x03
	ZoneHistory     byte = 0x04
	ZoneIdempotency byte = 0x05
	ZoneGlobal      byte = 0x06
	// ZoneClusterTransient holds FSM state that is meaningful only inside
	// the current cluster's process lifetime. Survives snapshot/restore
	// WITHIN the same cluster (so a follower catching up via
	// InstallSnapshot rebuilds the right in-memory view), but is wiped at
	// FinalizeRestore on the receiving cluster — otherwise a backup taken
	// while a job was RUNNING would carry that entry into the restored
	// cluster, locking the destination forever.
	//
	// New writers in this zone must accept that their data does not
	// survive a cross-cluster restore. Everything operator-facing
	// (cluster config, signing keys, …) stays in
	// ZoneGlobal.
	ZoneClusterTransient byte = 0x07
	// ZoneClusterPersistent survives ordinary restarts and in-cluster snapshot
	// installation, but is discarded as a whole on cross-cluster restore.
	ZoneClusterPersistent byte = 0x08
	ZoneBucket            byte = 0x09
)

// Attribute sub-prefixes (zone 0x01) reuse the canonical attribute codes.
const (
	SubAttrVolume             = attrcode.Volume
	SubAttrMetadata           = attrcode.Metadata
	SubAttrTransaction        = attrcode.Transaction
	SubAttrLedger             = attrcode.Ledger
	SubAttrBoundary           = attrcode.Boundary
	SubAttrReference          = attrcode.Reference
	SubAttrLedgerMetadata     = attrcode.LedgerMetadata
	SubAttrSinkConfig         = attrcode.SinkConfig
	SubAttrNumscriptVersion   = attrcode.NumscriptVersion
	SubAttrNumscriptContent   = attrcode.NumscriptContent
	SubAttrPreparedQuery      = attrcode.PreparedQuery
	SubAttrIndex              = attrcode.Index
	SubAttrAccountIncarnation = attrcode.AccountIncarnation
)

// Cache sub-prefixes (zone 0x02).
// Attribute entries reuse SubAttr* codes: [ZoneCache][gen][SubAttr*][U128].
const (
	SubCacheGenMeta byte = 0x00 // [ZoneCache][gen][SubCacheGenMeta] → CacheGenerationMeta
	SubCacheMeta    byte = 0xFF // [ZoneCache][SubCacheMeta] → CacheSnapshotMeta (global)
)

// Per-ledger sub-prefixes (zone 0x03).
const (
	SubPLReversions       byte = 0x01
	SubPLPreparedQuery    byte = 0x02
	SubPLMirrorSourceHead byte = 0x03
	SubPLMirrorStatus     byte = 0x04
)

// History sub-prefixes (zone 0x04).
const (
	SubHistoryLog       byte = 0x01 // [ZoneHistory][SubHistoryLog][log_seq BE 8] → Log
	SubHistoryAudit     byte = 0x02 // [ZoneHistory][SubHistoryAudit][audit_seq BE 8] → AuditEntry
	SubHistoryAuditItem byte = 0x03 // [ZoneHistory][SubHistoryAuditItem][audit_seq BE 8][order_idx BE 4] → AuditItem
)

// Idempotency sub-prefixes (zone 0x05).
const (
	SubIdempKeys    byte = 0x01
	SubIdempTimeIdx byte = 0x02
)

// Global and cluster-persistent sub-prefixes. Existing sub-prefix numbers are
// retained; the zone byte determines their restore lifetime.
// CurrentStorageSchemaVersion fences account incarnations, the signing-key row,
// the audit hash, and the removed incremental backup Raft order.
const CurrentStorageSchemaVersion uint32 = 4

const (
	SubGlobLastAppliedIndex     byte = 0x01
	SubGlobLastAppliedTimestamp byte = 0x02
	SubGlobLedgerInfo           byte = 0x03
	// SubGlobSigningKey stores one length-framed algorithm, public key and parent.
	SubGlobSigningKey            byte = 0x04
	SubGlobSigningConfig         byte = 0x05
	SubGlobSinkCursor            byte = 0x06
	SubGlobEventsConfig          byte = 0x07
	SubGlobSinkStatus            byte = 0x08
	SubGlobMaintenanceMode       byte = 0x09
	SubGlobQueryCheckpoint       byte = 0x0A
	SubGlobNextQueryCheckpointID byte = 0x0B
	// SubGlobPersistedConfig is the boot-validation anchor in
	// ZoneClusterPersistent. Boot explicitly detects the old ZoneGlobal anchor
	// and rejects old schema stores before interpreting other keys.
	SubGlobPersistedConfig         byte = 0x0C
	SubGlobQueryCheckpointSchedule byte = 0x0D
	SubGlobClusterConfig           byte = 0x0E
	SubGlobBloom                   byte = 0x0F
	SubGlobNextLedgerID            byte = 0x10
	// SubGlobPeers stores Raft cluster membership (one entry per voter or
	// learner): [ZoneClusterPersistent][SubGlobPeers][node_id BE 8] → raftcmdpb.PeerAddress.
	// Mutations are driven by the Raft ConfChange apply path; the node
	// reloads from this prefix at boot so the bootstrap voter and every
	// other peer survive restarts without relying on the WAL snapshot
	// payload (EN-1413).
	SubGlobPeers byte = 0x11
	// SubGlobRemovedMembers stores the removed-member registry (EN-1045):
	// [ZoneClusterPersistent][SubGlobRemovedMembers][node_id BE 8][instance_id 16] →
	// raftcmdpb.RemovedMemberEntry. Written atomically with the peer row
	// delete on ConfChangeRemoveNode (consensus and force paths), read by
	// JoinAsLearner admission and checkAndPromoteLearners to prevent a
	// still-alive removed pod from rejoining and being auto-promoted. See
	// docs/technical/architecture/subsystems/consensus/removed-member-registry.md.
	SubGlobRemovedMembers byte = 0x12
	// SubGlobClusterPolicy keeps flag-derived configuration at its original key.
	// RC.7 stores independent replicated activations in SubGlobCapabilityState.
	SubGlobClusterPolicy byte = 0x13
	// SubGlobLastIdempotencyEvictionCutoff stores the monotonic high-water scan
	// horizon of every applied IdempotencyEviction: [ZoneGlobal][…] → uint64 BE
	// (wall-clock microseconds — the leader's eviction cutoff, not an HLC
	// timestamp). It marks how far the leader has scanned, not a frontier below
	// which every outcome is evicted (a tick's scan is batch-bounded). The preload
	// re-injection gate reads it — not the wall-clock-lagging HLC — as a skip hint;
	// correctness rests on the in-memory map, not on this cutoff being exact.
	SubGlobLastIdempotencyEvictionCutoff byte = 0x14
	// SubGlobAuditKey is the once-initialized Raft-replicated secret used to
	// authenticate audit history. It is part of checkpoints, unlike the
	// operational cluster identity removed during restore preparation.
	SubGlobAuditKey byte = 0x15
	// SubGlobBloomProjectionSeal proves that persisted Bloom blocks were built
	// from a complete scan. It lives outside SubGlobBloom so the prior binary's
	// block reader ignores it during rollback.
	SubGlobBloomProjectionSeal byte = 0x16
	SubGlobCapabilityState     byte = 0x18
	// SubGlobForceRemoveIntent stores the leader-local recovery intent before
	// an unlogged force removal mutates Raft membership.
	SubGlobForceRemoveIntent byte = 0x19
)

// ClusterTransient sub-prefixes (zone 0x07).
const (
	// SubTransientBackupJob holds active backup jobs keyed by
	// destination_key. The destination_key is canonicalised so two
	// requests targeting byte-equal destinations land on the same slot
	// (mutual exclusion).
	// [ZoneClusterTransient][SubTransientBackupJob][destination_key] → BackupJob proto.
	SubTransientBackupJob byte = 0x01
	// SubTransientBackupJobHistory keeps terminal backup records
	// (Complete / Fail). Sorted by completion applied-index so callers
	// can read the most recent N entries in O(1) seek; the destination
	// key suffix breaks ties when two jobs terminate at the same applied
	// index.
	// [ZoneClusterTransient][SubTransientBackupJobHistory][completed_at_index BE 8][destination_key] → BackupJob proto.
	SubTransientBackupJobHistory byte = 0x02
	// SubTransientDrainState is the first Raft-ordered shutdown barrier.
	// It survives in-cluster recovery/snapshot sync and is cleared when a
	// backup is restored into a different cluster.
	SubTransientDrainState byte = 0x03
	// Published checkpoint metadata is technical cluster state. It is removed
	// by cross-cluster restore, unlike the checkpoint's business data.
	SubTransientBackupPublishedDestination byte = 0x04
	// 0x05 was used for the duplicate per-node backup publication record.
)

// ---------------------------------------------------------------------------
// Canonical key encoding constants.
// ---------------------------------------------------------------------------

// Canonical key separators used inside attribute canonical keys
// to delimit volume and metadata sub-keys.
// These must be BELOW all valid address-character bytes (lowest is '0' = 0x30)
// so that Pebble key order matches lexicographic address order.
const (
	CanonicalKeySepVolume      byte = 0x00
	CanonicalKeySepMetadata    byte = 0x01
	CanonicalKeySepTransaction byte = 0x02
)

// LedgerNameFixedSize is the fixed-width (zero-padded) block reserved for the
// ledger name in every ledger-scoped canonical key. Fixed width lets the
// Pebble Comparer split keys at a constant offset (bloom prefix, range
// bounds, ImmediateSuccessor) without parsing a length prefix on every
// comparison. Callers MUST validate the upstream name length against this
// limit to avoid silent truncation collisions.
//
// The value tracks invariants.LedgerNameMaxLength: the storage layout
// reserves exactly the maximum length imposed by the Formance-wide
// ledger-name invariant. Keep both numbers in lockstep — never let storage
// allow more bytes than admission accepts.
const LedgerNameFixedSize = invariants.LedgerNameMaxLength

// PrefixUpperBound returns the smallest key strictly greater than every key
// having prefix as a prefix — the exclusive upper bound of a prefix scan.
// Returns nil when prefix is empty or all 0xFF, which Pebble reads as "no upper
// bound", the correct answer when the prefix runs to the end of the key space.
//
// Use this, never a run of 0xFF bytes appended to the prefix. Pebble's
// IterOptions.UpperBound is EXCLUSIVE, so appending eight 0xFF bytes to a
// sequence-keyed prefix produces a bound byte-identical to the key at
// math.MaxUint64 and silently drops exactly that row. That is not a theoretical
// position: sequences arrive from restore streams and can be corrupted in
// place, and a scan that cannot see the row cannot report it either.
//
// The returned slice is freshly allocated and never aliases prefix.
func PrefixUpperBound(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)

	for i, v := range slices.Backward(end) {
		if v != 0xFF {
			end[i]++

			return end[:i+1]
		}
	}

	return nil
}

// ZonePrefixUpperBound returns the exclusive upper bound covering every key
// under the two-byte [zone][sub] prefix — the two-byte convenience form of
// PrefixUpperBound, and the bound every sequence-keyed zone scan wants.
//
// A two-byte successor sorts strictly below every key in the next sub-prefix,
// all of which carry a suffix, so the bound admits the whole prefix and nothing
// beyond it. Carries into zone when sub is 0xFF, and returns nil ("no upper
// bound") when both are.
func ZonePrefixUpperBound(zone, sub byte) []byte {
	return PrefixUpperBound([]byte{zone, sub})
}

// NewStore creates a new Store instance.
func NewStore(
	dataDir string,
	logger logging.Logger,
	meter metric.Meter,
	cfg Config,
) (*Store, error) {
	return newStore(dataDir, logger, meter, cfg, false)
}

// NewEphemeralStore opens a disposable store without a WAL. It must not be
// used for Raft-backed state, where peer membership needs durable writes.
func NewEphemeralStore(dataDir string, logger logging.Logger, meter metric.Meter, cfg Config) (*Store, error) {
	return newStore(dataDir, logger, meter, cfg, true)
}

func newStore(dataDir string, logger logging.Logger, meter metric.Meter, cfg Config, disableWAL bool) (*Store, error) {
	stallState := NewWriteStallState()
	pebbleLogger := NewPebbleLogger(logger)
	sstPrehasher := newSSTPrehasher(filepath.Join(dataDir, liveDir), logger)

	opts := &pebble.Options{
		Logger:             pebbleLogger,
		FormatMajorVersion: pebble.FormatNewest,
		EventListener:      newStoreEventListener(logger, pebbleLogger, meter, stallState, sstPrehasher),
		// 1) Absorb more writes before flush => fewer SST files, fewer compactions.
		MemTableSize:                cfg.MemTableSize,
		MemTableStopWritesThreshold: cfg.MemTableStopWritesThreshold,

		// 2) Control L0 pressure (main source of compactions/churn in write-heavy workloads).
		L0CompactionThreshold: cfg.L0CompactionThreshold,
		L0StopWritesThreshold: cfg.L0StopWritesThreshold,
		LBaseMaxBytes:         cfg.LBaseMaxBytes,
		Cache:                 pebble.NewCache(cfg.CacheSize),

		// 3) Table sizes and compression (per-level, configurable).
		TargetFileSizes: cfg.BuildTargetFileSizes(),
		Levels:          cfg.BuildLevels(),

		// 4) Smooth IO during flush/compactions.
		BytesPerSync:    cfg.BytesPerSync,
		WALBytesPerSync: cfg.WALBytesPerSync,

		// 5) Compaction concurrency: OK but not too high (otherwise you saturate IO).
		CompactionConcurrencyRange: func() (int, int) {
			n := cfg.MaxConcurrentCompactions

			return n, n
		},

		// 6) WAL configuration
		WALMinSyncInterval: func() time.Duration { return cfg.WALMinSyncInterval },
		DisableWAL:         disableWAL,
	}

	// 7) WAL failover: automatically switch WAL writes to a secondary directory
	// when the primary disk has high latency. Pebble monitors latency and
	// switches back when the primary is healthy again.
	if cfg.WALFailoverDir != "" {
		if err := os.MkdirAll(cfg.WALFailoverDir, 0o750); err != nil {
			return nil, fmt.Errorf("creating WAL failover directory: %w", err)
		}

		opts.WALFailover = &pebble.WALFailoverOptions{
			Secondary: wal.Dir{
				FS:      vfs.Default,
				Dirname: cfg.WALFailoverDir,
			},
			// Use Pebble defaults for all thresholds:
			// - UnhealthyOperationLatencyThreshold: 100ms
			// - PrimaryDirProbeInterval: 1s
			// - HealthyProbeLatencyThreshold: 25ms
			// - HealthyInterval: 15s
			// - ElevatedWriteStallThresholdLag: 60s
		}
	}

	// 8) VFS wrapper for IOPS counting.
	iopsCounters := &IOPSCounters{}
	opts.FS = NewMetricsFS(vfs.Default, iopsCounters)

	// 9) Enable columnar blocks (required for value separation, also improves scans).
	opts.Experimental.EnableColumnarBlocks = func() bool { return true }

	// 10) Value separation: store large values in blob files to reduce compaction IO.
	if cfg.ValueSeparation.Enabled {
		vs := cfg.ValueSeparation
		opts.Experimental.ValueSeparationPolicy = func() pebble.ValueSeparationPolicy {
			return pebble.ValueSeparationPolicy{
				Enabled:               true,
				MinimumSize:           vs.MinimumSize,
				MaxBlobReferenceDepth: vs.MaxBlobReferenceDepth,
				RewriteMinimumAge:     vs.RewriteMinimumAge,
				TargetGarbageRatio:    vs.TargetGarbageRatio,
			}
		}
	}

	var (
		db  *pebble.DB
		err error
	)

	liveDir := filepath.Join(dataDir, liveDir)

	// Reconcile any leftover live.discard/ from a crashed RestoreCheckpoint.
	// This runs before any other stat on live/ so we observe the recovered
	// state rather than the mid-restore state.
	if err := reconcileLiveAfterRestore(dataDir, logger); err != nil {
		return nil, fmt.Errorf("reconciling live directory after restore: %w", err)
	}

	// With incremental 0xFF cache persistence, the live/ directory is always
	// up-to-date after each Pebble batch commit. On restart we open it directly
	// — no checkpoint hard-linking needed. Checkpoints are only used for
	// follower sync (SynchronizeWithLeader) and as a safety fallback.
	//
	// Special case: after a restore/bootstrap, live/ does not exist but a
	// checkpoint does. In that case, hard-link the checkpoint to live/.
	_, liveDirErr := os.Stat(liveDir)

	// Scan the checkpoints directory to find the latest checkpoint ID.
	// The ID is derived from the highest-numbered directory in checkpoints/.
	latestCheckpointID, hasCheckpoint, err := ScanLatestCheckpointID(dataDir)
	if err != nil {
		return nil, fmt.Errorf("scanning checkpoints: %w", err)
	}

	if liveDirErr != nil {
		// live/ does not exist. Check if a checkpoint exists (restore/bootstrap path).
		// Gate on hasCheckpoint, not latestCheckpointID > 0: a restore writes the
		// base checkpoint as ID 0, which must still be adopted here.
		if hasCheckpoint {
			checkpointPath := filepath.Join(dataDir, checkpointsDir, strconv.FormatUint(latestCheckpointID, 10))

			logger.Infof("No live directory found, restoring from checkpoint %d", latestCheckpointID)

			if err = HardLink(checkpointPath, liveDir); err != nil {
				return nil, fmt.Errorf("hard linking checkpoint to live directory: %w", err)
			}
		} else {
			logger.Infof("No live directory found, creating new database in %s", liveDir)
		}
	} else {
		logger.Infof("Opening existing database from %s", liveDir)
	}

	openStart := time.Now()

	db, err = pebble.Open(liveDir, opts)
	if err != nil {
		return nil, fmt.Errorf("opening pebble database: %w", err)
	}

	m := db.Metrics()
	logger.WithFields(map[string]any{
		"duration":               time.Since(openStart).String(),
		"l0FileCount":            m.Levels[0].TablesCount,
		"l0Size":                 m.Levels[0].TablesSize,
		"l0SizeHuman":            humanize.IBytes(uint64(max(m.Levels[0].TablesSize, 0))), // #nosec G115 -- Clamp bytes below by zero.
		"l1FileCount":            m.Levels[1].TablesCount,
		"l1Size":                 m.Levels[1].TablesSize,
		"l1SizeHuman":            humanize.IBytes(uint64(max(m.Levels[1].TablesSize, 0))), // #nosec G115 -- Clamp bytes below by zero.
		"memTableCount":          m.MemTable.Count,
		"memTableSize":           m.MemTable.Size,
		"memTableSizeHuman":      humanize.IBytes(m.MemTable.Size),
		"compactionCount":        m.Compact.Count,
		"compactionDebt":         m.Compact.InProgressBytes,
		"compactionDebtHuman":    humanize.IBytes(uint64(max(m.Compact.InProgressBytes, 0))), // #nosec G115 -- Clamp bytes below by zero.
		"compactionEstDebt":      m.Compact.EstimatedDebt,
		"compactionEstDebtHuman": humanize.IBytes(m.Compact.EstimatedDebt),
		"walFilesCount":          m.WAL.Files,
		"walSize":                m.WAL.Size,
		"walSizeHuman":           humanize.IBytes(m.WAL.Size),
		"totalLevelsSize":        m.DiskSpaceUsage(),
		"totalLevelsSizeHuman":   humanize.IBytes(m.DiskSpaceUsage()),
	}).Infof("Pebble database opened — LSM state")

	// Calculate the oldest checkpoint that should exist
	// based on latest checkpoint and max checkpoints configuration
	var oldestCheckpoint uint64
	if cfg.MaxCheckpoints >= 0 {
		keep := uint64(cfg.MaxCheckpoints)
		if latestCheckpointID >= keep {
			oldestCheckpoint = latestCheckpointID - keep + 1
		}
	}

	store := &Store{
		opts:                    opts,
		logger:                  logger.WithField("cmp", "pebble"),
		dataDir:                 dataDir,
		currentCheckPoint:       latestCheckpointID,
		oldestCheckpoint:        oldestCheckpoint,
		maxCheckpoints:          cfg.MaxCheckpoints,
		stallState:              stallState,
		iopsCounters:            iopsCounters,
		sstPrehasher:            sstPrehasher,
		queryCheckpointReaders:  make(map[uint64]uint64),
		deletedQueryCheckpoints: make(map[uint64]struct{}),
	}

	if _, err = iopsCounters.RegisterMetrics(meter); err != nil {
		_ = db.Close()

		return nil, fmt.Errorf("registering IOPS metrics: %w", err)
	}
	store.db = db

	// Clean up any orphaned backup checkpoints from a previous crash
	store.cleanupTemporaryCheckpoints()

	// Clean up any partial incoming checkpoint left by a crash during follower sync
	store.cleanupIncomingRestore()

	return store, nil
}

func newStoreEventListener(logger logging.Logger, pebbleLogger pebble.Logger, meter metric.Meter, stallState *WriteStallState, prehasher *sstPrehasher) *pebble.EventListener {
	events := NewPebbleEventLogger(logger, "live")
	// TeeEventListener fills nil callbacks with no-ops. Install Pebble's fatal
	// corruption handler first so composing metrics and logs cannot silence it.
	events.EnsureDefaults(pebbleLogger)
	listener := pebble.TeeEventListener(*NewMetricsListener(meter, stallState), *events)
	listener = pebble.TeeEventListener(listener, *prehasher.listener())

	return &listener
}

// DataDir returns the base data directory path for this store.
func (s *Store) DataDir() string {
	return s.dataDir
}

// PauseSSTPrehash avoids hashing a new SST concurrently with the backup's
// checkpoint walk. Pauses nest for backups to different destinations.
func (s *Store) PauseSSTPrehash() {
	if s.sstPrehasher != nil {
		s.sstPrehasher.beginBackup()
	}
}

// ResumeSSTPrehash starts hashing new completed SSTs after the first backup.
// Nodes that have never executed a backup do no extra IO.
func (s *Store) ResumeSSTPrehash() {
	if s.sstPrehasher != nil {
		s.sstPrehasher.endBackup()
	}
}

// LookupPrehashedSST returns a digest only when the checkpoint file is the
// same physical SST that the background worker read. A miss is safe and causes
// the backup to hash the checkpoint file in its normal path.
func (s *Store) LookupPrehashedSST(name string, checkpointInfo os.FileInfo) (string, bool) {
	if s.sstPrehasher == nil {
		return "", false
	}

	return s.sstPrehasher.lookup(name, checkpointInfo)
}

// Flush forces a flush of Pebble's memtables to SSTs on disk.
func (s *Store) Flush() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return ErrStoreClosed
	}

	return db.Flush()
}

// SyncWAL forces an fsync of Pebble's WAL. After this call returns, every
// batch.Commit(NoSync) issued before SyncWAL was invoked is durable on disk.
// It does not flush memtables to SSTs — strictly a WAL fsync.
//
// Used by node.doMaintenance to establish the durability invariant
// "WAL snapshot index <= durable Pebble applied index" before creating a
// Raft WAL snapshot or compacting the Raft WAL. Without it, a power loss
// could leave the WAL snapshot referencing entries that were only in
// Pebble's unsynced memtable, and a subsequent Compact could erase those
// entries from the WAL too — making them unrecoverable from any source.
func (s *Store) SyncWAL() error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return ErrStoreClosed
	}

	return db.LogData(nil, &pebble.WriteOptions{Sync: true})
}

// WarmSystemKeys preloads the system/config key zones into Pebble's block
// cache. This covers [0xE0, 0xF1) and [0xF2, 0xFF) — everything except the
// bulky attributes zone (0xF1) which contains volumes and metadata. This is
// fast (few keys) and should run synchronously before NewMachine so that FSM
// startup reads hit warm cache.
func (s *Store) WarmSystemKeys() {
	s.logger.Infof("Starting system key warmup...")

	start := time.Now()
	db := s.getDB()

	ranges := [][2]byte{
		{ZonePerLedger, ZonePerLedger + 1},                 // zone 0x03 (per-ledger system keys)
		{ZoneGlobal, ZoneGlobal + 1},                       // zone 0x06 (global system keys)
		{ZoneClusterPersistent, ZoneClusterPersistent + 1}, // zone 0x08 (local durable keys)
	}

	var totalKeys int64

	for _, r := range ranges {
		rangeStart := time.Now()

		keys, err := s.warmRange(db, r[0], r[1])
		if err != nil {
			s.logger.WithFields(map[string]any{"error": err}).
				Errorf("System key warmup failed")

			return
		}

		totalKeys += keys
		s.logger.WithFields(map[string]any{
			"range":    fmt.Sprintf("[0x%02X, 0x%02X)", r[0], r[1]),
			"keys":     keys,
			"duration": time.Since(rangeStart).String(),
		}).Infof("System key warmup range done")
	}

	s.logger.WithFields(map[string]any{
		"duration": time.Since(start).String(),
		"keys":     totalKeys,
	}).Infof("System key warmup complete")
}

// WarmBlockCache iterates the attributes zone [ZoneAttributes, ZoneAttributes+1) to preload
// Pebble's block cache. This is the heavyweight warmup (volumes, metadata,
// etc.) and should run in the background after servers are listening.
func (s *Store) WarmBlockCache() {
	start := time.Now()

	s.dbMu.RLock()
	db := s.getDB()

	keys, err := s.warmRange(db, ZoneAttributes, ZoneAttributes+1)
	s.dbMu.RUnlock()
	if err != nil {
		s.logger.WithFields(map[string]any{"error": err}).
			Errorf("Block cache warmup failed")

		return
	}

	m := db.Metrics()
	s.logger.WithFields(map[string]any{
		"duration":        time.Since(start).String(),
		"keys":            keys,
		"blockCacheSize":  m.BlockCache.Size,
		"blockCacheCount": m.BlockCache.Count,
	}).Infof("Block cache warmup complete (attributes zone)")
}

// warmRange iterates [lower, upper) reading every value to populate the block cache.
func (s *Store) warmRange(db *pebble.DB, lower, upper byte) (int64, error) {
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{lower},
		UpperBound: []byte{upper},
	})
	if err != nil {
		return 0, fmt.Errorf("creating warmup iterator [0x%02X, 0x%02X): %w", lower, upper, err)
	}

	defer func() { _ = iter.Close() }()

	var keys int64

	for iter.First(); iter.Valid(); iter.Next() {
		if _, err := iter.ValueAndErr(); err != nil {
			return keys, fmt.Errorf("warmup value read error at key %d: %w", keys, err)
		}

		keys++
	}

	if err := iter.Error(); err != nil {
		return keys, fmt.Errorf("warmup iterator error: %w", err)
	}

	return keys, nil
}

// CloseSafe runs a Pebble close, turning a panic out of it into an error.
// In Pebble v2.1.x, DB.Close panics with "element has outstanding references"
// in genericcache/shard.Close when a file cache reference is still held.
//
// This is caused by a caller retaining a Pebble read resource past the lock
// that protects the DB's lifetime, not by anything internal to Pebble. The
// known instance was (*Store).Get handing back Pebble's closer — a live
// *pebble.Iterator on an SST-backed lookup — after releasing dbMu.RLock
// (EN-2072); see the PebbleGetter contract in reader.go.
//
// An earlier version of this comment blamed a race in Pebble's
// collectTableStats goroutine. That explanation is wrong: DB.Close waits on
// d.mu.tableStats.loading (db.go:1716) and workers gate on d.closed
// (table_stats.go:78), so a stats worker can neither start after close nor
// still be running when the file cache is closed. The upstream PRs it cited
// (5813, 5854) fix unrelated problems — a shutdown hang and a leaked
// range-deletion iterator holding block memory, not a file cache reference.
//
// This remains a containment net, not a fix: a recovered panic leaves the rest
// of DB.Close unrun (objProvider.Close and the checks after it), and DB.Close
// accumulates errors as it goes, so reaching the panic does not prove the
// earlier steps succeeded. The directory lock is not among the steps left
// unrun: DB.Close releases it (db.go:1737) before it closes the file cache
// (db.go:1807), where this panic originates, so a recovered close panic never
// leaves the directory locked. Fix the offending caller; do not rely on this.
func CloseSafe(closeFn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic during DB close (recovered): %v", r)
		}
	}()

	return closeFn()
}

// Close closes the Pebble database.
func (s *Store) Close() error {
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if s.sstPrehasher != nil {
		s.sstPrehasher.close()
	}

	db := s.db
	if db != nil {
		s.db = nil

		err := db.Close()
		if err != nil {
			return fmt.Errorf("closing store: %w", err)
		}
	}

	return nil
}

// CreateSnapshot creates a new checkpoint of the database and returns the checkpoint ID.
// snapshotMu serializes concurrent calls (FSM triggerSnapshot vs gRPC CreateCheckpoint).
// dbMu is held as RLock only — checkpoint creation doesn't need to exclude readers.
func (s *Store) CreateSnapshot() (uint64, error) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()

	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return 0, ErrStoreClosed
	}

	snapshotStart := time.Now()

	s.logger.Infof("Creating snapshot")

	newCheckpointID := s.currentCheckPoint + 1

	checkpointDir := filepath.Join(s.dataDir, "checkpoints", strconv.FormatUint(newCheckpointID, 10))
	if err := os.RemoveAll(checkpointDir); err != nil {
		return 0, fmt.Errorf("removing checkpoint directory: %w", err)
	}

	removeOldDone := time.Now()

	if err := db.Checkpoint(checkpointDir, pebble.WithFlushedWAL()); err != nil {
		return 0, fmt.Errorf("creating checkpoint: %w", err)
	}

	pebbleCheckpointDone := time.Now()

	// Clean up old checkpoints beyond the configured maximum
	// Note: it can fail, leaving old checkpoints on disk
	// this is not critical, but we should fix it eventually
	if err := s.cleanupOldCheckpoints(); err != nil {
		s.logger.WithFields(map[string]any{"error": err}).Infof("Failed to cleanup old checkpoints")
	}

	s.logger.WithFields(map[string]any{
		"checkpoint":       newCheckpointID,
		"total":            time.Since(snapshotStart).String(),
		"removeOld":        removeOldDone.Sub(snapshotStart).String(),
		"pebbleCheckpoint": pebbleCheckpointDone.Sub(removeOldDone).String(),
		"cleanup":          time.Since(pebbleCheckpointDone).String(),
	}).Infof("Snapshot created")
	s.currentCheckPoint = newCheckpointID

	return newCheckpointID, nil
}

// cleanupOldCheckpoints removes every checkpoint dir whose ID falls below
// (currentCheckPoint + 1) - maxCheckpoints + 1. It scans the checkpoints
// directory on disk rather than iterating from an in-memory tracker so it
// also reclaims fossil checkpoints left by a previous crash that fall
// outside the running tracker's window (see EN-1409). Each non-graceful
// exit otherwise preserves the live checkpoint set as untouchable orphans,
// permanently leaking `maxCheckpoints * checkpoint_size` per crash.
//
// Non-numeric children are skipped defensively (no producer writes them
// after the layout split that moved follower-sync staging out of
// checkpointsDir); only numeric dirs are considered checkpoints.
func (s *Store) cleanupOldCheckpoints() error {
	newCheckpoint := s.currentCheckPoint + 1

	// If we haven't reached maxCheckpoints yet there's nothing to keep
	// below 0; skip the scan.
	if s.maxCheckpoints < 0 {
		// Preserve the existing no-pruning behavior for negative configuration.
		return nil
	}
	keep := uint64(s.maxCheckpoints)
	if newCheckpoint < keep {
		return nil
	}

	oldestToKeep := newCheckpoint - keep + 1
	checkpointsPath := filepath.Join(s.dataDir, checkpointsDir)

	// cleanupOldCheckpoints runs only after CreateSnapshot's db.Checkpoint()
	// has succeeded, which (re)creates the checkpoints/ parent — so ENOENT
	// here would signal filesystem tampering or a broken invariant, not a
	// benign empty state. Per CLAUDE.md invariant #7, surface it loudly.
	entries, err := os.ReadDir(checkpointsPath)
	if err != nil {
		return fmt.Errorf("listing checkpoints directory: %w", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		id, err := strconv.ParseUint(entry.Name(), 10, 64)
		if err != nil {
			continue // defensive: see ScanLatestCheckpointID
		}

		if id >= oldestToKeep {
			continue
		}

		if err := os.RemoveAll(filepath.Join(checkpointsPath, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("removing old checkpoint %d: %w", id, err)
		}
	}

	// Tracker is informational only after this change, but keep it
	// consistent with the new floor so external readers don't drift.
	s.oldestCheckpoint = oldestToKeep

	return nil
}

// GetCheckpointPath returns the filesystem path for a given checkpoint ID.
// Returns an error if the checkpoint does not exist.
func (s *Store) GetCheckpointPath(checkpointID uint64) (string, error) {
	path := filepath.Join(s.dataDir, checkpointsDir, strconv.FormatUint(checkpointID, 10))
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return "", fmt.Errorf("checkpoint %d not found", checkpointID)
		}

		return "", fmt.Errorf("checking checkpoint %d: %w", checkpointID, err)
	}

	return path, nil
}

// GetCurrentCheckpointID returns the current checkpoint ID.
func (s *Store) GetCurrentCheckpointID() uint64 {
	return s.currentCheckPoint
}

// CreateTemporaryCheckpoint creates a Pebble checkpoint in the tmp/<name> directory.
// Unlike CreateSnapshot, this does not modify currentCheckPoint,
// or interfere with the Raft snapshot lifecycle in any way.
// The caller must call RemoveTemporaryCheckpoint when the checkpoint is no longer needed.
func (s *Store) CreateTemporaryCheckpoint(name string) (string, error) {
	path := filepath.Join(s.dataDir, temporaryCheckpointsDir, name)

	err := os.MkdirAll(filepath.Dir(path), 0o750)
	if err != nil {
		return "", fmt.Errorf("creating temporary checkpoint directory: %w", err)
	}

	err = os.RemoveAll(path)
	if err != nil {
		return "", fmt.Errorf("removing existing temporary checkpoint: %w", err)
	}

	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return "", ErrStoreClosed
	}

	if err := db.Checkpoint(path, pebble.WithFlushedWAL()); err != nil {
		return "", fmt.Errorf("creating temporary checkpoint %q: %w", name, err)
	}

	return path, nil
}

// RemoveTemporaryCheckpoint removes a temporary checkpoint created by CreateTemporaryCheckpoint.
func (s *Store) RemoveTemporaryCheckpoint(name string) error {
	path := filepath.Join(s.dataDir, temporaryCheckpointsDir, name)

	err := os.RemoveAll(path)
	if err != nil {
		return fmt.Errorf("removing temporary checkpoint %q: %w", name, err)
	}

	return nil
}

// TemporaryCheckpointPath returns the path to a temporary checkpoint and whether it exists.
func (s *Store) TemporaryCheckpointPath(name string) (string, bool) {
	path := filepath.Join(s.dataDir, temporaryCheckpointsDir, name)
	if _, err := os.Stat(path); err != nil {
		return "", false
	}

	return path, true
}

// queryCheckpointsDir is the directory where query checkpoint Pebble snapshots are stored.
const queryCheckpointsDir = "query-checkpoints"

// CreateQueryCheckpoint creates a Pebble checkpoint for query purposes at
// {dataDir}/query-checkpoints/{id}/main/. These are self-contained snapshots
// created by the FSM when a CreateQueryCheckpointOrder is applied via Raft.
//
// Readers poll the final path concurrently, so it must never hold an
// intermediate state. pebble.DB.Checkpoint writes the MANIFEST — which is what
// makes a directory openable — before it copies the WAL files, and
// WithFlushedWAL syncs the WAL rather than flushing the memtable, so a
// directory caught between those steps opens cleanly while missing every
// memtable-resident write. So: build under a temp path, write the readiness
// marker into it, then rename atomically. The final path therefore appears
// complete and marked in one step.
//
// Durable-write order: temp directory content → its fsync → the marker (fsynced
// with the temp directory) → the rename → the parent fsync. A crash leaves
// nothing, a temp directory (unmarked or marked), or the finished result. Any
// of those is repaired by the next call for that id, which discards the temp
// directory and rebuilds; RecoverAndReplay makes that call on restart, with the
// live store still at the checkpoint's applied index.
//
// A call against an already-marked directory is a no-op, so the function stays
// idempotent: the FSM cursor commits in the same batch as the trigger entry and
// apply skips entries at or below it, so the applier does not re-cross the
// trigger, and recovery skips a marked directory before calling.
func (s *Store) CreateQueryCheckpoint(id uint64) (_ string, err error) {
	base := filepath.Join(s.dataDir, queryCheckpointsDir, strconv.FormatUint(id, 10))
	dir := filepath.Join(base, "main")
	tmpDir := dir + ".tmp"

	// pebble.Checkpoint refuses an existing destination.
	if CheckpointDirReady(dir) {
		return dir, nil
	}

	if err := os.MkdirAll(base, 0o750); err != nil {
		return "", fmt.Errorf("creating query checkpoint directory: %w", err)
	}

	// An unmarked directory is never trusted, wherever it sits: the final path
	// cannot hold one by this function's own ordering, and a temp directory is
	// an attempt that died before the rename. Both are discarded.
	if err := os.RemoveAll(dir); err != nil {
		return "", fmt.Errorf("clearing unmarked query checkpoint %d: %w", id, err)
	}

	if err := os.RemoveAll(tmpDir); err != nil {
		return "", fmt.Errorf("clearing stale temp query checkpoint %d: %w", id, err)
	}

	// A failure from here on leaves the attempt under one of the two names;
	// discard it so the next call starts clean. Best effort: the error being
	// returned is the one that matters.
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmpDir)
			_ = os.RemoveAll(dir)
		}
	}()

	if err := s.checkpointQueryTemp(tmpDir); err != nil {
		return "", err
	}

	// fsync the fully-built temp directory before the marker vouches for it.
	if err := FsyncDir(tmpDir); err != nil {
		return "", fmt.Errorf("fsync temp query checkpoint %d: %w", id, err)
	}

	// The marker is written while the directory is still under its temp name,
	// so the rename below publishes content and marker together.
	if err := MarkCheckpointReady(tmpDir); err != nil {
		return "", fmt.Errorf("marking query checkpoint %d ready: %w", id, err)
	}

	// Atomic rename into the final location: a reader sees either nothing or a
	// complete, marked directory.
	if err := os.Rename(tmpDir, dir); err != nil {
		return "", fmt.Errorf("renaming query checkpoint %d into place: %w", id, err)
	}

	// fsync the parent so the rename itself is durable.
	if err := FsyncDir(base); err != nil {
		return "", fmt.Errorf("fsync query checkpoint %d parent: %w", id, err)
	}

	return dir, nil
}

// checkpointQueryTemp holds the DB lock only for the checkpoint itself, keeping
// the surrounding directory bookkeeping outside it.
func (s *Store) checkpointQueryTemp(tmpDir string) error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return ErrStoreClosed
	}

	// Keep the checkpoint's WAL small: replaying a large live WAL into many
	// memtables makes historical scans repeatedly seek through all of them.
	if err := db.Flush(); err != nil {
		return fmt.Errorf("flushing main store before query checkpoint: %w", err)
	}

	if err := db.Checkpoint(tmpDir, pebble.WithFlushedWAL()); err != nil {
		return fmt.Errorf("creating query checkpoint: %w", err)
	}

	return nil
}

// AcquireQueryCheckpoint pins a query checkpoint's physical files until the
// returned release closure is called. It returns false once deletion has begun,
// even while an older reader keeps the directory physically present.
func (s *Store) AcquireQueryCheckpoint(id uint64) (release func(), ok bool) {
	s.queryCheckpointMu.Lock()
	defer s.queryCheckpointMu.Unlock()

	if _, deleted := s.deletedQueryCheckpoints[id]; deleted {
		return nil, false
	}

	if s.queryCheckpointReaders == nil {
		s.queryCheckpointReaders = make(map[uint64]uint64)
	}
	s.queryCheckpointReaders[id]++
	var once sync.Once

	return func() {
		once.Do(func() {
			s.releaseQueryCheckpoint(id)
		})
	}, true
}

func (s *Store) releaseQueryCheckpoint(id uint64) {
	s.queryCheckpointMu.Lock()
	readers := s.queryCheckpointReaders[id]
	if readers <= 1 {
		delete(s.queryCheckpointReaders, id)
	} else {
		s.queryCheckpointReaders[id] = readers - 1
	}
	_, deleted := s.deletedQueryCheckpoints[id]
	s.queryCheckpointMu.Unlock()

	if readers <= 1 && deleted {
		if err := s.removeQueryCheckpointFiles(id); err != nil {
			s.logger.WithFields(map[string]any{
				"error":        err,
				"checkpointID": id,
			}).Errorf("Failed to remove released query checkpoint files")
		}
	}
}

func (s *Store) queryCheckpointDir(id uint64) string {
	return filepath.Join(s.dataDir, queryCheckpointsDir, strconv.FormatUint(id, 10))
}

func (s *Store) removeQueryCheckpointFiles(id uint64) error {
	if err := os.RemoveAll(s.queryCheckpointDir(id)); err != nil {
		return err
	}

	s.queryCheckpointMu.Lock()
	delete(s.deletedQueryCheckpoints, id)
	s.queryCheckpointMu.Unlock()

	return nil
}

// DeleteQueryCheckpointFiles prevents new acquisitions immediately and removes
// the physical checkpoint once every already-acquired reader has released it.
func (s *Store) DeleteQueryCheckpointFiles(id uint64) error {
	s.queryCheckpointMu.Lock()
	if s.deletedQueryCheckpoints == nil {
		s.deletedQueryCheckpoints = make(map[uint64]struct{})
	}
	s.deletedQueryCheckpoints[id] = struct{}{}
	readers := s.queryCheckpointReaders[id]
	s.queryCheckpointMu.Unlock()

	if readers > 0 {
		return nil
	}

	return s.removeQueryCheckpointFiles(id)
}

// QueryCheckpointReadIndexDir returns the path for the read index within a query checkpoint.
func (s *Store) QueryCheckpointReadIndexDir(id uint64) string {
	return filepath.Join(s.queryCheckpointDir(id), "readindex")
}

// QueryCheckpointMainDir returns the path for the main store within a query checkpoint.
func (s *Store) QueryCheckpointMainDir(id uint64) string {
	return filepath.Join(s.queryCheckpointDir(id), "main")
}

// cleanupTemporaryCheckpoints removes the entire tmp/ directory on startup.
// Temporary checkpoints are ephemeral (backups);
// any leftovers are from a previous crash and can be safely deleted.
func (s *Store) cleanupTemporaryCheckpoints() {
	path := filepath.Join(s.dataDir, temporaryCheckpointsDir)

	err := os.RemoveAll(path)
	if err != nil {
		s.logger.WithFields(map[string]any{
			"error": err,
		}).Errorf("Failed to clean up temporary checkpoints")
	}
}

// cleanupIncomingRestore removes the incoming restore directory on startup.
// A partial incoming checkpoint can be left if the node crashed during follower sync
// (between PrepareIncomingRestore and ActivateIncomingRestore). It is safe to delete.
func (s *Store) cleanupIncomingRestore() {
	path := filepath.Join(s.dataDir, incomingCheckpointDir)
	if err := os.RemoveAll(path); err != nil {
		s.logger.WithFields(map[string]any{
			"path":  path,
			"error": err,
		}).Errorf("Failed to clean up incoming restore directory")
	}
}

// PrepareCheckpointRestore prepares a directory for restoring a checkpoint from a remote peer.
// It returns the path to the directory where the checkpoint should be extracted.
func (s *Store) PrepareCheckpointRestore(checkpointID uint64) (string, error) {
	checkpointDir := filepath.Join(s.dataDir, checkpointsDir, strconv.FormatUint(checkpointID, 10))

	// Remove any existing directory at this path
	err := os.RemoveAll(checkpointDir)
	if err != nil {
		return "", fmt.Errorf("removing existing checkpoint directory: %w", err)
	}

	// Create the directory
	err = os.MkdirAll(checkpointDir, 0o750)
	if err != nil {
		return "", fmt.Errorf("creating checkpoint directory: %w", err)
	}

	return checkpointDir, nil
}

// PrepareIncomingRestore creates a staging directory for an incoming checkpoint
// from a leader. The directory lives outside checkpointsDir so that
// checkpointsDir holds only numbered checkpoints and the staging path cannot
// collide with the numbered checkpoints created by CreateSnapshot or the
// background checkpoint goroutine.
func (s *Store) PrepareIncomingRestore() (string, error) {
	dir := filepath.Join(s.dataDir, incomingCheckpointDir)

	if err := os.RemoveAll(dir); err != nil {
		return "", fmt.Errorf("removing existing incoming directory: %w", err)
	}

	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("creating incoming directory: %w", err)
	}

	return dir, nil
}

// ActivateIncomingRestore moves the incoming checkpoint to a numbered slot
// and returns the assigned checkpoint ID. It holds snapshotMu briefly to
// reserve the ID, preventing collision with the background checkpoint goroutine.
func (s *Store) ActivateIncomingRestore() (uint64, error) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()

	newID := s.currentCheckPoint + 1
	incomingDir := filepath.Join(s.dataDir, incomingCheckpointDir)
	targetParent := filepath.Join(s.dataDir, checkpointsDir)
	targetDir := filepath.Join(targetParent, strconv.FormatUint(newID, 10))

	// Ensure the checkpoints parent exists. Before the staging-dir split it
	// was created as a side effect of PrepareIncomingRestore; now staging
	// lives elsewhere and the parent may not exist on a freshly initialised
	// follower whose first checkpoint comes from the leader.
	if err := os.MkdirAll(targetParent, 0o750); err != nil {
		return 0, fmt.Errorf("creating checkpoints directory: %w", err)
	}

	if err := os.RemoveAll(targetDir); err != nil {
		return 0, fmt.Errorf("removing target checkpoint directory: %w", err)
	}

	if err := os.Rename(incomingDir, targetDir); err != nil {
		return 0, fmt.Errorf("moving incoming checkpoint to %d: %w", newID, err)
	}

	// Reserve the ID so the background goroutine skips it.
	s.currentCheckPoint = newID

	return newID, nil
}

// reconcileLiveAfterRestore observes the live/, live.staging/ and
// live.discard/ directories at boot and finishes any half-completed
// RestoreCheckpoint swap.
//
// The restore protocol publishes the new database by atomically renaming
// `live.staging/` -> `live/` after every post-open step has succeeded.
// That rename is the single commit point — so the presence of `live/`
// after a crash is proof that the restore committed (or that no restore
// was ever in flight). `live.staging/` is always ephemeral: it represents
// in-progress build state and can be discarded without losing anything
// that wasn't already in the source checkpoint.
//
// Reconciliation rules:
//
//   - `live/` present → keep it. Drop any leftover staging/discard,
//     they are both stale at this point.
//   - `live/` missing + `live.discard/` present → restore was aborted
//     before the publish rename. Drop staging if present (incomplete
//     build) and rename `live.discard/` back to `live/`.
//   - `live/` missing + no discard → no rollback target. Drop staging
//     if present (incomplete build, no preserved original to recover);
//     NewStore will then take its normal "no live directory" path.
//
// The function is a no-op in the common cases. It is safe to call on
// every boot.
func reconcileLiveAfterRestore(dataDir string, logger logging.Logger) error {
	liveDirectory := filepath.Join(dataDir, liveDir)
	stagingDirectory := filepath.Join(dataDir, liveStagingDir)
	discardDirectory := filepath.Join(dataDir, liveDiscardDir)

	_, liveErr := os.Stat(liveDirectory)
	_, stagingErr := os.Stat(stagingDirectory)
	_, discardErr := os.Stat(discardDirectory)

	liveExists := liveErr == nil
	stagingExists := stagingErr == nil
	discardExists := discardErr == nil

	// Nothing to reconcile: no in-flight or aborted restore left a trace.
	if !stagingExists && !discardExists {
		return nil
	}

	if liveExists {
		// `live/` is durable proof the restore committed (or never ran).
		// Any staging or discard left next to it is stale.
		if stagingExists {
			logger.WithFields(map[string]any{
				"liveDir":    liveDirectory,
				"stagingDir": stagingDirectory,
			}).Infof("Dropping stale live.staging next to live/ (previous RestoreCheckpoint either crashed pre-publish or left this around)")

			if err := os.RemoveAll(stagingDirectory); err != nil {
				return fmt.Errorf("removing stale live.staging directory: %w", err)
			}
		}

		if discardExists {
			logger.WithFields(map[string]any{
				"liveDir":    liveDirectory,
				"discardDir": discardDirectory,
			}).Infof("Cleaning up live.discard from a previously successful RestoreCheckpoint")

			if err := os.RemoveAll(discardDirectory); err != nil {
				return fmt.Errorf("removing leftover live.discard directory: %w", err)
			}
		}

		return nil
	}

	// live/ is missing. Drop any in-progress staging — it is incomplete
	// by definition (the publish rename would have replaced it with live/).
	if stagingExists {
		logger.WithFields(map[string]any{
			"stagingDir": stagingDirectory,
		}).Infof("Dropping incomplete live.staging from an aborted RestoreCheckpoint (live/ missing means the publish never happened)")

		if err := os.RemoveAll(stagingDirectory); err != nil {
			return fmt.Errorf("removing incomplete live.staging directory: %w", err)
		}
	}

	if discardExists {
		// Revert: rename(discard, live) restores the pre-restore state.
		logger.WithFields(map[string]any{
			"liveDir":    liveDirectory,
			"discardDir": discardDirectory,
		}).Infof("WARNING: detected aborted RestoreCheckpoint (live missing, live.discard present); reverting to pre-restore live")

		if err := os.Rename(discardDirectory, liveDirectory); err != nil {
			return fmt.Errorf("reverting live.discard to live: %w", err)
		}
	}

	return nil
}

// RestoreCheckpoint restores the database from a checkpoint using a
// staging directory + atomic publish so that any failure leaves the
// original live directory recoverable AND so that a crash anywhere
// during the build is unambiguous on the next boot.
//
// Sequence on the happy path:
//
//  1. Verify the checkpoint exists.
//  2. Read the current node's persisted-config from the live DB.
//  3. Close the live DB and rename live/ -> live.discard/ (atomic, O(1)).
//  4. Hard-link the checkpoint into a fresh live.staging/.
//  5. Open live.staging/ as a Pebble DB.
//  6. Re-write the preserved config, flush, and re-checkpoint.
//  7. rename live.staging/ -> live/. THIS is the atomic commit point.
//  8. Remove live.discard/.
//
// The split between steps 3-6 (build under staging) and step 7 (publish)
// is what makes crash recovery unambiguous: until step 7 succeeds,
// `live/` does not exist, so seeing `live/` on the next boot is proof
// the restore committed.
//
// If any of steps 4-6 fails the rollback path runs:
//
//   - close the staging DB if it was opened,
//   - remove live.staging/,
//   - rename live.discard/ back to live/ (atomic),
//   - reopen the original DB.
//
// Holds dbMu exclusively so concurrent NewIter calls
// block until the new DB is ready.
//
// Crash recovery: if the process dies anywhere between steps 3 and 7,
// `live/` is missing and `live.discard/` (plus maybe an incomplete
// `live.staging/`) is on disk. NewStore detects it at boot (see
// reconcileLiveAfterRestore) and reverts to the pre-restore live. If
// the process dies between steps 7 and 8, `live/` is present and stale
// `live.discard/` is on disk; boot drops the discard.
func (s *Store) RestoreCheckpoint(checkpointID uint64) error {
	s.dbMu.Lock()
	defer s.dbMu.Unlock()

	checkpointDir := filepath.Join(s.dataDir, checkpointsDir, strconv.FormatUint(checkpointID, 10))

	// Verify the checkpoint exists
	if _, err := os.Stat(checkpointDir); err != nil {
		return fmt.Errorf("checkpoint %d not found: %w", checkpointID, err)
	}
	// The replacement may carry the same SST numbers as this node's previous
	// DB but completely different bytes. Invalidate its Raft hash inventory
	// before the first possible live/ swap; a rollback only causes rehashing.
	if _, err := s.rotateStoreIncarnation(); err != nil {
		return fmt.Errorf("rotating store incarnation before restore: %w", err)
	}
	if s.sstPrehasher != nil {
		s.sstPrehasher.reset()
	}

	liveDirectory := filepath.Join(s.dataDir, liveDir)
	stagingDirectory := filepath.Join(s.dataDir, liveStagingDir)
	discardDirectory := filepath.Join(s.dataDir, liveDiscardDir)

	// Stale live.staging/ or live.discard/ from an earlier aborted attempt
	// must not be inherited. If they represented recovery state, boot
	// would have already consumed them via reconcileLiveAfterRestore.
	if err := os.RemoveAll(stagingDirectory); err != nil {
		return fmt.Errorf("clearing stale live.staging directory: %w", err)
	}

	if err := os.RemoveAll(discardDirectory); err != nil {
		return fmt.Errorf("clearing stale live.discard directory: %w", err)
	}

	// Step 2: preserve this node's persisted-config from the live DB.
	// The checkpoint originates from the leader and contains the leader's
	// node-id; we must re-write our own identity into the new live so
	// startup config validation passes on the next boot.
	//
	// The DB may already be closed from a previous failed RestoreCheckpoint
	// (e.g. the rollback path below failed to reopen). In that case skip
	// config preservation — the next caller (or the operator) can sort it
	// out from outside.
	oldDB := s.db

	var preservedConfig []byte

	if oldDB != nil {
		if value, closer, getErr := oldDB.Get([]byte{ZoneClusterPersistent, SubGlobPersistedConfig}); getErr == nil {
			preservedConfig = append([]byte(nil), value...)
			_ = closer.Close()
		}

		if closeErr := CloseSafe(oldDB.Close); closeErr != nil {
			// Pebble v2.1.x panics here if a caller still holds a read
			// resource on this DB (see CloseSafe). Log and continue — the
			// old data is stale and being replaced. The rename in step 3
			// still works regardless of close cleanliness.
			s.logger.WithFields(map[string]any{
				"error": closeErr,
			}).Errorf("Error closing old database during checkpoint restore (continuing)")
		}

		s.db = nil
	}

	// Step 3: rename live/ -> live.discard/. This is atomic on POSIX
	// (single inode-table update). If we crash here, boot recovery sees
	// live missing + live.discard present and reverts.
	if _, err := os.Stat(liveDirectory); err == nil {
		if err := os.Rename(liveDirectory, discardDirectory); err != nil {
			return fmt.Errorf("renaming live directory aside: %w", err)
		}
	}
	// If liveDirectory didn't exist (e.g. a previous failed restore left
	// it absent), we have nothing to roll back to. Continue: the worst
	// case is no rollback target, same as the old destructive path.

	// From this point on, any failure must drop the staging tree and
	// roll back to live.discard/ before propagating the error.
	rollback := func(reason error) error {
		// Close the staging DB if it managed to open before failing.
		if s.db != nil {
			if closeErr := CloseSafe(s.db.Close); closeErr != nil {
				s.logger.WithFields(map[string]any{
					"error": closeErr,
				}).Errorf("Error closing partial staging DB during rollback (continuing)")
			}

			s.db = nil
		}

		// Drop the incomplete staging tree. The hard-linked SSTs remain
		// in the checkpoint directory; removing the staging tree only
		// drops the link.
		if err := os.RemoveAll(stagingDirectory); err != nil {
			s.logger.WithFields(map[string]any{
				"error": err,
			}).Errorf("Removing partial live.staging directory during rollback (continuing)")
		}

		// Revert live.discard/ -> live/. Atomic.
		if _, statErr := os.Stat(discardDirectory); statErr == nil {
			if err := os.Rename(discardDirectory, liveDirectory); err != nil {
				return fmt.Errorf("rollback failed (could not restore live from live.discard): %w; original error: %w", err, reason)
			}
		}

		// Reopen the original DB so the Store stays usable.
		// FileCache must be cleared for the same reason as below.
		s.opts.FileCache = nil

		revivedDB, openErr := pebble.Open(liveDirectory, s.opts)
		if openErr != nil {
			return fmt.Errorf("rollback failed (could not reopen original live): %w; original error: %w", openErr, reason)
		}

		s.db = revivedDB

		return reason
	}

	// Step 4: hard-link the checkpoint into a fresh live.staging/.
	if err := HardLink(checkpointDir, stagingDirectory); err != nil {
		return rollback(fmt.Errorf("hard linking checkpoint to live.staging directory: %w", err))
	}

	// Step 5: open the staged database. Clear FileCache so pebble.Open
	// creates a fresh one. The first Open mutates opts.FileCache in-place;
	// reusing the stale pointer causes a panic in shard.Close ("element
	// has outstanding references") because the old FileCache was already
	// closed when the old DB was closed.
	s.opts.FileCache = nil

	newDB, err := pebble.Open(stagingDirectory, s.opts)
	if err != nil {
		return rollback(fmt.Errorf("opening staged database: %w", err))
	}

	s.db = newDB

	// Step 6: re-write this node's persisted config and re-checkpoint
	// (still inside the staging directory).
	if preservedConfig != nil {
		if err := newDB.Set([]byte{ZoneClusterPersistent, SubGlobPersistedConfig}, preservedConfig, pebble.Sync); err != nil {
			return rollback(fmt.Errorf("re-writing persisted config after checkpoint restore: %w", err))
		}

		if err := newDB.Flush(); err != nil {
			return rollback(fmt.Errorf("flushing persisted config after checkpoint restore: %w", err))
		}

		if err := os.RemoveAll(checkpointDir); err != nil {
			return rollback(fmt.Errorf("removing old checkpoint dir for re-checkpoint: %w", err))
		}

		if err := newDB.Checkpoint(checkpointDir); err != nil {
			return rollback(fmt.Errorf("re-creating checkpoint with preserved config: %w", err))
		}
	}

	// Step 7: PUBLISH. The atomic rename is the single commit point of
	// the restore. The DB has been opened on stagingDirectory; once we
	// rename the directory out from under it, subsequent file operations
	// inside pebble (compactions, flushes) will follow the inode they
	// already hold open, but new opens must use the new path. So we
	// close the staging DB, do the rename, then reopen on liveDirectory.
	//
	// This double-open is the price of using rename as the commit
	// point — it is cheap (warm OS cache, no compactions) and only
	// happens once per restore.
	if closeErr := CloseSafe(newDB.Close); closeErr != nil {
		// Same Pebble v2.1.x caveat as above: log and continue. The on-
		// disk state is durable (Flush + Checkpoint above already synced).
		s.logger.WithFields(map[string]any{
			"error": closeErr,
		}).Errorf("Error closing staging DB before publish rename (continuing)")
	}

	s.db = nil

	if err := os.Rename(stagingDirectory, liveDirectory); err != nil {
		return rollback(fmt.Errorf("publishing live.staging to live: %w", err))
	}

	// Restore committed — past this point any failure is non-fatal for
	// correctness; the worst case is a stale live.discard/ that boot
	// will sweep up.

	s.opts.FileCache = nil

	publishedDB, err := pebble.Open(liveDirectory, s.opts)
	if err != nil {
		// We renamed staging to live so the new state is durable, but
		// we cannot reopen it in-process. Surface the error; the next
		// boot will open live/ normally.
		return fmt.Errorf("reopening published live directory after restore: %w", err)
	}

	s.db = publishedDB

	// Step 8: drop the rollback target.
	if err := os.RemoveAll(discardDirectory); err != nil {
		// Cleanup failure post-success is non-fatal — the next call (or
		// boot reconciliation) will sweep it up. Log and continue.
		s.logger.WithFields(map[string]any{
			"error": err,
		}).Errorf("Removing live.discard directory after successful restore (will be cleaned up on next boot)")
	}

	// Update internal state
	s.currentCheckPoint = checkpointID
	s.oldestCheckpoint = checkpointID

	s.logger.WithFields(map[string]any{
		"checkpointId": checkpointID,
	}).Infof("Database restored from checkpoint")

	return nil
}

// vtUnmarshaler is implemented by vtprotobuf-generated messages.
type vtUnmarshaler interface {
	UnmarshalVT([]byte) error
}

// ProtoCursorOption configures a ProtoCursor.
type ProtoCursorOption func(*protoCursorConfig)

type protoCursorConfig struct {
	reuse     bool
	resetFunc func(proto.Message)
}

// WithReuse enables object reuse: the same proto message is reset and
// unmarshaled into on each Next() call instead of allocating a new one.
// The caller must NOT retain the returned pointer across calls to Next().
func WithReuse() ProtoCursorOption {
	return func(c *protoCursorConfig) { c.reuse = true }
}

// WithResetFunc provides a custom reset function used when WithReuse is enabled.
// Instead of proto.Reset (which zeros all nested pointers), the custom function
// can preserve allocations for reuse by UnmarshalVT while clearing values to
// prevent stale data. The function must reset all fields that might not be
// overwritten by UnmarshalVT (e.g. optional fields absent from the wire).
func WithResetFunc(fn func(proto.Message)) ProtoCursorOption {
	return func(c *protoCursorConfig) { c.resetFunc = fn }
}

type protoIterator interface {
	First() bool
	Next() bool
	Error() error
	Close() error
}

type protoValueIterator interface {
	protoIterator
	ValueAndErr() ([]byte, error)
}

// ProtoCursor implements Cursor[T] for Pebble where T is a proto.Message pointer.
type ProtoCursor[T proto.Message] struct {
	iter      protoIterator
	decode    func(T) error
	started   bool
	elemTyp   reflect.Type
	reuse     bool
	resetFunc func(proto.Message)
	hasItem   bool
	item      T // reused when reuse=true
}

func NewProtoCursor[T proto.Message](iter protoValueIterator, opts ...ProtoCursorOption) *ProtoCursor[T] {
	return NewDecodedProtoCursor(iter, func(item T) error {
		value, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading value: %w", err)
		}
		// Fast path: vtprotobuf UnmarshalVT avoids reflection-based decoding.
		if vu, ok := any(item).(vtUnmarshaler); ok {
			err = vu.UnmarshalVT(value)
		} else {
			err = proto.Unmarshal(value, item)
		}
		if err != nil {
			return fmt.Errorf("unmarshaling: %w", err)
		}

		return nil
	}, opts...)
}

// NewDecodedProtoCursor decodes the positioned iterator value directly into
// the result message, including any fields stored outside the value itself.
func NewDecodedProtoCursor[T proto.Message](iter protoIterator, decode func(T) error, opts ...ProtoCursorOption) *ProtoCursor[T] {
	var cfg protoCursorConfig
	for _, o := range opts {
		o(&cfg)
	}

	var zero T

	return &ProtoCursor[T]{
		iter:      iter,
		decode:    decode,
		elemTyp:   reflect.TypeOf(zero).Elem(),
		reuse:     cfg.reuse,
		resetFunc: cfg.resetFunc,
	}
}

func (c *ProtoCursor[T]) Next() (T, error) {
	var zero T

	if !c.started {
		c.started = true
		if !c.iter.First() {
			err := c.iter.Error()
			if err != nil {
				return zero, err
			}

			return zero, io.EOF
		}
	} else if !c.iter.Next() {
		err := c.iter.Error()
		if err != nil {
			return zero, err
		}

		return zero, io.EOF
	}

	var item T
	if c.reuse && c.hasItem {
		if c.resetFunc != nil {
			c.resetFunc(c.item)
		} else {
			proto.Reset(c.item)
		}
		item = c.item
	} else {
		item = reflect.New(c.elemTyp).Interface().(T)
		if c.reuse {
			c.item = item
			c.hasItem = true
		}
	}

	if err := c.decode(item); err != nil {
		return zero, err
	}

	return item, nil
}

func (c *ProtoCursor[T]) Close() error {
	if c.iter != nil {
		return c.iter.Close()
	}

	return nil
}

// ReadProto reads a protobuf message from Pebble. Returns the zero value of T if not found.
func ReadProto[T proto.Message](reader PebbleGetter, key []byte) (T, error) {
	var zero T

	val, err := GetValue(reader, key)
	if err != nil {
		return zero, err
	}

	if val == nil {
		return zero, nil
	}

	msg := reflect.New(reflect.TypeOf(zero).Elem()).Interface().(T)
	if vu, ok := any(msg).(vtUnmarshaler); ok {
		if err := vu.UnmarshalVT(val); err != nil {
			return zero, err
		}
	} else if err := proto.Unmarshal(val, msg); err != nil {
		return zero, err
	}

	return msg, nil
}

// ScanZone returns a ProtoCursor over all entries in a [zone][sub] prefix range.
func ScanZone[T proto.Message](reader PebbleReader, zone, sub byte, opts ...ProtoCursorOption) (*ProtoCursor[T], error) {
	lowerBound := []byte{zone, sub}
	upperBound := ZonePrefixUpperBound(zone, sub)

	iter, err := NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return nil, err
	}

	return NewProtoCursor[T](iter, opts...), nil
}

// CollectZone scans a [zone][sub] range and returns all proto entries as a slice.
func CollectZone[T proto.Message](reader PebbleReader, zone, sub byte) ([]T, error) {
	c, err := ScanZone[T](reader, zone, sub)
	if err != nil {
		return nil, err
	}

	return cursor.Collect[T](c)
}

// ReadLastEntry reads the last entry in a [zone][sub] prefix range using iter.Last().
// Returns the zero value of T if no entries exist.
func ReadLastEntry[T proto.Message](reader PebbleReader, zone, sub byte) (T, error) {
	var zero T

	lowerBound := NewKeyBuilder().PutBucketPrefix(InitialBucketID).PutZonePrefix(zone, sub).Build()

	// Bound by the next sub-prefix, not by a synthetic MaxUint64 key. Pebble's
	// upper bound is exclusive, so [zone][sub][MaxUint64] must remain visible:
	// recovery uses it to detect and reject an exhausted persisted sequence
	// instead of falling back to a lower/reusable next value (EN-1860).
	upperBound := PrefixUpperBound(lowerBound)

	iter, err := NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return zero, err
	}

	defer func() { _ = iter.Close() }()

	if !iter.Last() {
		return zero, nil
	}

	value, err := iter.ValueAndErr()
	if err != nil {
		return zero, err
	}

	msg := reflect.New(reflect.TypeOf(zero).Elem()).Interface().(T)
	if vu, ok := any(msg).(vtUnmarshaler); ok {
		if err := vu.UnmarshalVT(value); err != nil {
			return zero, err
		}
	} else if err := proto.Unmarshal(value, msg); err != nil {
		return zero, err
	}

	return msg, nil
}

func HardLink(srcDir, dstDir string) error {
	srcDir = filepath.Clean(srcDir)
	dstDir = filepath.Clean(dstDir)

	srcInfo, err := os.Stat(srcDir)
	if err != nil {
		return fmt.Errorf("stat srcDir: %w", err)
	}

	if !srcInfo.IsDir() {
		return fmt.Errorf("srcDir is not a directory: %s", srcDir)
	}

	if _, err := os.Stat(dstDir); err == nil {
		return fmt.Errorf("dstDir already exists: %s", dstDir)
	}

	parent := filepath.Dir(dstDir)
	base := filepath.Base(dstDir)
	tmpDir := filepath.Join(parent, base+fmt.Sprintf(".tmp-%d-%d", os.Getpid(), time.Now().UnixNano()))

	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	// Create tmp root with same perms as source root (best effort).
	if err := os.MkdirAll(tmpDir, srcInfo.Mode().Perm()); err != nil {
		return fmt.Errorf("mkdir tmpDir: %w", err)
	}

	if err := fsyncDir(tmpDir); err != nil {
		return err
	}

	err = filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}

		if rel == "." {
			return nil
		}

		dstPath := filepath.Join(tmpDir, rel)

		info, err := d.Info()
		if err != nil {
			return err
		}

		switch {
		case info.IsDir():
			err := os.MkdirAll(dstPath, info.Mode().Perm())
			if err != nil {
				return fmt.Errorf("mkdir %s: %w", dstPath, err)
			}

			_ = os.Chmod(dstPath, info.Mode().Perm())

			return fsyncDir(dstPath)

		case info.Mode().Type() == 0: // regular file
			err := os.Link(path, dstPath) // #nosec G122 -- Both the source checkpoint and temporary destination are owned by the local store.
			if err != nil {
				return fmt.Errorf("hardlink %s -> %s: %w", path, dstPath, err)
			}

			return nil

		case (info.Mode() & os.ModeSymlink) != 0:
			target, err := os.Readlink(path)
			if err != nil {
				return fmt.Errorf("readlink %s: %w", path, err)
			}

			if err := os.Symlink(target, dstPath); err != nil { // #nosec G122 -- Copies a local store symlink without resolving its target.
				return fmt.Errorf("symlink %s -> %s: %w", dstPath, target, err)
			}

			return nil

		default:
			return fmt.Errorf("unsupported file type %s mode=%s", path, info.Mode().String())
		}
	})
	if err != nil {
		return fmt.Errorf("walk: %w", err)
	}

	if err := fsyncDir(tmpDir); err != nil {
		return err
	}

	if err := fsyncDir(parent); err != nil {
		return err
	}

	if err := os.Rename(tmpDir, dstDir); err != nil {
		return fmt.Errorf("rename publish: %w", err)
	}

	return fsyncDir(parent)
}

// fsyncDir fsyncs a directory so its entries are durably recorded. On Windows, it's a no-op.
func fsyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}

	f, err := os.Open(dir) // #nosec G304 -- The caller supplies a local store directory for fsync.
	if err != nil {
		return fmt.Errorf("open dir for fsync %s: %w", dir, err)
	}

	defer func() {
		_ = f.Close()
	}()

	if err := f.Sync(); err != nil {
		return fmt.Errorf("fsync dir %s: %w", dir, err)
	}

	return nil
}

// Checkpoint creates a Pebble checkpoint at destDir with flushed WAL.
// This is a thin wrapper around pebble.DB.Checkpoint used for testing
// and backup operations that need a standalone copy of the database.
func (s *Store) Checkpoint(destDir string) error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return ErrStoreClosed
	}

	return db.Checkpoint(destDir, pebble.WithFlushedWAL())
}
