package wal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	wal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

const (
	walCreationCompletedFile = "WAL_CREATION_COMPLETED"
	etcdWalDir               = "etcd"
	snapDir                  = "snap"
	walFormat                = "ledger-wal-v7"

	defaultPurgeInterval = 30 * time.Second
)

// Option configures a DefaultWAL instance.
type Option func(*DefaultWAL)

// DefaultWAL implements raft.Storage interface for etcd/raft using etcd/wal.
type DefaultWAL struct {
	// mu protects all mutable state (entries, snapshot, hardState)
	mu sync.RWMutex
	// walWriteMu serializes snapshot persistence, compaction, directory
	// replacement, and Close. Append is serialized with ApplySnapshot by
	// processReadies and must not wait for background snapshot I/O.
	// It precedes mu.
	walWriteMu sync.Mutex

	// HardState contains the current term and commit index
	hardState *raftpb.HardState

	// The snapshot is immutable and records the configuration at its index.
	snapshot *raftpb.Snapshot
	// The tracker may cover newer entries or a local force removal.
	confState           *raftpb.ConfState
	confStateIndex      uint64
	peerRoutes          []*raftcmdpb.PeerAddress
	removedMembers      removalHistory
	forcedSnapshotIndex *uint64

	// compactedIndex is the last entry incorporated into the compacted log
	// prefix. Its term remains available through compactedTerm so raft can
	// match an AppendEntries request at FirstIndex()-1. This boundary is
	// allowed to lag behind snapshot.Metadata.Index: a newer snapshot may be
	// published while older entries remain available for follower catch-up.
	compactedIndex uint64
	compactedTerm  uint64

	// DefaultWAL for storing log entries
	wal       *wal.WAL
	walClosed bool

	// In-memory cache of entries (for fast access)
	// This is rebuilt from DefaultWAL on startup
	entries []*raftpb.Entry

	logger      logging.Logger
	meter       metric.Meter
	dataDir     string
	snapshotter *Snapshotter
	etcdWalDir  string

	// Purger for old WAL segment files
	stopPurge     chan struct{}
	purgeDone     <-chan struct{}
	purgeInterval time.Duration

	// Zap logger for etcd WAL and purger
	zapLogger *zap.Logger

	// Metrics
	appendSaveHistogram      metric.Float64Histogram
	appendBatchSizeHistogram metric.Int64Histogram
}

// walDirPopulated reports whether the etcd WAL directory at walDir holds any
// consensus state that must never be deleted. It is used only on the
// creation-marker-missing startup branch to distinguish the disposable
// empty-bootstrap remnant (a crash between wal.Create and the marker write,
// which leaves a fresh state-free segment) from populated or ambiguous state
// (EN-1525).
//
// "Populated" is any of three signals, checked in a single raw-decoder pass so
// none is lost:
//   - a non-empty HardState (a StateType record carrying a term/vote/commit) —
//     losing it risks a double-vote → split brain;
//   - at least one log entry (an EntryType record) — losing an unsnapshotted
//     entry is acknowledged-write loss;
//   - a snapshot record carrying a ConfState with voters (a SnapshotType
//     record) — this is the persisted cluster membership. wal.ReadAll returns
//     only metadata/HardState/entries and drops the snapshot record entirely,
//     so a WAL that recorded CreateSnapshot(0, initialConfState) but crashed
//     before any HardState/entry would wrongly read as empty; scanning
//     SnapshotType directly closes that gap.
//
// The decoder is fed the raw *.wal segments opened read-only (no lock), so it
// does not conflict with a concurrent writer. Crucially we do NOT rely on
// wal.ReadAll / wal.OpenForRead here: their read-mode contract silently accepts
// a torn tail (io.ErrUnexpectedEOF) and returns the records decoded so far,
// which would let a segment truncated mid-write past its first record read as
// empty and be deleted. We instead inspect the terminal decode error: only a
// clean io.EOF is treated as fully read; a torn tail (io.ErrUnexpectedEOF) or
// any other error (CRC mismatch, unknown record type, open failure) is returned
// so the caller fails closed. A genuinely fresh, empty WAL decodes cleanly (its
// metadata + CRC + empty-snapshot records terminate on io.EOF) with no state and
// is reported as not populated.
func walDirPopulated(walDir string) (bool, error) {
	// etcd names segments %016x-%016x.wal, so a lexical sort is chronological.
	// A single concatenated decoder over all segments mirrors how etcd's own
	// ReadAll / ValidSnapshotEntries stream the directory.
	names, err := filepath.Glob(filepath.Join(walDir, "*.wal"))
	if err != nil {
		return false, fmt.Errorf("listing WAL segments for verification: %w", err)
	}
	slices.Sort(names)

	readers := make([]fileutil.FileReader, 0, len(names))
	var files []*os.File
	defer func() {
		for _, f := range files {
			_ = f.Close()
		}
	}()
	for _, name := range names {
		f, err := os.OpenFile(name, os.O_RDONLY, 0) // #nosec G304 G703 -- Files are enumerated beneath the configured local WAL directory.
		if err != nil {
			return false, fmt.Errorf("opening WAL segment %q for verification: %w", name, err)
		}
		files = append(files, f)
		readers = append(readers, fileutil.NewFileReader(f))
	}

	decoder := wal.NewDecoder(readers...)

	var populated bool
	rec := &walpb.Record{}
	for err = decoder.Decode(rec); err == nil; err = decoder.Decode(rec) {
		switch rec.GetType() {
		case wal.StateType:
			var hs raftpb.HardState
			if uErr := proto.Unmarshal(rec.GetData(), &hs); uErr != nil {
				return false, fmt.Errorf("decoding WAL HardState record for verification: %w", uErr)
			}
			if !raft.IsEmptyHardState(&hs) {
				populated = true
			}
		case wal.EntryType, wal.MembershipType:
			// Any log entry or committed membership means real consensus activity.
			populated = true
		case wal.SnapshotType:
			var snap walmembershippb.SnapshotRecord
			if uErr := proto.Unmarshal(rec.GetData(), &snap); uErr != nil {
				return false, fmt.Errorf("decoding WAL snapshot record for verification: %w", uErr)
			}
			// A snapshot record persisting cluster membership (voters) is state
			// we cannot rebuild; treat it as populated even at index 0.
			if len(snap.GetConfState().GetVoters()) > 0 {
				populated = true
			}
		}
	}

	// Only a clean end-of-stream means we read the whole WAL. A torn tail
	// (io.ErrUnexpectedEOF) or any other decode error is ambiguous — the caller
	// must fail closed rather than risk deleting unread consensus state.
	if !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("reading WAL for verification (possibly torn or corrupt): %w", err)
	}

	return populated, nil
}

// New creates a new DefaultWAL instance.
func New(dataDir string, logger logging.Logger, meter metric.Meter, opts ...Option) (_ *DefaultWAL, retErr error) {
	if err := mkdirAllSynced(dataDir); err != nil {
		return nil, fmt.Errorf("creating data directory: %w", err)
	}
	if err := recoverWALReplacement(dataDir); err != nil {
		return nil, fmt.Errorf("recovering WAL replacement: %w", err)
	}

	logger = logger.WithFields(map[string]any{"cmp": "wal"})

	snapshotter, err := NewSnapshotter(filepath.Join(dataDir, snapDir), logger)
	if err != nil {
		return nil, err
	}

	defer func() {
		if retErr != nil {
			_ = snapshotter.Close()
		}
	}()

	s := &DefaultWAL{
		entries:       make([]*raftpb.Entry, 0),
		hardState:     &raftpb.HardState{},
		snapshot:      &raftpb.Snapshot{},
		logger:        logger,
		meter:         meter,
		dataDir:       dataDir,
		snapshotter:   snapshotter,
		etcdWalDir:    filepath.Join(dataDir, etcdWalDir),
		purgeInterval: defaultPurgeInterval,
	}
	for _, opt := range opts {
		opt(s)
	}

	// Create metrics
	s.appendSaveHistogram, err = meter.Float64Histogram(
		"wal.append.save.duration",
		metric.WithDescription("Time spent saving entries to DefaultWAL"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating append save histogram: %w", err)
	}

	s.appendBatchSizeHistogram, err = meter.Int64Histogram(
		"wal.append.batch_size",
		metric.WithDescription("Number of entries appended at once"),
		metric.WithUnit("{entry}"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating append batch size histogram: %w", err)
	}

	type zapProvider interface {
		Zap() *zap.Logger
	}
	if zp, ok := logger.(zapProvider); ok {
		s.zapLogger = zp.Zap()
	} else {
		s.zapLogger = zap.NewNop()
	}

	zapLogger := s.zapLogger

	markerFilePath := filepath.Join(s.dataDir, walCreationCompletedFile)

	_, err = os.Stat(markerFilePath) // #nosec G703 -- A fixed marker name under the configured local WAL directory.
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("checking DefaultWAL creation completion marker: %w", err)
	}

	snap := &walpb.Snapshot{}
	fresh := err != nil

	if !fresh {
		s.logger.Infof("WAL creation completed, opening existing DefaultWAL")

		// List valid snapshot records from the etcd WAL (source of truth).
		validStart := time.Now()
		s.logger.Infof("Scanning WAL for valid snapshot entries")
		walSnaps, err := wal.ValidSnapshotEntriesForFormat(zapLogger, s.etcdWalDir, []byte(walFormat))
		if err != nil {
			return nil, fmt.Errorf("reading valid snapshot entries from WAL: %w", err)
		}
		s.logger.WithFields(map[string]any{
			"duration": time.Since(validStart).String(),
			"count":    len(walSnaps),
		}).Infof("WAL valid snapshot entries scanned")

		// Load the newest snap file that matches a WAL snapshot record.
		// This ensures orphaned snap files (written before a crash, without
		// a corresponding WAL record) are not used.
		loadStart := time.Now()
		loadedSnap, err := s.snapshotter.LoadNewestAvailable(walSnaps)
		if err != nil {
			return nil, fmt.Errorf("loading snapshot matching WAL: %w", err)
		}

		recovered := recoverSnapshotFromWAL(walSnaps)
		if recovered != nil && recovered.GetMetadata().GetIndex() >= loadedSnap.GetMetadata().GetIndex() &&
			!proto.Equal(recovered, loadedSnap) {
			loadedSnap = nil
		}

		if loadedSnap != nil {
			s.snapshot = loadedSnap
			s.logger.WithFields(map[string]any{
				"index": s.snapshot.GetMetadata().GetIndex(), "term": s.snapshot.GetMetadata().GetTerm(),
				"duration": time.Since(loadStart).String(),
			}).Infof("Loaded snapshot from disk")
		} else if recovered != nil {
			assert.Reachable("snap file recovered from WAL snapshot records", map[string]any{
				"index": recovered.GetMetadata().GetIndex(), "term": recovered.GetMetadata().GetTerm(), "walRecords": len(walSnaps),
			})
			s.snapshot = recovered
			s.logger.Infof("Recovered missing snapshot file from the WAL")
		}
		snap = &walpb.Snapshot{
			Index: new(s.snapshot.GetMetadata().GetIndex()),
			Term:  new(s.snapshot.GetMetadata().GetTerm()),
		}

		if loadedSnap == nil && s.snapshot.GetMetadata() != nil {
			// Regenerate the standard file from the WAL snapshot record.
			if err := s.snapshotter.Save(s.snapshot); err != nil {
				s.logger.WithFields(map[string]any{"error": err}).
					Errorf("Failed to persist recovered snapshot (node will retry recovery on next restart)")
			}
		}
		meta := s.snapshot.GetMetadata()
		s.confState = meta.GetConfState()
		s.confStateIndex = meta.GetIndex()
		routes, err := decodeSnapshotRoutes(s.snapshot)
		if err != nil {
			return nil, err
		}
		s.peerRoutes = routes.GetPeers()
		s.removedMembers, err = s.removedMembers.with(routes.GetRemovedMembers())
		if err != nil {
			return nil, err
		}

		walOpenStart := time.Now()
		s.wal, err = wal.Open(zapLogger, s.etcdWalDir, snap)
		if err != nil {
			return nil, fmt.Errorf("opening existing DefaultWAL: %w", err)
		}
		s.logger.WithFields(map[string]any{
			"duration": time.Since(walOpenStart).String(),
		}).Infof("WAL opened")
	} else {
		s.logger.Infof("DefaultWAL creation not completed, creating new DefaultWAL")

		// A WAL holding state on this branch means the creation marker was lost
		// while the fsynced WAL survived (marker dirent lost to a torn first
		// boot, marker deletion, disk repair). Deleting it would destroy vote
		// records (double-vote → split brain) and entries not yet in a snapshot
		// (acknowledged-write loss), so we MUST NOT fall through to os.RemoveAll
		// for any WAL we cannot PROVE is the disposable empty-bootstrap remnant.
		//
		// File presence alone is not the signal: a crash between wal.Create and
		// the marker write legitimately leaves a fresh, state-free segment here.
		// Only a WAL verified empty (no HardState AND no entries) is safe to
		// remove. A populated WAL (HardState or entries) or one we cannot read
		// (corrupt/ambiguous) fails startup with a contextual error. The
		// assert.Unreachable records the invariant breach for Antithesis, but it
		// is the mandatory return that follows — not the assert — that makes the
		// branch terminal in a production (no-op assert) build. See EN-1525.
		existing, globErr := filepath.Glob(filepath.Join(s.etcdWalDir, "*.wal"))
		if globErr != nil {
			return nil, fmt.Errorf("scanning for existing WAL segments in %q: %w", s.etcdWalDir, globErr)
		}
		if len(existing) > 0 {
			populated, inspectErr := walDirPopulated(s.etcdWalDir)
			switch {
			case inspectErr != nil:
				// Corrupt / unreadable / ambiguous: a WAL we cannot prove empty
				// may hold votes or unsnapshotted entries. Fail closed.
				assert.Unreachable("WAL present without creation marker could not be verified before cleanup", map[string]any{
					"walFileCount": len(existing),
					"walDir":       s.etcdWalDir,
					"error":        inspectErr.Error(),
				})

				return nil, fmt.Errorf("WAL segments present in %q without a creation marker and could not be verified; refusing to delete possibly-populated consensus state (manual intervention required): %w", s.etcdWalDir, inspectErr)
			case populated:
				assert.Unreachable("WAL recreation would discard an existing populated WAL directory", map[string]any{
					"walFileCount": len(existing),
					"walDir":       s.etcdWalDir,
				})

				return nil, fmt.Errorf("WAL segments present in %q without a creation marker hold consensus state (HardState or log entries); refusing to delete to avoid double-vote or acknowledged-write loss (manual intervention required)", s.etcdWalDir)
			}

			// Verified empty: the disposable empty-bootstrap remnant (a crash
			// between wal.Create and the marker write). Safe to remove below.
			s.logger.Infof("existing WAL directory verified empty (bootstrap remnant), recreating")
		}

		if err := os.RemoveAll(s.etcdWalDir); err != nil { // #nosec G703 -- A fixed etcd subdirectory under the locally configured WAL path.
			return nil, fmt.Errorf("removing existing DefaultWAL directory: %w", err)
		}

		// The created WAL is used directly: it is ready for appending and holds
		// no state to replay. Closing and reopening it would release the
		// segment flock, which a child forked concurrently (os/exec) keeps
		// holding until it execs, failing the reopen with fileutil.ErrLocked.
		created, err := wal.Create(zapLogger, s.etcdWalDir, []byte(walFormat))
		if err != nil {
			return nil, fmt.Errorf("creating new DefaultWAL: %w", err)
		}

		if err := writeWALCreationMarker(markerFilePath); err != nil {
			return nil, errors.Join(err, created.Close())
		}

		s.wal = created
	}

	readAllStart := time.Now()
	repaired := false
	if !fresh {
		repaired, err = s.replay(zapLogger, snap)
		if err != nil {
			return nil, err
		}
	}
	snapshotIndex := s.snapshot.GetMetadata().GetIndex()
	commit := s.hardState.GetCommit()
	if commit > snapshotIndex {
		if len(s.entries) == 0 || s.entries[len(s.entries)-1].GetIndex() < commit {
			return nil, errors.Join(fmt.Errorf("WAL suffix does not reach durable commit %d", commit), s.wal.Close())
		}
	}
	membership := s.wal.RecoveredMembership()
	if membership.GetMembershipIndex() > max(snapshotIndex, commit) {
		return nil, errors.Join(fmt.Errorf("WAL membership index %d exceeds durable coverage", membership.GetMembershipIndex()), s.wal.Close())
	}
	// A record at the same index as the snapshot may describe a later
	// forced removal. ReadAll already dropped records covered by the snapshot.
	if membership != nil && membership.GetMembershipIndex() >= snapshotIndex {
		s.confState = membership.GetConfState()
		s.confStateIndex = membership.GetMembershipIndex()
		s.peerRoutes = membership.GetPeers()
		s.removedMembers, err = s.removedMembers.with(membership.GetRemovedMembers())
		if err != nil {
			return nil, errors.Join(err, s.wal.Close())
		}
		s.forcedSnapshotIndex = membership.ForcedSnapshotIndex
		if err := validatePeerRoutes(s.confState, s.peerRoutes); err != nil {
			return nil, errors.Join(err, s.wal.Close())
		}
	}
	// etcd WAL replay starts immediately after the latest durable full
	// snapshot. That snapshot is therefore the compacted-prefix boundary after
	// a restart. Compact advances the boundary independently for the remainder
	// of this process lifetime.
	s.compactedIndex = snapshotIndex
	s.compactedTerm = s.snapshot.GetMetadata().GetTerm()

	s.logger.
		WithFields(map[string]any{
			"entries":          len(s.entries),
			"duration":         time.Since(readAllStart).String(),
			"repaired":         repaired,
			"hardState.Term":   s.hardState.GetTerm(),
			"hardState.Commit": s.hardState.GetCommit(),
			"snapshot.Index":   s.snapshot.GetMetadata().GetIndex(),
			"snapshot.Term":    s.snapshot.GetMetadata().GetTerm(),
		}).Infof("WAL replay completed")
	if err := cleanupReplacementWALs(dataDir); err != nil {
		s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to clean inactive WAL directories")
	}

	// Start background purger to delete old WAL segment files that have been
	// unlocked by ReleaseLockTo during compaction.
	s.stopPurge = make(chan struct{})
	// Use a nop logger for the purger to suppress the benign "failed to lock file"
	// warning that occurs when ReleaseLockTo keeps one extra segment locked.
	// The purger retries on the next cycle and eventually succeeds.
	s.purgeDone, _ = fileutil.PurgeFileWithDoneNotify(zap.NewNop(), s.etcdWalDir, ".wal", 1, s.purgeInterval, s.stopPurge)

	return s, nil
}

func writeWALCreationMarker(markerFilePath string) error {
	f, err := os.Create(markerFilePath) // #nosec G304 G703 -- A fixed marker name under the configured local WAL directory.
	if err != nil {
		return fmt.Errorf("creating DefaultWAL creation completion marker: %w", err)
	}

	if err := f.Sync(); err != nil {
		return errors.Join(fmt.Errorf("syncing DefaultWAL creation completion marker: %w", err), f.Close())
	}

	if err := f.Close(); err != nil {
		return fmt.Errorf("closing DefaultWAL creation completion marker: %w", err)
	}

	return nil
}

// replay loads the opened WAL's HardState and entries, repairing a torn tail
// record left by a crash.
func (s *DefaultWAL) replay(zapLogger *zap.Logger, snap *walpb.Snapshot) (repaired bool, err error) {
	s.logger.Infof("Loading WAL entries into memory")
	var metadata []byte
	metadata, s.hardState, s.entries, err = s.wal.ReadAll()
	if err != nil {
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			return false, fmt.Errorf("reading DefaultWAL entries: %w", err)
		}

		// WAL has a partially written record from a crash (OOMKill, SIGKILL, power loss).
		// The incomplete entries were never committed by Raft, so truncating is safe.
		s.logger.Errorf("========================================")
		s.logger.Errorf("WAL CORRUPTED: unexpected EOF detected")
		s.logger.Errorf("Attempting automatic repair by truncating incomplete records...")
		s.logger.Errorf("========================================")

		closeErr := s.wal.Close()
		if closeErr != nil {
			s.logger.WithFields(map[string]any{"error": closeErr}).Errorf("Failed to close corrupted WAL before repair")
		}

		if !wal.Repair(zapLogger, s.etcdWalDir) {
			return false, errors.New("WAL repair failed after unexpected EOF — manual intervention required")
		}

		s.logger.Errorf("WAL repair succeeded — re-opening WAL")
		repaired = true

		s.wal, err = wal.Open(zapLogger, s.etcdWalDir, snap)
		if err != nil {
			return false, fmt.Errorf("opening repaired WAL: %w", err)
		}

		metadata, s.hardState, s.entries, err = s.wal.ReadAll()
		if err != nil {
			return false, fmt.Errorf("reading repaired WAL entries: %w", err)
		}

		s.logger.Errorf("========================================")
		s.logger.Errorf("WAL recovery complete — %d entries recovered", len(s.entries))
		s.logger.Errorf("========================================")
	}
	if string(metadata) != walFormat {
		return false, errors.Join(fmt.Errorf("unsupported Ledger WAL format %q", metadata), s.wal.Close())
	}
	if s.hardState == nil {
		s.hardState = &raftpb.HardState{}
	}

	return repaired, nil
}

func recoverSnapshotFromWAL(walSnaps []*raftpb.Snapshot) *raftpb.Snapshot {
	for i := range slices.Backward(walSnaps) {
		if len(walSnaps[i].GetMetadata().GetConfState().GetVoters()) > 0 {
			return walSnaps[i]
		}
	}

	return nil
}

// InitialState returns the saved HardState and ConfState information.
//
// The ConfState is wrapped with raftpb.EnsureConfState so it (and all of its
// pointer fields) is never nil. raft v3.7 requires this: newRaft feeds the
// returned ConfState straight into confchange.Restore, which dereferences its
// slice fields — a nil ConfState (as an empty WAL would otherwise yield, since
// s.snapshot starts as &raftpb.Snapshot{} with a nil Metadata.ConfState) would
// panic. This mirrors what raft's own MemoryStorage.InitialState does.
//
// EnsureConfState mutates its argument in place (it sets a nil AutoLeave pointer
// field), so it must NOT be called on the shared ConfState: that value is owned
// by the shared snapshot and is only guarded by an RLock here, so a write through
// it races with concurrent InitialState / snapshot readers. We first clone the
// shared ConfState (or start from nil when there is none) and let EnsureConfState
// fill in the clone's pointer fields, leaving the shared value untouched.
func (s *DefaultWAL) InitialState() (*raftpb.HardState, *raftpb.ConfState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var confStateCopy *raftpb.ConfState
	if shared := s.confState; shared != nil {
		confStateCopy = proto.Clone(shared).(*raftpb.ConfState)
	}

	return s.hardState, raftpb.EnsureConfState(confStateCopy), nil
}

// Entries returns a slice of log entries in the range [lo, hi).
func (s *DefaultWAL) Entries(lo, hi, maxSize uint64) ([]*raftpb.Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if lo >= hi {
		return nil, fmt.Errorf("invalid range: lo=%d, hi=%d", lo, hi)
	}

	firstIndex := s.firstIndexLocked()
	lastIndex := s.lastIndexLocked()

	if lo < firstIndex {
		return nil, raft.ErrCompacted
	}

	if hi > lastIndex+1 {
		return nil, fmt.Errorf("entries[%d:%d) is out of bound [%d:%d]", lo, hi, firstIndex, lastIndex+1)
	}

	// Only contains dummy entries.
	if len(s.entries) == 0 {
		return nil, raft.ErrUnavailable
	}

	offset := s.entries[0].GetIndex()
	if lo < offset {
		return nil, raft.ErrCompacted
	}

	if hi > offset+uint64(len(s.entries)) {
		return nil, raft.ErrUnavailable
	}

	// Slice the entries
	ents := s.entries[lo-offset : hi-offset]

	// Limit size
	size := uint64(0)
	for i := range ents {
		size += uint64(proto.Size(ents[i])) // #nosec G115 -- A protobuf encoded size is nonnegative.
		if size > maxSize {
			ents = ents[:i+1]

			break
		}
	}

	// Cap the returned slice to its final length. Raft's Storage contract
	// permits callers to append to the returned slice (e.g. unstable entries
	// forwarded via MsgApp and serialized asynchronously). After contiguous
	// growth retains spare append capacity, an uncapped subrange or
	// maxSize-limited window would share writable slots with s.entries: a
	// caller append could overwrite retained entries, and a later append
	// could overwrite the caller's suffix. The full slice expression makes
	// the borrowed window ownership-safe — appends reallocate instead of
	// writing into s.entries' backing array. Matches raft.MemoryStorage.
	ents = slices.Clip(ents)

	return ents, nil
}

// Term returns the term of entry i.
func (s *DefaultWAL) Term(i uint64) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.termLocked(i)
}

// LastIndex returns the index of the last entry in the log.
func (s *DefaultWAL) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.lastIndexLocked(), nil
}

// lastIndexLocked returns the last index without acquiring lock (caller must hold lock).
func (s *DefaultWAL) lastIndexLocked() uint64 {
	if len(s.entries) == 0 {
		return s.snapshot.GetMetadata().GetIndex()
	}

	return s.entries[len(s.entries)-1].GetIndex()
}

// FirstIndex returns the index of the first log entry.
func (s *DefaultWAL) FirstIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.firstIndexLocked(), nil
}

// firstIndexLocked returns the first index without acquiring lock (caller must hold lock).
func (s *DefaultWAL) firstIndexLocked() uint64 {
	if len(s.entries) == 0 {
		return max(s.snapshot.GetMetadata().GetIndex(), s.compactedIndex) + 1
	}

	// Compact retains the boundary entry as a dummy so its term remains
	// available for matching, but the entry itself is no longer returned by
	// Entries. This mirrors raft.MemoryStorage's Storage contract.
	return max(s.entries[0].GetIndex(), s.compactedIndex+1)
}

// Snapshot returns the immutable snapshot suitable for Raft to send.
func (s *DefaultWAL) Snapshot() (*raftpb.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.forcedSnapshotIndex != nil && s.snapshot.GetMetadata().GetIndex() <= *s.forcedSnapshotIndex {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}

	return s.snapshot, nil
}

// SnapshotMetadata reads the installed snapshot even if Raft must wait for a
// new snapshot before sending it.
func (s *DefaultWAL) SnapshotMetadata() *raftpb.SnapshotMetadata {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.snapshot.GetMetadata()
}

// PeerRoutes returns an immutable view of the routes in the durable membership.
func (s *DefaultWAL) PeerRoutes() []*raftcmdpb.PeerAddress {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.peerRoutes
}

// PendingForcedRemovals returns the immutable view of local removals awaiting
// confirmation in the replicated Raft log.
func (s *DefaultWAL) PendingForcedRemovals() []*raftcmdpb.RemovedMemberEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.removedMembers.pending
}

// IsRemoved reports whether the given incarnation was durably retired.
func (s *DefaultWAL) IsRemoved(nodeID uint64, instanceID []byte) (bool, error) {
	if err := membership.ValidateInstanceID(instanceID); err != nil {
		return false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, exists := s.removedMembers.byIdentity[removedIdentity{nodeID, [membership.InstanceIDLen]byte(instanceID)}]

	return exists, nil
}

// Append appends entries to the log.
func (s *DefaultWAL) Append(hardState *raftpb.HardState, entries []*raftpb.Entry) error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()
	s.mu.Lock()

	if hardStateEqual(hardState, s.hardState) && len(entries) == 0 {
		s.mu.Unlock()

		return nil
	}

	var firstIdx, lastIdx uint64
	if len(entries) > 0 {
		firstIdx = entries[0].GetIndex()
		lastIdx = entries[len(entries)-1].GetIndex()
	}

	if s.logger.Enabled(logging.TraceLevel) {
		logger := s.logger.WithFields(map[string]any{
			"entries":          len(entries),
			"firstIndex":       firstIdx,
			"lastIndex":        lastIdx,
			"hardState.Term":   hardState.GetTerm(),
			"hardState.Vote":   hardState.GetVote(),
			"hardState.Commit": hardState.GetCommit(),
			"prevCommit":       s.hardState.GetCommit(),
			"cachedEntries":    len(s.entries),
		})
		logger.Tracef("WAL Append")
	}

	// Build the next cache window without publishing it before persistence.
	cached := s.entries
	if len(entries) > 0 {
		if len(cached) > 0 {
			offset := cached[0].GetIndex()

			last := entries[0].GetIndex() + uint64(len(entries)) - 1
			switch {
			case last < offset:
				// Stale append: every incoming entry precedes the cached
				// window. Forwarding them to wal.Save would rewind the
				// on-disk log past the active snapshot. Drop them — but
				// continue with HardState persistence below so a piggy-
				// backed term/vote/commit bump on the same call is not
				// silently lost (#301).
				if hardStateEqual(hardState, s.hardState) {
					s.mu.Unlock()

					return nil
				}

				entries = nil
			case entries[0].GetIndex() == offset+uint64(len(cached)):
				// Contiguous append: the incoming batch starts exactly at the
				// next index after the cached window. Grow in place so repeated
				// batches amortize instead of copying the full retained prefix
				// on every call (EN-1964). Entries() caps its borrowed window,
				// so this spare capacity cannot be aliased by Raft callers.
				cached = append(cached, entries...)
			case entries[0].GetIndex() > offset+uint64(len(cached)):
				// Gap (never produced by valid Raft, but preserved for the
				// existing defensive behaviour).
				cached = append(cached, entries...)
			default:
				truncateIndex := entries[0].GetIndex()
				var kept []*raftpb.Entry
				if truncateIndex > offset {
					kept = cached[:truncateIndex-offset]
				}

				// Allocate a new slice instead of appending into the old
				// backing array. Entries() returns sub-slices of s.entries
				// that end up in MsgApp messages serialized asynchronously
				// by the transport. Reusing the backing array after truncation
				// would overwrite entries the transport is still reading.
				merged := make([]*raftpb.Entry, len(kept)+len(entries))
				copy(merged, kept)
				copy(merged[len(kept):], entries)
				cached = merged
			}
		} else {
			cached = append(cached, entries...)
		}
	}

	previousCommit := s.hardState.GetCommit()
	newHardState := s.hardState
	if !raft.IsEmptyHardState(hardState) {
		newHardState = hardState
	}
	cs, routes, removed, membershipIndex, err := membershipAtCommit(s.confState, s.peerRoutes, s.removedMembers, cached, max(previousCommit, s.confStateIndex), newHardState.GetCommit())
	s.mu.Unlock()
	if err != nil {
		return err
	}

	// Save to DefaultWAL
	saveStart := time.Now()
	if cs != nil {
		err = s.wal.SaveWithMembership(&walmembershippb.MembershipState{
			HardState: newHardState, MembershipIndex: membershipIndex, ConfState: cs,
			Peers: routes, ForcedSnapshotIndex: s.forcedSnapshotIndex, RemovedMembers: removed.records,
		}, entries)
	} else {
		err = s.wal.Save(newHardState, entries)
	}
	s.appendSaveHistogram.Record(context.Background(), time.Since(saveStart).Seconds())
	s.appendBatchSizeHistogram.Record(context.Background(), int64(len(entries)))

	if err != nil {
		s.logger.WithFields(map[string]any{
			"error":            err,
			"hardState.Commit": newHardState.GetCommit(),
		}).Errorf("WAL Save failed")

		return err
	}
	s.mu.Lock()
	s.hardState = newHardState
	s.entries = cached
	if cs != nil {
		s.confState, s.confStateIndex, s.peerRoutes, s.removedMembers = cs, membershipIndex, routes, removed
	}
	s.mu.Unlock()

	return nil
}

// hardStateEqual returns true if a and b represent the same HardState.
// Nil is treated as an empty HardState.
func hardStateEqual(a, b *raftpb.HardState) bool {
	return a.GetTerm() == b.GetTerm() && a.GetVote() == b.GetVote() && a.GetCommit() == b.GetCommit()
}

// CreateSnapshot creates a snapshot at the given index.
func (s *DefaultWAL) CreateSnapshot(index uint64, cs *raftpb.ConfState, data []byte) error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()

	s.mu.Lock()

	s.logger.WithFields(map[string]any{"index": index}).Infof("Creating snapshot")

	// Allow creating snapshot on empty storage (for initial cluster setup or restore).
	// Otherwise, prevent creating snapshot at same or lower index.
	isEmptyStorage := s.snapshot.GetMetadata().GetIndex() == 0 &&
		len(s.snapshot.GetMetadata().GetConfState().GetVoters()) == 0 &&
		len(s.entries) == 0
	if !isEmptyStorage && index <= s.snapshot.GetMetadata().GetIndex() {
		s.mu.Unlock()

		return raft.ErrSnapOutOfDate
	}

	// Get term directly without taking another lock
	// For initial snapshot (index 0 on empty storage), use term 0
	// For restore snapshot (empty storage, index > 0), use term 1
	var (
		term uint64
		err  error
	)

	if s.snapshot.GetMetadata().GetIndex() == 0 && len(s.entries) == 0 {
		if index == 0 {
			// Initial snapshot at index 0 - use term 0
			term = 0
		} else {
			// Restore snapshot: WAL is empty but we have restored data at a non-zero index.
			// Use term 1 to start a new Raft term for the restored cluster.
			term = 1
		}
	} else {
		term, err = s.termLocked(index)
		if err != nil {
			s.mu.Unlock()

			return err
		}
	}

	if !isEmptyStorage && (index > s.hardState.GetCommit() ||
		index < s.confStateIndex) {
		s.mu.Unlock()

		return raft.ErrSnapshotTemporarilyUnavailable
	}
	if cs == nil {
		cs = s.confState
	}
	routes := &walmembershippb.SnapshotRoutes{
		Peers: s.peerRoutes, RemovedMembers: s.removedMembers.records,
	}
	if data != nil {
		supplied, err := wal.DecodeSnapshotRoutes(data)
		if err != nil {
			s.mu.Unlock()

			return err
		}
		routes.Peers = supplied.GetPeers()
	}
	data, err = wal.EncodeSnapshotRoutes(routes)
	if err != nil {
		s.mu.Unlock()

		return err
	}
	snap := &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index:     new(index),
			Term:      new(term),
			ConfState: cs,
		},
		Data: data,
	}
	// Restore/empty-storage snapshots have no retained log entries. The
	// snapshot itself is therefore the only matching point available to
	// Raft and becomes the compacted prefix boundary.
	becomesCompactedBoundary := len(s.entries) == 0
	s.mu.Unlock()

	if err := validatePeerRoutes(cs, routes.GetPeers()); err != nil {
		return err
	}

	// The snapshot is published once its file is durable, so a failed save
	// leaves the previous snapshot in place and the same index can be retried.
	if err := s.snapshotter.Save(snap); err != nil {
		return fmt.Errorf("saving snapshot file: %w", err)
	}

	// Write the WAL snapshot record BEFORE cleaning up old snap files.
	// If a crash occurs between Save and SaveSnapshot, the old snap file
	// is still on disk and LoadNewestAvailable will fall back to it.
	// Without this ordering, a crash would leave zero matching snap files,
	// causing the node to enter the fresh-start branch and lose cache state.
	if err := s.wal.SaveSnapshotRecord(snapshotRecord(snap, routes)); err != nil {
		return fmt.Errorf("saving snapshot record: %w", err)
	}

	// Publish the in-memory snapshot only after its WAL record is persisted.
	// Until both authorities agree, a retry must be able to create the same
	// snapshot again; publishing first would make the next maintenance tick
	// treat ErrSnapOutOfDate as success and compact against an unrecorded
	// snapshot.
	s.mu.Lock()
	s.snapshot = snap
	s.confState = cs
	s.confStateIndex = index
	s.peerRoutes = routes.GetPeers()
	s.forcedSnapshotIndex = nil
	if becomesCompactedBoundary {
		s.compactedIndex = index
		s.compactedTerm = term
	}
	s.mu.Unlock()

	// Safe to clean up old snap files now — the WAL record guarantees that
	// LoadNewestAvailable will match the new snap file on restart.
	s.snapshotter.CleanupOlderThan(snap.GetMetadata().GetIndex())

	s.logger.WithFields(map[string]any{"index": index}).Infof("Snapshot created")

	return nil
}

// MembershipIndex returns the last Raft index covered by InitialState's configuration.
func (s *DefaultWAL) MembershipIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.confStateIndex
}

// VerifyAppliedConfState checks the live tracker against durable membership.
func (s *DefaultWAL) VerifyAppliedConfState(cs *raftpb.ConfState, index uint64) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if index > s.confStateIndex {
		return fmt.Errorf("applied ConfState index %d exceeds WAL coverage %d", index, s.confStateIndex)
	}
	// Ready may deliver committed entries in more than one batch. Only
	// the batch reaching the durable configuration can compare it exactly.
	if index < s.confStateIndex {
		return nil
	}
	if err := cs.Equivalent(s.confState); err != nil {
		return fmt.Errorf("applied ConfState differs from WAL configuration: %w", err)
	}

	return nil
}

// PersistForcedConfState records a local removal without moving the snapshot
// or the commit index.
func (s *DefaultWAL) PersistForcedConfState(cs *raftpb.ConfState, retired *raftcmdpb.RemovedMemberEntry) error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()

	if s.walClosed {
		return errors.New("cannot persist membership in a closed WAL")
	}
	if err := s.checkForcedMembershipDirectory(); err != nil {
		return err
	}
	s.mu.RLock()
	index := s.confStateIndex
	snapshotIndex := s.snapshot.GetMetadata().GetIndex()
	removed := s.removedMembers
	currentRoutes := s.peerRoutes
	s.mu.RUnlock()
	routes := slices.DeleteFunc(slices.Clone(currentRoutes), func(peer *raftcmdpb.PeerAddress) bool {
		return !confStateHasPeer(cs, peer.GetNodeId())
	})
	if retired == nil && len(routes) != len(currentRoutes) {
		return errors.New("force removal of a registered peer requires its retired identity")
	}
	if retired != nil {
		if confStateHasPeer(cs, retired.GetNodeId()) {
			return errors.New("force-removed member is still in the emergency configuration")
		}
		var err error
		removed, err = removed.with([]*raftcmdpb.RemovedMemberEntry{proto.CloneOf(retired)})
		if err != nil {
			return err
		}
	}

	if err := s.wal.SaveWithMembership(&walmembershippb.MembershipState{
		MembershipIndex:     index,
		ConfState:           cs,
		Peers:               routes,
		ForcedSnapshotIndex: &snapshotIndex,
		RemovedMembers:      removed.records,
	}, nil); err != nil {
		return fmt.Errorf("saving local WAL membership: %w", err)
	}
	if err := s.checkForcedMembershipDirectory(); err != nil {
		return err
	}

	s.mu.Lock()
	s.confState = cs
	s.peerRoutes = routes
	s.removedMembers = removed
	s.forcedSnapshotIndex = &snapshotIndex
	s.mu.Unlock()

	return nil
}

func (s *DefaultWAL) checkForcedMembershipDirectory() error {
	if err := s.wal.CheckDirectory(); err != nil {
		return fmt.Errorf("%w: checking WAL segment directory: %w", ErrWALDirectoryMissing, err)
	}

	return nil
}

// termLocked returns the term of entry i without taking a lock (assumes lock is already held).
func (s *DefaultWAL) termLocked(i uint64) (uint64, error) {
	firstIndex := s.firstIndexLocked()
	lastIndex := s.lastIndexLocked()

	if i < firstIndex-1 {
		return 0, raft.ErrCompacted
	}

	if i > lastIndex {
		return 0, fmt.Errorf("term of index %d is out of bound", i)
	}

	if i == s.compactedIndex {
		return s.compactedTerm, nil
	}

	if len(s.entries) > 0 {
		offset := s.entries[0].GetIndex()
		if i >= offset && i < offset+uint64(len(s.entries)) {
			return s.entries[i-offset].GetTerm(), nil
		}

		if i < offset {
			return 0, raft.ErrCompacted
		}
	}

	return 0, raft.ErrUnavailable
}

// ApplySnapshot durably replaces the Raft log with an accepted received
// snapshot and the entries from the same Ready that follow it.
func (s *DefaultWAL) ApplySnapshot(snap *raftpb.Snapshot, readyState *raftpb.HardState, suffix []*raftpb.Entry) error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	snapIndex := snap.GetMetadata().GetIndex()
	snapTerm := snap.GetMetadata().GetTerm()

	s.logger.WithFields(map[string]any{
		"snapIndex":      snapIndex,
		"snapTerm":       snapTerm,
		"prevSnapIndex":  s.snapshot.GetMetadata().GetIndex(),
		"prevHardCommit": s.hardState.GetCommit(),
		"cachedEntries":  len(s.entries),
	}).Infof("WAL ApplySnapshot")

	for i, entry := range suffix {
		if entry.GetIndex() != snapIndex+uint64(i)+1 {
			return fmt.Errorf("received snapshot %d has noncontiguous Ready suffix at %d", snapIndex, entry.GetIndex())
		}
	}
	state := &raftpb.HardState{
		Term:   new(max(s.hardState.GetTerm(), snapTerm)),
		Vote:   new(s.hardState.GetVote()),
		Commit: new(max(s.hardState.GetCommit(), snapIndex)),
	}
	if state.GetTerm() > s.hardState.GetTerm() {
		state.Vote = new(uint64(0))
	}
	if !raft.IsEmptyHardState(readyState) {
		state = &raftpb.HardState{
			Term: new(readyState.GetTerm()), Vote: new(readyState.GetVote()), Commit: new(readyState.GetCommit()),
		}
	}
	if state.GetTerm() < max(s.hardState.GetTerm(), snapTerm) || state.GetCommit() < max(s.hardState.GetCommit(), snapIndex) {
		return fmt.Errorf("received snapshot %d has regressive HardState", snapIndex)
	}
	lastIndex := snapIndex + uint64(len(suffix))
	if state.GetCommit() > lastIndex {
		return fmt.Errorf("received snapshot %d with suffix through %d is behind commit %d", snapIndex, lastIndex, state.GetCommit())
	}
	snapshotRoutes, err := decodeSnapshotRoutes(snap)
	if err != nil {
		return err
	}
	baseHistory, err := s.removedMembers.with(snapshotRoutes.GetRemovedMembers())
	if err != nil {
		return err
	}
	// A replacement snapshot supplies the configuration. Preserve retirement
	// fences already durable here even if its donor never observed them.
	if len(baseHistory.records) != 0 {
		snapshotRoutes = &walmembershippb.SnapshotRoutes{
			Peers: snapshotRoutes.GetPeers(), RemovedMembers: baseHistory.records,
		}
		snap = proto.CloneOf(snap)
		snap.Data, err = wal.EncodeSnapshotRoutes(snapshotRoutes)
		if err != nil {
			return err
		}
	}
	cs, routes, removed, membershipIndex, err := membershipAtCommit(snap.GetMetadata().GetConfState(), snapshotRoutes.GetPeers(), baseHistory, suffix, snapIndex, state.GetCommit())
	if err != nil {
		return err
	}

	// The full snapshot must be durable before a WAL generation can refer to it.
	// Until the first directory rename the previous WAL remains the recovery source.
	if err := s.snapshotter.Save(snap); err != nil {
		return fmt.Errorf("saving snapshot file: %w", err)
	}
	if err := s.prepareReplacementWAL(snapshotRecord(snap, snapshotRoutes), state, suffix, cs, routes, removed, membershipIndex); err != nil {
		return err
	}
	close(s.stopPurge)
	<-s.purgeDone
	oldWAL := s.wal
	s.walClosed = true // Any error from here leaves this instance closed.
	// Close the old file pipeline while its original path still names the old
	// directory. Its shutdown removes a preallocated .tmp file by pathname.
	if err := oldWAL.Close(); err != nil {
		return fmt.Errorf("closing old WAL before replacement: %w", err)
	}
	if err := switchWALDirectory(s.dataDir); err != nil {
		return fmt.Errorf("switching WAL directory: %w", err)
	}
	walsnap := &walpb.Snapshot{Index: new(snapIndex), Term: new(snapTerm)}
	newWAL, err := wal.Open(s.zapLogger, s.etcdWalDir, walsnap)
	if err != nil {
		return fmt.Errorf("opening replacement WAL: %w", err)
	}
	_, _, _, err = newWAL.ReadAll()
	if err != nil {
		_ = newWAL.Close()

		return fmt.Errorf("reading replacement WAL: %w", err)
	}
	s.wal = newWAL
	s.walClosed = false
	s.stopPurge = make(chan struct{})
	s.purgeDone, _ = fileutil.PurgeFileWithDoneNotify(zap.NewNop(), s.etcdWalDir, ".wal", 1, s.purgeInterval, s.stopPurge)
	s.snapshot = snap
	s.confState = snap.GetMetadata().GetConfState()
	s.confStateIndex = snapIndex
	s.peerRoutes = snapshotRoutes.GetPeers()
	s.removedMembers = baseHistory
	s.forcedSnapshotIndex = nil
	if cs != nil {
		s.confState, s.confStateIndex, s.peerRoutes, s.removedMembers = cs, membershipIndex, routes, removed
	}
	s.hardState = state
	s.entries = append([]*raftpb.Entry(nil), suffix...)
	s.compactedIndex, s.compactedTerm = snapIndex, snapTerm
	s.snapshotter.CleanupOlderThan(snapIndex)
	if err := cleanupReplacementWALs(s.dataDir); err != nil {
		s.logger.WithFields(map[string]any{"error": err}).Errorf("Failed to clean inactive WAL directories")
	}

	return nil
}

// Compact compacts the log up to the given index.
func (s *DefaultWAL) Compact(compactIndex uint64) error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()
	s.mu.Lock()

	if compactIndex > s.snapshot.GetMetadata().GetIndex() {
		s.mu.Unlock()

		return fmt.Errorf(
			"index (%d) after last snapshot index(%d): %w",
			compactIndex,
			s.snapshot.GetMetadata().GetIndex(),
			raft.ErrCompacted,
		)
	}

	firstIndex := s.firstIndexLocked()
	if compactIndex < firstIndex {
		s.mu.Unlock()

		return fmt.Errorf("index before first index: %w", raft.ErrCompacted)
	}

	if len(s.entries) == 0 {
		s.mu.Unlock()

		return nil
	}

	compactTerm, err := s.termLocked(compactIndex)
	if err != nil {
		s.mu.Unlock()

		return fmt.Errorf("reading term at compaction index %d: %w", compactIndex, err)
	}
	// Truncate entries before compactIndex
	offset := s.entries[0].GetIndex()
	truncateIndex := compactIndex - offset
	if truncateIndex < uint64(len(s.entries)) {
		// IMPORTANT: Create a new slice to release memory of old entries.
		// Simply re-slicing with s.entries[truncateIndex:] keeps a reference
		// to the original backing array, preventing GC from reclaiming memory.
		s.entries = slices.Clone(s.entries[truncateIndex:])
	} else {
		// Set to nil instead of s.entries[:0] to release the backing array
		s.entries = nil
	}
	s.compactedIndex = compactIndex
	s.compactedTerm = compactTerm

	// Release s.mu before the I/O-bound ReleaseLockTo call.
	// The in-memory compaction is done; holding s.mu during file cleanup
	// would block Append (which also needs s.mu), stalling the Ready pipeline.
	s.mu.Unlock()

	// IMPORTANT: Release WAL file locks up to compactIndex.
	// This allows the etcd WAL to release memory associated with old log entries
	// and potentially remove old WAL segment files.
	// Without this call, the etcd WAL keeps file handles and memory indefinitely.
	s.releaseLockTo(compactIndex)

	return nil
}

// releaseLockTo makes WAL segment reclamation best-effort after the in-memory
// state has already advanced. Failure must not roll back a persisted snapshot
// or a completed in-memory compaction.
func (s *DefaultWAL) releaseLockTo(index uint64) {
	err := s.wal.ReleaseLockTo(index)
	if err != nil {
		s.logger.WithFields(map[string]any{
			"index": index,
			"error": err,
		}).Errorf("Failed to release WAL lock")
	}
}

// Close closes the DefaultWAL. Safe to call multiple times.
func (s *DefaultWAL) Close() error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()
	select {
	case <-s.stopPurge:
		// Already closed
	default:
		close(s.stopPurge)
		<-s.purgeDone
	}

	if s.walClosed {
		return nil
	}
	s.walClosed = true

	return s.wal.Close()
}
