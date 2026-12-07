package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Result contains statistics from a full backup run.
type Result struct {
	FilesUploaded     int
	FilesDeleted      int
	OrphansDeleted    int
	TotalFiles        int
	LastLogSequence   uint64
	LastAuditSequence uint64
	LastAppliedIndex  uint64
	Duration          time.Duration
}

// RunBackup performs a full checkpoint backup cycle.
// It flushes memtables, creates a Pebble checkpoint, uploads missing
// content-addressed files, publishes a manifest, and prunes stale objects.
//
// checkpointName is the name of the temporary checkpoint directory the
// store creates. Callers running multiple concurrent backups MUST pass
// distinct names so the underlying tmp/<name>/ directories do not
// collide on the local filesystem — the FSM mutex protects the
// destination slot, but the checkpoint directory is node-local.
func RunBackup(
	ctx context.Context,
	logger logging.Logger,
	store *dal.Store,
	storage Storage,
	bucketID string,
	checkpointName string,
) (*Result, error) {
	return RunBackupWithReadIndex(ctx, logger, store, storage, bucketID, checkpointName, "")
}

// RunBackupWithReadIndex publishes a primary checkpoint with an optional physical
// read-index seed. The caller owns the immutable read checkpoint. It must take
// that checkpoint first, so every row the indexer consumed belongs to the
// primary checkpoint captured here (or an earlier prefix of it).
func RunBackupWithReadIndex(
	ctx context.Context, logger logging.Logger, store *dal.Store, storage Storage,
	bucketID, checkpointName, readIndexCheckpointPath string,
) (*Result, error) {
	start := time.Now()
	key, err := query.ReadAuditKey(store)
	if err != nil {
		return nil, fmt.Errorf("reading audit key before full backup: %w", err)
	}
	if key == nil {
		return nil, errors.New("full backup requires a committed audit key")
	}

	manifestKey := ManifestKey(bucketID)

	// Flush committed memtables for a portable backup, then freeze the
	// primary after the caller has captured the read index. Follower sync
	// also uses CreateTemporaryCheckpoint but does not require this flush.
	if err := store.Flush(); err != nil {
		return nil, fmt.Errorf("flushing store before backup checkpoint: %w", err)
	}
	// The flushed WAL includes concurrent writes that reach the checkpoint
	// after the memtable flush and are not yet in its SSTs.
	checkpointPath, err := store.CreateTemporaryCheckpoint(checkpointName)
	if err != nil {
		return nil, fmt.Errorf("creating checkpoint: %w", err)
	}

	defer func() {
		_ = store.RemoveTemporaryCheckpoint(checkpointName)
	}()

	// Classify objects retired by this backup separately from orphans left
	// behind by a previous failed publication.
	prevManifest, err := ReadManifestOrEmpty(ctx, logger, storage, manifestKey)
	if err != nil {
		return nil, err
	}

	prevCheckpointKeys := checkpointKeySet(prevManifest)
	prevExportKeys := exportKeySet(prevManifest)

	// Determine which files still need uploading. A file whose
	// content-addressed key already exists on storage is byte-identical to what
	// is already there (that is what content-addressing guarantees), so it is
	// skipped — this is the incremental dedup, now keyed by content rather than
	// by name+size. Objects the new manifest will NOT reference are left in
	// place and removed by the post-manifest orphan prune.
	//
	// Existence is resolved with a single List of the checkpoint prefix rather
	// than one GetObject/HEAD per file: a full backup hashes hundreds/thousands
	// of SSTs and a per-file remote round trip would dominate the wall clock.
	// The List is done once and every computed content-addressed key is compared
	// against the returned set locally.
	existingKeys, err := listKeySet(ctx, storage, CheckpointPrefix(bucketID))
	if err != nil {
		return nil, fmt.Errorf("listing existing checkpoint objects: %w", err)
	}

	checkpoint, err := inspectBackupCheckpoint(logger, checkpointPath, readIndexCheckpointPath)
	if err != nil {
		return nil, err
	}

	// Count both immutable inventories before hashing or uploading either one.
	// A multi-TB full that cannot fit the restore file limit fails on directory
	// entries alone. Preserve released primary-only behavior when no seed exists.
	var maxFiles int
	var readIndexNames []string
	if readIndexCheckpointPath != "" {
		maxFiles = MaxRestoreManifestFiles
		readIndexNames, err = checkpointNames(ctx, readIndexCheckpointPath, true, maxFiles)
		if err != nil {
			return nil, fmt.Errorf("listing read index checkpoint: %w", err)
		}
	}
	primaryNames, err := checkpointNames(ctx, checkpointPath, false, maxFiles)
	if err != nil {
		return nil, fmt.Errorf("listing primary checkpoint: %w", err)
	}

	// All objects are immutable and uploaded before the manifest swap. Both
	// inventories share the same content-addressed keys, so identical files
	// need only one upload even if both checkpoints contain them.
	checkpointFiles, uploaded, err := uploadCheckpoint(ctx, storage, bucketID, checkpointPath, primaryNames, existingKeys)
	if err != nil {
		return nil, fmt.Errorf("uploading primary checkpoint: %w", err)
	}
	checkpoint.Files = checkpointFiles
	totalFiles := len(checkpointFiles)
	if readIndexCheckpointPath != "" {
		files, n, err := uploadCheckpoint(ctx, storage, bucketID, readIndexCheckpointPath, readIndexNames, existingKeys)
		if err != nil {
			return nil, fmt.Errorf("uploading read index checkpoint: %w", err)
		}
		checkpoint.ReadIndex = &ReadIndexManifest{
			Version: ReadIndexVersion, Files: files,
			InventorySHA256: readIndexBinding(checkpoint.Files, files),
		}
		uploaded += n
		totalFiles += len(files)
	}

	checkpoint.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	newManifest := &Manifest{Checkpoint: checkpoint}

	if err := WriteManifest(ctx, storage, manifestKey, newManifest); err != nil {
		return nil, fmt.Errorf("writing manifest: %w", err)
	}

	// Prune orphans now that the new manifest is committed. The manifest is
	// the authoritative inventory; anything under data/ or exports/ not in it is
	// dead weight — this includes both the stale checkpoint files this run
	// replaced and every export segment obsoleted by the new checkpoint, plus
	// files leaked by earlier runs that crashed before writing a manifest (the
	// diff step, which compares against the *previous manifest*, cannot reach
	// those). Running the prune strictly after WriteManifest is what makes the
	// cycle crash-safe: at no point is a still-referenced object deleted.
	deletedCheckpointKeys := pruneOrphans(ctx, logger, storage, checkpointKeyspace(bucketID), checkpointKeySet(newManifest))
	// The checkpoint replaces any legacy export inventory. Classify keys
	// referenced by that previous manifest as superseded files.
	deletedExportKeys := pruneOrphans(ctx, logger, storage, exportKeyspace(bucketID), nil)

	// Classify every deletion: a key the PREVIOUS manifest referenced — as a
	// checkpoint file OR an export segment — is something this run superseded,
	// ordinary churn reported as BackupResponse.files_deleted. A key no manifest
	// referenced is a true orphan (leaked by a run that crashed before writing a
	// manifest), reported as orphans_deleted.
	filesDeleted := 0
	orphansDeleted := 0

	for _, key := range deletedCheckpointKeys {
		if _, wasReferenced := prevCheckpointKeys[key]; wasReferenced {
			filesDeleted++
		} else {
			orphansDeleted++
		}
	}

	for _, key := range deletedExportKeys {
		if _, wasReferenced := prevExportKeys[key]; wasReferenced {
			filesDeleted++
		} else {
			orphansDeleted++
		}
	}

	duration := time.Since(start)

	logger.WithFields(map[string]any{
		"duration":          duration.String(),
		"uploaded":          uploaded,
		"filesDeleted":      filesDeleted,
		"orphansDeleted":    orphansDeleted,
		"total":             totalFiles,
		"lastLogSequence":   checkpoint.LastLogSequence,
		"lastAuditSequence": checkpoint.LastAuditSequence,
		"lastAppliedIndex":  checkpoint.LastAppliedIndex,
	}).Infof("Backup completed")

	return &Result{
		FilesUploaded: uploaded,
		// FilesDeleted counts objects this run superseded — checkpoint files and
		// export segments the previous manifest referenced that the new manifest
		// no longer does (normal roll-up churn). OrphansDeleted counts everything
		// else the post-manifest prune removed: files leaked by earlier runs that
		// crashed before writing a manifest.
		FilesDeleted:      filesDeleted,
		OrphansDeleted:    orphansDeleted,
		TotalFiles:        totalFiles,
		LastLogSequence:   checkpoint.LastLogSequence,
		LastAuditSequence: checkpoint.LastAuditSequence,
		LastAppliedIndex:  checkpoint.LastAppliedIndex,
		Duration:          duration,
	}, nil
}

// inspectBackupCheckpoint releases its two Pebble handles before the backup's
// potentially long upload. The two directories remain frozen throughout.
func inspectBackupCheckpoint(logger logging.Logger, checkpointPath, readIndexCheckpointPath string) (_ *CheckpointManifest, retErr error) {
	checkpointStore, err := dal.OpenReadOnly(checkpointPath, logger)
	if err != nil {
		return nil, fmt.Errorf("opening checkpoint for reading sequences: %w", err)
	}

	defer func() { retErr = errors.Join(retErr, checkpointStore.Close()) }()

	readHandle, handleErr := checkpointStore.NewDirectReadHandle()
	if handleErr != nil {
		return nil, fmt.Errorf("creating read handle: %w", handleErr)
	}

	defer func() { retErr = errors.Join(retErr, readHandle.Close()) }()

	lastAppliedIndex, err := query.ReadLastAppliedIndex(readHandle)
	if err != nil {
		return nil, fmt.Errorf("reading last applied index from checkpoint: %w", err)
	}

	lastLog, err := query.ReadLastLog(readHandle)
	if err != nil {
		return nil, fmt.Errorf("reading last log from checkpoint: %w", err)
	}

	var lastLogSeq uint64
	if lastLog != nil {
		lastLogSeq = lastLog.GetSequence()
	}

	lastAuditSeq, err := query.ReadLastAuditSequence(readHandle)
	if err != nil {
		return nil, fmt.Errorf("reading last audit sequence from checkpoint: %w", err)
	}

	// Validate the captured read progress against the frozen primary before any
	// remote upload. A failed capture never replaces the previous backup.
	if readIndexCheckpointPath != "" {
		if err := readstore.ValidateBackupSeed(readIndexCheckpointPath, logger, readHandle, lastLogSeq, lastAuditSeq); err != nil {
			return nil, fmt.Errorf("validating read index checkpoint: %w", err)
		}
	}

	return &CheckpointManifest{
		LastAppliedIndex:  lastAppliedIndex,
		LastLogSequence:   lastLogSeq,
		LastAuditSequence: lastAuditSeq,
	}, nil
}

// keyspace is one object namespace a backup chain owns: the listing root, and
// the test for whether a listed key was written by this chain rather than by
// another chain whose bucketID nests under this root. The two travel together
// so a prune can never be pointed at a root without the matching ownership
// test — see the recognisers in segment.go for why that matters.
type keyspace struct {
	root  string
	owned func(key string) bool
}

// checkpointKeyspace is the chain's checkpoint objects under data/.
func checkpointKeyspace(bucketID string) keyspace {
	return keyspace{
		root:  CheckpointPrefix(bucketID),
		owned: func(key string) bool { return ownsCheckpointKey(bucketID, key) },
	}
}

// exportKeyspace is the chain's incremental export segments under exports/.
func exportKeyspace(bucketID string) keyspace {
	return keyspace{
		root:  ExportPrefix(bucketID),
		owned: func(key string) bool { return ownsExportKey(bucketID, key) },
	}
}

// pruneOrphans lists every object under space.root and deletes those this chain
// owns whose key is not in expectedKeys. A nil or empty expectedKeys deletes
// every object this chain owns under the root. Keys the chain does not own are
// left untouched: a listing by prefix also returns a nested chain's live
// objects, and deleting those would destroy that backup.
//
// It returns the keys it successfully deleted so callers can classify them
// (e.g. stale-vs-orphan). Failures are logged and skipped (a transient List or
// Delete error must never fail the surrounding backup — the manifest is already
// committed and the next run will retry).
func pruneOrphans(ctx context.Context, logger logging.Logger, storage Storage, space keyspace, expectedKeys map[string]struct{}) []string {
	keys, err := storage.ListFiles(ctx, space.root)
	if err != nil {
		logger.WithFields(map[string]any{
			"prefix": space.root,
			"error":  err,
		}).Errorf("Failed to list backup objects for orphan prune (non-fatal)")

		return nil
	}

	var (
		deleted []string
		foreign int
	)

	for _, key := range keys {
		// Another chain's object, reachable here only because its bucketID
		// nests under this root. Never ours to delete.
		if !space.owned(key) {
			foreign++

			continue
		}

		if _, kept := expectedKeys[key]; kept {
			continue
		}

		if err := storage.DeleteFile(ctx, key); err != nil {
			logger.WithFields(map[string]any{
				"key":   key,
				"error": err,
			}).Errorf("Failed to delete orphan backup file (non-fatal)")

			continue
		}

		deleted = append(deleted, key)
	}

	if foreign > 0 {
		logger.WithFields(map[string]any{
			"prefix": space.root,
			"count":  foreign,
		}).Infof("Left objects of another backup chain untouched under this prefix; a backup bucket-id nests under this one")
	}

	return deleted
}

// checkpointKeySet returns the set of content-addressed checkpoint object keys a
// manifest references. Used to classify prune deletions: a deleted key present
// here was a live checkpoint file the manifest owned. A nil or checkpoint-less
// manifest yields an empty set.
func checkpointKeySet(manifest *Manifest) map[string]struct{} {
	if manifest == nil || manifest.Checkpoint == nil {
		return map[string]struct{}{}
	}

	keys := make(map[string]struct{}, len(manifest.Checkpoint.Files))
	for _, cf := range manifest.Checkpoint.Files {
		keys[cf.Key] = struct{}{}
	}

	if manifest.Checkpoint.ReadIndex != nil {
		for _, cf := range manifest.Checkpoint.ReadIndex.Files {
			keys[cf.Key] = struct{}{}
		}
	}

	return keys
}

// exportKeySet returns the set of export-segment object keys a manifest
// references. Used to classify prune deletions: a deleted export key present
// here was a live segment the previous manifest owned that a new full
// checkpoint superseded — normal roll-up churn, not an orphan. A nil or
// export-less manifest yields an empty set.
func exportKeySet(manifest *Manifest) map[string]struct{} {
	if manifest == nil {
		return map[string]struct{}{}
	}

	keys := make(map[string]struct{}, len(manifest.Exports))
	for _, seg := range manifest.Exports {
		keys[seg.Key] = struct{}{}
	}

	return keys
}

// listKeySet lists every object under prefix once and returns their keys as a
// set for local membership tests. This replaces a per-file remote existence
// probe (one GetObject/HEAD each) with a single List when many keys must be
// checked against storage.
func listKeySet(ctx context.Context, storage Storage, prefix string) (map[string]struct{}, error) {
	keys, err := storage.ListFiles(ctx, prefix)
	if err != nil {
		return nil, err
	}

	set := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		set[key] = struct{}{}
	}

	return set, nil
}

// checkpointNames enumerates immutable local files without reading their
// contents. A zero limit retains the primary-only backup's existing behavior.
func checkpointNames(ctx context.Context, dir string, readIndex bool, limit int) ([]string, error) {
	var names []string
	err := fs.WalkDir(os.DirFS(dir), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() || (readIndex && !validReadIndexFilename(name)) {
			return fmt.Errorf("invalid checkpoint file %q", name)
		}
		if limit > 0 && len(names) == limit {
			return fmt.Errorf("checkpoint exceeds restore limit of %d files per store", limit)
		}
		names = append(names, name)

		return nil
	})

	return names, err
}

// uploadCheckpoint uploads immutable files from a local Pebble checkpoint. It
// extends existingKeys after each successful Put so a second checkpoint can
// reuse identical objects. Failure may leave unreferenced objects; only a
// subsequent full's post-publication prune may remove them.
func uploadCheckpoint(ctx context.Context, storage Storage, bucketID, dir string, names []string, existingKeys map[string]struct{}) (map[string]CheckpointFile, int, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = root.Close() }()

	files := make(map[string]CheckpointFile, len(names))
	uploaded := 0
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, uploaded, err
		}
		cf, err := uploadCheckpointFile(ctx, storage, bucketID, root, name, existingKeys)
		if err != nil {
			return nil, uploaded, err
		}
		files[name] = cf
		if _, present := existingKeys[cf.Key]; !present {
			existingKeys[cf.Key] = struct{}{}
			uploaded++
		}
	}

	return files, uploaded, nil
}

func uploadCheckpointFile(ctx context.Context, storage Storage, bucketID string, root *os.Root, name string, existingKeys map[string]struct{}) (CheckpointFile, error) {
	f, err := root.Open(filepath.FromSlash(name))
	if err != nil {
		return CheckpointFile{}, err
	}
	defer func() { _ = f.Close() }() // read-only immutable source
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return CheckpointFile{}, fmt.Errorf("hashing %s: %w", name, err)
	}
	cf := CheckpointFile{Key: CheckpointFileKey(bucketID, name, hex.EncodeToString(h.Sum(nil))), Size: size}
	if _, present := existingKeys[cf.Key]; !present {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return CheckpointFile{}, err
		}
		if err := storage.PutFile(ctx, cf.Key, f, size); err != nil {
			return CheckpointFile{}, fmt.Errorf("uploading %s: %w", name, err)
		}
	}

	return cf, nil
}
