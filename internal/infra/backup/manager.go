package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// ErrReadIndexUnavailable indicates that preparation can be retried without
// the optional seed. Primary, cancellation and remote failures are fatal.
var ErrReadIndexUnavailable = readstore.ErrReadIndexUnavailable

func localCheckpointError(index bool, err error) error {
	if !index || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	return fmt.Errorf("%w: %w", ErrReadIndexUnavailable, err)
}

// A primary cleanup failure makes an otherwise optional error fatal.
func withPrimaryCleanup(err, cleanup error) error {
	if cleanup != nil && errors.Is(err, ErrReadIndexUnavailable) {
		return fmt.Errorf("%s; primary checkpoint cleanup: %w", err.Error(), cleanup)
	}

	return errors.Join(err, cleanup)
}

// Result contains statistics from a backup run.
type Result struct {
	FilesUploaded     int
	FilesDeleted      int
	OrphansDeleted    int
	TotalFiles        int
	TotalBytes        int64
	BytesUploaded     int64
	SSTFiles          int
	SSTFilesUploaded  int
	SSTBytes          int64
	SSTBytesUploaded  int64
	LastLogSequence   uint64
	LastAuditSequence uint64
	LastAppliedIndex  uint64
	Duration          time.Duration
}

// RunBackup explicitly publishes a primary-only checkpoint.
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
	result, _, err := runBackupWithInventory(ctx, logger, store, storage, bucketID, checkpointName, false, "", nil, "")

	return result, err
}

// RunBackupWithReadIndex publishes a primary checkpoint with a required physical
// read-index seed. The caller owns the immutable read checkpoint. It must take
// that checkpoint first, so every row the indexer consumed belongs to the
// primary checkpoint captured here (or an earlier prefix of it).
func RunBackupWithReadIndex(
	ctx context.Context, logger logging.Logger, store *dal.Store, storage Storage,
	bucketID, checkpointName, readIndexCheckpointPath string,
) (*Result, error) {
	if readIndexCheckpointPath == "" {
		return nil, errors.New("paired backup requires a read index checkpoint")
	}
	result, _, err := runBackupWithInventory(ctx, logger, store, storage, bucketID, checkpointName, false, "", nil, readIndexCheckpointPath)

	return result, err
}

// PrepareBackup explicitly uploads primary-only checkpoint objects and returns their complete
// manifest without publishing it or deleting any object. A coordinator must
// validate and publish the returned manifest while it owns the destination.
// It reuses a hash only for the same immutable SST filename and byte size in
// this node's current store incarnation. The caller establishes that identity
// from Raft. Pebble compaction emits new numbered SSTs and Checkpoint links or
// copies immutable source bytes; a database replacement rotates the incarnation.
func PrepareBackup(ctx context.Context, logger logging.Logger, store *dal.Store, storage Storage, bucketID, checkpointName, incarnation string, inventory map[string]CheckpointFile) (*Manifest, *Result, error) {
	result, manifest, err := runBackupWithInventory(ctx, logger, store, storage, bucketID, checkpointName, true, incarnation, inventory, "")

	return manifest, result, err
}

// PrepareBackupWithReadIndex prepares both stores for conditional publication.
// The inventory and incarnation belong exclusively to the primary store.
func PrepareBackupWithReadIndex(ctx context.Context, logger logging.Logger, store *dal.Store, storage Storage, bucketID, checkpointName, incarnation string, inventory map[string]CheckpointFile, readIndexCheckpointPath string) (*Manifest, *Result, error) {
	if readIndexCheckpointPath == "" {
		return nil, nil, errors.New("paired backup requires a read index checkpoint")
	}
	result, manifest, err := runBackupWithInventory(ctx, logger, store, storage, bucketID, checkpointName, true, incarnation, inventory, readIndexCheckpointPath)

	return manifest, result, err
}

func runBackupWithInventory(ctx context.Context, logger logging.Logger, store *dal.Store, storage Storage, bucketID, checkpointName string, prepareOnly bool, incarnation string, inventory map[string]CheckpointFile, readIndexCheckpointPath string) (_ *Result, _ *Manifest, retErr error) {
	start := time.Now()
	key, err := query.ReadAuditKey(store)
	if err != nil {
		return nil, nil, fmt.Errorf("reading audit key before backup: %w", err)
	}
	if key == nil {
		return nil, nil, errors.New("backup requires a committed audit key")
	}
	// This executor starts prehashing future SSTs after its first backup.
	// Pause callbacks during a backup so its own flush does not duplicate hash IO.
	store.PauseSSTPrehash()
	defer store.ResumeSSTPrehash()

	manifestKey := ManifestKey(bucketID)
	preflightDone := time.Now()

	// 1. Flush committed memtables for a portable backup, then create a
	// temporary checkpoint. Follower sync also uses CreateTemporaryCheckpoint
	// but does not require this extra flush.
	if err := store.Flush(); err != nil {
		return nil, nil, fmt.Errorf("flushing store before backup checkpoint: %w", err)
	}
	flushDone := time.Now()
	// Concurrent writes after the flush remain safe: WithFlushedWAL includes
	// the Pebble WAL in the checkpoint when required, and the upload includes
	// every checkpoint file.
	checkpointPath, err := store.CreateTemporaryCheckpoint(checkpointName)
	if err != nil {
		return nil, nil, fmt.Errorf("creating checkpoint: %w", err)
	}
	checkpointDone := time.Now()

	defer func() {
		if cleanup := store.RemoveTemporaryCheckpoint(checkpointName); cleanup != nil {
			if retErr != nil {
				retErr = withPrimaryCleanup(retErr, cleanup)
			} else {
				logger.Errorf("Removing temporary backup checkpoint: %v", cleanup)
			}
		}
	}()
	if incarnation != "" {
		current, err := store.StoreIncarnation()
		if err != nil {
			return nil, nil, fmt.Errorf("read store incarnation after checkpoint: %w", err)
		}
		if current != incarnation {
			inventory = nil
		}
	}

	checkpoint, err := inspectBackupCheckpoint(ctx, logger, checkpointPath, readIndexCheckpointPath)
	if err != nil {
		return nil, nil, err
	}
	inspected := time.Now()
	// 2. Bound both inventories before hashing either store. Only the primary
	// can reuse hashes: rebuilding the index can reuse an SST name and size
	// without changing the primary's incarnation.
	primary := checkpointSource{dir: checkpointPath, inventory: inventory, lookupPrehash: store.LookupPrehashedSST}
	index := checkpointSource{dir: readIndexCheckpointPath}
	sources := []*checkpointSource{&primary}
	limit := 0
	if readIndexCheckpointPath != "" {
		sources = append(sources, &index)
	}
	if prepareOnly || readIndexCheckpointPath != "" {
		limit = MaxRestoreManifestFiles
	}
	for _, source := range sources {
		source.names, err = checkpointNames(ctx, source.dir, source == &index, limit)
		if err == nil && len(source.names) == 0 {
			err = errors.New("empty checkpoint inventory")
		}
		if err != nil {
			return nil, nil, localCheckpointError(source == &index, err)
		}
	}
	var hashedBytes, prehashedBytes int64
	for _, source := range sources {
		if err := source.hashFiles(ctx, bucketID); err != nil {
			return nil, nil, fmt.Errorf("hashing checkpoint files: %w", localCheckpointError(source == &index, err))
		}
		for name, file := range source.files {
			if _, computed := source.prehashed[name]; computed {
				prehashedBytes += file.Size
			} else if _, reused := source.cached[name]; !reused {
				hashedBytes += file.Size
			}
		}
	}
	checkpointFiles, cached, prehashed := primary.files, primary.cached, primary.prehashed
	indexFiles := index.files
	hashDone := time.Now()

	// 3. A directly published backup reads the existing manifest. It is used
	// for two things: logging the upload
	// delta, and classifying which objects the post-manifest prune (step 8)
	// removes — objects the previous manifest referenced are stale checkpoint
	// files this run superseded (normal churn, counted as FilesDeleted), objects
	// it did not are true orphans leaked by a crashed run (OrphansDeleted).
	// Prepared S3 backups receive the previous manifest from Raft at the
	// coordinator and do not need an S3 manifest read during preparation.
	// Correctness of the upload no longer depends on diffing sizes — the
	// content-addressed key is the diff.
	prevManifest := &Manifest{}
	previousVersion := ""
	if !prepareOnly {
		if conditional, ok := storage.(ConditionalManifestStorage); ok {
			prevManifest, previousVersion, err = ReadManifestVersioned(ctx, conditional, manifestKey)
		} else {
			prevManifest, err = ReadManifestOrEmpty(ctx, logger, storage, manifestKey)
		}
		if err != nil {
			return nil, nil, err
		}
	}

	prevCheckpointKeys := checkpointKeySet(prevManifest)
	manifestReadDone := time.Now()

	// 4. Determine which files still need uploading. A file whose
	// content-addressed key already exists on storage is byte-identical to what
	// is already there (that is what content-addressing guarantees), so it is
	// skipped — this is the incremental dedup, now keyed by content rather than
	// by name+size. Objects the new manifest will NOT reference are left in
	// place and removed by the post-manifest orphan prune (step 8).
	//
	// Existence is resolved with a single List of the checkpoint prefix rather
	// than one GetObject/HEAD per file: a backup hashes hundreds/thousands
	// of SSTs and a per-file remote round trip would dominate the wall clock.
	// The List is done once and every computed content-addressed key is compared
	// against the returned set locally.
	existingKeys, err := listKeySet(ctx, storage, CheckpointPrefix(bucketID))
	if err != nil {
		return nil, nil, fmt.Errorf("listing existing checkpoint objects: %w", err)
	}
	// Never upload under a cached digest if the corresponding object is absent.
	// Rehash the local file first: an unexpected replacement must not be given
	// the old object's key, even if its filename and size happen to match.
	rehashMissingStart := time.Now()
	rehashedBytes, err := rehashMissingCachedFiles(ctx, bucketID, checkpointPath, checkpointFiles, cached, existingKeys)
	if err != nil {
		return nil, nil, err
	}
	hashedBytes += rehashedBytes
	rehashMissingDone := time.Now()
	logger.WithFields(map[string]any{"sstHashesReused": len(cached), "sstPrehashHits": len(prehashed)}).Infof("Backup SST hash inventory applied")
	storageListDone := time.Now()

	type upload struct {
		source    *checkpointSource
		name, key string
	}
	var toUpload []upload
	totalFiles := len(checkpointFiles) + len(indexFiles)
	var uploadedBytes int64
	var totalBytes, sstBytes, sstUploadedBytes int64
	var sstFiles, sstFilesUploaded int

	for _, source := range sources {
		for filename, cf := range source.files {
			totalBytes += cf.Size
			isSST := strings.HasSuffix(filename, ".sst")
			if isSST {
				sstFiles++
				sstBytes += cf.Size
			}
			if _, exists := existingKeys[cf.Key]; !exists {
				toUpload = append(toUpload, upload{source, filename, cf.Key})
				existingKeys[cf.Key] = struct{}{}
				uploadedBytes += cf.Size
				if isSST {
					sstFilesUploaded++
					sstUploadedBytes += cf.Size
				}
			}
		}
	}
	diffDone := time.Now()

	logger.WithFields(map[string]any{
		"totalFiles": totalFiles,
		"toUpload":   len(toUpload),
	}).Infof("Backup diff computed")

	// 5. Upload the new/changed files.
	//
	// Crash-safety ordering (EN-888 / EN-1055): every object the new manifest
	// will reference is uploaded BEFORE the manifest is written, and NO stale
	// object is deleted before the new manifest is committed. Uploads are
	// content-addressed, so this NEVER overwrites an object the currently
	// published manifest still references (a changed file — e.g. a grown Pebble
	// MANIFEST — lands on a new key). Combined with deferring all deletion to
	// the post-manifest orphan prune (step 8), this makes the whole cycle
	// crash-safe: a crash at any point before WriteManifest leaves the previous
	// manifest fully restorable, and a crash after it leaves the new one
	// restorable — there is never a window where the current manifest points at
	// a half-written or deleted object.
	for _, file := range toUpload {
		if err := uploadFile(ctx, storage, file.source.dir, file.key, file.name, file.source == &index); err != nil {
			return nil, nil, err
		}
	}
	uploadDone := time.Now()

	checkpoint.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	checkpoint.Files = checkpointFiles
	if indexFiles != nil {
		checkpoint.ReadIndex = &ReadIndexManifest{Version: ReadIndexVersion, Files: indexFiles, InventorySHA256: readIndexBinding(checkpointFiles, indexFiles)}
	}
	newManifest := &Manifest{FormatVersion: CurrentManifestFormatVersion, Checkpoint: checkpoint}
	if prepareOnly {
		if err := checkPreparedManifestBudget(*newManifest, MaxRestoreManifestFiles, MaxRestoreManifestBytes); err != nil {
			return nil, nil, localCheckpointError(indexFiles != nil, err)
		}
	}
	lastLogSeq, lastAuditSeq, lastAppliedIndex := checkpoint.LastLogSequence, checkpoint.LastAuditSequence, checkpoint.LastAppliedIndex
	preparationDone := time.Now()
	logger.WithFields(map[string]any{
		"preflightMs":      preflightDone.Sub(start).Milliseconds(),
		"flushMs":          flushDone.Sub(preflightDone).Milliseconds(),
		"checkpointMs":     checkpointDone.Sub(flushDone).Milliseconds(),
		"hashMs":           hashDone.Sub(inspected).Milliseconds(),
		"rehashMissingMs":  rehashMissingDone.Sub(rehashMissingStart).Milliseconds(),
		"sstHashesReused":  len(cached),
		"sstPrehashHits":   len(prehashed),
		"sstPrehashBytes":  prehashedBytes,
		"manifestReadMs":   manifestReadDone.Sub(hashDone).Milliseconds(),
		"storageListMs":    storageListDone.Sub(manifestReadDone).Milliseconds(),
		"diffMs":           diffDone.Sub(rehashMissingDone).Milliseconds(),
		"uploadMs":         uploadDone.Sub(diffDone).Milliseconds(),
		"checkpointReadMs": inspected.Sub(checkpointDone).Milliseconds(),
		"preparationMs":    preparationDone.Sub(start).Milliseconds(),
		"filesHashed":      totalFiles - len(cached) - len(prehashed),
		"bytesHashed":      hashedBytes,
		"filesUploaded":    len(toUpload),
		"bytesUploaded":    uploadedBytes,
	}).Infof("Backup preparation phases completed")
	if prepareOnly {
		return &Result{
			FilesUploaded:     len(toUpload),
			TotalFiles:        totalFiles,
			TotalBytes:        totalBytes,
			BytesUploaded:     uploadedBytes,
			SSTFiles:          sstFiles,
			SSTFilesUploaded:  sstFilesUploaded,
			SSTBytes:          sstBytes,
			SSTBytesUploaded:  sstUploadedBytes,
			LastLogSequence:   lastLogSeq,
			LastAuditSequence: lastAuditSeq,
			LastAppliedIndex:  lastAppliedIndex,
			Duration:          time.Since(start),
		}, newManifest, nil
	}

	if conditional, ok := storage.(ConditionalManifestStorage); ok {
		err = WriteManifestIfVersion(ctx, conditional, manifestKey, newManifest, previousVersion)
	} else {
		err = WriteManifest(ctx, storage, manifestKey, newManifest)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("writing manifest: %w", err)
	}

	// 8. Prune owned checkpoint objects under data/ now that the new manifest
	// is committed. Its checkpoint file list is authoritative for this prune:
	// unreferenced keys include files this run replaced and files leaked by
	// earlier runs that crashed before writing a manifest. Export objects under
	// exports/ are left untouched. Running the prune strictly after WriteManifest
	// keeps the cycle crash-safe: no still-referenced checkpoint object is deleted.
	expectedKeys := checkpointKeySet(newManifest)

	deletedCheckpointKeys := pruneOrphans(ctx, logger, storage, checkpointKeyspace(bucketID), expectedKeys)

	// Classify every deletion: a key the PREVIOUS manifest referenced as a
	// checkpoint file is something this run superseded,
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

	duration := time.Since(start)

	logger.WithFields(map[string]any{
		"duration":          duration.String(),
		"uploaded":          len(toUpload),
		"filesDeleted":      filesDeleted,
		"orphansDeleted":    orphansDeleted,
		"total":             totalFiles,
		"lastLogSequence":   lastLogSeq,
		"lastAuditSequence": lastAuditSeq,
		"lastAppliedIndex":  lastAppliedIndex,
	}).Infof("Backup completed")

	return &Result{
		FilesUploaded: len(toUpload),
		// FilesDeleted counts checkpoint objects this run superseded (normal
		// churn). OrphansDeleted counts everything
		// else the post-manifest prune removed: files leaked by earlier runs that
		// crashed before writing a manifest.
		FilesDeleted:      filesDeleted,
		OrphansDeleted:    orphansDeleted,
		TotalFiles:        totalFiles,
		TotalBytes:        totalBytes,
		BytesUploaded:     uploadedBytes,
		SSTFiles:          sstFiles,
		SSTFilesUploaded:  sstFilesUploaded,
		SSTBytes:          sstBytes,
		SSTBytesUploaded:  sstUploadedBytes,
		LastLogSequence:   lastLogSeq,
		LastAuditSequence: lastAuditSeq,
		LastAppliedIndex:  lastAppliedIndex,
		Duration:          duration,
	}, newManifest, nil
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

	if seed := manifest.Checkpoint.ReadIndex; seed != nil {
		for _, cf := range seed.Files {
			keys[cf.Key] = struct{}{}
		}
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

// Allow room for the coordinator's executor ID and any recovery fence. The
// executor does not yet know which ID will be written to the manifest.
func checkPreparedManifestBudget(manifest Manifest, maxFiles, maxBytes int) error {
	manifest.ExecutorNodeID = math.MaxUint64
	manifest.PublicationFence = "0000000000000000-0000000000000000"
	if len(manifest.Checkpoint.Files) > maxFiles {
		return fmt.Errorf("primary checkpoint exceeds %d files", maxFiles)
	}
	data, err := marshalManifest(&manifest, maxFiles, maxBytes)
	if err != nil {
		return err
	}
	// The legacy primary-only encoder uses indented JSON without a size cap.
	if len(data) > maxBytes {
		return fmt.Errorf("encoded manifest is %d bytes; restore limit is %d", len(data), maxBytes)
	}

	return nil
}

func uploadFile(ctx context.Context, storage Storage, checkpointPath, key, filename string, index bool) error {
	localPath := filepath.Join(checkpointPath, filepath.FromSlash(filename))

	file, err := os.Open(localPath) // #nosec G304 -- The name comes from enumerating the locally created Pebble checkpoint.
	if err != nil {
		return fmt.Errorf("opening %s for upload: %w", filename, localCheckpointError(index, err))
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()

		return fmt.Errorf("stat %s: %w", filename, localCheckpointError(index, err))
	}

	err = storage.PutFile(ctx, key, file, info.Size())
	_ = file.Close()

	if err != nil {
		// Only an unambiguous read failure on this exact file is local.
		// Joined errors may also include a shared storage failure.
		type multiError interface {
			error
			Unwrap() []error
		}
		if _, joined := errors.AsType[multiError](err); index && !joined {
			if pathErr, ok := errors.AsType[*os.PathError](err); ok && pathErr.Op == "read" && pathErr.Path == localPath {
				return fmt.Errorf("reading %s for upload: %w", filename, localCheckpointError(true, err))
			}
		}

		return fmt.Errorf("uploading %s: %w", filename, err)
	}

	return nil
}

type checkpointSource struct {
	dir               string
	names             []string
	inventory         map[string]CheckpointFile
	lookupPrehash     func(string, os.FileInfo) (string, bool)
	files             map[string]CheckpointFile
	cached, prehashed map[string]struct{}
}

// Only published hits need rehashing when the expected object is missing.
func (s *checkpointSource) hashFiles(ctx context.Context, bucketID string) error {
	s.files = make(map[string]CheckpointFile, len(s.names))
	s.cached = make(map[string]struct{})
	s.prehashed = make(map[string]struct{})
	for _, name := range s.names {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(s.dir, filepath.FromSlash(name))
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("invalid checkpoint file %q", name)
		}
		if filepath.Ext(name) == ".sst" {
			if known, ok := s.inventory[name]; ok && known.Size == info.Size() {
				if hash, valid := checkpointKeyHash(known.Key); valid && strings.HasSuffix(known.Key, "/data/"+name+"."+hash) {
					known.Key = CheckpointFileKey(bucketID, name, hash)
					s.files[name] = known
					s.cached[name] = struct{}{}

					continue
				}
			}
			if s.lookupPrehash != nil {
				if hash, ok := s.lookupPrehash(name, info); ok {
					s.files[name] = CheckpointFile{Size: info.Size(), Key: CheckpointFileKey(bucketID, name, hash)}
					s.prehashed[name] = struct{}{}

					continue
				}
			}
		}
		hash, err := hashFile(path)
		if err != nil {
			return fmt.Errorf("hashing %s: %w", name, err)
		}
		s.files[name] = CheckpointFile{Size: info.Size(), Key: CheckpointFileKey(bucketID, name, hash)}
	}

	return nil
}

func rehashMissingCachedFiles(ctx context.Context, bucketID, dir string, files map[string]CheckpointFile, cached map[string]struct{}, existing map[string]struct{}) (int64, error) {
	var rehashedBytes int64
	for name := range cached {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if _, exists := existing[files[name].Key]; exists {
			continue
		}
		hash, err := hashFile(filepath.Join(dir, filepath.FromSlash(name)))
		if err != nil {
			return 0, fmt.Errorf("rehashing missing cached SST %s: %w", name, err)
		}
		file := files[name]
		file.Key = CheckpointFileKey(bucketID, name, hash)
		files[name] = file
		rehashedBytes += file.Size
		delete(cached, name)
	}

	return rehashedBytes, nil
}

// hashFile returns the hex-encoded sha256 of a file's contents, streamed so
// memory stays bounded regardless of file size.
func hashFile(path string) (string, error) {
	f, err := os.Open(path) // #nosec G304 -- Called only for paths enumerated in the locally created Pebble checkpoint.
	if err != nil {
		return "", err
	}

	defer func() { _ = f.Close() }()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}

// inspectBackupCheckpoint releases its two Pebble handles before the backup's
// potentially long upload. The two directories remain frozen throughout.
func inspectBackupCheckpoint(ctx context.Context, logger logging.Logger, checkpointPath, readIndexCheckpointPath string) (_ *CheckpointManifest, retErr error) {
	checkpointStore, err := dal.OpenReadOnly(checkpointPath, logger)
	if err != nil {
		return nil, fmt.Errorf("opening checkpoint for reading sequences: %w", err)
	}

	defer func() { retErr = withPrimaryCleanup(retErr, checkpointStore.Close()) }()

	readHandle, handleErr := checkpointStore.NewDirectReadHandle()
	if handleErr != nil {
		return nil, fmt.Errorf("creating read handle: %w", handleErr)
	}

	defer func() { retErr = withPrimaryCleanup(retErr, readHandle.Close()) }()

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
	// remote upload. A failed capture cannot publish a paired manifest.
	if readIndexCheckpointPath != "" {
		if err := readstore.ValidateBackupSeed(ctx, readIndexCheckpointPath, logger, readHandle, lastLogSeq, lastAuditSeq); err != nil {
			return nil, fmt.Errorf("validating read index checkpoint: %w", err)
		}
	}

	return &CheckpointManifest{
		LastAppliedIndex:  lastAppliedIndex,
		LastLogSequence:   lastLogSeq,
		LastAuditSequence: lastAuditSeq,
	}, nil
}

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
