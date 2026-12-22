package indexbuilder

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

var errCheckpointAuditCertification = errors.New("checkpoint audit indexes could not be certified")

// checkpointHorizon distinguishes a live checkpoint's source Raft horizon
// from a restored checkpoint, whose source number is unordered here. A
// checkpoint already deleted in the fixed snapshot also has no local capture
// obligation. The returned target is in the destination Raft domain.
func checkpointHorizon(handle *dal.ReadHandle, id, appliedIndex, targetAppliedIndex uint64) (uint64, bool, error) {
	checkpointState, err := query.ReadQueryCheckpoint(handle, id)
	if err != nil {
		return 0, false, fmt.Errorf("reading query checkpoint %d restore provenance: %w", id, err)
	}
	restored := checkpointState == nil || checkpointState.GetRestoredFromBackup()
	if restored {
		return targetAppliedIndex, true, nil
	}

	return appliedIndex, false, nil
}

// materializePendingCheckpoint publishes from the common fold's completed
// certificate. Waiting here for audit progress would block the sole writer.
func (b *Builder) materializePendingCheckpoint(ctx context.Context, handle *dal.ReadHandle, id, horizon uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(id)) {
		return nil
	}
	rebuilding, generation := b.readStore.AuditProjectionStateWithGeneration()
	if rebuilding {
		return nil
	}
	progress, err := b.readStore.ReadRaftProgress()
	if err != nil {
		return err
	}
	if progress < horizon {
		return historyReplayInvariantf("checkpoint %d requires business certificate %d, projection has %d", id, horizon, progress)
	}
	if !b.readStore.RegisteredAuditIndexes() {
		auditProgress, err := b.readStore.ReadAuditRaftProgress()
		if err != nil {
			return err
		}
		if auditProgress < horizon {
			return nil
		}
	}

	if b.readStore.RegisteredAuditIndexes() {
		mainDir := b.pebbleStore.QueryCheckpointMainDir(id)
		// The fold's pinned horizon can outlive a capture or a deletion.
		// Sample live progress before the marker so a capture completed
		// before the applier advanced is visible to this check.
		applied, err := query.ReadLastAppliedIndex(handle.Live())
		if err != nil {
			return fmt.Errorf("reading live applied index for checkpoint %d: %w", id, err)
		}
		if !dal.CheckpointDirReady(mainDir) {
			if applied <= horizon {
				return fmt.Errorf("primary query checkpoint %d is unavailable", id)
			}
			b.logger.WithFields(map[string]any{"checkpointID": id, "horizon": horizon, "appliedIndex": applied}).
				Infof("Cannot certify query checkpoint after the primary capture boundary")

			return nil
		}
	}

	err = b.createReadIndexCheckpoint(ctx, id, generation)
	if errors.Is(err, errCheckpointAuditCertification) && ctx.Err() == nil {
		b.logger.WithFields(map[string]any{"checkpointID": id, "horizon": horizon}).
			Errorf("Query checkpoint remains unavailable: %v", err)

		return nil
	}

	return err
}

// finishCheckpointActions replays only the filesystem actions of the last
// committed fold, including after a restart. No later business fold or
// background mutation can pass this boundary while it remains pending.
func (b *Builder) finishCheckpointActions(ctx context.Context, handle *dal.ReadHandle, watermark uint64) error {
	if b.pendingCheckpointLog == 0 {
		return nil
	}

	record, err := query.ReadAuditEntry(ctx, handle, b.lastAuditSequence.Load())
	if err != nil {
		return err
	}
	auditLogs := query.NewAuditLogReader(handle)
	defer func() { _ = auditLogs.Close() }()
	logs, err := readCommittedAuditLogs(ctx, auditLogs, record)
	if err != nil {
		return err
	}
	for _, log := range logs {
		sequence := log.GetSequence()
		if sequence < b.pendingCheckpointLog {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if sequence > watermark {
			return historyReplayInvariantf("pending checkpoint log %d exceeds folded watermark %d", sequence, watermark)
		}
		payload := log.GetPayload()
		if deletion := payload.GetDeletedQueryCheckpoint(); deletion != nil {
			if err := b.deleteReadIndexCheckpoint(deletion.GetCheckpointId()); err != nil {
				return err
			}
		}
		if creation := payload.GetCreatedQueryCheckpoint(); creation != nil {
			horizon, restored, err := checkpointHorizon(handle, creation.GetCheckpointId(), creation.GetAppliedIndex(), b.projectionTargetAppliedIndex)
			if err != nil {
				return err
			}
			if !restored {
				if err := b.materializePendingCheckpoint(ctx, handle, creation.GetCheckpointId(), horizon); err != nil {
					return err
				}
			}
		}
	}

	batch := b.readStore.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if err := b.readStore.WritePendingCheckpointLog(batch, 0); err != nil {
		return err
	}
	if err := batch.Commit(); err != nil {
		return fmt.Errorf("clearing pending checkpoint work: %w", err)
	}
	b.pendingCheckpointLog = 0
	b.readStore.NotifyProgress()

	return nil
}

// checkpointLinkRetries bounds the retries of a read-index checkpoint whose
// SST hard-link raced a concurrent compaction ("link ... no such file or
// directory"). Pebble hard-links live SSTs last; if one is compacted away
// between the manifest snapshot and the link, the whole checkpoint call fails.
// Recreating the checkpoint re-snapshots the (now stable) LSM and succeeds.
const checkpointLinkRetries = 5

// The live fold holds the checkpoint boundary while certifying the copy.
const checkpointAuditWait = time.Second

// createReadIndexCheckpoint materializes a physical Pebble checkpoint of the read
// index for the given query checkpoint ID, atomically and crash-safely:
//
//  1. Build the checkpoint into a sibling temp directory (never the final path).
//  2. fsync the temp directory so its content is durable.
//  3. Atomically rename it into the final location.
//  4. Write the readiness marker LAST, only after the rename succeeded.
//
// A crash at any point before step 4 leaves either no final directory or a
// final directory without a marker — both are treated as "not materialized" by
// readers (openCheckpointStores). A half-written temp directory is never visible
// under the final path. Called only from the inline indexing path, at the moment
// the builder crosses the CreatedQueryCheckpoint log (so the snapshot is exactly
// MaxSequence). The action remains pending until publication or until the builder
// abandons certification. Retry discards unmarked residue and keeps a marked directory.
func (b *Builder) createReadIndexCheckpoint(ctx context.Context, checkpointID, auditGeneration uint64) (err error) {
	// Pebble may open frozen SSTs lazily during certification. Use the same
	// lease as checkpoint readers until the read-index copy is published.
	release, acquired := b.pebbleStore.AcquireQueryCheckpoint(checkpointID)
	if !acquired {
		return nil
	}
	defer release()

	finalDir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)

	// Already materialized on this replica (redundant call). Nothing to do.
	if dal.CheckpointDirReady(finalDir) {
		return nil
	}

	registeredAudit := b.readStore.RegisteredAuditIndexes()
	mainDir := b.pebbleStore.QueryCheckpointMainDir(checkpointID)
	if registeredAudit && !dal.CheckpointDirReady(mainDir) {
		return fmt.Errorf("primary query checkpoint %d is unavailable", checkpointID)
	}

	// Any leftover final directory here is a prior attempt that crashed before
	// writing the marker (never trusted — see the type doc): discard it.
	if err := os.RemoveAll(finalDir); err != nil {
		return fmt.Errorf("clearing stale read index checkpoint %d: %w", checkpointID, err)
	}

	tmpDir := finalDir + ".tmp"

	// pebble.Checkpoint fails with ErrExist if the target already exists, so the
	// temp dir must not linger from a previous crashed attempt.
	if err := os.RemoveAll(tmpDir); err != nil {
		return fmt.Errorf("clearing stale temp checkpoint %d: %w", checkpointID, err)
	}

	// Any error path after this point leaves a partial temp directory behind;
	// clean it up. After a successful rename tmpDir no longer exists, so this is
	// a harmless no-op on the happy path.
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	for attempt := range checkpointLinkRetries {
		err = b.readStore.CreateCheckpoint(tmpDir)
		if err == nil {
			break
		}

		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("creating read index checkpoint %d: %w", checkpointID, err)
		}

		// Clear the partial temp dir between attempts (not on the last one —
		// the deferred cleanup handles the give-up case).
		if attempt < checkpointLinkRetries-1 {
			b.logger.WithFields(map[string]any{
				"checkpointID": checkpointID,
				"attempt":      attempt + 1,
				"error":        err,
			}).Infof("Read index checkpoint hard-link raced compaction, retrying")

			if rmErr := os.RemoveAll(tmpDir); rmErr != nil {
				return fmt.Errorf("cleaning partial temp checkpoint %d: %w", checkpointID, rmErr)
			}
		}
	}

	if err != nil {
		return fmt.Errorf("creating read index checkpoint %d after %d attempts: %w", checkpointID, checkpointLinkRetries, err)
	}

	if registeredAudit {
		if err = b.alignCheckpointAuditIndexes(ctx, mainDir, tmpDir); err != nil {
			return fmt.Errorf("%w: checkpoint %d: %w", errCheckpointAuditCertification, checkpointID, err)
		}
	}

	// fsync the fully-built temp directory before the rename so its content is
	// durable independent of the rename.
	if err = dal.FsyncDir(tmpDir); err != nil {
		return fmt.Errorf("fsync temp checkpoint %d: %w", checkpointID, err)
	}

	// Atomic rename into the final location: a reader never sees a partial dir.
	if err = os.Rename(tmpDir, finalDir); err != nil {
		return fmt.Errorf("renaming checkpoint %d into place: %w", checkpointID, err)
	}

	// fsync the parent so the rename is durable before we vouch for it.
	if err = dal.FsyncDir(filepath.Dir(finalDir)); err != nil {
		return fmt.Errorf("fsync checkpoint %d parent: %w", checkpointID, err)
	}

	// Write the readiness marker LAST: readers (openCheckpointStores) only treat
	// the checkpoint as ready once this exists, guaranteeing a fully materialized,
	// atomically-renamed directory. (tmpDir is already renamed away, so the
	// deferred cleanup is a no-op if this fails; the markerless finalDir is then
	// treated as not-ready and rebuilt on the next attempt.)
	ready, err := b.readStore.MarkCheckpointReadyAtAuditGeneration(finalDir, auditGeneration)
	if err != nil {
		return fmt.Errorf("marking read index checkpoint %d ready: %w", checkpointID, err)
	}
	if !ready {
		return readstore.ErrAuditProjectionFailed
	}

	b.logger.WithFields(map[string]any{
		"checkpointID": checkpointID,
	}).Infof("Created read index query checkpoint")

	return nil
}

// Reconcile against the checkpoint's own registry and horizon. A live field
// may have been dropped or recreated by the time an older checkpoint is built.
func (b *Builder) alignCheckpointAuditIndexes(ctx context.Context, mainPath, readPath string) (err error) {
	main, err := dal.OpenReadOnly(mainPath, b.logger)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, main.Close()) }()
	projection, err := readstore.OpenCheckpointCopy(readPath, b.logger)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, projection.Close()) }()
	certifyCtx, cancel := context.WithTimeout(ctx, checkpointAuditWait)
	defer cancel()
	if err := reconcileAuditSearch(certifyCtx, main, projection, b.attrs.Index, b.auditBatchSize, true); err != nil {
		return err
	}
	if err := certifyCtx.Err(); err != nil {
		return err
	}

	return projection.DB().Flush()
}

// deleteReadIndexCheckpoint drives the same whole-checkpoint cleanup as the
// FSM. The shared DAL lease gate makes this duplicate trigger idempotent and
// prevents either component from being removed under an acquired reader.
func (b *Builder) deleteReadIndexCheckpoint(checkpointID uint64) error {
	if err := b.pebbleStore.DeleteQueryCheckpointFiles(checkpointID); err != nil {
		return fmt.Errorf("deleting query checkpoint %d: %w", checkpointID, err)
	}

	return nil
}
