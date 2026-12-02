package backup

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
)

// PublishPreparedBackup makes an already-uploaded checkpoint the current
// restore point. Remote backups deliberately do not prune in this first
// version: a delayed delete from an old coordinator could race a new job.
func PublishPreparedBackup(ctx context.Context, storage Storage, bucketID string, previous *Manifest, previousVersion string, prepared *Manifest, executorNodeID uint64) error {
	versioned, ok := storage.(ConditionalManifestStorage)
	if !ok {
		return errors.New("conditional manifest writes are required for prepared backups")
	}
	if err := ValidatePreparedBackup(ctx, storage, bucketID, previous, prepared, executorNodeID); err != nil {
		return err
	}
	prepared.ExecutorNodeID = executorNodeID

	return WriteManifestIfVersion(ctx, versioned, ManifestKey(bucketID), prepared, previousVersion)
}

// ValidatePreparedBackup checks immutable objects and monotonic checkpoint
// positions before a coordinator commits a recoverable publication intent.
func ValidatePreparedBackup(ctx context.Context, storage Storage, bucketID string, previous *Manifest, prepared *Manifest, executorNodeID uint64) error {
	if prepared == nil || prepared.Checkpoint == nil || len(prepared.Checkpoint.Files) == 0 {
		return errors.New("prepared backup has no checkpoint files")
	}
	if len(prepared.Exports) != 0 || prepared.ClusterPolicy != nil {
		return errors.New("prepared backup contains legacy sidecar data")
	}
	if executorNodeID == 0 {
		return errors.New("prepared backup has no executor node")
	}
	if previous != nil && previous.Checkpoint != nil {
		old, next := previous.Checkpoint, prepared.Checkpoint
		if next.LastAppliedIndex < old.LastAppliedIndex || next.LastLogSequence < old.LastLogSequence || next.LastAuditSequence < old.LastAuditSequence {
			return fmt.Errorf("prepared checkpoint regresses published checkpoint: applied %d/%d, log %d/%d, audit %d/%d",
				next.LastAppliedIndex, old.LastAppliedIndex, next.LastLogSequence, old.LastLogSequence, next.LastAuditSequence, old.LastAuditSequence)
		}
	}
	keys, err := listKeySet(ctx, storage, CheckpointPrefix(bucketID))
	if err != nil {
		return fmt.Errorf("listing prepared checkpoint objects: %w", err)
	}
	for name, file := range prepared.Checkpoint.Files {
		hash, hasHash := checkpointKeyHash(file.Key)
		if !filepath.IsLocal(filepath.FromSlash(name)) || !hasHash || file.Key != CheckpointFileKey(bucketID, name, hash) || file.Size < 0 {
			return fmt.Errorf("invalid prepared checkpoint file %q", name)
		}
		if _, exists := keys[file.Key]; !exists {
			return fmt.Errorf("prepared checkpoint object %q is missing", file.Key)
		}
	}

	return nil
}
