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
	for name, file := range prepared.Checkpoint.Files {
		hash, hasHash := checkpointKeyHash(file.Key)
		if !filepath.IsLocal(filepath.FromSlash(name)) || !hasHash || file.Key != CheckpointFileKey(bucketID, name, hash) || file.Size < 0 {
			return fmt.Errorf("invalid prepared checkpoint file %q", name)
		}
		exists, err := preparedFileExists(ctx, storage, file.Key)
		if err != nil {
			return fmt.Errorf("checking prepared checkpoint object %q: %w", file.Key, err)
		}
		if !exists {
			return fmt.Errorf("prepared checkpoint object %q is missing", file.Key)
		}
	}

	return nil
}

func preparedFileExists(ctx context.Context, storage Storage, key string) (bool, error) {
	if checker, ok := storage.(FileExistenceStorage); ok {
		return checker.FileExists(ctx, key)
	}
	// Other Storage implementations can verify exact keys through GetFile.
	// Close without reading; the prepared manifest contains the content hash.
	file, err := storage.GetFile(ctx, key)
	if errors.Is(err, ErrFileNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := file.Close(); err != nil {
		return false, err
	}

	return true, nil
}
