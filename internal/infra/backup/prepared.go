package backup

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"golang.org/x/sync/errgroup"
)

const preparedObjectCheckConcurrency = 16

// ValidatePreparedBackup checks immutable objects and monotonic checkpoint
// positions before a coordinator commits a recoverable publication intent.
func ValidatePreparedBackup(ctx context.Context, storage Storage, bucketID string, previous *Manifest, prepared *Manifest, executorNodeID uint64) error {
	if prepared == nil || prepared.Checkpoint == nil || len(prepared.Checkpoint.Files) == 0 {
		return errors.New("prepared backup has no checkpoint files")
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
	}

	if seed := prepared.Checkpoint.ReadIndex; seed != nil {
		if err := prepared.Checkpoint.validateReadIndex(bucketID); err != nil {
			return err
		}
		// Reserve space for the executor ID and a subsequent leadership fence
		// before committing the intent. Recovery must still fit the restore budget.
		fenced := *prepared
		fenced.ExecutorNodeID = executorNodeID
		fenced.PublicationFence = "0000000000000000-0000000000000000"
		if _, err := marshalManifest(&fenced, MaxRestoreManifestFiles, MaxRestoreManifestBytes); err != nil {
			return err
		}
	}
	// Verify every referenced object before the publication intent, but bound
	// concurrent requests so a large checkpoint does not serialize all HEADs.
	checks, checkCtx := errgroup.WithContext(ctx)
	checks.SetLimit(preparedObjectCheckConcurrency)
	for key := range checkpointKeySet(prepared) {
		if err := checkCtx.Err(); err != nil {
			break
		}
		checks.Go(func() error {
			exists, err := preparedFileExists(checkCtx, storage, key)
			if err != nil {
				return fmt.Errorf("checking prepared checkpoint object %q: %w", key, err)
			}
			if !exists {
				return fmt.Errorf("prepared checkpoint object %q is missing", key)
			}

			return nil
		})
	}

	if err := checks.Wait(); err != nil {
		return err
	}

	return ctx.Err()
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
