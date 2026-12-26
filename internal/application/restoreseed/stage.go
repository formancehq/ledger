// Package restoreseed stages a portable read index beside the primary restore.
// Only the generation named by the final RESTORED marker may become a live index.
package restoreseed

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

const stageDir = "restore-readindex-staging"
const cleanupDir = ".restore-readindex-cleanup"
const generationFile = ".restore-generation"
const ownerFile = ".restore-staging-owner"
const ownerTag = "ledger-read-index-restore-v1"

func seedPath(dataDir string) string { return filepath.Join(dataDir, stageDir, "readindex") }

// Discard removes staging left by a failed, canceled, or installed restore.
func Discard(dataDir string) (retErr error) {
	root, err := os.OpenRoot(dataDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()

	_, stageErr := root.Lstat(stageDir)
	_, cleanupErr := root.Lstat(cleanupDir)
	if stageErr != nil && !errors.Is(stageErr, os.ErrNotExist) {
		return stageErr
	}
	if cleanupErr != nil && !errors.Is(cleanupErr, os.ErrNotExist) {
		return cleanupErr
	}
	if stageErr != nil && cleanupErr != nil {
		return nil
	}
	if stageErr == nil && !hasTag(filepath.Join(dataDir, stageDir), ownerFile, ownerTag) {
		return fmt.Errorf("refusing to remove unowned read-index staging path %s", filepath.Join(dataDir, stageDir))
	}
	if cleanupErr != nil {
		if err := reserveDirectory(dataDir, cleanupDir, ownerFile, ownerTag, ""); err != nil {
			return err
		}
	}
	if !hasTag(filepath.Join(dataDir, cleanupDir), ownerFile, ownerTag) {
		return fmt.Errorf("refusing to use unowned read-index cleanup path %s", filepath.Join(dataDir, cleanupDir))
	}

	// The cleanup container retains its ownership tag even if removal of its
	// child stops halfway through. Clear any such child before detaching a
	// new stage. Sync both parents before removing a detached stage.
	discarded := filepath.Join(cleanupDir, stageDir)
	if err := syncDetachedStage(dataDir); err != nil {
		return err
	}
	if err := root.RemoveAll(discarded); err != nil {
		return err
	}
	if stageErr == nil {
		if err := detachStage(root, dataDir); err != nil {
			return err
		}
		if err := root.RemoveAll(discarded); err != nil {
			return err
		}
	}

	return dal.FsyncDir(filepath.Join(dataDir, cleanupDir))
}

// detachStage retires an owned staging tree into the owned cleanup container.
func detachStage(root *os.Root, dataDir string) error {
	if err := root.Rename(stageDir, filepath.Join(cleanupDir, stageDir)); err != nil {
		return err
	}

	return syncDetachedStage(dataDir)
}

func syncDetachedStage(dataDir string) error {
	if err := dal.FsyncDir(filepath.Join(dataDir, cleanupDir)); err != nil {
		return err
	}

	return dal.FsyncDir(dataDir)
}

// Install the ownership sentinel before publishing the staging directory name.
// A crash while reserving can leave only an empty/sentinel-only temporary
// directory, never a multi-terabyte tree that cannot be safely reclaimed.
func reserveDirectory(dataDir, name, tagName, tagValue, subdir string) (retErr error) {
	temp, err := os.MkdirTemp(dataDir, ".restore-reservation-")
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, os.RemoveAll(temp)) }()
	root, err := os.OpenRoot(temp)
	if err != nil {
		return err
	}
	// Windows cannot rename the reservation while its root handle is open.
	owner, err := root.OpenFile(tagName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return errors.Join(err, root.Close())
	}
	_, err = owner.WriteString(tagValue)
	if err := errors.Join(err, owner.Sync(), owner.Close(), root.Close()); err != nil {
		return err
	}
	if subdir != "" {
		if err := os.Mkdir(filepath.Join(temp, subdir), 0o750); err != nil {
			return err
		}
	}
	if err := dal.FsyncDir(temp); err != nil {
		return err
	}
	if err := os.Rename(temp, filepath.Join(dataDir, name)); err != nil {
		return err
	}

	return dal.FsyncDir(dataDir)
}

// StageCold prepares an owned, empty read store for an older backup or marker.
func StageCold(ctx context.Context, dataDir string) (string, error) {
	return Stage(ctx, dataDir, "", nil, nil, nil, backup.DownloadOptions{}, nil)
}

// Stage verifies the physical seed against the downloaded primary checkpoint.
// An absent extension or an explicitly unsupported version uses a fresh read
// store. A missing version or a corrupt supported seed fails the restore.
func Stage(ctx context.Context, dataDir, bucketID string, storage backup.Storage, checkpoint *backup.CheckpointManifest, primary dal.PebbleGetter, options backup.DownloadOptions, logger logging.Logger) (_ string, retErr error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if checkpoint != nil && checkpoint.ReadIndex != nil && checkpoint.ReadIndex.Version == 0 {
		return "", errors.New("read index requires a nonzero version")
	}
	if err := Discard(dataDir); err != nil {
		return "", fmt.Errorf("discarding stale read-index staging: %w", err)
	}
	dir := seedPath(dataDir)
	if err := reserveDirectory(dataDir, stageDir, ownerFile, ownerTag, "readindex"); err != nil {
		return "", err
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, Discard(dataDir))
		}
	}()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer func() { retErr = errors.Join(retErr, root.Close()) }()
	if checkpoint != nil && checkpoint.ReadIndex != nil {
		if checkpoint.ReadIndex.Version == backup.ReadIndexVersion {
			if len(checkpoint.Files) == 0 {
				return "", errors.New("read-index seed has no primary checkpoint files")
			}
			if err := backup.DownloadReadIndex(ctx, storage, bucketID, checkpoint, root, options); err != nil {
				return "", fmt.Errorf("downloading read-index seed: %w", err)
			}
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if err := readstore.PrepareRestoreSeed(ctx, dir, logger, primary, checkpoint.LastLogSequence, checkpoint.LastAuditSequence); err != nil {
				return "", fmt.Errorf("preparing read-index seed: %w", err)
			}
		} else {
			logger.Infof("Read-index backup version %d is unsupported; rebuilding indexes from primary history", checkpoint.ReadIndex.Version)
		}
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return "", err
	}
	if err := root.WriteFile(generationFile, []byte(id.String()), 0o600); err != nil {
		return "", err
	}
	// The marker commit must not outlive the files whose names it vouches for.
	if err := syncOrCopyTree(ctx, root, nil); err != nil {
		return "", fmt.Errorf("syncing prepared read-index seed: %w", err)
	}
	if err := dal.FsyncDir(dataDir); err != nil {
		return "", err
	}

	return id.String(), ctx.Err()
}
