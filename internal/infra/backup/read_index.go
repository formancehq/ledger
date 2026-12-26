package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// A portable read-store checkpoint consists of flat Pebble files. Accept the
// names Pebble emits on every platform and exclude local control files (e.g.
// ".ready") and aliases such as trailing dots, ".." and Windows path syntax.
func validReadIndexFilename(name string) bool {
	if !filepath.IsLocal(name) || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".") {
		return false
	}
	for _, c := range name {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '-', c == '_':
		default:
			return false
		}
	}

	return true
}

// DownloadReadIndex stages a versioned read-store seed in its own newly
// created directory. Each final open is confined by dest; O_EXCL prevents
// replacing files through existing names, symlinks or case-folding aliases.
// On error the caller must discard the entire directory before retrying.
func DownloadReadIndex(ctx context.Context, storage Storage, bucketID string, checkpoint *CheckpointManifest, dest *os.Root, options DownloadOptions) error {
	if checkpoint == nil || checkpoint.ReadIndex == nil {
		return nil
	}
	if err := checkpoint.validateReadIndex(bucketID); err != nil {
		return err
	}

	return DownloadCheckpointFiles(ctx, storage, checkpoint.ReadIndex.Files, dest, options)
}

func (checkpoint *CheckpointManifest) validateReadIndex(bucketID string) error {
	seed := checkpoint.ReadIndex
	if seed.Version != ReadIndexVersion {
		return fmt.Errorf("unsupported read index checkpoint version %d", seed.Version)
	}
	if len(seed.Files) == 0 {
		return errors.New("empty read index checkpoint file inventory")
	}
	if len(seed.Files) > MaxRestoreManifestFiles {
		return fmt.Errorf("read index backup declares %d files (limit %d)", len(seed.Files), MaxRestoreManifestFiles)
	}
	if len(checkpoint.Files) > MaxRestoreManifestFiles {
		return fmt.Errorf("primary backup declares %d files (limit %d)", len(checkpoint.Files), MaxRestoreManifestFiles)
	}
	if err := checkpoint.verifyReadIndexBinding(); err != nil {
		return err
	}
	for name, cf := range seed.Files {
		if !validReadIndexFilename(name) {
			return fmt.Errorf("invalid read index checkpoint filename %q", name)
		}
		hash, ok := checkpointKeyHash(cf.Key)
		if !ok || cf.Size < 0 || cf.Key != CheckpointFileKey(bucketID, name, hash) {
			return fmt.Errorf("%w: invalid read index object for %q", ErrCheckpointFileCorrupted, name)
		}
	}

	return nil
}
