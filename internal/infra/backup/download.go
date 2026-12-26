package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ErrInvalidStagingName signals an invalid or ambiguous local destination.
var ErrInvalidStagingName = errors.New("invalid manifest entry")

// safeStagingName normalizes a manifest filename for use with the staging
// root. The os.Root operations enforce containment when files are created.
func safeStagingName(filename string) (string, error) {
	if filename == "" {
		return "", errors.New("manifest entry has empty filename")
	}

	osName := filepath.FromSlash(filename)

	if filepath.IsAbs(osName) {
		return "", fmt.Errorf("manifest entry %q is an absolute path", filename)
	}

	if !filepath.IsLocal(osName) {
		return "", fmt.Errorf("manifest entry %q escapes the staging directory", filename)
	}

	name := filepath.Clean(osName)
	if name == "." {
		return "", fmt.Errorf("manifest entry %q names the staging directory itself", filename)
	}

	return name, nil
}

// DownloadOptions controls one checkpoint transfer. Callbacks may run
// concurrently. FileVerified counts only verified, synced and closed files.
type DownloadOptions struct {
	// Sequential validates and writes each entry in turn for offline
	// bootstrap. Otherwise all names are checked before workers start.
	Sequential   bool
	Parallelism  int
	FileStarted  func(name string)
	FileVerified func(size int64)
	// BeforeSync is a per-transfer fault injection hook. The downloader
	// always calls Sync itself before reporting a file as verified.
	BeforeSync func(*os.File)
}

// DownloadCheckpointFiles downloads a primary or read-index inventory into
// a fresh staging root. Discard the whole root if any file or sync fails.
func DownloadCheckpointFiles(ctx context.Context, storage Storage, files map[string]CheckpointFile, dest *os.Root, options DownloadOptions) error {
	if !options.Sequential && options.Parallelism <= 0 {
		return errors.New("download parallelism must be positive")
	}
	transfer := func(ctx context.Context, name, filename string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if options.FileStarted != nil {
			options.FileStarted(filename)
		}
		cf := files[filename]
		if err := downloadOneFile(ctx, storage, dest, name, cf, options.BeforeSync); err != nil {
			return fmt.Errorf("downloading %s: %w", filename, err)
		}
		if options.FileVerified != nil {
			options.FileVerified(cf.Size)
		}

		return nil
	}
	names := make(map[string]string, len(files))
	for filename := range files {
		name, err := safeStagingName(filename)
		if err != nil {
			return fmt.Errorf("%w: non-local checkpoint filename: %w", ErrInvalidStagingName, err)
		}
		if previous, ok := names[name]; ok {
			return fmt.Errorf("%w: manifest entries %q and %q have the same staging name", ErrInvalidStagingName, previous, filename)
		}
		names[name] = filename
		if options.Sequential {
			if err := transfer(ctx, name, filename); err != nil {
				return err
			}
		}
	}
	if !options.Sequential {
		group, gctx := errgroup.WithContext(ctx)
		group.SetLimit(options.Parallelism)
		for name, filename := range names {
			group.Go(func() error { return transfer(gctx, name, filename) })
		}
		if err := group.Wait(); err != nil {
			return err
		}
	}

	return syncCheckpointDirectories(ctx, dest, names)
}

func syncCheckpointDirectories(ctx context.Context, dest *os.Root, names map[string]string) error {
	dirs := map[string]bool{".": true}
	for name := range names {
		for dir := filepath.Dir(name); !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
	}
	// A descendant sorts after its parent. Sync child directories before
	// their names in the parents and always commit the root last.
	delete(dirs, ".")
	children := make([]string, 0, len(dirs))
	for dir := range dirs {
		children = append(children, dir)
	}
	slices.Sort(children)
	slices.Reverse(children)
	for _, dir := range append(children, ".") {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, err := dest.Open(dir)
		if err != nil {
			return err
		}
		if err := errors.Join(dal.SyncDirHandle(d), d.Close()); err != nil {
			return fmt.Errorf("syncing directory %s: %w", dir, err)
		}
	}

	return nil
}

func downloadOneFile(ctx context.Context, storage Storage, dest *os.Root, name string, cf CheckpointFile, beforeSync func(*os.File)) error {
	if err := dest.MkdirAll(filepath.Dir(name), 0o750); err != nil {
		return fmt.Errorf("creating directory for %s: %w", name, err)
	}
	src, err := storage.GetFile(ctx, cf.Key)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }() // CopyVerified reports read errors.
	out, err := dest.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("creating file %s: %w", name, err)
	}
	_, err = cf.CopyVerified(out, src)
	if err == nil {
		if beforeSync != nil {
			beforeSync(out)
		}
		if syncErr := out.Sync(); syncErr != nil {
			err = fmt.Errorf("syncing checkpoint file: %w", syncErr)
		}
	}

	return errors.Join(err, out.Close())
}
