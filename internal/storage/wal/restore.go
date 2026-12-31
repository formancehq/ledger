package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// CheckBeforeBootstrap inspects a stopped node without opening, creating or
// repairing its WAL. An interrupted index installation can leave a creation
// marker and a state-free WAL, but no snapshot or replacement in progress.
func CheckBeforeBootstrap(dir string) error {
	if _, err := os.Stat(dir); err != nil {
		return fmt.Errorf("checking restore WAL directory: %w", err)
	}
	for _, name := range []string{replacementWALDir, previousWALDir, legacySnapshotDir} {
		entries, err := os.ReadDir(filepath.Join(dir, name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if len(entries) != 0 {
			return fmt.Errorf("cannot reset restored index with existing Raft state in %s", name)
		}
	}
	active := filepath.Join(dir, etcdWalDir)
	entries, err := os.ReadDir(active)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var segments []string
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".wal" {
			segments = append(segments, filepath.Join(active, entry.Name()))
		}
	}
	if len(segments) == 0 {
		marked, err := pathExists(filepath.Join(dir, walCreationCompletedFile))
		if err != nil {
			return err
		}
		if marked || len(entries) != 0 {
			return errors.New("cannot verify uninitialized Raft WAL: missing segments")
		}

		return nil
	}
	populated, err := segmentsPopulated(segments)
	if err != nil {
		return err
	}
	if populated {
		return errors.New("cannot reset restored index after Raft bootstrap")
	}

	return nil
}
