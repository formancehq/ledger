package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	wal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

const replacementWALDir = "etcd.next"
const previousWALDir = "etcd.previous"

func pathExists(path string) (bool, error) {
	_, err := os.Lstat(path) // #nosec G703 -- Used only for fixed names under the configured local WAL directory.
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	return false, err
}

// recoverWALReplacement resolves the only two intermediate directory states
// left by the two-rename switch. The active path remains etcd/.
func recoverWALReplacement(dataDir string) error {
	active := filepath.Join(dataDir, etcdWalDir)
	next := filepath.Join(dataDir, replacementWALDir)
	previous := filepath.Join(dataDir, previousWALDir)
	activeExists, err := pathExists(active)
	if err != nil {
		return fmt.Errorf("checking active WAL: %w", err)
	}
	if activeExists {
		return nil
	}
	previousExists, err := pathExists(previous)
	if err != nil {
		return fmt.Errorf("checking previous WAL: %w", err)
	}
	if !previousExists {
		nextExists, checkErr := pathExists(next)
		if checkErr != nil {
			return fmt.Errorf("checking replacement WAL: %w", checkErr)
		}
		if nextExists {
			return errors.New("replacement WAL exists without an active or previous WAL")
		}

		return nil
	}
	nextExists, err := pathExists(next)
	if err != nil {
		return fmt.Errorf("checking replacement WAL: %w", err)
	}
	source := previous
	if nextExists {
		// The switch had started only after the complete candidate was synced.
		source = next
	}
	if err := os.Rename(source, active); err != nil { // #nosec G703 -- Both names are fixed under the configured local WAL directory.
		return fmt.Errorf("recovering active WAL directory: %w", err)
	}
	if err := syncDirectory(dataDir); err != nil {
		return fmt.Errorf("syncing recovered WAL directory: %w", err)
	}

	return nil
}

// cleanupReplacementWALs runs only after the selected WAL and its matching
// snapshot have replayed successfully. It never touches the active etcd/ path.
func cleanupReplacementWALs(dataDir string) error {
	for _, name := range []string{replacementWALDir, previousWALDir} {
		if err := os.RemoveAll(filepath.Join(dataDir, name)); err != nil { // #nosec G703 -- The loop uses fixed inactive names under the local WAL directory.
			return fmt.Errorf("removing inactive WAL directory %s: %w", name, err)
		}
	}

	return syncDirectory(dataDir)
}

// mkdirSynced creates dir inside an existing parent and fsyncs that parent: a
// directory entry is only durable once the directory holding it has been
// fsynced.
func mkdirSynced(dir string) error {
	dir = filepath.Clean(dir)

	if err := os.Mkdir(dir, 0o750); err != nil {
		// An existing directory is usable; anything else occupying the path is not.
		info, statErr := os.Stat(dir)
		if statErr != nil || !info.IsDir() {
			return fmt.Errorf("creating %s: %w", dir, err)
		}
	}

	parent := filepath.Dir(dir)
	if err := syncDirectory(parent); err != nil {
		return fmt.Errorf("syncing %s: %w", parent, err)
	}

	return nil
}

// mkdirAllSynced creates dir and any missing ancestor, outermost first so every
// new entry is fsynced into a directory that already exists.
func mkdirAllSynced(dir string) error {
	missing, err := missingAncestors(dir)
	if err != nil {
		return err
	}

	for _, path := range slices.Backward(missing) {
		if err := mkdirSynced(path); err != nil {
			return err
		}
	}

	return nil
}

// missingAncestors returns dir and each of its ancestors that does not exist,
// deepest first, stopping at the first one that does.
func missingAncestors(dir string) ([]string, error) {
	var missing []string

	for path := filepath.Clean(dir); path != filepath.Dir(path); path = filepath.Dir(path) {
		info, err := os.Stat(path) // #nosec G703 -- Walks ancestors of a directory selected by local configuration.
		if err == nil {
			if !info.IsDir() {
				return nil, fmt.Errorf("%s is not a directory", path)
			}

			return missing, nil
		}

		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("checking %s: %w", path, err)
		}

		missing = append(missing, path)
	}

	return missing, nil
}

func syncDirectory(path string) error {
	dir, err := os.Open(path) // #nosec G304 G703 -- Only used to fsync locally configured WAL directories.
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return syncErr
	}

	return closeErr
}

// prepareReplacementWAL writes a complete candidate while etcd/ remains the
// recovery source. The incoming snapshot supplies the candidate's membership.
func (s *DefaultWAL) prepareReplacementWAL(snap *walmembershippb.SnapshotRecord, state *raftpb.HardState, suffix []*raftpb.Entry, cs *raftpb.ConfState, routes []*raftcmdpb.PeerAddress, removed removalHistory, membershipIndex uint64) error {
	dir := filepath.Join(s.dataDir, replacementWALDir)
	w, err := wal.Create(s.zapLogger, dir, []byte(walFormat))
	if err != nil {
		return fmt.Errorf("creating replacement WAL: %w", err)
	}
	cleanup := func(err error) error {
		_ = w.Close()
		_ = os.RemoveAll(dir) // #nosec G703 -- Removes only the fixed candidate subdirectory under the local WAL path.

		return err
	}
	if err := w.SaveSnapshotRecord(snap); err != nil {
		return cleanup(fmt.Errorf("saving replacement WAL snapshot: %w", err))
	}
	if cs != nil {
		err = w.SaveWithMembership(&walmembershippb.MembershipState{
			HardState: state, MembershipIndex: membershipIndex, ConfState: cs, Peers: routes, RemovedMembers: removed.records,
		}, suffix)
	} else {
		err = w.Save(state, suffix)
	}
	if err != nil {
		return cleanup(fmt.Errorf("saving replacement WAL state and suffix: %w", err))
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("closing replacement WAL: %w", err)
	}
	if err := syncDirectory(s.dataDir); err != nil {
		return fmt.Errorf("syncing replacement WAL directory: %w", err)
	}

	return nil
}

// switchWALDirectory uses two atomic renames and syncs the parent after each.
// Startup recovers either interrupted state from the previous/next directories.
func switchWALDirectory(dataDir string) error {
	active := filepath.Join(dataDir, etcdWalDir)
	next := filepath.Join(dataDir, replacementWALDir)
	previous := filepath.Join(dataDir, previousWALDir)
	if err := os.Rename(active, previous); err != nil {
		return fmt.Errorf("retiring active WAL: %w", err)
	}
	if err := syncDirectory(dataDir); err != nil {
		return fmt.Errorf("syncing retired WAL: %w", err)
	}
	if err := os.Rename(next, active); err != nil {
		return fmt.Errorf("publishing replacement WAL: %w", err)
	}
	if err := syncDirectory(dataDir); err != nil {
		return fmt.Errorf("syncing published WAL: %w", err)
	}

	return nil
}
