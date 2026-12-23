package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/formancehq/ledger/v3/internal/application/restoreseed"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

type restoredReadIndexReady struct {
	installed bool
}

func (cfg Config) readIndexDir() string {
	if cfg.ReadIndexConfig.Dir != "" {
		return cfg.ReadIndexConfig.Dir
	}

	return filepath.Join(cfg.DataDir, "read-indexes")
}

func prepareRestoredReadIndex(cfg Config, w *wal.DefaultWAL) (restoredReadIndexReady, error) {
	var ready restoredReadIndexReady
	if cfg.Restore {
		return ready, nil
	}
	// Reject incompatible or uncommitted restores before touching either store.
	marker, err := validatedRestoreMarker(cfg.DataDir)
	if err != nil {
		return ready, fmt.Errorf("configuration safety check failed: %w", err)
	}
	if marker == nil {
		return ready, nil
	}
	// A crash after NewNode durably seeded its voter set can leave the old
	// RESTORED marker on disk. At that point this is a normal restart; the
	// live index may have been written by a released binary with no seed ID.
	// Match NewNode. A forced removal can fence the snapshot while the
	// WAL still has a durable voter set.
	_, initialConfState, err := w.InitialState()
	if err != nil {
		return ready, fmt.Errorf("reading WAL before restoring read index: %w", err)
	}
	if len(initialConfState.GetVoters()) != 0 {
		if _, err := os.Stat(filepath.Join(cfg.DataDir, "live")); errors.Is(err, os.ErrNotExist) {
			return ready, errors.New("cannot bootstrap restored data with an initialized Raft WAL and no live primary store; select the restore's fresh WAL directory")
		} else if err != nil {
			return ready, err
		}

		return ready, nil
	}
	walDir := cfg.RaftConfig.WalDir
	if err := restoreseed.ValidateLocation(cfg.DataDir, cfg.readIndexDir(),
		filepath.Join(walDir, "etcd"), filepath.Join(walDir, "snap"),
		filepath.Join(walDir, "etcd.next"), filepath.Join(walDir, "etcd.previous"),
		cfg.PebbleConfig.WALFailoverDir,
	); err != nil {
		return ready, err
	}
	if marker.ReadIndexGeneration == "" {
		// A RESTORED marker from a primary-only RC.7 restore has no secondary. Give
		// its empty index a unique generation too: a stale external index with a
		// coincidentally identical cursor must never be paired with this primary.
		generation, err := restoreseed.StageCold(context.Background(), cfg.DataDir)
		if err != nil {
			return ready, err
		}
		marker.ReadIndexGeneration = generation
		if _, err := node.WriteRestoredMarker(cfg.DataDir, *marker); err != nil {
			return ready, err
		}
	}
	if err := restoreseed.Install(cfg.DataDir, cfg.readIndexDir(), marker.ReadIndexGeneration); err != nil {
		return ready, fmt.Errorf("installing restored read index: %w", err)
	}

	return restoredReadIndexReady{installed: true}, nil
}
