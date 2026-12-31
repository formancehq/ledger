package restoreseed

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

// Rebuild replaces only the staged index of a stopped, finalized restore.
func Rebuild(ctx context.Context, dataDir, walDir string) error {
	marker, err := node.ReadRestoredMarker(dataDir)
	if err != nil {
		return err
	}
	if marker == nil || marker.StorageSchemaVersion != dal.CurrentStorageSchemaVersion || marker.LastAppliedIndex == 0 {
		return errors.New("expected a finalized RESTORED marker with current schema and nonzero applied index")
	}
	if err := wal.CheckBeforeBootstrap(walDir); err != nil {
		return err
	}
	if err := checkPrimary(dataDir, marker); err != nil {
		return fmt.Errorf("checking finalized primary: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// First commit the primary-only form recognized by normal startup. Only
	// after that rename and parent sync can StageCold retire the old seed.
	// An interruption between writes leaves a bootable primary-only restore.
	marker.ReadIndexGeneration = ""
	if _, err := node.WriteRestoredMarker(dataDir, *marker); err != nil {
		return err
	}
	id, err := StageCold(ctx, dataDir)
	if err != nil {
		return err
	}
	marker.ReadIndexGeneration = id
	_, err = node.WriteRestoredMarker(dataDir, *marker)

	return err
}

func checkPrimary(dataDir string, marker *node.RestoredMarker) (retErr error) {
	pending, err := dal.PendingRestoreCheckpoint(dataDir)
	if err != nil {
		return err
	}
	if !pending {
		return errors.New("expected checkpoint 0 and no live primary")
	}
	if _, err := os.Lstat(filepath.Join(dataDir, "live.staging")); err == nil {
		return errors.New("live primary installation has already started")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	primary, err := dal.OpenReadOnly(filepath.Join(dataDir, "checkpoints", "0"), logging.NopZap())
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, primary.Close()) }()
	cfg, err := query.ReadPersistedConfig(primary)
	if err != nil {
		return err
	}
	if cfg != nil {
		return errors.New("checkpoint still contains a cluster identity")
	}
	index, err := query.ReadLastAppliedIndex(primary)
	if err != nil {
		return err
	}
	timestamp, err := query.ReadLastAppliedTimestamp(primary)
	if err != nil {
		return err
	}
	if marker.LastAppliedIndex != index || marker.LastAppliedTimestamp != timestamp {
		return errors.New("checkpoint boundary does not match RESTORED")
	}

	return nil
}
