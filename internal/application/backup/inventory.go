package backup

import (
	"context"
	"fmt"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// publishedState exposes the last committed checkpoint for each destination.
type publishedState interface {
	PublishedByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupPublishedCheckpoint
}

func nodeInventory(ctx context.Context, store *dal.Store, storage backupinfra.Storage, dst *raftcmdpb.BackupDestination, jobs BackupJobState, nodeID uint64) (string, map[string]backupinfra.CheckpointFile, error) {
	if store == nil {
		return "", nil, nil
	}
	incarnation, err := store.StoreIncarnation()
	if err != nil {
		return "", nil, err
	}
	state, ok := jobs.(publishedState)
	if !ok {
		return incarnation, nil, nil
	}
	record := state.PublishedByDestination(dst)
	if record == nil || record.GetStoreIncarnation() != incarnation || record.GetExecutorNodeId() != nodeID {
		return incarnation, nil, nil
	}
	manifestData, err := readPreparedManifest(ctx, storage, dst.GetBucketId(), record.GetPreparedManifestKey(), record.GetPreparedManifestSha256(), record.GetPreparedManifestSize())
	if err != nil {
		return "", nil, fmt.Errorf("reading committed node SST inventory: %w", err)
	}
	manifest, err := backupinfra.DecodeManifest(manifestData)
	if err != nil {
		return "", nil, fmt.Errorf("decoding committed node SST inventory: %w", err)
	}
	if manifest.Checkpoint == nil {
		return incarnation, nil, nil
	}

	return incarnation, manifest.Checkpoint.Files, nil
}
