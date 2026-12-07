package backup

import (
	"context"
	"fmt"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// publishedState is optional so older tests and the pre-activation path keep
// their existing job-state contract. Production uses BackupJobsState.
type publishedState interface {
	PublishedByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupPublishedCheckpoint
	PublishedByNode(uint64) *raftcmdpb.BackupPublishedCheckpoint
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
	if record == nil || record.GetExecutorNodeId() != nodeID {
		// Legacy inline records can still supply an inventory across
		// destinations. Referenced objects require the exact destination's
		// storage credentials, so a by-node reference cannot be read here.
		record = state.PublishedByNode(nodeID)
		if record != nil && record.GetPreparedManifestKey() != "" {
			return incarnation, nil, nil
		}
	}
	if record == nil || record.GetStoreIncarnation() != incarnation || record.GetExecutorNodeId() != nodeID {
		return incarnation, nil, nil
	}
	manifestData := record.GetManifestJson()
	if record.GetPreparedManifestKey() != "" {
		manifestData, err = readPreparedManifest(ctx, storage, dst.GetBucketId(), record.GetPreparedManifestKey(), record.GetPreparedManifestSha256(), record.GetPreparedManifestSize())
		if err != nil {
			return "", nil, fmt.Errorf("reading committed node SST inventory: %w", err)
		}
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
