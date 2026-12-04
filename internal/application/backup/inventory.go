package backup

import (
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

func nodeInventory(store *dal.Store, jobs BackupJobState, nodeID uint64) (string, map[string]backupinfra.CheckpointFile, error) {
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
	record := state.PublishedByNode(nodeID)
	if record == nil || record.GetStoreIncarnation() != incarnation || record.GetExecutorNodeId() != nodeID {
		return incarnation, nil, nil
	}
	manifest, err := backupinfra.DecodeManifest(record.GetManifestJson())
	if err != nil {
		return "", nil, fmt.Errorf("decoding committed node SST inventory: %w", err)
	}
	if manifest.Checkpoint == nil {
		return incarnation, nil, nil
	}

	return incarnation, manifest.Checkpoint.Files, nil
}
