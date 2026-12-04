package backup

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type inventoryTestJobs struct {
	record *raftcmdpb.BackupPublishedCheckpoint
}

func (*inventoryTestJobs) ActiveByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupJob {
	return nil
}
func (*inventoryTestJobs) ForEachActive(func(*raftcmdpb.BackupJob)) {}
func (j *inventoryTestJobs) PublishedByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupPublishedCheckpoint {
	return j.record
}
func (j *inventoryTestJobs) PublishedByNode(node uint64) *raftcmdpb.BackupPublishedCheckpoint {
	if j.record != nil && j.record.GetExecutorNodeId() == node {
		return j.record
	}

	return nil
}

func TestNodeInventoryRequiresMatchingNodeAndStoreIncarnation(t *testing.T) {
	t.Parallel()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	incarnation, err := store.StoreIncarnation()
	require.NoError(t, err)
	manifest := &backupinfra.Manifest{Checkpoint: &backupinfra.CheckpointManifest{Files: map[string]backupinfra.CheckpointFile{"000010.sst": {Size: 3, Key: "bucket/data/000010.sst.hash"}}}}
	data, err := json.Marshal(manifest)
	require.NoError(t, err)
	jobs := &inventoryTestJobs{record: &raftcmdpb.BackupPublishedCheckpoint{ExecutorNodeId: 7, StoreIncarnation: incarnation, ManifestJson: data}}
	_, files, err := nodeInventory(store, jobs, 7)
	require.NoError(t, err)
	require.Contains(t, files, "000010.sst")
	_, files, err = nodeInventory(store, jobs, 8)
	require.NoError(t, err)
	require.Empty(t, files, "node 8 may also have 000010.sst with different bytes")
	jobs.record.StoreIncarnation = "previous-database"
	_, files, err = nodeInventory(store, jobs, 7)
	require.NoError(t, err)
	require.Empty(t, files, "checkpoint restore invalidates old SST identity")
}
