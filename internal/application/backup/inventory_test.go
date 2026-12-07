package backup

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type inventoryTestJobs struct {
	record      *raftcmdpb.BackupPublishedCheckpoint
	destination *raftcmdpb.BackupDestination
}

func (*inventoryTestJobs) ActiveByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupJob {
	return nil
}
func (*inventoryTestJobs) ForEachActive(func(*raftcmdpb.BackupJob)) {}
func (j *inventoryTestJobs) PublishedByDestination(dst *raftcmdpb.BackupDestination) *raftcmdpb.BackupPublishedCheckpoint {
	if j.destination != nil && !proto.Equal(dst, j.destination) {
		return nil
	}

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
	dst := &raftcmdpb.BackupDestination{BucketId: "bucket", Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "test"}}}
	jobs := &inventoryTestJobs{destination: dst, record: &raftcmdpb.BackupPublishedCheckpoint{ExecutorNodeId: 7, StoreIncarnation: incarnation, ManifestJson: data}}
	storage := newRemoteStorage()
	_, files, err := nodeInventory(t.Context(), store, storage, dst, jobs, 7)
	require.NoError(t, err)
	require.Contains(t, files, "000010.sst")
	_, files, err = nodeInventory(t.Context(), store, storage, dst, jobs, 8)
	require.NoError(t, err)
	require.Empty(t, files, "node 8 may also have 000010.sst with different bytes")
	key, digest, size, err := storePreparedManifest(t.Context(), storage, "bucket", data)
	require.NoError(t, err)
	jobs.record.ManifestJson = nil
	jobs.record.PreparedManifestKey = key
	jobs.record.PreparedManifestSha256 = digest
	jobs.record.PreparedManifestSize = size
	_, files, err = nodeInventory(t.Context(), store, storage, dst, jobs, 7)
	require.NoError(t, err)
	require.Contains(t, files, "000010.sst")
	other := &raftcmdpb.BackupDestination{BucketId: "bucket", Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "another"}}}
	_, files, err = nodeInventory(t.Context(), store, storage, other, jobs, 7)
	require.NoError(t, err)
	require.Empty(t, files, "another destination cannot access this manifest reference")
	jobs.record.StoreIncarnation = "previous-database"
	_, files, err = nodeInventory(t.Context(), store, storage, dst, jobs, 7)
	require.NoError(t, err)
	require.Empty(t, files, "checkpoint restore invalidates old SST identity")
}
