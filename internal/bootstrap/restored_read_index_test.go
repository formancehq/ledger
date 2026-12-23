package bootstrap

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/restoreseed"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func TestPrepareRestoredReadIndexHonorsWALBootstrapBoundary(t *testing.T) {
	t.Parallel()
	data, index := t.TempDir(), t.TempDir()
	logger := logging.NopZap()
	cfg := Config{DataDir: data, ReadIndexConfig: ReadIndexConfig{Dir: index}}
	cfg.RaftConfig.WalDir = t.TempDir()
	w, err := wal.New(cfg.RaftConfig.WalDir, logger, noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	old := node.RestoredMarker{LastAppliedIndex: 43, StorageSchemaVersion: CurrentStorageSchemaVersion}
	published, err := node.WriteRestoredMarker(data, old)
	require.NoError(t, err)
	require.True(t, published)
	require.NoError(t, w.CreateSnapshot(43, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	_, err = prepareRestoredReadIndex(cfg, w)
	require.ErrorContains(t, err, "initialized Raft WAL and no live primary store")
	require.NoError(t, os.Mkdir(filepath.Join(data, "live"), 0o700))
	target := filepath.Join(index, "readindex")
	require.NoError(t, os.Mkdir(target, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(target, "00012.sst"), []byte("live index"), 0o600))
	_, err = prepareRestoredReadIndex(cfg, w)
	require.NoError(t, err)
	got, err := node.ReadRestoredMarker(data)
	require.NoError(t, err)
	require.Equal(t, &old, got)
	require.FileExists(t, filepath.Join(target, "00012.sst"))
}

func TestPrepareRestoredReadIndexUpgradesPrimaryOnlyMarker(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	logger := logging.NopZap()
	cfg := Config{DataDir: data}
	cfg.RaftConfig.WalDir = t.TempDir()
	w, err := wal.New(cfg.RaftConfig.WalDir, logger, noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	published, err := node.WriteRestoredMarker(data, node.RestoredMarker{LastAppliedIndex: 5, StorageSchemaVersion: CurrentStorageSchemaVersion})
	require.NoError(t, err)
	require.True(t, published)
	_, err = prepareRestoredReadIndex(cfg, w)
	require.NoError(t, err)
	marker, err := node.ReadRestoredMarker(data)
	require.NoError(t, err)
	require.NotEmpty(t, marker.ReadIndexGeneration)
	target := filepath.Join(data, "read-indexes", "readindex")
	require.DirExists(t, target)
	_, err = prepareRestoredReadIndex(cfg, w)
	require.NoError(t, err)
	next, err := node.ReadRestoredMarker(data)
	require.NoError(t, err)
	require.Equal(t, marker, next)
}

func TestPrepareRestoredReadIndexRejectsOldSchemaBeforeInstall(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	cfg := Config{DataDir: data}
	marker := node.RestoredMarker{LastAppliedIndex: 5, StorageSchemaVersion: CurrentStorageSchemaVersion - 1}
	published, err := node.WriteRestoredMarker(data, marker)
	require.NoError(t, err)
	require.True(t, published)
	_, err = prepareRestoredReadIndex(cfg, nil)
	require.ErrorContains(t, err, "is too old")
	require.NoDirExists(t, cfg.readIndexDir())
	got, err := node.ReadRestoredMarker(data)
	require.NoError(t, err)
	require.Equal(t, &marker, got)
}

func TestPrepareRestoredReadIndexRejectsWALFailoverBeforeStaging(t *testing.T) {
	t.Parallel()
	cfg := Config{DataDir: t.TempDir()}
	cfg.RaftConfig.WalDir = t.TempDir()
	cfg.PebbleConfig.WALFailoverDir = filepath.Join(cfg.readIndexDir(), "readindex", "failover")
	w, err := wal.New(cfg.RaftConfig.WalDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	marker := node.RestoredMarker{LastAppliedIndex: 5, StorageSchemaVersion: CurrentStorageSchemaVersion}
	published, err := node.WriteRestoredMarker(cfg.DataDir, marker)
	require.NoError(t, err)
	require.True(t, published)
	_, err = prepareRestoredReadIndex(cfg, w)
	require.ErrorContains(t, err, "overlaps storage directory")
	require.NoDirExists(t, cfg.readIndexDir())
	got, err := node.ReadRestoredMarker(cfg.DataDir)
	require.NoError(t, err)
	require.Equal(t, &marker, got)
}

func TestRestoredIndexOpenFailureAllowsOfflineRebuild(t *testing.T) {
	t.Parallel()
	logger, meters := logging.NopZap(), noop.NewMeterProvider()
	cfg := Config{
		DataDir: t.TempDir(), ClusterID: "recovery", PebbleConfig: dal.DefaultConfig(),
		ReadIndexConfig: ReadIndexConfig{Dir: t.TempDir(), PebbleConfig: readstore.DefaultConfig()},
	}
	cfg.RaftConfig.WalDir, cfg.RaftConfig.NodeID = t.TempDir(), 1
	source, err := dal.OpenDirect(t.TempDir(), logger)
	require.NoError(t, err)
	batch := source.OpenWriteSession()
	require.NoError(t, state.SetAppliedIndex(batch, 47))
	require.NoError(t, state.StoreLastAppliedTimestamp(batch, 123))
	require.NoError(t, batch.Commit())
	require.NoError(t, attributes.PrepareForBackup(source))
	require.NoError(t, source.Flush())
	require.NoError(t, source.Checkpoint(filepath.Join(cfg.DataDir, "checkpoints", "0")))
	require.NoError(t, source.Close())
	id, err := restoreseed.StageCold(t.Context(), cfg.DataDir)
	require.NoError(t, err)
	marker := node.RestoredMarker{
		LastAppliedIndex: 47, LastAppliedTimestamp: 123,
		StorageSchemaVersion: CurrentStorageSchemaVersion, ReadIndexGeneration: id,
	}
	published, err := node.WriteRestoredMarker(cfg.DataDir, marker)
	require.NoError(t, err)
	require.True(t, published)

	w, err := provideWAL(cfg.RaftConfig, logger, meters)
	require.NoError(t, err)
	ready, err := prepareRestoredReadIndex(cfg, w)
	require.NoError(t, err)
	// Hold Pebble's writer lock after installation, before the server opens it.
	locked, err := readstore.New(cfg.readIndexDir(), logger, cfg.ReadIndexConfig.PebbleConfig)
	require.NoError(t, err)
	_, _, err = provideStores(cfg, meters, logger, ready)
	require.ErrorContains(t, err, "opening Pebble read index")
	require.ErrorContains(t, err, "lock held by current process")
	require.NoError(t, locked.Close())
	require.NoError(t, w.Close())
	require.NoDirExists(t, filepath.Join(cfg.DataDir, "live"))
	require.NoDirExists(t, filepath.Join(cfg.DataDir, "live.staging"))
	got, err := node.ReadRestoredMarker(cfg.DataDir)
	require.NoError(t, err)
	require.Equal(t, &marker, got)

	require.NoError(t, restoreseed.Rebuild(t.Context(), cfg.DataDir, cfg.RaftConfig.WalDir))
	cfg.ReadIndexConfig.Dir = t.TempDir()
	w, err = provideWAL(cfg.RaftConfig, logger, meters)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	ready, err = prepareRestoredReadIndex(cfg, w)
	require.NoError(t, err)
	primary, index, err := provideStores(cfg, meters, logger, ready)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, primary.Close()) })
	t.Cleanup(func() { require.NoError(t, index.Close()) })
	applied, err := query.ReadLastAppliedIndex(primary)
	require.NoError(t, err)
	require.Equal(t, marker.LastAppliedIndex, applied)
}

func TestPrepareRestoredReadIndexUsesMembershipWithFencedSnapshot(t *testing.T) {
	t.Parallel()
	cfg := Config{DataDir: t.TempDir()}
	cfg.RaftConfig.WalDir = t.TempDir()
	w, err := wal.New(cfg.RaftConfig.WalDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	_, err = node.WriteRestoredMarker(cfg.DataDir, node.RestoredMarker{LastAppliedIndex: 43, StorageSchemaVersion: CurrentStorageSchemaVersion})
	require.NoError(t, err)
	peers := []*raftcmdpb.PeerAddress{
		{NodeId: 1, RaftAddress: "one:7000", InstanceId: []byte("0000000000000001")},
		{NodeId: 2, RaftAddress: "two:7000", InstanceId: []byte("0000000000000002")},
	}
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, peers))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}},
		&raftcmdpb.RemovedMemberEntry{NodeId: 2, InstanceId: peers[1].GetInstanceId(), Reason: "force"}))
	_, err = w.Snapshot()
	require.ErrorIs(t, err, raft.ErrSnapshotTemporarilyUnavailable)

	_, err = prepareRestoredReadIndex(cfg, w)
	require.ErrorContains(t, err, "initialized Raft WAL and no live primary store")
	require.NoError(t, os.Mkdir(filepath.Join(cfg.DataDir, "live"), 0o700))
	ready, err := prepareRestoredReadIndex(cfg, w)
	require.NoError(t, err)
	require.False(t, ready.installed)
}
