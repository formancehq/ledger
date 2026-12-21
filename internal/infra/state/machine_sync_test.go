package state

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestSynchronizeWithLeaderRestoresCommittedBloomBeforeReplay(t *testing.T) {
	t.Parallel()
	meter := noop.NewMeterProvider().Meter("test")
	logger := logging.Testing()
	leader, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = leader.Close() })

	committed := &commonpb.ClusterConfig{
		RotationThreshold: 1000,
		BloomVolumes:      &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
	}
	key := attributes.HashU128([]byte("checkpoint-volume"))
	filters := bloom.NewFilterSet(committed, meter)
	filters.AddCanonicalKeys(&bloom.BloomUpdates{Volumes: []attributes.U128{key}})
	batch := leader.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig}, &commonpb.PersistedClusterState{Config: committed}))
	require.NoError(t, SetAppliedIndex(batch, 100))
	require.NoError(t, filters.PersistDirtyBlocks(batch))
	require.NoError(t, bloom.SealProjectionAt(batch, 100))
	require.NoError(t, batch.Commit())
	_, err = leader.CreateSnapshot()
	require.NoError(t, err)
	checkpoint, err := leader.GetCheckpointPath(1)
	require.NoError(t, err)

	follower, followerStore, _ := newTestMachine(t)
	local := &commonpb.ClusterConfig{BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: 10, FpRate: 0.2}}
	followerFilters := bloom.NewFilterSet(local, meter)
	followerFilters.SetReady(true)
	follower.BloomFilters = followerFilters
	follower.cacheSnapshotter.bloomFilters = followerFilters
	recovery := NewRecovery(follower, followerStore)
	syncer := NewSynchronizer(follower, recovery, dal.NewIncomingRestoreFactory(followerStore))
	require.NoError(t, syncer.InstallSnapshot(t.Context(), &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(100)}}))

	index, err := syncer.SynchronizeWithLeader(t.Context(), &copyDirFetcher{srcDir: checkpoint}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(100), index)
	require.True(t, followerFilters.IsReady(), "checkpoint Bloom must remain ready after state recovery")
	require.True(t, followerFilters.FilterForAttrType(dal.SubAttrVolume).MayContain(key))
	require.Nil(t, followerFilters.FilterForAttrType(dal.SubAttrMetadata))
}

// copyDirFetcher is a test SnapshotFetcher that copies a local directory into
// the target directory provided by the machine (simulating a real peer fetch).
type copyDirFetcher struct {
	srcDir string
}

type errorSnapshotFetcher struct {
	err error
}

func (f *errorSnapshotFetcher) FetchSnapshot(_ context.Context, _ string, _ *SyncProgress, _ uint64) (uint64, error) {
	return 0, f.err
}

func requireBloomBackgroundTasksResumed(t *testing.T, machine *Machine) {
	t.Helper()

	machine.cacheSnapshotter.bloomMu.Lock()
	defer machine.cacheSnapshotter.bloomMu.Unlock()
	require.False(t, machine.cacheSnapshotter.bloomPaused)
}

func (f *copyDirFetcher) FetchSnapshot(_ context.Context, targetDir string, _ *SyncProgress, _ uint64) (uint64, error) {
	if err := os.CopyFS(targetDir, os.DirFS(f.srcDir)); err != nil {
		return 0, err
	}

	return 0, nil
}

// TestSynchronizeWithLeader verifies that a follower correctly syncs from the
// leader by fetching a fresh checkpoint and reading lastAppliedIndex from Pebble.
func TestSynchronizeWithLeader(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	meter := noop.NewMeterProvider().Meter("test")
	logger := logging.FromContext(logging.TestingContext())

	// --- Leader store: "leader-ledger" at Raft index 100 ---
	leaderStore, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = leaderStore.Close() })

	registerLedger(t, leaderStore, "leader-ledger")

	leaderBatch := leaderStore.OpenWriteSession()
	require.NoError(t, SetAppliedIndex(leaderBatch, 100))
	require.NoError(t, leaderBatch.Commit())

	// Create a checkpoint to simulate what FetchSnapshot would produce
	leaderCheckpointID, err := leaderStore.CreateSnapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), leaderCheckpointID)

	leaderCheckpointPath, err := leaderStore.GetCheckpointPath(1)
	require.NoError(t, err)

	// --- Follower machine: "follower-ledger" at Raft index 90 ---
	followerMachine, followerStore, _ := newTestMachine(t)

	registerLedger(t, followerStore, "follower-ledger")

	followerBatch := followerStore.OpenWriteSession()
	require.NoError(t, SetAppliedIndex(followerBatch, 90))
	require.NoError(t, followerBatch.Commit())

	// --- Leader sends a Raft snapshot at index 100 (no FSM data) ---
	followerRecovery := NewRecovery(followerMachine, followerStore)
	followerSync := NewSynchronizer(followerMachine, followerRecovery, dal.NewIncomingRestoreFactory(followerStore))
	err = followerSync.InstallSnapshot(ctx, &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(100)},
	})
	require.NoError(t, err)

	// --- Synchronize: fetch leader's checkpoint, read lastAppliedIndex from Pebble ---
	appliedIndex, err := followerSync.SynchronizeWithLeader(ctx, &copyDirFetcher{srcDir: leaderCheckpointPath}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(100), appliedIndex)

	// Follower store must now reflect the leader's checkpoint.
	_, err = query.GetLedgerByName(ctx, followerStore, "leader-ledger")
	require.NoError(t, err, "follower must have leader-ledger after sync")

	_, err = query.GetLedgerByName(ctx, followerStore, "follower-ledger")
	require.ErrorIs(t, err, domain.ErrNotFound, "stale follower-ledger must be gone after sync")
}

func TestSynchronizeWithLeaderResumesBloomAfterFetchError(t *testing.T) {
	t.Parallel()

	machine, store, _ := newTestMachine(t)
	recovery := NewRecovery(machine, store)
	synchronizer := NewSynchronizer(machine, recovery, dal.NewIncomingRestoreFactory(store))

	_, err := synchronizer.SynchronizeWithLeader(t.Context(), &errorSnapshotFetcher{err: errors.New("fetch failed")}, nil)
	require.ErrorContains(t, err, "fetch failed")
	requireBloomBackgroundTasksResumed(t, machine)
}

func TestSynchronizeWithLeaderResumesBloomAfterCacheRestoreError(t *testing.T) {
	t.Parallel()

	meter := noop.NewMeterProvider().Meter("test")
	logger := logging.FromContext(logging.TestingContext())
	leaderStore, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = leaderStore.Close() })

	batch := leaderStore.OpenWriteSession()
	require.NoError(t, batch.Set([]byte{dal.ZoneCache, 0x7F}, []byte("invalid cache row"), nil))
	require.NoError(t, batch.Commit())

	_, err = leaderStore.CreateSnapshot()
	require.NoError(t, err)
	leaderCheckpointPath, err := leaderStore.GetCheckpointPath(1)
	require.NoError(t, err)

	machine, followerStore, _ := newTestMachine(t)
	recovery := NewRecovery(machine, followerStore)
	synchronizer := NewSynchronizer(machine, recovery, dal.NewIncomingRestoreFactory(followerStore))

	_, err = synchronizer.SynchronizeWithLeader(t.Context(), &copyDirFetcher{srcDir: leaderCheckpointPath}, nil)
	require.ErrorContains(t, err, "validating cache namespace")
	requireBloomBackgroundTasksResumed(t, machine)
}

// TestSynchronizeWithLeaderDrainsBackgroundChannels asserts that
// SynchronizeWithLeader empties the FSM's background-request channels before
// installing the leader's checkpoint. Pre-sync messages reference sequence
// ranges and checkpoint paths from the follower's pre-sync state that the
// leader's checkpoint may have superseded (see #447 PR body).
func TestSynchronizeWithLeaderDrainsBackgroundChannels(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	meter := noop.NewMeterProvider().Meter("test")
	logger := logging.FromContext(logging.TestingContext())

	leaderStore, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = leaderStore.Close() })

	leaderBatch := leaderStore.OpenWriteSession()
	require.NoError(t, SetAppliedIndex(leaderBatch, 50))
	require.NoError(t, leaderBatch.Commit())

	_, err = leaderStore.CreateSnapshot()
	require.NoError(t, err)

	leaderCheckpointPath, err := leaderStore.GetCheckpointPath(1)
	require.NoError(t, err)

	followerMachine, followerStore, _ := newTestMachine(t)

	// Stuff the background channel with stale pre-sync work — what would
	// happen if the follower had applied a cluster-config change locally
	// just before being told to sync.
	followerMachine.bloomRebuildCh <- "stale reason"

	followerRecovery := NewRecovery(followerMachine, followerStore)
	followerSync := NewSynchronizer(followerMachine, followerRecovery, dal.NewIncomingRestoreFactory(followerStore))
	require.NoError(t, followerSync.InstallSnapshot(ctx, &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(50)}}))

	_, err = followerSync.SynchronizeWithLeader(ctx, &copyDirFetcher{srcDir: leaderCheckpointPath}, nil)
	require.NoError(t, err)

	// The channel must now be empty. Non-blocking receive should hit default.
	require.Len(t, followerMachine.bloomRebuildCh, 0, "bloomRebuildCh leaked stale reason")
}

func TestAccountCacheRecoversMixedFormatsAndInstallsCheckpoint(t *testing.T) {
	t.Parallel()
	donor, store, _ := newTestMachine(t)
	account := domain.AccountKey{LedgerName: "ledger", Account: "alice"}
	legacyKey := domain.MetadataKey{AccountKey: account, Key: "legacy"}
	mirroredKey := domain.MetadataKey{AccountKey: account, Key: "mirrored"}
	deletedKey := domain.MetadataKey{AccountKey: account, Key: "deleted"}
	canonicalDeletedKey := domain.MetadataKey{AccountKey: account, Key: "canonical-delete"}
	legacyValue := commonpb.NewStringValue("from legacy Gen1")
	raw, err := legacyValue.MarshalVT()
	require.NoError(t, err)

	oldBatch := store.OpenWriteSession()
	// Use the original on-disk encoding directly, including an old birth-zero
	// slot and tombstone. No new writer is involved in producing the fixture.
	for _, key := range []domain.MetadataKey{legacyKey, mirroredKey, deletedKey} {
		id := attributes.LegacyIncarnationCacheKey(attributes.KeyIdentity(key.Bytes()), 0)
		diskKey := fillCacheKey(1, dal.SubAttrMetadata, id.ID)
		header := make([]byte, 9)
		binary.LittleEndian.PutUint64(header, id.Tag)
		require.NoError(t, oldBatch.SetBytes(diskKey[:], append(header, raw...)))
		if key == deletedKey {
			diskKey = fillCacheKey(0, dal.SubAttrMetadata, id.ID)
			tombstone := append(append([]byte(nil), header[:8]...), byte(1))
			require.NoError(t, oldBatch.SetBytes(diskKey[:], tombstone))
		}
	}
	require.NoError(t, SetAppliedIndex(oldBatch, 1))
	require.NoError(t, oldBatch.Commit())
	firstCheckpoint, err := store.CreateSnapshot()
	require.NoError(t, err)
	require.NoError(t, NewRecovery(donor, store).RestoreCacheFromStore())

	newBatch := store.OpenWriteSession()
	plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		metadataPreloadSeed(t, mirroredKey, 0), metadataPreloadSeed(t, deletedKey, 0),
		metadataPreloadSeed(t, canonicalDeletedKey, 0),
	}}
	require.NoError(t, donor.Preload(plan, newBatch, 0))
	require.NoError(t, donor.Registry.AccountMetadata.TombstoneCacheOnly(newBatch, 0, canonicalDeletedKey.Bytes(), kv.Some(uint64(0))))
	require.NoError(t, donor.Preload(plan, newBatch, 0))
	require.NoError(t, SetAppliedIndex(newBatch, 2))
	require.NoError(t, newBatch.Commit())

	assertMixed := func(t *testing.T, fsm *Machine) {
		t.Helper()
		cache := fsm.Registry.Cache.AccountMetadata
		key := attributes.KeyIdentity(mirroredKey.Bytes())
		entry, found := cache.Gen0().Get(key.ID)
		require.True(t, found, "the mirror fills the canonical Gen0 slot")
		require.Equal(t, kv.Some(uint64(0)), entry.Birth())
		require.Equal(t, legacyValue, entry.Data, "legacy Gen1 beats the stale seed")
		key = attributes.KeyIdentity(legacyKey.Bytes())
		entry, tag, found := cache.GetAccountEntry(key, 0)
		require.True(t, found)
		require.Equal(t, tag, entry.Tag)
		require.Equal(t, legacyValue, entry.Data)
		key = attributes.KeyIdentity(deletedKey.Bytes())
		entry, _, found = cache.GetAccountEntry(key, 0)
		require.True(t, found)
		require.True(t, entry.Deleted, "the legacy tombstone must shadow both the live row and the seed")
		_, found = cache.Gen0().Get(key.ID)
		require.False(t, found, "the stale seed must leave the canonical slot empty")
		key = attributes.KeyIdentity(canonicalDeletedKey.Bytes())
		entry, _, found = cache.GetAccountEntry(key, 0)
		require.True(t, found)
		require.True(t, entry.Deleted)
		require.Equal(t, kv.Some(uint64(0)), entry.Birth())
	}
	restarted := recoverMachineOnStore(t, store)
	require.NoError(t, NewRecovery(restarted, store).RestoreCacheFromStore())
	assertMixed(t, restarted)

	seq, err := store.CreateSnapshot()
	require.NoError(t, err)
	require.Greater(t, seq, firstCheckpoint)
	dir, err := store.GetCheckpointPath(seq)
	require.NoError(t, err)
	follower, followerStore, _ := newTestMachine(t)
	syncer := NewSynchronizer(follower, NewRecovery(follower, followerStore), dal.NewIncomingRestoreFactory(followerStore))
	require.NoError(t, syncer.InstallSnapshot(t.Context(), &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(2)}}))
	index, err := syncer.SynchronizeWithLeader(t.Context(), &copyDirFetcher{srcDir: dir}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(2), index)
	assertMixed(t, follower)
}
