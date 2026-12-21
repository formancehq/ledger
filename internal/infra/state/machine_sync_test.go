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

func TestAccountCacheRecoversAndInstallsCheckpoint(t *testing.T) {
	t.Parallel()
	donor, store, _ := newTestMachine(t)
	account := domain.AccountKey{LedgerName: "ledger", Account: "alice"}
	mirroredKey := domain.MetadataKey{AccountKey: account, Key: "mirrored"}
	deletedKey := domain.MetadataKey{AccountKey: account, Key: "deleted"}
	previous := commonpb.NewStringValue("stored Gen1")
	raw, err := proto.Marshal(&raftcmdpb.AccountMetadataValue{Payload: previous, BirthSequence: proto.Uint64(0)})
	require.NoError(t, err)

	firstBatch := store.OpenWriteSession()
	id := attributes.KeyIdentity(mirroredKey.Bytes())
	// Fixture using the standard protobuf codec and a present birth of zero.
	priorRow := make([]byte, 9)
	binary.LittleEndian.PutUint64(priorRow, id.Tag)
	priorRow[8] = 0x08
	priorKey := fillCacheKey(1, dal.SubAttrMetadata, id.ID)
	require.NoError(t, firstBatch.SetBytes(priorKey[:], append(priorRow, raw...)))
	require.NoError(t, SetAppliedIndex(firstBatch, 1))
	require.NoError(t, firstBatch.Commit())
	firstCheckpoint, err := store.CreateSnapshot()
	require.NoError(t, err)
	require.NoError(t, NewRecovery(donor, store).RestoreCacheFromStore())

	newBatch := store.OpenWriteSession()
	plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		metadataPreloadSeed(t, mirroredKey, 0), metadataPreloadSeed(t, deletedKey, 0),
	}}
	require.NoError(t, donor.Preload(plan, newBatch, 0))
	deleted := attributes.KeyIdentity(deletedKey.Bytes())
	require.NoError(t, donor.Registry.AccountMetadata.tombstoneCacheOnly(newBatch, 0, deleted.ID, deleted.Tag))
	unbound := attributes.KeyIdentity((domain.MetadataKey{AccountKey: account, Key: "transient"}).Bytes())
	require.NoError(t, writeCacheProto(newBatch, 0, dal.SubAttrMetadata, unbound.ID, unbound.Tag, true, &raftcmdpb.AccountMetadataValue{}))
	require.NoError(t, donor.Preload(plan, newBatch, 0))
	require.NoError(t, SetAppliedIndex(newBatch, 2))
	require.NoError(t, newBatch.Commit())

	tombstoneKey := fillCacheKey(0, dal.SubAttrMetadata, deleted.ID)
	persisted, closeRow, err := store.Get(tombstoneKey[:])
	require.NoError(t, err)
	expectedRow := make([]byte, 9)
	binary.LittleEndian.PutUint64(expectedRow, deleted.Tag)
	expectedRow[8] = 0x09
	expectedValue, err := proto.Marshal(&raftcmdpb.AccountMetadataValue{BirthSequence: proto.Uint64(0)})
	require.NoError(t, err)
	require.Equal(t, append(expectedRow, expectedValue...), persisted)
	require.NoError(t, closeRow.Close())

	assertCache := func(t *testing.T, fsm *Machine) {
		t.Helper()
		cache := fsm.Registry.Cache.AccountMetadata
		entry, found := cache.Gen0().Get(id.ID)
		require.True(t, found)
		require.Equal(t, proto.Uint64(0), entry.Data.BirthSequence)
		require.True(t, proto.Equal(previous, entry.Data.GetPayload()), "stored Gen1 beats the stale seed")
		deleted := attributes.KeyIdentity(deletedKey.Bytes())
		entry, found = cache.Get(deleted.ID)
		require.True(t, found)
		require.True(t, entry.Deleted)
		require.Equal(t, proto.Uint64(0), entry.Data.BirthSequence)
		entry, found = cache.Get(unbound.ID)
		require.True(t, found)
		require.True(t, entry.Deleted)
		require.Nil(t, entry.Data.BirthSequence)
	}
	restarted := recoverMachineOnStore(t, store)
	require.NoError(t, NewRecovery(restarted, store).RestoreCacheFromStore())
	assertCache(t, restarted)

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
	assertCache(t, follower)
}

func TestOldAccountCacheFormatStopsRecoveryAndFollowerSync(t *testing.T) {
	t.Parallel()
	for _, fixture := range []struct {
		name string
		row  []byte
	}{
		{name: "birth-scoped-key", row: []byte{0, 0, 0, 0, 0, 0, 0, 0, 1}},
		{name: "fixed-birth-header", row: []byte{0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			t.Parallel()
			checkOldAccountCacheRecovery(t, fixture.row)
		})
	}
}

func checkOldAccountCacheRecovery(t *testing.T, raw []byte) {
	t.Helper()
	donor, store, _ := newTestMachine(t)
	batch := store.OpenWriteSession()
	key := fillCacheKey(1, dal.SubAttrVolume, attributes.HashU128([]byte("old cache slot")))
	require.NoError(t, batch.SetBytes(key[:], raw))
	require.NoError(t, SetAppliedIndex(batch, 1))
	require.NoError(t, batch.Commit())

	err := NewRecovery(donor, store).RestoreCacheFromStore()
	require.ErrorContains(t, err, "incompatible account cache format")

	seq, err := store.CreateSnapshot()
	require.NoError(t, err)
	dir, err := store.GetCheckpointPath(seq)
	require.NoError(t, err)
	follower, followerStore, _ := newTestMachine(t)
	syncer := NewSynchronizer(follower, NewRecovery(follower, followerStore), dal.NewIncomingRestoreFactory(followerStore))
	require.NoError(t, syncer.InstallSnapshot(t.Context(), &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(1)}}))
	_, err = syncer.SynchronizeWithLeader(t.Context(), &copyDirFetcher{srcDir: dir}, nil)
	require.ErrorContains(t, err, "restoring cache after sync")
	require.ErrorContains(t, err, "incompatible account cache format")
}
