package state

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/pkg/bitset"
	"github.com/formancehq/ledger/v3/internal/pkg/worker"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestCacheSnapshotter_DisabledBloomNeverPopulatesOnSync(t *testing.T) {
	t.Parallel()
	meter := noop.NewMeterProvider().Meter("test")
	filters := bloom.NewFilterSet(nil, meter)
	snapshotter, store, _ := newTestCacheSnapshotter(t, filters)
	defer snapshotter.Stop()

	// A disabled handle is not-ready, but it has no work to resume after a
	// failed checkpoint fetch or after restoring another disabled checkpoint.
	snapshotter.Pause()
	require.False(t, snapshotter.bloomPopulatePending)
	snapshotter.Resume(store)
	snapshotter.StartAsyncBloomPopulate(store, "committed disable")
	snapshotter.Stop() // drains a wrongly started task before the assertion
	require.False(t, filters.IsReady())

	// A pending scan for an older enabled config must also be discarded when
	// the incoming checkpoint commits Bloom disabled.
	filters.Rebuild(&commonpb.ClusterConfig{BloomVolumes: &commonpb.BloomTypeConfig{ExpectedKeys: 100, FpRate: 0.01}})
	snapshotter2, store2, _ := newTestCacheSnapshotter(t, filters)
	defer snapshotter2.Stop()
	snapshotter2.Pause()
	require.True(t, snapshotter2.bloomPopulatePending)
	filters.Rebuild(nil)
	snapshotter2.StartAsyncBloomPopulate(store2, "committed disable")
	require.False(t, snapshotter2.bloomPopulatePending, "disable must cancel queued work before Resume")
	snapshotter2.Resume(store2)
	snapshotter2.Stop()
	require.False(t, filters.IsReady())
	require.False(t, snapshotter2.bloomPopulatePending)
}

func TestCacheSnapshotter_LegacyBlocksCannotHideColdAttribute(t *testing.T) {
	t.Parallel()
	meter := noop.NewMeterProvider().Meter("test")
	cfg := &commonpb.ClusterConfig{
		BloomVolumes: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
	}
	filters := bloom.NewFilterSet(cfg, meter)
	snapshotter, store, registry := newTestCacheSnapshotter(t, filters)
	defer snapshotter.Stop()

	coldKey := newVolumeKey(domain.AccountKey{LedgerName: "legacy", Account: "cold"}, "USD/2")
	coldID := attributes.HashU128(coldKey.Bytes())
	pair := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(42)}
	legacy := bloom.NewFilterSet(cfg, meter)
	legacy.AddCanonicalKeys(&bloom.BloomUpdates{
		Volumes: []attributes.U128{attributes.HashU128([]byte("legacy-only-key"))},
	})
	require.False(t, legacy.FilterForAttrType(dal.SubAttrVolume).MayContain(coldID))

	batch := store.OpenWriteSession()
	_, err := registry.Attrs.Volume.Set(batch, coldKey.Bytes(), pair)
	require.NoError(t, err)
	require.NoError(t, legacy.PersistDirtyBlocks(batch))
	// Simulate blocks written before this release established their provenance.
	require.NoError(t, batch.DeleteKey([]byte{dal.ZoneClusterPersistent, dal.SubGlobBloomProjectionSeal}))
	require.NoError(t, batch.Commit())

	// The attribute is on disk but absent from both cache generations. A ready
	// filter restored from the legacy blocks would suppress its Pebble preload.
	snapshotter.Pause()
	require.NoError(t, snapshotter.RestoreFromStore(store))
	require.False(t, filters.IsReady(), "legacy blocks must not be trusted")
	require.True(t, snapshotter.bloomPopulatePending)
	snapshotter.Resume(store)
	require.Eventually(t, func() bool {
		return filters.IsReady() && filters.FilterForAttrType(dal.SubAttrVolume).MayContain(coldID)
	}, 5*time.Second, 10*time.Millisecond)

	// The first post-scan rotation replaces legacy rows and seals the complete
	// projection. A later restart may then use the synchronous block path.
	epoch, replace := filters.PersistedReplacement()
	require.True(t, replace)
	batch = store.OpenWriteSession()
	require.NoError(t, filters.PersistDirtyBlocks(batch))
	require.NoError(t, bloom.SealProjectionAt(batch, 0))
	require.NoError(t, batch.Commit())
	filters.ConfirmPersistedReplacement(epoch)
	verified, err := bloom.HasVerifiedProjection(store)
	require.NoError(t, err)
	require.True(t, verified)

	restarted := bloom.NewFilterSet(cfg, meter)
	restartedSnapshotter, _, _ := newTestCacheSnapshotter(t, restarted)
	defer restartedSnapshotter.Stop()
	require.NoError(t, restartedSnapshotter.RestoreFromStore(store))
	require.True(t, restarted.IsReady())
	require.True(t, restarted.FilterForAttrType(dal.SubAttrVolume).MayContain(coldID))

	// Roll back to a binary that does not maintain the seal and starts with
	// Bloom locally disabled. Its committed attribute write advances the Raft
	// index but leaves both the blocks and the seal unchanged.
	rollbackKey := newVolumeKey(domain.AccountKey{LedgerName: "legacy", Account: "rollback"}, "USD/2")
	rollbackID := attributes.HashU128(rollbackKey.Bytes())
	batch = store.OpenWriteSession()
	_, err = registry.Attrs.Volume.Set(batch, rollbackKey.Bytes(), pair)
	require.NoError(t, err)
	require.NoError(t, SetAppliedIndex(batch, 1))
	require.NoError(t, batch.Commit())
	verified, err = bloom.HasVerifiedProjection(store)
	require.NoError(t, err)
	require.False(t, verified, "rollback-era writes must invalidate the old seal")

	reupgraded := bloom.NewFilterSet(cfg, meter)
	reupgradedSnapshotter, _, _ := newTestCacheSnapshotter(t, reupgraded)
	defer reupgradedSnapshotter.Stop()
	reupgradedSnapshotter.Pause()
	require.NoError(t, reupgradedSnapshotter.RestoreFromStore(store))
	require.False(t, reupgraded.IsReady())
	require.True(t, reupgradedSnapshotter.bloomPopulatePending)
	reupgradedSnapshotter.Resume(store)
	require.Eventually(t, func() bool {
		return reupgraded.IsReady() && reupgraded.FilterForAttrType(dal.SubAttrVolume).MayContain(rollbackID)
	}, 5*time.Second, 10*time.Millisecond)
}

// TestCacheSnapshotter_StopPreventsBloomRestart protects the ownership
// boundary of the background bloom executor. A dispatcher can deliver a
// rebuild signal concurrently with shutdown; once Stop returns, that signal
// must not be able to start a new task.
func TestCacheSnapshotter_StopPreventsBloomRestart(t *testing.T) {
	t.Parallel()

	snapshotter := &CacheSnapshotter{
		bloomExecutor: worker.NewSingleTaskExecutor(logging.Testing()),
	}
	snapshotter.Stop()

	// The stopped guard must return before dereferencing the reader/filter. On
	// the pre-fix path this starts a goroutine and eventually panics because the
	// test intentionally has no live store or filter: that is the forbidden
	// post-Stop restart.
	snapshotter.StartAsyncBloomPopulate(nil, "late dispatcher signal")
}

func TestCacheSnapshotter_StopWaitsForAdmittedBloomTask(t *testing.T) {
	t.Parallel()

	meter := noop.NewMeterProvider().Meter("test")
	bloomFilters := bloom.NewFilterSet(&commonpb.ClusterConfig{
		BloomVolumes: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
	}, meter)
	snapshotter, dataStore, _ := newTestCacheSnapshotter(t, bloomFilters)
	taskStarted := make(chan struct{})
	taskExited := make(chan struct{})

	// Admit a task before Stop. The task exits only after its context is
	// cancelled, so Stop returning proves that it cancelled and drained the
	// already-admitted work rather than merely closing future admission.
	snapshotter.bloomMu.Lock()
	snapshotter.runBloomTask(dataStore, "admitted before stop", func(ctx context.Context, _ dal.PebbleReader) error {
		close(taskStarted)
		<-ctx.Done()
		close(taskExited)

		return ctx.Err()
	})
	snapshotter.bloomMu.Unlock()

	<-taskStarted
	snapshotter.Stop()

	select {
	case <-taskExited:
	default:
		t.Fatal("Stop returned before the admitted Bloom task exited")
	}

	// A dispatcher signal delivered after the drain must still be rejected.
	snapshotter.StartAsyncBloomPopulate(nil, "late dispatcher signal")
}

func TestCacheSnapshotter_PausedRestoreDefersBloomPopulationUntilResume(t *testing.T) {
	t.Parallel()

	meter := noop.NewMeterProvider().Meter("test")
	bloomFilters := bloom.NewFilterSet(&commonpb.ClusterConfig{
		BloomVolumes: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
	}, meter)
	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, bloomFilters)
	t.Cleanup(snapshotter.Stop)

	volumeKey := newVolumeKey(domain.AccountKey{LedgerName: "leader", Account: "destination"}, "USD/2")
	volumeID := attributes.HashU128(volumeKey.Bytes())
	pair := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(100),
		Output: commonpb.NewUint256FromUint64(0),
	}

	batch := dataStore.OpenWriteSession()
	_, err := registry.Attrs.Volume.Set(batch, volumeKey.Bytes(), pair)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	volumeFilter := bloomFilters.FilterForAttrType(dal.SubAttrVolume)
	require.NotNil(t, volumeFilter)
	require.False(t, volumeFilter.MayContain(volumeID))
	bloomFilters.SetReady(true) // Model the follower's ready pre-sync filter.

	snapshotter.Pause()
	require.True(t, bloomFilters.IsReady())

	// With no persisted Bloom blocks, RestoreFromStore requests a full scan.
	// While paused that request must remain pending and readiness must remain
	// conservative rather than exposing the follower's stale filter.
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))
	require.False(t, bloomFilters.IsReady())
	require.False(t, volumeFilter.MayContain(volumeID))

	snapshotter.Resume(dataStore)
	require.Eventually(t, func() bool {
		return bloomFilters.IsReady() && volumeFilter.MayContain(volumeID)
	}, 5*time.Second, 10*time.Millisecond)
}

func newVolumeKey(ak domain.AccountKey, asset string) domain.VolumeKey {
	base, prec := domain.ParseAssetPrecision(asset)

	return domain.VolumeKey{
		AccountKey:     ak,
		Asset:          asset,
		AssetBase:      base,
		AssetPrecision: prec,
	}
}

func persistGeneration(s *CacheSnapshotter, batch *dal.WriteSession, genByte byte, genIndex int) error {
	var baseIndex uint64
	if genIndex == 0 {
		baseIndex = s.registry.Cache.BaseIndex.Gen0
	} else {
		baseIndex = s.registry.Cache.BaseIndex.Gen1
	}

	if err := batch.SetProto(
		[]byte{dal.ZoneCache, genByte, dal.SubCacheGenMeta},
		&raftcmdpb.CacheGenerationMeta{BaseIndex: baseIndex},
	); err != nil {
		return fmt.Errorf("writing gen meta: %w", err)
	}

	for _, slot := range s.slots {
		if err := slot.Persist(batch, genByte, genIndex); err != nil {
			return err
		}
	}

	return nil
}

// persistToStore is a test helper that writes cache and reversions to Pebble
// in a single batch, so that RestoreFromStore can be tested. The session
// factory is passed explicitly — CacheSnapshotter itself only holds the
// narrow LifecycleHandle capability and cannot open write sessions.
func persistToStore(s *CacheSnapshotter, sessions dal.WriteSessionFactory) error {
	batch := sessions.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	for ledger, bs := range s.registry.Reversions {
		for i := range bs.WordCount() {
			if err := SaveReversionWord(batch, ledger, i, bs.Word(i)); err != nil {
				return fmt.Errorf("saving reversion word for %q: %w", ledger, err)
			}
		}
	}

	if err := batch.DeleteRangeNoSync(
		[]byte{dal.ZoneCache},
		[]byte{dal.ZoneCache, dal.SubCacheMeta, 0x01},
	); err != nil {
		return fmt.Errorf("clearing cache snapshot range: %w", err)
	}

	currentGen := s.registry.Cache.CurrentGeneration()
	gen0Byte := byte(currentGen % 2)
	gen1Byte := byte((currentGen + 1) % 2)

	if err := persistGeneration(s, batch, gen0Byte, 0); err != nil {
		return fmt.Errorf("persisting cache gen0: %w", err)
	}

	if err := persistGeneration(s, batch, gen1Byte, 1); err != nil {
		return fmt.Errorf("persisting cache gen1: %w", err)
	}

	if err := batch.SetProto(
		[]byte{dal.ZoneCache, dal.SubCacheMeta},
		&raftcmdpb.CacheSnapshotMeta{
			CurrentGeneration: s.registry.Cache.CurrentGeneration(),
		},
	); err != nil {
		return fmt.Errorf("writing cache snapshot meta: %w", err)
	}

	return batch.Commit()
}

func newTestCacheSnapshotter(t *testing.T, bloomFilters *bloom.FilterSet) (*CacheSnapshotter, *dal.Store, *StateRegistry) {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("test")

	dataStore, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataStore.Close() })

	attrs := attributes.New()

	c, err := cache.New(1000, meter)
	require.NoError(t, err)

	registry := NewStateRegistry(c, attrs)

	snapshotter := NewCacheSnapshotter(logger, registry, bloomFilters)

	return snapshotter, dataStore, registry
}

func TestCacheSnapshotter_PersistAndRestoreEmpty(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Persist empty cache
	require.NoError(t, persistToStore(snapshotter, dataStore))

	// Reset and restore
	registry.Cache.Reset()

	require.NoError(t, snapshotter.RestoreFromStore(dataStore))
}

func TestCacheSnapshotter_PersistAndRestoreVolumes(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Populate cache with volume data in gen0
	volumeKey := newVolumeKey(domain.AccountKey{LedgerName: "test", Account: "bank"}, "USD")
	u128 := attributes.HashU128(volumeKey.Bytes())
	pair := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(100),
		Output: commonpb.NewUint256FromUint64(50),
	}
	value := &raftcmdpb.VolumePairValue{Payload: pair, BirthSequence: proto.Uint64(0)}
	registry.Cache.Volumes.Gen0().Put(u128, attributes.Entry[*raftcmdpb.VolumePairValue]{Tag: 1, Data: value})

	// Persist
	require.NoError(t, persistToStore(snapshotter, dataStore))
	key := fillCacheKey(0, dal.SubAttrVolume, u128)
	row, closer, err := dataStore.Get(key[:])
	require.NoError(t, err)
	payload, err := proto.Marshal(value)
	require.NoError(t, err)
	require.Equal(t, append([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0x00}, payload...), row)
	require.NoError(t, closer.Close())

	// Save generation for comparison
	savedGen := registry.Cache.CurrentGeneration()

	// Reset and restore
	registry.Cache.Reset()

	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Verify restored data
	require.Equal(t, savedGen, registry.Cache.CurrentGeneration())

	restored, ok := registry.Cache.Volumes.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, int64(100), restored.Data.GetPayload().GetInput().ToBigInt().Int64())
	require.Equal(t, int64(50), restored.Data.GetPayload().GetOutput().ToBigInt().Int64())
	require.Equal(t, uint64(1), restored.Tag)
	require.Equal(t, proto.Uint64(0), restored.Data.BirthSequence)
}

func TestCacheSnapshotter_PersistAndRestoreMetadata(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Populate cache with metadata in gen0
	metaKey := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "bank"}, Key: "label"}
	u128 := attributes.HashU128(metaKey.Bytes())
	metaValue := commonpb.NewStringValue("test-value")
	registry.Cache.AccountMetadata.Gen0().Put(u128, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
		Tag: 2, Data: &raftcmdpb.AccountMetadataValue{Payload: metaValue},
	})

	// Persist and restore
	require.NoError(t, persistToStore(snapshotter, dataStore))
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Verify
	restored, ok := registry.Cache.AccountMetadata.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, "test-value", restored.Data.GetPayload().GetStringValue())
	require.Equal(t, uint64(2), restored.Tag)
}

func TestCacheSnapshotter_PersistAndRestoreLedgers(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Populate cache with ledger info in gen0
	ledgerKey := domain.LedgerKey{Name: "my-ledger"}
	u128 := attributes.HashU128(ledgerKey.Bytes())
	ledgerInfo := &commonpb.LedgerInfo{Name: "my-ledger"}
	registry.Cache.Ledgers.Gen0().Put(u128, attributes.Entry[*commonpb.LedgerInfo]{
		Tag: 3, Data: ledgerInfo,
	})

	// Persist and restore
	require.NoError(t, persistToStore(snapshotter, dataStore))
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Verify
	restored, ok := registry.Cache.Ledgers.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, "my-ledger", restored.Data.GetName())
	require.Equal(t, uint64(3), restored.Tag)
}

func TestCacheSnapshotter_PersistAndRestoreReversions(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Populate reversions
	bs := bitset.New(10)
	bs.Set(3)
	bs.Set(7)
	registry.Reversions["test"] = bs

	// Persist — should succeed (reversions are written to Pebble)
	require.NoError(t, persistToStore(snapshotter, dataStore))
}

func TestCacheSnapshotter_PersistAndRestoreBothGenerations(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Populate gen0 with a volume
	volKey0 := newVolumeKey(domain.AccountKey{LedgerName: "test", Account: "alice"}, "USD")
	u128_0 := attributes.HashU128(volKey0.Bytes())
	registry.Cache.Volumes.Gen0().Put(u128_0, attributes.Entry[*raftcmdpb.VolumePairValue]{
		Tag: 1, Data: &raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(200),
			Output: commonpb.NewUint256FromUint64(0),
		}},
	})

	// Populate gen1 with a different volume
	volKey1 := newVolumeKey(domain.AccountKey{LedgerName: "test", Account: "bob"}, "EUR")
	u128_1 := attributes.HashU128(volKey1.Bytes())
	registry.Cache.Volumes.Gen1().Put(u128_1, attributes.Entry[*raftcmdpb.VolumePairValue]{
		Tag: 2, Data: &raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(0),
			Output: commonpb.NewUint256FromUint64(300),
		}},
	})

	// Set base indexes
	registry.Cache.BaseIndex.Gen0 = 10
	registry.Cache.BaseIndex.Gen1 = 20

	// Persist and restore
	require.NoError(t, persistToStore(snapshotter, dataStore))
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Verify gen0
	require.Equal(t, uint64(10), registry.Cache.BaseIndex.Gen0)
	restoredGen0, ok := registry.Cache.Volumes.Gen0().Get(u128_0)
	require.True(t, ok)
	require.Equal(t, int64(200), restoredGen0.Data.GetPayload().GetInput().ToBigInt().Int64())

	// Verify gen1
	require.Equal(t, uint64(20), registry.Cache.BaseIndex.Gen1)
	restoredGen1, ok := registry.Cache.Volumes.Gen1().Get(u128_1)
	require.True(t, ok)
	require.Equal(t, int64(300), restoredGen1.Data.GetPayload().GetOutput().ToBigInt().Int64())
}

func TestCacheSnapshotter_RestoreFromEmptyStore(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, _ := newTestCacheSnapshotter(t, nil)

	// RestoreFromStore on an empty Pebble should succeed silently
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))
}

// TestCacheSnapshotter_RestoreRealignsGenerationWhenMetaAbsent pins the
// restored-store boot: PrepareForBackup preserves the applied index as the
// genesis boundary but wipes the cache zone, so RestoreFromStore finds no
// generation meta while the applied index sits far past generation 0. The
// restore must realign the in-memory generation to that horizon — left at 0,
// admission's CheckCache would see Gen(appliedIndex+1) as 2+ generations
// ahead and classify proposals as CacheUnreachable until the first applied
// entry (the election no-op) rotates the generation forward.
func TestCacheSnapshotter_RestoreRealignsGenerationWhenMetaAbsent(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	batch := dataStore.OpenWriteSession()
	require.NoError(t, SetAppliedIndex(batch, 5000))
	require.NoError(t, batch.Commit())

	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// The harness threshold is 1000 (newTestCacheSnapshotter): Gen(5000) = 4,
	// whose canonical boundary is genEndIndex(3) = 4000.
	require.Equal(t, uint64(4), registry.Cache.CurrentGeneration(),
		"generation must realign to the preserved applied horizon")
	require.Equal(t, uint64(4000), registry.Cache.BaseIndex.Gen0,
		"gen0 base must sit at the canonical boundary of the realigned generation")
	require.Equal(t, uint64(0), registry.Cache.BaseIndex.Gen1)
}

func TestCacheSnapshotter_PersistAndRestoreWithBloomFilters(t *testing.T) {
	t.Parallel()

	meter := noop.NewMeterProvider().Meter("test")
	bloomCfg := &commonpb.ClusterConfig{
		BloomVolumes:  &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
		BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
	}
	bloomFilters := bloom.NewFilterSet(bloomCfg, meter)
	require.NotNil(t, bloomFilters)

	bloomFilters.SetReady(true)

	snapshotter, dataStore, _ := newTestCacheSnapshotter(t, bloomFilters)
	defer snapshotter.Stop()

	// Persist (config only — full filter data is never checkpointed)
	require.NoError(t, persistToStore(snapshotter, dataStore))

	bloomFilters.SetReady(false)

	// Restore: detects config-only snapshot, starts async populate.
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Bloom is not ready immediately (async populate in background).
	// Wait for the background goroutine to finish.
	snapshotter.Stop()
	require.True(t, bloomFilters.IsReady())
}

func TestCacheSnapshotter_PersistNotReadyBloom(t *testing.T) {
	t.Parallel()

	meter := noop.NewMeterProvider().Meter("test")
	bloomCfg := &commonpb.ClusterConfig{
		BloomVolumes:  &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
		BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.01},
	}
	bloomFilters := bloom.NewFilterSet(bloomCfg, meter)
	require.NotNil(t, bloomFilters)

	// Do NOT mark ready — simulates mid-population state.
	snapshotter, dataStore, _ := newTestCacheSnapshotter(t, bloomFilters)
	defer snapshotter.Stop()

	// Persist: should only write config, not filter data.
	require.NoError(t, persistToStore(snapshotter, dataStore))
	require.False(t, bloomFilters.IsReady())

	// Restore: should detect config-only snapshot and start async populate.
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Bloom is not ready immediately (async populate in progress).
	// Wait for the background goroutine to finish.
	snapshotter.Stop()
	require.True(t, bloomFilters.IsReady())
}

func TestCacheSnapshotter_PersistAndRestoreReferences(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	refKey := domain.TransactionReferenceKey{LedgerName: "test", Reference: "ref-1"}
	u128 := attributes.HashU128(refKey.Bytes())
	value := &commonpb.TransactionReferenceValue{TransactionId: 99}
	registry.Cache.References.Gen0().Put(u128, attributes.Entry[*commonpb.TransactionReferenceValue]{
		Tag: 6, Data: value,
	})

	require.NoError(t, persistToStore(snapshotter, dataStore))
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	restored, ok := registry.Cache.References.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, uint64(99), restored.Data.GetTransactionId())
	require.Equal(t, uint64(6), restored.Tag)
}

func TestCacheSnapshotter_PersistAndRestoreTransactions(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	txKey := domain.TransactionKey{LedgerName: "test", ID: 42}
	u128 := attributes.HashU128(txKey.Bytes())
	value := &commonpb.TransactionState{CreatedByLog: 10, RevertedByTransaction: 5}
	registry.Cache.Transactions.Gen0().Put(u128, attributes.Entry[*commonpb.TransactionState]{
		Tag: 7, Data: value,
	})

	require.NoError(t, persistToStore(snapshotter, dataStore))
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	restored, ok := registry.Cache.Transactions.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, uint64(10), restored.Data.GetCreatedByLog())
	require.Equal(t, uint64(5), restored.Data.GetRevertedByTransaction())
	require.Equal(t, uint64(7), restored.Tag)
}

func TestCacheSnapshotter_PersistOverwritesPrevious(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// First persist with one volume
	volKey := newVolumeKey(domain.AccountKey{LedgerName: "test", Account: "alice"}, "USD")
	u128 := attributes.HashU128(volKey.Bytes())
	registry.Cache.Volumes.Gen0().Put(u128, attributes.Entry[*raftcmdpb.VolumePairValue]{
		Tag: 1, Data: &raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(0),
		}},
	})

	require.NoError(t, persistToStore(snapshotter, dataStore))

	// Update volume and persist again
	registry.Cache.Volumes.Gen0().Put(u128, attributes.Entry[*raftcmdpb.VolumePairValue]{
		Tag: 1, Data: &raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(500),
			Output: commonpb.NewUint256FromUint64(200),
		}},
	})

	require.NoError(t, persistToStore(snapshotter, dataStore))

	// Restore and verify we get the latest values
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	restored, ok := registry.Cache.Volumes.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, int64(500), restored.Data.GetPayload().GetInput().ToBigInt().Int64())
	require.Equal(t, int64(200), restored.Data.GetPayload().GetOutput().ToBigInt().Int64())
}

func TestCacheSnapshotter_PersistAndRestoreCurrentGeneration(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Set a non-default current generation
	registry.Cache.SetCurrentGeneration(42)

	require.NoError(t, persistToStore(snapshotter, dataStore))
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	require.Equal(t, uint64(42), registry.Cache.CurrentGeneration())
}

// TestCacheSnapshotter_RestorePreRotation simulates a crash before any cache
// rotation has occurred: per-entry rows are written every batch by
// mergeAttributeRows, but [0xFF][CacheMetaKey] and [0xFF][gen][CacheGenMeta]
// are produced only by writeCacheRotation. Recovery must still rebuild the
// cache from the per-entry rows that exist on disk.
func TestCacheSnapshotter_RestorePreRotation(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	// Simulate the writes mergeAttributeRows emits during normal apply,
	// without invoking writeCacheRotation. genByte=0 is the natural choice
	// pre-rotation because CurrentGeneration() defaults to 0.
	const genByte byte = 0

	boundaryKey := domain.LedgerKey{Name: "default"}
	boundaryU128 := attributes.HashU128(boundaryKey.Bytes())
	boundaryValue := &raftcmdpb.LedgerBoundaries{NextTransactionId: 1}
	boundaryBytes, err := boundaryValue.MarshalVT()
	require.NoError(t, err)

	volKey := newVolumeKey(domain.AccountKey{LedgerName: "test", Account: "world"}, "USD")
	volU128 := attributes.HashU128(volKey.Bytes())
	volValue := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(0),
		Output: commonpb.NewUint256FromUint64(0),
	}

	batch := dataStore.OpenWriteSession()
	require.NoError(t, writeCacheRaw(batch, genByte, dal.SubAttrBoundary, boundaryU128, 11, false, boundaryBytes))
	require.NoError(t, writeCacheProto(batch, genByte, dal.SubAttrVolume, volU128, 22, false, &raftcmdpb.VolumePairValue{Payload: volValue}))
	require.NoError(t, batch.Commit())

	// Sanity: no meta keys written.
	_, _, err = dataStore.Get([]byte{dal.ZoneCache, dal.SubCacheMeta})
	require.Error(t, err, "CacheMetaKey must be absent pre-rotation")

	_, _, err = dataStore.Get([]byte{dal.ZoneCache, genByte, dal.SubCacheGenMeta})
	require.Error(t, err, "CacheGenMeta must be absent pre-rotation")

	// Recovery must pick up the entries despite the missing sentinels.
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	require.Equal(t, uint64(0), registry.Cache.CurrentGeneration())
	require.Equal(t, uint64(0), registry.Cache.BaseIndex.Gen0)

	restoredBoundary, ok := registry.Cache.Boundaries.Gen0().Get(boundaryU128)
	require.True(t, ok, "boundary must be restored from per-entry row")
	require.Equal(t, uint64(1), restoredBoundary.Data.GetNextTransactionId())
	require.Equal(t, uint64(11), restoredBoundary.Tag)

	restoredVol, ok := registry.Cache.Volumes.Gen0().Get(volU128)
	require.True(t, ok, "volume must be restored from per-entry row")
	require.Equal(t, uint64(22), restoredVol.Tag)
}

func TestCacheSnapshotter_MachineIntegration(t *testing.T) {
	t.Parallel()

	// Verify Machine.RestoreCacheFromStore delegates to CacheSnapshotter
	machine, dataStore, _ := newTestMachine(t)

	// Populate some data via the machine's registry
	volKey := newVolumeKey(domain.AccountKey{LedgerName: "test", Account: "alice"}, "USD")
	u128 := attributes.HashU128(volKey.Bytes())
	machine.Registry.Cache.Volumes.Gen0().Put(u128, attributes.Entry[*raftcmdpb.VolumePairValue]{
		Tag: 1, Data: &raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(0),
		}},
	})

	// Persist via the machine's internal snapshotter
	require.NoError(t, persistToStore(machine.cacheSnapshotter, dataStore))

	// Reset and restore via Recovery (RestoreCacheFromStore moved off Machine).
	machine.Registry.Cache.Reset()
	recovery := NewRecovery(machine, dataStore)
	require.NoError(t, recovery.RestoreCacheFromStore())

	// Verify
	restored, ok := machine.Registry.Cache.Volumes.Gen0().Get(u128)
	require.True(t, ok)
	require.Equal(t, int64(100), restored.Data.GetPayload().GetInput().ToBigInt().Int64())
}

// TestCacheSnapshotter_EN1242_DeleteAfterRotationCrashRestart drives the full
// EN-1242 cycle end-to-end with a real Pebble store under the lazy-tombstone model:
//
//  1. Put a metadata key — mem gen0 + disk gen0 byte = live.
//  2. Rotate the cache (mem) and writeCacheRotation (disk) — the live row
//     migrates: mem gen1 holds it, gen0 is empty; disk's old gen0 byte now
//     plays gen1, and the new gen0 byte was purged.
//  3. FSM-apply batch: KeyStore.Tombstone (via a Gen0 tombstone Put)
//     lazy-fabricates a gen0 tombstone from Gen1's tag — no separate
//     MirrorTouch pass needed. writeCacheTombstone writes the tombstone to
//     disk gen0 byte.
//  4. Reset memory and RestoreFromStore — exactly as a crashed node does.
//  5. Verify: mem gen0 = tombstone, mem gen1 = unchanged live row (carried
//     over from the rotation step), and Get returns ErrNotFound. Cache and
//     disk are byte-equivalent for the same applied index (invariant #1).
//  6. Another rotation purges the stale gen1 row everywhere.
func TestCacheSnapshotter_EN1242_DeleteAfterRotationCrashRestart(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	lmk := domain.LedgerMetadataKey{LedgerName: "test-ledger", Key: "k0"}
	canonical := lmk.Bytes()
	liveValue := commonpb.NewStringValue("v0")
	liveBytes, err := liveValue.MarshalVT()
	require.NoError(t, err)

	ks := attributes.NewKeyStore[domain.LedgerMetadataKey, *commonpb.MetadataValue](registry.Cache.LedgerMetadata)

	// Step 1: Put — memory + disk land the live entry in Gen0.
	_, idWithTag, err := ks.Put(canonical, liveValue)
	require.NoError(t, err)
	id := idWithTag.ID
	tag := idWithTag.Tag

	gen0ByteAtPut := byte(registry.Cache.CurrentGeneration() % 2)

	batch := dataStore.OpenWriteSession()
	require.NoError(t, writeCacheRaw(batch, gen0ByteAtPut, dal.SubAttrLedgerMetadata, id, tag, false, liveBytes))
	require.NoError(t, batch.Commit())

	// Step 2: Rotate — memory rotation, then writeCacheRotation on disk.
	registry.Cache.LedgerMetadata.Rotate()
	newGen := registry.Cache.CurrentGeneration() + 1
	registry.Cache.SetCurrentGeneration(newGen)

	batch = dataStore.OpenWriteSession()
	require.NoError(t, writeCacheRotation(batch, newGen, newGen, newGen-1))
	require.NoError(t, batch.Commit())

	gen0Byte := byte(newGen % 2)
	gen1Byte := byte((newGen + 1) % 2)

	_, gen0Has := registry.Cache.LedgerMetadata.Gen0().Get(id)
	require.False(t, gen0Has, "precondition: Gen0 empty after rotation")
	postRotateLive, gen1Has := registry.Cache.LedgerMetadata.Gen1().Get(id)
	require.True(t, gen1Has)
	require.False(t, postRotateLive.Deleted, "precondition: live row migrated to Gen1")

	// Step 3: FSM apply — KeyStore.Tombstone lazy-fabricates the gen0
	// tombstone from Gen1's tag (no separate MirrorTouch step), and
	// writeCacheTombstone mirrors the tombstone to the gen0 byte on disk.
	batch = dataStore.OpenWriteSession()
	_, _, err = ks.Tombstone(canonical)
	require.NoError(t, err, "Tombstone must succeed via the gen1→gen0 write")

	require.NoError(t, writeCacheRaw(batch, gen0Byte, dal.SubAttrLedgerMetadata, id, tag, true, nil))
	require.NoError(t, batch.Commit())

	// Pre-restart sanity: Gen0 mem = fabricated tombstone (borrowed tag),
	// Gen1 mem = pre-rotation live row (untouched by Tombstone).
	memTombstone, ok := registry.Cache.LedgerMetadata.Gen0().Get(id)
	require.True(t, ok)
	require.True(t, memTombstone.Deleted)
	require.Equal(t, tag, memTombstone.Tag)

	memLive, ok := registry.Cache.LedgerMetadata.Gen1().Get(id)
	require.True(t, ok)
	require.False(t, memLive.Deleted, "Gen1 mem must keep the live row untouched")

	// Step 4: Simulate crash + restart by resetting memory and rehydrating
	// from disk.
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	// Step 5: Verify mem == disk for the same applied index.
	require.Equal(t, newGen, registry.Cache.CurrentGeneration(), "restored generation must match pre-crash")

	restoredGen0, ok := registry.Cache.LedgerMetadata.Gen0().Get(id)
	require.True(t, ok, "Gen0 must hold the tombstone after restart")
	require.True(t, restoredGen0.Deleted)
	require.Equal(t, tag, restoredGen0.Tag)

	restoredGen1, ok := registry.Cache.LedgerMetadata.Gen1().Get(id)
	require.True(t, ok, "Gen1 must hold the carried-over live row after restart")
	require.False(t, restoredGen1.Deleted)
	require.Equal(t, tag, restoredGen1.Tag)

	// KeyStore.Get filters tombstones — Gen0 wins over Gen1's live row.
	_, _, err = ks.Get(canonical)
	require.ErrorIs(t, err, domain.ErrNotFound, "Get must surface ErrNotFound after restart")

	// Step 6: Next rotation must purge the stale Gen1 live row both in memory
	// and on disk; only the tombstone migrates into the new Gen1.
	registry.Cache.LedgerMetadata.Rotate()
	postRotateGen := newGen + 1
	registry.Cache.SetCurrentGeneration(postRotateGen)

	batch = dataStore.OpenWriteSession()
	require.NoError(t, writeCacheRotation(batch, postRotateGen, postRotateGen, postRotateGen-1))
	require.NoError(t, batch.Commit())

	postRotateGen0Byte := byte(postRotateGen % 2)
	postRotateGen1Byte := byte((postRotateGen + 1) % 2)

	_ = gen1Byte // gen1Byte pre-rotation is the same as postRotateGen0Byte; assert symmetry
	require.Equal(t, gen1Byte, postRotateGen0Byte, "new Gen0 byte is the old Gen1 byte")

	_, ok = registry.Cache.LedgerMetadata.Gen0().Get(id)
	require.False(t, ok, "post-rotation Gen0 must be empty")

	postRotateMemGen1, ok := registry.Cache.LedgerMetadata.Gen1().Get(id)
	require.True(t, ok, "post-rotation Gen1 must keep the tombstone")
	require.True(t, postRotateMemGen1.Deleted)

	// And on disk: the byte that was previously Gen1 (carrying the live row)
	// is now Gen0 and was purged by writeCacheRotation; the byte that was
	// previously Gen0 (carrying the tombstone) is now Gen1.
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	_, ok = registry.Cache.LedgerMetadata.Gen0().Get(id)
	require.False(t, ok, "after second restart, Gen0 must stay empty")

	finalGen1, ok := registry.Cache.LedgerMetadata.Gen1().Get(id)
	require.True(t, ok, "after second restart, Gen1 must hold the tombstone")
	require.True(t, finalGen1.Deleted)

	_, _, err = ks.Get(canonical)
	require.ErrorIs(t, err, domain.ErrNotFound, "Get must still return ErrNotFound after second cycle")

	_ = postRotateGen1Byte // referenced for symmetry with the rotation derivation
}

// TestCacheSnapshotter_EN1377_LiveZeroByteProtoRoundTrip is the main
// regression test for EN-1377. Before the fix, an attribute whose proto
// marshals to zero bytes (here LedgerBoundaries with all-default fixed64
// counters) round-tripped as a tombstone because the snapshotter used
// len(value) == 0 as the in-band tombstone signal. With the explicit flag
// byte the entry restores as live.
func TestCacheSnapshotter_EN1377_LiveZeroByteProtoRoundTrip(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	emptyBoundaries := &raftcmdpb.LedgerBoundaries{}
	// Sanity: the proto we picked really does marshal to zero bytes — the
	// precondition that made the bug exist in the first place.
	require.Equal(t, 0, emptyBoundaries.SizeVT(),
		"LedgerBoundaries with all-default fixed64 must marshal to zero bytes (regression precondition)")

	u128 := attributes.HashU128([]byte("ledger:empty-boundaries"))
	const tag uint64 = 42
	registry.Cache.Boundaries.Gen0().Put(u128, attributes.Entry[*raftcmdpb.LedgerBoundaries]{
		Tag:  tag,
		Data: emptyBoundaries,
	})

	require.NoError(t, persistToStore(snapshotter, dataStore))

	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	restored, ok := registry.Cache.Boundaries.Gen0().Get(u128)
	require.True(t, ok, "live zero-byte entry must restore")
	require.False(t, restored.Deleted, "live zero-byte entry must NOT restore as tombstone (EN-1377)")
	require.Equal(t, tag, restored.Tag)
}

// TestCacheSnapshotter_EN1377_PersistRotationDoesNotResurrectDeletedEntry
// guards the latent bug in cache persistence that EN-1377 fixes
// alongside the format change: a tombstoned entry may carry stale payload in
// entry.Data. Before the fix, persist marshaled entry.Data unconditionally —
// restoring the deleted key as live with its pre-delete value. The explicit
// flag byte makes persist emit a tombstone row.
func TestCacheSnapshotter_EN1377_PersistRotationDoesNotResurrectDeletedEntry(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	lmk := domain.LedgerMetadataKey{LedgerName: "ledger", Key: "to-delete"}
	u128 := attributes.HashU128(lmk.Bytes())
	value := commonpb.NewStringValue("pre-delete-payload")
	const tag uint64 = 7

	// Model a legacy tombstone retaining its pre-delete payload.
	registry.Cache.LedgerMetadata.Gen0().Put(u128, attributes.Entry[*commonpb.MetadataValue]{
		Tag:     tag,
		Data:    value,
		Deleted: true,
	})

	require.NoError(t, persistToStore(snapshotter, dataStore))

	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	restored, ok := registry.Cache.LedgerMetadata.Gen0().Get(u128)
	require.True(t, ok, "tombstone must restore")
	require.True(t, restored.Deleted,
		"persisted tombstone must round-trip as deleted, not as live with pre-delete payload (EN-1377)")
	require.Equal(t, tag, restored.Tag)
}

// TestCacheSnapshotter_EN1377_MirrorPreloadEmptyRawValue confirms that an
// empty rawValue passed to MirrorPreload — the wire form of a presence-only
// proto — populates the cache as a LIVE zero-value entry, not as a tombstone.
// Before the fix, MirrorPreload guarded on len(rawValue) > 0 and would have
// left the typed value zero, but the on-disk write was still len==0 and
// therefore re-read as a tombstone on the next restart.
func TestCacheSnapshotter_EN1377_MirrorPreloadEmptyRawValue(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("preload:empty-boundaries"))
	const tag uint64 = 99

	gen0Byte := byte(registry.Cache.CurrentGeneration() % 2)
	gen1Byte := byte((registry.Cache.CurrentGeneration() + 1) % 2)

	batch := dataStore.OpenWriteSession()
	require.NoError(t, snapshotter.MirrorPreload(
		batch, gen0Byte, gen1Byte,
		&raftcmdpb.AttributeID{Id: u128[:], Tag: tag},
		dal.SubAttrBoundary,
		&raftcmdpb.AttributeValue{RawValue: nil},
	))
	require.NoError(t, batch.Commit())

	// In-memory: live entry with zero-value proto, not a tombstone.
	inMem, ok := registry.Cache.Boundaries.Gen0().Get(u128)
	require.True(t, ok)
	require.False(t, inMem.Deleted, "MirrorPreload of empty rawValue must populate a live entry (EN-1377)")
	require.NotNil(t, inMem.Data, "live entry must have a non-nil zero-value proto")

	// On-disk round-trip: restore must agree.
	registry.Cache.Reset()
	require.NoError(t, snapshotter.RestoreFromStore(dataStore))

	restored, ok := registry.Cache.Boundaries.Gen0().Get(u128)
	require.True(t, ok)
	require.False(t, restored.Deleted, "presence-only marker must round-trip as live")
	require.Equal(t, tag, restored.Tag)
}

// TestCacheSnapshotter_EN1377_RestoreRejectsShortValue asserts the
// snapshotter panics on a 0xFF row shorter than the lean header. Every
// row is produced by writeCacheRaw which writes at least cacheValueHeaderLen
// bytes; a shorter row implies external corruption and silent
// interpretation would be unsafe.
// TestCacheSnapshotter_EN1527_RestoreRejectsWrongLengthCacheKey pins the
// exact-key-shape contract: a cache row whose key is not exactly
// [0xFF][gen][type][16-byte U128] must fail recovery. Before EN-1527 a short
// key was silently skipped (dropping a live cache entry) and a longer key was
// truncated to 16 bytes (accepting trailing bytes) — both restore partial /
// forged cache state.
func TestCacheSnapshotter_EN1527_RestoreRejectsWrongLengthCacheKey(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("corrupt:long-key"))
	gen0Byte := byte(registry.Cache.CurrentGeneration() % 2)

	// Valid prefix + 16-byte U128 + one trailing byte → 20-byte key (want 19).
	key := []byte{dal.ZoneCache, gen0Byte, dal.SubAttrBoundary}
	key = append(key, u128[:]...)
	key = append(key, 0xFF)

	// A well-formed lean value, so only the key shape is wrong.
	value := make([]byte, cacheValueHeaderLen)
	value[8] = cacheValueFlagLive

	batch := dataStore.OpenWriteSession()
	require.NoError(t, batch.Set(key, value, nil))
	require.NoError(t, batch.Commit())

	err := snapshotter.RestoreFromStore(dataStore)
	require.Error(t, err, "restore must fail on a cache row with a wrong-length key")
	require.Contains(t, err.Error(), "key length")
}

func TestCacheSnapshotter_EN1377_RestoreRejectsShortValue(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("corrupt:short-value"))
	gen0Byte := byte(registry.Cache.CurrentGeneration() % 2)

	key := []byte{dal.ZoneCache, gen0Byte, dal.SubAttrBoundary}
	key = append(key, u128[:]...)

	// Write a value that is shorter than the lean header (8-byte tag + 1-byte flag).
	batch := dataStore.OpenWriteSession()
	require.NoError(t, batch.Set(key, []byte{0x00, 0x00, 0x00}, nil))
	require.NoError(t, batch.Commit())

	// EN-1527: restore now fails closed with a contextual error rather than
	// panicking on a malformed lean row.
	err := snapshotter.RestoreFromStore(dataStore)
	require.Error(t, err, "restore must fail on a 0xFF row shorter than the lean header")
	require.Contains(t, err.Error(), "shorter than the")
}

// TestCacheSnapshotter_EN1377_RestoreRejectsTombstoneWithPayload asserts the
// snapshotter fails closed (returns an error) on a 0xFF row tagged as tombstone (flag 0x01) that
// carries trailing bytes after the lean header. writeCacheRaw never emits
// such a row — a single-byte flip on a live row could turn it into this
// shape and silently mask the original value, so we reject it loudly.
func TestCacheSnapshotter_EN1377_RestoreRejectsTombstoneWithPayload(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("corrupt:tombstone-with-payload"))
	gen0Byte := byte(registry.Cache.CurrentGeneration() % 2)

	key := []byte{dal.ZoneCache, gen0Byte, dal.SubAttrBoundary}
	key = append(key, u128[:]...)

	// Header (9 bytes) with tombstone flag, plus stray trailing bytes.
	value := make([]byte, cacheValueHeaderLen+4)
	value[8] = cacheValueFlagTombstone
	batch := dataStore.OpenWriteSession()
	require.NoError(t, batch.Set(key, value, nil))
	require.NoError(t, batch.Commit())

	// EN-1527: fails closed with an error instead of panicking.
	err := snapshotter.RestoreFromStore(dataStore)
	require.Error(t, err, "restore must fail on a tombstone row that carries trailing payload bytes")
	require.Contains(t, err.Error(), "trailing bytes")
}

// TestCacheSnapshotter_EN1377_RestoreRejectsUnknownFlagByte asserts the
// snapshotter fails closed (returns an error) on a 0xFF row whose flag byte at offset 8 is neither
// cacheValueFlagLive (0x00) nor cacheValueFlagTombstone (0x01). Silently
// treating unknown flags as live would let a corrupted store or a
// forward-incompatible binary resurrect deleted keys.
func TestCacheSnapshotter_EN1377_RestoreRejectsUnknownFlagByte(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("corrupt:unknown-flag"))
	gen0Byte := byte(registry.Cache.CurrentGeneration() % 2)

	key := []byte{dal.ZoneCache, gen0Byte, dal.SubAttrBoundary}
	key = append(key, u128[:]...)

	// Header-shaped value (9 bytes) but with an out-of-range flag byte.
	value := make([]byte, cacheValueHeaderLen)
	value[8] = 0x42
	batch := dataStore.OpenWriteSession()
	require.NoError(t, batch.Set(key, value, nil))
	require.NoError(t, batch.Commit())

	// EN-1527: fails closed with an error instead of panicking.
	err := snapshotter.RestoreFromStore(dataStore)
	require.Error(t, err, "restore must fail on a 0xFF row with an unknown tombstone flag byte")
	require.Contains(t, err.Error(), "unknown tombstone flag")
}

// TestCacheSnapshotter_EN1527_RestoreRejectsUnknownAttributeType pins the
// whole-namespace validation: a row whose attribute-type byte is outside the
// registered slot codes is never visited by any per-slot restore iterator, so
// before EN-1527 it was silently ignored — dropping a cache entry written
// since the last bloom flush and reintroducing a false negative. Recovery must
// now fail closed on it.
func TestCacheSnapshotter_EN1527_RestoreRejectsUnknownAttributeType(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("corrupt:unknown-attr-type"))
	gen0Byte := byte(registry.Cache.CurrentGeneration() % 2)

	// 0x7F is not a registered SubAttr* slot code; the key is otherwise a
	// well-formed [zone][gen][type][U128] shape.
	key := []byte{dal.ZoneCache, gen0Byte, 0x7F}
	key = append(key, u128[:]...)

	value := make([]byte, cacheValueHeaderLen)
	value[8] = cacheValueFlagLive

	batch := dataStore.OpenWriteSession()
	require.NoError(t, batch.Set(key, value, nil))
	require.NoError(t, batch.Commit())

	err := snapshotter.RestoreFromStore(dataStore)
	require.Error(t, err, "restore must fail on a cache row with an unknown attribute-type byte")
	require.Contains(t, err.Error(), "unknown attribute-type byte")
}

// TestCacheSnapshotter_EN1527_RestoreRejectsUnknownGenerationByte pins that a
// row whose generation byte is neither of the two live generations (a flipped
// or forward-incompatible gen byte) is rejected. restoreGeneration only reads
// the two live [gen] sub-ranges, so such a row would otherwise be silently
// dropped.
func TestCacheSnapshotter_EN1527_RestoreRejectsUnknownGenerationByte(t *testing.T) {
	t.Parallel()

	snapshotter, dataStore, registry := newTestCacheSnapshotter(t, nil)

	u128 := attributes.HashU128([]byte("corrupt:unknown-gen"))

	// Live gens are 0 and 1 (currentGeneration == 0); 0x05 is neither.
	require.Equal(t, uint64(0), registry.Cache.CurrentGeneration())

	key := []byte{dal.ZoneCache, 0x05, dal.SubAttrBoundary}
	key = append(key, u128[:]...)

	value := make([]byte, cacheValueHeaderLen)
	value[8] = cacheValueFlagLive

	batch := dataStore.OpenWriteSession()
	require.NoError(t, batch.Set(key, value, nil))
	require.NoError(t, batch.Commit())

	err := snapshotter.RestoreFromStore(dataStore)
	require.Error(t, err, "restore must fail on a cache row with an out-of-range generation byte")
	require.Contains(t, err.Error(), "generation byte")
}

func TestReplayBloomIncludesCanonicalAccountSlots(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	config := &commonpb.ClusterConfig{
		BloomVolumes:  &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.001},
		BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.001},
	}
	filters := bloom.NewFilterSet(config, noop.NewMeterProvider().Meter("test"))
	fsm.cacheSnapshotter.bloomFilters = filters

	account := domain.AccountKey{LedgerName: "ledger", Account: "alice"}
	volume := attributes.KeyIdentity(domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "").Bytes())
	metadata := attributes.KeyIdentity((domain.MetadataKey{AccountKey: account, Key: "status"}).Bytes())
	fsm.Registry.Cache.Volumes.Gen0().Put(volume.ID, attributes.Entry[*raftcmdpb.VolumePairValue]{
		Tag: volume.Tag, Data: &raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{}, BirthSequence: proto.Uint64(13)},
	})
	fsm.Registry.Cache.AccountMetadata.Gen1().Put(metadata.ID, attributes.Entry[*raftcmdpb.AccountMetadataValue]{
		Tag: metadata.Tag, Data: &raftcmdpb.AccountMetadataValue{Payload: commonpb.NewStringValue("current"), BirthSequence: proto.Uint64(13)},
	})

	require.NoError(t, fsm.cacheSnapshotter.replayBloomFromCache(t.Context()))
	snap := filters.Snapshot()
	require.True(t, snap.FilterForAttrType(dal.SubAttrVolume).MayContain(volume.ID))
	require.True(t, snap.FilterForAttrType(dal.SubAttrMetadata).MayContain(metadata.ID))
}

func TestCacheSnapshotterRejectsAccountTombstoneWithPayload(t *testing.T) {
	t.Parallel()
	snapshotter, store, _ := newTestCacheSnapshotter(t, nil)
	id := attributes.KeyIdentity([]byte("ledger/account/asset"))
	batch := store.OpenWriteSession()
	require.NoError(t, writeCacheProto(batch, 0, dal.SubAttrVolume, id.ID, id.Tag, true,
		&raftcmdpb.VolumePairValue{Payload: &raftcmdpb.VolumePair{}, BirthSequence: proto.Uint64(0)}))
	require.NoError(t, batch.Commit())

	require.ErrorContains(t, snapshotter.RestoreFromStore(store), "account cache payload does not match tombstone flag")
}
