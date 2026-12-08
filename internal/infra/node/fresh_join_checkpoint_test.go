package node

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/spool"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

type checkpointSequenceProvider struct {
	paths []string
	calls atomic.Int32
}

func (p *checkpointSequenceProvider) GetForPeer(id uint64) (state.SnapshotFetcher, error) {
	return p.GetForPeers([]uint64{id})
}

func (p *checkpointSequenceProvider) GetForPeers(_ []uint64) (state.SnapshotFetcher, error) {
	call := int(p.calls.Add(1)) - 1
	if call >= len(p.paths) {
		return nil, fmt.Errorf("unexpected checkpoint fetch %d", call+1)
	}
	path := p.paths[call]

	return checkpointDirectoryFetcher{path: path}, nil
}

type checkpointDirectoryFetcher struct{ path string }

func (f checkpointDirectoryFetcher) FetchSnapshot(_ context.Context, targetDir string, _ *state.SyncProgress, _ uint64) (uint64, error) {
	return 0, os.CopyFS(targetDir, os.DirFS(f.path))
}

func testJoinCheckpoint(t *testing.T, withConfig bool) string {
	return testJoinCheckpointAtIndex(t, 1, withConfig)
}

func testJoinCheckpointAtIndex(t *testing.T, index uint64, withConfig bool) string {
	t.Helper()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("donor"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	seedApplierAuditKey(t, store)
	batch := store.OpenWriteSession()
	require.NoError(t, state.SetAppliedIndex(batch, index))
	if withConfig {
		require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig},
			&commonpb.PersistedClusterState{Config: &commonpb.ClusterConfig{RotationThreshold: 1000}, CacheEpoch: 1}))
	}
	require.NoError(t, batch.Commit())
	id, err := store.CreateSnapshot()
	require.NoError(t, err)
	path, err := store.GetCheckpointPath(id)
	require.NoError(t, err)

	return path
}

func reopenJoinApplier(t *testing.T, previous *testApplierSetup, threshold uint64) *testApplierSetup {
	t.Helper()
	dataDir := previous.store.DataDir()
	require.NoError(t, previous.store.Close())
	require.NoError(t, previous.spool.Close())
	require.NoError(t, previous.wal.Close())

	logger := logging.Testing()
	meterProvider := noop.NewMeterProvider()
	meter := meterProvider.Meter("restarted-joiner")
	store, err := dal.NewStore(dataDir, logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	w, err := wal.New(previous.walDir, logger, meter)
	require.NoError(t, err)
	sp, err := spool.NewDefault(spool.DefaultSpoolConfig{Dir: t.TempDir()})
	require.NoError(t, err)
	c, err := cache.New(threshold, nil)
	require.NoError(t, err)
	registry := state.NewStateRegistry(c, attributes.New())
	fsm, err := state.NewMachine(
		logger, registry, state.NewCacheSnapshotter(logger, registry, nil), store,
		dal.NewSentinelFactory(store, false), meterProvider, nil, state.NewSharedState(),
		newNoopNotifier(t), nil, "test-cluster", 0,
		func(*raftpb.Entry, *dal.WriteSession) error { return nil }, state.NoopCapabilityPolicyCommitHandler,
	)
	require.NoError(t, err)
	recovery := state.NewRecovery(fsm, store)
	require.NoError(t, recovery.RecoverState())
	synchronizer := state.NewSynchronizer(fsm, recovery, dal.NewIncomingRestoreFactory(store))
	responses := make(LocalResponses, 1024)
	applier, err := NewApplier(fsm, recovery, synchronizer, sp, store, w, logger, meter,
		0, 1000, nil, noopSnapshotMembership{}, responses)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = store.Close()
		_ = sp.Close()
		_ = w.Close()
	})

	return &testApplierSetup{
		applier: applier, store: store, wal: w, walDir: previous.walDir,
		spool: sp, fsm: fsm, stop: make(chan struct{}), responseSink: responses,
	}
}

func TestFreshJoinRejectsPreConfigCheckpointThenReplaysAfterRetry(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	provider := &checkpointSequenceProvider{paths: []string{
		testJoinCheckpoint(t, false), testJoinCheckpoint(t, true),
	}}
	setup.applier.snapshotFetcherProvider = provider
	require.NoError(t, setup.wal.UpdateSnapshotConfState(&raftpb.ConfState{
		Voters: []uint64{2}, Learners: []uint64{1},
	}))
	n := newSyncDonorTestNode(t, setup, []uint64{2}, 2)
	require.EqualValues(t, statusOutOfSync, setup.applier.Status())
	require.True(t, setup.applier.requireJoinConfig)
	entry, _ := makeCreateLedgerEntry(t, 2, "after-join-config")
	require.NoError(t, setup.spool.AppendCommittedEntries(t.Context(), entry))
	runDone := make(chan error, 1)
	go func() { runDone <- setup.applier.Run(t.Context(), setup.stop) }()

	n.retryReadySnapshotSync(setup.stop, raft.Ready{})
	require.Eventually(t, func() bool {
		return provider.calls.Load() == 1 && setup.applier.Status() == statusOutOfSync
	}, 5*time.Second, 10*time.Millisecond, "a rejected checkpoint must return the running applier to statusOutOfSync")
	require.Equal(t, uint64(1), setup.fsm.LastAppliedIndex())
	require.Nil(t, setup.fsm.State.LastClusterConfig)
	require.False(t, listLedgerContains(setup.store, "after-join-config"), "failed sync must not replay the spool")

	require.Eventually(t, func() bool {
		n.retryReadySnapshotSync(setup.stop, raft.Ready{})

		return provider.calls.Load() == 2 && setup.applier.Status() == statusNormal
	}, 5*time.Second, 10*time.Millisecond, "the node must schedule a second donor attempt after rejection")
	require.EqualValues(t, 2, provider.calls.Load())
	require.Equal(t, uint64(2), setup.fsm.LastAppliedIndex())
	require.NotNil(t, setup.fsm.State.LastClusterConfig)
	require.True(t, listLedgerContains(setup.store, "after-join-config"), "successful retry must replay the spool")
	close(setup.stop)
	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("applier did not stop")
	}
}

// A rejected donor checkpoint can bring Pebble up to a nonzero Raft snapshot
// index without installing the first ClusterConfig. Restart must preserve the
// join gate even though IsStoreUpToDate now reports true.
func TestFreshJoinRestartAfterPreConfigCheckpointKeepsGate(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	confState := &raftpb.ConfState{Voters: []uint64{2}, Learners: []uint64{1}}
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(2))},
		[]*raftpb.Entry{{Index: new(uint64(1)), Term: new(uint64(1))}, {Index: new(uint64(2)), Term: new(uint64(1))}}))
	require.NoError(t, setup.wal.CreateSnapshot(2, confState, nil))
	config := commands.NewTechnicalCommand()
	config.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterConfig)
	config.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_ClusterConfig{
		ClusterConfig: &commonpb.ClusterConfig{RotationThreshold: 1000},
	}}}
	configData, err := config.MarshalVT()
	require.NoError(t, err)
	business, _ := makeCreateLedgerEntry(t, 4, "after-restart-checkpoint")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(4))},
		[]*raftpb.Entry{{Index: new(uint64(3)), Term: new(uint64(1)), Data: configData}, business}))
	firstProvider := &checkpointSequenceProvider{paths: []string{
		testJoinCheckpointAtIndex(t, 2, false),
	}}
	setup.applier.snapshotFetcherProvider = firstProvider
	n := newSyncDonorTestNode(t, setup, []uint64{2}, 2)
	require.EqualValues(t, statusOutOfSync, setup.applier.Status())
	runDone := make(chan error, 1)
	go func() { runDone <- setup.applier.Run(t.Context(), setup.stop) }()
	n.retryReadySnapshotSync(setup.stop, raft.Ready{})
	require.Eventually(t, func() bool {
		return firstProvider.calls.Load() == 1 && setup.applier.Status() == statusOutOfSync
	}, 5*time.Second, 10*time.Millisecond, "checkpoint without config must be rejected after it is durably restored")
	require.Equal(t, uint64(2), setup.fsm.LastAppliedIndex())
	require.Nil(t, setup.fsm.State.LastClusterConfig)
	close(setup.stop)
	require.NoError(t, <-runDone)

	restarted := reopenJoinApplier(t, setup, 5000)
	restarted.applier.snapshotFetcherProvider = &checkpointSequenceProvider{paths: []string{
		testJoinCheckpointAtIndex(t, 3, true),
	}}
	restartedNode := newSyncDonorTestNode(t, restarted, []uint64{2}, 2)
	storeUpToDate, err := restarted.applier.synchronizer.IsStoreUpToDate(t.Context())
	require.NoError(t, err)
	require.True(t, storeUpToDate, "the checkpoint left Pebble at the WAL snapshot index")
	require.True(t, restarted.applier.requireJoinConfig)
	require.EqualValues(t, statusOutOfSync, restarted.applier.Status(), "restart must not replay the retained config entry")
	require.Equal(t, uint64(2), restarted.fsm.LastAppliedIndex())
	require.Nil(t, restarted.fsm.State.LastClusterConfig)
	require.Equal(t, uint64(1), restarted.fsm.Registry.Cache.Epoch())
	require.NoError(t, restarted.spool.AppendCommittedEntries(t.Context(), business))
	restartedDone := make(chan error, 1)
	go func() { restartedDone <- restarted.applier.Run(t.Context(), restarted.stop) }()
	restartedNode.retryReadySnapshotSync(restarted.stop, raft.Ready{})
	require.Eventually(t, func() bool {
		return restarted.applier.Status() == statusNormal
	}, 5*time.Second, 10*time.Millisecond, "restarted joiner must fetch a checkpoint containing ClusterConfig")
	require.Equal(t, uint64(4), restarted.fsm.LastAppliedIndex())
	require.Equal(t, uint64(1), restarted.fsm.Registry.Cache.Epoch(), "donor epoch must survive restart")
	require.True(t, listLedgerContains(restarted.store, "after-restart-checkpoint"))
	close(restarted.stop)
	require.NoError(t, <-restartedDone)
}

func seedRecoveredClusterConfig(t *testing.T, setup *testApplierSetup, epoch uint64) {
	t.Helper()
	batch := setup.store.OpenWriteSession()
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig},
		&commonpb.PersistedClusterState{Config: &commonpb.ClusterConfig{RotationThreshold: 1000}, CacheEpoch: epoch}))
	require.NoError(t, batch.Commit())
	require.NoError(t, setup.applier.recovery.RecoverState())
}

// A fresh learner with an index-0 WAL snapshot may be sent the leader's
// retained log. It must request a checkpoint instead of applying that log
// against its node-local cache threshold.
func TestNewNodeFreshLearnerRequiresCheckpointBeforeRetainedLogReplay(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	require.NoError(t, setup.wal.UpdateSnapshotConfState(&raftpb.ConfState{
		Voters: []uint64{2}, Learners: []uint64{1},
	}))

	proposal := commands.NewTechnicalCommand()
	proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterConfig)
	proposal.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_ClusterConfig{
		ClusterConfig: &commonpb.ClusterConfig{RotationThreshold: 1000},
	}}}
	data, err := proposal.MarshalVT()
	require.NoError(t, err)
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}, []*raftpb.Entry{{
		Index: new(uint64(1)), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: data,
	}}))

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
		InstanceID: []byte("0000000000000001"), TickInterval: time.Hour,
		ProcessingTickInterval: time.Hour, MaintenanceInterval: time.Hour,
	}, NewMockTransport(gomock.NewController(t)), setup.applier, logging.Testing(),
		noop.NewMeterProvider().Meter("fresh-join"), setup.wal, setup.fsm,
		setup.applier.recovery, setup.applier.synchronizer, newTestMembership(t), setup.responseSink)
	require.NoError(t, err)
	require.EqualValues(t, statusOutOfSync, n.applier.Status())
	require.Equal(t, uint64(0), setup.fsm.LastAppliedIndex(), "retained log must wait for donor checkpoint")
	n.lastSoftState.Store(&raft.SoftState{Lead: 2})
	n.retryReadySnapshotSync(setup.stop, raft.Ready{})
	require.Equal(t, uint64(2), (<-setup.applier.ch).syncLeader, "fresh learner must request the donor checkpoint")
}

func TestNewNodeFirstJoinRequiresCheckpoint(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	newWAL, err := wal.New(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("first-join-wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, newWAL.Close()) })
	setup.applier.wal = newWAL

	n, err := NewNode(NodeConfig{
		NodeID: 1, DataDir: t.TempDir(), AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
		InstanceID: []byte("0000000000000001"), TickInterval: time.Hour,
		ProcessingTickInterval: time.Hour, MaintenanceInterval: time.Hour,
		Peers: []Peer{{ID: 2, Address: "node-2:7000", ServiceAddress: "node-2:8000", InstanceID: []byte("0000000000000002")}},
	}, NewMockTransport(gomock.NewController(t)), setup.applier, logging.Testing(),
		noop.NewMeterProvider().Meter("first-join"), newWAL, setup.fsm,
		setup.applier.recovery, setup.applier.synchronizer, newTestMembership(t), setup.responseSink)
	require.NoError(t, err)
	require.EqualValues(t, statusOutOfSync, n.applier.Status())
}

// A promotion may be committed to the WAL before the learner installs its
// first checkpoint. The voter role must not make that empty FSM replay the log.
func TestNewNodePromotedBeforeCheckpointStillRequiresSync(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	require.NoError(t, setup.wal.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}))

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
		InstanceID: []byte("0000000000000001"), TickInterval: time.Hour,
		ProcessingTickInterval: time.Hour, MaintenanceInterval: time.Hour,
	}, NewMockTransport(gomock.NewController(t)), setup.applier, logging.Testing(),
		noop.NewMeterProvider().Meter("promoted-before-sync"), setup.wal, setup.fsm,
		setup.applier.recovery, setup.applier.synchronizer, newTestMembership(t), setup.responseSink)
	require.NoError(t, err)
	require.EqualValues(t, statusOutOfSync, n.applier.Status())
	require.Zero(t, setup.fsm.LastAppliedIndex())
}

// A donor checkpoint can be durably installed while the member remains a
// learner. Its persisted config and epoch make another transfer unnecessary.
func TestNewNodeSynchronizedLearnerRestartsWithoutCheckpoint(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	require.NoError(t, setup.wal.UpdateSnapshotConfState(&raftpb.ConfState{
		Voters: []uint64{2}, Learners: []uint64{1},
	}))
	seedRecoveredClusterConfig(t, setup, 2)

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
		InstanceID: []byte("0000000000000001"), TickInterval: time.Hour,
		ProcessingTickInterval: time.Hour, MaintenanceInterval: time.Hour,
	}, NewMockTransport(gomock.NewController(t)), setup.applier, logging.Testing(),
		noop.NewMeterProvider().Meter("synchronized-learner"), setup.wal, setup.fsm,
		setup.applier.recovery, setup.applier.synchronizer, newTestMembership(t), setup.responseSink)
	require.NoError(t, err)
	require.EqualValues(t, statusNormal, n.applier.Status())
	require.Equal(t, uint64(2), setup.fsm.Registry.Cache.Epoch())
}
