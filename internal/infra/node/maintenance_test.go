package node

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

type blockingMaintenanceSnapshotWAL struct {
	wal.WAL

	entered chan struct{}
	release chan struct{}
}

func (w *blockingMaintenanceSnapshotWAL) CreateSnapshot(index uint64, cs *raftpb.ConfState, data []byte) error {
	close(w.entered)
	<-w.release

	return w.WAL.CreateSnapshot(index, cs, data)
}

func TestDoMaintenanceSerializesSnapshotWithForceRemoval(t *testing.T) {
	t.Parallel()
	h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)
	entry, _ := makeCreateLedgerEntry(t, 1, "snapshot-force-removal")
	h.setup.applyEntry(t, logging.TestingContext(), entry)
	w := &blockingMaintenanceSnapshotWAL{
		WAL: h.injectedWAL, entered: make(chan struct{}), release: make(chan struct{}),
	}
	h.n.wal = w
	done := make(chan error, 1)
	go func() { done <- h.n.doMaintenance() }()
	select {
	case <-w.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("maintenance did not reach snapshot publication")
	}
	if h.n.confChangeMu.TryLock() {
		h.n.confChangeMu.Unlock()
		close(w.release)
		t.Fatal("force removal could update ConfState while an older snapshot is pending")
	}
	forceDone := make(chan error, 1)
	go func() { forceDone <- h.n.ForceRemoveNode(context.Background(), 3) }()
	close(w.release)
	require.NoError(t, <-done)
	require.NoError(t, <-forceDone)
	snapshot, err := h.durableWAL.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.GetMetadata().GetIndex())
	require.Equal(t, []uint64{1, 2, 3}, snapshot.GetMetadata().GetConfState().GetVoters(),
		"the physical snapshot still describes the configuration captured before removal")
	sendable, err := h.durableWAL.SnapshotForRaft()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, sendable.GetMetadata().GetConfState().GetVoters())
	_, restartedVoters := h.restartedState(t)
	require.Equal(t, map[uint64]struct{}{1: {}, 2: {}}, restartedVoters)
}

func TestDoMaintenanceRetriesWhenMembershipChangeHoldsLock(t *testing.T) {
	t.Parallel()
	h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)
	entry, _ := makeCreateLedgerEntry(t, 1, "maintenance-lock-retry")
	h.setup.applyEntry(t, logging.TestingContext(), entry)

	h.n.confChangeMu.Lock()
	done := make(chan error, 1)
	go func() { done <- h.n.doMaintenance() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		h.n.confChangeMu.Unlock()
		t.Fatal("maintenance blocked behind a membership operation")
	}
	h.n.confChangeMu.Unlock()

	snapshot, err := h.durableWAL.Snapshot()
	require.NoError(t, err)
	require.Less(t, snapshot.GetMetadata().GetIndex(), uint64(1))
	require.NoError(t, h.n.doMaintenance())
	snapshot, err = h.durableWAL.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.GetMetadata().GetIndex())
}

// newTestMaintenanceNode builds a minimal *Node sufficient to exercise
// doMaintenance in isolation. The applier is not started — only its
// Store() and CompactionMargin() accessors are used by doMaintenance.
func newTestMaintenanceNode(t *testing.T) (*Node, *testApplierSetup) {
	t.Helper()

	setup := newTestApplierSetup(t)

	node := &Node{
		logger:     logging.Testing(),
		wal:        setup.wal,
		fsm:        setup.fsm,
		applier:    setup.applier,
		membership: newTestMembership(t),
	}
	node.confState.Store(setup.confState)

	return node, setup
}

// TestDoMaintenanceRetainsEntriesUntilRaftApplyAcked reproduces the election
// crash reported by EN-3134: the FSM can be durable several entries ahead of
// RawNode while the apply response is queued. Compaction must follow the
// acknowledged Raft cursor, not the FSM cursor, or the election scan of the
// unapplied interval returns raft.ErrCompacted.
func TestDoMaintenanceRetainsEntriesUntilRaftApplyAcked(t *testing.T) {
	t.Parallel()

	node, setup := newTestMaintenanceNode(t)
	setup.applier.compactionMargin = 1

	entries := make([]*raftpb.Entry, 4)
	for i := range entries {
		entries[i], _ = makeCreateLedgerEntry(t, uint64(i+1), "maintenance-ledger-"+string(rune('a'+i)))
	}
	require.NoError(t, node.wal.Append(&raftpb.HardState{
		Term:   proto.Uint64(1),
		Vote:   proto.Uint64(1),
		Commit: proto.Uint64(4),
	}, entries))

	// Use a real RawNode so this regression exercises the same apply-response
	// contract as production: etcd/raft advances Applied from the last entry
	// in MsgStorageApplyResp. An index-only message would bypass that contract
	// and could leave the test green while the orchestrator path is broken.
	rawNode, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         node.wal,
		Applied:         1,
		MaxSizePerMsg:   1024 * 1024,
		MaxInflightMsgs: 256,
		Logger:          NewLoggerAdapter(logging.Testing()),
	})
	require.NoError(t, err)
	node.rawNode = rawNode

	// Route the response through orchestrate, which is the production owner of
	// RawNode.Step and recordRaftApplyResponse. Returning nil transport channels
	// keeps this isolated test focused on the local response queue.
	transport := NewMockTransport(gomock.NewController(t))
	transport.EXPECT().RecvHighPriority().AnyTimes().Return((<-chan []*raftpb.Message)(nil))
	transport.EXPECT().RecvMediumPriority().AnyTimes().Return((<-chan []*raftpb.Message)(nil))
	transport.EXPECT().RecvLowPriority().AnyTimes().Return((<-chan []*raftpb.Message)(nil))
	transport.EXPECT().Unreachable().AnyTimes().Return((<-chan uint64)(nil))
	node.transport = transport
	node.localResponseCh = NewLocalResponses()
	node.readies = make(chan raft.Ready, 8)

	runDone := make(chan error, 1)
	go func() { runDone <- setup.applier.Run(context.Background(), setup.stop) }()
	setup.applier.Submit(entries, nil, nil, setup.stop)
	setup.applier.Drain(setup.stop)
	close(setup.stop)
	require.NoError(t, <-runDone)
	require.Equal(t, uint64(4), node.fsm.LastPersistedIndex())

	// FSM=4, but the orchestrator has not stepped the apply response beyond 1.
	node.lastRaftApplied.Store(1)
	require.NoError(t, node.doMaintenance())
	snapshot, err := node.wal.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(4), snapshot.GetMetadata().GetIndex())
	_, err = node.wal.Entries(2, 5, ^uint64(0))
	require.NoError(t, err, "entries needed by the election scan must remain available")

	// Once the orchestrator receives the apply response for the whole batch,
	// the normal margin can apply. Production responses carry the applied
	// entries and leave Index unset; Step the real RawNode first, then record
	// the same response in the node's shadow cursor.
	applyResp := &raftpb.Message{
		Type:    raftpb.MsgStorageApplyResp.Enum(),
		To:      proto.Uint64(1),
		From:    new(raft.LocalApplyThread),
		Entries: entries,
	}
	orchestrateStop := make(chan struct{})
	orchestrateDone := make(chan error, 1)
	readyDrainDone := make(chan struct{})
	var stopOrchestrator sync.Once
	var orchestrateErr error
	cleanupOrchestrator := func() {
		stopOrchestrator.Do(func() {
			close(orchestrateStop)
			orchestrateErr = <-orchestrateDone
			<-readyDrainDone
		})
	}
	t.Cleanup(cleanupOrchestrator)
	go func() {
		defer close(readyDrainDone)
		for {
			select {
			case <-node.readies:
			case <-orchestrateStop:
				return
			}
		}
	}()
	go func() { orchestrateDone <- node.orchestrate(context.Background(), orchestrateStop) }()
	node.localResponseCh <- []*raftpb.Message{applyResp}
	require.Eventually(t, func() bool {
		return node.lastRaftApplied.Load() == 4
	}, time.Second, time.Millisecond)
	cleanupOrchestrator()
	require.NoError(t, orchestrateErr)
	require.Equal(t, uint64(4), node.rawNode.Status().Applied)
	require.Equal(t, uint64(4), node.lastRaftApplied.Load())
	require.NoError(t, node.doMaintenance())
	_, err = node.wal.Entries(2, 5, ^uint64(0))
	require.ErrorIs(t, err, raft.ErrCompacted)
}

// applyEntry feeds a single entry through the Applier synchronously by
// submitting, draining, and stopping the applier. After it returns,
// fsm.LastPersistedIndex reflects the entry.
func (s *testApplierSetup) applyEntry(t *testing.T, ctx context.Context, entry *raftpb.Entry) {
	t.Helper()

	runDone := make(chan error, 1)

	go func() {
		runDone <- s.applier.Run(ctx, s.stop)
	}()

	s.applier.Submit([]*raftpb.Entry{entry}, nil, nil, s.stop)
	s.applier.Drain(s.stop)

	close(s.stop)
	require.NoError(t, <-runDone)
}

// TestDoMaintenance_NoEntries_NoOp verifies that calling doMaintenance on a
// fresh node (no entries applied) does not create a WAL snapshot and does
// not advance lastCheckpointPersistedIndex. The early-skip guard keeps the
// maintenance loop free on idle clusters.
func TestDoMaintenance_NoEntries_NoOp(t *testing.T) {
	t.Parallel()

	node, _ := newTestMaintenanceNode(t)

	snapBefore, err := node.wal.Snapshot()
	require.NoError(t, err)

	require.NoError(t, node.doMaintenance())

	snapAfter, err := node.wal.Snapshot()
	require.NoError(t, err)

	require.Equal(t, snapBefore.GetMetadata().GetIndex(), snapAfter.GetMetadata().GetIndex(),
		"WAL snapshot must not advance when no entries are persisted")
	require.Zero(t, node.lastCheckpointPersistedIndex,
		"lastCheckpointPersistedIndex must not advance when nothing was checkpointed")
}

// TestDoMaintenance_AdvancesSnapshotAndCheckpoint verifies the happy path:
// after entries are persisted, doMaintenance creates a fresh Raft WAL
// snapshot at lastPersistedIndex and advances lastCheckpointPersistedIndex.
func TestDoMaintenance_AdvancesSnapshotAndCheckpoint(t *testing.T) {
	t.Parallel()

	ctx := logging.TestingContext()
	node, setup := newTestMaintenanceNode(t)

	entry, _ := makeCreateLedgerEntry(t, 1, "test-ledger")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: entry.Term, Commit: entry.Index}, []*raftpb.Entry{entry}))
	setup.applyEntry(t, ctx, entry)

	persisted := node.fsm.LastPersistedIndex()
	require.Equal(t, uint64(1), persisted)

	require.NoError(t, node.doMaintenance())

	snapAfter, err := node.wal.Snapshot()
	require.NoError(t, err)

	require.Equal(t, persisted, snapAfter.GetMetadata().GetIndex(),
		"WAL snapshot index must match the lastPersistedIndex captured by doMaintenance")
	require.Equal(t, persisted, node.lastCheckpointPersistedIndex,
		"lastCheckpointPersistedIndex must be updated after a successful Pebble checkpoint")
}

// TestDoMaintenance_SyncWALFailure_SkipsSnapshotAndCheckpoint exercises the
// safety property: if Pebble's WAL cannot be sync'd, doMaintenance must NOT
// create a Raft WAL snapshot (which would claim durability we don't have)
// and must NOT advance lastCheckpointPersistedIndex.
func TestDoMaintenance_SyncWALFailure_SkipsSnapshotAndCheckpoint(t *testing.T) {
	t.Parallel()

	ctx := logging.TestingContext()
	node, setup := newTestMaintenanceNode(t)

	entry, _ := makeCreateLedgerEntry(t, 1, "test-ledger")
	setup.applyEntry(t, ctx, entry)

	persisted := node.fsm.LastPersistedIndex()
	require.Equal(t, uint64(1), persisted)

	snapBefore, err := node.wal.Snapshot()
	require.NoError(t, err)

	// Force SyncWAL to fail by closing the store. ErrStoreClosed propagates
	// out of SyncWAL, doMaintenance must bail out without touching the WAL
	// snapshot or the checkpoint marker.
	require.NoError(t, setup.store.Close())

	require.NoError(t, node.doMaintenance())

	snapAfter, err := node.wal.Snapshot()
	require.NoError(t, err)

	require.Equal(t, snapBefore.GetMetadata().GetIndex(), snapAfter.GetMetadata().GetIndex(),
		"WAL snapshot must not advance when SyncWAL fails")
	require.Zero(t, node.lastCheckpointPersistedIndex,
		"lastCheckpointPersistedIndex must not advance when SyncWAL fails")
}

// TestBackgroundMaintenance_WALDirectoryMissing_StopsTheLoop exercises the one
// failure the next tick cannot retry: with the WAL directory gone, everything
// this node acknowledges as persisted is unrecoverable, so the maintenance loop
// must exit with the error — which stops the node — rather than log it and tick
// again.
func TestBackgroundMaintenance_WALDirectoryMissing_StopsTheLoop(t *testing.T) {
	t.Parallel()

	ctx := logging.TestingContext()
	node, setup := newTestMaintenanceNode(t)
	node.config.MaintenanceInterval = time.Millisecond

	entry, _ := makeCreateLedgerEntry(t, 1, "test-ledger")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: entry.Term, Commit: entry.Index}, []*raftpb.Entry{entry}))
	setup.applyEntry(t, ctx, entry)

	require.NoError(t, os.RemoveAll(setup.walDir))

	stop := make(chan struct{})
	exited := make(chan error, 1)

	go func() { exited <- node.runBackgroundMaintenance(ctx, stop) }()

	select {
	case err := <-exited:
		require.ErrorIs(t, err, wal.ErrWALDirectoryMissing)
	case <-time.After(10 * time.Second):
		close(stop)
		t.Fatal("maintenance loop kept ticking with the WAL directory gone")
	}
}

// TestDoMaintenance_SnapshotSaveFailure_RetriesNextTick makes the snapshot file
// unwritable for a reason the next tick can retry: a file occupies the snapshot
// directory. The WAL must keep reporting the previous snapshot, so the next
// tick is not short-circuited by the no-new-index fast path, and the retry
// lands the snapshot once the directory is usable again.
func TestDoMaintenance_SnapshotSaveFailure_RetriesNextTick(t *testing.T) {
	t.Parallel()

	ctx := logging.TestingContext()
	node, setup := newTestMaintenanceNode(t)

	entry, _ := makeCreateLedgerEntry(t, 1, "test-ledger")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: entry.Term, Commit: entry.Index}, []*raftpb.Entry{entry}))
	setup.applyEntry(t, ctx, entry)

	snapDir := filepath.Join(setup.walDir, "snap")
	require.NoError(t, os.RemoveAll(snapDir))
	require.NoError(t, os.WriteFile(snapDir, nil, 0600))

	require.NoError(t, node.doMaintenance())

	snap, err := node.wal.Snapshot()
	require.NoError(t, err)
	require.Zero(t, snap.GetMetadata().GetIndex(), "a snapshot whose file was never written must not be published")

	require.NoError(t, os.Remove(snapDir))

	require.NoError(t, node.doMaintenance())

	snap, err = node.wal.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snap.GetMetadata().GetIndex())
}
