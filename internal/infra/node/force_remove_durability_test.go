package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

type forceRemoveFailureStage int

// pebbleWALFaultFS injects an error into Pebble's real WAL write or sync.
// It is installed only by this test.
type pebbleWALFaultFS struct {
	vfs.FS

	path  string
	stage string
	armed atomic.Bool
	hits  atomic.Int32
	err   error
}

func (fs *pebbleWALFaultFS) wrap(name string, file vfs.File) vfs.File {
	if strings.HasSuffix(name, ".log") {
		return &pebbleWALFaultFile{File: file, fault: fs, name: name}
	}

	return file
}

func (fs *pebbleWALFaultFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}

	return fs.wrap(name, file), nil
}

func (fs *pebbleWALFaultFS) OpenReadWrite(name string, category vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := fs.FS.OpenReadWrite(name, category, opts...)
	if err != nil {
		return nil, err
	}

	return fs.wrap(name, file), nil
}

func (fs *pebbleWALFaultFS) ReuseForWrite(oldname, newname string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.ReuseForWrite(oldname, newname, category)
	if err != nil {
		return nil, err
	}

	return fs.wrap(newname, file), nil
}

type pebbleWALFaultFile struct {
	vfs.File

	fault *pebbleWALFaultFS
	name  string
}

func (f *pebbleWALFaultFile) fail(stage string) error {
	if f.fault.stage == stage && strings.HasPrefix(f.name, f.fault.path) && f.fault.armed.CompareAndSwap(true, false) {
		f.fault.hits.Add(1)

		return f.fault.err
	}

	return nil
}

func (f *pebbleWALFaultFile) Write(p []byte) (int, error) {
	if err := f.fail("write"); err != nil {
		return 0, err
	}

	return f.File.Write(p)
}

func (f *pebbleWALFaultFile) Sync() error {
	if err := f.fail("sync"); err != nil {
		return err
	}

	return f.File.Sync()
}

func (f *pebbleWALFaultFile) SyncData() error {
	if err := f.fail("sync"); err != nil {
		return err
	}

	return f.File.SyncData()
}

func (f *pebbleWALFaultFile) SyncTo(length int64) (bool, error) {
	if err := f.fail("sync"); err != nil {
		return false, err
	}

	return f.File.SyncTo(length)
}

const (
	forceRemoveNoFailure forceRemoveFailureStage = iota
	forceRemoveBeforeCheckpointPersistence
	forceRemoveAfterCheckpointPersistence
)

type forceRemoveWAL struct {
	wal.WAL

	mu           sync.Mutex
	walDir       string
	failureStage forceRemoveFailureStage
	updateErr    error
	updates      int
	started      chan struct{}
	startOnce    sync.Once
	release      chan struct{}
	releaseOnce  sync.Once
	afterUpdate  func()
}

type admissionLockProbeTransport struct {
	noopMemTransport

	admissionMu *sync.Mutex
	observed    chan bool
}

func (transport *admissionLockProbeTransport) RemovePeer(context.Context, uint64) {
	held := !transport.admissionMu.TryLock()
	if !held {
		transport.admissionMu.Unlock()
	}
	transport.observed <- held
}

func (w *forceRemoveWAL) UpdateSnapshotConfState(cs *raftpb.ConfState) error {
	w.mu.Lock()
	w.updates++
	w.mu.Unlock()

	w.startOnce.Do(func() { close(w.started) })
	if w.release != nil {
		<-w.release
	}

	switch w.failureStage {
	case forceRemoveNoFailure:
		if err := w.WAL.UpdateSnapshotConfState(cs); err != nil {
			return err
		}
		if w.afterUpdate != nil {
			w.afterUpdate()
		}

		return nil
	case forceRemoveBeforeCheckpointPersistence:
		// Block the temporary file without modifying the previous checkpoint.
		snapshot, err := w.Snapshot()
		if err != nil {
			return fmt.Errorf("reading snapshot for failure injection: %w", err)
		}
		tmpPath := filepath.Join(w.walDir, "etcd", "membership", fmt.Sprintf("%016x-%016x.snap.tmp",
			snapshot.GetMetadata().GetTerm(), snapshot.GetMetadata().GetIndex()))
		if err := os.Mkdir(tmpPath, 0700); err != nil {
			return fmt.Errorf("blocking snapshot file creation: %w", err)
		}
		err = w.WAL.UpdateSnapshotConfState(cs)
		if cleanupErr := os.Remove(tmpPath); cleanupErr != nil {
			return fmt.Errorf("removing snapshot failure injection: %w", cleanupErr)
		}
		if err == nil {
			return errors.New("invariant: snapshot write accepted a directory")
		}

		return fmt.Errorf("%w before checkpoint persistence: %w", w.updateErr, err)
	case forceRemoveAfterCheckpointPersistence:
		// The checkpoint becomes durable before its marker is published.
		tmpPath := filepath.Join(w.walDir, "etcd", "MEMBERSHIP_CHECKPOINT.tmp")
		if err := os.Mkdir(tmpPath, 0700); err != nil {
			return fmt.Errorf("blocking membership marker: %w", err)
		}
		err := w.WAL.UpdateSnapshotConfState(cs)
		if cleanupErr := os.Remove(tmpPath); cleanupErr != nil {
			return fmt.Errorf("removing membership marker failure injection: %w", cleanupErr)
		}
		if err == nil {
			return errors.New("invariant: membership marker write accepted a directory")
		}

		return fmt.Errorf("%w after checkpoint persistence: %w", w.updateErr, err)
	default:
		return errors.New("invariant: unknown force-remove failure stage")
	}
}

func (w *forceRemoveWAL) updateCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.updates
}

type forceRemoveHarness struct {
	n               *Node
	setup           *testApplierSetup
	rawNode         *raft.RawNode
	durableWAL      wal.WAL
	injectedWAL     *forceRemoveWAL
	membership      *membership.Membership
	membershipStore *dal.Store
	membershipPath  string
	walDir          string
	baselineCommit  uint64
	stagedIndex     uint64
	stop            chan struct{}
	orchestrateDone chan error
	stopped         bool
}

func newForceRemoveTransport(t *testing.T) Transport {
	t.Helper()

	transport := NewMockTransport(gomock.NewController(t))
	transport.EXPECT().Unreachable().AnyTimes().Return((<-chan uint64)(nil))
	transport.EXPECT().RecvHighPriority().AnyTimes().Return((<-chan []*raftpb.Message)(nil))
	transport.EXPECT().RecvMediumPriority().AnyTimes().Return((<-chan []*raftpb.Message)(nil))
	transport.EXPECT().RecvLowPriority().AnyTimes().Return((<-chan []*raftpb.Message)(nil))
	transport.EXPECT().Send(gomock.Any()).AnyTimes()

	return transport
}

func newForceRemoveHarness(
	t *testing.T, voters []uint64, failureStage forceRemoveFailureStage,
	updateErr error, blockUpdate bool,
	peerTransports ...membership.Transport,
) *forceRemoveHarness {
	t.Helper()

	setup := newTestApplierSetup(t)
	initial := &raftpb.ConfState{Voters: voters}
	require.NoError(t, setup.wal.UpdateSnapshotConfState(initial))

	rawNode, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         setup.wal,
		MaxSizePerMsg:   1024 * 1024,
		MaxInflightMsgs: 256,
		Logger:          NewLoggerAdapter(logging.Testing()),
	})
	require.NoError(t, err)

	// Elect node 1 using the real voter tracker. A candidate needs quorum
	// including its own vote, so supply exactly quorum-1 peer votes.
	require.NoError(t, rawNode.Campaign())
	persistReadyAndAdvance(t, rawNode, setup.wal)
	quorum := len(voters)/2 + 1
	for i := 1; i < quorum; i++ {
		require.NoError(t, rawNode.Step(&raftpb.Message{
			Type: new(raftpb.MsgVoteResp),
			From: new(voters[i]), // #nosec G602 -- The fixture uses a nonempty voter list and quorum is at most len(voters).
			To:   proto.Uint64(1),
			Term: new(rawNode.Status().GetTerm()),
		}))
		persistReadyAndAdvance(t, rawNode, setup.wal)
	}
	require.Equal(t, raft.StateLeader, rawNode.Status().RaftState)

	// Commit the leader's no-op so later tests have a stable durable baseline.
	leaderIndex := rawNode.Status().Progress[1].Match
	for i := 1; i < quorum; i++ {
		require.NoError(t, rawNode.Step(&raftpb.Message{
			Type:  new(raftpb.MsgAppResp),
			From:  new(voters[i]), // #nosec G602 -- The fixture uses a nonempty voter list and quorum is at most len(voters).
			To:    proto.Uint64(1),
			Term:  new(rawNode.Status().GetTerm()),
			Index: new(leaderIndex),
		}))
		persistReadyAndAdvance(t, rawNode, setup.wal)
	}
	require.Equal(t, leaderIndex, rawNode.Status().GetCommit())
	baselineCommit := rawNode.Status().GetCommit()
	var stagedIndex uint64
	if len(voters) == 4 {
		// Stage an entry with only A and B acknowledging it. That is not a
		// quorum of four, but becomes a quorum after D is force-removed.
		require.NoError(t, rawNode.Propose([]byte("committable only after quorum shrinks")))
		persistReadyAndAdvance(t, rawNode, setup.wal)
		stagedIndex = rawNode.Status().Progress[1].Match
		require.Greater(t, stagedIndex, baselineCommit)
		require.NoError(t, rawNode.Step(&raftpb.Message{
			Type:  new(raftpb.MsgAppResp),
			From:  proto.Uint64(2),
			To:    proto.Uint64(1),
			Term:  new(rawNode.Status().GetTerm()),
			Index: new(stagedIndex),
		}))
		require.Equal(t, baselineCommit, rawNode.Status().GetCommit(),
			"two acknowledgements are not a quorum of four")
	}

	m, membershipStore, membershipPath := newTestMembershipWithStore(t, peerTransports...)
	for _, id := range voters {
		require.NoError(t, m.Register(
			id,
			fmt.Sprintf("node-%d:7000", id),
			fmt.Sprintf("node-%d:8000", id),
			fmt.Appendf(nil, "%016d", id),
			nil,
		))
	}

	injectedWAL := &forceRemoveWAL{
		WAL:          setup.wal,
		walDir:       setup.walDir,
		failureStage: failureStage,
		updateErr:    updateErr,
		started:      make(chan struct{}),
	}
	if blockUpdate {
		injectedWAL.release = make(chan struct{})
	}

	n := &Node{
		rawNode:          rawNode,
		logger:           logging.Testing(),
		wal:              injectedWAL,
		fsm:              setup.fsm,
		transport:        newForceRemoveTransport(t),
		config:           NodeConfig{NodeID: 1, WalDir: setup.walDir, TickInterval: time.Hour},
		proposeCh:        make(chan *Proposal, 16),
		clusterCommandCh: make(chan *clusterCommand, 16),
		readyTerminated:  make(chan readyResult),
		localResponseCh:  make(LocalResponses),
		applier:          setup.applier,
		membership:       m,
		indexTracker:     NewIndexTracker(initialIndex(setup.wal)),
		terminalCh:       make(chan struct{}),
	}
	n.confState.Store(initial)

	h := &forceRemoveHarness{
		n:               n,
		setup:           setup,
		rawNode:         rawNode,
		durableWAL:      setup.wal,
		injectedWAL:     injectedWAL,
		membership:      m,
		membershipStore: membershipStore,
		membershipPath:  membershipPath,
		walDir:          setup.walDir,
		baselineCommit:  baselineCommit,
		stagedIndex:     stagedIndex,
		stop:            make(chan struct{}),
		orchestrateDone: make(chan error, 1),
	}
	go func() {
		h.orchestrateDone <- n.orchestrate(context.Background(), h.stop)
	}()

	t.Cleanup(func() {
		h.releaseUpdate()
		if !h.stopped {
			require.NoError(t, h.stopAndWait(t))
		}
	})

	return h
}

func persistReadyAndAdvance(t *testing.T, rawNode *raft.RawNode, w wal.WAL) {
	t.Helper()

	for rawNode.HasReady() {
		ready := rawNode.Ready()
		require.NoError(t, w.Append(ready.HardState, ready.Entries))
		rawNode.Advance(ready)
	}
}

func (h *forceRemoveHarness) stopAndWait(t *testing.T) error {
	t.Helper()

	if !h.stopped {
		close(h.stop)
		h.stopped = true
	}

	select {
	case err := <-h.orchestrateDone:
		return err
	case <-time.After(time.Second):
		t.Fatal("orchestrate did not stop")

		return nil
	}
}

func (h *forceRemoveHarness) waitForTerminal(t *testing.T) error {
	t.Helper()

	select {
	case err := <-h.orchestrateDone:
		h.stopped = true

		return err
	case <-time.After(time.Second):
		t.Fatal("orchestrate continued after terminal force-remove failure")

		return nil
	}
}

func (h *forceRemoveHarness) waitForUpdate(t *testing.T) {
	t.Helper()

	select {
	case <-h.injectedWAL.started:
	case <-time.After(time.Second):
		t.Fatal("ForceRemoveNode did not reach UpdateSnapshotConfState")
	}
}

func (h *forceRemoveHarness) releaseUpdate() {
	if h.injectedWAL.release != nil {
		h.injectedWAL.releaseOnce.Do(func() { close(h.injectedWAL.release) })
	}
}

func receiveForceRemoveError(t *testing.T, ch <-chan error) error {
	t.Helper()

	select {
	case err := <-ch:
		return err
	case <-time.After(time.Second):
		t.Fatal("operation did not receive terminal force-remove error")

		return nil
	}
}

func walState(t *testing.T, w wal.WAL) (*raftpb.HardState, []uint64) {
	t.Helper()

	hardState, confState, err := w.InitialState()
	require.NoError(t, err)

	return hardState, confState.GetVoters()
}

func (h *forceRemoveHarness) restartedState(t *testing.T) (*raftpb.HardState, map[uint64]struct{}) {
	t.Helper()

	if !h.stopped {
		require.NoError(t, h.stopAndWait(t))
	}
	require.NoError(t, h.durableWAL.Close())
	reopened, err := wal.New(
		h.walDir,
		logging.Testing(),
		noop.NewMeterProvider().Meter("force-remove-restart"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })

	hardState, _, err := reopened.InitialState()
	require.NoError(t, err)
	restarted, err := raft.NewRawNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         reopened,
		MaxSizePerMsg:   1024 * 1024,
		MaxInflightMsgs: 256,
		Logger:          NewLoggerAdapter(logging.Testing()),
	})
	require.NoError(t, err)

	return hardState, restarted.Status().Config.Voters.IDs()
}

func TestForceRemoveNodePebbleFailureRepairsOnRestart(t *testing.T) {
	if stage := os.Getenv("LEDGER_FORCE_REMOVE_PEBBLE_FAULT"); stage != "" {
		injected := errors.New("injected Pebble WAL " + stage + " failure")
		originalFS := vfs.Default
		fault := &pebbleWALFaultFS{FS: originalFS, stage: stage, err: injected}
		vfs.Default = fault
		h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)
		fault.path = filepath.Join(h.membershipPath, "live") + string(filepath.Separator)
		manifest := os.Getenv("LEDGER_FORCE_REMOVE_PEBBLE_PATHS")
		// #nosec G703 -- the parent test supplies this private temp-file path to its child process.
		require.NoError(t, os.WriteFile(manifest, []byte(h.walDir+"\n"+h.membershipPath), 0600))
		h.injectedWAL.afterUpdate = func() { fault.armed.Store(true) }
		// Pebble treats a real WAL I/O error as fatal and invokes Logger.Fatalf.
		// This kills the process before ForceRemoveNode can return an error.
		_ = h.n.ForceRemoveNode(context.Background(), 3)
		t.Fatal("Pebble accepted the injected WAL failure")
	}

	for _, stage := range []struct{ name, operation string }{
		{"WAL write", "write"},
		{"WAL sync", "sync"},
	} {
		t.Run(stage.name, func(t *testing.T) {
			childDir := t.TempDir()
			manifest := filepath.Join(childDir, "paths")
			binary, err := os.Executable()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binary, "-test.run=^TestForceRemoveNodePebbleFailureRepairsOnRestart$")
			cmd.Env = append(os.Environ(), "LEDGER_FORCE_REMOVE_PEBBLE_FAULT="+stage.operation,
				"LEDGER_FORCE_REMOVE_PEBBLE_PATHS="+manifest, "TMPDIR="+childDir)
			output, err := cmd.CombinedOutput()
			require.Error(t, err, "faulted Pebble process must terminate")
			require.NoError(t, ctx.Err(), "faulted child timed out")
			require.Contains(t, string(output), "pebble: fatal commit error: injected Pebble WAL "+stage.operation+" failure")
			if stage.operation == "sync" {
				require.Contains(t, string(output), "(*WriteSession).commit",
					"the sync fault must occur in the durable peer batch")
			}
			paths, err := os.ReadFile(manifest)
			require.NoError(t, err)
			parts := strings.SplitN(string(paths), "\n", 2)
			require.Len(t, parts, 2)
			requireForceRemoveRepairOnRestart(t, parts[0], parts[1])
		})
	}
}

func requireForceRemoveRepairOnRestart(t *testing.T, walDir, membershipPath string) {
	t.Helper()

	reopenedWAL, err := wal.New(walDir, logging.Testing(),
		noop.NewMeterProvider().Meter("force-remove-restart"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopenedWAL.Close()) })
	_, recoveredConfState, err := reopenedWAL.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, recoveredConfState.GetVoters())
	store, err := dal.NewStore(membershipPath, logging.Testing(),
		noop.NewMeterProvider().Meter("force-remove-restart"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	restarted, err := membership.NewMembership(membership.NewPeerStore(store),
		noopMemTransport{}, noopMemPool{}, 42, "self:7777", "self:8888",
		[]byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	setup := newTestApplierSetup(t)
	_, err = NewNode(NodeConfig{
		NodeID: 1, WalDir: walDir, AdvertiseAddr: "self:7777",
		ServiceAdvertiseAddr: "self:8888", InstanceID: []byte("self-instance-id"),
	}, newForceRemoveTransport(t), setup.applier, logging.Testing(),
		noop.NewMeterProvider().Meter("force-remove-restart"), reopenedWAL,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer,
		restarted, make(LocalResponses, 16))
	require.NoError(t, err)
	require.NotContains(t, restarted.PeerAddresses(), uint64(3))
	removed, err := restarted.IsRemoved(3, []byte("0000000000000003"))
	require.NoError(t, err)
	require.True(t, removed)
	intent, err := restarted.PeerStore().ReadForceRemoveIntent()
	require.NoError(t, err)
	require.Nil(t, intent)
	persisted, err := restarted.PeerStore().LoadAll()
	require.NoError(t, err)
	require.NotContains(t, persisted, uint64(3), "repair must delete the durable peer row")
}

func TestForceRemoveNodeReturnedCleanupErrorRepairsOnRestart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)
		var closeErr error
		h.injectedWAL.afterUpdate = func() {
			// Close only the membership store. The durable intent remains, but
			// the cleanup's point read returns an error to ForceRemoveNode.
			closeErr = h.membershipStore.Close()
		}

		ctx := context.Background()
		err := h.n.ForceRemoveNode(ctx, 3)
		require.NoError(t, closeErr)
		require.ErrorIs(t, err, dal.ErrStoreClosed)
		require.ErrorContains(t, err, "force-remove atomic batch: reading force-remove intent")
		require.Equal(t, []uint64{1, 2}, h.n.confState.Load().GetVoters())
		require.Contains(t, h.membership.PeerAddresses(), uint64(3), "cleanup failed before removing the peer")

		require.ErrorIs(t, h.waitForTerminal(t), dal.ErrStoreClosed)
		_, err = h.n.GetClusterState(ctx)
		require.ErrorIs(t, err, dal.ErrStoreClosed)
		_, err = h.n.Propose(ctx, newProposal(100, []byte("must not be admitted"), nil))
		require.ErrorIs(t, err, dal.ErrStoreClosed)

		require.NoError(t, h.durableWAL.Close())
		requireForceRemoveRepairOnRestart(t, h.walDir, h.membershipPath)
	})
}

func TestForceRemoveNodeKeepsVoterOutAfterOlderPebbleCheckpointRestore(t *testing.T) {
	t.Parallel()

	h := newForceRemoveHarness(t, []uint64{1, 2}, forceRemoveNoFailure, nil, false)
	const removedNodeID uint64 = 2
	removedInstanceID := []byte("0000000000000002")

	donor, donorStore, _ := newTestMembershipWithStore(t)
	seedApplierAuditKey(t, donorStore)
	require.NoError(t, donor.Register(removedNodeID, "node-2:7000", "node-2:8000", removedInstanceID, nil))
	batch := donorStore.OpenWriteSession()
	require.NoError(t, state.SetAppliedIndex(batch, h.baselineCommit))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig},
		&commonpb.PersistedClusterState{Config: &commonpb.ClusterConfig{RotationThreshold: 1000}, CacheEpoch: 1}))
	require.NoError(t, batch.Commit())
	checkpointID, err := donorStore.CreateSnapshot()
	require.NoError(t, err)
	donorPath, err := donorStore.GetCheckpointPath(checkpointID)
	require.NoError(t, err)

	require.NoError(t, h.n.ForceRemoveNode(t.Context(), removedNodeID))
	require.NoError(t, h.stopAndWait(t))
	removed, err := h.membership.IsRemoved(removedNodeID, removedInstanceID)
	require.NoError(t, err)
	require.True(t, removed, "the force removal must have completed before replacing Pebble")

	incomingPath, err := h.membershipStore.PrepareCheckpointRestore(checkpointID)
	require.NoError(t, err)
	require.NoError(t, os.CopyFS(incomingPath, os.DirFS(donorPath)))
	require.NoError(t, h.membershipStore.RestoreCheckpoint(checkpointID))
	peerStore := membership.NewPeerStore(h.membershipStore)
	peers, err := peerStore.LoadAll()
	require.NoError(t, err)
	require.Equal(t, removedInstanceID, peers[removedNodeID].InstanceID, "the donor checkpoint must restore the old peer row")
	removed, err = peerStore.IsRemoved(removedNodeID, removedInstanceID)
	require.NoError(t, err)
	require.False(t, removed, "the donor checkpoint predates the force-removal tombstone")

	reopened := reopenJoinApplier(t, &testApplierSetup{
		store: h.membershipStore, wal: h.durableWAL, walDir: h.walDir, spool: h.setup.spool,
	}, 1000)
	restartedMembership, err := membership.NewMembership(membership.NewPeerStore(reopened.store),
		noopMemTransport{}, noopMemPool{}, 1, "node-1:7000", "node-1:8000", []byte("0000000000000001"),
		logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	n, err := NewNode(NodeConfig{
		NodeID: 1, WalDir: h.walDir, AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
		InstanceID: []byte("0000000000000001"), ElectionTick: 10, HeartbeatTick: 1, MaxInflightMsgs: 256,
	}, newForceRemoveTransport(t), reopened.applier, logging.Testing(), noop.Meter{}, reopened.wal,
		reopened.fsm, reopened.applier.recovery, reopened.applier.synchronizer, restartedMembership, reopened.responseSink)
	require.NoError(t, err)
	raw, err := n.newRawNode(reopened.fsm.LastAppliedIndex())
	require.NoError(t, err)
	require.Equal(t, map[uint64]struct{}{1: {}}, raw.Status().Config.Voters.IDs(), "the restored peer must stay out of the quorum")
	require.NoError(t, raw.Campaign())
	for raw.BasicStatus().RaftState != raft.StateLeader && raw.HasReady() {
		ready := raw.Ready()
		require.NoError(t, reopened.wal.Append(ready.HardState, ready.Entries))
		appendResponses, _, outbound := splitReadyMessages(1, ready.Messages)
		require.Empty(t, outbound, "the survivor must not send votes to the removed peer")
		for _, response := range appendResponses {
			require.NoError(t, raw.Step(response))
		}
	}
	require.Equal(t, raft.StateLeader, raw.BasicStatus().RaftState, "the survivor must be able to elect itself without the removed voter")
}

func TestForceRemoveNodeDurabilityFailureContract(t *testing.T) {
	t.Parallel()
	t.Run("absent node succeeds before any live mutation", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)

			err := h.n.ForceRemoveNode(context.Background(), 99)
			require.NoError(t, err, "an absent node with nothing pending is already removed")
			require.Zero(t, h.injectedWAL.updateCount())
			require.Contains(t, h.rawNode.Status().Progress, uint64(3))
			require.Equal(t, []uint64{1, 2, 3}, h.n.confState.Load().GetVoters())
			_, voters := walState(t, h.durableWAL)
			require.Equal(t, []uint64{1, 2, 3}, voters)

			_, err = h.n.GetClusterState(context.Background())
			require.NoError(t, err, "a pre-mutation validation error must not stop the node")
		})
	})

	t.Run("failure before checkpoint persistence fail-stops and restarts old membership", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			injected := errors.New("injected before snapshot persistence")
			h := newForceRemoveHarness(
				t, []uint64{1, 2, 3}, forceRemoveBeforeCheckpointPersistence, injected, false,
			)

			err := h.n.ForceRemoveNode(context.Background(), 3)
			require.ErrorIs(t, err, injected)
			require.ErrorContains(t, err, "creating temp membership checkpoint")
			require.Equal(t, 1, h.injectedWAL.updateCount())
			require.NotContains(t, h.rawNode.Status().Progress, uint64(3))
			require.Equal(t, []uint64{1, 2}, h.n.confState.Load().GetVoters())
			_, voters := walState(t, h.durableWAL)
			require.Equal(t, []uint64{1, 2, 3}, voters,
				"the WAL must leave its in-memory configuration unchanged on persistence failure")
			require.Contains(t, h.membership.PeerAddresses(), uint64(3))
			removed, lookupErr := h.membership.IsRemoved(3, []byte("0000000000000003"))
			require.NoError(t, lookupErr)
			require.False(t, removed, "peer cleanup must not write the tombstone after persistence fails")

			runErr := h.waitForTerminal(t)
			require.ErrorIs(t, runErr, injected)
			_, err = h.n.GetClusterState(context.Background())
			require.ErrorIs(t, err, injected)
			_, err = h.n.Propose(context.Background(), newProposal(100, []byte("must not be admitted"), nil))
			require.ErrorIs(t, err, injected)

			_, restartedVoters := h.restartedState(t)
			require.Equal(t, map[uint64]struct{}{1: {}, 2: {}, 3: {}}, restartedVoters)
		})
	})

	t.Run("failure after checkpoint persistence fail-stops and restarts new membership", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			injected := errors.New("injected membership marker failure")
			h := newForceRemoveHarness(
				t, []uint64{1, 2, 3}, forceRemoveAfterCheckpointPersistence, injected, false,
			)

			err := h.n.ForceRemoveNode(context.Background(), 3)
			require.ErrorIs(t, err, injected)
			require.NotContains(t, h.rawNode.Status().Progress, uint64(3))
			require.Equal(t, []uint64{1, 2}, h.n.confState.Load().GetVoters())
			require.Contains(t, h.membership.PeerAddresses(), uint64(3),
				"peer cleanup must not run after a persistence error")
			removed, lookupErr := h.membership.IsRemoved(3, []byte("0000000000000003"))
			require.NoError(t, lookupErr)
			require.False(t, removed, "peer cleanup must not write the tombstone after persistence fails")
			require.ErrorIs(t, h.waitForTerminal(t), injected)

			_, restartedVoters := h.restartedState(t)
			require.Equal(t, map[uint64]struct{}{1: {}, 2: {}}, restartedVoters,
				"the atomically replaced local checkpoint is the restart authority for its existing term/index")
		})
	})

	t.Run("concurrent admissions receive terminal failure", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			injected := errors.New("blocked snapshot persistence failure")
			h := newForceRemoveHarness(
				t, []uint64{1, 2, 3}, forceRemoveBeforeCheckpointPersistence, injected, true,
			)

			forceCtx, cancelForce := context.WithCancel(context.Background())
			defer cancelForce()
			forceErr := make(chan error, 1)
			go func() { forceErr <- h.n.ForceRemoveNode(forceCtx, 3) }()
			h.waitForUpdate(t)

			commandErr := make(chan error, 1)
			go func() {
				_, err := h.n.GetClusterState(context.Background())
				commandErr <- err
			}()
			// orchestrate is parked inside the blocked persistence write, so
			// once the caller settles its command can only sit in the queue.
			synctest.Wait()
			require.Len(t, h.n.clusterCommandCh, 1)

			proposal := newProposal(101, []byte("queued before terminal publication"), nil)
			trackerBefore := h.n.indexTracker.Next()
			h.n.indexTracker.Lock()
			fsmFuture, err := h.n.Propose(context.Background(), proposal)
			h.n.indexTracker.Unlock()
			// The terminal drain on orchestrate needs this lock. A leak would
			// park orchestrate on a mutex, which synctest does not treat as
			// blocked, so no watchdog (ours or the harness cleanup's) could
			// fire. Release whichever hold exists, the probe's or the leaked
			// one, before asserting so a failure ends instead of hanging.
			leaked := !h.n.proposalAdmissionMu.TryLock()
			h.n.proposalAdmissionMu.Unlock()
			require.False(t, leaked, "Propose must release the admission lock")
			require.NoError(t, err)
			require.NotNil(t, fsmFuture)
			require.Len(t, h.n.proposeCh, 1)

			cancelForce()
			// Let the caller observe its cancellation before proving it still
			// waits for the persistence outcome.
			synctest.Wait()
			select {
			case err := <-forceErr:
				t.Fatalf("force-remove returned before its persistence outcome: %v", err)
			default:
			}

			h.releaseUpdate()
			require.ErrorIs(t, receiveForceRemoveError(t, forceErr), injected)
			require.ErrorIs(t, receiveForceRemoveError(t, commandErr), injected)
			require.ErrorIs(t, h.waitForTerminal(t), injected)

			waitCtx, cancelWait := context.WithTimeout(context.Background(), time.Second)
			defer cancelWait()
			_, err = fsmFuture.Wait(waitCtx)
			require.ErrorIs(t, err, injected)
			_, err = proposal.Wait(waitCtx)
			require.ErrorIs(t, err, injected)
			require.Equal(t, trackerBefore, h.n.indexTracker.Next())
		})
	})

	for _, tc := range []struct {
		name            string
		stage           forceRemoveFailureStage
		restartedVoters map[uint64]struct{}
	}{
		{
			name:            "before checkpoint persistence",
			stage:           forceRemoveBeforeCheckpointPersistence,
			restartedVoters: map[uint64]struct{}{1: {}, 2: {}, 3: {}, 4: {}},
		},
		{
			name:            "after checkpoint persistence",
			stage:           forceRemoveAfterCheckpointPersistence,
			restartedVoters: map[uint64]struct{}{1: {}, 2: {}, 3: {}},
		},
	} {
		t.Run("reduced live quorum cannot durably commit staged work/"+tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				injected := errors.New("injected four-to-three persistence failure")
				h := newForceRemoveHarness(
					t, []uint64{1, 2, 3, 4}, tc.stage, injected, false,
				)

				baselineHardState, _ := walState(t, h.durableWAL)
				baselineApplied := h.n.fsm.LastAppliedIndex()
				require.Equal(t, h.baselineCommit, baselineHardState.GetCommit())
				require.Greater(t, h.stagedIndex, h.baselineCommit)
				require.Equal(t, h.baselineCommit, h.rawNode.Status().GetCommit())

				err := h.n.ForceRemoveNode(context.Background(), 4)
				require.ErrorIs(t, err, injected)
				require.Equal(t, map[uint64]struct{}{1: {}, 2: {}, 3: {}}, h.rawNode.Status().Config.Voters.IDs())
				require.Equal(t, h.stagedIndex, h.rawNode.Status().GetCommit(),
					"the irreversible four-to-three transition makes the staged entry live-committed")
				require.ErrorIs(t, h.waitForTerminal(t), injected)
				require.Equal(t, baselineApplied, h.n.fsm.LastAppliedIndex(),
					"terminal exit must prevent business application")

				durableHardState, memoryVoters := walState(t, h.durableWAL)
				require.Equal(t, baselineHardState.GetCommit(), durableHardState.GetCommit(),
					"the live-only commit must not reach durable HardState")
				require.Equal(t, []uint64{1, 2, 3, 4}, memoryVoters,
					"the WAL only publishes its in-memory configuration after successful persistence")

				restartedHardState, restartedVoters := h.restartedState(t)
				require.Equal(t, baselineHardState.GetCommit(), restartedHardState.GetCommit())
				require.Equal(t, tc.restartedVoters, restartedVoters)
			})
		})
	}

	t.Run("successful persistence remains live durable and restartable", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)

			require.NoError(t, h.n.ForceRemoveNode(context.Background(), 3))
			require.Equal(t, 1, h.injectedWAL.updateCount())
			require.NotContains(t, h.rawNode.Status().Progress, uint64(3))
			require.Equal(t, []uint64{1, 2}, h.n.confState.Load().GetVoters())
			_, voters := walState(t, h.durableWAL)
			require.Equal(t, []uint64{1, 2}, voters)
			require.NotContains(t, h.membership.PeerAddresses(), uint64(3))
			removed, err := h.membership.IsRemoved(3, []byte("0000000000000003"))
			require.NoError(t, err)
			require.True(t, removed)

			err = h.n.ForceRemoveNode(context.Background(), 3)
			require.NoError(t, err, "repeating a completed force removal is idempotent")
			require.Equal(t, 1, h.injectedWAL.updateCount())
			_, err = h.n.GetClusterState(context.Background())
			require.NoError(t, err)

			_, restartedVoters := h.restartedState(t)
			require.Equal(t, map[uint64]struct{}{1: {}, 2: {}}, restartedVoters)
		})
	})
}

func TestForceRemoveNodeSerializesPeerRemovalWithAdmission(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerTransport := &admissionLockProbeTransport{observed: make(chan bool, 1)}
		h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false, peerTransport)
		peerTransport.admissionMu = &h.n.proposalAdmissionMu

		require.NoError(t, h.n.ForceRemoveNode(context.Background(), 3))
		require.True(t, <-peerTransport.observed)
		require.NotContains(t, h.membership.PeerAddresses(), uint64(3))
	})
}
