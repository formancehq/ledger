package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

type forceRemoveFailureStage int

const (
	forceRemoveNoFailure forceRemoveFailureStage = iota
	forceRemoveBeforeWALPersistence
	forceRemoveAfterWALPersistence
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

func (w *forceRemoveWAL) PersistForcedConfState(cs *raftpb.ConfState, retired *raftcmdpb.RemovedMemberEntry) error {
	w.mu.Lock()
	w.updates++
	w.mu.Unlock()

	w.startOnce.Do(func() { close(w.started) })
	if w.release != nil {
		<-w.release
	}

	switch w.failureStage {
	case forceRemoveNoFailure:
		if err := w.WAL.PersistForcedConfState(cs, retired); err != nil {
			return err
		}

		return nil
	case forceRemoveBeforeWALPersistence:
		// Move the real WAL out of the configured path before the write.
		dir := filepath.Join(w.walDir, "etcd")
		moved := dir + ".moved"
		if err := os.Rename(dir, moved); err != nil {
			return fmt.Errorf("moving the WAL for failure injection: %w", err)
		}
		err := w.WAL.PersistForcedConfState(cs, retired)
		if restoreErr := os.Rename(moved, dir); restoreErr != nil {
			return fmt.Errorf("restoring the WAL after failure injection: %w", restoreErr)
		}
		if !errors.Is(err, wal.ErrWALDirectoryMissing) {
			return fmt.Errorf("invariant: write to moved WAL returned %w", err)
		}

		return fmt.Errorf("%w before WAL persistence: %w", w.updateErr, err)
	case forceRemoveAfterWALPersistence:
		if err := w.WAL.PersistForcedConfState(cs, retired); err != nil {
			return err
		}

		// Model an error reported after the sync has made the record durable.
		return w.updateErr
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
	require.NoError(t, setup.wal.PersistForcedConfState(initial, nil))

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

	m := newTestMembershipWithRegistry(t, setup.wal, peerTransports...)
	membershipStore := setup.store
	for _, id := range voters {
		require.NoError(t, m.Set(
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
		observer:         NewNoOpObserver(),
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
		t.Fatal("ForceRemoveNode did not reach PersistForcedConfState")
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

func TestForceRemoveNodeKeepsVoterOutAfterOlderPebbleCheckpointRestore(t *testing.T) {
	t.Parallel()

	h := newForceRemoveHarness(t, []uint64{1, 2}, forceRemoveNoFailure, nil, false)
	const removedNodeID uint64 = 2
	removedInstanceID := []byte("0000000000000002")

	donorPath := testJoinCheckpointAtIndex(t, h.baselineCommit, true)

	require.NoError(t, h.n.ForceRemoveNode(t.Context(), removedNodeID))
	require.NoError(t, h.stopAndWait(t))
	removed, err := h.membership.IsRemoved(removedNodeID, removedInstanceID)
	require.NoError(t, err)
	require.True(t, removed, "the force removal must have completed before replacing Pebble")

	require.NoError(t, dal.NewIncomingRestoreFactory(h.membershipStore).Run(func(stagingDir string) error {
		return os.CopyFS(stagingDir, os.DirFS(donorPath))
	}))
	reopened := reopenJoinApplier(t, &testApplierSetup{
		store: h.membershipStore, wal: h.durableWAL, walDir: h.walDir, spool: h.setup.spool,
	}, 1000)
	restartedMembership, err := membership.NewMembership(reopened.wal,
		noopMemTransport{}, noopMemPool{}, 1, []byte("0000000000000001"),
		logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	n, err := NewNode(NodeConfig{
		NodeID: 1, WalDir: h.walDir, AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
		InstanceID: []byte("0000000000000001"), ElectionTick: 10, HeartbeatTick: 1, MaxInflightMsgs: 256,
	}, newForceRemoveTransport(t), reopened.applier, logging.Testing(), noop.Meter{}, reopened.wal,
		reopened.fsm, reopened.applier.recovery, reopened.applier.synchronizer, restartedMembership, reopened.responseSink)
	require.NoError(t, err)
	require.NotContains(t, restartedMembership.PeerAddresses(), removedNodeID)
	removed, err = restartedMembership.IsRemoved(removedNodeID, removedInstanceID)
	require.NoError(t, err)
	require.True(t, removed, "the older business checkpoint must not erase the WAL retirement")
	removed, err = restartedMembership.IsRemoved(removedNodeID, []byte("next-instance-id"))
	require.NoError(t, err)
	require.False(t, removed, "a new incarnation can reuse the same node ID")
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

func TestForceRemovalNotificationFollowsPersistAndAdmissionUnlock(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, true)
		type notification struct {
			admissionAvailable bool
			pending            []*raftcmdpb.RemovedMemberEntry
			peerPresent        bool
		}
		notified := make(chan notification, 1)
		h.n.SetObserver(NewObserver(func(event any) {
			if _, ok := event.(ForcedRemovalPersistedEvent); !ok {
				return
			}
			admissionAvailable := h.n.confChangeMu.TryLockOrdinary()
			if admissionAvailable {
				h.n.confChangeMu.UnlockOrdinary()
			}
			_, peerPresent := h.membership.PeerAddresses()[3]
			notified <- notification{admissionAvailable, h.durableWAL.PendingForcedRemovals(), peerPresent}
		}))

		result := make(chan error, 1)
		go func() { result <- h.n.ForceRemoveNode(t.Context(), 3) }()
		h.waitForUpdate(t)
		synctest.Wait()
		require.Empty(t, notified, "no notification before persistence")

		h.releaseUpdate()
		require.NoError(t, receiveForceRemoveError(t, result))
		require.Len(t, notified, 1)
		event := <-notified
		require.True(t, event.admissionAvailable)
		require.Len(t, event.pending, 1)
		require.EqualValues(t, 3, event.pending[0].GetNodeId())
		require.False(t, event.peerPresent)

		require.NoError(t, h.n.ForceRemoveNode(t.Context(), 3))
		require.Empty(t, notified, "an already absent node did not produce another durable removal")
	})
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

	t.Run("failure before WAL persistence fail-stops and restarts old membership", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			injected := errors.New("injected before WAL persistence")
			h := newForceRemoveHarness(
				t, []uint64{1, 2, 3}, forceRemoveBeforeWALPersistence, injected, false,
			)

			err := h.n.ForceRemoveNode(context.Background(), 3)
			require.ErrorIs(t, err, injected)
			require.ErrorContains(t, err, "WAL directory")
			require.Equal(t, 1, h.injectedWAL.updateCount())
			require.NotContains(t, h.rawNode.Status().Progress, uint64(3))
			require.Equal(t, []uint64{1, 2}, h.n.confState.Load().GetVoters())
			_, voters := walState(t, h.durableWAL)
			require.Equal(t, []uint64{1, 2, 3}, voters,
				"the WAL must leave its in-memory configuration unchanged on persistence failure")
			require.Contains(t, h.membership.PeerAddresses(), uint64(3))
			removed, lookupErr := h.membership.IsRemoved(3, []byte("0000000000000003"))
			require.NoError(t, lookupErr)
			require.False(t, removed, "a failure before WAL persistence leaves the old incarnation active")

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

	t.Run("failure after WAL persistence fail-stops and restarts new membership", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			injected := errors.New("injected after WAL persistence")
			h := newForceRemoveHarness(
				t, []uint64{1, 2, 3}, forceRemoveAfterWALPersistence, injected, false,
			)

			notified := false
			h.n.SetObserver(NewObserver(func(event any) {
				if _, ok := event.(ForcedRemovalPersistedEvent); ok {
					notified = true
				}
			}))

			err := h.n.ForceRemoveNode(context.Background(), 3)
			require.ErrorIs(t, err, injected)
			require.False(t, notified, "terminal persistence failure must not trigger confirmation")
			require.NotContains(t, h.rawNode.Status().Progress, uint64(3))
			require.Equal(t, []uint64{1, 2}, h.n.confState.Load().GetVoters())
			require.Contains(t, h.membership.PeerAddresses(), uint64(3),
				"peer cleanup must not run after a persistence error")
			removed, lookupErr := h.membership.IsRemoved(3, []byte("0000000000000003"))
			require.NoError(t, lookupErr)
			require.True(t, removed, "the WAL already contains the retirement fence before the injected error")
			require.ErrorIs(t, h.waitForTerminal(t), injected)

			_, restartedVoters := h.restartedState(t)
			require.Equal(t, map[uint64]struct{}{1: {}, 2: {}}, restartedVoters,
				"the synced local WAL record is the restart authority at the existing index")
		})
	})

	t.Run("concurrent admissions receive terminal failure", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			injected := errors.New("blocked WAL persistence failure")
			h := newForceRemoveHarness(
				t, []uint64{1, 2, 3}, forceRemoveBeforeWALPersistence, injected, true,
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
		memoryVoters    []uint64
		restartedVoters map[uint64]struct{}
	}{
		{
			name:            "before WAL persistence",
			stage:           forceRemoveBeforeWALPersistence,
			memoryVoters:    []uint64{1, 2, 3, 4},
			restartedVoters: map[uint64]struct{}{1: {}, 2: {}, 3: {}, 4: {}},
		},
		{
			name:            "after WAL persistence",
			stage:           forceRemoveAfterWALPersistence,
			memoryVoters:    []uint64{1, 2, 3},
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
				require.Equal(t, tc.memoryVoters, memoryVoters,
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

func TestForceRemoveNodeRestoresQuorumDuringPendingPolicyApply(t *testing.T) {
	h := newForceRemoveHarness(t, []uint64{1, 2, 3}, forceRemoveNoFailure, nil, false)
	policyRelease, err := h.n.confChangeMu.AcquireClusterPolicy(t.Context())
	require.NoError(t, err)
	future := futures.New[state.ApplyResult]()
	policyRelease(future)
	defer future.Resolve(state.ApplyResult{}, nil)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	require.NoError(t, h.n.ForceRemoveNode(ctx, 3))
	require.NotContains(t, h.membership.PeerAddresses(), uint64(3))
}
