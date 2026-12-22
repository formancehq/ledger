package node

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func TestPromoteLearnerPreservesCommitDuringConfStateVerification(t *testing.T) {
	t.Parallel()
	testPromoteLearnerDuringConfStateVerification(t, false)
}

func TestPromoteLearnerCancellationDuringConfStateVerification(t *testing.T) {
	t.Parallel()
	testPromoteLearnerDuringConfStateVerification(t, true)
}

func testPromoteLearnerDuringConfStateVerification(t *testing.T, cancelDuringVerification bool) {
	t.Helper()

	n := newConfiguredPeersTestNode(t)
	n.logger = logging.Testing()
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		return n.membership.WriteConfChange(entry, session)
	})
	n.fsm = setup.fsm
	n.applier = setup.applier
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelWait()
	ctx, cancel := context.WithCancel(waitCtx)
	defer cancel()
	results := make(chan error, 1)
	go func() { results <- n.PromoteLearner(ctx, 2) }()

	var first *clusterCommand
	select {
	case first = <-n.clusterCommandCh:
	case <-waitCtx.Done():
		t.Fatal("promotion did not reach orchestrate")
	}
	require.NoError(t, first.fn())
	entry, cc := requireCompletePromotion(t, n)
	first.errCh <- nil

	// processReady appends entries before finishReady changes live membership.
	realWAL := n.wal
	prefix, err := realWAL.Entries(1, entry.GetIndex(), ^uint64(0))
	require.NoError(t, err)
	require.NoError(t, realWAL.Append(&raftpb.HardState{Term: new(entry.GetTerm()), Vote: new(uint64(1)), Commit: new(entry.GetIndex())}, []*raftpb.Entry{entry}))
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	blockedWAL := wal.NewMockWAL(gomock.NewController(t))
	blockedWAL.EXPECT().VerifyAppliedConfState(gomock.Any(), entry.GetIndex()).DoAndReturn(func(cs *raftpb.ConfState, index uint64) error {
		close(entered)
		<-release

		return realWAL.VerifyAppliedConfState(cs, index)
	})
	blockedWAL.EXPECT().MembershipIndex().DoAndReturn(realWAL.MembershipIndex)
	blockedWAL.EXPECT().SnapshotMetadata().DoAndReturn(realWAL.SnapshotMetadata)
	blockedWAL.EXPECT().CreateSnapshot(entry.GetIndex(), (*raftpb.ConfState)(nil), nil).DoAndReturn(realWAL.CreateSnapshot)
	n.wal = blockedWAL
	finished := make(chan error, 1)
	go func() {
		finished <- n.finishReady(readyResult{confChanges: []committedConfChange{{index: entry.GetIndex(), change: cc}}}, make(chan struct{}))
	}()
	select {
	case <-entered:
	case <-waitCtx.Done():
		t.Fatal("commit did not reach ConfState verification")
	}

	// The observed ConfChange owns the reservation while ConfState verification
	// is blocked, but emergency admission is free.
	require.False(t, n.confChangeMu.TryReserveOrdinary())
	require.True(t, n.confChangeMu.TryLock())
	n.confChangeMu.Unlock()
	if cancelDuringVerification {
		cancel()
		select {
		case err := <-results:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("canceled promotion waited for blocked ConfState verification")
		}
		require.False(t, n.confChangeMu.TryReserveOrdinary(), "canceling the RPC must keep the reservation")
	}
	close(release)
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-waitCtx.Done():
		t.Fatal("commit did not finish after releasing ConfState verification")
	}
	require.False(t, n.rawNode.Status().Progress[2].IsLearner)

	if !cancelDuringVerification {
		select {
		case err := <-results:
			t.Fatalf("promotion returned before durable local apply: %v", err)
		default:
		}
	}
	// Cancellation changes the caller's outcome, never the committed effect.
	_, err = setup.fsm.ApplyEntries(t.Context(), setup.store, append(prefix, entry)...)
	require.NoError(t, err)
	require.Equal(t, entry.GetIndex(), setup.fsm.LastPersistedIndex())
	if !cancelDuringVerification {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-waitCtx.Done():
			t.Fatal("promotion lost its original commit")
		}
	}
	require.Eventually(t, func() bool {
		if !n.confChangeMu.TryReserveOrdinary() {
			return false
		}
		n.confChangeMu.ReleaseOrdinary()

		return true
	}, time.Second, time.Millisecond, "application must release the reservation")
	_, confState, err := realWAL.InitialState()
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{1, 2}, confState.GetVoters())
	require.Empty(t, confState.GetLearners())
}

// etcd/raft can replace a second ConfChange with a no-op while the previous
// one is still pending. The no-op must not reserve membership indefinitely.
func TestConfChangeRetriesAfterRaftAppendsNoOp(t *testing.T) {
	t.Parallel()

	n := newConfiguredPeersTestNode(t)
	n.logger = logging.Testing()
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		return n.membership.WriteConfChange(entry, session)
	})
	n.fsm = setup.fsm
	n.applier = setup.applier
	n.runDone = make(chan struct{})
	t.Cleanup(func() { close(n.runDone) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Start with an uncorrelated refresh already awaiting apply.
	peer, err := n.promotionContext(2, "")
	require.NoError(t, err)
	first := &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeUpdateNode), NodeId: new(uint64(2))}},
		Context: peer,
	}
	require.NoError(t, n.proposeConfChange(first))
	result := make(chan error, 1)
	go func() {
		result <- n.AddLearner(ctx, 4, "new:7777", "new:8888", []byte("next-instance-id"), nil)
	}()

	dispatch := func() {
		t.Helper()
		select {
		case command := <-n.clusterCommandCh:
			err := command.fn()
			command.errCh <- err
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("addition did not reach the orchestrator")
		}
	}
	dispatch()
	ready := n.rawNode.Ready()
	require.Len(t, ready.Entries, 2)
	require.Equal(t, raftpb.EntryConfChangeV2, ready.Entries[0].GetType())
	require.Equal(t, raftpb.EntryNormal, ready.Entries[1].GetType())
	require.Empty(t, ready.Entries[1].GetData())
	n.observeConfChangeSubmission(ready.Entries)
	firstIndex := ready.Entries[0].GetIndex()
	for {
		require.NoError(t, n.wal.Append(ready.HardState, ready.Entries))
		for _, entry := range ready.CommittedEntries {
			if entry.GetIndex() == firstIndex {
				n.rawNode.ApplyConfChange(first)
			}
		}
		n.rawNode.Advance(ready)
		if !n.rawNode.HasReady() {
			break
		}
		ready = n.rawNode.Ready()
	}
	require.GreaterOrEqual(t, n.rawNode.BasicStatus().Applied, firstIndex)

	dispatch()
	ready = n.rawNode.Ready()
	n.observeConfChangeSubmission(ready.Entries)
	require.Len(t, ready.Entries, 1)
	entry := ready.Entries[0]
	cc, ok, err := membership.UnmarshalConfChangeV2(entry)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, cc.GetChanges(), 1)
	require.Equal(t, raftpb.ConfChangeAddLearnerNode, cc.GetChanges()[0].GetType())
	require.Equal(t, uint64(4), cc.GetChanges()[0].GetNodeId())
	pending, err := n.takePendingConfChange(cc, entry.GetIndex())
	require.NoError(t, err)
	require.NotNil(t, pending)
	appendCommittedTestMembership(t, n, entry)
	prefix, err := n.wal.Entries(1, entry.GetIndex(), ^uint64(0))
	require.NoError(t, err)
	_, err = setup.fsm.ApplyEntries(ctx, setup.store, append(prefix, entry)...)
	require.NoError(t, err)
	pending.future.Resolve(pending.index, nil)
	require.NoError(t, receiveForceRemoveError(t, result))
	require.Equal(t, entry.GetIndex(), n.fsm.LastPersistedIndex())
}
