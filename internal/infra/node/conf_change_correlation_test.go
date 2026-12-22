package node

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
)

func TestCompleteCommittedConfChangeRequiresDurableLocalApplyWithoutHook(t *testing.T) {
	t.Parallel()

	setup := newTestApplierSetup(t)
	n := &Node{fsm: setup.fsm, wal: setup.wal, applier: setup.applier}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, n.completeCommittedConfChange(cancelled, 1, nil), context.Canceled,
		"commit and WAL ConfState persistence alone must not produce success")

	entry, _ := makeCreateLedgerEntry(t, 1, "membership-success-boundary")
	setup.applyEntry(t, context.Background(), entry)
	require.NoError(t, setup.wal.Append(&raftpb.HardState{
		Term: new(uint64(1)), Commit: new(uint64(1)),
	}, []*raftpb.Entry{entry}))

	require.NoError(t, n.completeCommittedConfChange(context.Background(), 1, nil),
		"success is allowed once the correlated index is durable locally")
}

func appendCommittedTestMembership(t *testing.T, n *Node, entry *raftpb.Entry) {
	t.Helper()
	require.NoError(t, n.wal.Append(&raftpb.HardState{
		Term: entry.Term, Vote: new(uint64(1)), Commit: entry.Index,
	}, []*raftpb.Entry{entry}))
}

func correlatedConfChange(t *testing.T, proposalID string, nodeID uint64, changeType raftpb.ConfChangeType) *raftpb.ConfChangeV2 {
	t.Helper()

	ccCtx, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{
		ProposalID: proposalID,
	})
	require.NoError(t, err)

	return &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{
			Type:   new(changeType),
			NodeId: new(nodeID),
		}},
		Context: ccCtx,
	}
}

func TestTakePendingConfChangeUsesProposalIDAndChangeType(t *testing.T) {
	t.Parallel()

	n := &Node{}
	future := futures.New[uint64]()
	pending := &pendingConfChange{
		nodeID:        3,
		expectedTypes: []raftpb.ConfChangeType{raftpb.ConfChangeRemoveNode},
		future:        future,
	}
	n.pendingConfChanges.Store("new-removal", pending)

	staleRemoval := correlatedConfChange(t, "stale-removal", 3, raftpb.ConfChangeRemoveNode)
	resolved, err := n.takePendingConfChange(staleRemoval, 41)
	require.NoError(t, err)
	require.Nil(t, resolved, "an older proposal must not resolve a newer waiter for the same node")

	stillPending, ok := n.pendingConfChanges.Load("new-removal")
	require.True(t, ok)
	require.Same(t, pending, stillPending)

	matchingRemoval := correlatedConfChange(t, "new-removal", 3, raftpb.ConfChangeRemoveNode)
	resolved, err = n.takePendingConfChange(matchingRemoval, 42)
	require.NoError(t, err)
	require.NotNil(t, resolved)
	require.Same(t, future, resolved.future)
	require.Equal(t, uint64(42), resolved.index)

	_, ok = n.pendingConfChanges.Load("new-removal")
	require.False(t, ok)
}

func TestTakePendingConfChangeRejectsMismatchedChange(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		nodeID     uint64
		changeType raftpb.ConfChangeType
	}{
		"node ID": {
			nodeID:     4,
			changeType: raftpb.ConfChangeRemoveNode,
		},
		"change type": {
			nodeID:     3,
			changeType: raftpb.ConfChangeAddNode,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := &Node{}
			pending := &pendingConfChange{
				nodeID:        3,
				expectedTypes: []raftpb.ConfChangeType{raftpb.ConfChangeRemoveNode},
				future:        futures.New[uint64](),
			}
			n.pendingConfChanges.Store("remove-7", pending)

			wrongChange := correlatedConfChange(t, "remove-7", test.nodeID, test.changeType)
			resolved, err := n.takePendingConfChange(wrongChange, 42)
			require.Nil(t, resolved)
			require.ErrorContains(t, err, "unexpected change")

			stillPending, ok := n.pendingConfChanges.Load("remove-7")
			require.True(t, ok)
			require.Same(t, pending, stillPending)
		})
	}
}

func TestTakePendingConfChangeRejectsCorrelatedBatch(t *testing.T) {
	t.Parallel()

	cc := correlatedConfChange(t, "batched-change", 3, raftpb.ConfChangeRemoveNode)
	secondNodeID := uint64(4)
	cc.Changes = append(cc.Changes, &raftpb.ConfChangeSingle{
		Type:   new(raftpb.ConfChangeAddNode),
		NodeId: &secondNodeID,
	})

	resolved, err := (&Node{}).takePendingConfChange(cc, 42)
	require.Nil(t, resolved)
	require.ErrorContains(t, err, "must contain exactly one")
}

func TestTakePendingConfChangeIgnoresUncorrelatedChange(t *testing.T) {
	t.Parallel()

	resolved, err := (&Node{}).takePendingConfChange(&raftpb.ConfChangeV2{}, 42)
	require.NoError(t, err)
	require.Nil(t, resolved)
}

func TestTakePendingConfChangeRejectsMalformedContext(t *testing.T) {
	t.Parallel()

	resolved, err := (&Node{}).takePendingConfChange(&raftpb.ConfChangeV2{
		Context: []byte("not-json"),
	}, 42)
	require.Nil(t, resolved)
	require.ErrorContains(t, err, "decoding ConfChange proposal ID")
}
