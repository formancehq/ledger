package node

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func confChangeEntry(t *testing.T, index uint64, changeType raftpb.ConfChangeType, nodeID uint64) *raftpb.Entry {
	t.Helper()

	data, err := proto.Marshal(&raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(changeType), NodeId: new(nodeID)}},
	})
	require.NoError(t, err)

	return &raftpb.Entry{
		Term:  proto.Uint64(1),
		Index: new(index),
		Type:  new(raftpb.EntryConfChangeV2),
		Data:  data,
	}
}

func normalEntry(index uint64) *raftpb.Entry {
	return &raftpb.Entry{Term: proto.Uint64(1), Index: new(index), Type: new(raftpb.EntryNormal)}
}

func TestCheckForceRemoveConflict(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		changeType raftpb.ConfChangeType
		nodeID     uint64
		conflict   bool
	}{
		{name: "promotion of target", changeType: raftpb.ConfChangeAddNode, nodeID: 3, conflict: true},
		{name: "learner addition of target", changeType: raftpb.ConfChangeAddLearnerNode, nodeID: 3, conflict: true},
		// A refresh leaves the Raft configuration unchanged, and refusing one
		// targeting a voter the quorum depends on would block recovery forever.
		{name: "identity refresh of target", changeType: raftpb.ConfChangeUpdateNode, nodeID: 3},
		// Raft ignores removing an absent member and the tombstone key is the
		// same identity, so a late consensus removal cannot re-add the node.
		{name: "removal of target", changeType: raftpb.ConfChangeRemoveNode, nodeID: 3},
		{name: "promotion of another node", changeType: raftpb.ConfChangeAddNode, nodeID: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := checkForceRemoveConflict([]*raftpb.Entry{
				normalEntry(5),
				confChangeEntry(t, 6, tc.changeType, tc.nodeID),
			}, 3)
			if !tc.conflict {
				require.NoError(t, err)

				return
			}
			require.ErrorIs(t, err, ErrForceRemovePendingConfChange)
			require.ErrorContains(t, err, tc.changeType.String()+" of node 3 at log index 6")
		})
	}
}

func TestForceRemoveConflictScansUnappliedLogTail(t *testing.T) {
	t.Parallel()

	newNode := func(t *testing.T, entries ...*raftpb.Entry) *Node {
		t.Helper()

		setup := newTestApplierSetup(t)
		if len(entries) > 0 {
			require.NoError(t, setup.wal.Append(nil, entries))
		}

		return &Node{wal: setup.wal}
	}

	t.Run("unapplied WAL entry", func(t *testing.T) {
		t.Parallel()

		n := newNode(t, normalEntry(1), confChangeEntry(t, 2, raftpb.ConfChangeAddNode, 3), normalEntry(3))
		n.lastRaftApplied.Store(1)
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, &forceRemoveScan{}), ErrForceRemovePendingConfChange)
	})

	t.Run("applied WAL entry", func(t *testing.T) {
		t.Parallel()

		// The promotion already applied: node 3 is a voter that force removal
		// may remove, and nothing in the log can re-add it.
		n := newNode(t, normalEntry(1), confChangeEntry(t, 2, raftpb.ConfChangeAddNode, 3), normalEntry(3))
		n.lastRaftApplied.Store(2)
		require.NoError(t, n.forceRemoveConflict(3, 1, &forceRemoveScan{}))
	})

	t.Run("entry of the Ready being persisted", func(t *testing.T) {
		t.Parallel()

		n := newNode(t, normalEntry(1))
		n.lastRaftApplied.Store(1)
		n.readyEntriesInFlight = []*raftpb.Entry{confChangeEntry(t, 2, raftpb.ConfChangeAddNode, 3)}
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, &forceRemoveScan{}), ErrForceRemovePendingConfChange)
	})

	t.Run("ConfChange not yet in a Ready", func(t *testing.T) {
		t.Parallel()

		n := newNode(t, normalEntry(1))
		n.confChangeAwaitingReady = true
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, &forceRemoveScan{}), errForceRemoveLogUnsettled)
	})

	// Each pass reads a bounded part of the tail, resumes where the previous
	// pass stopped, and finds a conflict beyond the first budget.
	t.Run("bounded passes resume the scan", func(t *testing.T) {
		t.Parallel()

		n := newNode(t, normalEntry(1), normalEntry(2), normalEntry(3), normalEntry(4),
			confChangeEntry(t, 5, raftpb.ConfChangeAddLearnerNode, 3))
		scan := &forceRemoveScan{batches: 2, batchBytes: 1}

		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), errForceRemoveScanIncomplete)
		require.EqualValues(t, 3, scan.next)
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), errForceRemoveScanIncomplete)
		require.EqualValues(t, 5, scan.next)
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), ErrForceRemovePendingConfChange)
	})

	// The in-flight Ready shares the per-pass budget with the WAL reads: a
	// large Ready spreads over several passes, each checking at most the
	// budgeted entries, and the cursor skips Ready entries the WAL already
	// returned.
	t.Run("bounded passes cover the in-flight Ready", func(t *testing.T) {
		t.Parallel()

		n := newNode(t, normalEntry(1), normalEntry(2))
		inFlight := []*raftpb.Entry{normalEntry(2)}
		for index := uint64(3); index <= 10; index++ {
			inFlight = append(inFlight, normalEntry(index))
		}
		inFlight = append(inFlight, confChangeEntry(t, 11, raftpb.ConfChangeAddLearnerNode, 3))
		n.readyEntriesInFlight = inFlight
		scan := &forceRemoveScan{batches: 2, batchEntries: 2}

		// Pass 1: one WAL batch (1-2), then Ready entries 3-4.
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), errForceRemoveScanIncomplete)
		require.EqualValues(t, 5, scan.next)
		// Pass 2 checks Ready entries 5-6 and 7-8; pass 3 checks 9-10, then
		// finds the conflict at 11.
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), errForceRemoveScanIncomplete)
		require.EqualValues(t, 9, scan.next)
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), ErrForceRemovePendingConfChange)

		// Without the conflict, the pass that reaches the end succeeds and
		// moves the cursor past the Ready.
		n.readyEntriesInFlight = inFlight[:len(inFlight)-1]
		scan = &forceRemoveScan{batches: 8, batchEntries: 2}
		require.NoError(t, n.forceRemoveConflict(3, 1, scan))
		require.EqualValues(t, 11, scan.next)
	})

	t.Run("in-flight Ready batches are bounded by bytes", func(t *testing.T) {
		t.Parallel()

		n := newNode(t)
		large := func(index uint64) *raftpb.Entry {
			entry := normalEntry(index)
			entry.Data = make([]byte, 8)

			return entry
		}
		n.readyEntriesInFlight = []*raftpb.Entry{large(1), large(2), large(3), confChangeEntry(t, 4, raftpb.ConfChangeAddNode, 3)}
		scan := &forceRemoveScan{batches: 1, batchBytes: 10}

		// Each batch holds one 8-byte entry; an entry larger than the budget
		// still forms a batch of its own.
		for want := uint64(2); want <= 4; want++ {
			require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), errForceRemoveScanIncomplete)
			require.Equal(t, want, scan.next)
		}
		require.ErrorIs(t, n.forceRemoveConflict(3, 1, scan), ErrForceRemovePendingConfChange)
	})

	// A term change can replace entries the earlier passes checked, so the
	// scan restarts from the applied index.
	t.Run("term change restarts the scan", func(t *testing.T) {
		t.Parallel()

		n := newNode(t, normalEntry(1), confChangeEntry(t, 2, raftpb.ConfChangeAddNode, 3), normalEntry(3))
		scan := &forceRemoveScan{term: 1, next: 4}
		require.NoError(t, n.forceRemoveConflict(3, 1, scan), "entries below next were already checked in this term")

		scan = &forceRemoveScan{term: 1, next: 4}
		require.ErrorIs(t, n.forceRemoveConflict(3, 2, scan), ErrForceRemovePendingConfChange)
	})
}
