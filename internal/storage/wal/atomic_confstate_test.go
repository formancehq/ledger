package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	etcdwal "go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestCommittedMembershipSharesHardStateRecord(t *testing.T) {
	t.Parallel()
	for _, torn := range []bool{false, true} {
		name := "complete"
		if torn {
			name = "torn"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			w, err := New(dir, logging.Testing(), noop.Meter{})
			require.NoError(t, err)
			require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
			entry := membershipLogEntry(t, 1, raftpb.ConfChangeRemoveNode, 2)
			require.NoError(t, w.AppendCommitted(hs(1, 1, 0), []*raftpb.Entry{entry}))
			require.False(t, w.HasPendingConfState(), "an uncommitted entry cannot change membership")
			require.NoError(t, w.AppendCommitted(hs(1, 1, 1), nil))
			require.True(t, w.HasPendingConfState())
			snap, err := w.Snapshot()
			require.NoError(t, err)
			require.Equal(t, []uint64{1, 2}, snap.GetMetadata().GetConfState().GetVoters(),
				"Raft must not send the new configuration before applying it")
			require.NoError(t, w.UpdateSnapshotConfStateAt(&raftpb.ConfState{Voters: []uint64{1}}, 1))
			require.False(t, w.HasPendingConfState())
			snap, err = w.Snapshot()
			require.NoError(t, err)
			require.Equal(t, []uint64{1}, snap.GetMetadata().GetConfState().GetVoters())
			require.Empty(t, snap.ProtoReflect().GetUnknown())
			file, err := w.snapshotter.Load()
			require.NoError(t, err)
			require.Equal(t, []uint64{1, 2}, file.GetMetadata().GetConfState().GetVoters(),
				"ordinary membership apply must not rewrite the snapshot file")
			require.NoError(t, w.Close())

			records, err := etcdwal.ValidSnapshotEntries(zap.NewNop(), filepath.Join(dir, etcdWalDir))
			require.NoError(t, err)
			for _, record := range records {
				require.NotEqual(t, []uint64{1}, record.GetConfState().GetVoters(),
					"membership must live in HardState rather than a second WAL snapshot record")
			}
			if torn {
				tearCommittedMembershipRecord(t, dir)
			}
			reopened := newTestWALAt(t, dir)
			state, cs, err := reopened.InitialState()
			require.NoError(t, err)
			require.Empty(t, state.ProtoReflect().GetUnknown())
			if torn {
				require.Zero(t, state.GetCommit())
				require.Equal(t, []uint64{1, 2}, cs.GetVoters())
				entries, err := reopened.Entries(1, 2, 0)
				require.NoError(t, err)
				require.Equal(t, raftpb.EntryConfChangeV2, entries[0].GetType(),
					"the proposal remains in the WAL without its commit")
			} else {
				require.Equal(t, uint64(1), state.GetCommit())
				require.Equal(t, []uint64{1}, cs.GetVoters())
			}
		})
	}
}

func tearCommittedMembershipRecord(t *testing.T, dir string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, etcdWalDir, "*.wal"))
	require.NoError(t, err)
	require.Len(t, paths, 1)
	f, err := os.Open(paths[0])
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()

	decoder := etcdwal.NewDecoder(fileutil.NewFileReader(f))
	for {
		start := decoder.LastOffset()
		var record walpb.Record
		require.NoError(t, decoder.Decode(&record))
		if record.GetType() != etcdwal.StateType {
			continue
		}
		state := etcdwal.MustUnmarshalState(record.GetData())
		if state.GetCommit() != 1 {
			continue
		}
		membership, err := takeCommittedMembership(state)
		require.NoError(t, err)
		require.NotNil(t, membership)
		require.Equal(t, []uint64{1}, membership.state.GetVoters())
		require.NoError(t, os.Truncate(paths[0], start+(decoder.LastOffset()-start)/2))

		return
	}
}

func TestAtomicConfStateSurvivesRotationAndForcedRemoval(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := New(dir, logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	add := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.AppendCommitted(hs(1, 1, 1), []*raftpb.Entry{add}))
	require.NoError(t, w.UpdateSnapshotConfStateAt(&raftpb.ConfState{Voters: []uint64{1, 2}}, 1))
	require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}))

	// A later state record and a segment header must carry the forced removal
	// at the same membership index, even though neither contains a ConfChange.
	entry := ent(2, 1, make([]byte, etcdwal.SegmentSizeBytes))
	require.NoError(t, w.AppendCommitted(hs(1, 1, 2), []*raftpb.Entry{entry}))
	require.Greater(t, countWALFiles(t, filepath.Join(dir, etcdWalDir)), 1)
	require.NoError(t, w.Close())
	require.NoError(t, os.Remove(filepath.Join(dir, snapDir, snapFileName(0, 0))))

	reopened := newTestWALAt(t, dir)
	require.NoError(t, reopened.RecoverConfState())
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(2), state.GetCommit())
	require.Equal(t, []uint64{1}, cs.GetVoters(), "the forced removal must survive replay of the logged addition")
	require.Equal(t, uint64(1), *reopened.confStateIndex)
}

func TestSnapshotReplacementCommitsMembershipFromSameReady(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := New(dir, logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	base := &raftpb.Snapshot{Metadata: snapshotMeta(5, 1, &raftpb.ConfState{Voters: []uint64{1, 2}})}
	removed := membershipLogEntry(t, 6, raftpb.ConfChangeRemoveNode, 2)
	later := membershipLogEntry(t, 7, raftpb.ConfChangeAddLearnerNode, 3)
	require.NoError(t, w.ApplySnapshot(base, hs(1, 1, 6), []*raftpb.Entry{removed, later}))
	require.True(t, w.HasPendingConfState())
	require.ErrorContains(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}),
		"before committed membership applies")
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(6), state.GetCommit())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Empty(t, cs.GetLearners())
	require.Equal(t, uint64(6), *reopened.confStateIndex)
}
