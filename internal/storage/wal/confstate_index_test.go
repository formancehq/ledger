package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestForceCheckpointRetainsCoverageWithoutSnapshotFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := New(dir, logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	entry := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{entry}))
	require.NoError(t, w.VerifyAppliedConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, 1))
	require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}))
	require.NoError(t, w.Close())
	require.NoError(t, os.Remove(filepath.Join(dir, snapDir, snapFileName(0, 0))))

	reopened := newTestWALAt(t, dir)
	index := reopened.MembershipIndex()
	require.Equal(t, uint64(1), index)
	_, saved, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, saved.GetVoters())
	_, err = reopened.SnapshotForRaft()
	require.ErrorIs(t, err, raft.ErrSnapshotTemporarilyUnavailable)
	snapshot, err := reopened.Snapshot()
	require.NoError(t, err)
	require.Empty(t, snapshot.ProtoReflect().GetUnknown(), "the local cursor must stay off the wire")
	require.NoError(t, reopened.CreateSnapshot(1, nil, nil))
	snapshot, err = reopened.SnapshotForRaft()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.GetMetadata().GetIndex())
	require.Equal(t, []uint64{1}, snapshot.GetMetadata().GetConfState().GetVoters())
	require.NoFileExists(t, filepath.Join(dir, etcdWalDir, membershipCheckpointDir, snapFileName(0, 0)))
}

func membershipLogEntry(t *testing.T, index uint64, kind raftpb.ConfChangeType, id uint64) *raftpb.Entry {
	t.Helper()
	payload, err := proto.Marshal(&raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{{Type: new(kind), NodeId: new(id)}}})
	require.NoError(t, err)

	return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryConfChangeV2), Data: payload}
}

func TestMembershipCheckpointFailureKeepsOldConfiguration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	entry := ent(1, 1, nil)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{entry}))
	name := snapFileName(0, 0)
	staging := filepath.Join(dir, etcdWalDir, membershipCheckpointDir, name+".tmp")
	require.NoError(t, os.MkdirAll(staging, 0700))

	err := w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}})
	require.ErrorContains(t, err, "creating temp membership checkpoint")
	raw, err := w.snapshotter.Load()
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, raw.GetMetadata().GetConfState().GetVoters(),
		"the standard snapshot must retain the configuration at its index")
	require.NoError(t, w.Close())
	require.NoError(t, os.Remove(staging))

	restarted := newTestWALAt(t, dir)
	state, cs, err := restarted.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(1), state.GetCommit())
	require.Equal(t, []uint64{1, 2}, cs.GetVoters(), "restart must use the configuration and index from the same checkpoint")
	index := restarted.MembershipIndex()
	require.Zero(t, index, "a failed force removal does not advance coverage")
}

func TestMissingRequiredMembershipCheckpointFailsClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}))
	require.NoError(t, w.Close())
	require.NoError(t, os.RemoveAll(filepath.Join(dir, etcdWalDir, membershipCheckpointDir)))

	_, err := New(dir, w.logger, w.meter)
	require.ErrorContains(t, err, "reading membership checkpoint")
}

func TestForceCheckpointPreservesEmptyConfState(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	_, saved, err := reopened.InitialState()
	require.NoError(t, err)
	require.NotNil(t, saved)
	require.True(t, proto.Equal(raftpb.EnsureConfState(&raftpb.ConfState{}), saved))
}

func TestOrdinaryMembershipUsesWALRecordUntilSnapshotCatchesUp(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	entry := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{entry}))
	require.NoError(t, w.VerifyAppliedConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, 1))
	_, err := w.SnapshotForRaft()
	require.ErrorIs(t, err, raft.ErrSnapshotTemporarilyUnavailable)
	require.NoDirExists(t, filepath.Join(dir, etcdWalDir, membershipCheckpointDir))
	require.NoFileExists(t, filepath.Join(dir, etcdWalDir, membershipCheckpointMarker))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	index := reopened.MembershipIndex()
	require.Equal(t, uint64(1), index)
	entries, err := reopened.Entries(1, 2, 0)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.True(t, proto.Equal(entry, entries[0]))
	require.NoError(t, reopened.VerifyAppliedConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, 1))
	require.NoError(t, reopened.CreateSnapshot(1, nil, nil))
	snapshot, err := reopened.SnapshotForRaft()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.GetMetadata().GetIndex())
	require.Equal(t, []uint64{1, 2}, snapshot.GetMetadata().GetConfState().GetVoters())
	require.NoDirExists(t, filepath.Join(dir, etcdWalDir, membershipCheckpointDir))
	require.NoFileExists(t, filepath.Join(dir, etcdWalDir, membershipCheckpointMarker))
}

func TestSnapshotAheadOfCommitKeepsPreviousForceCheckpoint(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{ent(1, 1, nil), ent(2, 1, nil)}))
	require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}))
	require.ErrorIs(t, w.CreateSnapshot(2, nil, nil), raft.ErrSnapshotTemporarilyUnavailable)
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	_, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, cs.GetVoters())
}

func TestRestartCompletesFirstForceCheckpointPublication(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	markerTemp := filepath.Join(dir, etcdWalDir, membershipCheckpointMarker+".tmp")
	require.NoError(t, os.Mkdir(markerTemp, 0700))
	require.ErrorContains(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}),
		"creating temp membership checkpoint marker")
	require.NoError(t, w.Close())
	require.NoError(t, os.Remove(markerTemp))

	reopened := newTestWALAt(t, dir)
	_, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.NoError(t, reopened.Close())
	require.NoError(t, os.RemoveAll(filepath.Join(dir, etcdWalDir, membershipCheckpointDir)))
	_, err = New(dir, w.logger, w.meter)
	require.ErrorContains(t, err, "reading membership checkpoint")
}
