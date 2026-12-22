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

func TestForcedMembershipRetainsCoverageWithoutSnapshotFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := New(dir, logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	entry := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{entry}))
	require.NoError(t, w.VerifyAppliedConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, 1))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}}, nil))
	require.NoError(t, w.Close())
	require.NoError(t, os.Remove(filepath.Join(dir, snapDir, snapFileName(0, 0))))

	reopened := newTestWALAt(t, dir)
	index := reopened.MembershipIndex()
	require.Equal(t, uint64(1), index)
	_, saved, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, saved.GetVoters())
	_, err = reopened.Snapshot()
	require.ErrorIs(t, err, raft.ErrSnapshotTemporarilyUnavailable)
	require.Zero(t, reopened.SnapshotMetadata().GetIndex())
	require.NoError(t, reopened.CreateSnapshot(1, nil, nil))
	snapshot, err := reopened.Snapshot()
	require.Empty(t, snapshot.ProtoReflect().GetUnknown(), "the local cursor must stay off the wire")
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.GetMetadata().GetIndex())
	require.Equal(t, []uint64{1}, snapshot.GetMetadata().GetConfState().GetVoters())
}

func membershipLogEntry(t *testing.T, index uint64, kind raftpb.ConfChangeType, id uint64) *raftpb.Entry {
	t.Helper()
	payload, err := proto.Marshal(&raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{{Type: new(kind), NodeId: new(id)}}})
	require.NoError(t, err)

	return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryConfChangeV2), Data: payload}
}

func TestForcedMembershipWriteFailureKeepsOldConfiguration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{ent(1, 1, nil)}))
	require.NoError(t, w.Close())
	err := w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}}, nil)
	require.ErrorContains(t, err, "closed WAL")

	restarted := newTestWALAt(t, dir)
	state, cs, err := restarted.InitialState()
	require.NoError(t, err)
	require.EqualValues(t, 1, state.GetCommit())
	require.Equal(t, []uint64{1, 2}, cs.GetVoters())
	require.Zero(t, restarted.MembershipIndex())
}

func TestForcedMembershipPreservesEmptyConfState(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{}, nil))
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
	before, err := w.Snapshot()
	require.NoError(t, err)
	require.Zero(t, before.GetMetadata().GetIndex())
	require.Equal(t, []uint64{1}, before.GetMetadata().GetConfState().GetVoters())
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
	snapshot, err := reopened.Snapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.GetMetadata().GetIndex())
	require.Equal(t, []uint64{1, 2}, snapshot.GetMetadata().GetConfState().GetVoters())
}

func TestSnapshotAheadOfCommitKeepsPreviousForcedMembership(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{ent(1, 1, nil), ent(2, 1, nil)}))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}}, nil))
	require.ErrorIs(t, w.CreateSnapshot(2, nil, nil), raft.ErrSnapshotTemporarilyUnavailable)
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	_, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, cs.GetVoters())
}
