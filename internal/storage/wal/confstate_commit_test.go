package wal

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	etcdwal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

func TestRestartLoadsAtomicallyCommittedMembership(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		torn   bool
		commit uint64
		voters []uint64
	}{
		{name: "complete", commit: 1, voters: []uint64{1}},
		{name: "torn", torn: true, voters: []uint64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			w := newTestWALAt(t, dir)
			require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
			remove := removedIncarnationEntry(t, 1, 2, []byte("0000000000000002"))
			require.NoError(t, w.Append(hs(1, 1, 0), []*raftpb.Entry{remove}))
			require.Zero(t, w.MembershipIndex(), "appending an uncommitted entry cannot advance coverage")
			retired, err := w.IsRemoved(2, []byte("0000000000000002"))
			require.NoError(t, err)
			require.False(t, retired, "an uncommitted removal must leave admission open")
			require.NoError(t, w.Append(hs(1, 1, 1), nil))
			require.NoError(t, w.Close())

			path := filepath.Join(dir, etcdWalDir, "0000000000000000-0000000000000000.wal")
			start, end := membershipRecordOffsets(t, path)
			if tc.torn {
				require.NoError(t, os.Truncate(path, start+(end-start)/2))
			}

			reopened := newTestWALAt(t, dir)
			state, cs, err := reopened.InitialState()
			require.NoError(t, err)
			require.Equal(t, tc.commit, state.GetCommit())
			require.Equal(t, tc.commit, reopened.MembershipIndex())
			require.Equal(t, tc.voters, cs.GetVoters())
			retired, err = reopened.IsRemoved(2, []byte("0000000000000002"))
			require.NoError(t, err)
			require.Equal(t, !tc.torn, retired, "the fence and the configuration must survive or roll back together")
			entries, err := reopened.Entries(1, 2, 0)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.True(t, proto.Equal(remove, entries[0]), "the entry itself was written before the HardState committing it")
		})
	}
}

func membershipRecordOffsets(t *testing.T, path string) (int64, int64) {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	decoder := etcdwal.NewDecoder(fileutil.NewFileReader(file))
	for {
		start := decoder.LastOffset()
		var record walpb.Record
		require.NoError(t, decoder.Decode(&record))
		if record.GetType() != etcdwal.MembershipType {
			continue
		}
		var membership walmembershippb.MembershipState
		require.NoError(t, proto.Unmarshal(record.GetData(), &membership))
		require.EqualValues(t, 1, membership.GetHardState().GetCommit())
		require.EqualValues(t, 1, membership.GetMembershipIndex())
		require.Equal(t, []uint64{1}, membership.GetConfState().GetVoters())

		return start, decoder.LastOffset()
	}
}

func TestReplacementSnapshotPersistsCommittedMembershipSuffix(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	base := &raftpb.Snapshot{Metadata: snapshotMeta(5, 1, &raftpb.ConfState{Voters: []uint64{1, 2}})}
	removed := removedIncarnationEntry(t, 6, 2, []byte("0000000000000002"))
	later := membershipLogEntry(t, 7, raftpb.ConfChangeAddLearnerNode, 3)
	require.NoError(t, w.ApplySnapshot(base, hs(1, 1, 6), []*raftpb.Entry{removed, later}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(6), state.GetCommit())
	require.Equal(t, uint64(6), reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Empty(t, cs.GetLearners(), "the replacement Ready's uncommitted suffix cannot change membership")
	retired, err := reopened.IsRemoved(2, []byte("0000000000000002"))
	require.NoError(t, err)
	require.True(t, retired)
	entries, err := reopened.Entries(6, 8, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestMembershipReconstructionSurvivesSegmentRotationAndLaterCommit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	remove := removedIncarnationEntry(t, 1, 2, []byte("0000000000000002"))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{remove}))
	require.NoError(t, w.Append(hs(1, 1, 2), []*raftpb.Entry{ent(2, 1, make([]byte, etcdwal.SegmentSizeBytes))}))
	require.Greater(t, countWALFiles(t, w.etcdWalDir), 1)
	require.NoError(t, w.Append(hs(1, 1, 3), []*raftpb.Entry{ent(3, 1, nil)}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(3), state.GetCommit())
	require.Equal(t, uint64(1), reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	retired, err := reopened.IsRemoved(2, []byte("0000000000000002"))
	require.NoError(t, err)
	require.True(t, retired, "the rotated membership header must retain historical removals")
}

func removedIncarnationEntry(t *testing.T, index, id uint64, instanceID []byte) *raftpb.Entry {
	t.Helper()
	ctx, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{InstanceID: instanceID})
	require.NoError(t, err)
	data, err := proto.Marshal(&raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeRemoveNode), NodeId: new(id)}},
		Context: ctx,
	})
	require.NoError(t, err)

	return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryConfChangeV2), Data: data}
}

func TestCommittedMembershipIncludesEarlierForcedRemoval(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	add := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{add}))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}}, nil))
	learner := membershipLogEntry(t, 2, raftpb.ConfChangeAddLearnerNode, 3)
	require.NoError(t, w.Append(hs(1, 1, 2), []*raftpb.Entry{learner}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(2), state.GetCommit())
	require.Equal(t, uint64(2), reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Equal(t, []uint64{3}, cs.GetLearners())
}

func TestForcedMembershipSupersedesOrdinaryCommitAtSameIndex(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	add := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{add}))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}}, nil))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.EqualValues(t, 1, state.GetCommit())
	require.EqualValues(t, 1, reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
}

func TestForcedRemovalConfirmationSurvivesWALRecovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	before := &raftpb.ConfState{Voters: []uint64{1, 2}}
	after := &raftpb.ConfState{Voters: []uint64{1}}
	identity := []byte("0000000000000002")
	require.NoError(t, w.CreateSnapshot(0, before, nil))
	require.NoError(t, w.PersistForcedConfState(after, &raftcmdpb.RemovedMemberEntry{
		NodeId: 2, InstanceId: identity, Reason: "force", RemovedAt: 123,
	}))
	require.NoError(t, w.Close())
	w = newTestWALAt(t, dir)
	require.Len(t, w.PendingForcedRemovals(), 1)
	require.Equal(t, identity, w.PendingForcedRemovals()[0].GetInstanceId())

	confirmation := removedIncarnationEntry(t, 1, 2, identity)
	require.NoError(t, w.Append(hs(1, 1, 0), []*raftpb.Entry{confirmation}))
	require.Len(t, w.PendingForcedRemovals(), 1, "an uncommitted confirmation still fences reuse")
	require.NoError(t, w.Append(hs(1, 1, 1), nil))
	require.Empty(t, w.PendingForcedRemovals())
	require.NoError(t, w.Close())
	w = newTestWALAt(t, dir)
	require.Empty(t, w.PendingForcedRemovals())
	require.Len(t, w.removedMembers.records, 1)
	require.EqualValues(t, 123, w.removedMembers.records[0].GetRemovedAt(), "the original force metadata survives confirmation")
	retired, err := w.IsRemoved(2, identity)
	require.NoError(t, err)
	require.True(t, retired)

	// A donor may have captured the force operation before it was confirmed.
	// Installing that snapshot cannot make the receiver retry the removal.
	data, err := etcdwal.EncodeSnapshotRoutes(&walmembershippb.SnapshotRoutes{
		RemovedMembers: []*raftcmdpb.RemovedMemberEntry{{NodeId: 2, InstanceId: identity, Reason: "force"}},
	})
	require.NoError(t, err)
	require.NoError(t, w.ApplySnapshot(&raftpb.Snapshot{
		Metadata: snapshotMeta(2, 1, after),
		Data:     data,
	}, nil, nil))
	require.Empty(t, w.PendingForcedRemovals())
	require.NoError(t, w.Close())
	w = newTestWALAt(t, dir)
	require.Empty(t, w.PendingForcedRemovals())
	retired, err = w.IsRemoved(2, identity)
	require.NoError(t, err)
	require.True(t, retired)
}

func TestTornForcedMembershipLeavesCommitAndConfigurationIntact(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	require.NoError(t, w.Append(hs(3, 1, 1), []*raftpb.Entry{ent(1, 3, nil), ent(2, 3, nil)}))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}},
		&raftcmdpb.RemovedMemberEntry{NodeId: 2, InstanceId: []byte("0000000000000002"), Reason: "force"}))
	require.NoError(t, w.Close())

	path := filepath.Join(w.etcdWalDir, "0000000000000000-0000000000000000.wal")
	start, end := localMembershipRecordOffsets(t, path)
	require.NoError(t, os.Truncate(path, start+(end-start)/2))

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.True(t, proto.Equal(hs(3, 1, 1), state))
	require.Equal(t, []uint64{1, 2}, cs.GetVoters())
	require.Zero(t, reopened.MembershipIndex())
	retired, err := reopened.IsRemoved(2, []byte("0000000000000002"))
	require.NoError(t, err)
	require.False(t, retired, "a torn forced record cannot fence the still-configured incarnation")
}

func TestForcedMembershipIsCarriedAcrossRotationAndCoveredBeforePurge(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{ent(1, 1, nil)}))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}},
		&raftcmdpb.RemovedMemberEntry{NodeId: 2, InstanceId: []byte("0000000000000002"), Reason: "force"}))
	payload := make([]byte, etcdwal.SegmentSizeBytes)
	for index := uint64(2); index <= 4; index++ {
		require.NoError(t, w.Append(hs(1, 1, index), []*raftpb.Entry{ent(index, 1, payload)}))
	}
	lastSegment := filepath.Join(w.etcdWalDir, "0000000000000003-0000000000000005.wal")
	localMembershipRecordOffsets(t, lastSegment)
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir, withPurgeInterval(100*time.Millisecond))
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.True(t, proto.Equal(hs(1, 1, 4), state))
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Zero(t, reopened.MembershipIndex())
	require.NoError(t, reopened.CreateSnapshot(4, nil, nil))
	require.NoError(t, reopened.Compact(4))
	firstSegment := filepath.Join(w.etcdWalDir, "0000000000000000-0000000000000000.wal")
	require.Eventually(t, func() bool {
		_, err := os.Stat(firstSegment)

		return os.IsNotExist(err)
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, reopened.Close())

	afterPurge := newTestWALAt(t, dir)
	state, cs, err = afterPurge.InitialState()
	require.NoError(t, err)
	require.True(t, proto.Equal(hs(1, 1, 4), state))
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.EqualValues(t, 4, afterPurge.MembershipIndex())
	require.Nil(t, afterPurge.wal.RecoveredMembership(), "snapshot now contains the forced removal")
	retired, err := afterPurge.IsRemoved(2, []byte("0000000000000002"))
	require.NoError(t, err)
	require.True(t, retired, "the WAL snapshot covers the retirement after its original segment is purged")
}

func localMembershipRecordOffsets(t *testing.T, path string) (int64, int64) {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	decoder := etcdwal.NewDecoder(fileutil.NewFileReader(file))
	for {
		start := decoder.LastOffset()
		var record walpb.Record
		require.NoError(t, decoder.Decode(&record))
		if record.GetType() == etcdwal.CrcType {
			decoder.UpdateCRC(record.GetCrc())
		}
		if record.GetType() != etcdwal.MembershipType {
			continue
		}
		var membership walmembershippb.MembershipState
		require.NoError(t, proto.Unmarshal(record.GetData(), &membership))
		require.Nil(t, membership.GetHardState())
		require.Zero(t, membership.GetMembershipIndex())
		require.Equal(t, []uint64{1}, membership.GetConfState().GetVoters())

		return start, decoder.LastOffset()
	}
}

func TestMembershipReconstructionAfterCompactedSegmentsArePurged(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir, withPurgeInterval(100*time.Millisecond))
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	remove := removedIncarnationEntry(t, 1, 2, []byte("0000000000000002"))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{remove}))
	payload := make([]byte, etcdwal.SegmentSizeBytes/2)
	const snapshotIndex uint64 = 10
	for index := uint64(2); index <= snapshotIndex; index++ {
		require.NoError(t, w.Append(hs(1, 1, index), []*raftpb.Entry{ent(index, 1, payload)}))
	}
	require.GreaterOrEqual(t, countWALFiles(t, w.etcdWalDir), 3)
	require.NoError(t, w.CreateSnapshot(snapshotIndex, nil, nil))
	require.NoError(t, w.Compact(snapshotIndex))
	learner := membershipLogEntry(t, snapshotIndex+1, raftpb.ConfChangeAddLearnerNode, 3)
	require.NoError(t, w.Append(hs(1, 1, snapshotIndex+1), []*raftpb.Entry{learner}))
	firstSegment := filepath.Join(w.etcdWalDir, "0000000000000000-0000000000000000.wal")
	require.Eventually(t, func() bool {
		_, err := os.Stat(firstSegment)

		return os.IsNotExist(err)
	}, 10*time.Second, 100*time.Millisecond, "purge the WAL segment containing the original removal")
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	state, cs, err := reopened.InitialState()
	require.NoError(t, err)
	require.Equal(t, snapshotIndex+1, state.GetCommit())
	require.Equal(t, snapshotIndex+1, reopened.MembershipIndex())
	require.Equal(t, []uint64{1}, cs.GetVoters())
	require.Equal(t, []uint64{3}, cs.GetLearners())
}

func TestMembershipReconstructionRejectsMissingCommittedSuffix(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	remove := removedIncarnationEntry(t, 1, 2, []byte("0000000000000002"))
	require.NoError(t, w.wal.Save(hs(1, 1, 2), []*raftpb.Entry{remove}))
	require.NoError(t, w.Close())

	_, err := New(dir, w.logger, w.meter)
	require.ErrorContains(t, err, "WAL suffix does not reach durable commit 2")
}
