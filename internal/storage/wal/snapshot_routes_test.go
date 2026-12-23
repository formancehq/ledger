package wal

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	etcdwal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

func TestReceivedSnapshotRestoresRoutesAndAppliesCommittedSuffix(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		commit uint64
		want   string
	}{
		{name: "snapshot routes only", commit: 5, want: "old:7000"},
		{name: "committed route refresh", commit: 6, want: "new:7000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			w := newTestWALAt(t, dir)
			require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
			original := &raftcmdpb.PeerAddress{NodeId: 2, RaftAddress: "old:7000", ServiceAddress: "old:8000", InstanceId: []byte("0000000000000002")}
			data, err := etcdwal.EncodeSnapshotRoutes(&walmembershippb.SnapshotRoutes{Peers: []*raftcmdpb.PeerAddress{original}})
			require.NoError(t, err)
			snapshot := &raftpb.Snapshot{
				Metadata: snapshotMeta(5, 1, &raftpb.ConfState{Voters: []uint64{1, 2}}),
				Data:     data,
			}
			refresh := membershipLogEntry(t, 6, raftpb.ConfChangeUpdateNode, 2)
			change := &raftpb.ConfChangeV2{}
			require.NoError(t, proto.Unmarshal(refresh.GetData(), change))
			change.Context, err = membership.MarshalConfChangeContext(membership.ConfChangeContext{
				RaftAddress: "new:7000", ServiceAddress: "new:8000", InstanceID: original.GetInstanceId(),
			})
			require.NoError(t, err)
			refresh.Data, err = proto.Marshal(change)
			require.NoError(t, err)

			require.NoError(t, w.ApplySnapshot(snapshot, hs(1, 1, tc.commit), []*raftpb.Entry{refresh}))
			require.Len(t, w.PeerRoutes(), 1)
			require.Equal(t, tc.want, w.PeerRoutes()[0].GetRaftAddress())
			require.NoError(t, w.Close())
			require.NoDirExists(t, filepath.Join(dir, legacySnapshotDir))

			reopened := newTestWALAt(t, dir)
			stored, err := reopened.Snapshot()
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, stored), "the WAL recreates the exact snapshot and its routes")
			require.Len(t, reopened.PeerRoutes(), 1)
			require.Equal(t, tc.want, reopened.PeerRoutes()[0].GetRaftAddress())
			require.Equal(t, tc.commit, reopened.MembershipIndex())
		})
	}
}

func TestForcedSnapshotBarrierSurvivesOrdinaryMembershipCommit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	seed := []*raftcmdpb.PeerAddress{
		{NodeId: 1, RaftAddress: "one:7000", InstanceId: []byte("0000000000000001")},
		{NodeId: 2, RaftAddress: "two:7000", InstanceId: []byte("0000000000000002")},
	}
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, seed))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}},
		&raftcmdpb.RemovedMemberEntry{NodeId: 2, InstanceId: seed[1].GetInstanceId(), Reason: "force"}))
	require.NoError(t, w.Append(hs(1, 1, 1), []*raftpb.Entry{membershipLogEntry(t, 1, raftpb.ConfChangeAddLearnerNode, 3)}))
	require.NoError(t, w.Close())

	reopened := newTestWALAt(t, dir)
	_, err := reopened.Snapshot()
	require.ErrorIs(t, err, raft.ErrSnapshotTemporarilyUnavailable)
	require.Len(t, reopened.PeerRoutes(), 1)
	require.EqualValues(t, 1, reopened.PeerRoutes()[0].GetNodeId())
	require.NoError(t, reopened.CreateSnapshot(1, nil, nil))
	snapshot, err := reopened.Snapshot()
	require.NoError(t, err)
	routes, err := decodeSnapshotRoutes(snapshot)
	require.NoError(t, err)
	require.Len(t, routes.GetPeers(), 1)
	require.EqualValues(t, 1, routes.GetPeers()[0].GetNodeId())
	require.Equal(t, []uint64{1}, snapshot.GetMetadata().GetConfState().GetVoters())
}

func testSnapshotRouteData(t *testing.T, address string) []byte {
	t.Helper()
	data, err := etcdwal.EncodeSnapshotRoutes(&walmembershippb.SnapshotRoutes{Peers: testSnapshotRoutes(address)})
	require.NoError(t, err)

	return data
}

func testSnapshotRoutes(address string) []*raftcmdpb.PeerAddress {
	return []*raftcmdpb.PeerAddress{{
		NodeId: 1, RaftAddress: address, InstanceId: []byte("0000000000000001"),
	}}
}

func TestReceivedSnapshotRejectsUnrecognizedRoutingPayload(t *testing.T) {
	t.Parallel()

	w := newTestWAL(t)
	cs := &raftpb.ConfState{Voters: []uint64{1}}
	require.NoError(t, w.CreateSnapshot(0, cs, nil))
	snapshot := &raftpb.Snapshot{
		Metadata: snapshotMeta(5, 1, cs),
		Data:     []byte("unrecognized payload"),
	}
	require.ErrorContains(t, w.ApplySnapshot(snapshot, nil, nil), "unrecognized Raft snapshot routing payload")
	require.Zero(t, w.SnapshotMetadata().GetIndex())
	require.NoDirExists(t, filepath.Join(w.dataDir, legacySnapshotDir))
}

func TestSnapshotReplacementRetainsLocalForceRemovalAndLearnsDonorHistory(t *testing.T) {
	t.Parallel()
	donor := newTestWAL(t)
	dir := t.TempDir()
	receiver := newTestWALAt(t, dir)
	cs := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	require.NoError(t, donor.CreateSnapshot(0, cs, nil))
	require.NoError(t, receiver.CreateSnapshot(0, cs, nil))
	localIdentity := []byte("0000000000000002")
	donorIdentity := []byte("0000000000000003")
	require.NoError(t, receiver.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1, 3}},
		&raftcmdpb.RemovedMemberEntry{NodeId: 2, InstanceId: localIdentity, Reason: "force"}))
	require.NoError(t, donor.Append(hs(1, 1, 1), []*raftpb.Entry{
		removedIncarnationEntry(t, 1, 3, donorIdentity),
	}))
	require.NoError(t, donor.CreateSnapshot(1, nil, nil))
	incoming, err := donor.Snapshot()
	require.NoError(t, err)

	require.NoError(t, receiver.ApplySnapshot(incoming, nil, nil))
	require.NoError(t, receiver.Close())
	require.NoDirExists(t, filepath.Join(dir, legacySnapshotDir))

	reopened := newTestWALAt(t, dir)
	_, recovered, err := reopened.InitialState()
	require.NoError(t, err)
	require.NoError(t, incoming.GetMetadata().GetConfState().Equivalent(recovered))
	for _, identity := range []struct {
		id       uint64
		instance []byte
	}{{2, localIdentity}, {3, donorIdentity}} {
		retired, err := reopened.IsRemoved(identity.id, identity.instance)
		require.NoError(t, err)
		require.True(t, retired)
	}
	fresh, err := reopened.IsRemoved(2, []byte("next-instance-id"))
	require.NoError(t, err)
	require.False(t, fresh)
	forwarded, err := reopened.Snapshot()
	require.NoError(t, err)
	routes, err := decodeSnapshotRoutes(forwarded)
	require.NoError(t, err)
	require.Len(t, routes.GetRemovedMembers(), 2)
}

func TestReceivedSnapshotCancelsOnlyPendingRetirementOfRestoredIncarnation(t *testing.T) {
	t.Parallel()

	const retiredID = "0000000000000002"
	const replacementID = "1000000000000002"
	for _, tc := range []struct {
		name          string
		donorIdentity string
		donorRetired  bool
		confirmed     bool
		targetAbsent  bool
		suffixRemove  bool
		suffixAdds    bool
		suffixCommit  bool
		wantRetired   bool
	}{
		{name: "same incarnation", donorIdentity: retiredID},
		{name: "same incarnation with donor tombstone", donorIdentity: retiredID, donorRetired: true},
		{name: "replacement incarnation", donorIdentity: replacementID, wantRetired: true},
		{name: "unknown incarnation", wantRetired: true},
		{name: "absent peer", targetAbsent: true, wantRetired: true},
		{name: "confirmed retirement", donorIdentity: retiredID, confirmed: true, wantRetired: true},
		{name: "committed suffix confirms the retirement", donorIdentity: retiredID, suffixRemove: true, suffixCommit: true, wantRetired: true},
		{name: "uncommitted suffix cannot prevent cancellation", donorIdentity: retiredID, suffixRemove: true},
		{name: "committed suffix restores the same incarnation", targetAbsent: true, suffixAdds: true, suffixCommit: true},
		{name: "uncommitted suffix cannot restore an incarnation", targetAbsent: true, suffixAdds: true, wantRetired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			w := newTestWALAt(t, dir)
			survivor := &raftpb.ConfState{Voters: []uint64{1}}
			both := &raftpb.ConfState{Voters: []uint64{1, 2}}
			require.NoError(t, w.CreateSnapshot(0, both, nil))
			retirement := &raftcmdpb.RemovedMemberEntry{
				NodeId: 2, InstanceId: []byte(retiredID), Reason: "force", Replicated: tc.confirmed,
			}
			require.NoError(t, w.PersistForcedConfState(survivor, retirement))

			snapshotConf := both
			if tc.targetAbsent {
				snapshotConf = survivor
			}
			routes := &walmembershippb.SnapshotRoutes{}
			if tc.donorIdentity != "" {
				routes.Peers = []*raftcmdpb.PeerAddress{{
					NodeId: 2, RaftAddress: "node-2:7000", InstanceId: []byte(tc.donorIdentity),
				}}
			}
			if tc.donorRetired {
				routes.RemovedMembers = []*raftcmdpb.RemovedMemberEntry{retirement}
			}
			data, err := etcdwal.EncodeSnapshotRoutes(routes)
			require.NoError(t, err)
			snap := &raftpb.Snapshot{Metadata: snapshotMeta(5, 1, snapshotConf), Data: data}

			var suffix []*raftpb.Entry
			switch {
			case tc.suffixRemove:
				suffix = []*raftpb.Entry{removedIncarnationEntry(t, 6, 2, []byte(retiredID))}
			case tc.suffixAdds:
				payload, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{
					RaftAddress: "node-2:7000", ServiceAddress: "node-2:8000", InstanceID: []byte(retiredID),
				})
				require.NoError(t, err)
				cc := &raftpb.ConfChangeV2{
					Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeAddLearnerNode), NodeId: new(uint64(2))}},
					Context: payload,
				}
				data, err := proto.Marshal(cc)
				require.NoError(t, err)
				suffix = []*raftpb.Entry{{Index: new(uint64(6)), Term: new(uint64(1)), Type: new(raftpb.EntryConfChangeV2), Data: data}}
			}

			commit := uint64(5)
			if tc.suffixCommit {
				commit++
			}
			require.NoError(t, w.ApplySnapshot(snap, hs(1, 1, commit), suffix))
			assertRetirement := func(w *DefaultWAL) {
				retired, err := w.IsRemoved(2, []byte(retiredID))
				require.NoError(t, err)
				require.Equal(t, tc.wantRetired, retired)
				wantPending := tc.wantRetired && !tc.confirmed && (!tc.suffixRemove || !tc.suffixCommit)
				require.Equal(t, wantPending, len(w.PendingForcedRemovals()) != 0)

				forwarded, err := w.Snapshot()
				require.NoError(t, err)
				gotRoutes, err := decodeSnapshotRoutes(forwarded)
				require.NoError(t, err)
				require.Equal(t, tc.wantRetired, len(gotRoutes.GetRemovedMembers()) != 0)
			}
			assertRetirement(w)
			require.NoError(t, w.Close())
			assertRetirement(newTestWALAt(t, dir))
		})
	}
}
