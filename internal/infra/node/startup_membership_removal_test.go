package node

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// A crash after persistence but before finishReady leaves the old snapshot.
// Startup must load the committed configuration and replay the missing peer update.
func TestNewNodeReplaysRemovalPersistedWithConfState(t *testing.T) {
	t.Parallel()
	assertStartupRemoval(t, false)
}

// Pebble may already have applied the removal when the process restarts.
func TestStartupKeepsRemovalAlreadyInPebble(t *testing.T) {
	t.Parallel()
	assertStartupRemoval(t, true)
}

func assertStartupRemoval(t *testing.T, pebbleAlreadyApplied bool) {
	t.Helper()
	ctx := t.Context()

	var m *membership.Membership
	var applications int
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		applications++

		return m.WriteConfChange(entry, session)
	})
	seedRecoveredClusterConfig(t, setup, 1)
	var err error
	m, err = membership.NewMembership(membership.NewPeerStore(setup.store), noopMemTransport{}, noopMemPool{},
		1, "self:7777", "self:8888", []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	identity := []byte("peer-instance-id")
	require.NoError(t, m.Register(2, "peer:7777", "peer:8888", identity, nil))
	require.NoError(t, setup.wal.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}))
	context, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{InstanceID: identity})
	require.NoError(t, err)
	data, err := proto.Marshal(&raftpb.ConfChange{Type: new(raftpb.ConfChangeRemoveNode), NodeId: new(uint64(2)), Context: context})
	require.NoError(t, err)
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}, []*raftpb.Entry{{
		Index: new(uint64(1)), Term: new(uint64(1)), Type: new(raftpb.EntryConfChange), Data: data,
	}}))

	if pebbleAlreadyApplied {
		require.NoError(t, setup.applier.replayWAL(ctx, 0))
		require.Equal(t, uint64(1), setup.fsm.LastAppliedIndex())
		require.Equal(t, 1, applications)
		_, saved, err := setup.wal.InitialState()
		require.NoError(t, err)
		require.Equal(t, []uint64{1}, saved.GetVoters())
	}

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888", InstanceID: []byte("self-instance-id"),
	}, nil, setup.applier, logging.Testing(), noop.Meter{}, setup.wal,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer, m, setup.responseSink)
	require.NoError(t, err)
	require.NotNil(t, n)
	_, present := m.GetInstanceID(2)
	require.False(t, present, "replayed removal must delete the membership row")
	removed, err := m.IsRemoved(2, identity)
	require.NoError(t, err)
	require.True(t, removed, "replayed removal must persist its tombstone")
	require.Equal(t, 1, applications, "do not reapply a membership entry already in Pebble")
	require.Equal(t, uint64(1), setup.fsm.LastAppliedIndex())
	raw, err := n.newRawNode(setup.fsm.LastAppliedIndex())
	require.NoError(t, err)
	require.Equal(t, uint64(1), raw.BasicStatus().Applied)
	require.Equal(t, raft.StateFollower, raw.BasicStatus().RaftState)
	require.Equal(t, map[uint64]struct{}{1: {}}, raw.Status().Config.Voters.IDs())
	_, config, err := setup.wal.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, config.GetVoters(), "repaired ConfState must also be persisted")
}

func TestStartupKeepsForcedVoterOut(t *testing.T) {
	t.Parallel()
	var m *membership.Membership
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, session *dal.WriteSession) error {
		return m.WriteConfChange(entry, session)
	})
	seedRecoveredClusterConfig(t, setup, 1)
	var err error
	m, err = membership.NewMembership(membership.NewPeerStore(setup.store), noopMemTransport{}, noopMemPool{},
		1, "self:7777", "self:8888", []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)

	old := startupMembershipEntry(t, 1, raftpb.ConfChangeAddNode, 2, "old--instance-id")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}, []*raftpb.Entry{old}))
	require.NoError(t, setup.wal.VerifyAppliedConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, 1))
	require.NoError(t, m.PeerStore().WriteForceRemoveIntent(2, []byte("old--instance-id"), 1))
	require.NoError(t, setup.wal.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1}}))
	learner := startupMembershipEntry(t, 2, raftpb.ConfChangeAddLearnerNode, 3, "new--instance-id")
	pending := startupMembershipEntry(t, 3, raftpb.ConfChangeAddNode, 4, "next-instance-id")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(2))}, []*raftpb.Entry{learner, pending}))

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888", InstanceID: []byte("self-instance-id"),
	}, nil, setup.applier, logging.Testing(), noop.Meter{}, setup.wal,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer, m, setup.responseSink)
	require.NoError(t, err)
	require.Equal(t, uint64(2), setup.fsm.LastAppliedIndex())
	raw, err := n.newRawNode(setup.fsm.LastAppliedIndex())
	require.NoError(t, err)
	require.Equal(t, uint64(2), raw.BasicStatus().Applied)
	require.Equal(t, map[uint64]struct{}{1: {}}, raw.Status().Config.Voters.IDs())
	require.Equal(t, map[uint64]struct{}{3: {}}, raw.Status().Config.Learners)
	removed, err := m.IsRemoved(2, []byte("old--instance-id"))
	require.NoError(t, err)
	require.True(t, removed, "force-removal recovery must keep the original incarnation fenced")
	_, registered := m.GetInstanceID(2)
	require.False(t, registered)
	_, registered = m.GetInstanceID(3)
	require.True(t, registered)
}

func startupMembershipEntry(t *testing.T, index uint64, kind raftpb.ConfChangeType, id uint64, instanceID string) *raftpb.Entry {
	t.Helper()
	payload, err := membership.MarshalConfChangeContext(membership.ConfChangeContext{
		RaftAddress: "peer:7777", ServiceAddress: "peer:8888", InstanceID: []byte(instanceID),
	})
	require.NoError(t, err)
	data, err := proto.Marshal(&raftpb.ConfChange{Type: new(kind), NodeId: new(id), Context: payload})
	require.NoError(t, err)

	return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryConfChange), Data: data}
}

func TestStartupLeavesCheckpointEntriesForServingRaft(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	m, err := membership.NewMembership(membership.NewPeerStore(setup.store), noopMemTransport{}, noopMemPool{},
		1, "self:7777", "self:8888", []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	entry := startupMembershipEntry(t, 1, raftpb.ConfChangeAddLearnerNode, 2, "peer-instance-id")
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}, []*raftpb.Entry{entry}))

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888", InstanceID: []byte("self-instance-id"),
	}, nil, setup.applier, logging.Testing(), noop.Meter{}, setup.wal,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer, m, setup.responseSink)
	require.NoError(t, err)
	require.EqualValues(t, statusOutOfSync, setup.applier.Status())
	require.Equal(t, "peer:8888", m.PeerAddresses()[2].ServiceAddress,
		"the committed peer must be dialable before restoring Pebble")
	require.Equal(t, uint64(0), setup.fsm.LastAppliedIndex())

	raw, err := n.newRawNode(setup.fsm.LastAppliedIndex())
	require.NoError(t, err)
	rd := raw.Ready()
	require.Equal(t, []*raftpb.Entry{entry}, rd.CommittedEntries)
	changes, err := collectCommittedConfChanges(rd.CommittedEntries)
	require.NoError(t, err)
	// The temporary test RawNode has not been installed on n. Reapplying
	// the covered entry would try to mutate its absent live tracker.
	require.NoError(t, n.applyCommittedConfChanges(changes))
	require.Equal(t, map[uint64]struct{}{2: {}}, raw.Status().Config.Learners)
}
