package node

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func newHistoricalRemovalLifecycleSetup(t *testing.T) (*Node, *testApplierSetup) {
	t.Helper()

	var m *membership.Membership
	setup := newTestApplierSetupWithConfChangeHandler(t, make(LocalResponses, 1024), func(entry *raftpb.Entry, _ *dal.WriteSession) error {
		return m.ValidateConfChange(entry)
	})
	var err error
	m, err = membership.NewMembership(setup.wal, noopMemTransport{}, noopMemPool{},
		1, []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	n := &Node{fsm: setup.fsm, membership: m, logger: logging.Testing(), runDone: make(chan struct{})}
	t.Cleanup(func() { close(n.runDone) })

	return n, setup
}

func historicalRemovalLifecycleEntry(t *testing.T, index uint64, kind raftpb.ConfChangeType, identity []byte) *raftpb.Entry {
	t.Helper()

	payload := membership.ConfChangeContext{InstanceID: identity}
	if kind != raftpb.ConfChangeRemoveNode {
		payload.RaftAddress = "peer:7777"
		payload.ServiceAddress = "peer:8888"
	}
	encoded, err := membership.MarshalConfChangeContext(payload)
	require.NoError(t, err)
	data, err := proto.Marshal(&raftpb.ConfChangeV2{
		Context: encoded,
		Changes: []*raftpb.ConfChangeSingle{{Type: new(kind), NodeId: new(uint64(2))}},
	})
	require.NoError(t, err)

	return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryConfChangeV2), Data: data}
}

func TestNewNodeReplaysHistoricalRemovalCycles(t *testing.T) {
	t.Parallel()

	fixture, setup := newHistoricalRemovalLifecycleSetup(t)
	seedRecoveredClusterConfig(t, setup, 1)
	oldIdentity := []byte("old-instance-id-")
	newIdentity := []byte("new-instance-id-")
	require.NoError(t, fixture.membership.Set(2, "peer:7777", "peer:8888", oldIdentity, nil))
	// Retain the pre-crash ConfState: all committed changes exist only in the
	// WAL, so NewNode must recover their durable membership effects by replay.
	require.NoError(t, setup.wal.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}, nil))
	entries := []*raftpb.Entry{
		historicalRemovalLifecycleEntry(t, 1, raftpb.ConfChangeRemoveNode, oldIdentity),
		historicalRemovalLifecycleEntry(t, 2, raftpb.ConfChangeAddLearnerNode, newIdentity),
		historicalRemovalLifecycleEntry(t, 3, raftpb.ConfChangeRemoveNode, newIdentity),
	}
	require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(3))}, entries))

	n, err := NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888", InstanceID: []byte("self-instance-id"),
	}, nil, setup.applier, logging.Testing(), noop.Meter{}, setup.wal,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer, fixture.membership, setup.responseSink)
	require.NoError(t, err)
	require.NotNil(t, n)
	require.Equal(t, uint64(3), setup.fsm.LastPersistedIndex())
	require.NotContains(t, n.membership.PeerAddresses(), uint64(2))
	for _, identity := range [][]byte{oldIdentity, newIdentity} {
		removed, err := n.membership.IsRemoved(2, identity)
		require.NoError(t, err)
		require.True(t, removed, "WAL replay must preserve both historical tombstones")
	}
}
