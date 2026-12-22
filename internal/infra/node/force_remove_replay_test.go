package node

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// TestNewNodeDropsReplayedRefreshOfForceRemovedNode restarts a node that
// crashed after a late registration of force-removed node 2 committed but
// before the FSM applied it. WAL replay rewrites node 2's peer row. A refresh
// that changed node 2's instance ID must not reconnect the removed peer, even
// though the tombstone names the identity at removal time. A committed
// re-addition under a new identity, whose ConfState update was lost in the
// same crash, must keep its row.
func TestNewNodeDropsReplayedRefreshOfForceRemovedNode(t *testing.T) {
	t.Parallel()

	removedIdentity := []byte("old-instance-id-")
	newIdentity := []byte("new-instance-id-")
	for _, tc := range []struct {
		name string
		kind raftpb.ConfChangeType
		kept bool
	}{
		{name: "refresh with a new identity", kind: raftpb.ConfChangeUpdateNode, kept: false},
		{name: "re-addition with a new identity", kind: raftpb.ConfChangeAddLearnerNode, kept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			fixture, setup := newHistoricalRemovalLifecycleSetup(t)
			seedRecoveredClusterConfig(t, setup, 1)
			// ForceRemoveNode's durable result: the ConfState without node 2,
			// its row deleted, and a tombstone for the identity it had.
			require.NoError(t, fixture.membership.Set(2, "peer:7777", "peer:8888", removedIdentity, nil))
			require.NoError(t, setup.wal.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1}}, &raftcmdpb.RemovedMemberEntry{NodeId: 2, InstanceId: removedIdentity, Reason: "force"}))
			require.NoError(t, setup.wal.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))},
				[]*raftpb.Entry{historicalRemovalLifecycleEntry(t, 1, tc.kind, newIdentity)}))

			n, err := NewNode(NodeConfig{
				NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888", InstanceID: []byte("self-instance-id"),
			}, nil, setup.applier, logging.Testing(), noop.Meter{}, setup.wal,
				setup.fsm, setup.applier.recovery, setup.applier.synchronizer, fixture.membership, setup.responseSink)
			require.NoError(t, err)
			require.Equal(t, uint64(1), setup.fsm.LastPersistedIndex(), "the registration must be replayed")

			rows := fixture.membership.PeerAddresses()
			if tc.kept {
				require.Contains(t, n.membership.PeerAddresses(), uint64(2))
				require.Equal(t, newIdentity, rows[2].InstanceID)

				return
			}
			require.NotContains(t, n.membership.PeerAddresses(), uint64(2),
				"a replayed refresh must not reconnect a force-removed peer")
			require.NotContains(t, rows, uint64(2), "startup must delete the replayed row")
			removed, err := n.membership.IsRemoved(2, removedIdentity)
			require.NoError(t, err)
			require.True(t, removed, "the removal tombstone must survive the cleanup")
		})
	}
}
