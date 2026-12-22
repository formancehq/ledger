package node

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func TestNewNodePreservesDistinctPeerEndpoints(t *testing.T) {
	t.Parallel()
	setup := newTestApplierSetup(t)
	freshWAL, err := wal.New(t.TempDir(), logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, freshWAL.Close()) })
	setup.applier.wal = freshWAL

	m, err := membership.NewMembership(freshWAL, noopMemTransport{}, noopMemPool{},
		1, []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)

	n, err := NewNode(NodeConfig{
		NodeID: 1, Bootstrap: true, AdvertiseAddr: "self:7777",
		ServiceAdvertiseAddr: "self:8889", InstanceID: []byte("self-instance-id"),
		Peers: []Peer{{ID: 2, Address: "peer:7777", ServiceAddress: "peer:8891", InstanceID: []byte("peer-instance-id"), Capabilities: []uint32{7, 9}}},
	}, nil, setup.applier, logging.Testing(), noop.Meter{}, freshWAL,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer, m, setup.responseSink)
	require.NoError(t, err)
	require.NotNil(t, n)
	require.Equal(t, "peer:8891", m.PeerAddresses()[2].ServiceAddress)
	require.Equal(t, "peer:8891", freshWAL.PeerRoutes()[1].GetServiceAddress())

	restarted, err := membership.NewMembership(freshWAL, noopMemTransport{}, noopMemPool{},
		1, []byte("self-instance-id"), logging.Testing(), membership.NoopClusterPolicyProvider)
	require.NoError(t, err)
	_, err = NewNode(NodeConfig{
		NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8889",
		InstanceID: []byte("self-instance-id"),
	}, nil, setup.applier, logging.Testing(), noop.Meter{}, freshWAL,
		setup.fsm, setup.applier.recovery, setup.applier.synchronizer, restarted, setup.responseSink)
	require.NoError(t, err)
	require.Equal(t, "peer:8891", restarted.PeerAddresses()[2].ServiceAddress)
	require.Equal(t, []byte("peer-instance-id"), restarted.PeerAddresses()[2].InstanceID)
	require.Equal(t, []uint32{7, 9}, restarted.PeerAddresses()[2].Capabilities)
}
