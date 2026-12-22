package node

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

// noopMemTransport / noopMemPool satisfy membership.Transport /
// membership.Pool with no side effect. Used by Node-level tests that
// construct a Membership without exercising the wiring path.
type noopMemTransport struct{}

func (noopMemTransport) AddPeer(uint64, string)             {}
func (noopMemTransport) RemovePeer(context.Context, uint64) {}

type noopMemPool struct{}

func (noopMemPool) AddPeer(uint64, string) error { return nil }
func (noopMemPool) RemovePeer(uint64) error      { return nil }

// newTestMembership returns a Membership backed by a fresh in-memory
// Pebble store and noop transport/pool, in the post-Start state. Used
// by Node-level tests that need a *membership.Membership to plug into
// a Node struct (recovery / maintenance / confstate suites).
func newTestMembership(t *testing.T, transports ...membership.Transport) *membership.Membership {
	return newTestMembershipWithRegistry(t, nil, transports...)
}

func newTestMembershipWithRegistry(t *testing.T, registry membership.RemovalRegistry, transports ...membership.Transport) *membership.Membership {
	t.Helper()
	var peerTransport membership.Transport = noopMemTransport{}
	if len(transports) > 0 {
		peerTransport = transports[0]
	}

	m, err := membership.NewMembership(
		registry,
		peerTransport, noopMemPool{},
		42,
		[]byte("self-instance-id"),
		logging.Testing(),
		membership.NoopClusterPolicyProvider,
	)
	require.NoError(t, err)
	m.Start()

	return m
}

func TestInitialMembershipSnapshotPersistsInstanceIDs(t *testing.T) {
	t.Parallel()

	storage, err := wal.New(t.TempDir(), logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	instanceID := []byte("peer-instance-id")
	selfInstanceID := []byte("self-instance-id")
	err = createInitialMembershipSnapshot(storage, NodeConfig{
		NodeID:                 42,
		AdvertiseAddr:          "self:7777",
		ServiceAdvertiseAddr:   "self:8888",
		InstanceID:             selfInstanceID,
		AdvertisedCapabilities: []uint32{1, 2},
		Peers: []Peer{{
			ID:             1,
			Address:        "peer:7777",
			ServiceAddress: "peer:8888",
			InstanceID:     instanceID,
			Capabilities:   []uint32{7, 9},
		}},
	}, 0, &raftpb.ConfState{Voters: []uint64{1, 42}}, true)
	require.NoError(t, err)

	routes := storage.PeerRoutes()
	require.Len(t, routes, 2)
	require.Equal(t, instanceID, routes[0].GetInstanceId())
	require.Equal(t, []uint32{7, 9}, routes[0].GetCapabilities())
	require.Equal(t, selfInstanceID, routes[1].GetInstanceId())
	require.Equal(t, []uint32{1, 2}, routes[1].GetCapabilities())
}

func TestInitialMembershipSnapshotRejectsMissingInstanceID(t *testing.T) {
	t.Parallel()

	storage, err := wal.New(t.TempDir(), logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	err = createInitialMembershipSnapshot(storage, NodeConfig{
		NodeID: 42, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888",
		InstanceID: []byte("self-instance-id"), Peers: []Peer{{
			ID:             1,
			Address:        "peer:7777",
			ServiceAddress: "peer:8888",
		}}}, 0, &raftpb.ConfState{Voters: []uint64{1, 42}}, true)
	require.ErrorContains(t, err, "instance_id must be 16 bytes")
	require.Empty(t, storage.PeerRoutes())
	_, cs, err := storage.InitialState()
	require.NoError(t, err)
	require.Empty(t, cs.GetVoters(), "invalid seed routes must prevent publication of the configuration")
}
