package membership

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// noopTransport / noopPool satisfy Transport / Pool with no
// side effect — Membership tests that don't exercise the wiring side
// pass these so the production code path stays branchless (no nil
// checks).
type noopTransport struct{}

func (noopTransport) AddPeer(uint64, string)             {}
func (noopTransport) RemovePeer(context.Context, uint64) {} //nolint:gochecknoglobals

type noopPool struct{}

func (noopPool) AddPeer(uint64, string) error { return nil }
func (noopPool) RemovePeer(uint64) error      { return nil }

// countingTransport / countingPool count Add / Remove calls. Used to
// verify the Start-gated wiring — pre-Start counts must stay at zero,
// post-Start Set / Remove / ReplaceRoutes must increment.
type countingTransport struct {
	adds    int
	removes int
	addrs   []string
}

func (c *countingTransport) AddPeer(_ uint64, addr string) {
	c.adds++
	c.addrs = append(c.addrs, addr)
}
func (c *countingTransport) RemovePeer(context.Context, uint64) { c.removes++ }

type countingPool struct {
	adds    int
	removes int
	addrs   []string
}

func (c *countingPool) AddPeer(_ uint64, addr string) error {
	c.adds++
	c.addrs = append(c.addrs, addr)

	return nil
}

func (c *countingPool) RemovePeer(uint64) error {
	c.removes++

	return nil
}

type recordingTransport struct {
	peers map[uint64]string
}

func (r *recordingTransport) AddPeer(id uint64, addr string) { r.peers[id] = addr }
func (r *recordingTransport) RemovePeer(_ context.Context, id uint64) {
	delete(r.peers, id)
}

type recordingPool struct {
	peers map[uint64]string
}

func (r *recordingPool) AddPeer(id uint64, addr string) error {
	r.peers[id] = addr

	return nil
}

func (r *recordingPool) RemovePeer(id uint64) error {
	delete(r.peers, id)

	return nil
}

// testSelfNodeID / testSelfRaftAddr / testSelfServiceAddr identify the
// synthetic "self" used by Membership tests. Kept far away from the
// peer IDs the tests exercise (1, 2, 3, 7, ...) so a `self.NodeID`
// row in Pebble never collides with the peers under assertion.
const (
	testSelfNodeID      = 42
	testSelfRaftAddr    = "self:7777"
	testSelfServiceAddr = "self:8888"
)

// newTestMembership returns a Membership backed by a fresh in-memory
// Pebble store and noop transport/pool, in the post-Start state so
// that Set / Remove / ReplaceRoutes exercise the wire path (against the
// noops). Tests that need the pre-Start behavior should construct
// NewMembership directly.
func newTestMembership(t *testing.T) *Membership {
	t.Helper()

	m, err := NewMembership(nil, noopTransport{}, noopPool{}, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

	m.Start()

	return m
}

func TestNewMembershipRejectsInvalidSelfInstanceID(t *testing.T) {
	t.Parallel()

	_, err := NewMembership(
		nil,
		noopTransport{},
		noopPool{},
		testSelfNodeID,
		nil,
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.ErrorContains(t, err, "invalid self identity")
}

func TestMembershipOnSnapshotInstalledRejectsUnsupportedActiveCapability(t *testing.T) {
	provider := func() (*commonpb.CapabilityState, error) {
		return &commonpb.CapabilityState{Activations: []*commonpb.CapabilityActivation{{Id: 7, Active: true}}}, nil
	}
	m, err := NewMembership(nil, noopTransport{}, noopPool{}, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), provider)
	require.NoError(t, err)
	require.PanicsWithError(t, "snapshot requires unsupported capability: active capability 7 is not supported by this binary", m.OnSnapshotInstalled)
}

func TestMembership_SnapshotDonorCandidates(t *testing.T) {
	t.Parallel()

	m, err := NewMembership(nil, noopTransport{}, noopPool{}, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.NoError(t, m.Set(9, "peer-9:7000", "peer-9:8000", fixedInstanceID(9), nil))
	require.NoError(t, m.Set(2, "peer-2:7000", "peer-2:8000", fixedInstanceID(2), nil))
	require.NoError(t, m.Set(testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), nil))

	require.Equal(t, []uint64{2, 9}, m.SnapshotDonorCandidates())
}

// Installing a WAL directory updates the cache and both transports together.
func TestMembership_ReplaceRoutes(t *testing.T) {
	t.Parallel()

	raftTransport := &recordingTransport{peers: map[uint64]string{}}
	servicePool := &recordingPool{peers: map[uint64]string{}}
	m, err := NewMembership(nil, raftTransport, servicePool, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.NoError(t, m.Set(7, "before:1", "before:2", fixedInstanceID(7), nil))
	require.NoError(t, m.Set(9, "removed:1", "removed:2", fixedInstanceID(9), nil))
	m.Start()
	require.Equal(t, "before:1", m.PeerAddresses()[7].RaftAddress)
	require.Equal(t, "before:1", raftTransport.peers[7])
	require.Equal(t, "before:2", servicePool.peers[7])
	require.Equal(t, "removed:1", raftTransport.peers[9])
	require.Equal(t, "removed:2", servicePool.peers[9])

	require.NoError(t, m.ReplaceRoutes(map[uint64]ConfChangeContext{
		7: {RaftAddress: "after:7", ServiceAddress: "after:8", InstanceID: fixedInstanceID(7)},
		1: {RaftAddress: "after:1", ServiceAddress: "after:2", InstanceID: fixedInstanceID(1)},
		3: {RaftAddress: "after:3", ServiceAddress: "after:4", InstanceID: fixedInstanceID(3)},
	}))

	got := m.PeerAddresses()
	require.Len(t, got, 3, "replayed refresh of peer 7 + additions of 1 and 3 must reflect in cache")
	require.Equal(t, "after:1", got[1].RaftAddress)
	require.Equal(t, "after:3", got[3].RaftAddress)
	require.Equal(t, "after:7", got[7].RaftAddress)
	require.Equal(t, "after:7", raftTransport.peers[7],
		"WAL route replacement must refresh the live Raft dial target")
	require.Equal(t, "after:8", servicePool.peers[7],
		"WAL route replacement must refresh the live service dial target")
	require.NotContains(t, got, uint64(9), "replayed peer removal must leave the cache")
	require.NotContains(t, raftTransport.peers, uint64(9),
		"replayed peer removal must unwire the Raft transport")
	require.NotContains(t, servicePool.peers, uint64(9),
		"replayed peer removal must unwire the service pool")
}

// TestMembership_StartGate pins the Start-gated wiring behavior: any
// Set / Remove / ReplaceRoutes that fires BEFORE Start mutates only the
// cache; the transport + service pool see no calls. Once Start fires,
// the current cache is flushed to the transport + pool, and subsequent
// Set / Remove wire inline. This gate exists because the initial
// construction runs during Fx wiring, before the local Raft gRPC
// server is listening — a pool.AddPeer in that window would probe a
// non-listening remote peer under --tls-mode=optional and fail
// permanently.
func TestMembership_StartGate(t *testing.T) {
	t.Parallel()

	transport := &countingTransport{}
	pool := &countingPool{}

	m, err := NewMembership(nil, transport, pool, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.NoError(t, m.Set(1, "pod-0:7777", "pod-0:8888", fixedInstanceID(1), nil))

	require.Equal(t, 0, transport.adds, "no wire before Start (cache-only construction)")
	require.Equal(t, 0, pool.adds, "no wire before Start (cache-only construction)")

	require.NoError(t, m.Set(2, "pod-1:7777", "pod-1:8888", fixedInstanceID(2), nil))
	require.Equal(t, 0, transport.adds, "Set pre-Start must be cache-only")
	require.Equal(t, 0, pool.adds, "Set pre-Start must be cache-only")
	require.Len(t, m.PeerAddresses(), 2, "cache must still reflect the Set")

	m.Start()
	require.Equal(t, 2, transport.adds, "Start flushes the cache to the transport")
	require.Equal(t, 2, pool.adds, "Start flushes the cache to the service pool")

	require.NoError(t, m.Set(3, "pod-2:7777", "pod-2:8888", fixedInstanceID(3), nil))
	require.Equal(t, 3, transport.adds, "Set post-Start wires inline")
	require.Equal(t, 3, pool.adds, "Set post-Start wires inline")

	m.Remove(1)
	require.Equal(t, 1, transport.removes, "Remove post-Start wires inline")
	require.Equal(t, 1, pool.removes, "Remove post-Start wires inline")
}

func TestMembership_SetRejectsInvalidInstanceID(t *testing.T) {
	t.Parallel()

	m := newTestMembership(t)
	require.ErrorContains(t, m.Set(1, "pod-0:7777", "pod-0:8888", nil, nil), "instance_id must be 16 bytes")
	require.NotContains(t, m.PeerAddresses(), uint64(1))
}

func TestMembership_SetRewiresChangedAddresses(t *testing.T) {
	t.Parallel()

	transport := &countingTransport{}
	pool := &countingPool{}
	m, err := NewMembership(
		nil,
		transport,
		pool,
		testSelfNodeID,
		fixedInstanceID(0x42),
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.NoError(t, err)
	m.Start()

	require.NoError(t, m.Set(1, "old:7777", "old:8888", fixedInstanceID(1), nil))
	require.Equal(t, 1, transport.adds)
	require.Equal(t, 0, transport.removes)

	require.NoError(t, m.Set(1, "new:7777", "new:8888", fixedInstanceID(2), nil))
	require.Equal(t, 2, transport.adds)
	// wireRemove is intentionally not called on a Raft-address change: DefaultTransport.AddPeer
	// refreshes the pooled connection address through ConnectionPool.AddPeer while preserving the
	// existing send loop and its retry owner. A transient optional-TLS probe failure therefore
	// does not strand the peer without an active retry. wireRemove remains reserved for peer
	// removals (Remove / ReplaceRoutes deletion path).
	require.Equal(t, 0, transport.removes, "Raft address refresh must not destroy the existing send loop")
	require.Equal(t, []string{"old:7777", "new:7777"}, transport.addrs)
	require.Equal(t, 2, pool.adds)
	// ConnectionPool.AddPeer handles the address change by closing the old connection via teardownLocked,
	// so pool.RemovePeer is not called separately. wireRemove is not called for address refreshes.
	require.Equal(t, 0, pool.removes, "address refresh must not call pool.RemovePeer; ConnectionPool.AddPeer handles it")
	require.Equal(t, []string{"old:8888", "new:8888"}, pool.addrs)
	require.Equal(t, "new:7777", m.PeerAddresses()[1].RaftAddress)
}

func TestMembership_SetKeepsRaftPeerOnServiceAddressChange(t *testing.T) {
	t.Parallel()

	transport := &countingTransport{}
	pool := &countingPool{}
	m, err := NewMembership(nil, transport, pool,
		testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	m.Start()

	require.NoError(t, m.Set(1, "raft:7777", "old:8888", fixedInstanceID(1), nil))
	require.NoError(t, m.Set(1, "raft:7777", "new:8888", fixedInstanceID(1), nil))

	// Removing the existing Raft peer would require a fresh optional-TLS probe;
	// a failed probe could then strand a previously healthy replication channel.
	require.Zero(t, transport.removes, "a service-only change must retain the Raft peer")
	require.Equal(t, []string{"raft:7777", "raft:7777"}, transport.addrs)
	require.Zero(t, pool.removes, "Pool.AddPeer replaces a changed service endpoint itself")
	require.Equal(t, []string{"old:8888", "new:8888"}, pool.addrs)
	require.Equal(t, "new:8888", m.PeerAddresses()[1].ServiceAddress)
}

func TestMembership_ClonesInstanceIDs(t *testing.T) {
	t.Parallel()

	m := newTestMembership(t)
	instanceID := fixedInstanceID(1)
	require.NoError(t, m.Set(1, "pod-0:7777", "pod-0:8888", instanceID, nil))

	instanceID[0] = 9
	stored, ok := m.GetInstanceID(1)
	require.True(t, ok)
	require.Equal(t, byte(1), stored[0], "Set must not retain a caller-owned slice")

	stored[0] = 8
	again, ok := m.GetInstanceID(1)
	require.True(t, ok)
	require.Equal(t, byte(1), again[0], "GetInstanceID must not expose the cached slice")

	view := m.PeerAddresses()
	view[1].InstanceID[0] = 7
	again, ok = m.GetInstanceID(1)
	require.True(t, ok)
	require.Equal(t, byte(1), again[0], "PeerAddresses must deep-clone instance IDs")
}

// TestWalkConfChangeContexts_MultiAddInvariant pins the invariant #7
// enforcement: a ConfChangeV2 that bundles multiple Add / AddLearner
// changes with a non-empty Context is an impossible-by-design shape
// (all local propose paths emit single-Add batches; joint consensus
// isn't used), and cc.Context can only address a single peer. Silently
// degrading (dropping the address for every added node) would leave
// voters recorded in ConfState with no dialable Pebble row — a
// downstream corruption that's hard to trace. Fail loudly instead.
func TestWalkConfChangeContexts_MultiAddInvariant(t *testing.T) {
	t.Parallel()

	ctx, err := MarshalConfChangeContext(ConfChangeContext{
		RaftAddress:    "pod-1:7777",
		ServiceAddress: "pod-1:8888",
		InstanceID:     fixedInstanceID(1),
	})
	require.NoError(t, err)

	cc := &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{
			{Type: new(raftpb.ConfChangeAddNode), NodeId: proto.Uint64(1)},
			{Type: new(raftpb.ConfChangeAddNode), NodeId: proto.Uint64(2)},
		},
		Context: ctx,
	}

	callCount := 0
	err = WalkConfChangeContexts(cc, func(raftpb.ConfChangeType, uint64, *ConfChangeContext) error {
		callCount++

		return nil
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "invariant:")
	require.Zero(t, callCount, "fn must not fire when the invariant is violated")
}

// Multi-Remove is fine — cc.Context is empty for RemoveNode and there's
// no per-peer address ambiguity, so bundling removes is allowed.
func TestWalkConfChangeContexts_MultiRemoveAllowed(t *testing.T) {
	t.Parallel()

	cc := &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{
			{Type: new(raftpb.ConfChangeRemoveNode), NodeId: proto.Uint64(1)},
			{Type: new(raftpb.ConfChangeRemoveNode), NodeId: proto.Uint64(2)},
		},
	}

	var seen []uint64
	err := WalkConfChangeContexts(cc, func(_ raftpb.ConfChangeType, nodeID uint64, ctx *ConfChangeContext) error {
		require.Nil(t, ctx)
		seen = append(seen, nodeID)

		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, seen)
}
