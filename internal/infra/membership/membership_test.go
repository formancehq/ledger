package membership

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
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
// post-Start Set / Remove / Rehydrate must increment.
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

// newTestPeerStore returns a fresh PeerStore backed by an in-memory Pebble
// store in a temp directory, cleaned up at test end.
func newTestPeerStore(t *testing.T) *PeerStore {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("test")

	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	return NewPeerStore(store)
}

func putLegacyPeer(t *testing.T, ps *PeerStore, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte) {
	t.Helper()
	session := ps.store.OpenWriteSession()
	require.NoError(t, session.SetProto(peerKey(nodeID), &raftcmdpb.PeerAddress{
		NodeId:         nodeID,
		RaftAddress:    raftAddr,
		ServiceAddress: serviceAddr,
		InstanceId:     instanceID,
	}))
	require.NoError(t, session.Commit())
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
// that Set / Remove / Rehydrate exercise the wire path (against the
// noops). Tests that need the pre-Start behavior should construct
// NewMembership directly.
func newTestMembership(t *testing.T) *Membership {
	t.Helper()

	m, err := NewMembership(newTestPeerStore(t), noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

	m.Start()

	return m
}

func TestPeerStore_PutLoadAll(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	require.NoError(t, ps.Put(1, "pod-0:7777", "pod-0:8888", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(2, "pod-1:7777", "pod-1:8888", fixedInstanceID(2), nil))
	require.NoError(t, ps.Put(3, "pod-2:7777", "pod-2:8888", fixedInstanceID(3), nil))

	peers, err := ps.LoadAll()
	require.NoError(t, err)
	require.Len(t, peers, 3)
	require.Equal(t, ConfChangeContext{RaftAddress: "pod-0:7777", ServiceAddress: "pod-0:8888", InstanceID: fixedInstanceID(1)}, peers[1])
	require.Equal(t, ConfChangeContext{RaftAddress: "pod-1:7777", ServiceAddress: "pod-1:8888", InstanceID: fixedInstanceID(2)}, peers[2])
	require.Equal(t, ConfChangeContext{RaftAddress: "pod-2:7777", ServiceAddress: "pod-2:8888", InstanceID: fixedInstanceID(3)}, peers[3])
}

func TestMembership_MigratesLegacyServicePortsOnce(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	// Operator-managed members share the source public port.
	require.NoError(t, ps.Put(1, "pod-0:7777", "pod-0:8888", fixedInstanceID(1), []uint32{7}))
	putLegacyPeer(t, ps, 2, "pod-1:7777", "pod-1:8888", fixedInstanceID(2))

	m, err := NewMembershipWithServicePort(
		ps,
		noopTransport{},
		noopPool{},
		testSelfNodeID,
		testSelfRaftAddr,
		testSelfServiceAddr,
		9999,
		fixedInstanceID(0x42),
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.NoError(t, err)
	require.Equal(t, "pod-0:9999", m.PeerAddresses()[1].ServiceAddress)
	require.Equal(t, []uint32{7}, m.PeerAddresses()[1].Capabilities)
	require.Equal(t, "pod-1:9999", m.PeerAddresses()[2].ServiceAddress)

	legacy, err := ps.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "pod-0:8888", legacy[1].ServiceAddress)
	require.Equal(t, "pod-1:8888", legacy[2].ServiceAddress)
	require.NoError(t, m.Rehydrate())

	legacy, err = ps.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "pod-0:9999", legacy[1].ServiceAddress)
	require.Equal(t, []uint32{7}, legacy[1].Capabilities)
	require.Equal(t, "pod-1:9999", legacy[2].ServiceAddress)

	// New rows written after the one-shot migration are already in the peer
	// format and are not touched by a later rehydrate.
	require.NoError(t, ps.Put(3, "pod-2:7777", "pod-2:3333", fixedInstanceID(3), nil))
	require.NoError(t, m.Rehydrate())
	legacy, err = ps.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "pod-2:3333", legacy[3].ServiceAddress)

	// Once the store-level format is current, later writes are not migrated.
	require.NoError(t, ps.Put(1, "pod-0:7777", "pod-0:1111", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(2, "pod-1:7777", "pod-1:2222", fixedInstanceID(2), nil))
	require.NoError(t, m.Rehydrate())
	require.Equal(t, "pod-0:1111", m.PeerAddresses()[1].ServiceAddress)
	require.Equal(t, "pod-1:2222", m.PeerAddresses()[2].ServiceAddress)

	_, err = NewMembershipWithServicePort(
		ps,
		noopTransport{},
		noopPool{},
		testSelfNodeID,
		testSelfRaftAddr,
		testSelfServiceAddr,
		9999,
		fixedInstanceID(0x42),
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.NoError(t, err)

	current, err := ps.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "pod-0:1111", current[1].ServiceAddress)
	require.Equal(t, "pod-1:2222", current[2].ServiceAddress)
}

func TestMembership_PreservesCurrentPeerPortsOnStartup(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	require.NoError(t, ps.Put(1, "pod-0:7777", "pod-0:8891", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(2, "pod-1:7777", "pod-1:8892", fixedInstanceID(2), nil))
	session := ps.store.OpenWriteSession()
	require.NoError(t, session.SetBytes(membershipFormatKey, membershipFormatRevisionBytes(membershipFormatRevisionPeerPort)))
	require.NoError(t, session.Commit())

	m, err := NewMembershipWithServicePort(
		ps,
		noopTransport{},
		noopPool{},
		testSelfNodeID,
		testSelfRaftAddr,
		testSelfServiceAddr,
		9999,
		fixedInstanceID(0x42),
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.NoError(t, err)

	assert.Equal(t, "pod-0:8891", m.PeerAddresses()[1].ServiceAddress)
	assert.Equal(t, "pod-1:8892", m.PeerAddresses()[2].ServiceAddress)
}

func TestMembership_MigratesLegacyPortsWithRefreshedSelf(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	putLegacyPeer(t, ps, 1, "localhost:7777", "localhost:8888", fixedInstanceID(1))
	// The second member has the same public port, as in the supported
	// Operator-managed source cluster.
	putLegacyPeer(t, ps, 2, "localhost:7778", "localhost:8888", fixedInstanceID(2))
	putLegacyPeer(t, ps, testSelfNodeID, testSelfRaftAddr, "localhost:9999", fixedInstanceID(0x42))

	m, err := NewMembershipWithServicePort(
		ps,
		noopTransport{},
		noopPool{},
		testSelfNodeID,
		testSelfRaftAddr,
		"localhost:9999",
		9999,
		fixedInstanceID(0x42),
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.NoError(t, err)
	require.Equal(t, "localhost:9999", m.PeerAddresses()[1].ServiceAddress)
	require.Equal(t, "localhost:9999", m.PeerAddresses()[2].ServiceAddress)
	require.NoError(t, m.Rehydrate())
	revision, err := ps.membershipFormatRevision()
	require.NoError(t, err)
	require.Equal(t, membershipFormatRevisionPeerPort, revision)
	addresses, err := ps.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "localhost:9999", addresses[1].ServiceAddress)
	require.Equal(t, "localhost:9999", addresses[2].ServiceAddress)
	require.Equal(t, "localhost:9999", addresses[testSelfNodeID].ServiceAddress)
	restarted, err := NewMembershipWithServicePort(ps, noopTransport{}, noopPool{}, testSelfNodeID,
		testSelfRaftAddr, "localhost:9999", 9999, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.Equal(t, "localhost:9999", restarted.PeerAddresses()[2].ServiceAddress)
}

func TestMembership_FreshNodePreservesDistinctPeerPorts(t *testing.T) {
	t.Parallel()
	// Native-format rows are never rewritten. This is not an upgrade fixture.
	ps := newTestPeerStore(t)
	m, err := NewMembershipWithServicePort(ps, noopTransport{}, noopPool{}, testSelfNodeID,
		testSelfRaftAddr, "localhost:9999", 9999, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.NoError(t, m.MarkNativeFormat())
	require.NoError(t, ps.Put(1, "localhost:7777", "localhost:9999", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(2, "localhost:7778", "localhost:9998", fixedInstanceID(2), nil))
	require.NoError(t, m.Rehydrate())
	require.Equal(t, "localhost:9998", m.PeerAddresses()[2].ServiceAddress)
	revision, err := ps.membershipFormatRevision()
	require.NoError(t, err)
	require.Equal(t, membershipFormatRevisionPeerPort, revision)
}

func TestPeerStore_RejectsInvalidInstanceID(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	require.ErrorContains(t, ps.Put(1, "pod-0:7777", "pod-0:8888", nil, nil), "instance_id must be 16 bytes")
	require.ErrorContains(t, ps.Put(1, "pod-0:7777", "pod-0:8888", []byte("short"), nil), "instance_id must be 16 bytes")
}

func TestPeerStore_LoadAllRejectsPersistedInvalidInstanceID(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	session := ps.store.OpenWriteSession()
	require.NoError(t, session.SetProto(peerKey(1), &raftcmdpb.PeerAddress{
		NodeId:         1,
		RaftAddress:    "pod-0:7777",
		ServiceAddress: "pod-0:8888",
	}))
	require.NoError(t, session.Commit())

	_, err := ps.LoadAll()
	require.ErrorContains(t, err, "persisted peer 1 has invalid identity")
	var identityErr *invalidPeerIdentityError
	require.ErrorAs(t, err, &identityErr)
	require.Equal(t, uint64(1), identityErr.nodeID)
	require.ErrorIs(t, err, identityErr.cause, "storage wrappers must preserve the identity validation cause")
}

func TestNewMembershipRejectsInvalidSelfInstanceID(t *testing.T) {
	t.Parallel()

	_, err := NewMembership(
		newTestPeerStore(t),
		noopTransport{},
		noopPool{},
		testSelfNodeID,
		testSelfRaftAddr,
		testSelfServiceAddr,
		nil,
		logging.Testing(),
		NoopClusterPolicyProvider,
	)
	require.ErrorContains(t, err, "invalid self identity")
}

// TestPeerStore_PutOverwrites verifies that re-Putting the same NodeID
// replaces the previous entry (UpdateNode semantics: a peer that changes
// address gets the new value, not a duplicate).
func TestPeerStore_PutOverwrites(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	require.NoError(t, ps.Put(7, "old:7777", "old:8888", fixedInstanceID(7), nil))
	require.NoError(t, ps.Put(7, "new:7777", "new:8888", fixedInstanceID(8), nil))

	peers, err := ps.LoadAll()
	require.NoError(t, err)
	require.Len(t, peers, 1)
	require.Equal(t, "new:7777", peers[7].RaftAddress)
	require.Equal(t, "new:8888", peers[7].ServiceAddress)
	require.Equal(t, fixedInstanceID(8), peers[7].InstanceID)
}

func TestPeerStore_Delete(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	require.NoError(t, ps.Put(1, "a:1", "a:2", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(2, "b:1", "b:2", fixedInstanceID(2), nil))
	require.NoError(t, ps.Delete(1))

	peers, err := ps.LoadAll()
	require.NoError(t, err)
	require.Len(t, peers, 1)
	require.NotContains(t, peers, uint64(1))
	require.Contains(t, peers, uint64(2))
}

// TestPeerStore_DeleteAbsentIsNoop verifies that Delete on a non-existent
// NodeID does not error. ConfChange RemoveNode replays are legal in raft
// (duplicate apply), and a hard error would crash the FSM apply path.
func TestPeerStore_DeleteAbsentIsNoop(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	require.NoError(t, ps.Delete(42))

	peers, err := ps.LoadAll()
	require.NoError(t, err)
	require.Empty(t, peers)
}

// TestPeerStore_LoadAllEmpty is the cluster-first-boot case: no Put has
// run yet, LoadAll must return an empty map (not nil and not an error).
// NewNode relies on this to seed a non-nil node.peerAddresses cache.
func TestPeerStore_LoadAllEmpty(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	peers, err := ps.LoadAll()
	require.NoError(t, err)
	require.NotNil(t, peers)
	require.Empty(t, peers)
}

// TestPeerStore_KeyEncodingIsScoped pins the key layout to
// [ZoneClusterPersistent][SubGlobPeers][BE 8] so a future global-prefix addition (or
// a stray Put with a colliding sub-prefix) is caught by the test instead
// of silently entangling with peer iteration.
func TestPeerStore_KeyEncodingIsScoped(t *testing.T) {
	t.Parallel()

	k := peerKey(0x0102030405060708)
	require.Equal(t, []byte{
		dal.ZoneClusterPersistent,
		dal.SubGlobPeers,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
	}, k)
}

// TestMembership_WriteConfChange covers the EN-1413 follow-up fix for
// the "ConfChange lost across snapshot install" scenario: the FSM, in
// PrepareEntries, invokes this handler for every EntryConfChange* with
// the in-flight WriteSession. The peer mutation lands in the same
// Pebble batch as the surrounding business writes — atomic, idempotent
// across spool/WAL replay.
//
// The FSM handler writes ONLY to the supplied batch (no cache/transport
// side effect); the cache update is the responsibility of
// Node.finishReady once the entry is observed post-commit. This test
// therefore pins the three relevant transition types (Add / AddLearner
// / Remove) and the PromoteLearner registration replay by asserting
// the Pebble write via LoadAll after commit, and asserts that the
// in-memory cache is NOT touched by the handler.
func TestMembership_WriteConfChange(t *testing.T) {
	t.Parallel()

	m := newTestMembership(t)

	addCtx, err := MarshalConfChangeContext(ConfChangeContext{
		RaftAddress:    "pod-1:7777",
		ServiceAddress: "pod-1:8888",
		InstanceID:     fixedInstanceID(1),
	})
	require.NoError(t, err)

	addLearnerCtx, err := MarshalConfChangeContext(ConfChangeContext{
		RaftAddress:    "pod-2:7777",
		ServiceAddress: "pod-2:8888",
		InstanceID:     fixedInstanceID(2),
	})
	require.NoError(t, err)

	// apply runs the handler on a fresh WriteSession + commits it, so
	// the test exercises the same Pebble write path the FSM uses.
	apply := func(t *testing.T, cc *raftpb.ConfChangeV2, v2 bool) {
		t.Helper()

		data, err := proto.Marshal(cc)
		require.NoError(t, err)

		entry := &raftpb.Entry{
			Type: new(raftpb.EntryConfChangeV2),
			Data: data,
		}
		if !v2 {
			ccV1 := &raftpb.ConfChange{
				Type:    new(cc.GetChanges()[0].GetType()),
				NodeId:  new(cc.GetChanges()[0].GetNodeId()),
				Context: cc.GetContext(),
			}
			d, err := proto.Marshal(ccV1)
			require.NoError(t, err)

			entry = &raftpb.Entry{Type: new(raftpb.EntryConfChange), Data: d}
		}

		session := m.store.store.OpenWriteSession()
		require.NoError(t, m.WriteConfChange(entry, session))
		require.NoError(t, session.Commit())
	}

	apply(t, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeAddLearnerNode), NodeId: proto.Uint64(1)}},
		Context: addCtx,
	}, false)
	apply(t, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeAddLearnerNode), NodeId: proto.Uint64(2)}},
		Context: addLearnerCtx,
	}, true)

	got, err := m.store.LoadAll()
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, "pod-1:7777", got[1].RaftAddress)
	require.Equal(t, "pod-2:7777", got[2].RaftAddress)

	require.Empty(t, m.PeerAddresses(), "FSM handler must not touch the cache; finishReady owns that")

	// PromoteLearner repeats the registered payload, preserving the addresses
	// and identity even when replay runs without a populated cache.
	promoteCtx, err := MarshalConfChangeContext(ConfChangeContext{RaftAddress: "pod-2:7777", ServiceAddress: "pod-2:8888", InstanceID: fixedInstanceID(2), ProposalID: "promotion-42"})
	require.NoError(t, err)
	apply(t, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeAddNode), NodeId: proto.Uint64(2)}},
		Context: promoteCtx,
	}, true)

	got, err = m.store.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "pod-2:7777", got[2].RaftAddress)
	require.Equal(t, "pod-2:8888", got[2].ServiceAddress)
	require.Equal(t, fixedInstanceID(2), got[2].InstanceID)

	// Independently remove the stored projection and replay the same payload
	// to prove AddNode writes it, rather than only preserving existing bytes.
	require.NoError(t, m.store.Delete(2))
	apply(t, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeAddNode), NodeId: proto.Uint64(2)}},
		Context: promoteCtx,
	}, true)
	got, err = m.store.LoadAll()
	require.NoError(t, err)
	require.Equal(t, "pod-2:7777", got[2].RaftAddress)
	require.Equal(t, "pod-2:8888", got[2].ServiceAddress)
	require.Equal(t, fixedInstanceID(2), got[2].InstanceID)

	// RemoveNode → peer delete + mandatory blacklist write (EN-1045).
	removeCtx, err := MarshalConfChangeContext(ConfChangeContext{InstanceID: make([]byte, 16)})
	require.NoError(t, err)
	apply(t, &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{Type: new(raftpb.ConfChangeRemoveNode), NodeId: proto.Uint64(1)}},
		Context: removeCtx,
	}, true)

	got, err = m.store.LoadAll()
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.NotContains(t, got, uint64(1))
	require.Contains(t, got, uint64(2))

	require.Empty(t, m.PeerAddresses(), "FSM handler must not touch the cache; finishReady owns that")
}

// TestMembership_OnSnapshotInstalled exercises the EN-1413 async-
// snapshot-install fix. The Applier's OnSnapshotInstalled hook fires
// AFTER the leader's Pebble checkpoint has been swapped in. This test
// simulates that swap by mutating Pebble out-of-band, then invokes the
// hook and asserts the in-memory peer-address cache picks up the new
// contents.
func TestMembership_OnSnapshotInstalled(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	// Pre-swap state: cluster A had peer 7.
	require.NoError(t, ps.Put(7, "old:1", "old:2", fixedInstanceID(7), nil))
	require.NoError(t, ps.Put(testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), []uint32{99}))

	m, err := NewMembership(ps, noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	m.Start()
	require.Equal(t, "old:1", m.PeerAddresses()[7].RaftAddress)

	// Simulate a leader checkpoint restore: Pebble now has peers 1 + 3,
	// and no peer 7 (the source cluster A has been replaced by cluster B).
	require.NoError(t, ps.Delete(7))
	require.NoError(t, ps.Put(1, "new:1", "new:2", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(3, "new:3", "new:4", fixedInstanceID(3), nil))

	// Hook fires: cache must catch up to the new Pebble state.
	m.OnSnapshotInstalled()

	got := m.PeerAddresses()
	// Cache holds peers 1 + 3 from the leader's checkpoint, plus self
	// which OnSnapshotInstalled re-upserts to the locally-known truth.
	require.Len(t, got, 3, "stale peer 7 must be gone, peers 1+3 + self must be present")
	require.Equal(t, "new:1", got[1].RaftAddress)
	require.Equal(t, "new:3", got[3].RaftAddress)
	require.Equal(t, testSelfRaftAddr, got[testSelfNodeID].RaftAddress, "self must be re-upserted with local truth")
	require.Empty(t, got[testSelfNodeID].Capabilities, "snapshot refresh must not add capability evidence without a committed membership change")
	require.NotContains(t, got, uint64(7))
}

func TestMembershipRegisterSelfClearsStaleCapabilityEvidence(t *testing.T) {
	ps := newTestPeerStore(t)
	require.NoError(t, ps.Put(testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), []uint32{99}))
	m, err := NewMembership(ps, noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

	require.NoError(t, m.Register(testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), nil))
	peers, err := ps.LoadAll()
	require.NoError(t, err)
	require.Empty(t, peers[testSelfNodeID].Capabilities)
	require.Empty(t, m.PeerAddresses()[testSelfNodeID].Capabilities)
}

func TestMembershipLocalRefreshCannotAddCapabilityEvidence(t *testing.T) {
	t.Parallel()
	peerStore := newTestPeerStore(t)
	identity := fixedInstanceID(0x42)
	require.NoError(t, peerStore.Put(testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, identity, []uint32{1}))
	registry, err := NewMembership(peerStore, noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, identity, logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.NoError(t, registry.Register(testSelfNodeID, "new:7000", "new:8000", identity, []uint32{1, 2}))
	peers, err := peerStore.LoadAll()
	require.NoError(t, err)
	require.Equal(t, []uint32{1}, peers[testSelfNodeID].Capabilities)
	require.Equal(t, []uint32{1}, registry.PeerAddresses()[testSelfNodeID].Capabilities)
	require.Equal(t, "new:7000", peers[testSelfNodeID].RaftAddress)
	require.NoError(t, registry.Rehydrate())
	require.Equal(t, []uint32{1}, registry.PeerAddresses()[testSelfNodeID].Capabilities)
	require.NoError(t, peerStore.Put(testSelfNodeID, "snapshot:7000", "snapshot:8000", identity, nil))
	retained, err := peerStore.PutLocal(testSelfNodeID, "new:7000", "new:8000", identity, []uint32{1, 2})
	require.NoError(t, err)
	require.Empty(t, retained, "a snapshot's committed evidence, not the old cache, bounds local support")
}

func TestMembershipOnSnapshotInstalledRejectsUnsupportedActiveCapability(t *testing.T) {
	ps := newTestPeerStore(t)
	provider := func() (*commonpb.ClusterPolicy, error) {
		return &commonpb.ClusterPolicy{CapabilityActivations: []*commonpb.CapabilityActivation{{Id: 99, Active: true}}}, nil
	}
	m, err := NewMembership(ps, noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), provider)
	require.NoError(t, err)
	require.PanicsWithError(t, "snapshot requires unsupported capability: active capability 99 is not supported by this binary", m.OnSnapshotInstalled)
}

func TestMembership_SnapshotDonorCandidates(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	require.NoError(t, ps.Put(9, "peer-9:7000", "peer-9:8000", fixedInstanceID(9), nil))
	require.NoError(t, ps.Put(2, "peer-2:7000", "peer-2:8000", fixedInstanceID(2), nil))
	require.NoError(t, ps.Put(testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), nil))

	m, err := NewMembership(ps, noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

	require.Equal(t, []uint64{2, 9}, m.SnapshotDonorCandidates())
}

func TestMembership_OnSnapshotInstalledPanicsOnInvalidPeerIdentity(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	m, err := NewMembership(ps, noopTransport{}, noopPool{}, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

	// Simulate a leader checkpoint that replaced Pebble with an invalid peer
	// row after construction. Put cannot create this shape, so write through
	// the raw session just as a checkpoint swap would.
	session := ps.store.OpenWriteSession()
	require.NoError(t, session.SetProto(peerKey(1), &raftcmdpb.PeerAddress{
		NodeId:         1,
		RaftAddress:    "peer:7777",
		ServiceAddress: "peer:8888",
	}))
	require.NoError(t, session.Commit())

	require.Panics(t, m.OnSnapshotInstalled,
		"an installed checkpoint must not leave an identity-less configured member running")
}

// TestMembership_RehydrateAfterReplay covers the EN-1413 follow-up gap:
// WAL replay applies ConfChange entries to Pebble via WriteConfChange
// (FSM hot path) but does NOT touch the in-memory cache — finishReady,
// which owns that side effect on the normal Ready path, never runs for
// replayed entries. NewNode therefore calls Rehydrate after
// RecoverAndReplay so the recovered cache + transport match Pebble
// before the Raft node starts.
//
// This simulates the scenario: cache and transports loaded at boot from
// Pebble (peers 7 and 9), then "WAL replay" mutates Pebble out-of-band (peer
// 7's endpoints change, peer 9 is removed, and peers 1 and 3 are added), then
// Rehydrate must catch all three in-memory views up.
func TestMembership_RehydrateAfterReplay(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)

	require.NoError(t, ps.Put(7, "before:1", "before:2", fixedInstanceID(7), nil))
	require.NoError(t, ps.Put(9, "removed:1", "removed:2", fixedInstanceID(9), nil))

	raftTransport := &recordingTransport{peers: map[uint64]string{}}
	servicePool := &recordingPool{peers: map[uint64]string{}}
	m, err := NewMembership(ps, raftTransport, servicePool, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	m.Start()
	require.Equal(t, "before:1", m.PeerAddresses()[7].RaftAddress)
	require.Equal(t, "before:1", raftTransport.peers[7])
	require.Equal(t, "before:2", servicePool.peers[7])
	require.Equal(t, "removed:1", raftTransport.peers[9])
	require.Equal(t, "removed:2", servicePool.peers[9])

	// Simulate WAL replay: WriteConfChange wrote these rows directly to
	// Pebble without touching the cache.
	require.NoError(t, ps.Put(7, "after:7", "after:8", fixedInstanceID(7), nil))
	require.NoError(t, ps.Delete(9))
	require.NoError(t, ps.Put(1, "after:1", "after:2", fixedInstanceID(1), nil))
	require.NoError(t, ps.Put(3, "after:3", "after:4", fixedInstanceID(3), nil))

	require.NoError(t, m.Rehydrate())

	got := m.PeerAddresses()
	require.Len(t, got, 3, "replayed refresh of peer 7 + additions of 1 and 3 must reflect in cache")
	require.Equal(t, "after:1", got[1].RaftAddress)
	require.Equal(t, "after:3", got[3].RaftAddress)
	require.Equal(t, "after:7", got[7].RaftAddress)
	require.Equal(t, "after:7", raftTransport.peers[7],
		"post-replay Rehydrate must refresh the live Raft dial target")
	require.Equal(t, "after:8", servicePool.peers[7],
		"post-replay Rehydrate must refresh the live service dial target")
	require.NotContains(t, got, uint64(9), "replayed peer removal must leave the cache")
	require.NotContains(t, raftTransport.peers, uint64(9),
		"replayed peer removal must unwire the Raft transport")
	require.NotContains(t, servicePool.peers, uint64(9),
		"replayed peer removal must unwire the service pool")
}

// TestMembership_StartGate pins the Start-gated wiring behavior: any
// Set / Remove / Rehydrate that fires BEFORE Start mutates only the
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
	ps := newTestPeerStore(t)

	require.NoError(t, ps.Put(1, "pod-0:7777", "pod-0:8888", fixedInstanceID(1), nil))

	m, err := NewMembership(ps, transport, pool, testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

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
		newTestPeerStore(t),
		transport,
		pool,
		testSelfNodeID,
		testSelfRaftAddr,
		testSelfServiceAddr,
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
	// removals (Remove / Rehydrate deletion path).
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
	m, err := NewMembership(newTestPeerStore(t), transport, pool,
		testSelfNodeID, testSelfRaftAddr, testSelfServiceAddr, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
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

func TestPeerStore_PersistsCapabilityEvidenceWithIdentity(t *testing.T) {
	ps := newTestPeerStore(t)
	caps := []uint32{1, 2}
	identity := fixedInstanceID(0x7a)
	require.NoError(t, ps.Put(9, "raft:9", "service:9", identity, caps))

	rows, err := ps.LoadAll()
	require.NoError(t, err)
	row, ok := rows[9]
	require.True(t, ok)
	require.Equal(t, identity, row.InstanceID)
	require.Equal(t, caps, row.Capabilities)
}

// TestMembership_ReconcileAgainstConfState pins the boot-time cleanup
// pass that drops peers whose NodeID is no longer in the durable
// ConfState. This covers two crash windows: interrupted ForceRemoveNode
// (ConfState updated, Unregister not committed) and a restored backup
// carrying source-cluster peers without matching ConfState entries.
// Self is always kept, learners are honored, an empty ConfState clears
// everything except self, and a repeat call is a no-op.
func TestMembership_ReconcileAgainstConfState(t *testing.T) {
	t.Parallel()

	newSeeded := func(t *testing.T) *Membership {
		ps := newTestPeerStore(t)
		require.NoError(t, ps.Put(7, "self:1", "self:2", fixedInstanceID(7), nil))
		require.NoError(t, ps.Put(1, "voter1:1", "voter1:2", fixedInstanceID(1), nil))
		require.NoError(t, ps.Put(2, "voter2:1", "voter2:2", fixedInstanceID(2), nil))
		require.NoError(t, ps.Put(3, "learner:1", "learner:2", fixedInstanceID(3), nil))
		require.NoError(t, ps.Put(99, "stale:1", "stale:2", fixedInstanceID(99), nil))

		m, err := NewMembership(ps, noopTransport{}, noopPool{}, 7, "self:1", "self:2", fixedInstanceID(7), logging.Testing(), NoopClusterPolicyProvider)
		require.NoError(t, err)
		m.Start()

		return m
	}

	t.Run("drops stale voter", func(t *testing.T) {
		t.Parallel()
		m := newSeeded(t)

		require.NoError(t, m.ReconcileAgainstConfState(&raftpb.ConfState{
			Voters:   []uint64{1, 2, 7},
			Learners: []uint64{3},
		}))

		got := m.PeerAddresses()
		require.NotContains(t, got, uint64(99), "peer not in ConfState must be dropped")
		removed, err := m.IsRemoved(99, fixedInstanceID(99))
		require.NoError(t, err)
		require.False(t, removed, "unmarked stale rows may be later committed adds")
		require.Contains(t, got, uint64(1))
		require.Contains(t, got, uint64(2))
		require.Contains(t, got, uint64(3), "learner must be kept")
		require.Contains(t, got, uint64(7), "self must be kept")
	})

	t.Run("keeps self even when not in ConfState", func(t *testing.T) {
		t.Parallel()
		m := newSeeded(t)

		require.NoError(t, m.ReconcileAgainstConfState(&raftpb.ConfState{
			Voters: []uint64{1, 2},
		}))

		require.Contains(t, m.PeerAddresses(), uint64(7), "self must never be dropped by reconcile")
	})

	t.Run("empty ConfState keeps only self", func(t *testing.T) {
		t.Parallel()
		m := newSeeded(t)

		require.NoError(t, m.ReconcileAgainstConfState(&raftpb.ConfState{}))

		got := m.PeerAddresses()
		require.Len(t, got, 1, "empty ConfState must clear everything except self")
		require.Contains(t, got, uint64(7))
	})

	t.Run("idempotent second call", func(t *testing.T) {
		t.Parallel()
		m := newSeeded(t)

		cs := &raftpb.ConfState{Voters: []uint64{1, 2, 7}, Learners: []uint64{3}}
		require.NoError(t, m.ReconcileAgainstConfState(cs))
		before := m.PeerAddresses()

		require.NoError(t, m.ReconcileAgainstConfState(cs))
		require.Equal(t, before, m.PeerAddresses(), "second call must be a no-op")
	})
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

// TestMembership_DropRemovedPeersAbsentFrom pins the post-replay cleanup. WAL
// replay writes peer rows through FSM apply without touching the cache, so the
// boot-time reconcile cannot see them. A replayed refresh of a force-removed
// node must be dropped before Rehydrate, even when it changed the instance ID;
// a replayed addition whose ConfState update was lost in a crash must be kept,
// even for a node removed earlier under another identity.
func TestMembership_DropRemovedPeersAbsentFrom(t *testing.T) {
	t.Parallel()

	ps := newTestPeerStore(t)
	require.NoError(t, ps.Put(7, "self:1", "self:2", fixedInstanceID(7), nil))
	require.NoError(t, ps.Put(1, "voter1:1", "voter1:2", fixedInstanceID(1), nil))
	m, err := NewMembership(ps, noopTransport{}, noopPool{}, 7, "self:1", "self:2", fixedInstanceID(7), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	m.Start()

	// Nodes 2, 4 and 5 were force-removed: tombstone written, row deleted.
	for _, id := range []uint64{2, 4, 5} {
		require.NoError(t, ps.Put(id, "dead:1", "dead:2", fixedInstanceID(byte(id)), nil))
		require.NoError(t, m.UnregisterAndBlacklist(id, fixedInstanceID(byte(id)), 1))
	}
	cs := &raftpb.ConfState{Voters: []uint64{1, 7}}
	freshIdentity := func(id uint64) []byte {
		instance := fixedInstanceID(byte(id))
		instance[0] ^= 0xff

		return instance
	}

	// Replay rewrites:
	// - node 2's row with its removed identity (late refresh);
	// - node 4's row with a new identity (late refresh that changed it);
	// - node 5's row with a new identity, from a committed re-addition whose
	//   ConfState update was lost;
	// - node 3's row, a committed learner addition whose ConfState update
	//   was lost.
	require.NoError(t, ps.Put(2, "dead:3", "dead:4", fixedInstanceID(2), nil))
	require.NoError(t, ps.Put(4, "dead:3", "dead:4", freshIdentity(4), nil))
	require.NoError(t, ps.Put(5, "readded:1", "readded:2", freshIdentity(5), nil))
	require.NoError(t, ps.Put(3, "learner:1", "learner:2", fixedInstanceID(3), nil))

	replayedAdditions := map[uint64]struct{}{3: {}, 5: {}}
	require.NoError(t, m.DropRemovedPeersAbsentFrom(cs, replayedAdditions))
	require.NoError(t, m.Rehydrate())

	got := m.PeerAddresses()
	require.NotContains(t, got, uint64(2), "a replayed row of a removed identity must not be rehydrated")
	require.NotContains(t, got, uint64(4), "a replayed refresh of a removed node must not be rehydrated under a new identity")
	require.Contains(t, got, uint64(5), "a replayed re-addition under a new identity is not stale")
	require.Contains(t, got, uint64(3), "a row without a tombstone may be a committed addition")
	require.Contains(t, got, uint64(1))
	rows, err := ps.LoadAll()
	require.NoError(t, err)
	require.NotContains(t, rows, uint64(2))
	require.NotContains(t, rows, uint64(4))
}
