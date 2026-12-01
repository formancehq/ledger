package membership

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	inframembership "github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/spool"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

// newMembershipServiceNode runs a single voter through its real WAL, FSM, and
// orchestrate loops. A learner can be registered without a remote process:
// only the existing voter contributes to the registration's commit quorum.
func newMembershipServiceNode(t *testing.T) *Service {
	t.Helper()
	s, _, _ := newMembershipServiceNodeWithPool(t, nil)

	return s
}

func newMembershipServiceNodeWithPool(t *testing.T, gate node.ProposalAdmission) (*Service, *transport.ConnectionPool, *dal.Store) {
	t.Helper()
	require.Equal(t, wal.InstanceIDLen, inframembership.InstanceIDLen, "WAL and membership must agree on persisted identity length")

	logger := logging.Testing()
	meters := noop.NewMeterProvider()
	meter := meters.Meter("membership-service-test")
	w, err := wal.New(t.TempDir(), logger, meter)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	sp, err := spool.NewDefault(spool.DefaultSpoolConfig{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sp.Close()) })
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	pool := transport.NewConnectionPool(transport.TLSPolicy{}, transport.PoolConfig{})
	raftTransport := node.NewTransport(logger, pool, meters, 1, node.TransportConfig{
		Reception: []int{16, 16, 16}, Send: []int{16, 16, 16},
	}, "membership-service-test", 1024, "self:7777", "self:8888")
	transportDone := make(chan struct{})
	go func() {
		defer close(transportDone)
		raftTransport.Start(context.Background())
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, raftTransport.Stop(ctx))
		select {
		case <-transportDone:
		case <-ctx.Done():
			t.Error("membership transport did not stop")
		}
	})
	m, err := inframembership.NewMembership(inframembership.NewPeerStore(store), raftTransport, pool,
		1, "self:7777", "self:8888", []byte("self-instance-id"), logger, inframembership.NoopClusterPolicyProvider)
	require.NoError(t, err)

	c, err := cache.New(1000, nil)
	require.NoError(t, err)
	attrs := attributes.New()
	registry := state.NewStateRegistry(c, attrs)
	fsm, err := state.NewMachine(logger, registry, state.NewCacheSnapshotter(logger, registry, nil),
		store, dal.NewSentinelFactory(store, false), meters, nil, state.NewSharedState(),
		signal.NewNotifications(), nil, "membership-service-test", 0,
		func(entry *raftpb.Entry, session *dal.WriteSession) error { return m.WriteConfChange(entry, session) },
		state.NoopCapabilityPolicyCommitHandler)
	require.NoError(t, err)
	recovery := state.NewRecovery(fsm, store)
	require.NoError(t, recovery.RecoverState())
	synchronizer := state.NewSynchronizer(fsm, recovery, dal.NewIncomingRestoreFactory(store))
	responses := node.NewLocalResponses()
	applier, err := node.NewApplier(fsm, recovery, synchronizer, sp, store, w, logger, meter,
		0, 1000, nil, m, responses)
	require.NoError(t, err)
	var nodeOptions []node.NodeOption
	if gate != nil {
		nodeOptions = append(nodeOptions, node.WithProposalAdmission(gate))
	}
	n, err := node.NewNode(node.NodeConfig{
		NodeID: 1, AdvertiseAddr: "self:7777", ServiceAdvertiseAddr: "self:8888",
		// Keep the ConfChange retry window above its 500ms floor. The tests
		// run in a synctest bubble, so the long ticks cost no wall-clock time.
		InstanceID: []byte("self-instance-id"), TickInterval: 100 * time.Millisecond,
		ElectionTick: 15, HeartbeatTick: 10,
		ProcessingTickInterval: time.Millisecond, MaintenanceInterval: time.Hour,
	}, raftTransport, applier, logger, meter, w, fsm, recovery, synchronizer, m, responses, nodeOptions...)
	require.NoError(t, err)

	ready := make(chan struct{})
	runDone := make(chan struct{})
	var runErr error
	go func() {
		defer close(runDone)
		runErr = n.Run(context.Background(), ready)
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, n.Stop(ctx))
		select {
		case <-runDone:
			require.NoError(t, runErr)
		case <-ctx.Done():
			t.Error("membership node did not stop before its stores closed")
		}
	})
	select {
	case <-ready:
	case <-runDone:
		t.Fatalf("membership node exited before readiness: %v", runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("membership node did not become ready")
	}
	require.Eventually(t, n.IsLeader, 5*time.Second, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, n.WaitLeaderReady(ctx))

	builder := plan.NewBuilder(n.IndexTracker(), c, attrs, store, nil, logger, 0)

	return NewService(n, m, builder, logger, "public-self:7777", "public-self:8888"), pool, store
}

func TestForgetRemoved_RealRaftEntryIsCapabilityGatedAndExact(t *testing.T) {
	t.Parallel()
	var active atomic.Bool
	gate := func(_ context.Context, proposal *node.Proposal) error {
		decision := capabilities.Evaluate(
			capabilities.State{Activations: map[capabilities.CapabilityID]bool{capabilities.ForgetRemovedMemberV1: active.Load()}},
			proposal.RequiredCapabilities(), false,
			[]capabilities.Member{{NodeID: 1, Role: capabilities.Voter, Reachable: true, Capabilities: capabilities.SupportedIDs()}},
		)
		if !decision.Allowed {
			return capabilities.ErrActivationPending
		}

		return nil
	}
	s, _, store := newMembershipServiceNodeWithPool(t, gate)
	first := []byte("removed-instance")
	second := []byte("another-instance")
	seed := store.OpenWriteSession()
	require.NoError(t, s.infraMembership.PeerStore().MarkRemoved(seed, &raftcmdpb.RemovedMemberEntry{NodeId: 3, InstanceId: first, Reason: "consensus"}))
	require.NoError(t, s.infraMembership.PeerStore().MarkRemoved(seed, &raftcmdpb.RemovedMemberEntry{NodeId: 3, InstanceId: second, Reason: "consensus"}))
	require.NoError(t, seed.Commit())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorContains(t, s.ForgetRemoved(ctx, 1, []byte("self-instance-id")), "still a cluster member")
	require.ErrorIs(t, s.ForgetRemoved(ctx, 3, []byte("unknown-instance")), ErrRemovedIdentityNotFound)
	require.ErrorContains(t, s.ForgetRemoved(ctx, 0, first), "non-zero")
	require.ErrorContains(t, s.ForgetRemoved(ctx, 3, first[:15]), "16 bytes")
	require.ErrorIs(t, s.ForgetRemoved(ctx, 3, first), capabilities.ErrActivationPending)
	blocked, err := s.IsRemoved(3, first)
	require.NoError(t, err)
	require.True(t, blocked)
	active.Store(true)
	require.NoError(t, s.ForgetRemoved(ctx, 3, first))
	blocked, err = s.IsRemoved(3, first)
	require.NoError(t, err)
	require.False(t, blocked)
	blocked, err = s.IsRemoved(3, second)
	require.NoError(t, err)
	require.True(t, blocked)
}

func TestService_LearnerRegistrationCommitsAndPreservesCallerIntent(t *testing.T) {
	t.Parallel()

	for _, bootJoin := range []bool{false, true} {
		name := "administrative"
		if bootJoin {
			name = "boot join"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newMembershipServiceNode(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			register := func(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilities []uint32) error {
				if bootJoin {
					return s.JoinAsLearner(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilities)
				}

				return s.AddLearner(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilities)
			}
			require.NoError(t, register(ctx, 2, "peer:7777", "peer:8888", []byte("peer-instance-id"), nil))
			peers, err := s.ListPeers(ctx)
			require.NoError(t, err)
			require.Contains(t, peers, Peer{
				ID: 2, RaftAddress: "peer:7777", ServiceAddress: "peer:8888", InstanceID: []byte("peer-instance-id"),
			})

			// The existing voter has replicated its own no-op. An administrative
			// retry is idempotent, while a fresh-WAL boot against that progress
			// must report stale state, even with the same persisted identity.
			before := s.infraMembership.PeerAddresses()
			err = register(ctx, 1, "replacement:7777", "replacement:8888", []byte("self-instance-id"), nil)
			if bootJoin {
				require.ErrorIs(t, err, node.ErrNodeStaleProgress)
			} else {
				require.ErrorIs(t, err, node.ErrNodeAlreadyInCluster)
			}
			require.ErrorContains(t, err, "adding learner:")
			require.Equal(t, before, s.infraMembership.PeerAddresses(), "rejected registration must retain committed addresses")
		})
	}
}

func TestService_ListPeersReturnsCompleteIndependentSnapshot(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s := newMembershipServiceNode(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, s.AddLearner(ctx, 2, "peer:7777", "peer:8888", []byte("peer-instance-id"), nil))
		// A cached row alone must not leak into the configured member response.
		require.NoError(t, s.infraMembership.Set(3, "extra:7777", "extra:8888", []byte("extra-instanceid"), nil))
		want := []Peer{
			{ID: 1, RaftAddress: "public-self:7777", ServiceAddress: "public-self:8888", InstanceID: []byte("self-instance-id")},
			{ID: 2, RaftAddress: "peer:7777", ServiceAddress: "peer:8888", InstanceID: []byte("peer-instance-id")},
		}
		peers, err := s.ListPeers(ctx)
		require.NoError(t, err)
		require.ElementsMatch(t, want, peers)
		for i := range peers {
			peers[i].InstanceID[0] ^= 0xff
		}
		fresh, err := s.ListPeers(ctx)
		require.NoError(t, err)
		require.ElementsMatch(t, want, fresh, "caller mutation must not corrupt a later discovery response")
	})
}

func TestService_JoinAsLearnerPersistsEvidence(t *testing.T) {
	t.Parallel()

	s := newMembershipServiceNode(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	require.NoError(t, s.JoinAsLearner(ctx, 2, "peer:7777", "peer:8888", []byte("peer-instance-id"), []uint32{7, 9}))

	peer := s.infraMembership.PeerAddresses()[2]
	require.Equal(t, []uint32{7, 9}, peer.Capabilities)
	peers, err := s.ListPeers(ctx)
	require.NoError(t, err)
	require.Contains(t, peers, Peer{
		ID: 2, RaftAddress: "peer:7777", ServiceAddress: "peer:8888",
		InstanceID: []byte("peer-instance-id"), Capabilities: []uint32{7, 9},
	})
}

func TestService_AddLearnerWithCapabilitiesPersistsEvidence(t *testing.T) {
	t.Parallel()

	s := newMembershipServiceNode(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	require.NoError(t, s.AddLearner(ctx, 2, "peer:7777", "peer:8888", []byte("peer-instance-id"), []uint32{7, 9}))

	peer := s.infraMembership.PeerAddresses()[2]
	require.Equal(t, []uint32{7, 9}, peer.Capabilities)
}
