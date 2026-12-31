package bootstrap

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/fx"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	grpcadp "github.com/formancehq/ledger/v3/internal/adapter/grpc"
	backupapp "github.com/formancehq/ledger/v3/internal/application/backup"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/application/membership"
	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	clusterhealth "github.com/formancehq/ledger/v3/internal/infra/health"
	raftmembership "github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/otlplogs"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/reconciler"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/clusterbootstrappb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
	"github.com/formancehq/ledger/v3/internal/proto/snapshotpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/spool"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func provideRaftTransport(
	cfg Config,
	logger logging.Logger,
	raftPool *transport.ConnectionPool,
	meterProvider metric.MeterProvider,
) *node.DefaultTransport {
	return node.NewTransport(
		logger,
		raftPool,
		meterProvider,
		cfg.RaftConfig.NodeID,
		cfg.TransportConfig,
		cfg.ClusterID,
		cfg.RaftConfig.TransportBufferSize,
		cfg.RaftConfig.AdvertiseAddr,
		cfg.PeerServiceAdvertiseAddr(),
	)
}

func provideSnapshotFetcher(cfg Config, transport *node.DefaultTransport, logger logging.Logger) state.SnapshotFetcherProvider {
	return ctrl.GRPCSnapshotFetcherProvider(
		transport,
		logger,
		cfg.RaftConfig.NodeID,
		cfg.SnapshotSyncConfig.Parallelism,
		cfg.SnapshotSyncConfig.RetryCount,
		cfg.SnapshotSyncConfig.FileRetryCount,
	)
}

func provideApplier(
	cfg node.NodeConfig,
	logger logging.Logger,
	store *dal.Store,
	meterProvider metric.MeterProvider,
	sp *spool.Default,
	w *wal.DefaultWAL,
	snapshotFetcherProvider state.SnapshotFetcherProvider,
	machine *state.Machine,
	recovery *state.Recovery,
	synchronizer *state.Synchronizer,
	membership *raftmembership.Membership,
	localResponses node.LocalResponses,
) (*node.Applier, error) {
	return node.NewApplier(
		machine,
		recovery,
		synchronizer,
		sp,
		store,
		w,
		logger,
		meterProvider.Meter("raft.node"),
		cfg.CompactionMargin,
		cfg.ReplayBatchSize,
		snapshotFetcherProvider,
		membership,
		localResponses,
	)
}

// Recovery owns the Pebble read capability for boot/post-sync rehydrate.
// The FSM Machine never holds this capability — the structural guarantee
// of I1 depends on Recovery being the sole holder.
//
// We hydrate the Machine here (RecoverState) so the rest of the wiring
// — applier, node, background workers — observes the FSM at its
// recovered state. NewMachine deliberately skips this step so it does
// not perform any Pebble read itself.
func provideRecovery(machine *state.Machine, store *dal.Store) (*state.Recovery, error) {
	recovery := state.NewRecovery(machine, store)
	if err := recovery.RecoverState(); err != nil {
		return nil, fmt.Errorf("recovering FSM state at boot: %w", err)
	}

	return recovery, nil
}

// Synchronizer owns the IncomingRestoreFactory (prepare/install/cleanup
// sequence) and coordinates follower-sync from a leader checkpoint.
func provideSynchronizer(machine *state.Machine, recovery *state.Recovery, store *dal.Store) *state.Synchronizer {
	return state.NewSynchronizer(machine, recovery, dal.NewIncomingRestoreFactory(store))
}

func provideMembership(
	registry *wal.DefaultWAL,
	defaultTransport *node.DefaultTransport,
	servicePool *transport.ConnectionPool,
	cfg node.NodeConfig,
	durableStore *dal.Store,
	logger logging.Logger,
) (*raftmembership.Membership, error) {
	policyProvider := func() (*commonpb.CapabilityState, error) {
		return query.ReadCapabilityState(durableStore)
	}

	return raftmembership.NewMembership(registry, defaultTransport, servicePool, cfg.NodeID, cfg.InstanceID, logger, policyProvider)
}

// Provide events.Proposer from the Raft node (used by event emitter to replicate cursor).
// Events go through Builder.Run, which already holds the IndexTracker
// mutex around its proposer.Propose call. Wrapping the node in a
// LockedProposer would re-lock the same mutex (sync.Mutex is
// non-reentrant) and deadlock the emitter.
func provideEventsProposer(n *node.Node) events.Proposer {
	return n
}

func provideCache(cfg node.NodeConfig, store *dal.Store, meterProvider metric.MeterProvider) (*cache.Cache, error) {
	threshold := cfg.RotationThreshold
	if clusterState, err := query.ReadClusterState(store); err == nil && clusterState != nil {
		threshold = clusterState.GetConfig().GetRotationThreshold()
	}

	return cache.New(threshold, meterProvider.Meter("cache"))
}

func providePlanBuilder(cfg Config, n *node.Node, c *cache.Cache, attrs *attributes.Attributes, store *dal.Store, bloomFilters *bloom.FilterSet, logger logging.Logger) *plan.Builder {
	return plan.NewBuilder(n.IndexTracker(), c, attrs, store, bloomFilters, logger, cfg.MaxExecutionPlanSize)
}

func provideMachine(
	cfg Config,
	logger logging.Logger,
	store *dal.Store,
	meterProvider metric.MeterProvider,
	c *cache.Cache,
	attrs *attributes.Attributes,
	ks *keystore.KeyStore,
	ss *state.SharedState,
	eventNotifications *signal.Notifications,
	mirrorNotifications *signal.Notifications,
	indexNotifications *signal.Notifications,
	usageNotifications *signal.Notifications,
	bloomFilters *bloom.FilterSet,
) (*state.Machine, error) {
	machineStart := time.Now()

	// Fan-out: Machine emits to a single Notifier; FanOut dispatches
	// to the per-consumer Notifications (events, mirror, index, usage).
	fanOut := signal.NewFanOut(eventNotifications, mirrorNotifications, indexNotifications, usageNotifications)

	// Sub-objects built in-line so NewMachine receives them pre-built.
	registry := state.NewStateRegistry(c, attrs)
	snapshotter := state.NewCacheSnapshotter(logger, registry, bloomFilters)

	m, err := state.NewMachine(
		logger,
		registry,
		snapshotter,
		store, // FSMFileArtifacts
		dal.NewSentinelFactory(store, cfg.SentinelMode),
		meterProvider,
		ks,
		ss,
		fanOut,
		bloomFilters,
		"", // Audit key is loaded from replicated state during recovery.
		cfg.NumscriptCacheSize,
		raftmembership.ValidateConfChange,
	)
	if err != nil {
		return nil, err
	}

	logger.WithFields(map[string]any{
		"duration": time.Since(machineStart).String(),
	}).Infof("FSM Machine created")

	return m, nil
}

func provideNode(
	params struct {
		fx.In

		NodeConfig     node.NodeConfig
		Logger         logging.Logger
		Transport      *node.DefaultTransport
		MeterProvider  metric.MeterProvider
		WAL            *wal.DefaultWAL
		Applier        *node.Applier
		Machine        *state.Machine
		Recovery       *state.Recovery
		Synchronizer   *state.Synchronizer
		Membership     *raftmembership.Membership
		Store          *dal.Store
		LocalResponses node.LocalResponses
	},
) (nodeProvideResult, error) {
	params.NodeConfig.AdvertisedCapabilities = capabilities.IDsAsUint32(capabilities.SupportedIDs())
	// Check WAL emptiness before NewNode writes the initial snapshot.
	snapshot := params.WAL.SnapshotMetadata()

	_, confState, err := params.WAL.InitialState()
	if err != nil {
		return nodeProvideResult{}, fmt.Errorf("reading initial membership: %w", err)
	}
	freshStart := walFreshStart(len(confState.GetVoters()) == 0)
	params.Logger.WithFields(map[string]any{
		"freshStart":    freshStart,
		"walVoters":     confState.GetVoters(),
		"walLearners":   confState.GetLearners(),
		"snapshotIndex": snapshot.GetIndex(),
		"snapshotTerm":  snapshot.GetTerm(),
	}).Infof("WAL fresh start detection")

	n, err := node.NewNode(
		params.NodeConfig,
		params.Transport,
		params.Applier,
		params.Logger,
		params.MeterProvider.Meter("raft.node"),
		params.WAL,
		params.Machine,
		params.Recovery,
		params.Synchronizer,
		params.Membership,
		params.LocalResponses,
	)
	if err != nil {
		return nodeProvideResult{}, err
	}

	return nodeProvideResult{Node: n, FreshStart: freshStart}, nil
}

func provideTransportConfig(cfg Config) node.TransportConfig {
	return cfg.TransportConfig
}

func providePoolConfig(cfg Config) transport.PoolConfig {
	poolCfg := cfg.PoolConfig
	if cfg.ClusterSecret != "" {
		poolCfg.AuthToken = cfg.ClusterSecret
	}

	return poolCfg
}

func provideClientTLSPolicy(cfg Config, lc fx.Lifecycle, logger logging.Logger) (transport.TLSPolicy, error) {
	tlsCfg, reloader, err := ClientTLSConfig(cfg.TLSConfig)
	if err != nil {
		return transport.TLSPolicy{}, err
	}

	RegisterCertReloaderLifecycle(lc, reloader, logger)

	return transport.TLSPolicy{
		TLSConfig: tlsCfg,
		Strict:    cfg.TLSConfig.Mode != TLSModeOptional,
	}, nil
}

func provideMembershipService(n *node.Node, infraMembership *raftmembership.Membership, cfg Config, logger logging.Logger) *membership.Service {
	return membership.NewService(
		n, infraMembership, logger,
		cfg.RaftConfig.AdvertiseAddr,
		cfg.PeerServiceAdvertiseAddr(),
	)
}

// Bloom-rebuild dispatcher: the Machine signals on its
// BloomRebuildCh when a cluster-config change requires a rebuild;
// Recovery (which owns the Pebble reader) consumes that signal and
// invokes StartAsyncBloomPopulate. Without this dispatcher, the
// Machine would have to hold a reader itself, which would
// re-introduce the I1 hot-path read leak.
func registerBloomRebuildLifecycle(lc fx.Lifecycle, recovery *state.Recovery) {
	stop := make(chan struct{})
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			go recovery.DispatchBloomRebuilds(stop)

			return nil
		},
		OnStop: func(_ context.Context) error {
			close(stop)

			return nil
		},
	})
}

func registerJoinPreflight(
	lc fx.Lifecycle,
	cfg Config,
	logger logging.Logger,
	termination startupTerminationParams,
) {
	if !shouldRunJoinPreflight(cfg, logger) {
		return
	}

	hook := joinPreflightHook(cfg, logger)
	if termination.Termination != nil {
		hook = termination.Termination.hook(hook)
	}
	lc.Append(hook)
}

func registerTransportLifecycle(
	lc fx.Lifecycle,
	t *node.DefaultTransport,
	logger logging.Logger,
) {
	var wait func()

	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			wait = otlplogs.GoWait(func() {
				t.Start(context.WithoutCancel(ctx))
			}, logger)

			return nil
		},
		OnStop: func(ctx context.Context) error {
			logger.Infof("Stopping raft transport")

			err := t.Stop(ctx)
			wait()

			return err
		},
	})
}

func registerRaftTransportService(raftServer *grpcadp.RaftServer, transport *node.DefaultTransport) error {
	node.RegisterRaftTransportService(raftServer.GetServer(), transport)

	return nil
}

func registerClusterBootstrapService(raftServer *grpcadp.RaftServer, bootstrapServer clusterbootstrappb.ClusterBootstrapServiceServer) error {
	grpcadp.RegisterClusterBootstrapService(raftServer.GetServer(), bootstrapServer)

	return nil
}

func registerSnapshotService(lc fx.Lifecycle, raftServer *grpcadp.RaftServer, snapshotServiceServer snapshotpb.SnapshotServiceServer) error {
	grpcadp.RegisterSnapshotService(raftServer.GetServer(), snapshotServiceServer)
	registerSnapshotServiceLifecycle(lc, snapshotServiceServer)

	return nil
}

func registerLogIntegrityService(raftServer *grpcadp.RaftServer, service rafttransportpb.LogIntegrityServiceServer) {
	rafttransportpb.RegisterLogIntegrityServiceServer(raftServer.GetServer(), service)
}

func registerRaftHealthService(raftServer *grpcadp.RaftServer) error {
	hs := health.NewServer()
	healthpb.RegisterHealthServer(raftServer.GetServer(), hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	return nil
}

func registerRaftServerLifecycle(
	lc fx.Lifecycle,
	raftServer *grpcadp.RaftServer,
	logger logging.Logger,
	membership *raftmembership.Membership,
	shutdowner fx.Shutdowner,
) {
	lc.Append(grpcServerHook(grpcServerHookConfig{
		Server:          raftServer,
		Name:            "Raft gRPC server",
		Logger:          logger,
		AfterListen:     membership.Start,
		RequestShutdown: shutdownRequester(shutdowner),
	}))
}

func registerNodeObserver(
	n *node.Node,
	store *dal.Store,
	builder *plan.Builder,
	cfg Config,
	logger logging.Logger,
	eventsManager *events.Manager,
	mirrorManager *mirror.Manager,
	backupOrchestrator *backupapp.Orchestrator,
	healthChecker *clusterhealth.HealthChecker,
	reconciler *reconciler.Reconciler,
	forcedRemovals *forceRemovalReconciler,
) {
	n.SetObserver(node.NewObserver(func(event any) {
		switch e := event.(type) {
		case node.LeadershipChangeEvent:
			// Disk evidence is leader-term local. Invalidate it inline,
			// before admission can observe the new leadership term.
			healthChecker.OnLeadershipChange(e.IsLeader)

			// The backup orchestrator's OnLeadershipChange is cheap
			// (it just swaps a context) and must observe leadership
			// transitions IN ORDER: a stale goroutine landing
			// OnLeadershipChange(false) after a newer (true) would
			// leave leaderCtx cancelled while node.IsLeader()==true,
			// failing every subsequent Backup RPC with ctx
			// cancellation. Apply it inline.
			backupOrchestrator.OnLeadershipChange(e.IsLeader)

			// Record a leadership loss for the events / mirror
			// managers inline so it cannot be reordered behind a
			// later transition; a gain reaches them through
			// LeaderReadyEvent. The managers only update their
			// desired generation here; their lifecycle-owned loops
			// perform the potentially slow Pebble reconciliation
			// asynchronously.
			handleLeadershipChangeEvent(e, eventsManager, mirrorManager, logger)
		case node.LeaderReadyEvent:
			healthChecker.OnLeaderReady()
			// Record the ready generation before starting background work.
			handleLeaderReadyEvent(eventsManager, mirrorManager, logger)
			forcedRemovals.Trigger()
		case node.ForcedRemovalPersistedEvent:
			forcedRemovals.Trigger()
		default:
			logger.Errorf("Unknown observer event type: %T", event)
		}
	}))
}

func registerNodeLifecycle(lc fx.Lifecycle, node *node.Node, defaultTransport *node.DefaultTransport, membership *raftmembership.Membership, cfg Config, logger logging.Logger) (*node.Node, error) {
	lc.Append(nodeHook(node, logger))

	// A WAL that already joined the cluster must not take the learner
	// bootstrap path again. It does, however, need to publish the
	// capabilities of the restarted binary and any changed endpoints.
	// This hook runs after the Raft server, transport and node are live;
	// an UpdateNode for an existing voter may need that node to contribute
	// to the commit quorum.
	if shouldRunMembershipRefresh(cfg, logger) {
		lc.Append(membershipRefreshHook(cfg, membership, logger))
	}

	return node, nil
}

func registerMachineLifecycle(lc fx.Lifecycle, machine *state.Machine) {
	lc.Append(fx.Hook{
		OnStop: func(_ context.Context) error {
			machine.Close()

			return nil
		},
	})
}
