package bootstrap

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/fx"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/go-libs/v5/pkg/authn/oidc"
	oidcclient "github.com/formancehq/go-libs/v5/pkg/authn/oidc/client"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	grpcadp "github.com/formancehq/ledger/v3/internal/adapter/grpc"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	raftmembership "github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/reconciler"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/clusterbootstrappb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/snapshotpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

// walFreshStart indicates whether the WAL was empty before the node was created.
// It is used to decide whether a joining node needs to register as a learner.
type walFreshStart bool

// nodeProvideResult groups the outputs of the Node provider so we can also
// expose the WAL-fresh-start indicator through the fx dependency graph.
type nodeProvideResult struct {
	fx.Out

	Node       *node.Node
	FreshStart walFreshStart
}

// provideNodeConfig establishes the peer identity before exposing the Raft
// configuration to any dependent provider. In particular, provideWAL depends
// on node.NodeConfig (rather than the broader Config) so Fx cannot create WAL
// artifacts before INSTANCE_ID has been read or persisted.
func provideNodeConfig(cfg Config) (node.NodeConfig, error) {
	return buildNodeConfig(cfg)
}

func provideWAL(cfg node.NodeConfig, logger logging.Logger, meterProvider metric.MeterProvider) (*wal.DefaultWAL, error) {
	return wal.New(cfg.WalDir, logger, meterProvider.Meter("wal"))
}

// newClusterPolicyReconciler wires the leader-only policy maintenance into the
// generic periodic reconciler. Keeping this assembly in a named provider keeps
// the Fx graph readable while leaving the policy logic in dedicated helpers.
func newClusterPolicyReconciler(admission ctrl.Admission, store *dal.Store, builder *plan.Builder, cfg Config, raftNode *node.Node, logger logging.Logger) *reconciler.Reconciler {
	return reconciler.New(func(ctx context.Context) {
		if !raftNode.IsLeader() {
			return
		}
		if err := proposeAuditKeyIfNeeded(ctx, raftNode, builder, store); err != nil {
			logger.WithFields(map[string]any{"error": err}).Errorf("Audit key initialization failed; will retry")

			return
		}
		reconcileClusterPolicy(ctx, admission, store, cfg, raftNode.IsLeader, logger)
	}, clusterPolicyReconcileInterval)
}

type forceRemovalReconciler struct {
	*reconciler.Reconciler
}

func newForceRemovalReconciler(raftNode *node.Node, logger logging.Logger) *forceRemovalReconciler {
	return &forceRemovalReconciler{reconciler.New(func(ctx context.Context) {
		attempt, cancel := context.WithTimeout(ctx, clusterPolicyReconcileInterval)
		defer cancel()
		if err := raftNode.ReplicateForcedRemovals(attempt); err != nil && attempt.Err() == nil && !errors.Is(err, node.ErrNotLeader) && !errors.Is(err, node.ErrNodeSyncing) {
			logger.WithFields(map[string]any{"error": err}).Errorf("Forced membership removal replication will retry")
		}
	}, clusterPolicyReconcileInterval)}
}

// Module keeps the dependency graph and lifecycle registration order explicit.
// Providers retain their dependencies because construction can also append hooks;
// Fx starts hooks in append order and stops them in reverse order.
func Module() fx.Option {
	return fx.Options(
		transport.Module(),
		attributes.Module(),
		fx.Provide(
			fx.Annotate(provideRaftTransport, fx.ParamTags(``, ``, `name:"raft"`, ``)),
			provideMainStore,
			provideWAL,
			provideSpool,
			provideSnapshotFetcher,
			node.NewLocalResponses,
			provideApplier,
			provideRecovery,
			provideSynchronizer,
			// Membership wires the durable WAL routes to the transport and service pool.
			fx.Annotate(provideMembership, fx.ParamTags(``, ``, `name:"service"`, ``, ``, ``)),
			provideEventsProposer,
			provideCache,
			newCommittedBloomFilterSet,
			providePlanBuilder,
			fx.Annotate(provideMachine, fx.ParamTags(``, ``, ``, ``, ``, ``, ``, ``, `name:"events"`, `name:"mirror"`, `name:"index"`, `name:"usage"`, ``)),
			provideNode,
			buildResponseSigner,
			provideNodeConfig,
			provideTransportConfig,
			providePoolConfig,
			provideClientTLSPolicy,
			// RaftServer for internal inter-node communication (Raft transport + Snapshot)
			provideRaftServer,
			// ServiceServer for external client-facing API
			provideServiceServer,
			fx.Annotate(providePeerServiceServer, fx.ResultTags(`name:"peer"`)),
			// Provide a single AuthConfig used by gRPC and HTTP handlers.
			fx.Annotate(buildAuthConfig, fx.ParamTags(``, ``, `optional:"true"`)),
			provideRedactor,
			fx.Annotate(provideBucketService, fx.ParamTags(``, ``, ``, ``, ``, ``, ``, ``, ``, ``, `name:"service"`, ``, ``)),
			provideSnapshotService,
			provideLogIntegrityService,
			provideLogIntegrityObserver,
			provideDiskUsageCollector,
			provideMembershipService,
			provideBackupCredentialCipher,
			provideBackupOrchestrator,
			provideBackupWorker,
			provideBackupCleanup,
			fx.Annotate(provideClusterService, fx.ParamTags(``, ``, `name:"service"`, ``, ``, ``, ``, ``, ``, ``, ``, ``, ``, ``)),
			provideClusterBootstrapService,
			fx.Annotate(provideHealthChecker, fx.ParamTags(``, ``, `name:"service"`, ``, ``, ``)),
			keystore.NewKeyStore,
			state.NewSharedState,
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"events"`)),
			fx.Annotate(events.NewManager, fx.ParamTags(``, ``, ``, ``, ``, `name:"events"`, ``)),
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"mirror"`)),
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"index"`)),
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"usage"`)),
			fx.Annotate(provideMirrorManager, fx.ParamTags(``, ``, ``, ``, `name:"mirror"`, ``, ``)),
			// Provide mirror.Proposer from the Raft node
			provideMirrorProposer,
			// Read index store (Pebble) — always enabled
			provideReadStore,
			// One builder folds business and audit search indexes together.
			provideIndexBuilder,
			provideUsageStore,
			fx.Annotate(provideUsageBuilder, fx.ParamTags(``, ``, `name:"usage"`, ``, ``, ``)),
			provideHTTPHandler,
			provideHTTPBackend,
			provideAdmission,
			provideQueryCheckpointScheduler,
			fx.Annotate(provideControllers, fx.ParamTags(``, `name:"service"`, ``, ``, ``, ``, ``, ``, ``, ``)),
			provideGRPCHealthUpdater,
			provideControllerAdmission,
			newClusterPolicyReconciler,
			newForceRemovalReconciler,
		),
		fx.Decorate(decorateHTTPHandler),
		fx.Invoke(
			// Registered first so it runs last on stop: every injected listener
			// is released once the servers that adopted them have stopped. Every
			// binding is consumed in normal mode, so this is a safety net here
			// and the actual release in restore mode.
			registerBindingsLifecycle,
			registerStorageLifecycle,
			registerBloomRebuildLifecycle,
			// Join preflight: register this node as a learner on the
			// leader and fail fast on stale raft Progress. Registered FIRST
			// among the Raft startup hooks so its OnStart runs (and, on stale
			// Progress, aborts boot) BEFORE any hook that lets inbound Raft
			// traffic reach rawNode.Step — the Raft gRPC server start +
			// membership.Start() and node.Run() below. fx runs OnStart hooks in
			// Append order; keeping this registration ahead of those enforces the
			// ordering the fail-fast depends on. See joinPreflightHook for the
			// inbound-vs-outbound / no-deadlock rationale.
			registerJoinPreflight,
			registerTransportLifecycle,
			// Register Raft transport and Snapshot services on RaftServer (internal)
			registerRaftTransportService,
			registerClusterBootstrapService,
			registerSnapshotService,
			registerLogIntegrityService,
			// Register business services on ServiceServer (external)
			registerRaftHealthService,
			registerBucketService,
			registerClusterService,
			fx.Annotate(registerBucketService, fx.ParamTags(`name:"peer"`, ``)),
			fx.Annotate(registerClusterService, fx.ParamTags(`name:"peer"`, ``)),
			registerBackupCleanupLifecycle,
			registerBackupWorkerLifecycle,
			// Start Raft server (internal). Peer wiring (transport +
			// service pool) is owned by Membership; the initial wire
			// runs here in OnStart AFTER the local Raft gRPC server is
			// listening — that way ConnectionPool.AddPeer's optional-
			// TLS probe against a remote pod has a fair chance to
			// succeed. Post-Start, runtime Set / Remove wire inline.
			registerRaftServerLifecycle,
			// Wire the Raft observer for leadership and durable forced removals.
			// Membership owns transport / service-pool wiring.
			registerNodeObserver,
			registerNodeLifecycle,
			registerLogIntegrityLifecycle,
			// Start Service server (external).
			// Registered AFTER the Raft node so that fx stops it BEFORE the node
			// (fx runs OnStop in reverse order). This ensures the gRPC server
			// stops accepting client requests before the Raft node begins its
			// shutdown sequence, preventing requests from being processed while
			// the node is draining.
			registerServiceServerLifecycle,
			fx.Annotate(registerPeerServiceServerLifecycle, fx.ParamTags(``, `name:"peer"`, ``, ``)),
			// Join mode preflight is registered EARLIER (before the Raft
			// transport/server/node startup hooks) so it runs before any inbound
			// Raft traffic can be stepped — see registerJoinPreflight
			// above and joinPreflightHook for the ordering rationale.
			registerHTTPServerLifecycle,
			registerDiskUsageLifecycle,
			registerHealthCheckerLifecycle,
			registerGRPCHealthLifecycle,
			registerEventsLifecycle,
			registerMirrorLifecycle,
			registerClusterPolicyReconcilerLifecycle,
			registerForceRemovalLifecycle,
			registerIdempotencyEvictionLifecycle,
			registerQueryCheckpointLifecycle,
			registerMachineLifecycle,
			// Register Pebble read index metrics and unregister on stop.
			registerReadStoreMetrics,
			// Register Pebble usage store metrics and unregister on stop.
			registerUsageStoreMetrics,
			registerClusterPolicyMetricsLifecycle,
			fx.Annotate(registerIndexBuilderLifecycle, fx.ParamTags(``, ``, `name:"index"`)),
			registerUsageBuilderLifecycle,
		),
	)
}

// System producers stay in this file to retain the caller-attribution allowlist.
func provideQueryCheckpointScheduler(
	logger logging.Logger,
	machine *state.Machine,
	admissionHandler ctrl.Admission,
	raftNode *node.Node,
) *state.QueryCheckpointScheduler {
	return state.NewQueryCheckpointScheduler(
		logger,
		raftNode.IsLeader,
		machine.QueryCheckpointSchedule,
		func() error {
			_, err := admissionHandler.Admit(internalauth.WithSystemActor(context.Background(), commands.ComponentQueryCheckpoint), servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateQueryCheckpoint{
					CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
				},
			}))

			return err
		},
		machine.QueryCheckpointScheduleChanged(),
	)
}

func registerIdempotencyEvictionLifecycle(lc fx.Lifecycle, cfg Config, logger logging.Logger, raftNode *node.Node, store *dal.Store, machine *state.Machine, builder *plan.Builder) {
	if cfg.IdempotencyEvictionInterval > 0 {
		scheduler := state.NewIdempotencyEvictionScheduler(
			logger,
			raftNode.IsLeader,
			func(ctx context.Context, cutoffMicros uint64, lastScannedTimeIndexKey []byte, pebbleKeyHashes [][]byte) {
				proposal := commands.NewTechnicalCommand()
				proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentIdempotencyEvict)
				proposal.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{
					Kind: &raftcmdpb.TechnicalUpdate_IdempotencyEviction{
						IdempotencyEviction: &raftcmdpb.IdempotencyEviction{
							CutoffMicros:            cutoffMicros,
							PebbleKeyHashes:         pebbleKeyHashes,
							LastScannedTimeIndexKey: lastScannedTimeIndexKey,
						},
					},
				}}
				// ctx comes from the scheduler's loop and is
				// cancelled by Stop(). No bounded timeout: a
				// timeout firing after Raft has accepted the
				// proposal would force a retry on the next tick
				// with the same Pebble main-key hashes; the
				// applied FSM uses SingleDelete, whose
				// write-once/delete-once contract forbids
				// re-deleting an already-deleted key.
				//
				// applyIdempotencyEviction works through
				// Registry.Idempotency.Evict (no cache-keyed
				// Registry.Get); no preload needed. One
				// WriteOperation with nil Coverage so the runner
				// takes the fast path.
				operations := []plan.WriteOperation{{
					Target: &proposal.GetBatch().GetTechnicalUpdates()[0].CoverageBits,
				}}

				if err := proposeTechnical(ctx, builder, raftNode, proposal, operations); err != nil {
					logger.Errorf("Failed to propose idempotency eviction: %v", err)
				}
			},
			store,
			machine.Registry.Idempotency,
			cfg.IdempotencyEvictionInterval,
		)
		lc.Append(fx.Hook{
			OnStart: func(_ context.Context) error {
				scheduler.Start()

				return nil
			},
			OnStop: func(_ context.Context) error {
				scheduler.Stop()

				return nil
			},
		})
	}
}

// JoinAuthError is returned when a joining node is rejected by the target
// cluster's inter-node RaftServer with codes.Unauthenticated. This is always
// a cluster-secret misconfiguration (EN-1080): the join flow carries no user
// JWT, so the only credential in play is the shared cluster secret sent as a
// Bearer token. The error is fatal and never retried — looping on the same
// invalid configuration cannot succeed.
//
// It covers both inter-node join RPCs: peer discovery
// (ClusterBootstrapService.GetPeers, before the fx app starts, where PeerID
// is not yet known and stays 0) and learner registration
// (ClusterBootstrapService.JoinAsLearner, which carries the target PeerID).
type JoinAuthError struct {
	// PeerID identifies the rejecting cluster member. It is 0 during peer
	// discovery, where the joining node only knows the --join address.
	PeerID      uint64
	PeerAddress string
	// HasSecret reports whether this node was started with --cluster-secret.
	// It drives the actionable hint: a missing secret vs a mismatched one.
	HasSecret bool
	// Detail is the raw gRPC status message from the target for diagnostics.
	Detail string
}

func (e *JoinAuthError) Error() string {
	var hint string
	if e.HasSecret {
		hint = "this node was started with --cluster-secret, but the target cluster rejected it: " +
			"verify the secret matches the value configured on the existing cluster nodes"
	} else {
		hint = "this node was started without --cluster-secret, but the target cluster requires one: " +
			"set --cluster-secret to the value configured on the existing cluster nodes (and --tls-mode, which --cluster-secret requires)"
	}

	return fmt.Sprintf(
		"cluster join rejected by %s: inter-node authentication failed (%s); %s",
		joinTarget(e.PeerID, e.PeerAddress), e.Detail, hint,
	)
}

// JoinClusterIDError is returned when a joining node is rejected by the target
// cluster's inter-node RaftServer with codes.PermissionDenied: the cluster-id
// metadata it sent does not match the target's --cluster-id. Like
// JoinAuthError it is a configuration error, fatal and never retried, and it
// covers both inter-node join RPCs (PeerID is 0 during peer discovery).
type JoinClusterIDError struct {
	PeerID      uint64
	PeerAddress string
	// ClusterID is the value this node was started with.
	ClusterID string
	// Detail is the raw gRPC status message from the target for diagnostics.
	Detail string
}

func (e *JoinClusterIDError) Error() string {
	return fmt.Sprintf(
		"cluster join rejected by %s: cluster ID mismatch (%s); this node was started with --cluster-id %q: "+
			"set --cluster-id to the value configured on the existing cluster nodes",
		joinTarget(e.PeerID, e.PeerAddress), e.Detail, e.ClusterID,
	)
}

// joinTarget names the rejecting cluster member; peerID is 0 during peer
// discovery, where only the --join address is known.
func joinTarget(peerID uint64, address string) string {
	if peerID == 0 {
		return address
	}

	return fmt.Sprintf("peer %d (%s)", peerID, address)
}

// shouldRunJoinPreflight reports whether the join preflight (tryAddLearner)
// must run for this boot. It runs only for a node that is joining an existing
// cluster and has not yet recorded a successful join:
//
//   - Bootstrap nodes and nodes with no configured peers never join — they
//     ARE the seed of the cluster.
//   - A node whose WAL already carries the CLUSTER_JOINED marker has joined on
//     a previous boot; re-running tryAddLearner would propose a redundant
//     AddLearner for a node that is already a voter, racing leadership state.
//     The operator's StatefulSet entrypoint already gates --join on the same
//     marker; this check makes the safety hold regardless of how the binary is
//     invoked (e.g. an E2E framework that reuses instruments across restarts).
func shouldRunJoinPreflight(cfg Config, logger logging.Logger) bool {
	if cfg.RaftConfig.Bootstrap || len(cfg.RaftConfig.Peers) == 0 {
		return false
	}

	if wal.IsClusterJoined(cfg.RaftConfig.WalDir) {
		logger.Infof("CLUSTER_JOINED marker present, skipping learner registration")

		return false
	}

	return true
}

// shouldRunMembershipRefresh selects the normal-restart path. A fresh WAL is
// handled by joinPreflightHook. Restart peers come from recovered membership,
// so neither --join nor --bootstrap is required on subsequent boots.
func shouldRunMembershipRefresh(cfg Config, logger logging.Logger) bool {
	if !wal.IsClusterJoined(cfg.RaftConfig.WalDir) {
		return false
	}

	logger.Infof("CLUSTER_JOINED marker present, refreshing membership evidence")

	return true
}

func registerSnapshotServiceLifecycle(lc fx.Lifecycle, server snapshotpb.SnapshotServiceServer) {
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			grpcadp.StartSnapshotService(server)

			return nil
		},
		OnStop: func(_ context.Context) error {
			grpcadp.StopSnapshotService(server)

			return nil
		},
	})
}

func registerReadStoreMetricsLifecycle(lc fx.Lifecycle, store *readstore.Store, provider metric.MeterProvider) {
	registerMetricsLifecycle(lc, "readindex", func() (metric.Registration, error) {
		return store.RegisterMetrics(provider.Meter("readindex"))
	})
}

func registerUsageStoreMetricsLifecycle(lc fx.Lifecycle, store *usagestore.Store, provider metric.MeterProvider) {
	registerMetricsLifecycle(lc, "usagestore", func() (metric.Registration, error) {
		return store.RegisterMetrics(provider.Meter("usagestore"))
	})
}

func registerMetricsLifecycle(lc fx.Lifecycle, name string, register func() (metric.Registration, error)) {
	var registration metric.Registration
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			var err error
			registration, err = register()
			if err != nil {
				return fmt.Errorf("registering %s metrics: %w", name, err)
			}

			return nil
		},
		OnStop: func(_ context.Context) error {
			return registration.Unregister()
		},
	})
}

// joinPreflightHook builds the OnStart hook that registers this node as a
// learner on the leader (and fails fast on stale raft Progress, EN-1436).
//
// EN-1436 ordering (flemzord review on #1478): this hook MUST run BEFORE the
// node starts accepting/stepping inbound Raft traffic — i.e. before the Raft
// gRPC transport server begins serving, before membership.Start() wires the
// leader connection, and before node.Run() drains the recv queues into
// rawNode.Step. Otherwise, once the leader can reach this pod, it may deliver a
// stale MsgApp/heartbeat whose Commit points past our (empty) log and trip
// etcd-raft's "tocommit out of range" panic BEFORE this preflight returns the
// STALE_RAFT_PROGRESS fail-fast — losing exactly the race the fail-fast exists
// to prevent. Registering this hook earlier in the fx lifecycle guarantees its
// OnStart runs (and, on stale Progress, aborts boot) before any inbound Raft
// message can be stepped.
//
// This does NOT deadlock: the preflight reaches the leader over an OUTBOUND,
// short-lived gRPC client it dials itself (see tryAddLearner) — it depends on
// neither the local Raft gRPC server (inbound serving) nor the transport
// connection pool that membership.Start() wires. Only INBOUND stepping is
// gated behind the preflight; OUTBOUND dialing is always available because it
// is self-contained. Gating inbound-serving on an outbound-only preflight is
// therefore safe.
func joinPreflightHook(cfg Config, logger logging.Logger) fx.Hook {
	return fx.Hook{
		OnStart: func(ctx context.Context) error {
			cfg.RaftConfig.AdvertisedCapabilities = capabilities.IDsAsUint32(capabilities.SupportedIDs())
			logger.WithFields(map[string]any{
				"nodeID":         cfg.RaftConfig.NodeID,
				"raftAddress":    cfg.RaftConfig.AdvertiseAddr,
				"serviceAddress": cfg.PeerServiceAdvertiseAddr(),
			}).Infof("Join mode: requesting peer to add this node as learner (preflight, before Raft traffic)")

			return tryAddLearner(ctx, cfg, cfg.TLSConfig, logger)
		},
	}
}

// newMembershipPeerDialer builds the common outbound gRPC dialer used by the
// learner bootstrap and membership-refresh paths. Keeping credential and
// option construction in one place prevents those two startup paths from
// drifting while still allowing each call site to control connection lifetime.
func newMembershipPeerDialer(cfg Config, tlsCfg TLSConfig) (func(string) (*ggrpc.ClientConn, error), error) {
	creds, _, err := ClientTransportCredentials(tlsCfg)
	if err != nil {
		return nil, err
	}

	dialOpts := []ggrpc.DialOption{ggrpc.WithTransportCredentials(creds)}
	// Per-RPC credentials require transport security. Do not attach the
	// cluster secret to a plaintext membership call.
	if cfg.ClusterSecret != "" && tlsCfg.Mode != TLSModeDisabled {
		dialOpts = append(dialOpts, transport.BearerTokenDialOption(cfg.ClusterSecret))
	}

	return func(address string) (*ggrpc.ClientConn, error) {
		return ggrpc.NewClient(address, dialOpts...)
	}, nil
}

func membershipRefreshHook(cfg Config, membership *raftmembership.Membership, logger logging.Logger) fx.Hook {
	var cancel context.CancelFunc

	return fx.Hook{
		OnStart: func(ctx context.Context) error {
			cfg.RaftConfig.AdvertisedCapabilities = capabilities.IDsAsUint32(capabilities.SupportedIDs())
			cfg.RaftConfig.Peers = recoveredRefreshPeers(cfg.RaftConfig.NodeID, membership.PeerAddresses())
			if len(cfg.RaftConfig.Peers) == 0 {
				return nil // A single-member cluster has no remote membership to refresh.
			}
			logger.WithFields(map[string]any{
				"nodeID":         cfg.RaftConfig.NodeID,
				"raftAddress":    cfg.RaftConfig.AdvertiseAddr,
				"serviceAddress": cfg.PeerServiceAdvertiseAddr(),
			}).Infof("Restart mode: refreshing membership capabilities")

			// Perform one bounded synchronous attempt before the node starts serving. A
			// permanent rejection (for example a removed incarnation or invalid
			// identity) must abort startup rather than letting stale WAL membership
			// evidence escape into the cluster. Transient connectivity failures
			// (including Unavailable)
			// are handed to the background retry loop; permanent rejections remain
			// startup failures.
			err := tryRefreshMembershipForStartup(ctx, cfg, cfg.TLSConfig, logger)
			if err == nil {
				return nil
			}
			if !errors.Is(err, errMembershipRefreshTransient) {
				return err
			}

			refreshCtx, refreshCancel := context.WithCancel(context.Background()) // #nosec G118 -- The refresh runs after OnStart returns; OnStop owns cancellation.
			cancel = refreshCancel
			go func() {
				if err := tryRefreshMembership(refreshCtx, cfg, cfg.TLSConfig, logger); err != nil {
					// The leader-side reconciler keeps retrying transient evidence
					// until convergence.
					logger.WithFields(map[string]any{"error": err}).Errorf("Membership capability refresh failed; continuing with conservative evidence")
				}
			}()

			return nil
		},
		OnStop: func(context.Context) error {
			if cancel != nil {
				cancel()
			}

			return nil
		},
	}
}

func recoveredRefreshPeers(selfID uint64, addresses map[uint64]raftmembership.ConfChangeContext) []node.Peer {
	peers := make([]node.Peer, 0, len(addresses))
	for id, address := range addresses {
		if id != selfID && address.RaftAddress != "" {
			peers = append(peers, node.Peer{ID: id, Address: address.RaftAddress})
		}
	}

	return peers
}

const membershipRefreshStartupTimeout = 5 * time.Second

// tryRefreshMembershipForStartup gives the synchronous startup attempt a
// bounded context. A leader can accept a RefreshMembership RPC while a Raft
// proposal is waiting for a quorum; that proposal must not hold the lifecycle
// start hook until the process-wide startup deadline. Once this attempt times
// out, the caller can continue with conservative evidence and the lifecycle-
// owned retry loop can converge when quorum returns.
func tryRefreshMembershipForStartup(ctx context.Context, cfg Config, tlsCfg TLSConfig, logger logging.Logger) error {
	return tryRefreshMembershipForStartupWithTimeout(ctx, cfg, tlsCfg, logger, membershipRefreshStartupTimeout)
}

func tryRefreshMembershipForStartupWithTimeout(ctx context.Context, cfg Config, tlsCfg TLSConfig, logger logging.Logger, timeout time.Duration) error {
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err := tryRefreshMembershipOnce(attemptCtx, cfg, tlsCfg, logger)
	if err == nil {
		return nil
	}

	// Preserve lifecycle cancellation as a hard error. The bounded attempt's
	// expiry and a remote RPC deadline are transient while the lifecycle is live.
	if ctx.Err() == nil && (errors.Is(attemptCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
		return fmt.Errorf("%w: synchronous refresh attempt exceeded %s: %w", errMembershipRefreshTransient, timeout, err)
	}

	return err
}

// tryAddLearner attempts to register this node as a learner on an existing
// cluster, using the inter-node ClusterBootstrapService exposed on the
// RaftServer. It retries on transient errors (Unavailable, no leader)
// with exponential backoff, and treats AlreadyExists as success
// (idempotent join).
//
// It dials each peer's Raft address directly with a short-lived
// connection rather than reusing raftTransport's connection pool: the
// pool is populated by a separate fx OnStart hook whose ordering
// relative to ours is not guaranteed, and a missing pool entry would
// otherwise leave us spinning on every retry.
func tryAddLearner(ctx context.Context, cfg Config, tlsCfg TLSConfig, logger logging.Logger) error {
	peers := cfg.RaftConfig.Peers

	// EN-1045: attach this peer's identity UUID to the join RPC so the
	// leader can persist it in the peer row and refuse a rejoin from a
	// blacklisted (nodeID, instanceID) tuple later on.
	instanceID, err := wal.EnsureInstanceID(cfg.RaftConfig.WalDir)
	if err != nil {
		return fmt.Errorf("ensuring instance id for JoinAsLearner: %w", err)
	}

	req := &clusterbootstrappb.JoinAsLearnerRequest{
		NodeId:         cfg.RaftConfig.NodeID,
		RaftAddress:    cfg.RaftConfig.AdvertiseAddr,
		ServiceAddress: cfg.PeerServiceAdvertiseAddr(),
		InstanceId:     instanceID,
		Capabilities:   slices.Clone(cfg.RaftConfig.AdvertisedCapabilities),
	}

	dialPeer, err := newMembershipPeerDialer(cfg, tlsCfg)
	if err != nil {
		return fmt.Errorf("loading TLS credentials for learner registration: %w", err)
	}
	backoff := 500 * time.Millisecond
	maxBackoff := 5 * time.Second

	if cfg.ClusterID != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, node.MetadataKeyClusterID, cfg.ClusterID)
	}

	for {
		// Try each peer in order until one succeeds.
		for _, peer := range peers {
			conn, err := dialPeer(peer.Address)
			if err != nil {
				logger.WithFields(map[string]any{
					"peer":    peer.ID,
					"address": peer.Address,
					"error":   err,
				}).Infof("Failed to dial peer for learner registration, will retry")

				continue
			}

			client := clusterbootstrappb.NewClusterBootstrapServiceClient(conn)
			err = registerLearner(ctx, client, req)
			_ = conn.Close()

			if err == nil {
				logger.WithFields(map[string]any{
					"peer": peer.ID,
				}).Infof("Successfully registered as learner on the cluster")

				if markErr := wal.MarkClusterJoined(cfg.RaftConfig.WalDir); markErr != nil {
					return fmt.Errorf("marking cluster joined after learner registration: %w", markErr)
				}

				return nil
			}

			st, ok := status.FromError(err)
			if errors.Is(err, ErrStartupTerminated) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			// EN-1436: the leader detected this nodeID in its raft Progress
			// with a non-zero Match but we (the caller) have no CLUSTER_JOINED
			// marker on our WAL. The leader's Match for us points at state we
			// don't have, and the next MsgApp/heartbeat would trigger
			// etcd-raft's "tocommit out of range" panic. Fail fast with the
			// operator-actionable server message rather than retry, mark, or
			// silently crash-loop. The server message already contains the
			// exact remediation command; surface it verbatim as the fatal
			// reason.
			//
			// Match on the STALE_RAFT_PROGRESS ErrorInfo reason, not on the
			// bare FailedPrecondition code: the removed-member blacklist
			// rejection (EN-1045) is also FailedPrecondition but requires
			// a new identity, not `remove-node --force`. Conflating the two
			// would print misleading remediation. A blacklist rejection falls
			// through to the generic fatal handler below with its own message.
			if ok && st.Code() == codes.FailedPrecondition && isStaleRaftProgress(st) {
				logger.WithFields(map[string]any{
					"peer":   peer.ID,
					"nodeID": cfg.RaftConfig.NodeID,
					"reason": st.Message(),
				}).Errorf("STALE MEMBERSHIP on leader — operator action required to unblock rejoin")

				return fmt.Errorf("stale raft membership on the leader: %s", st.Message())
			}

			// AlreadyExists is the leader's answer when a previous attempt
			// already committed the ConfChange but its reply never reached us
			// (forwarding hop cut, process restarted before the marker was
			// written). The leader only returns it while its Progress.Match
			// for us is still 0 — i.e. before it replicated anything — so
			// treating it as success is safe; a non-zero Match is reported as
			// STALE_RAFT_PROGRESS above instead.
			if ok && st.Code() == codes.AlreadyExists {
				logger.WithFields(map[string]any{
					"nodeID": cfg.RaftConfig.NodeID,
				}).Infof("Already a cluster member, skipping learner registration")

				if markErr := wal.MarkClusterJoined(cfg.RaftConfig.WalDir); markErr != nil {
					return fmt.Errorf("marking cluster joined after AlreadyExists: %w", markErr)
				}

				return nil
			}

			// Unavailable is transient (no leader, node syncing, etc.) — retry.
			if ok && st.Code() == codes.Unavailable {
				logger.WithFields(map[string]any{
					"peer":  peer.ID,
					"error": err,
				}).Infof("JoinAsLearner unavailable, will retry")

				continue
			}

			// Unauthenticated is a hard configuration error, never transient:
			// the target cluster's RaftServer rejected our cluster-secret
			// bearer (missing, wrong, or malformed). Retrying with the same
			// invalid configuration can only loop forever, so fail fast with an
			// actionable message instead of leaking the opaque gRPC status
			// ("missing authorization metadata on Raft RPC", etc.) up the
			// bootstrap chain. EN-1080.
			if ok && st.Code() == codes.Unauthenticated {
				return &JoinAuthError{
					PeerID:      peer.ID,
					PeerAddress: peer.Address,
					HasSecret:   cfg.ClusterSecret != "",
					Detail:      st.Message(),
				}
			}

			// PermissionDenied is the RaftServer's cluster-id check: this
			// node's --cluster-id does not match the target cluster's. A
			// configuration error like Unauthenticated, reported the same way.
			if ok && st.Code() == codes.PermissionDenied {
				return &JoinClusterIDError{
					PeerID:      peer.ID,
					PeerAddress: peer.Address,
					ClusterID:   cfg.ClusterID,
					Detail:      st.Message(),
				}
			}

			// Non-transient error — fatal.
			return fmt.Errorf("failed to register as learner via peer %d (%s): %w", peer.ID, peer.Address, err)
		}

		// All peers returned transient errors. Back off and retry.
		logger.WithFields(map[string]any{
			"backoff": backoff.String(),
		}).Infof("All peers unavailable, retrying after backoff")

		select {
		case <-ctx.Done():
			return joinCancellation(ctx)
		case <-time.After(backoff):
		}

		backoff = min(backoff*2, maxBackoff)
	}
}

// tryRefreshMembership publishes this incarnation's current endpoints and
// capabilities through the leader. It is deliberately separate from
// tryAddLearner: a node with a populated WAL already owns Raft progress and
// must never be admitted through the empty-WAL learner path.
func tryRefreshMembership(ctx context.Context, cfg Config, tlsCfg TLSConfig, logger logging.Logger) error {
	backoff := 500 * time.Millisecond
	for {
		err := tryRefreshMembershipOnce(ctx, cfg, tlsCfg, logger)
		if err == nil || !errors.Is(err, errMembershipRefreshTransient) {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

var errMembershipRefreshTransient = errors.New("membership refresh temporarily unavailable")

func tryRefreshMembershipOnce(ctx context.Context, cfg Config, tlsCfg TLSConfig, logger logging.Logger) error {
	instanceID, err := wal.EnsureInstanceID(cfg.RaftConfig.WalDir)
	if err != nil {
		return fmt.Errorf("ensuring instance id for membership refresh: %w", err)
	}

	req := &clusterbootstrappb.RefreshMembershipRequest{
		NodeId:         cfg.RaftConfig.NodeID,
		RaftAddress:    cfg.RaftConfig.AdvertiseAddr,
		ServiceAddress: cfg.PeerServiceAdvertiseAddr(),
		InstanceId:     instanceID,
		Capabilities:   slices.Clone(cfg.RaftConfig.AdvertisedCapabilities),
	}

	dialPeer, err := newMembershipPeerDialer(cfg, tlsCfg)
	if err != nil {
		return fmt.Errorf("loading TLS credentials for membership refresh: %w", err)
	}
	if cfg.ClusterID != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, node.MetadataKeyClusterID, cfg.ClusterID)
	}

	var lastTransient error
	for _, peer := range cfg.RaftConfig.Peers {
		conn, dialErr := dialPeer(peer.Address)
		if dialErr != nil {
			logger.WithFields(map[string]any{"peer": peer.ID, "address": peer.Address, "error": dialErr}).Infof("Failed to dial peer for membership refresh")
			lastTransient = dialErr

			continue
		}

		_, callErr := clusterbootstrappb.NewClusterBootstrapServiceClient(conn).RefreshMembership(ctx, req)
		_ = conn.Close()
		if callErr == nil {
			logger.WithFields(map[string]any{"peer": peer.ID}).Infof("Successfully refreshed membership capabilities")

			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if !isRetryableMembershipRefreshError(callErr) {
			return fmt.Errorf("failed to refresh membership via peer %d (%s): %w", peer.ID, peer.Address, callErr)
		}
		lastTransient = callErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if lastTransient != nil {
		return fmt.Errorf("%w: %w", errMembershipRefreshTransient, lastTransient)
	}

	return errMembershipRefreshTransient
}

func isRetryableMembershipRefreshError(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}

	if st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded {
		return true
	}

	return false
}

// isStaleRaftProgress reports whether a FailedPrecondition status carries the
// EN-1436 STALE_RAFT_PROGRESS ErrorInfo reason, distinguishing a stale-raft-
// progress join rejection (remediation: `remove-node --force`) from the
// removed-member blacklist rejection (replacement with a new identity), which is
// also FailedPrecondition. Falls back to false when no matching detail is
// present so unrelated FailedPrecondition responses keep their generic handling.
func isStaleRaftProgress(st *status.Status) bool {
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == node.StaleRaftProgressReason {
			return true
		}
	}

	return false
}

// proposeAuditKeyIfNeeded generates a secret only on the leader side. The FSM
// commits the proposed bytes without using node-local randomness. The first
// committed value wins if leadership changes during initialization.
func proposeAuditKeyIfNeeded(ctx context.Context, n *node.Node, builder *plan.Builder, store *dal.Store) error {
	key, err := query.ReadAuditKey(store)
	if err != nil {
		return err
	}
	if key != nil {
		return nil
	}
	key, err = generateAuditKey()
	if err != nil {
		return err
	}
	proposal := commands.NewTechnicalCommand()
	proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterConfig)
	proposal.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{
		Kind: &raftcmdpb.TechnicalUpdate_AuditKey{AuditKey: key},
	}}
	if err := proposeTechnical(ctx, builder, n, proposal, []plan.WriteOperation{{Target: &proposal.GetBatch().TechnicalUpdates[0].CoverageBits}}); err != nil {
		return fmt.Errorf("proposing audit key: %w", err)
	}
	committed, err := query.ReadAuditKey(store)
	if err != nil {
		return err
	}
	if committed == nil {
		return errors.New("audit key proposal completed without persisted key")
	}

	return nil
}

func generateAuditKey() ([]byte, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generating audit key: %w", err)
	}

	return key, nil
}

// clusterPolicyReconcileInterval is how often the leader re-checks the applied
// cluster policy against the desired one. Short so a fresh leader commits the
// policy — and thereby opens write readiness — promptly.
const clusterPolicyReconcileInterval = time.Second

// reconcileClusterPolicy drives the replicated cluster policy toward the desired
// revision. It gates on leadership itself and is safe to call repeatedly: the
// generic reconciler invokes it on a ticker so a transient proposal failure
// self-heals on the next tick. AdmitClusterPolicy emits a configuration-only
// control; capability transitions have an independent durable lifecycle.
// The write-readiness gate exempts this non-business proposal.
func reconcileClusterPolicy(ctx context.Context, admission ctrl.Admission, store *dal.Store, cfg Config, isLeader func() bool, logger logging.Logger) {
	if !isLeader() {
		return
	}

	applied, err := query.ReadClusterPolicy(store)
	if err != nil {
		logger.WithFields(map[string]any{"error": err}).Errorf("Reading applied cluster policy for reconciliation")

		return
	}

	desired := desiredClusterPolicy(cfg, applied)

	// A stale leader must never overwrite newer configuration with local flags.
	appliedRev := applied.GetRevision()
	if applied != nil && appliedRev > cfg.ClusterPolicyRevision && !sameClusterPolicyConfiguration(applied, desired) {
		return
	}
	if applied != nil && appliedRev == cfg.ClusterPolicyRevision && !sameClusterPolicyConfiguration(applied, desired) {
		logger.Errorf("cluster policy revision %d conflicts with the configured policy; refusing to overwrite it", appliedRev)

		return
	}

	switch {
	case appliedRev > desired.GetRevision():
		// A newer policy is already applied; the FSM would reject this as stale.
		return
	case appliedRev == desired.GetRevision():
		// Same revision must carry the same payload; a divergence means the
		// control plane assigned one revision to two policies. Surface it and do
		// not re-propose (the FSM would reject it as a revision conflict).
		if applied != nil && !sameClusterPolicyConfiguration(applied, desired) {
			logger.Errorf("cluster policy revision %d is already applied with a different payload; bump --cluster-policy-revision to change it", appliedRev)
		}

		return
	}

	logger.Infof("Proposing cluster policy revision %d", desired.GetRevision())

	if _, err := admission.AdmitClusterPolicy(
		internalauth.WithSystemActor(ctx, commands.ComponentClusterPolicy),
		desired,
	); err != nil {
		// Transient (propose timeout, momentary write gate, leadership churn):
		// the next tick retries while this node stays leader.
		logger.WithFields(map[string]any{"error": err}).Errorf("Cluster policy proposal failed; will retry")
	}
}

// sameClusterPolicyConfiguration compares the operator-controlled fields while
// deliberately ignoring capability activations and their independent lifecycle.
// Configuration fields remain protected by the configured revision.
func sameClusterPolicyConfiguration(a, b *commonpb.ClusterPolicy) bool {
	if a == nil || b == nil {
		return a == b
	}

	left := a.CloneVT()
	right := b.CloneVT()
	left.Revision = 0
	right.Revision = 0

	return left.EqualVT(right)
}

// buildResponseSigner returns the Ed25519 response signer for the gRPC
// service plane.
//
//   - If --response-signing-key is not set, returns (nil, nil) — response
//     signing is opt-in and absence is a legitimate configuration.
//   - If the file IS configured but unreadable / invalid, returns
//     (nil, err) so fx aborts startup. Returning nil silently here would
//     fail-open: every response goes unsigned, clients running
//     VerifyResponseSignatures lose the authenticity guarantee, and the
//     deployment error (wrong path, bad permissions, corrupt seed) goes
//     unnoticed apart from one log line (#325).
//
// Mirrors the buildAuthConfig contract for Ed25519 auth keys.
func buildResponseSigner(cfg Config, logger logging.Logger) (*signing.ResponseSigner, error) {
	if cfg.ResponseSigningKeyFile == "" {
		return nil, nil //nolint:nilnil // no signer configured is a legitimate state
	}

	seed, err := signing.LoadSeedFromFile(cfg.ResponseSigningKeyFile)
	if err != nil {
		return nil, fmt.Errorf("loading response signing key from %q: %w", cfg.ResponseSigningKeyFile, err)
	}

	signer := signing.NewResponseSigner(seed)
	logger.WithFields(map[string]any{
		"key_id": signer.KeyID(),
	}).Infof("Response signing enabled")

	return signer, nil
}

// discoveryContext returns a context bounded by timeout when timeout > 0,
// or a background context with a no-op cancel when timeout <= 0 (preserving
// the legacy unbounded behavior for operators who opt out explicitly).
func discoveryContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.Background(), func() {}
	}

	return context.WithTimeout(context.Background(), timeout)
}

// TimeoutHTTPClient returns an *http.Client with Timeout set when timeout > 0,
// otherwise http.DefaultClient (which has no timeout). buildAuthConfig uses it
// to bound the JWKS reads performed by the OIDC remote keyset.
func TimeoutHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		return http.DefaultClient
	}

	return &http.Client{Timeout: timeout}
}

// buildAuthConfig constructs an AuthConfig from the server configuration and optional OIDC KeySet.
// If Ed25519 keys are configured, it creates a composite KeySet that handles both OIDC and EdDSA tokens.
// When auth is enabled with issuers and no external KeySet is injected, it discovers each issuer's
// OIDC configuration and verifies every token with the remote KeySet of the issuer it names.
// Scope mapping is loaded from file, env var, or defaults to the backward-compatible mapping.
func buildAuthConfig(cfg Config, logger logging.Logger, oidcKeySet oidc.KeySet) (internalauth.AuthConfig, error) {
	issuers := cfg.AuthConfig.TrustedIssuers()
	authCfg := internalauth.AuthConfig{
		Enabled: cfg.AuthConfig.Enabled,
		Issuers: issuers,
	}

	// Each discovery call and the keysets' JWKS reads are bounded by
	// OIDCDiscoveryTimeout so a slow or blackholed issuer cannot hang the process:
	// the context deadline bounds oidc.Discover, and the keyset's
	// http.Client.Timeout bounds JWKS fetches.
	if oidcKeySet == nil && cfg.AuthConfig.Enabled && len(issuers) > 0 {
		keySets := make(map[string]oidc.KeySet, len(issuers))
		for _, issuer := range issuers {
			ctx, cancel := discoveryContext(cfg.AuthConfig.OIDCDiscoveryTimeout)
			discovery, err := oidc.Discover(ctx, issuer, oidc.DiscoveryEndpoint)
			cancel()
			if err != nil {
				return authCfg, fmt.Errorf("discovering OIDC configuration for issuer %q: %w", issuer, err)
			}

			keySets[issuer] = oidcclient.NewRemoteKeySet(TimeoutHTTPClient(cfg.AuthConfig.OIDCDiscoveryTimeout), discovery.JwksURI)

			logger.WithFields(map[string]any{
				"issuer":   issuer,
				"jwks_uri": discovery.JwksURI,
			}).Infof("OIDC remote keyset configured via discovery")
		}

		oidcKeySet = internalauth.NewIssuerKeySet(keySets)
	}

	if cfg.AuthConfig.Ed25519KeysFile != "" {
		result, err := internalauth.LoadEd25519KeySet(cfg.AuthConfig.Ed25519KeysFile)
		if err != nil {
			return authCfg, fmt.Errorf("loading Ed25519 keys: %w", err)
		}

		authCfg.KeySet = internalauth.NewCompositeKeySet(result.KeySet, oidcKeySet)
		authCfg.Ed25519AllowedScopes = result.AllowedScopes
		authCfg.Ed25519SuperuserKeys = result.SuperuserKeys

		logger.WithFields(map[string]any{
			"keys_count":     len(result.AllowedScopes),
			"superuser_keys": len(result.SuperuserKeys),
			"enabled":        authCfg.Enabled,
		}).Infof("Ed25519 keys loaded")
	} else {
		authCfg.KeySet = oidcKeySet
	}

	// Load scope mapping: file > env var > default
	scopeMapping, err := loadScopeMapping(cfg, logger)
	if err != nil {
		return authCfg, err
	}

	if err := applyAnonymousScopes(scopeMapping, cfg.AuthConfig.AnonymousScopes, logger); err != nil {
		return authCfg, err
	}

	authCfg.ScopeMapping = scopeMapping
	authCfg.ClusterSecret = cfg.ClusterSecret

	return authCfg, nil
}

// loadScopeMapping loads the scope mapping from file, env var JSON, or defaults.
func loadScopeMapping(cfg Config, logger logging.Logger) (internalauth.ScopeMapping, error) {
	if cfg.AuthConfig.ScopeMappingFile != "" {
		mapping, err := internalauth.LoadScopeMappingFromFile(cfg.AuthConfig.ScopeMappingFile)
		if err != nil {
			return nil, fmt.Errorf("loading scope mapping file: %w", err)
		}

		logger.WithFields(map[string]any{
			"file":       cfg.AuthConfig.ScopeMappingFile,
			"keys_count": len(mapping),
		}).Infof("Custom scope mapping loaded from file")

		return mapping, nil
	}

	if cfg.AuthConfig.ScopeMappingJSON != "" {
		mapping, err := internalauth.ParseScopeMappingJSON([]byte(cfg.AuthConfig.ScopeMappingJSON))
		if err != nil {
			return nil, fmt.Errorf("parsing AUTH_SCOPE_MAPPING env var: %w", err)
		}

		logger.WithFields(map[string]any{
			"keys_count": len(mapping),
		}).Infof("Custom scope mapping loaded from env var")

		return mapping, nil
	}

	return internalauth.DefaultMapping(cfg.AuthConfig.Service), nil
}

// applyAnonymousScopes merges the --auth-anonymous-scopes CSV (if any) into
// the loaded scope mapping under the reserved "anonymous" key. Wildcards
// "*:read" / "*:write" are expanded to the matching granular scopes.
// An explicit "anonymous" entry already present in the mapping is overridden.
func applyAnonymousScopes(mapping internalauth.ScopeMapping, raw string, logger logging.Logger) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}

	parts := strings.Split(raw, ",")
	scopes := make([]internalauth.Scope, 0, len(parts))

	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}

		if expanded, ok := internalauth.ExpandWildcardScope(p); ok {
			scopes = append(scopes, expanded...)

			continue
		}

		scope := internalauth.Scope(p)
		if _, ok := internalauth.AllGranularScopes[scope]; !ok {
			return fmt.Errorf("unknown granular scope %q in --auth-anonymous-scopes", p)
		}

		scopes = append(scopes, scope)
	}

	mapping[internalauth.ScopeMappingAnonymousKey] = scopes

	logger.WithFields(map[string]any{
		"scopes_count": len(scopes),
	}).Infof("Anonymous scopes configured (requests without a bearer token will receive these)")

	return nil
}

// leadershipChangeManager is the event or mirror manager's view of leadership.
// Both learn of a gain through LeaderReadyEvent and of a loss through
// LeadershipChangeEvent. Readiness means the FSM has applied the new leader's
// no-op entry, so the store they read sink and mirror config from is current:
// a leader elected while its store is behind its Raft log (see
// node.shouldTickRaft) reaches readiness only after fetching a checkpoint and
// replaying its spool. Each manager's lifecycle-owned loop performs the
// potentially slow reconciliation and fences it against later generations.
//
// The backup orchestrator's OnLeadershipChange is intentionally NOT
// called through this path: it has no asynchronous reconciliation and is
// updated directly by the observer. See the observer's LeadershipChangeEvent
// branch.
type leadershipChangeManager interface {
	OnLeadershipChange(bool)
}

// handleLeadershipChangeEvent records a leadership loss for the managers. A
// gain is not recorded here; see handleLeaderReadyEvent.
func handleLeadershipChangeEvent(
	e node.LeadershipChangeEvent,
	eventsManager leadershipChangeManager,
	mirrorManager leadershipChangeManager,
	logger logging.Logger,
) {
	if e.IsLeader {
		return
	}

	logger.Infof("Lost leadership — tearing down event emitter and mirror workers")

	eventsManager.OnLeadershipChange(false)
	mirrorManager.OnLeadershipChange(false)
}

// handleLeaderReadyEvent records leadership for the managers once the leader's
// store is current. The model harness (tests/antithesis/run_model_test.sh)
// waits for the "Leader ready" log line before driving a node.
func handleLeaderReadyEvent(
	eventsManager leadershipChangeManager,
	mirrorManager leadershipChangeManager,
	logger logging.Logger,
) {
	logger.Infof("Leader ready — reconciling event emitter and mirror workers")

	eventsManager.OnLeadershipChange(true)
	mirrorManager.OnLeadershipChange(true)
}

func buildNodeConfig(cfg Config) (node.NodeConfig, error) {
	cfg.RaftConfig.DataDir = cfg.DataDir
	// Membership service addresses are used for inter-node forwarding and must
	// point at the authenticated peer listener, never the public API listener.
	cfg.RaftConfig.ServiceAdvertiseAddr = cfg.PeerServiceAdvertiseAddr()
	cfg.RaftConfig.SetDefaults()

	// EN-1045: establish this peer's identity UUID before any
	// membership plumbing runs. First boot generates and
	// persists it in INSTANCE_ID under WalDir; later boots
	// return the same value.
	instanceID, err := wal.EnsureInstanceID(cfg.RaftConfig.WalDir)
	if err != nil {
		return node.NodeConfig{}, fmt.Errorf("ensuring instance id: %w", err)
	}

	cfg.RaftConfig.InstanceID = instanceID

	return cfg.RaftConfig, nil
}
