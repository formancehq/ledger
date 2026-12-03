package bootstrap

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/fx"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/go-libs/v5/pkg/authn/oidc"
	oidcclient "github.com/formancehq/go-libs/v5/pkg/authn/oidc/client"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	otlpmetrics "github.com/formancehq/go-libs/v5/pkg/observe/metrics"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	grpcadp "github.com/formancehq/ledger/v3/internal/adapter/grpc"
	httpcompat "github.com/formancehq/ledger/v3/internal/adapter/http"
	"github.com/formancehq/ledger/v3/internal/application/admission"
	"github.com/formancehq/ledger/v3/internal/application/auditindexer"
	backupapp "github.com/formancehq/ledger/v3/internal/application/backup"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/application/indexbuilder"
	"github.com/formancehq/ledger/v3/internal/application/logintegrity"
	"github.com/formancehq/ledger/v3/internal/application/membership"
	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/application/usagebuilder"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	clusterhealth "github.com/formancehq/ledger/v3/internal/infra/health"
	"github.com/formancehq/ledger/v3/internal/infra/incarnationmigration"
	raftmembership "github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/diskusage"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/flightrecorder"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/otlplogs"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/network"
	"github.com/formancehq/ledger/v3/internal/pkg/reconciler"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/pkg/worker"
	"github.com/formancehq/ledger/v3/internal/proto/clusterbootstrappb"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/snapshotpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/spool"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

// walFreshStart indicates whether the WAL was empty before the node was created.
// It is used to decide whether a joining node needs to register as a learner.
type walFreshStart bool

// StartupMigrationContext carries command and process-signal cancellation to
// store construction, which happens before Fx starts its lifecycle hooks.
type StartupMigrationContext struct{ context.Context }

func publishCapabilityGate(membership *raftmembership.Membership, policy commonpb.ClusterPolicyReader) error {
	return membership.SetCapabilityGate(capabilities.ActiveIDsReader(policy))
}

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

func advertisedCapabilities(cfg Config) []uint32 {
	if cfg.RaftConfig.AdvertisedCapabilities != nil {
		return append([]uint32(nil), cfg.RaftConfig.AdvertisedCapabilities...)
	}

	return []uint32{
		uint32(capabilities.StrictAccountTypes),
		uint32(capabilities.StrictSigningKeyCreate),
		uint32(capabilities.AccountIncarnationWritesV1),
	}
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
		if policy, err := query.ReadClusterPolicy(store); err == nil {
			if err := raftNode.SetCapabilityGate(capabilities.MembershipRequiredIDs(policy)); err != nil {
				logger.WithFields(map[string]any{"error": err}).Errorf("Invalid capability gate in committed cluster policy")

				return
			}
		}
		if err := proposeAuditKeyIfNeeded(ctx, raftNode, builder, store); err != nil {
			logger.WithFields(map[string]any{"error": err}).Errorf("Audit key initialization failed; will retry")

			return
		}
		reconcileClusterPolicy(ctx, admission, store, cfg, raftNode.IsLeader, logger)
	}, clusterPolicyReconcileInterval)
}

func newCapabilityActivationReconciler(admission *admission.Admission, store *dal.Store, raftNode *node.Node, logger logging.Logger) *capabilityActivationReconciler {
	return &capabilityActivationReconciler{reconciler.New(func(ctx context.Context) {
		ctx = internalauth.WithSystemActor(ctx, commands.ComponentClusterPolicy)
		if !raftNode.IsLeader() {
			return
		}
		advertised, err := incarnationmigration.AdvertisedIDs(store)
		if err != nil {
			logger.WithFields(map[string]any{"error": err}).Errorf("Reading local capability evidence failed; activation will retry")

			return
		}
		if err := raftNode.RefreshSelfMembership(ctx, advertised); err != nil {
			logger.WithFields(map[string]any{"error": err}).Errorf("Capability evidence refresh failed; activation will retry")

			return
		}
		// The drain may be lifted only after every voter and learner has
		// converted its own store. Do not activate writes from software-only
		// evidence while another member is still migrating.
		ready, err := readyForAutomaticActivation(capabilities.AutomaticallyActivatedIDs(), raftNode.CapabilityMembers())
		if err != nil {
			logger.WithFields(map[string]any{"error": err}).Errorf("Checking account migration evidence failed; activation will retry")

			return
		}
		if len(ready) == 0 {
			return
		}
		if err := activateReadyCapabilities(ctx, admission.AdmitCapabilityTransition, store, raftNode.IsLeader, raftNode.CapabilityMembers, capabilities.AutomaticallyActivatedIDs()); err != nil {
			logger.WithFields(map[string]any{"error": err}).Errorf("Capability activation failed; will retry from committed policy")
		}
	}, clusterPolicyReconcileInterval)}
}

func Module() fx.Option {
	return fx.Options(
		transport.Module(),
		attributes.Module(),
		fx.Provide(
			fx.Annotate(func(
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
			}, fx.ParamTags(``, ``, `name:"raft"`, ``)),
			func(cfg Config, meterProvider metric.MeterProvider, logger logging.Logger, migrationCtx StartupMigrationContext) (*dal.Store, error) {
				store, err := dal.NewStore(
					cfg.DataDir,
					logger,
					meterProvider.Meter("pebble.runtime_store"),
					cfg.PebbleConfig,
				)
				if err != nil {
					return nil, err
				}

				if !cfg.Restore {
					logger.Infof("Validating persisted configuration...")

					configStart := time.Now()

					err := ValidateOrPersistConfig(store, cfg, logger, cfg.UnsafeSkipConfigValidation)
					if err != nil {
						_ = store.Close()

						return nil, fmt.Errorf("configuration safety check failed: %w", err)
					}

					logger.WithFields(map[string]any{
						"duration": time.Since(configStart).String(),
					}).Infof("Configuration validation done")
				}
				if !cfg.Restore {
					ctx := logging.ContextWithLogger(migrationCtx.Context, logger)
					if err := incarnationmigration.MigrateBeforeRaft(ctx, store); err != nil {
						_ = store.Close()

						return nil, fmt.Errorf("migrating local account incarnations before Raft startup: %w", err)
					}
				}

				return store, nil
			},
			provideWAL,
			func(cfg Config, logger logging.Logger) (*spool.Default, error) {
				return spool.NewDefault(spool.DefaultSpoolConfig{
					Dir:             filepath.Join(cfg.DataDir, "spool"),
					SegmentMaxBytes: cfg.SpoolSegmentMaxBytes,
					Logger: logger.WithFields(map[string]any{
						"cmp": "spool",
					}),
				})
			},
			func(cfg Config, transport *node.DefaultTransport, logger logging.Logger) state.SnapshotFetcherProvider {
				return ctrl.GRPCSnapshotFetcherProvider(
					transport,
					logger,
					cfg.RaftConfig.NodeID,
					cfg.SnapshotSyncConfig.Parallelism,
					cfg.SnapshotSyncConfig.RetryCount,
					cfg.SnapshotSyncConfig.FileRetryCount,
				)
			},
			node.NewLocalResponses,
			func(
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
			},
			// Recovery owns the Pebble read capability for boot/post-sync rehydrate.
			// The FSM Machine never holds this capability — the structural guarantee
			// of I1 depends on Recovery being the sole holder.
			//
			// We hydrate the Machine here (RecoverState) so the rest of the wiring
			// — applier, node, background workers — observes the FSM at its
			// recovered state. NewMachine deliberately skips this step so it does
			// not perform any Pebble read itself.
			func(machine *state.Machine, store *dal.Store, membership *raftmembership.Membership) (*state.Recovery, error) {
				recovery := state.NewRecovery(machine, store, state.WithStateRecovered(func(recovered *state.FSMState) error {
					if err := capabilities.ValidateSupportedActive(recovered.ClusterPolicy, capabilities.SupportedIDs()); err != nil {
						return err
					}

					return publishCapabilityGate(membership, recovered.ClusterPolicy.AsReader())
				}))
				if err := recovery.RecoverState(); err != nil {
					return nil, fmt.Errorf("recovering FSM state at boot: %w", err)
				}

				return recovery, nil
			},
			// Synchronizer owns the IncomingRestoreFactory (prepare/activate/restore
			// sequence) and coordinates follower-sync from a leader checkpoint.
			func(machine *state.Machine, recovery *state.Recovery, store *dal.Store) *state.Synchronizer {
				return state.NewSynchronizer(machine, recovery, dal.NewIncomingRestoreFactory(store))
			},
			// PeerStore persists Raft cluster membership in Pebble under
			// [ZoneClusterPersistent][SubGlobPeers] (EN-1413). Membership wraps it
			// with the in-memory cache, owns the transport / service-pool
			// wiring, and is injected into Applier and Machine via their
			// constructors.
			raftmembership.NewPeerStore,
			fx.Annotate(func(
				peerStore *raftmembership.PeerStore,
				defaultTransport *node.DefaultTransport,
				servicePool *transport.ConnectionPool,
				cfg node.NodeConfig,
				durableStore *dal.Store,
				appCfg Config,
				logger logging.Logger,
			) (*raftmembership.Membership, error) {
				policyProvider := func() (*commonpb.ClusterPolicy, error) {
					return query.ReadClusterPolicy(durableStore)
				}

				return raftmembership.NewMembershipWithServicePort(peerStore, defaultTransport, servicePool, cfg.NodeID, cfg.AdvertiseAddr, appCfg.PeerServiceAdvertiseAddr(), appCfg.PeerGRPCPort(), cfg.InstanceID, logger, policyProvider)
			}, fx.ParamTags(``, ``, `name:"service"`, ``, ``, ``, ``)),
			// Provide events.Proposer from the Raft node (used by event emitter to replicate cursor).
			// Events go through Builder.Run, which already holds the IndexTracker
			// mutex around its proposer.Propose call. Wrapping the node in a
			// LockedProposer would re-lock the same mutex (sync.Mutex is
			// non-reentrant) and deadlock the emitter.
			func(n *node.Node) events.Proposer {
				return n
			},
			func(cfg node.NodeConfig, store *dal.Store, meterProvider metric.MeterProvider) (*cache.Cache, error) {
				threshold := cfg.RotationThreshold
				if clusterState, err := query.ReadClusterState(store); err == nil && clusterState != nil {
					threshold = clusterState.GetConfig().GetRotationThreshold()
				}

				return cache.New(threshold, meterProvider.Meter("cache"))
			},
			newCommittedBloomFilterSet,
			func(cfg Config, n *node.Node, c *cache.Cache, attrs *attributes.Attributes, store *dal.Store, bloomFilters *bloom.FilterSet, logger logging.Logger) *plan.Builder {
				return plan.NewBuilder(n.IndexTracker(), c, attrs, store, bloomFilters, logger, cfg.MaxExecutionPlanSize)
			},
			fx.Annotate(func(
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
				membership *raftmembership.Membership,
			) (*state.Machine, error) {
				machineStart := time.Now()

				// Fan-out: Machine emits to a single Notifier; FanOut dispatches
				// to the per-consumer Notifications (events, mirror, index, usage).
				fanOut := signal.NewFanOut(eventNotifications, mirrorNotifications, indexNotifications, usageNotifications)

				// Sub-objects built in-line so NewMachine receives them pre-built.
				registry := state.NewStateRegistry(c, attrs)
				snapshotter := state.NewCacheSnapshotter(logger, registry, bloomFilters)

				var machine *state.Machine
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
					func(entry *raftpb.Entry, session *dal.WriteSession) error {
						var policy *commonpb.ClusterPolicy
						if machine != nil {
							policy = machine.ClusterPolicy()
						}

						return membership.WriteConfChange(entry, session, policy)
					},
					func(policy commonpb.ClusterPolicyReader) {
						if err := publishCapabilityGate(membership, policy); err != nil {
							logger.WithFields(map[string]any{"error": err}).Errorf("Publishing committed capability policy failed")
						}
					},
				)
				if err != nil {
					return nil, err
				}
				machine = m

				logger.WithFields(map[string]any{
					"duration": time.Since(machineStart).String(),
				}).Infof("FSM Machine created")

				return m, nil
			}, fx.ParamTags(``, ``, ``, ``, ``, ``, ``, ``, `name:"events"`, `name:"mirror"`, `name:"index"`, `name:"usage"`, ``, ``)),
			func(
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
				advertised, err := incarnationmigration.AdvertisedIDs(params.Store)
				if err != nil {
					return nodeProvideResult{}, err
				}
				params.NodeConfig.AdvertisedCapabilities = advertised
				// Check WAL emptiness before NewNode writes the initial snapshot.
				snapshot, err := params.WAL.Snapshot()
				if err != nil {
					return nodeProvideResult{}, fmt.Errorf("reading WAL snapshot: %w", err)
				}

				freshStart := walFreshStart(len(snapshot.GetMetadata().GetConfState().GetVoters()) == 0)
				params.Logger.WithFields(map[string]any{
					"freshStart":    freshStart,
					"walVoters":     snapshot.GetMetadata().GetConfState().GetVoters(),
					"walLearners":   snapshot.GetMetadata().GetConfState().GetLearners(),
					"snapshotIndex": snapshot.GetMetadata().GetIndex(),
					"snapshotTerm":  snapshot.GetMetadata().GetTerm(),
				}).Infof("WAL fresh start detection")

				var raftNode *node.Node
				proposalAdmission := func(_ context.Context, proposal *node.Proposal) error {
					policy, err := query.ReadClusterPolicy(params.Store)
					if err != nil {
						return fmt.Errorf("reading cluster capability policy before Raft proposal: %w", err)
					}
					if raftNode == nil {
						return errors.New("raft proposal gate is not initialized")
					}
					// Take one immutable membership snapshot for both policy checks.  The
					// gate runs under the serialized proposal/index boundary; taking two
					// snapshots here needlessly doubles lock, map-copy and allocation cost.
					members := raftNode.CapabilityMembers()

					return validateProposalCapabilityAdmission(policy, proposal, members)
				}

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
					node.WithProposalAdmission(proposalAdmission),
				)
				if err != nil {
					return nodeProvideResult{}, err
				}
				raftNode = n

				return nodeProvideResult{Node: n, FreshStart: freshStart}, nil
			},
			buildResponseSigner,
			provideNodeConfig,
			func(cfg Config) node.TransportConfig {
				return cfg.TransportConfig
			},
			func(cfg Config) transport.PoolConfig {
				poolCfg := cfg.PoolConfig
				if cfg.ClusterSecret != "" {
					poolCfg.AuthToken = cfg.ClusterSecret
				}

				return poolCfg
			},
			func(cfg Config, lc fx.Lifecycle, logger logging.Logger) (transport.TLSPolicy, error) {
				tlsCfg, reloader, err := ClientTLSConfig(cfg.TLSConfig)
				if err != nil {
					return transport.TLSPolicy{}, err
				}

				RegisterCertReloaderLifecycle(lc, reloader, logger)

				return transport.TLSPolicy{
					TLSConfig: tlsCfg,
					Strict:    cfg.TLSConfig.Mode != TLSModeOptional,
				}, nil
			},
			// RaftServer for internal inter-node communication (Raft transport + Snapshot)
			func(cfg Config, lc fx.Lifecycle, logger logging.Logger, bindings network.Bindings) (*grpcadp.RaftServer, error) {
				_, raftPort, err := net.SplitHostPort(cfg.RaftConfig.BindAddr)
				if err != nil {
					return nil, fmt.Errorf("invalid bind address format: %w", err)
				}

				port, err := strconv.Atoi(raftPort)
				if err != nil {
					return nil, fmt.Errorf("invalid port in bind address: %w", err)
				}

				tlsCfg, reloader, err := ServerTLSConfig(cfg.TLSConfig)
				if err != nil {
					return nil, fmt.Errorf("loading TLS config for raft server: %w", err)
				}

				RegisterCertReloaderLifecycle(lc, reloader, logger)

				return grpcadp.NewRaftServer(port, logger, tlsCfg, cfg.TLSConfig.Mode.AllowsPlaintext(), cfg.ClusterSecret,
					listenerOptions(bindings.Raft)...)
			},
			// ServiceServer for external client-facing API
			func(cfg Config, lc fx.Lifecycle, logger logging.Logger, bindings network.Bindings, authCfg internalauth.AuthConfig) (*grpcadp.ServiceServer, error) {
				tlsCfg, reloader, err := ServerTLSConfig(cfg.TLSConfig)
				if err != nil {
					return nil, fmt.Errorf("loading TLS config for service server: %w", err)
				}

				RegisterCertReloaderLifecycle(lc, reloader, logger)

				return grpcadp.NewServiceServer(grpcadp.ServiceAuthPolicyPublic, authCfg, "", cfg.GRPCPort, logger, cfg.Debug, cfg.GRPCSlowThreshold, tlsCfg, cfg.TLSConfig.Mode.AllowsPlaintext(),
					listenerOptions(bindings.Service)...)
			},
			fx.Annotate(func(cfg Config, lc fx.Lifecycle, logger logging.Logger, authCfg internalauth.AuthConfig, bindings network.Bindings) (*grpcadp.ServiceServer, error) {
				tlsCfg, reloader, err := ServerTLSConfig(cfg.TLSConfig)
				if err != nil {
					return nil, fmt.Errorf("loading TLS config for peer service server: %w", err)
				}

				RegisterCertReloaderLifecycle(lc, reloader, logger)

				peerPort := cfg.PeerGRPCPort()
				// Tests that inject the public listener without a peer binding use
				// an ephemeral peer port to avoid sharing the production default.
				if bindings.Service != nil && bindings.Peer == nil {
					peerPort = 0
				}

				return grpcadp.NewServiceServer(grpcadp.ServiceAuthPolicyPeer, authCfg, "", peerPort, logger, cfg.Debug, cfg.GRPCSlowThreshold, tlsCfg, cfg.TLSConfig.Mode.AllowsPlaintext(), listenerOptions(bindings.Peer)...)
			}, fx.ResultTags(`name:"peer"`)),
			// Provide a single AuthConfig used by gRPC and HTTP handlers.
			fx.Annotate(buildAuthConfig, fx.ParamTags(``, ``, `optional:"true"`)),
			fx.Annotate(func(cfg Config, logger logging.Logger, c ctrl.Controller, localCtrl *ctrl.DefaultController, s *dal.Store, rs *readstore.Store, attrs *attributes.Attributes, ss *state.SharedState, respSigner *signing.ResponseSigner, meterProvider metric.MeterProvider, n *node.Node, servicePool *transport.ConnectionPool, info version.Info) servicepb.BucketServiceServer {
				return grpcadp.NewBucketServiceServer(logger, c, localCtrl, s, rs, attrs, ss, respSigner, cfg.QueryProfileThreshold, cfg.ClusterID, meterProvider, n, servicePool, info)
			}, fx.ParamTags(``, ``, ``, ``, ``, ``, ``, ``, ``, ``, ``, `name:"service"`, ``)),
			func(cfg Config, logger logging.Logger, s *dal.Store, applier *node.Applier) snapshotpb.SnapshotServiceServer {
				return grpcadp.NewSnapshotServiceServer(logger, s, cfg.SnapshotSyncConfig.SessionTTL, applier)
			},
			func(s *dal.Store, applier *node.Applier) rafttransportpb.LogIntegrityServiceServer {
				return grpcadp.NewLogIntegrityServiceServer(s, applier.WaitForCheckpointable)
			},
			func(s *dal.Store, n *node.Node, transport *node.DefaultTransport, local rafttransportpb.LogIntegrityServiceServer, logger logging.Logger, provider metric.MeterProvider) *logintegrity.Observer {
				return logintegrity.NewObserver(s, n, transport, local, logger, provider.Meter("ledger.log_integrity"))
			},
			func(cfg Config, meterProvider metric.MeterProvider) *diskusage.Collector {
				return diskusage.NewCollector(
					cfg.RaftConfig.WalDir,
					cfg.DataDir,
					5*time.Second,
					meterProvider.Meter("storage"),
				)
			},
			func(n *node.Node, infraMembership *raftmembership.Membership, cfg Config, logger logging.Logger) *membership.Service {
				return membership.NewService(
					n, infraMembership, logger,
					cfg.RaftConfig.AdvertiseAddr,
					cfg.PeerServiceAdvertiseAddr(),
				)
			},
			func(builder *plan.Builder, n *node.Node, store *dal.Store, cfg Config, logger logging.Logger) *backupapp.Orchestrator {
				return backupapp.NewOrchestrator(newBackupProposer(builder, n), store, logger, n.GetNodeID(), backupapp.NewExecutorRegistry())
			},
			func(builder *plan.Builder, n *node.Node, fsm *state.Machine, orchestrator *backupapp.Orchestrator, logger logging.Logger) *backupapp.Cleanup {
				return backupapp.NewCleanup(fsm.Registry.BackupJobs, newBackupProposer(builder, n), n, orchestrator.Registry(), logger)
			},
			fx.Annotate(func(n *node.Node, raftTransport *node.DefaultTransport, servicePool *transport.ConnectionPool, collector *diskusage.Collector, store *dal.Store, c *cache.Cache, ss *state.SharedState, ib *indexbuilder.Builder, rs *readstore.Store, ms *membership.Service, bo *backupapp.Orchestrator, logger logging.Logger, cfg Config, info version.Info) clusterpb.ClusterServiceServer {
				return grpcadp.NewClusterServiceServer(n, raftTransport, servicePool, collector, store, c, ss, ib, rs, ms, bo, logger,
					cfg.RaftConfig.AdvertiseAddr,
					cfg.ServiceAdvertiseAddr(),
					cfg.ClusterID,
					info,
				)
			}, fx.ParamTags(``, ``, `name:"service"`, ``, ``, ``, ``, ``, ``, ``, ``, ``, ``, ``)),
			func(n *node.Node, raftTransport *node.DefaultTransport, ms *membership.Service, cfg Config, logger logging.Logger) clusterbootstrappb.ClusterBootstrapServiceServer {
				return grpcadp.NewClusterBootstrapServiceServer(
					n, raftTransport, ms, logger,
					cfg.ClusterID,
				)
			},
			fx.Annotate(func(n *node.Node, collector *diskusage.Collector, servicePool *transport.ConnectionPool, cfg Config, logger logging.Logger, meterProvider metric.MeterProvider) *clusterhealth.HealthChecker {
				return clusterhealth.NewHealthChecker(
					n, collector, servicePool,
					logger,
					cfg.HealthConfig.Interval,
					clusterhealth.Thresholds{
						WALBlock:   cfg.HealthConfig.WALThreshold,
						WALResume:  cfg.HealthConfig.WALResumeThreshold,
						DataBlock:  cfg.HealthConfig.DataThreshold,
						DataResume: cfg.HealthConfig.DataResumeThreshold,
					},
					cfg.HealthConfig.ClockSkewThreshold,
					meterProvider.Meter("health"),
				)
			}, fx.ParamTags(``, ``, `name:"service"`, ``, ``, ``)),
			keystore.NewKeyStore,
			state.NewSharedState,
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"events"`)),
			fx.Annotate(events.NewManager, fx.ParamTags(``, ``, ``, ``, ``, `name:"events"`)),
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"mirror"`)),
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"index"`)),
			fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"usage"`)),
			fx.Annotate(func(store *dal.Store, proposer mirror.Proposer, builder *plan.Builder, logger logging.Logger, notifications *signal.Notifications, meterProvider metric.MeterProvider, cfg Config) *mirror.Manager {
				return mirror.NewManager(store, proposer, builder, logger, notifications, meterProvider, cfg.MirrorMaxBatchSize)
			}, fx.ParamTags(``, ``, ``, ``, `name:"mirror"`, ``, ``)),
			// Provide mirror.Proposer from the Raft node
			func(n *node.Node) mirror.Proposer {
				return n
			},
			// Read index store (Pebble) — always enabled
			func(cfg Config, logger logging.Logger) (*readstore.Store, error) {
				dir := cfg.ReadIndexConfig.Dir
				if dir == "" {
					dir = filepath.Join(cfg.DataDir, "read-indexes")
				}

				return readstore.New(dir, logger, cfg.ReadIndexConfig.PebbleConfig)
			},
			// Index builder — tails the Raft log to populate the read index
			func(store *dal.Store, rs *readstore.Store, attrs *attributes.Attributes, logger logging.Logger, meterProvider metric.MeterProvider, cfg Config) *indexbuilder.Builder {
				return indexbuilder.NewBuilder(store, rs, attrs, logger, meterProvider.Meter("index.builder"), cfg.ReadIndexConfig.BatchSize)
			},
			// Audit indexer — tails the Audit zone to populate the readstore audit index.
			func(store *dal.Store, rs *readstore.Store, logger logging.Logger, meterProvider metric.MeterProvider, cfg Config) *auditindexer.Indexer {
				return auditindexer.New(
					auditindexer.Config{
						BatchSize: cfg.AuditIndexConfig.BatchSize,
						Disabled:  cfg.AuditIndexConfig.Disabled,
					},
					store, rs, logger, meterProvider.Meter("audit.index"),
				)
			},
			// Usage store (Pebble) — dedicated secondary store for the
			// usagebuilder projections. Kept physically separate from the
			// readstore so an operational reset is just a directory drop and
			// the builder re-derives every counter from the audit chain.
			func(cfg Config, logger logging.Logger) (*usagestore.Store, error) {
				dir := filepath.Join(cfg.DataDir, "usage")

				return usagestore.New(dir, logger, usagestore.DefaultConfig())
			},
			// Usage builder — tails the FSM audit chain to populate the usage
			// store (template usage + per-ledger event counters). Notifications
			// arrive via the dedicated `name:"usage"` FanOut target.
			fx.Annotate(func(store *dal.Store, us *usagestore.Store, notifications *signal.Notifications, logger logging.Logger, meterProvider metric.MeterProvider, cfg Config) *usagebuilder.Builder {
				// Final arg is batchSize; 0 selects usagebuilder.DefaultBatchSize.
				// The builder handles catch-up durability and rewinds its peer-store
				// projection when a primary restore leaves the usage cursor ahead.
				return usagebuilder.NewBuilder(store, us, notifications, logger, meterProvider.Meter("usage.builder"), 0)
			}, fx.ParamTags(``, ``, `name:"usage"`, ``, ``, ``)),
			httpcompat.NewServer,
			func(cfg Config, logger logging.Logger, backend httpcompat.Backend, authCfg internalauth.AuthConfig, info version.Info, applyService servicepb.BucketServiceServer) http.Handler {
				return httpcompat.NewHandler(logger, backend, authCfg, info, applyService)
			},
			func(node *node.Node, ctrl ctrl.Controller) httpcompat.Backend {
				return httpcompat.NewDefaultBackend(node, ctrl)
			},
			func(
				cfg Config,
				node *node.Node,
				machine *state.Machine,
				store *dal.Store,
				logger logging.Logger,
				builder *plan.Builder,
				meterProvider metric.MeterProvider,
				hc *clusterhealth.HealthChecker,
				ks *keystore.KeyStore,
				ss *state.SharedState,
				attrs *attributes.Attributes,
				rs *readstore.Store,
				authCfg internalauth.AuthConfig,
			) *admission.Admission {
				var opts []func(*admission.Admission)
				if cfg.AdmissionMetrics {
					opts = append(opts, admission.WithMetrics())
				}

				opts = append(opts, admission.WithAuditProjectionState(rs.AuditProjectionState))

				return admission.NewAdmission(
					store,
					logger,
					node,
					node.MembershipCoordinator(),
					builder,
					meterProvider,
					hc,
					ks,
					ss,
					attrs,
					numscript.NewNumscriptCache(cfg.NumscriptCacheSize),
					node.WaitLeaderReady,
					func() (commonpb.ClusterPolicyReader, error) { return machine.CommittedClusterPolicy(), nil },
					opts...,
				)
			},
			func(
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
			},
			fx.Annotate(func(
				raftNode *node.Node,
				servicePool *transport.ConnectionPool,
				admission ctrl.Admission,
				store *dal.Store,
				logger logging.Logger,
				attrs *attributes.Attributes,
				rs *readstore.Store,
				us *usagestore.Store,
				meterProvider metric.MeterProvider,
				cfg Config,
			) (ctrl.Controller, *ctrl.DefaultController) {
				defaultCtrl := ctrl.NewDefaultController(admission, store, logger, attrs, rs, us, meterProvider.Meter("ctrl"))

				return NewRoutedController(
					defaultCtrl,
					raftNode,
					servicePool,
				), defaultCtrl
			}, fx.ParamTags(``, `name:"service"`, ``, ``, ``, ``, ``, ``, ``)),
			func(serviceServer *grpcadp.ServiceServer, n *node.Node, store *dal.Store, rs *readstore.Store) *clusterhealth.GRPCHealthUpdater {
				hs := health.NewServer()
				healthpb.RegisterHealthServer(serviceServer.GetServer(), hs)

				clusterPolicyReady := func() bool {
					policy, err := query.ReadClusterPolicy(store)

					return err == nil && policy.GetRevision() > 0
				}

				return clusterhealth.NewGRPCHealthUpdater(n, hs, clusterPolicyReady, rs.ReadProjectionHealthy)
			},
			func(service *admission.Admission) ctrl.Admission { return service },
			newClusterPolicyReconciler,
			newCapabilityActivationReconciler,
		),
		fx.Decorate(func(
			params struct {
				fx.In

				Handler        http.Handler
				MeterProvider  *sdkmetric.MeterProvider      `optional:"true"`
				Exporter       *otlpmetrics.InMemoryExporter `optional:"true"`
				FlightRecorder *flightrecorder.Recorder      `optional:"true"`
			},
		) http.Handler {
			mux := http.NewServeMux()
			mux.Handle("/", params.Handler)

			if params.Exporter != nil && params.MeterProvider != nil {
				mux.Handle("/metrics", otlpmetrics.NewInMemoryExporterHandler(params.MeterProvider, params.Exporter))
			}

			if params.FlightRecorder != nil {
				mux.Handle("/debug/flight-recorder", flightrecorder.SnapshotHandler(params.FlightRecorder))
			}

			return mux
		}),
		fx.Invoke(
			// Registered first so it runs last on stop: every injected listener
			// is released once the servers that adopted them have stopped. Every
			// binding is consumed in normal mode, so this is a safety net here
			// and the actual release in restore mode.
			func(lc fx.Lifecycle, bindings network.Bindings) {
				lc.Append(releaseBindingsHook(bindings))
			},
			func(
				lc fx.Lifecycle,
				runtime *dal.Store,
				wal *wal.DefaultWAL,
				rs *readstore.Store,
				us *usagestore.Store,
				sp *spool.Default,
				cfg Config,
				logger logging.Logger,
			) {
				lc.Append(fx.Hook{
					OnStop: func(ctx context.Context) error {
						return wal.Close()
					},
				})
				lc.Append(fx.Hook{
					OnStop: func(_ context.Context) error {
						return runtime.Close()
					},
				})
				lc.Append(fx.Hook{
					OnStop: func(_ context.Context) error {
						return rs.Close()
					},
				})
				lc.Append(fx.Hook{
					OnStop: func(_ context.Context) error {
						return us.Close()
					},
				})
			},
			// Bloom-rebuild dispatcher: the Machine signals on its
			// BloomRebuildCh when a cluster-config change requires a rebuild;
			// Recovery (which owns the Pebble reader) consumes that signal and
			// invokes StartAsyncBloomPopulate. Without this dispatcher, the
			// Machine would have to hold a reader itself, which would
			// re-introduce the I1 hot-path read leak.
			func(lc fx.Lifecycle, recovery *state.Recovery) {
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
			},
			// Join preflight (EN-1436): register this node as a learner on the
			// leader and fail fast on stale raft Progress. Registered FIRST
			// among the Raft startup hooks so its OnStart runs (and, on stale
			// Progress, aborts boot) BEFORE any hook that lets inbound Raft
			// traffic reach rawNode.Step — the Raft gRPC server start +
			// membership.Start() and node.Run() below. fx runs OnStart hooks in
			// Append order; keeping this closure ahead of those enforces the
			// ordering the fail-fast depends on. See joinPreflightHook for the
			// inbound-vs-outbound / no-deadlock rationale.
			func(
				lc fx.Lifecycle,
				cfg Config,
				logger logging.Logger,
				store *dal.Store,
				termination startupTerminationParams,
			) {
				if !shouldRunJoinPreflight(cfg, logger) {
					return
				}

				hook := joinPreflightHook(cfg, logger, store)
				if termination.Termination != nil {
					hook = termination.Termination.hook(hook)
				}
				lc.Append(hook)
			},
			func(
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
			},
			// Register Raft transport and Snapshot services on RaftServer (internal)
			func(raftServer *grpcadp.RaftServer, transport *node.DefaultTransport) error {
				node.RegisterRaftTransportService(raftServer.GetServer(), transport)

				return nil
			},
			func(raftServer *grpcadp.RaftServer, bootstrapServer clusterbootstrappb.ClusterBootstrapServiceServer) error {
				grpcadp.RegisterClusterBootstrapService(raftServer.GetServer(), bootstrapServer)

				return nil
			},
			func(lc fx.Lifecycle, raftServer *grpcadp.RaftServer, snapshotServiceServer snapshotpb.SnapshotServiceServer) error {
				grpcadp.RegisterSnapshotService(raftServer.GetServer(), snapshotServiceServer)
				registerSnapshotServiceLifecycle(lc, snapshotServiceServer)

				return nil
			},
			func(raftServer *grpcadp.RaftServer, service rafttransportpb.LogIntegrityServiceServer) {
				rafttransportpb.RegisterLogIntegrityServiceServer(raftServer.GetServer(), service)
			},
			// Register business services on ServiceServer (external)
			func(raftServer *grpcadp.RaftServer) error {
				hs := health.NewServer()
				healthpb.RegisterHealthServer(raftServer.GetServer(), hs)
				hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

				return nil
			},
			func(serviceServer *grpcadp.ServiceServer, bucketServiceServer servicepb.BucketServiceServer) error {
				grpcadp.RegisterBucketService(serviceServer.GetServer(), bucketServiceServer)

				return nil
			},
			func(serviceServer *grpcadp.ServiceServer, clusterServiceServer clusterpb.ClusterServiceServer) error {
				grpcadp.RegisterClusterService(serviceServer.GetServer(), clusterServiceServer)

				return nil
			},
			fx.Annotate(func(serviceServer *grpcadp.ServiceServer, bucketServiceServer servicepb.BucketServiceServer) error {
				grpcadp.RegisterBucketService(serviceServer.GetServer(), bucketServiceServer)

				return nil
			}, fx.ParamTags(`name:"peer"`, ``)),
			fx.Annotate(func(serviceServer *grpcadp.ServiceServer, clusterServiceServer clusterpb.ClusterServiceServer) error {
				grpcadp.RegisterClusterService(serviceServer.GetServer(), clusterServiceServer)

				return nil
			}, fx.ParamTags(`name:"peer"`, ``)),
			// Backup cleanup loop: leader-only, fails stale jobs so a
			// crashed executor doesn't permanently lock the destination.
			// Run is leader-aware itself so this just needs lifecycle.
			func(lc fx.Lifecycle, cleanup *backupapp.Cleanup, logger logging.Logger) {
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})

				lc.Append(fx.Hook{
					OnStart: func(_ context.Context) error {
						go func() {
							defer close(done)
							cleanup.Run(ctx)
						}()

						return nil
					},
					OnStop: func(stopCtx context.Context) error {
						cancel()

						// Wait for the loop to drain a propose-in-flight rather
						// than leak it. Bounded by the fx Stop deadline so we
						// never block forever.
						select {
						case <-done:
						case <-stopCtx.Done():
							logger.Infof("backup cleanup loop did not exit before stop deadline")
						}

						return nil
					},
				})
			},
			// Start Raft server (internal). Peer wiring (transport +
			// service pool) is owned by Membership; the initial wire
			// runs here in OnStart AFTER the local Raft gRPC server is
			// listening — that way ConnectionPool.AddPeer's optional-
			// TLS probe against a remote pod has a fair chance to
			// succeed. Post-Start, runtime Set / Remove wire inline.
			// (EN-1413)
			func(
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
			},
			// Wire Observer: handle LeadershipChange and LeaderReady events.
			// Membership owns transport / service-pool wiring.
			func(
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
						// Recorded before the cluster-config proposal, which
						// can block on its own commit.
						handleLeaderReadyEvent(eventsManager, mirrorManager, logger)
						proposeClusterConfigIfNeeded(e.Context, n, builder, store, cfg, logger)
					default:
						logger.Errorf("Unknown observer event type: %T", event)
					}
				}))
			},
			func(lc fx.Lifecycle, node *node.Node, defaultTransport *node.DefaultTransport, membership *raftmembership.Membership, cfg Config, logger logging.Logger, store *dal.Store) (*node.Node, error) {
				lc.Append(nodeHook(node, logger))

				// A WAL that already joined the cluster must not take the learner
				// bootstrap path again. It does, however, need to publish the
				// capabilities of the restarted binary and any changed endpoints.
				// This hook runs after the Raft server, transport and node are live;
				// an UpdateNode for an existing voter may need that node to contribute
				// to the commit quorum.
				if shouldRunMembershipRefresh(cfg, logger) {
					lc.Append(membershipRefreshHook(cfg, membership, logger, store))
				} else if !cfg.RaftConfig.Bootstrap {
					lc.Append(joinIncarnationReadinessHook(cfg, membership, store, logger))
				}

				return node, nil
			},
			func(lc fx.Lifecycle, observer *logintegrity.Observer) {
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				lc.Append(fx.Hook{
					OnStart: func(context.Context) error {
						go func() {
							defer close(done)
							observer.Run(ctx)
						}()

						return nil
					},
					OnStop: func(stopCtx context.Context) error {
						cancel()
						select {
						case <-done:
						case <-stopCtx.Done():
						}

						return nil
					},
				})
			},
			// Start Service server (external).
			// Registered AFTER the Raft node so that fx stops it BEFORE the node
			// (fx runs OnStop in reverse order). This ensures the gRPC server
			// stops accepting client requests before the Raft node begins its
			// shutdown sequence, preventing requests from being processed while
			// the node is draining.
			func(
				lc fx.Lifecycle,
				serviceServer *grpcadp.ServiceServer,
				logger logging.Logger,
				shutdowner fx.Shutdowner,
			) {
				lc.Append(grpcServerHook(grpcServerHookConfig{
					Server:          serviceServer,
					Name:            "Service gRPC server",
					Logger:          logger,
					RequestShutdown: shutdownRequester(shutdowner),
				}))
			},
			fx.Annotate(func(
				lc fx.Lifecycle,
				serviceServer *grpcadp.ServiceServer,
				logger logging.Logger,
				shutdowner fx.Shutdowner,
			) {
				lc.Append(grpcServerHook(grpcServerHookConfig{
					Server:          serviceServer,
					Name:            "Peer service gRPC server",
					Logger:          logger,
					RequestShutdown: shutdownRequester(shutdowner),
				}))
			}, fx.ParamTags(``, `name:"peer"`, ``, ``)),
			// Join mode preflight is registered EARLIER (before the Raft
			// transport/server/node startup hooks) so it runs before any inbound
			// Raft traffic can be stepped — see the joinPreflightHook closure
			// above and its doc comment for the EN-1436 ordering rationale.
			func(lc fx.Lifecycle, cfg Config, handler http.Handler, bindings network.Bindings, logger logging.Logger, shutdowner fx.Shutdowner) {
				lc.Append(httpServerHook(handler, bindings.HTTP, fmt.Sprintf(":%d", cfg.HTTPPort), logger, shutdownRequester(shutdowner)))
			},
			func(lc fx.Lifecycle, collector *diskusage.Collector) {
				lc.Append(worker.FxHook(collector))
			},
			func(lc fx.Lifecycle, hc *clusterhealth.HealthChecker) {
				lc.Append(worker.FxHook(hc))
			},
			func(lc fx.Lifecycle, updater *clusterhealth.GRPCHealthUpdater) {
				lc.Append(worker.FxHook(updater))
			},
			func(lc fx.Lifecycle, manager *events.Manager) {
				lc.Append(worker.FxHook(manager))
			},
			func(lc fx.Lifecycle, manager *mirror.Manager) {
				lc.Append(worker.FxHook(manager))
			},
			func(lc fx.Lifecycle, reconciler *reconciler.Reconciler) {
				lc.Append(worker.FxHook(reconciler))
			},
			func(lc fx.Lifecycle, activation *capabilityActivationReconciler) {
				lc.Append(worker.FxHook(activation))
			},
			func(lc fx.Lifecycle, cfg Config, logger logging.Logger, raftNode *node.Node, store *dal.Store, machine *state.Machine, builder *plan.Builder) {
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
			},
			func(lc fx.Lifecycle, scheduler *state.QueryCheckpointScheduler) {
				lc.Append(worker.FxHook(scheduler))
			},
			func(lc fx.Lifecycle, machine *state.Machine) {
				lc.Append(fx.Hook{
					OnStop: func(_ context.Context) error {
						machine.Close()

						return nil
					},
				})
			},
			// Register Pebble read index metrics and unregister on stop.
			func(lc fx.Lifecycle, rs *readstore.Store, meterProvider metric.MeterProvider) error {
				registerReadStoreMetricsLifecycle(lc, rs, meterProvider)

				return nil
			},
			// Register Pebble usage store metrics and unregister on stop.
			func(lc fx.Lifecycle, us *usagestore.Store, meterProvider metric.MeterProvider) error {
				registerUsageStoreMetricsLifecycle(lc, us, meterProvider)

				return nil
			},
			registerClusterPolicyMetricsLifecycle,
			// Start and stop the index builder.
			// The builder has its own dedicated Notifications signal to receive
			// log-committed events from the FSM without competing with other consumers.
			fx.Annotate(func(lc fx.Lifecycle, indexBuilder *indexbuilder.Builder, notifications *signal.Notifications) {
				indexBuilder.SetNotifications(notifications)
				lc.Append(worker.FxHook(indexBuilder))
			}, fx.ParamTags(``, ``, `name:"index"`)),
			// Start and stop the audit indexer.
			func(lc fx.Lifecycle, auditIndexer *auditindexer.Indexer) {
				lc.Append(worker.FxHook(auditIndexer))
			},
			// Start and stop the usage builder. Notifications are already
			// wired at construction time (constructor injection), so this
			// hook only needs the lifecycle wiring.
			func(lc fx.Lifecycle, usageBuilder *usagebuilder.Builder) {
				lc.Append(worker.FxHook(usageBuilder))
			},
		),
	)
}

// validateProposalCapabilityAdmission is the production proposal gate shared
// by every Node.Propose caller. The proposal carries typed declarations derived
// from the final command, while policy and membership are the committed
// snapshots captured at the serialized admission boundary.
func validateProposalCapabilityAdmission(policy *commonpb.ClusterPolicy, proposal *node.Proposal, members []capabilities.Member) error {
	return validateProposalCapabilityAdmissionWithActivationSet(policy, proposal, members, capabilities.SupportedIDs(), capabilities.AutomaticallyActivatedIDs())
}

func validateProposalCapabilityAdmissionWithSupported(policy *commonpb.ClusterPolicy, proposal *node.Proposal, members []capabilities.Member, supported []capabilities.CapabilityID) error {
	return validateProposalCapabilityAdmissionWithActivationSet(policy, proposal, members, supported, supported)
}

func validateProposalCapabilityAdmissionWithActivationSet(policy *commonpb.ClusterPolicy, proposal *node.Proposal, members []capabilities.Member, supported, automatic []capabilities.CapabilityID) error {
	if proposal == nil {
		return errors.New("raft proposal gate received a nil proposal")
	}

	if err := capabilities.ValidateActive(
		supported,
		proposal.ActivePolicyCapabilities(),
		members,
	); err != nil {
		return err
	}

	state := capabilities.FromPolicy(policy)
	if capabilities.IsActive(policy, capabilities.AccountIncarnationWritesV1) && proposal.NeedsIncarnationMarker() {
		return errors.New("account proposal is missing incarnation coverage after capability activation")
	}
	if err := state.Validate(); err != nil {
		return err
	}
	if proposal.HasBusinessOrders() {
		ready, err := readyForAutomaticActivation(automatic, members)
		if err != nil {
			return err
		}
		for _, id := range ready {
			if !state.Activations[id] {
				return fmt.Errorf("%w: ready capability %d has not committed", capabilities.ErrActivationPending, id)
			}
		}
	}
	decision := capabilities.Evaluate(state, proposal.RequiredCapabilities(), false, members)
	if !decision.Allowed {
		return fmt.Errorf("%w: %s", capabilities.ErrCapabilityUnsupported, decision.Reason)
	}

	return nil
}

// readyForAutomaticActivation applies the same migration prerequisite to the
// reconciler and the business-write barrier. A restored legacy checkpoint can
// keep accepting legacy writes until its members advertise completed history.
func readyForAutomaticActivation(automatic []capabilities.CapabilityID, members []capabilities.Member) ([]capabilities.CapabilityID, error) {
	ready, err := capabilities.Ready(automatic, members)
	if err != nil {
		return nil, err
	}
	if slices.Contains(automatic, capabilities.AccountIncarnationHistoryCompleteV1) {
		if slices.Contains(ready, capabilities.AccountIncarnationHistoryCompleteV1) {
			return ready, nil
		}

		return slices.DeleteFunc(ready, func(id capabilities.CapabilityID) bool {
			return id == capabilities.AccountIncarnationWritesV1
		}), nil
	}

	return ready, nil
}

// JoinAuthError is returned when a joining node is rejected by the target
// cluster's inter-node RaftServer with codes.Unauthenticated. This is always
// a cluster-secret misconfiguration (EN-1080): the join flow carries no user
// JWT, so the only credential in play is the shared cluster secret sent as a
// Bearer token. The error is fatal and never retried — looping on the same
// (mis)configuration cannot succeed.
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
func joinPreflightHook(cfg Config, logger logging.Logger, stores ...*dal.Store) fx.Hook {
	return fx.Hook{
		OnStart: func(ctx context.Context) error {
			if len(stores) > 0 {
				ids, err := incarnationmigration.AdvertisedIDs(stores[0])
				if err != nil {
					return err
				}
				cfg.RaftConfig.AdvertisedCapabilities = ids
			}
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

func membershipRefreshHook(cfg Config, membership *raftmembership.Membership, logger logging.Logger, stores ...*dal.Store) fx.Hook {
	var cancel context.CancelFunc

	return fx.Hook{
		OnStart: func(ctx context.Context) error {
			if len(stores) > 0 {
				ids, err := incarnationmigration.AdvertisedIDs(stores[0])
				if err != nil {
					return err
				}
				cfg.RaftConfig.AdvertisedCapabilities = ids
			}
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
			// (including Unavailable) and rolling-upgrade compatibility responses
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
					// TODO(rc.3): remove this compatibility fallback once every
					// supported peer implements RefreshMembership. The leader-side
					// reconciler keeps retrying transient evidence until convergence.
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

// A fresh learner joins before it has received a checkpoint. Its initial
// membership evidence therefore contains software support only. Publish data
// readiness after the incoming checkpoint has been converted and installed.
func joinIncarnationReadinessHook(cfg Config, membership *raftmembership.Membership, store *dal.Store, logger logging.Logger) fx.Hook {
	var cancel context.CancelFunc
	var done chan struct{}

	return fx.Hook{
		OnStart: func(context.Context) error {
			peers := recoveredRefreshPeers(cfg.RaftConfig.NodeID, membership.PeerAddresses())
			if len(peers) == 0 {
				return nil
			}
			ctx, stop := context.WithCancel(context.Background())
			cancel = stop
			done = make(chan struct{})
			go func() {
				defer stop()
				defer close(done)
				ticker := time.NewTicker(time.Second)
				defer ticker.Stop()
				for {
					marker, err := incarnationmigration.ReadMarker(store)
					if err != nil {
						logger.WithFields(map[string]any{"error": err}).Errorf("Reading local account migration marker after join failed")
					} else if marker.Complete {
						if latest := recoveredRefreshPeers(cfg.RaftConfig.NodeID, membership.PeerAddresses()); len(latest) > 0 {
							cfg.RaftConfig.Peers = latest
						}
						ids, err := incarnationmigration.AdvertisedIDs(store)
						if err != nil {
							logger.WithFields(map[string]any{"error": err}).Errorf("Reading account capability evidence after join failed")
						} else {
							cfg.RaftConfig.AdvertisedCapabilities = ids
							if err := tryRefreshMembership(ctx, cfg, cfg.TLSConfig, logger); err != nil && ctx.Err() == nil {
								logger.WithFields(map[string]any{"error": err}).Errorf("Publishing converted learner capability evidence failed")
							}

							return
						}
					}
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
					}
				}
			}()

			return nil
		},
		OnStop: func(ctx context.Context) error {
			if cancel != nil {
				cancel()
			}
			if done != nil {
				select {
				case <-done:
				case <-ctx.Done():
					return ctx.Err()
				}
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
		Capabilities:   advertisedCapabilities(cfg),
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
			// (mis)configuration can only loop forever, so fail fast with an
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
		Capabilities:   advertisedCapabilities(cfg),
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

	// TODO(rc.3): remove this compatibility retry once every supported peer
	// implements RefreshMembership. During the rc.1/rc.2 rolling upgrade, an
	// older peer returns Unimplemented rather than Unavailable for this newly
	// introduced RPC; treating it as transient lets the node keep trying newer
	// peers without making the startup hook fail immediately.
	return st.Code() == codes.Unimplemented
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

// proposeClusterConfigIfNeeded reads the persisted cluster state from Pebble
// and proposes an update if the CLI-desired config differs. Called when the
// node becomes leader and the FSM is caught up (LeaderReadyEvent).
func proposeClusterConfigIfNeeded(parent context.Context, n plan.Proposer, builder *plan.Builder, store *dal.Store, cfg Config, logger logging.Logger) {
	clusterState, _ := query.ReadClusterState(store)

	// Resolve local sentinels before replication, just as cache construction does.
	cfg.RaftConfig.SetDefaults()

	// Clone before mutating: cfg.BloomConfig is the process-wide fx-provided
	// message, and LeaderReadyEvent can be dispatched concurrently (the
	// observer dispatches inline, and a leadership gain spawns an unguarded
	// goroutine per gain). Writing through the shared pointer races other
	// deliveries and would let a concurrent write land between the vtproto
	// SizeVT/MarshalToSizedBufferVT passes of the proposal below.
	desiredCfg := cfg.BloomConfig.CloneVT()
	desiredCfg.RotationThreshold = cfg.RaftConfig.RotationThreshold

	if clusterState != nil {
		persistedCfg := clusterState.GetConfig()

		if persistedCfg.GetRotationThreshold() == desiredCfg.GetRotationThreshold() &&
			persistedCfg.GetHashAlgorithm() == desiredCfg.GetHashAlgorithm() &&
			bloom.BloomConfigEqual(persistedCfg, desiredCfg) {
			return
		}
	}

	logger.Infof("Proposing cluster config update on leadership acquisition")

	proposal := commands.NewTechnicalCommand()
	proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterConfig)
	proposal.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{
		Kind: &raftcmdpb.TechnicalUpdate_ClusterConfig{ClusterConfig: desiredCfg},
	}}

	// Keep the proposal bounded during normal operation, but cancel it as soon
	// as this readiness generation ends. Shutdown and leadership loss join
	// the synchronous observer, even if Raft can no longer apply the proposal.
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()

	// applyClusterConfig reads cache-level configuration (Cache.GenerationThreshold,
	// Cache.Epoch) but no keyed Registry.X.Get; no preload needed.
	operations := []plan.WriteOperation{{
		Target: &proposal.GetBatch().GetTechnicalUpdates()[0].CoverageBits,
	}}

	if err := proposeTechnical(ctx, builder, n, proposal, operations); err != nil {
		logger.WithFields(map[string]any{
			"error": err,
		}).Errorf("Failed to propose cluster config update")
	}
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

	desired := &commonpb.ClusterPolicy{
		Revision:                    cfg.ClusterPolicyRevision,
		IdempotencyTtlMicros:        uint64(cfg.IdempotencyTTL.Microseconds()), // #nosec G115 -- Config validation rejects negative idempotency TTLs before bootstrap.
		QueryCheckpointLimit:        cfg.QueryCheckpointLimit,
		MetadataMaxEntriesPerEntity: cfg.MetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         cfg.MetadataMaxKeyBytes,
		MetadataMaxValueBytes:       cfg.MetadataMaxValueBytes,
		MetadataMaxEntityBytes:      cfg.MetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     cfg.MetadataMaxCommandBytes,
	}
	if applied != nil {
		desired.CapabilityActivations = make([]*commonpb.CapabilityActivation, 0, len(applied.GetCapabilityActivations()))
		for _, activation := range applied.GetCapabilityActivations() {
			if activation != nil {
				desired.CapabilityActivations = append(desired.CapabilityActivations, activation.CloneVT())
			}
		}
	}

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
		if applied != nil && !applied.EqualVT(desired) {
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
	left.CapabilityActivations = nil
	right.CapabilityActivations = nil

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
		Service: cfg.AuthConfig.Service,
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
