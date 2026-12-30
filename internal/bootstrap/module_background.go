package bootstrap

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/fx"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	grpcadp "github.com/formancehq/ledger/v3/internal/adapter/grpc"
	backupapp "github.com/formancehq/ledger/v3/internal/application/backup"
	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/application/indexbuilder"
	"github.com/formancehq/ledger/v3/internal/application/logintegrity"
	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/application/usagebuilder"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	clusterhealth "github.com/formancehq/ledger/v3/internal/infra/health"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/diskusage"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/reconciler"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/pkg/worker"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

func provideLogIntegrityObserver(s *dal.Store, n *node.Node, transport *node.DefaultTransport, local rafttransportpb.LogIntegrityServiceServer, logger logging.Logger, provider metric.MeterProvider) *logintegrity.Observer {
	return logintegrity.NewObserver(s, n, transport, local, logger, provider.Meter("ledger.log_integrity"))
}

func provideDiskUsageCollector(cfg Config, meterProvider metric.MeterProvider) *diskusage.Collector {
	return diskusage.NewCollector(
		cfg.RaftConfig.WalDir,
		cfg.DataDir,
		5*time.Second,
		meterProvider.Meter("storage"),
	)
}

func provideBackupCredentialCipher(cfg Config) (*backupapp.CredentialCipher, error) {
	return backupapp.NewCredentialCipher(cfg.BackupCredentialsKey)
}

func provideBackupOrchestrator(builder *plan.Builder, n *node.Node, store *dal.Store, fsm *state.Machine, cfg Config, logger logging.Logger, credentialCipher *backupapp.CredentialCipher) *backupapp.Orchestrator {
	orchestrator := backupapp.NewOrchestrator(
		newBackupProposer(builder, n), store, logger, n.GetNodeID(),
		backupapp.NewExecutorRegistry(), fsm.Registry.BackupJobs, n.MemberIDs, credentialCipher,
	)
	orchestrator.SetLeaderReadyWaiter(n.WaitLeaderReady)

	return orchestrator
}

func provideBackupWorker(n *node.Node, fsm *state.Machine, store *dal.Store, logger logging.Logger, credentialCipher *backupapp.CredentialCipher) *backupapp.Worker {
	return backupapp.NewWorker(fsm.Registry.BackupJobs, n, fsm, store, logger, n.GetNodeID(), credentialCipher)
}

func provideBackupCleanup(builder *plan.Builder, n *node.Node, fsm *state.Machine, orchestrator *backupapp.Orchestrator, logger logging.Logger, credentialCipher *backupapp.CredentialCipher) *backupapp.Cleanup {
	return backupapp.NewCleanup(fsm.Registry.BackupJobs, newBackupProposer(builder, n), n, orchestrator.Registry(), logger, backupapp.WithCredentialCipher(credentialCipher))
}

func provideHealthChecker(n *node.Node, collector *diskusage.Collector, servicePool *transport.ConnectionPool, cfg Config, logger logging.Logger, meterProvider metric.MeterProvider) *clusterhealth.HealthChecker {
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
}

func provideMirrorManager(store *dal.Store, proposer mirror.Proposer, builder *plan.Builder, logger logging.Logger, notifications *signal.Notifications, meterProvider metric.MeterProvider, cfg Config) *mirror.Manager {
	return mirror.NewManager(store, proposer, builder, logger, notifications, meterProvider, cfg.MirrorMaxBatchSize)
}

func provideMirrorProposer(n *node.Node) mirror.Proposer {
	return n
}

func provideIndexBuilder(store *dal.Store, rs *readstore.Store, attrs *attributes.Attributes, logger logging.Logger, meterProvider metric.MeterProvider, cfg Config) *indexbuilder.Builder {
	builder := indexbuilder.NewBuilder(store, rs, attrs, logger, meterProvider.Meter("index.builder"), cfg.ReadIndexConfig.BatchSize)
	builder.ConfigureAuditSearch(cfg.AuditIndexConfig.BatchSize)

	return builder
}

// Usage builder — tails the FSM audit chain to populate the usage
// store (template usage + per-ledger event counters). Notifications
// arrive via the dedicated `name:"usage"` FanOut target.
func provideUsageBuilder(store *dal.Store, us *usagestore.Store, notifications *signal.Notifications, logger logging.Logger, meterProvider metric.MeterProvider, cfg Config) *usagebuilder.Builder {
	// Final arg is batchSize; 0 selects usagebuilder.DefaultBatchSize.
	// The builder handles catch-up durability and rewinds its peer-store
	// projection when a primary restore leaves the usage cursor ahead.
	return usagebuilder.NewBuilder(store, us, notifications, logger, meterProvider.Meter("usage.builder"), 0)
}

func provideGRPCHealthUpdater(serviceServer *grpcadp.ServiceServer, n *node.Node, store *dal.Store, rs *readstore.Store) *clusterhealth.GRPCHealthUpdater {
	hs := health.NewServer()
	healthpb.RegisterHealthServer(serviceServer.GetServer(), hs)

	clusterPolicyReady := func() bool {
		policy, err := query.ReadClusterPolicy(store)

		return err == nil && policy.GetRevision() > 0
	}

	return clusterhealth.NewGRPCHealthUpdater(n, hs, clusterPolicyReady, rs.ReadProjectionHealthy)
}

// Backup cleanup loop: leader-only, fails stale jobs so a
// crashed executor doesn't permanently lock the destination.
// Run is leader-aware itself so this just needs lifecycle.
func registerBackupCleanupLifecycle(lc fx.Lifecycle, cleanup *backupapp.Cleanup, logger logging.Logger) {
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
}

func registerBackupWorkerLifecycle(lc fx.Lifecycle, worker *backupapp.Worker, logger logging.Logger) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	lc.Append(fx.Hook{
		OnStart: func(_ context.Context) error {
			go func() { defer close(done); worker.Run(ctx) }()

			return nil
		},
		OnStop: func(stopCtx context.Context) error {
			cancel()
			select {
			case <-done:
			case <-stopCtx.Done():
				logger.Infof("backup worker did not exit before stop deadline")
			}

			return nil
		},
	})
}

func registerLogIntegrityLifecycle(lc fx.Lifecycle, observer *logintegrity.Observer) {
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
}

func registerDiskUsageLifecycle(lc fx.Lifecycle, collector *diskusage.Collector) {
	lc.Append(worker.FxHook(collector))
}

func registerHealthCheckerLifecycle(lc fx.Lifecycle, hc *clusterhealth.HealthChecker) {
	lc.Append(worker.FxHook(hc))
}

func registerGRPCHealthLifecycle(lc fx.Lifecycle, updater *clusterhealth.GRPCHealthUpdater) {
	lc.Append(worker.FxHook(updater))
}

func registerEventsLifecycle(lc fx.Lifecycle, manager *events.Manager) {
	lc.Append(worker.FxHook(manager))
}

func registerMirrorLifecycle(lc fx.Lifecycle, manager *mirror.Manager) {
	lc.Append(worker.FxHook(manager))
}

func registerClusterPolicyReconcilerLifecycle(lc fx.Lifecycle, reconciler *reconciler.Reconciler) {
	lc.Append(worker.FxHook(reconciler))
}

func registerForceRemovalLifecycle(lc fx.Lifecycle, forcedRemovals *forceRemovalReconciler) {
	lc.Append(worker.FxHook(forcedRemovals))
}

func registerQueryCheckpointLifecycle(lc fx.Lifecycle, scheduler *state.QueryCheckpointScheduler) {
	lc.Append(worker.FxHook(scheduler))
}

// Start and stop the index builder.
// The builder has its own dedicated Notifications signal to receive
// log-committed events from the FSM without competing with other consumers.
func registerIndexBuilderLifecycle(lc fx.Lifecycle, indexBuilder *indexbuilder.Builder, notifications *signal.Notifications) {
	indexBuilder.SetNotifications(notifications)
	lc.Append(worker.FxHook(indexBuilder))
}

// Start and stop the usage builder. Notifications are already
// wired at construction time (constructor injection), so this
// hook only needs the lifecycle wiring.
func registerUsageBuilderLifecycle(lc fx.Lifecycle, usageBuilder *usagebuilder.Builder) {
	lc.Append(worker.FxHook(usageBuilder))
}
