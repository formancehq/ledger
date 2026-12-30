package bootstrap

import (
	"fmt"
	"net"
	"net/http"
	"strconv"

	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/fx"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	otlpmetrics "github.com/formancehq/go-libs/v5/pkg/observe/metrics"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	grpcadp "github.com/formancehq/ledger/v3/internal/adapter/grpc"
	httpcompat "github.com/formancehq/ledger/v3/internal/adapter/http"
	"github.com/formancehq/ledger/v3/internal/application/admission"
	backupapp "github.com/formancehq/ledger/v3/internal/application/backup"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/application/indexbuilder"
	"github.com/formancehq/ledger/v3/internal/application/membership"
	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	clusterhealth "github.com/formancehq/ledger/v3/internal/infra/health"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/diskusage"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/flightrecorder"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/network"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/clusterbootstrappb"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/snapshotpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

func provideRaftServer(cfg Config, lc fx.Lifecycle, logger logging.Logger, bindings network.Bindings) (*grpcadp.RaftServer, error) {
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
}

func provideServiceServer(cfg Config, lc fx.Lifecycle, logger logging.Logger, bindings network.Bindings, authCfg internalauth.AuthConfig) (*grpcadp.ServiceServer, error) {
	tlsCfg, reloader, err := ServerTLSConfig(cfg.TLSConfig)
	if err != nil {
		return nil, fmt.Errorf("loading TLS config for service server: %w", err)
	}

	RegisterCertReloaderLifecycle(lc, reloader, logger)

	return grpcadp.NewServiceServer(grpcadp.ServiceAuthPolicyPublic, authCfg, "", cfg.GRPCPort, logger, cfg.Debug, cfg.GRPCSlowThreshold, tlsCfg, cfg.TLSConfig.Mode.AllowsPlaintext(),
		listenerOptions(bindings.Service)...)
}

func providePeerServiceServer(cfg Config, lc fx.Lifecycle, logger logging.Logger, authCfg internalauth.AuthConfig, bindings network.Bindings) (*grpcadp.ServiceServer, error) {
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
}

func provideRedactor() *sensitive.Service {
	return sensitive.NewService(events.PublicRedactionStrategies(), mirror.PublicRedactionStrategies())
}

func provideBucketService(cfg Config, logger logging.Logger, c ctrl.Controller, localCtrl *ctrl.DefaultController, s *dal.Store, rs *readstore.Store, attrs *attributes.Attributes, respSigner *signing.ResponseSigner, meterProvider metric.MeterProvider, n *node.Node, servicePool *transport.ConnectionPool, info version.Info, redactor *sensitive.Service) servicepb.BucketServiceServer {
	return grpcadp.NewBucketServiceServer(logger, c, localCtrl, s, rs, attrs, respSigner, cfg.QueryProfileThreshold, meterProvider, n, servicePool, info, redactor, cfg.ExperimentalStoreCheck)
}

func provideSnapshotService(cfg Config, logger logging.Logger, s *dal.Store, applier *node.Applier) snapshotpb.SnapshotServiceServer {
	return grpcadp.NewSnapshotServiceServer(logger, s, cfg.SnapshotSyncConfig.SessionTTL, applier)
}

func provideLogIntegrityService(s *dal.Store, applier *node.Applier) rafttransportpb.LogIntegrityServiceServer {
	return grpcadp.NewLogIntegrityServiceServer(s, applier.WaitForCheckpointable)
}

func provideClusterService(n *node.Node, raftTransport *node.DefaultTransport, servicePool *transport.ConnectionPool, collector *diskusage.Collector, store *dal.Store, c *cache.Cache, ss *state.SharedState, ib *indexbuilder.Builder, rs *readstore.Store, ms *membership.Service, bo *backupapp.Orchestrator, logger logging.Logger, cfg Config, info version.Info) clusterpb.ClusterServiceServer {
	return grpcadp.NewClusterServiceServer(n, raftTransport, servicePool, collector, store, c, ss, ib, rs, ms, bo, logger,
		cfg.RaftConfig.AdvertiseAddr,
		cfg.PeerServiceAdvertiseAddr(),
		cfg.ClusterID,
		info,
	)
}

func provideClusterBootstrapService(n *node.Node, raftTransport *node.DefaultTransport, ms *membership.Service, cfg Config, logger logging.Logger) clusterbootstrappb.ClusterBootstrapServiceServer {
	return grpcadp.NewClusterBootstrapServiceServer(
		n, raftTransport, ms, logger,
		cfg.ClusterID,
	)
}

func provideHTTPHandler(cfg Config, logger logging.Logger, backend httpcompat.Backend, authCfg internalauth.AuthConfig, info version.Info, applyService servicepb.BucketServiceServer, redactor *sensitive.Service) http.Handler {
	return httpcompat.NewHandler(logger, backend, authCfg, info, applyService, httpcompat.WithRedactor(redactor))
}

func provideHTTPBackend(node *node.Node, ctrl ctrl.Controller) httpcompat.Backend {
	return httpcompat.NewDefaultBackend(node, ctrl)
}

func provideAdmission(
	cfg Config,
	node *node.Node,
	store *dal.Store,
	logger logging.Logger,
	builder *plan.Builder,
	meterProvider metric.MeterProvider,
	hc *clusterhealth.HealthChecker,
	ks *keystore.KeyStore,
	ss *state.SharedState,
	attrs *attributes.Attributes,
) *admission.Admission {
	var opts []func(*admission.Admission)
	if cfg.AdmissionMetrics {
		opts = append(opts, admission.WithMetrics())
	}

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
		opts...,
	)
}

func provideControllers(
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
	redactor *sensitive.Service,
) (ctrl.Controller, *ctrl.DefaultController) {
	defaultCtrl := ctrl.NewDefaultController(admission, store, logger, attrs, rs, us, meterProvider.Meter("ctrl"), redactor)

	return NewRoutedController(
		defaultCtrl,
		raftNode,
		servicePool,
	), defaultCtrl
}

func provideControllerAdmission(service *admission.Admission) ctrl.Admission { return service }

func decorateHTTPHandler(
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
}

func registerBindingsLifecycle(lc fx.Lifecycle, bindings network.Bindings) {
	lc.Append(releaseBindingsHook(bindings))
}

func registerBucketService(serviceServer *grpcadp.ServiceServer, bucketServiceServer servicepb.BucketServiceServer) error {
	grpcadp.RegisterBucketService(serviceServer.GetServer(), bucketServiceServer)

	return nil
}

func registerClusterService(serviceServer *grpcadp.ServiceServer, clusterServiceServer clusterpb.ClusterServiceServer) error {
	grpcadp.RegisterClusterService(serviceServer.GetServer(), clusterServiceServer)

	return nil
}

func registerServiceServerLifecycle(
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
}

func registerPeerServiceServerLifecycle(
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
}

func registerHTTPServerLifecycle(lc fx.Lifecycle, cfg Config, handler http.Handler, bindings network.Bindings, logger logging.Logger, shutdowner fx.Shutdowner) {
	lc.Append(httpServerHook(handler, bindings.HTTP, fmt.Sprintf(":%d", cfg.HTTPPort), logger, shutdownRequester(shutdowner)))
}
