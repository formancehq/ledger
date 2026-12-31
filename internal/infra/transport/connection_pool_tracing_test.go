package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestDialOptions_WithTraceClient(t *testing.T) {
	t.Parallel()

	cfgPlain := PoolConfig{}
	cfgPlain.SetDefaults()
	optsPlain := dialOptions(insecure.NewCredentials(), cfgPlain)

	cfgTraced := PoolConfig{traceClient: true}
	cfgTraced.SetDefaults()
	optsTraced := dialOptions(insecure.NewCredentials(), cfgTraced)

	require.Equal(t, len(optsPlain)+1, len(optsTraced))
}

func TestModuleWiresServicePoolTracingOnly(t *testing.T) {
	t.Parallel()

	var (
		raftPool    *ConnectionPool
		servicePool *ConnectionPool
	)

	app := fx.New(
		fx.NopLogger,
		fx.Supply(TLSPolicy{}, PoolConfig{}),
		Module(),
		fx.Invoke(fx.Annotate(
			func(raft, service *ConnectionPool) {
				raftPool = raft
				servicePool = service
			},
			fx.ParamTags(`name:"raft"`, `name:"service"`),
		)),
	)
	require.NoError(t, app.Err())
	require.NotNil(t, raftPool)
	require.NotNil(t, servicePool)
	require.False(t, raftPool.config.traceClient)
	require.True(t, servicePool.config.traceClient)
}

type traceCheckingHealthServer struct {
	healthpb.UnimplementedHealthServer

	inner   *health.Server
	spanCtx chan trace.SpanContext
}

func (s *traceCheckingHealthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	s.spanCtx <- trace.SpanContextFromContext(ctx)

	return s.inner.Check(ctx, req)
}

func TestNewServiceConnectionPool_PropagatesTraceContext(t *testing.T) {
	originalProvider := otel.GetTracerProvider()
	originalPropagator := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(originalProvider)
		otel.SetTextMapPropagator(originalPropagator)
	})

	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	healthSrv := &traceCheckingHealthServer{
		inner:   health.NewServer(),
		spanCtx: make(chan trace.SpanContext, 2),
	}
	healthpb.RegisterHealthServer(srv, healthSrv)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	t.Cleanup(func() { srv.Stop(); require.NoError(t, <-done) })

	servicePool := NewServiceConnectionPool(TLSPolicy{}, PoolConfig{})
	t.Cleanup(func() { require.NoError(t, servicePool.Close()) })
	require.NoError(t, servicePool.AddPeer(1, lis.Addr().String()))

	raftPool := NewRaftConnectionPool(TLSPolicy{}, PoolConfig{})
	t.Cleanup(func() { require.NoError(t, raftPool.Close()) })
	require.NoError(t, raftPool.AddPeer(1, lis.Addr().String()))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Service pool propagates the parent trace ID to the peer server.
	serviceCtx, serviceParent := tp.Tracer("test").Start(ctx, "service.call")
	_, err = healthpb.NewHealthClient(servicePool.GetConnection(1)).Check(serviceCtx, &healthpb.HealthCheckRequest{})
	serviceParent.End()
	require.NoError(t, err)

	gotServiceSpan := <-healthSrv.spanCtx
	require.Equal(t, serviceParent.SpanContext().TraceID(), gotServiceSpan.TraceID())

	// Raft pool stays uninstrumented so Raft heartbeat/replication traffic is unaffected.
	raftCtx, raftParent := tp.Tracer("test").Start(ctx, "raft.call")
	_, err = healthpb.NewHealthClient(raftPool.GetConnection(1)).Check(raftCtx, &healthpb.HealthCheckRequest{})
	raftParent.End()
	require.NoError(t, err)

	gotRaftSpan := <-healthSrv.spanCtx
	require.NotEqual(t, raftParent.SpanContext().TraceID(), gotRaftSpan.TraceID())
}
