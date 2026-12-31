package grpc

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
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type traceRecordingLeaderServer struct {
	servicepb.UnimplementedBucketServiceServer

	spanCtx chan trace.SpanContext
}

func (s *traceRecordingLeaderServer) Apply(ctx context.Context, _ *servicepb.ApplyRequest) (*servicepb.ApplyResponse, error) {
	s.spanCtx <- trace.SpanContextFromContext(ctx)
	if err := ggrpc.SetTrailer(ctx, metadata.Pairs(metadataKeyApplyReplayed, "false")); err != nil {
		return nil, err
	}

	return &servicepb.ApplyResponse{}, nil
}

func TestForwardedApplyPropagatesTraceContextToLeader(t *testing.T) {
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
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	// Resolve the "service" connection pool through transport.Module so this
	// test covers production DI wiring.
	var servicePool *transport.ConnectionPool
	app := fx.New(
		fx.NopLogger,
		fx.Supply(transport.TLSPolicy{}, transport.PoolConfig{}),
		transport.Module(),
		fx.Invoke(fx.Annotate(func(pool *transport.ConnectionPool) {
			servicePool = pool
		}, fx.ParamTags(`name:"service"`))),
	)
	require.NoError(t, app.Err())
	require.NoError(t, app.Start(t.Context()))
	t.Cleanup(func() {
		require.NoError(t, servicePool.Close())
		require.NoError(t, app.Stop(context.Background()))
	})

	leaderListener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	leaderServer := ggrpc.NewServer(ggrpc.StatsHandler(otelgrpc.NewServerHandler()))
	leader := &traceRecordingLeaderServer{spanCtx: make(chan trace.SpanContext, 1)}
	servicepb.RegisterBucketServiceServer(leaderServer, leader)
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- leaderServer.Serve(leaderListener) }()
	t.Cleanup(func() { leaderServer.Stop(); require.NoError(t, <-leaderDone) })

	const leaderID = uint64(1)
	require.NoError(t, servicePool.AddPeer(leaderID, leaderListener.Addr().String()))

	followerListener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	followerServer := ggrpc.NewServer(ggrpc.StatsHandler(otelgrpc.NewServerHandler()))
	followerImpl := &BucketServiceServerImpl{
		logger: logging.Testing(),
		ctrl:   NewLedgerGrpcClient(servicepb.NewBucketServiceClient(servicePool.GetConnection(leaderID))),
	}
	servicepb.RegisterBucketServiceServer(followerServer, followerImpl)
	followerDone := make(chan error, 1)
	go func() { followerDone <- followerServer.Serve(followerListener) }()
	t.Cleanup(func() { followerServer.Stop(); require.NoError(t, <-followerDone) })

	callerConn, err := ggrpc.NewClient(
		followerListener.Addr().String(),
		ggrpc.WithTransportCredentials(insecure.NewCredentials()),
		ggrpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, callerConn.Close()) })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ctx, rootSpan := tp.Tracer("test-caller").Start(ctx, "caller.apply")
	_, err = servicepb.NewBucketServiceClient(callerConn).Apply(ctx, &servicepb.ApplyRequest{})
	rootSpan.End()
	require.NoError(t, err)
	require.NoError(t, tp.ForceFlush(ctx))

	leaderSpanCtx := <-leader.spanCtx
	wantTraceID := rootSpan.SpanContext().TraceID()
	require.Equal(t, wantTraceID, leaderSpanCtx.TraceID(), "leader Apply span must stay in the caller's trace")

	spansByID := make(map[trace.SpanID]tracetest.SpanStub)
	for _, s := range exporter.GetSpans() {
		spansByID[s.SpanContext.SpanID()] = s
	}

	leaderSpan, ok := spansByID[leaderSpanCtx.SpanID()]
	require.True(t, ok, "leader server span should be recorded")
	require.Equal(t, trace.SpanKindServer, leaderSpan.SpanKind)

	// Leader server span's parent is the follower's outgoing gRPC client span.
	forwardClientSpan, ok := spansByID[leaderSpan.Parent.SpanID()]
	require.True(t, ok, "leader server span must parent to follower's outgoing client span")
	require.Equal(t, wantTraceID, forwardClientSpan.SpanContext.TraceID())
	require.Equal(t, trace.SpanKindClient, forwardClientSpan.SpanKind)

	// Follower's outgoing client span's parent is the follower's incoming server span.
	followerServerSpan, ok := spansByID[forwardClientSpan.Parent.SpanID()]
	require.True(t, ok, "follower client span must parent to follower's incoming server span")
	require.Equal(t, wantTraceID, followerServerSpan.SpanContext.TraceID())
	require.Equal(t, trace.SpanKindServer, followerServerSpan.SpanKind)

	// Follower's server span's parent is the caller's outgoing client span.
	callerClientSpan, ok := spansByID[followerServerSpan.Parent.SpanID()]
	require.True(t, ok, "follower server span must parent to caller's outgoing client span")
	require.Equal(t, wantTraceID, callerClientSpan.SpanContext.TraceID())
	require.Equal(t, trace.SpanKindClient, callerClientSpan.SpanKind)
	require.Equal(t, rootSpan.SpanContext().SpanID(), callerClientSpan.Parent.SpanID())
}
