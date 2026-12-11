package otlplogs

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"

	"github.com/formancehq/go-libs/v5/pkg/observe"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

type resourceLogReceiver struct {
	collector.UnimplementedLogsServiceServer

	received chan *collector.ExportLogsServiceRequest
}

func (r *resourceLogReceiver) Export(ctx context.Context, request *collector.ExportLogsServiceRequest) (*collector.ExportLogsServiceResponse, error) {
	select {
	case r.received <- request:
		return &collector.ExportLogsServiceResponse{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Logger changes the global log provider, so this collector test runs serially.
func TestLoggerExportsSharedTraceResource(t *testing.T) {
	previousProvider := otel.GetLoggerProvider()
	t.Cleanup(func() { otel.SetLoggerProvider(previousProvider) })

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	receiver := &resourceLogReceiver{received: make(chan *collector.ExportLogsServiceRequest, 1)}
	collector.RegisterLogsServiceServer(server, receiver)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-served)
	})

	sharedResource, err := observe.BuildResource("ledger", []string{
		"service.name=ledger-custom", "service.version=overridden-build", "deployment.environment=regression",
	}, "3.0.0-build")
	require.NoError(t, err)
	spanExporter := tracetest.NewInMemoryExporter()
	traceProvider := sdktrace.NewTracerProvider(sdktrace.WithResource(sharedResource), sdktrace.WithSyncer(spanExporter))
	t.Cleanup(func() { require.NoError(t, traceProvider.Shutdown(context.Background())) })
	_, span := traceProvider.Tracer("resource-regression").Start(t.Context(), "request")
	span.End()
	spans := spanExporter.GetSpans()
	require.Len(t, spans, 1)

	logger, err := Logger(ModuleConfig{
		Exporter:   OTLPExporter,
		OTLPConfig: &OTLPConfig{Mode: "grpc", Endpoint: listener.Addr().String(), Insecure: true},
		Resource:   sharedResource, Output: io.Discard, Level: logging.InfoLevel,
	})
	require.NoError(t, err)
	provider, ok := otel.GetLoggerProvider().(*sdklog.LoggerProvider)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	logger.Info("shared-resource-regression")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, provider.ForceFlush(ctx))
	select {
	case request := <-receiver.received:
		require.Len(t, request.GetResourceLogs(), 1)
		exported := request.GetResourceLogs()[0]
		got := make(map[string]string)
		for _, attribute := range exported.GetResource().GetAttributes() {
			got[attribute.GetKey()] = attribute.GetValue().GetStringValue()
		}
		want := make(map[string]string)
		for _, attribute := range spans[0].Resource.Attributes() {
			want[string(attribute.Key)] = attribute.Value.AsString()
		}
		require.Equal(t, want, got, "logs and actual exported spans must share all resource attributes")
		require.Equal(t, spans[0].Resource.SchemaURL(), exported.GetSchemaUrl())
		require.Len(t, exported.GetScopeLogs(), 1)
		require.Len(t, exported.GetScopeLogs()[0].GetLogRecords(), 1)
		require.Equal(t, "shared-resource-regression", exported.GetScopeLogs()[0].GetLogRecords()[0].GetBody().GetStringValue())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// Logger changes the global provider, so this test runs serially.
func TestLoggerExportsNativeSpanIdentity(t *testing.T) {
	previousProvider := otel.GetLoggerProvider()
	t.Cleanup(func() { otel.SetLoggerProvider(previousProvider) })
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	receiver := &resourceLogReceiver{received: make(chan *collector.ExportLogsServiceRequest, 4)}
	collector.RegisterLogsServiceServer(server, receiver)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-served) })

	output := &threadSafeBuf{}
	logger, err := Logger(ModuleConfig{Exporter: OTLPExporter,
		OTLPConfig: &OTLPConfig{Mode: "grpc", Endpoint: listener.Addr().String(), Insecure: true},
		Output:     output, FormatJSON: true, Level: logging.InfoLevel})
	require.NoError(t, err)
	provider := otel.GetLoggerProvider().(*sdklog.LoggerProvider)
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	spanExporter := tracetest.NewInMemoryExporter()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExporter))
	t.Cleanup(func() { require.NoError(t, tracer.Shutdown(context.Background())) })
	ctx, span := tracer.Tracer("native-log-identity").Start(t.Context(), "request")
	logger.WithContext(ctx).WithField("request", "recording").Info("recording-span")
	span.End()
	spans := spanExporter.GetSpans()
	require.Len(t, spans, 1)
	spanContext := spans[0].SpanContext
	traceID, spanID := spanContext.TraceID(), spanContext.SpanID()
	remote := trace.NewSpanContext(trace.SpanContextConfig{TraceID: spanContext.TraceID(), SpanID: spanContext.SpanID(), TraceFlags: spanContext.TraceFlags()})
	logger.WithContext(trace.ContextWithSpanContext(t.Context(), remote)).Info("non-recording-span")
	logger.WithField("request", "before-context").WithContext(ctx).Info("field-before-context")
	_, err = logger.WithContext(ctx).Writer().Write([]byte("panic-stack-record\n"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return strings.Contains(output.String(), "panic-stack-record") }, 5*time.Second, 10*time.Millisecond)
	logger.Info("ordinary-log")
	flushCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, provider.ForceFlush(flushCtx))
	seen := make(map[string]bool)
	for len(seen) < 5 {
		select {
		case request := <-receiver.received:
			for _, resource := range request.GetResourceLogs() {
				for _, scope := range resource.GetScopeLogs() {
					for _, record := range scope.GetLogRecords() {
						message := record.GetBody().GetStringValue()
						require.False(t, seen[message], "duplicate log record %q", message)
						seen[message] = true
						if message == "ordinary-log" {
							require.Empty(t, record.GetTraceId())
							require.Empty(t, record.GetSpanId())
						} else {
							require.Equal(t, traceID[:], record.GetTraceId(), message)
							require.Equal(t, spanID[:], record.GetSpanId(), message)
						}
					}
				}
			}
		case <-flushCtx.Done():
			t.Fatalf("waiting for exported logs: %v (received %v)", flushCtx.Err(), seen)
		}
	}
	require.Equal(t, map[string]bool{
		"recording-span": true, "non-recording-span": true,
		"field-before-context": true, "panic-stack-record": true,
		"ordinary-log": true,
	}, seen)
	require.NotContains(t, output.String(), otelContextField)
}
