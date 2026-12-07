package cmdutil

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace/noop"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// otelEnvVars lists every variable resolveTraceExport or the OTLP trace
// exporters read. Tests blank them all first so the developer's or CI's own
// OTEL settings (compression, TLS files, headers...) cannot leak in; the SDK
// treats an empty value as unset.
var otelEnvVars = []string{
	"OTEL_SDK_DISABLED",
	"OTEL_TRACES_EXPORTER",
	"OTEL_TRACES_SAMPLER",
	"OTEL_TRACES_SAMPLER_ARG",
	"OTEL_EXPORTER_OTLP_ENDPOINT",
	"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	"OTEL_EXPORTER_OTLP_PROTOCOL",
	"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
	"OTEL_EXPORTER_OTLP_INSECURE",
	"OTEL_EXPORTER_OTLP_TRACES_INSECURE",
	"OTEL_EXPORTER_OTLP_HEADERS",
	"OTEL_EXPORTER_OTLP_TRACES_HEADERS",
	"OTEL_EXPORTER_OTLP_COMPRESSION",
	"OTEL_EXPORTER_OTLP_TRACES_COMPRESSION",
	"OTEL_EXPORTER_OTLP_TIMEOUT",
	"OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
	"OTEL_EXPORTER_OTLP_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_CLIENT_KEY",
	"OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY",
	"OTEL_BSP_SCHEDULE_DELAY",
	"OTEL_BSP_EXPORT_TIMEOUT",
	"OTEL_BSP_MAX_QUEUE_SIZE",
	"OTEL_BSP_MAX_EXPORT_BATCH_SIZE",
	serverTracesEnv,
	serverTracesEndpointEnv,
	serverTracesInsecureEnv,
	serverTracesModeEnv,
}

func setOTELEnv(t *testing.T, env map[string]string) {
	t.Helper()

	for _, name := range otelEnvVars {
		t.Setenv(name, "")
	}
	for name, value := range env {
		t.Setenv(name, value)
	}
}

// podTraceEnv is the trace configuration the operator injects into every
// ledger pod (observed on a live cluster): go-libs names only, no standard
// OTEL_EXPORTER_OTLP_* endpoint.
func podTraceEnv(endpoint, mode string) map[string]string {
	return map[string]string{
		"OTEL_TRACES_EXPORTER":  "otlp",
		serverTracesEnv:         "true",
		serverTracesEndpointEnv: endpoint,
		serverTracesInsecureEnv: "true",
		serverTracesModeEnv:     mode,
	}
}

// These tests mutate process environment (t.Setenv), so they cannot run in
// parallel.
func TestResolveTraceExport(t *testing.T) {
	tests := []struct {
		name         string
		env          map[string]string
		wantEnabled  bool
		wantProtocol string
		wantFallback *serverTraceEndpoint
		wantErr      string
	}{
		{
			name: "nothing configured",
		},
		{
			name:         "standard endpoint",
			env:          map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4317"},
			wantEnabled:  true,
			wantProtocol: "grpc",
		},
		{
			name:         "pod env uses the server endpoint",
			env:          podTraceEnv("collector.monitoring:4317", "grpc"),
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector.monitoring:4317", insecure: true, mode: "grpc"},
		},
		{
			name:         "server endpoint enables export without OTEL_TRACES_EXPORTER",
			env:          map[string]string{serverTracesEndpointEnv: "collector:4317"},
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4317"},
		},
		{
			name:         "server http mode maps to http/protobuf",
			env:          podTraceEnv("collector:4318", "http"),
			wantEnabled:  true,
			wantProtocol: "http/protobuf",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4318", insecure: true, mode: "http"},
		},
		{
			name: "server endpoint scheme decides TLS",
			env: map[string]string{
				serverTracesEndpointEnv: "https://collector:4317",
				serverTracesInsecureEnv: "true",
			},
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4317"},
		},
		{
			name: "standard endpoint wins over the server endpoint",
			env: func() map[string]string {
				env := podTraceEnv("collector:4318", "http")
				env["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://other:4317"

				return env
			}(),
			wantEnabled:  true,
			wantProtocol: "grpc",
		},
		{
			name: "standard protocol wins over the server mode",
			env: func() map[string]string {
				env := podTraceEnv("collector:4318", "http")
				env["OTEL_EXPORTER_OTLP_PROTOCOL"] = "grpc"

				return env
			}(),
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4318", insecure: true, mode: "http"},
		},
		{
			name: "OTEL_TRACES=false disables the pod fallback",
			env: func() map[string]string {
				env := podTraceEnv("collector:4317", "grpc")
				env[serverTracesEnv] = "false"

				return env
			}(),
		},
		{
			name: "OTEL_TRACES=false stops the localhost default",
			env:  map[string]string{"OTEL_TRACES_EXPORTER": "otlp", serverTracesEnv: "false"},
		},
		{
			name: "OTEL_TRACES=false does not override a standard endpoint",
			env: map[string]string{
				serverTracesEnv:               "false",
				"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4317",
			},
			wantEnabled:  true,
			wantProtocol: "grpc",
		},
		{
			name: "OTEL_TRACES_EXPORTER=none wins over the server endpoint",
			env: func() map[string]string {
				env := podTraceEnv("collector:4317", "grpc")
				env["OTEL_TRACES_EXPORTER"] = "none"

				return env
			}(),
		},
		{
			name: "standard protocol makes an invalid server mode irrelevant",
			env: func() map[string]string {
				env := podTraceEnv("collector:4317", "carrier-pigeon")
				env["OTEL_EXPORTER_OTLP_PROTOCOL"] = "grpc"

				return env
			}(),
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4317", insecure: true, mode: "carrier-pigeon"},
		},
		{
			name: "standard insecure variable keeps control of TLS",
			env: func() map[string]string {
				env := podTraceEnv("collector:4317", "grpc")
				env["OTEL_EXPORTER_OTLP_INSECURE"] = "false"

				return env
			}(),
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4317", mode: "grpc"},
		},
		{
			name: "standard traces insecure variable keeps control of TLS",
			env: func() map[string]string {
				env := podTraceEnv("http://collector:4317", "grpc")
				env["OTEL_EXPORTER_OTLP_TRACES_INSECURE"] = "false"

				return env
			}(),
			wantEnabled:  true,
			wantProtocol: "grpc",
			wantFallback: &serverTraceEndpoint{hostPort: "collector:4317", mode: "grpc"},
		},
		{
			name: "OTEL_TRACES_EXPORTER=none ignores an invalid server mode",
			env: func() map[string]string {
				env := podTraceEnv("collector:4317", "carrier-pigeon")
				env["OTEL_TRACES_EXPORTER"] = "none"

				return env
			}(),
		},
		{
			name:    "unknown server mode is rejected",
			env:     podTraceEnv("collector:4317", "carrier-pigeon"),
			wantErr: serverTracesModeEnv,
		},
		{
			name:    "http/json is rejected",
			env:     map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/json"},
			wantErr: "HTTP/JSON",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setOTELEnv(t, tt.env)

			plan, err := resolveTraceExport()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantEnabled, plan.enabled)
			require.Equal(t, tt.wantProtocol, plan.protocol)
			require.Equal(t, tt.wantFallback, plan.fallback)
		})
	}
}

// recordingTraceService is a minimal OTLP gRPC collector that reports each
// export request it receives.
type recordingTraceService struct {
	coltracepb.UnimplementedTraceServiceServer

	received chan *coltracepb.ExportTraceServiceRequest
}

func (s *recordingTraceService) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	s.received <- req

	return &coltracepb.ExportTraceServiceResponse{}, nil
}

// runTracedInvocation does what main does for one CLI run: set up tracing,
// emit the root span, and flush on exit.
//
// Afterwards it installs an explicit no-op provider and propagator. Restoring
// the saved globals would not work: OTel's initial globals are delegates, and
// the first SetTracerProvider points them at the test provider for good.
// No-op values behave like the unconfigured initial state.
func runTracedInvocation(t *testing.T) {
	t.Helper()

	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})

	shutdown := SetupTracing(t.Context(), "test")
	_, span := StartRootSpan(t.Context())
	span.End()
	shutdown(t.Context())
}

func requireExportedRootSpan(t *testing.T, req *coltracepb.ExportTraceServiceRequest) {
	t.Helper()

	require.NotEmpty(t, req.GetResourceSpans())
	scopeSpans := req.GetResourceSpans()[0].GetScopeSpans()
	require.NotEmpty(t, scopeSpans)
	require.NotEmpty(t, scopeSpans[0].GetSpans())
	require.Equal(t, "ledgerctl", scopeSpans[0].GetSpans()[0].GetName())
}

// Regression: inside a ledger pod only the go-libs trace variables are set.
// ledgerctl used to export to the SDK default localhost:4317 and block on exit
// for the full otelShutdownTimeout. The span must reach the pod's collector.
func TestSetupTracingExportsToServerGRPCEndpoint(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	svc := &recordingTraceService{received: make(chan *coltracepb.ExportTraceServiceRequest, 4)}
	srv := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(srv, svc)
	go func() { _ = srv.Serve(lis) }() // Serve returns when Stop runs at cleanup.
	t.Cleanup(srv.Stop)

	setOTELEnv(t, podTraceEnv(lis.Addr().String(), "grpc"))

	runTracedInvocation(t)

	select {
	case req := <-svc.received:
		requireExportedRootSpan(t, req)
	default:
		require.FailNow(t, "the collector received no spans before shutdown returned")
	}
}

func TestSetupTracingExportsToServerHTTPEndpoint(t *testing.T) {
	received := make(chan *coltracepb.ExportTraceServiceRequest, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			http.NotFound(w, r)

			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}

		req := &coltracepb.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(body, req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}
		received <- req

		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	setOTELEnv(t, podTraceEnv(srv.Listener.Addr().String(), "http"))

	runTracedInvocation(t)

	select {
	case req := <-received:
		requireExportedRootSpan(t, req)
	default:
		require.FailNow(t, "the collector received no spans before shutdown returned")
	}
}
