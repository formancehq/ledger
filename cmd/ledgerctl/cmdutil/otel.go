package cmdutil

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/user"
	"strconv"
	"strings"
	"time"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// tracerName identifies the instrumentation scope for spans created directly by
// ledgerctl (the per-invocation root span). RPC spans are created by the
// otelgrpc client stats handler under its own scope.
const tracerName = "github.com/formancehq/ledger/v3/cmd/ledgerctl"

// defaultServiceName is the service.name reported on spans when the standard
// OTEL_SERVICE_NAME env var is not set.
const defaultServiceName = "ledgerctl"

// otelShutdownTimeout bounds the time spent flushing buffered spans on exit so a
// dead or slow collector can never hang the CLI after the command has finished.
const otelShutdownTimeout = 5 * time.Second

// SetupTracing installs a global OpenTelemetry tracer provider and W3C trace
// context propagator, configured entirely from the standard OTEL_* environment
// variables documented by the OpenTelemetry SDK
// (https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/).
//
// Propagation is always enabled so the server-side spans share this CLI
// invocation's trace ID; spans are only exported to a backend when an OTLP
// endpoint is configured (OTEL_EXPORTER_OTLP_ENDPOINT /
// OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) or OTEL_TRACES_EXPORTER=otlp is set.
// Without an endpoint the CLI never attempts a connection, so default usage is
// unaffected. Inside a ledger pod, the server's go-libs trace settings stand in
// for a missing standard endpoint (see resolveTraceExport).
// OTEL_SDK_DISABLED=true disables tracing entirely.
//
// It always returns a non-nil shutdown func; the caller must invoke it before
// the process exits to flush buffered spans. Exporter misconfiguration is
// reported as a warning and degrades to propagation-only — it never blocks the
// command from running.
func SetupTracing(ctx context.Context, serviceVersion string) func(context.Context) {
	noop := func(context.Context) {}

	// Shell completion (cobra's hidden __complete* commands) runs on every TAB
	// press and may itself issue RPCs (e.g. --ledger name completion). Keep it
	// fast and side-effect free: never initialise an exporter or emit spans for
	// a completion request.
	if isCompletionRequest() {
		return noop
	}

	if strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true") {
		return noop
	}

	// Propagate trace context to the server regardless of whether we export, so
	// the server's spans join this invocation's trace.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	res, err := buildResource(ctx, serviceVersion)
	if err != nil {
		otelWarnf("OpenTelemetry: failed to build resource, using default: %v", err)

		res = resource.Default()
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
	}

	exporter, err := newSpanExporter(ctx)
	if err != nil {
		// Don't fail the command — fall back to propagation-only tracing.
		otelWarnf("OpenTelemetry: trace export disabled: %v", err)
	} else if exporter != nil {
		opts = append(opts, sdktrace.WithBatcher(exporter))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)

	return func(parent context.Context) {
		shutdownCtx, cancel := context.WithTimeout(parent, otelShutdownTimeout)
		defer cancel()

		_ = tp.ForceFlush(shutdownCtx)
		_ = tp.Shutdown(shutdownCtx)
	}
}

// otelWarnf reports an OpenTelemetry setup problem. It writes to stderr
// explicitly because SetupTracing runs before the command's PersistentPreRunE
// calls RoutePtermForStructuredOutput; a stdout warning here would land ahead of
// a --json/--yaml payload and make it unparsable.
func otelWarnf(format string, args ...any) {
	pterm.Warning.WithWriter(os.Stderr).Printfln(format, args...)
}

// buildResource describes this CLI process. service.name defaults to
// defaultServiceName and service.version to the build version, but both — along
// with any extra attributes — are overridden by OTEL_SERVICE_NAME /
// OTEL_RESOURCE_ATTRIBUTES because WithFromEnv is merged last.
func buildResource(ctx context.Context, serviceVersion string) (*resource.Resource, error) {
	return resource.New(ctx,
		resource.WithTelemetrySDK(),
		resource.WithAttributes(
			semconv.ServiceName(defaultServiceName),
			semconv.ServiceVersion(serviceVersion),
		),
		resource.WithFromEnv(),
	)
}

// Trace settings the ledger server reads through go-libs. Every ledger pod
// carries them (injected by the operator), so a ledgerctl run through
// `kubectl exec` inherits them; the standard OTEL_EXPORTER_OTLP_* names are
// not set there.
const (
	serverTracesEnv         = "OTEL_TRACES"
	serverTracesEndpointEnv = "OTEL_TRACES_EXPORTER_OTLP_ENDPOINT"
	serverTracesInsecureEnv = "OTEL_TRACES_EXPORTER_OTLP_INSECURE"
	serverTracesModeEnv     = "OTEL_TRACES_EXPORTER_OTLP_MODE"
)

// serverTraceEndpoint is the collector address taken from the server's go-libs
// trace settings, used only when no standard OTLP endpoint is configured.
type serverTraceEndpoint struct {
	// hostPort is passed to the SDK's WithEndpoint, like go-libs does.
	hostPort string
	// insecure adds WithInsecure. It is never set when a standard
	// OTEL_EXPORTER_OTLP_(TRACES_)INSECURE variable is present: SDK options
	// override the environment, so the option would silently defeat it.
	insecure bool
	// mode is the raw go-libs mode (grpc|http). It is validated only when no
	// standard protocol variable takes precedence over it.
	mode string
}

// traceExportPlan is the resolved export decision. A nil fallback means the
// SDK exporters configure themselves from the standard OTEL_EXPORTER_OTLP_*
// variables.
type traceExportPlan struct {
	enabled  bool
	protocol string
	fallback *serverTraceEndpoint
}

// newSpanExporter builds an OTLP span exporter from the environment, or
// returns (nil, nil) when no export is configured.
func newSpanExporter(ctx context.Context) (sdktrace.SpanExporter, error) {
	plan, err := resolveTraceExport()
	if err != nil || !plan.enabled {
		return nil, err
	}

	switch plan.protocol {
	case "grpc":
		return otlptracegrpc.New(ctx, plan.fallback.grpcOptions()...)
	case "http/protobuf", "http":
		return otlptracehttp.New(ctx, plan.fallback.httpOptions()...)
	default:
		return nil, fmt.Errorf("unsupported OTLP protocol %q (use \"grpc\" or \"http/protobuf\")", plan.protocol)
	}
}

// resolveTraceExport decides whether and how spans are exported.
//
// The standard OTEL_EXPORTER_OTLP_* variables always win. When no standard
// endpoint is set, the server's go-libs trace settings are used instead, so
// ledgerctl inside a ledger pod exports to the pod's collector. Without that
// fallback, OTEL_TRACES_EXPORTER=otlp alone would select the SDK default
// localhost:4317, where nothing listens in a ledger pod, and the exit flush
// would block for the whole otelShutdownTimeout on every invocation.
func resolveTraceExport() (traceExportPlan, error) {
	exporter := strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_TRACES_EXPORTER")))
	if exporter == "none" {
		return traceExportPlan{}, nil
	}

	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	}

	var fallback *serverTraceEndpoint
	if endpoint == "" {
		// The server reads OTEL_TRACES=false as "traces off". ledgerctl
		// follows it unless a standard endpoint asks for export explicitly.
		if enabled, err := strconv.ParseBool(strings.TrimSpace(os.Getenv(serverTracesEnv))); err == nil && !enabled {
			return traceExportPlan{}, nil
		}

		fallback = serverTraceEndpointFromEnv()
	}

	switch exporter {
	case "", "otlp":
		// Default ("") only enables export when an endpoint is configured, so we
		// never blindly dial localhost:4317 on a routine CLI invocation.
		if exporter == "" && endpoint == "" && fallback == nil {
			return traceExportPlan{}, nil
		}
	default:
		return traceExportPlan{}, fmt.Errorf("unsupported OTEL_TRACES_EXPORTER %q (only \"otlp\" is supported)", exporter)
	}

	protocol := strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")))
	if protocol == "" {
		protocol = strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL")))
	}
	if protocol == "" && fallback != nil {
		switch mode := strings.ToLower(strings.TrimSpace(fallback.mode)); mode {
		case "":
		case "grpc":
			protocol = "grpc"
		case "http":
			protocol = "http/protobuf"
		default:
			return traceExportPlan{}, fmt.Errorf("unsupported %s %q (use \"grpc\" or \"http\")", serverTracesModeEnv, mode)
		}
	}
	if protocol == "" {
		protocol = "grpc"
	}

	if protocol == "http/json" {
		// The OTel Go SDK ships no HTTP/JSON trace exporter — otlptracehttp only
		// speaks protobuf. Accepting http/json and routing it here would send
		// protobuf under a JSON-encoding request, which a JSON-only collector or
		// proxy silently drops. Reject it rather than mis-encoding.
		return traceExportPlan{}, fmt.Errorf("unsupported OTLP protocol %q (the Go SDK has no HTTP/JSON exporter; use \"grpc\" or \"http/protobuf\")", protocol)
	}

	return traceExportPlan{enabled: true, protocol: protocol, fallback: fallback}, nil
}

// serverTraceEndpointFromEnv reads the server's go-libs trace endpoint, or
// returns nil when none is set. go-libs passes a bare host:port to the SDK and
// selects plaintext with a separate insecure flag. As a ledgerctl extension
// (go-libs would hand the value to WithEndpoint unchanged), an http:// or
// https:// prefix is stripped and its scheme replaces the insecure flag.
//
// A standard OTEL_EXPORTER_OTLP_TRACES_INSECURE or OTEL_EXPORTER_OTLP_INSECURE
// variable, when present, keeps control of TLS: the SDK reads it from the
// environment, and no option is added that would override it.
func serverTraceEndpointFromEnv() *serverTraceEndpoint {
	raw := strings.TrimSpace(os.Getenv(serverTracesEndpointEnv))
	if raw == "" {
		return nil
	}

	ep := &serverTraceEndpoint{
		hostPort: raw,
		mode:     os.Getenv(serverTracesModeEnv),
	}
	if insecure, err := strconv.ParseBool(strings.TrimSpace(os.Getenv(serverTracesInsecureEnv))); err == nil {
		ep.insecure = insecure
	}

	if u, err := url.Parse(raw); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" {
		ep.hostPort = u.Host
		ep.insecure = u.Scheme == "http"
	}

	if strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_INSECURE")) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_INSECURE")) != "" {
		ep.insecure = false
	}

	return ep
}

// grpcOptions returns the gRPC exporter options for the go-libs endpoint. A
// nil receiver yields none, leaving the SDK on the standard variables.
func (e *serverTraceEndpoint) grpcOptions() []otlptracegrpc.Option {
	if e == nil {
		return nil
	}

	opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(e.hostPort)}
	if e.insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}

	return opts
}

// httpOptions returns the HTTP exporter options for the go-libs endpoint. A
// nil receiver yields none, leaving the SDK on the standard variables.
func (e *serverTraceEndpoint) httpOptions() []otlptracehttp.Option {
	if e == nil {
		return nil
	}

	opts := []otlptracehttp.Option{otlptracehttp.WithEndpoint(e.hostPort)}
	if e.insecure {
		opts = append(opts, otlptracehttp.WithInsecure())
	}

	return opts
}

// isCompletionRequest reports whether this process was invoked by cobra's shell
// completion machinery (the hidden __complete / __completeNoDesc commands the
// shell calls on TAB), rather than by a user running a real command.
func isCompletionRequest() bool {
	if len(os.Args) < 2 {
		return false
	}

	switch os.Args[1] {
	case cobra.ShellCompRequestCmd, cobra.ShellCompNoDescRequestCmd:
		return true
	default:
		return false
	}
}

// StartRootSpan opens the per-invocation root span. RPC spans created by the
// otelgrpc client handler nest under it because the returned context is threaded
// through cobra via ExecuteContext. The span is named generically here; once the
// target subcommand is known, NameCommandSpan refines it.
func StartRootSpan(ctx context.Context) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, "ledgerctl",
		trace.WithAttributes(invocationAttributes()...),
	)
}

// invocationAttributes captures who ran the CLI and from where, so a trace can
// be attributed to a host and an operator. Each attribute is best-effort:
// lookups that fail (e.g. user.Current in a static binary without cgo) are
// simply omitted rather than failing the command.
func invocationAttributes() []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 2)

	if host, err := os.Hostname(); err == nil && host != "" {
		attrs = append(attrs, semconv.HostName(host))
	}

	if u, err := user.Current(); err == nil && u.Username != "" {
		attrs = append(attrs, semconv.ProcessOwner(u.Username))
	}

	return attrs
}

// NameCommandSpan renames the active root span to the resolved command path
// (e.g. "ledgerctl transactions get") and records the invoked command as an
// attribute. It is a no-op when no recording span is active.
func NameCommandSpan(cmd *cobra.Command) {
	span := trace.SpanFromContext(cmd.Context())
	if !span.IsRecording() {
		return
	}

	span.SetName(cmd.CommandPath())
	span.SetAttributes(attribute.String("ledgerctl.command", cmd.CommandPath()))
}

// RecordSpanError marks the active span (from cmd's context) as failed. Used on
// the top-level error path so a failed invocation is visible in the trace.
func RecordSpanError(span trace.Span, err error) {
	if err == nil || !span.IsRecording() {
		return
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}
