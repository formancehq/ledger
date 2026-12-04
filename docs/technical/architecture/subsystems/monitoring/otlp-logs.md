# OTLP logs

`internal/infra/monitoring/otlplogs` tees zap records to the local console/JSON
encoder and an OpenTelemetry log exporter. The exporter accepts gRPC or HTTP
through `--otel-logs-exporter-otlp-mode`; an unknown mode fails logger startup.
Both transports use a `host:port` endpoint and the existing insecure flag to
disable TLS. The default remains gRPC.

`Logger.WithContext` retains the context on a lightweight logger wrapper and
attaches it as a zap field when a record is emitted. HTTP and gRPC request
loggers bind their request context, including access and internal-error logs.
The bridge uses the span context to populate native OTLP `traceId` and `spanId`.
The console branch removes that field before encoding, so context values do not
appear in local logs. A valid span context correlates logs even when the span
is not recording; ordinary logs have no native span identity. The resource
passed to `Logger` remains shared with traces and metrics.

The logger also exposes its underlying Zap logger after field enrichment. The
WAL uses this capability for etcd WAL diagnostics; losing it silently disables
those diagnostics.
