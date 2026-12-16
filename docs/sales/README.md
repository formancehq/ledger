# Ledger v3 — Product Overview

Ledger v3 embeds Pebble storage and uses Raft to order writes across a cluster.
It runs without an external PostgreSQL service. A three-voter cluster can
continue committing writes after one voter fails, provided the remaining
voters can communicate. See [availability and recovery](../ops/availability-and-recovery.md)
for quorum and recovery requirements.

## Performance

The [January 2026 staging benchmark](benchmarks.md) reported approximately
106,000 transactions per second with bulk requests of 50 transactions. These
are historical workload-specific measurements, not a throughput or latency
guarantee for the current release. Size a deployment using the
[deployment profiles](../ops/deployment-profiles.md) and test your workload.

## Persistence and backups

The server manages its embedded database, Raft state, and recovery lifecycle.
Use the supported [backup and restore procedure](../ops/backup-restore.md);
copying a live data directory is not a substitute for that procedure.

## Key Features

- **Cross-ledger atomic operations** -- gRPC `Apply` and HTTP `POST /v3/_/apply` support batches spanning ledgers; HTTP bulk requests are ledger-scoped
- **Numscript scripting** -- expressive transaction DSL with overdraft control, multi-source/destination routing, and fee calculation
- **Ed25519 request signing** -- signed write envelopes with configurable signature enforcement
- **Immutable audit log** -- records committed proposals and their outcomes in Raft order
- **Maintenance mode** -- graceful read-only mode for planned operations
- **Event sinks** -- Kafka, NATS, ClickHouse, and Databricks integrations via build tags
- **OpenTelemetry** -- traces, metrics, and logs with optional Pyroscope continuous profiling
- **Prepared queries** -- stored read-query definitions for reuse

## Detail Pages

| Document | Description |
|----------|-------------|
| [features.md](./features.md) | Feature matrix with implementation status |
| [benchmarks.md](./benchmarks.md) | Performance benchmarks and analysis |
| [v2-vs-v3.md](./v2-vs-v3.md) | Problems solved from Ledger v2 |
| [limitations.md](./limitations.md) | System limitations and capacity planning |
