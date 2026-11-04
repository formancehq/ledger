# Architecture Documentation

Architecture documentation is organised by **subsystem** — each `subsystems/<name>/` directory groups the relevant code boundaries listed below and is self-contained with its own README.

Cross-cutting concerns (overall design, data flows shared across subsystems, the data model, the audit-and-checker invariants, low-level wire formats) live at the root.

`overview.md` is the **single canonical high-level architecture overview**. Do not create or maintain a second architecture narrative elsewhere; the historical `../architecture-overview.md` path is a compatibility redirect only.

## Start here

| Document | When to read it |
|----------|-----------------|
| [overview.md](overview.md) | First read — system components, main interactions, and high-level design. |
| [data-flows.md](data-flows.md) | Detailed sequence diagrams for write / read / synchronization flows. |
| [data-model.md](data-model.md) | Ledger system, transaction management, and data organisation. |
| [audit-vs-technical-state.md](audit-vs-technical-state.md) | Classification rule for audit-bound, checker-verified, and operational technical state. |

## Subsystems

| Subsystem | Code | Covers |
|-----------|------|--------|
| [admission](subsystems/admission/) | `internal/application/admission` | Request gateway, validation, signing, idempotency. |
| [api](subsystems/api/) | `internal/adapter/grpc`, `internal/adapter/http`, `internal/adapter/auth` | gRPC and HTTP transport surfaces. |
| [attributes](subsystems/attributes/) | `internal/infra/attributes`, `internal/infra/cache`, `internal/infra/bloom` | In-memory attribute caches, bloom filters, key hashing. |
| [backup](subsystems/backup/) | `internal/infra/backup`, `internal/application/backup` | Backup, restore, and the checkpoint restore contract. |
| [checker](subsystems/checker/) | `internal/application/check`, `internal/domain/replay` | Audit hash chain and integrity verification of persisted primary-store projections. |
| [consensus](subsystems/consensus/) | `internal/infra/node`, `internal/infra/transport` | Raft replication, global log, hybrid logical clock. |
| [events-mirror](subsystems/events-mirror/) | `internal/application/events`, `internal/application/mirror` | Event sinks (NATS / Kafka / ClickHouse / Databricks / HTTP) and mirror ingest. |
| [fsm](subsystems/fsm/) | `internal/infra/state`, `internal/infra/plan`, `internal/infra/preload`, `internal/domain/processing` | Deterministic apply path, business-order processing, cache layering, preload contract. |
| [indexer](subsystems/indexer/) | `internal/application/indexbuilder`, `internal/storage/readstore` (key layout) | Inverted-index builder, schema rewrite, atomic switch. |
| [kv](subsystems/kv/) | `internal/domain/processing`, `internal/infra/state`, `internal/application/check` | Audited per-ledger opaque key-value storage. |
| [monitoring](subsystems/monitoring/) | `internal/infra/monitoring` | Standard trace export and collector-side sampling. |
| [operator](subsystems/operator/) | `misc/operator` | Kubernetes lifecycle and automatic PVC expansion for Ledger clusters. |
| [read-path](subsystems/read-path/) | `internal/application/ctrl` (reads), `internal/query`, `internal/storage/readstore` | Query pipeline, prepared queries, query checkpoints, typed metadata. |
| [scripting](subsystems/scripting/) | numscript runtime + library | Reusable numscript programs and their lifecycle. |
| [storage](subsystems/storage/) | `internal/storage/dal`, `wal`, `spool`, `pebblecfg` | Pebble main store, WAL, snapshots, spool. |
| [usage](subsystems/usage/) | `internal/application/usagebuilder`, `internal/storage/usagestore` | Rebuildable usage counters and their peer-store lifecycle. |

## Cross-cutting

| Document | Why |
|----------|-----|
| [data-flows.md](data-flows.md) | Sequence diagrams that span multiple subsystems. |
| [data-model.md](data-model.md) | Ledgers, transactions, postings — the core domain shape. |
| [data-model/color-of-money.md](data-model/color-of-money.md) | Per-bucket "color of money" balance segregation — key encoding, numscript contract, collapse modes. |
| [audit-vs-technical-state.md](audit-vs-technical-state.md) | Boundary between business truth, governance truth, operational state, and rebuildable projections. |
| [core/plan-intent-verification.md](core/plan-intent-verification.md) | Coverage-only plans, seed ownership, and cache tombstone consistency. |
| [repository-invariant-gates.md](repository-invariant-gates.md) | Source, documentation, and CI checks that enforce selected contributor and FSM rules. |
| [primitives/uint256-wire-format.md](primitives/uint256-wire-format.md) | Fixed-width posting/persisted-bucket amounts and the distinction from unbounded API aggregate totals. |

## Conventions

Update the owning contract when a change affects API/CLI behavior, configuration,
operator procedures, durability, restore, or an architectural invariant. Internal
helpers and behavior-preserving refactors do not automatically require a new
page. Link new owning pages from the relevant subsystem README and update this
map when navigation changes. Follow the
[documentation maintenance guide](../contributing/documentation.md) and
[AGENTS.md](../../../AGENTS.md#documentation-maintenance).
