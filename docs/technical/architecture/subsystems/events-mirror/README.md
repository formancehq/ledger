# Events & Mirror

Two leader-only background subsystems: events tail the committed global log;
mirror workers poll external v2 sources and propose translated orders.

- **Events** (`internal/application/events`) — emits domain events (transaction created, target-scoped metadata saved, account metadata updated by Numscript, etc.) to external sinks: NATS, Kafka, ClickHouse, Databricks, HTTP webhooks. At-least-once delivery, Raft-replicated cursors. Created-ledger events use a detached credential-redacted log projection; see [events](events.md#event-structure).
- **Mirror** (`internal/application/mirror`) — runs per-ledger ingest from an external source (HTTP or PostgreSQL) and translates the source's logs into `MirrorIngest` Raft commands.

Events and mirror configuration owners supply their URL redaction strategies to
the public projection service constructed at startup; see
[sensitive projection](../api/sensitive-projection.md#explicit-connection-formats).

## Documents

| Document | Description |
|----------|-------------|
| [events.md](events.md) | Domain event types, event sinks, exact ClickHouse UInt256 amount transport, nested account metadata and table upgrades, NATS ledger-name token encoding, and HTTP acknowledgement and redirect rules. |
| [mirror.md](mirror.md) | Mirror worker, PostgreSQL visibility and permanent-gap synchronization, source prerequisites and sequence-cache transition evidence, safe HTTP URL and PostgreSQL DSN parsing diagnostics, HTTP transport diagnostics for parseable and malformed redirects, ascending HTTP continuation, v2 source payload identity contract, asset mappings and stored-asset inventory, and promotion at cutover. |
| [cel-rewrite.md](cel-rewrite.md) | CEL rewrite engine that transforms transactions during mirror translation (rename addresses, transform metadata, drop transactions). |

Mirror [source initialization and cancellation](mirror.md#source-initialization-and-cancellation)
documents generation ownership, shutdown ordering, and source cleanup when
PostgreSQL startup is blocked.

Events [sink initialization and cancellation](events.md#sink-initialization-and-cancellation)
documents generation-scoped construction, cleanup ownership, and the remaining
driver cancellation limits during leadership loss and shutdown.

## Related

- [Consensus](../consensus/) — both workers rely on leader readiness and commit their progress through Raft.
