# Events & Mirror

Two leader-only background subsystems: sinks follow the committed audit sequence;
mirror workers poll external v2 sources and propose translated orders.

- **Events** (`internal/application/events`) delivers redacted audit envelopes to external sinks with at-least-once delivery and Raft-replicated cursors. See the [event structure](events.md#event-structure).
- **Mirror** (`internal/application/mirror`) — runs per-ledger ingest from an external source (HTTP or PostgreSQL) and translates the source's logs into `MirrorIngest` Raft commands.

Events and mirror configuration owners supply their URL redaction strategies to
the public projection service constructed at startup; see
[sensitive projection](../api/sensitive-projection.md#explicit-connection-formats).

## Documents

| Document | Description |
|----------|-------------|
| [events.md](events.md) | Audit envelopes, sink selection and delivery, broker routing, analytical tables, and HTTP acknowledgement and redirect rules. |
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
