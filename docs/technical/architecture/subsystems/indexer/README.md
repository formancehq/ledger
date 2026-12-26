# Indexer

The index builder (`internal/application/indexbuilder`) folds the primary
audit history into the business and audit-search keyspaces on every replica.
It commits both projections and their shared audit cursor together. A log
watermark remains for sequence-bounded readers and backfills. Raft certificates
attest the primary horizon served by the local projections. `InspectIndex`
uses this contract to resolve the servable index version at its fixed pin.

## Documents

| Document | Description |
|----------|-------------|
| [indexes.md](indexes.md) | Strict index creation, index definition (`commonpb.Index`), durable EMPTY/NON_EMPTY ledger-history classification, per-replica `IndexVersionState`, on-demand statistics, checker coverage, and explicit historical address projection repair. |
| [indexer.md](indexer.md) | Indexer pipeline: builder loop, atomic tracker/version/task/cursor commits, boot recovery, handlers, event-GC scheduling, read-store and field/version-first reverse-map key layouts, atomic switch, schema rewrite. |
| [audit-indexes.md](audit-indexes.md) | Bucket audit index declarations, query availability, and recovery. |
| [operator-ownership.md](operator-ownership.md) | Recover operator index ownership from the registry, including the accepted manual-replacement race. |

## Related

- [Read path](../read-path/) — query consumer of the inverted index.
- [Read-index recovery](../backup/README.md#read-index-recovery) — how a restored node resumes indexing from a physical backup.
- [Storage](../storage/) — the read store is a separate Pebble DB with WAL disabled.
- [Attributes](../attributes/) — the same source attributes the indexer projects from.
