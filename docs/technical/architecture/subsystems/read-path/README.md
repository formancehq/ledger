# Read Path

The CQRS read side (`internal/application/ctrl` reads, `internal/query`,
`internal/storage/readstore`). Default live reads routed through `readCtrl` use
a `ReadIndex` quorum barrier to establish an applied-state horizon. Point reads
and unfiltered account/transaction queries then use the main store only.
Filtered account/transaction queries, every log query, and `InspectIndex`
additionally wait for the read index to align with that horizon before iterating
it. `stale` removes only the Raft barrier, checkpoint pairs are already frozen,
and audit-index and usagestore exceptions are documented in the
[consensus matrix](../consensus/raft-consensus.md#linearizable-reads-via-readindex)
and the pipeline pages.

Log-date first pages stream from the existing date index because log dates
and IDs share the FSM's monotone order; transaction date ranges still use
their general materializing path.

## Documents

| Document | Description |
|----------|-------------|
| [query-pipeline.md](query-pipeline.md) | End-to-end read flow: ReadIndex barrier, fixed Raft projection horizon, Pebble snapshots, named compilation inputs, shared condition resolution, iterator algebra, current-account versus historical exact-address matching, pagination, streaming. |
| [iterator-seek-contract.md](iterator-seek-contract.md) | Shared bounded log/transaction leaves, absolute Seek semantics across the iterator algebra in both directions, the AddressTxIterator materialized union, and the seekFloor/seekCeil exhaustion-proof cache. |
| [read-snapshot-consistency.md](read-snapshot-consistency.md) | Single-snapshot rule for controller reads that stitch LedgerInfo with attribute data. |
| [readstore-event-keys.md](readstore-event-keys.md) | Shared decoding and pinned resolution of metadata, existence, and account-asset events; lease-bounded reclamation and edge-triggered GC cycles. |
| [prepared-queries.md](prepared-queries.md) | Named pre-validated query templates: atomic target/filter updates, filter DSL, execution, shared LIST page-size limits, unfiltered volume aggregation, bloom acceleration. |
| [batch-aggregate-volumes.md](batch-aggregate-volumes.md) | `BatchAggregateVolumes`: several AggregateVolumes items, on any ledgers of the bucket, at one cut. Shared handle and index snapshot, per-ledger liveness re-check, stable index bindings, cancellation and lock hold, optional signed read attestation, and rolling upgrades. |
| [query-checkpoints.md](query-checkpoints.md) | Point-in-time snapshots, per-replica readiness, historical replay results, concurrent deletion, and safe cron scheduling. |
| [typed-metadata.md](typed-metadata.md) | Typed values, immutable primary metadata, declared schemas, and versioned index coercion. |
| [query-filter.md](query-filter.md) | Canonical HTTP QueryFilter surface: dual-format filter, parameter classification, textual/structured field parity and operator asymmetries, date coercion, AND-combination, audit field resolution. |
| [query-profile.md](query-profile.md) | Per-request read diagnostics: server-side phase breakdown (prepare/execute/barrier/deliver), why barrier and delivery are excluded from the server total, gRPC/HTTP parity, iterator tree. |

## Related

- [Internal Antithesis assertions](../../../contributing/antithesis-assertions.md) — read-barrier guards, successful projection-wait coverage and campaign applicability.
- [Indexer](../indexer/) — populates the read store the query path consumes.
- [Consensus](../consensus/) — `ReadIndex` quorum that gates default live reads (with stale/checkpoint exceptions).
- [FSM](../fsm/) — durable applied index used as the common projection horizon.
