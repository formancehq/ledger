# Usage

The background usage builder folds audited orders and produced logs into
rebuildable counters and template invocation records on each replica.

The projections it maintains are exposed by the API — `GET /v3/{ledger}/stats` for the aggregate counters, `GET /v3/{ledger}/numscripts/{name}/usage` for per-template invocation counts.

## Documents

| Document | Description |
|----------|-------------|
| [usagebuilder.md](usagebuilder.md) | Pipeline mechanics: builder loop, audit-chain tailing, per-batch commit, log-payload consumption. |
| [counters.md](counters.md) | Counter definitions, storage keys, `LedgerLog.{purged,new_kept}_volumes` split, formula for each counter. |

## Related

- [Indexer](../indexer/) — sibling subsystem with the same audit-tailing shape, but writes to a different secondary store (`readstore`).
- [Checker](../checker/) — verifies primary-store projections against the audit chain (`compareExclusionProjections` for exclusion tuples); it does not verify usagestore counters.
- [Storage](../storage/) — the usage store is a peer Pebble instance to the readstore, with its WAL disabled and durability established by explicit flush watermarks.
