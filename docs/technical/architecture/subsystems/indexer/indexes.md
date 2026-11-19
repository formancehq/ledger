# Indexes

## Overview

Indexes accelerate read queries over per-ledger attributes (notably metadata-keyed lookups on accounts and transactions). Their lifecycle, on-wire definition, and the statistics exposed through the inspection API are decoupled by design:

- The **`Index` proto** is the cluster-wide definition stored in the `SubAttrIndex` registry — what an index is, when it was created, what its current cluster-wide forward-encoding version is. It is a *projection* of the underlying `CreateIndex` / `SetMetadataFieldType` / `RemovedMetadataFieldType` / `DropIndex` / `DeleteLedger` audit logs (which are the only hash-bound records) and is re-derivable by replaying them — see [Checker Coverage](#checker-coverage).
- The **`IndexVersionState`** is the per-replica local view of the rewrite — which version is actually served by queries on this node.
- The **index statistics** (cardinality, min/max, existence counts) are **not persisted**. They are recomputed on demand by scanning Pebble whenever a client calls the inspect API.
- The **bloom filter counters** that show up in monitoring are *not* index statistics — they belong to the bloom layer described in [storage/attributes.md](../attributes/attributes.md).

This page describes how the three layers fit together, and where the checker verifies them.

## Index Definition

Each index is described by a `common.Index` proto, persisted in the `SubAttrIndex` registry. The relevant fields:

| Field | Role |
|-------|------|
| `id` (`IndexID`) | Tagged identifier — built-in (txn/log/account) or `Metadata(target, key)`. |
| `created_at` | Bookkeeping. |
| `ledger` | Empty for bucket-scoped audit indexes; set for ledger-scoped indexes. |
| `forward_encoding_version` | **Cluster-wide** version bumped on every audit event that requires the indexer to rewrite the forward index (`CreateIndex`, `SetMetadataFieldType`). |

Source: `internal/proto/commonpb/common.pb.go`.

Build progress is deliberately absent from the registry row: it is a per-replica concern. Queries consult the per-replica `IndexVersionState.CurrentVersion`, and the status API derives its display from that state next to the row's cluster-wide `forward_encoding_version`.

## Strict creation

[EN-2009](https://formance-team.atlassian.net/browse/EN-2009) requires a
successful fresh creation to mean that an index was actually created. This
keeps creation audit records unambiguous and avoids resetting a live registry
row. Strict rejection follows named-resource creation semantics; there is no
ensure/upsert mode or automatic skip. Operator ownership recovery and
conditional deletion of a replaced index remain separate concerns.

`CreateIndex` creates one registry entry per `(ledger, canonical IndexID)`.
The FSM reads that entry through its declared, scoped coverage before writing;
read or coverage failures propagate. An existing entry returns
`INDEX_ALREADY_EXISTS` (HTTP `409`, gRPC `AlreadyExists`) regardless of local
build progress or an in-flight schema rewrite. It does not reset `created_at`,
`forward_encoding_version`, bindings, or per-replica state, and emits no
`CreatedIndexLog` or new skipped-order log. A duplicate inside one atomic batch
fails the batch, rolling back earlier orders in that batch.

A retained batch idempotency key still replays the original batch result before
executing orders. This is distinct from a new create request, including one
with a different key. A committed drop or metadata-field removal deletes the
registry entry and permits a later fresh creation. Recreate starts the registry
version at 1; local version allocation retains its existing high-water guard.

## Per-Replica Version State

`readstore.IndexVersionState` is the only state that decides which keyspace queries scan on this replica. It lives under `SubInternalIndexVersion` in Pebble and is **not part of the audit chain** — it is a projection (a per-replica view of cluster-wide rewrite progress).

```go
type IndexVersionState struct {
    CurrentVersion     uint32 // version actually served by queries; 0 = not built locally
    PendingVersion     uint32 // target of an in-flight rewrite; 0 = no rewrite running
    ActivationSequence uint64 // log sequence CurrentVersion's keyspace became complete at; 0 = resolvable at any pin
    RewriteProgress    []byte // retained opaque tail; active cursors use BackfillKey instead
    HighWater          uint32 // highest version ever allocated locally — version numbers are single-use; survives a drop as the tombstone

    CurrentType         commonpb.MetadataType // declared type CurrentVersion's rows are encoded under (EN-1724)
    CurrentTypeDeclared bool                  // false = bound to no declared type; rows keep each value's natural encoding
    PendingType         commonpb.MetadataType // the retype's target: the type PendingVersion's rows are encoded under
    PendingTypeDeclared bool

    PreviousVersion            uint32 // retained predecessor; 0 = none
    PreviousType               commonpb.MetadataType
    PreviousTypeDeclared       bool
    PreviousActivationSequence uint64
    PreviousValidThrough       uint64 // last fold sequence received by predecessor
}
```

Source: `type IndexVersionState` in `internal/storage/readstore/store.go`.

The type bindings are what keep a retype invisible until the atomic switch: the
declared schema flips at FSM apply, but a query serves `CurrentVersion` and
must validate and encode its conditions under the type those rows actually
carry. The switch promotes `PendingType` into `CurrentType` together with the
version — binding and keyspace flip as one.

### Storage encoding

Fixed 43-byte header, followed by a variable-length opaque tail. The field remains encoded, but the current indexbuilder does not mutate it; both index-backfill and schema-rewrite cursors are persisted separately under `BackfillKey`.

```
[ current_version (4B BE) ][ pending_version (4B BE) ][ activation_sequence (8B BE) ][ high_water (4B BE) ][ current_type (1B) ][ pending_type (1B) ][ previous_version (4B BE) ][ previous_activation (8B BE) ][ previous_type (1B) ][ previous_valid_through (8B BE) ][ opaque_tail … ]
```

A type byte holds `0` for "no declared type bound" and `1 + MetadataType`
otherwise, keeping undeclared distinct from `METADATA_TYPE_STRING` (enum
value 0).

`encodeIndexVersionState` / `decodeIndexVersionState`: `internal/storage/readstore/store.go`.

### Versioned keyspace

Every metadata-index key is prefixed by `MetadataIndexPrefixV(..., version)`, and the same is true for the existence counters (`EntityExistsNonNullPrefixV`, `EntityExistsNullPrefixV`). Two adjacent versions coexist in Pebble while a rewrite is in flight:

```
v_current → served by queries
v_pending → populated by the backfill / rewrite task
```

The atomic switch is a single Pebble batch commit that flips `Pending → Current`. On the schema-rewrite path it retains the old version (`Previous*`) and its keys; they are garbage-collected by `retirePrevious` once the switch is flushed and no live read is pinned below the new version's activation, in one batch with the write that clears `Previous*`. The `CreateIndex` backfill path has no `v_old` to retain because the index was never served before. See [indexer.md — `completeBackfill`](indexer.md#completebackfill--the-switch) for the per-path detail.

## Build / Rewrite Lifecycle

A rewrite is driven by `indexbuilder.Builder` (`internal/application/indexbuilder/`). The relevant entry points:

- `handleCreatedIndexLog` — allocates `next = HighWater + 1`. If the durable ledger-history tracker is `EMPTY`, the index is promoted directly to `CurrentVersion=next`; if it is `NON_EMPTY`, the index gets `CurrentVersion=0`, `PendingVersion=next`, a persisted version-state row, and a `backfillTask` (`internal/application/indexbuilder/index_config.go`).
- `backfillTask` — opaque cursor that replays historical logs into `v_pending`, persisting progress in Pebble so a node restart resumes mid-rewrite (`internal/application/indexbuilder/backfill.go`).
- `completeBackfill` — when the cursor reaches the global indexer cursor, the **atomic switch** runs: `CurrentVersion ← PendingVersion`, `PendingVersion ← 0`, in one Pebble batch (`backfill.go:1197+`).
- `handleDroppedIndexLog` — removes the index from the in-memory config, cancels in-flight work, tombstones `IndexVersionState` while preserving `HighWater`, and purges metadata forward (`0x01`), existence (`0x02`), and reverse-map (`0x03`) rows in the same fold batch (`index_config.go`).

A `SetMetadataFieldType` order bumps the cluster-wide `forward_encoding_version` and triggers a **schema rewrite** — a distinct code path (`schemaRewriteTask` / `processSchemaRewrite`, see [indexer.md](indexer.md#changing-a-metadata-keys-type-setmetadatafieldtype)) that reuses the same versioning strategy: queries continue to serve `v_current` until each replica completes its local rewrite and flips its own switch. Read-side causal alignment is automatic through the projection's Raft progress certificate, while local rewrite readiness remains explicit in `IndexVersionState` — the certificate does not complete or promote a rewrite (see `api-comparison.md`).

```mermaid
stateDiagram-v2
    [*] --> Created: CreateIndex log
    Created --> Steady: ledger history EMPTY<br/>direct local promotion
    Created --> Backfilling: ledger history NON_EMPTY<br/>backfillTask runs
    Backfilling --> Backfilling: cursor advances<br/>writes to v_pending
    Backfilling --> Switched: cursor == global cursor<br/>atomic switch
    Switched --> Steady: v_old retired (flushed + no read pinned below activation)
    Steady --> Backfilling: SetMetadataFieldType<br/>(version++)
    Steady --> [*]: DropIndex
```

### Durable EMPTY/NON_EMPTY decision

The indexbuilder, not the FSM, owns one durable byte per active ledger incarnation under read-store key `[0xFE][0x09][ledger padded 64B]`. `CreateLedger` starts it at `EMPTY`; the first business-history payload changes it monotonically to `NON_EMPTY`; `DeleteLedger` removes it. The transition and the indexbuilder progress cursor commit in the same read-store batch, so proposal boundaries and restarts cannot change the answer.

The protobuf oneof annotations in `common.proto` are the build-enforced classification source. `CreatedTransaction`, `RevertedTransaction`, `SavedMetadata`, `AccountMetadataUpdated`, `DeletedMetadata`, and `OrderSkipped` are `HISTORY`. Schema, index, account-type, default-enforcement, and `FilledGap` payloads are `CONTROL`. Adding a new `LedgerLogPayload` arm without an explicit classification makes `just generate-proto` fail. A metadata-only Numscript execution therefore changes an `EMPTY` ledger to `NON_EMPTY` and is included when a later index backfills history.

- **`EMPTY`**: there is no business history to replay. The builder allocates `next = HighWater + 1`, persists `CurrentVersion=next, PendingVersion=0`, and creates neither a backfill task nor a cursor. This remains true when `CreateLedger`, CONTROL logs, and `CreateIndex` are in separate proposals.
- **`NON_EMPTY`**: the builder persists `CurrentVersion=0, PendingVersion=next`, schedules the normal historical backfill from the global cursor, and keeps queries behind `ErrIndexBuilding` until the atomic switch.
- **Missing or corrupt state**: the builder fails the replay invariant; it never silently treats an unproved ledger as empty. This terminal state wakes projection/checkpoint waiters with `ErrReadProjectionFailed` and makes the node's gRPC health report `NOT_SERVING`, so the process cannot remain apparently healthy with a permanently stale read projection.

`log_date` covers CONTROL as well as HISTORY. While a ledger is `EMPTY`, date rows are staged for every ledger-local CONTROL log even before the index is declared, which lets an EMPTY `log_date` creation promote immediately without omitting earlier configuration logs or its own `CreateIndex` log. If the first HISTORY arrives before `log_date` exists, that speculative prefix is deleted in the same fold and a future `NON_EMPTY` creation uses the complete backfill. An incarnation that remains `EMPTY` and never declares `log_date` deliberately retains this speculative prefix: discarding it earlier would make a later direct promotion omit the preceding CONTROL logs. Its retained size is therefore `O(CONTROL logs for the incarnation)` until `log_date` is created, the first HISTORY arrives, or the ledger is deleted.

### Log-date completeness

A date-filtered `ListLogs` must cover the same ledger-local log universe as
the unfiltered listing, including schema/index configuration logs and the
`CreateIndex` log itself. An all-covering date range must return that entire
listing; its complement must be empty.

EN-1987 originally satisfied this by always backfilling `log_date`, with a
process-local ledger-creation sequence bounding replay for born-empty ledgers.
The durable EMPTY path supersedes that exception: its speculative date rows
and direct promotion commit with the fold cursor, including across restart.
Keeping the exception would restore unnecessary replay work and a redundant
in-memory creation-sequence map. NON_EMPTY date indexes still backfill every
ledger-local log before the entity-only HISTORY dispatch gate. The retained
EN-1987 query regressions cover both paths; EMPTY lifecycle tests additionally
verify restart, direct readiness, and exact date rows.

## Restore Lifecycle

The index registry (the bucket-scoped `Index` rows under `SubAttrIndex`) is a
persisted projection of the audited order stream. A cross-cluster restore
copies those rows from the latest complete checkpoint. A later backup captures
subsequent creation, retype, drop, and metadata-removal effects in its own
checkpoint; the active restore path does not fold exported ledger logs.
The legacy export replay code has been removed.

The per-replica `IndexVersionState`, ledger-history tracker, native cursors, and index keyspaces live together in the peer read store. A checkpoint backup can carry that store as a separate physical checkpoint. On the restore target, the shared worker must resume from the saved audit cursor and certify progress in the destination cluster before serving dependent reads. See [read-index recovery](../backup/README.md#read-index-recovery) for the capture and restore boundaries.

A fresh read store first leaves registry entries unresolved, then replays the restored audit history from cursor zero: the replay reconstructs the history tracker and resolves each `CreatedIndexLog` to direct promotion for `EMPTY` or a normal task for `NON_EMPTY`. Reaching replay EOF with an unresolved registry row or an active ledger without a tracker is an invariant failure. A normal process restart keeps the read store and resumes the persisted tracker/version/cursor snapshot. Query checkpoints are physical read-store checkpoints, so they capture the tracker at the same committed boundary as the index data and progress cursor. On first boot after restore, startup rejects an unrelated existing read store, even if its cursors happen to match.

## Statistics (computed on demand)

There is **no persisted statistics structure**. The figures returned by `InspectIndex` are recomputed by scanning the aligned Pebble snapshot at the version resolved for the caller's fixed main-store pin.

For a default-consistency call, routing obtains a Raft read barrier and
`InspectIndex` waits until the local read projection certifies the fixed main
snapshot horizon before opening the snapshot it scans. `stale` skips the quorum
barrier but retains the same alignment to its fixed local main horizon.

The controller uses `PinnedVersionResolver` so a version activated after the
main snapshot cannot leak into the inspection. It holds an event-history lease
at the main snapshot's native sequence for the duration of the scan.
`readstore.InspectParams` accepts that resolved `Version`, the native
`HorizonSequence`, a mode, and pagination parameters. Every mode ignores later
membership events, including the existence events used by summary counts.
Three modes are supported (`internal/storage/readstore/inspect.go`):

| Mode | Output | Cost |
|------|--------|------|
| `InspectDistinctValuesMode` | Paginated set of distinct values for the metadata key. | One Pebble seek to the cursor, then linear iteration over the forward index — entries with the same value as the previous one are skipped (`bytes.Equal` check). For a key with many entities per value, walking enough rows to fill a `page_size` worth of *distinct* values can iterate over significantly more than `page_size` keys. |
| `InspectFacetsMode` | `(value, count)` pairs. | Linear scan of the value range. |
| `InspectSummaryMode` | `Cardinality`, `Min`, `Max`, `EntitiesWithKey`, `EntitiesWithNull`. | Full scan (metadata index + two existence prefixes). |

### `InspectResult`

```go
type InspectResult struct {
    Values           []*commonpb.MetadataValue
    Facets           []InspectFacetEntry
    Cardinality      uint64
    Min              *commonpb.MetadataValue
    Max              *commonpb.MetadataValue
    EntitiesWithKey  uint64
    EntitiesWithNull uint64
    HasMore          bool   // a further value beyond the page, in scan order
    FirstValue       []byte // encodings of the page's first and last values,
    LastValue        []byte // in scan order; nil when the page is empty
}
```

Source: `internal/storage/readstore/inspect.go`.

`InspectParams.CursorBytes` is the encoded value to resume past (exclusive) and
`InspectParams.Backward` scans in descending value order from before it. The
controller decodes the page token (its key is the base64url value encoding),
scans backward for a back token, reverses that page to ascending order, and
derives `next_cursor` / `previous_cursor` from the first and last values with
`pagecursor.Cursor.Links` (see [Pagination](../read-path/query-pipeline.md#pagination)).

`InspectParams.PageSize` defaults to 100 when it is zero and is capped at
`readstore.MaxInspectPageSize` (10000, the published HTTP `pageSize` maximum).
The cap applies in the read store, so HTTP and gRPC callers share it: a larger
request returns 10000 values or facets, `has_more`, and a next cursor.

### How `inspectSummary` works

1. Iterate `MetadataIndexPrefixV(..., version)` and count **distinct** value-encoded suffixes — that gives `Cardinality`, `Min`, `Max`.
2. Count keys under `EntityExistsNonNullPrefixV(...)` → `EntitiesWithKey`.
3. Count keys under `EntityExistsNullPrefixV(...)` → `EntitiesWithNull`.

Source: `internal/storage/readstore/inspect.go`.

The scan is unbuffered — each call rereads the full prefix. This is fine because inspect is a low-frequency operator/UI tool, not a query-planner input: the compiler builds iterators directly from filters and does not use a cost-based planner over these statistics. Prepared queries use that same compiler; see the [current query contract](../read-path/prepared-queries.md).

### Inspect consistency traceability

- **Need:** operators must not receive index statistics assembled from a main-store
  state and index membership from a different committed state.
- **Previous limitation:** `InspectIndex` scanned the current read-index head
  without proving that it covered, or trimming it back to, the fixed main-store
  snapshot used by the request.
- **Requirement:** every inspection mode must use one Raft-certified read-index
  snapshot and resolve membership at the main snapshot's native sequence.
- **Decision:** route the request barrier, reserve the event-history floor, obtain
  the projection snapshot through `AlignedIndexSnapshot`, resolve its pinned
  version, and pass `HorizonSequence` to each scan.
- **Validation:** controller-level skew coverage exercises the composed alignment
  path, routed-controller coverage proves barrier propagation, and readstore tests
  exercise horizon trimming in distinct-values, facets, and summary modes.

## API Surface

| Layer | Entry point |
|-------|-------------|
| gRPC | `BucketService.InspectIndex` (and `GetIndexStatus` / `GetIndexEntryStatus` / `GetIndex` / `ListIndexes` for the registry + version-state view). |
| HTTP | `GET /v3/{ledger}/indexes/{canonicalId}/inspect` with `?mode=distinct-values|facets|summary`. Sibling per-ledger routes: `GET /v3/{ledger}/indexes` (list), `GET /v3/{ledger}/indexes/{canonicalId}` (single entry), `.../status` (IndexEntry), `POST /v3/{ledger}/indexes` (create), `DELETE .../indexes/{canonicalId}` (drop). Bucket-wide / cluster-wide reads live under the reserved system segment `/v3/_/indexes/…`: `GET /v3/_/indexes` (list, `?scope=all\|bucket`), `GET /v3/_/indexes/status` (aggregated status), `GET /v3/_/indexes/{canonicalId}` (single bucket-scoped entry), `GET /v3/_/indexes/{canonicalId}/status`. All responses serialize the protobuf message in protobuf-JSON camelCase, wrapped in the `{data:…}` envelope. |
| CLI | `ledgerctl indexes inspect --ledger … --type account:metadata:color --mode summary` — see [ops/cli.md §indexes inspect](../../../../ops/cli.md). |

The controller (`internal/application/ctrl/controller_default.go`) gates the
inspect call on the pin-aware resolved version. A replica with no live local
version-state record returns `ErrIndexNotFound`. A version that exists locally
but activates after the main snapshot resolves to version zero and returns the
retryable `ErrIndexBuilding`; neither case scans an empty or future keyspace. A promotion committed but not yet flushed resolves to the version it replaced while the state retains one (`IndexVersionState.Previous*`), and to version zero otherwise, so the scan never runs against an unflushed keyspace.

## Bloom Filter Metrics (Not Index Stats)

Bloom filters are a separate optimisation that lives in front of the attribute caches. They expose OTel counters (`internal/infra/bloom/bloom.go`):

| Counter | Meaning |
|---------|---------|
| `bloom.lookups` | Total `MayContain` calls. |
| `bloom.negatives` | Certain misses (skipped Pebble fetch). |
| `bloom.adds` | Insertions. |
| `bloom.false_positives` | `MayContain` said maybe; Pebble said no. |

These are **monitoring signals**, not persisted state and not visible through any inspect endpoint. See [storage/attributes.md](../attributes/attributes.md) for the bloom layer.

## Checker Coverage

Because the index registry and the per-replica version state are projections (only the originating audit logs — `CreateIndex`, `SetMetadataFieldType`, `RemovedMetadataFieldType`, `DropIndex`, `DeleteLedger` — are hash-bound), the checker re-derives the expected set of indexes from the audit chain and compares it to the stored `SubAttrIndex` registry.

- `compareIndexes` verifies **presence and identity**, including `IndexID` and the audited `controller_id`.
- Build progress is **not part of the comparison** — it is not registry state. Queries gate on the per-replica `IndexVersionState.CurrentVersion` (see [No Cluster-Wide `IndexReady`](indexer.md#no-cluster-wide-indexready) in the indexer page).
- Mismatches emit `CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH`.

In-flight `IndexVersionState` is NOT checked: by design it is per-replica and may legitimately differ across nodes while a rewrite is propagating.

### Reverse-map integrity

The reverse map (`0x03`) is maintained in the per-replica readstore. Field removal uses a bounded `DeleteRange` across all versions, but the main-store checker does not scan this peer store. Detection and repair of readstore corruption remain part of the index builder's rebuild-health work (`EN-1514` / `EN-1323`).

## Summary

| Concern | Where it lives | Persisted? | Hash-bound? |
|---------|---------------|------------|-------------|
| Index definition (presence + `IndexID` + `controller_id`) | `commonpb.Index` in `SubAttrIndex` | Yes | No — projection of `CreateIndex` / `DropIndex` / `RemovedMetadataFieldType` / `DeleteLedger` logs (re-verified by `compareIndexes`). |
| Cluster-wide rewrite version | `Index.forward_encoding_version` | Yes (with the definition) | No — **not** re-verified by the checker. The version is informational at the registry level; the per-replica `IndexVersionState.CurrentVersion` is what queries gate on, and is also not checked across replicas (legitimately per-local). |
| Per-replica rewrite state | `IndexVersionState` in `SubInternalIndexVersion` | Yes | No — purely local; not compared across replicas. |
| Reverse-map row presence | `0x03` keyspace in the peer read store | Yes (peer store) | No — projection of the metadata logs. Neither row presence nor values are verified by the main-store checker. |
| Cardinality / Min / Max / null counts | Computed by `inspectSummary` on demand | **No** | N/A — derived from the live keyspace. |
| Bloom counters | OTel | No | N/A — monitoring only. |

## Historical address projection repair

Transaction ANY, SOURCE and DESTINATION mappings describe retained transaction
postings. The builder reconstructs these peer secondary indexes from the
committed transaction logs in each audit range.

An upgrade does not automatically revisit a READY index's historical rows.
Explicit drop/recreate schedules normal backfill on each replica. Unlike a
metadata-index drop, an address-index drop retains its role bucket, while
removing readiness and preserving the local version high-water. Backfill adds
omitted mappings and promotion gates availability until catch-up. This repairs
missing rows, not extra rows. Old frozen query checkpoints retain their original
copies. The operational sequence, ownership coordination and availability limits
are documented in [server upgrades](../../../../ops/upgrades.md#repairing-historical-transaction-address-indexes).

## Account balance index

Account discovery must support metadata and balance predicates independently
or together without a primary volume lookup for every candidate. Before this
index, balance values were available from primary volume cells but were not an
indexed account-selection field. A separate numeric projection fits the existing
query iterator and snapshot contracts; a value-only projection would still
require scanning cells for every balance range, while a complete memory index
would add replica memory and recovery requirements.

Create `account:balance` through the REST index routes or `ledgerctl indexes
create --ledger <ledger> --type account:balance` to enable account balance
predicates for every asset and color in a ledger. The typed gRPC/Atomic Apply ID
is `account_builtin:ACCT_BUILTIN_INDEX_BALANCE`. The Kubernetes operator accepts
`spec.indexes.account: [balance]` (alongside `asset` if required). Metadata indexes
remain independent: metadata-only queries require no balance index, balance-only
queries require no metadata index, and combined queries require their respective
indexes. Missing or locally unfinished indexes return the existing not-found
or building errors; balance predicates never fall back to primary volume reads.
Enable it only after every replica runs a binary supporting it. Older binaries
do not populate these rows; the [upgrade procedure](../../../../ops/upgrades.md#account-balance-filtering)
describes rollout and downgrade constraints.

The index is a rebuildable peer projection in the read store, outside the
primary-store checker scope. Its source is the immutable postings and post-commit volumes
on created and revert transactions. It changes no primary volume arithmetic or
existing transaction encoding. The new predicate can also be stored in a
prepared-query order; every replica must understand it before that order commits,
and older binaries cannot replay that new filter equivalently. See the
[capability rationale](../consensus/capabilities.md#account-balance-query-index).
Cross-cluster restore rebuilds the index from retained history using the restored
index declarations; it is not a new primary-store backup dataset. Query
checkpoints freeze its rows with the existing read store.

For each exact asset and color, the index stores numeric value/account membership
in the existing metadata-event keyspace under the private `b:` namespace.
The field encodes asset, precision and color. Values use a string envelope
containing a sign, a fixed-width hexadecimal magnitude length and hexadecimal
magnitude; negative lengths and magnitudes are complemented. Byte ordering
therefore preserves signed integer ordering without an int64 restriction.
The builder derives each previous balance from the immutable transaction:
`previous = postCommitBalance - netPostingDelta`. Posting deltas are aggregated
per account, exact asset and color, including both sides of self transfers.
The balance path performs no previous-value Pebble reads and writes no reverse
map. Metadata indexes retain their own reverse maps.

A changed balance appends `DEL(previous)` and `ADD(new)` at the transaction's
native sequence. A fresh cell's computed previous balance is zero: its orphan
`DEL(0)` preserves absence and is reclaimed by ordinary event GC. An unchanged
nonzero balance emits nothing. An unchanged zero emits `ADD(0)`, preserving
first-zero-touch visibility without needing an existence lookup. Whenever the
previous balance is zero, the builder also appends a non-null existence `ADD`;
this preserves the existing existence projection for fresh cells and can be
redundant for retained zero cells. All writes and fold progress share one batch.

The builder never fetches primary balance cells. Failed batches cancel durable
writes; no balance-specific overlay survives, and the cursor stays at the
previous committed boundary. Existing event leases and GC protect pinned
membership and reclaim obsolete events. The event encoding is unchanged;
[rollback to a lookup-based builder](../../../../ops/upgrades.md#account-balance-filtering)
requires rebuilding its reverse bookkeeping.

A late creation builds its pending version by ordered audit-entry replay. Live
folding does not write that pending version: a newer value arriving before an
older replayed value would create incorrect historical transitions. Replay is
bounded by the committed live-fold audit cursor before promotion. Complete
audit entries, projection writes and replay progress commit together; restart resumes that cursor. Promotion uses the
existing commit/flush readiness gate. Dropping the index clears its private
namespace and any legacy reverse bookkeeping; recreation uses the version high-water mark.

### Query cost

Equality streams the selected value's account-ordered events. A numeric range
scans only its bounded value interval, resolves membership at the query pin,
then materializes and sorts matching account addresses before boolean
composition and account-address pagination. It does not order results by
balance. Metadata and balance predicates compose through the existing iterator
algebra, without a cost-based planner.

With E event rows in the selected interval and M matching accounts, a range
costs O(E + M log M) time and O(M) result memory; equality avoids the range
materialization. An update aggregates P postings into C touched cells in O(P + C)
map operations and O(C) temporary memory, with arbitrary-precision arithmetic
proportional to operand size and a bounded number of projection writes per cell.
This work runs only when the balance index is declared. Removing lookup and
reverse-map writes trades those costs for arithmetic, fresh-cell orphan deletes,
and redundant zero/existence events. Measure hot cells, large working sets,
fresh cells and repeated zero balances before claiming a throughput improvement;
include bytes written and GC/compaction work alongside throughput and index lag. Broad predicates can still be expensive, especially before
history GC. The existing range engine has no hard match-cardinality cap or
balance-specific backpressure; page size does not bound this materialization.
Review measured peak memory against the deployment query-concurrency budget
before enabling broad predicates on large ledgers. This is not a constant-cost
nonzero bitmap or automatic predicate pushdown into a selective metadata branch.
