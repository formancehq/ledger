# Indexer Pipeline

## Overview

The **indexer** (`internal/application/indexbuilder`) is the background goroutine that turns committed audit logs into the inverted, queryable keyspaces consumed by the read API. It runs on every node — leader and followers alike — and is intentionally **decoupled from the FSM hot path**: the FSM commits the main store + audit log, then signals the indexer; the indexer reads from its own Pebble read handle and writes to the **read store**, a separate Pebble database with WAL disabled.

This page covers the pipeline mechanics. For the **what** of indexes (definition proto, version state, on-demand statistics, checker coverage), see [indexes.md](indexes.md).

## Builder Lifecycle

### Wake-up

```mermaid
flowchart LR
    FSM["FSM Commit<br/><i>infra/state/machine.go</i>"] -->|NotifyLogsCommitted| SIG["signal.Notifications.LogCommitted"]
    SIG -->|select case| LOOP["Builder.loop()"]
    TICK["100 ms Ticker"] -->|fallback case| LOOP
```

| Trigger | Source |
|---------|--------|
| FSM commit signal | `signal.Notifications.LogCommitted.C()` — fired by the FSM committer via `NotifyLogsCommitted(lastSeq)` (`internal/pkg/signal/notifications.go`). |
| 100 ms fallback ticker | `time.NewTicker(100 * time.Millisecond)` in `Builder.loop()`. Guarantees progress even if the signal layer is starved. |
| Cancellation | `ctx.Done()` (wired through `worker.Worker`). |

The ticker is intentional: an indexer that wakes only on signal would stall on signal-channel loss or under heavy GC pressure. The 100 ms cap bounds query-staleness even in the worst case.

Event-history GC uses the same wakes but is edge-triggered rather than periodic.
Each metadata (`0x01`), entity-exists (`0x02`), account-asset (`0x0C`), and asset-account (`0x0E`) zone records the stable
`(lease-bounded watermark, committed write epoch)` tuple covered by its last
complete traversal. Once all zones complete, idle ticks perform no event-zone
iteration until the watermark advances or a successfully committed batch adds
an event to the affected zone. The write epochs are per-zone, so a
metadata-only event does not rescan entity existence.

### Goroutine ownership

`Builder.Start()` wraps `Builder.loop(ctx)` in a `worker.New().RunCtx(...)` (`internal/pkg/worker`). The worker owns goroutine lifetime; `Builder.Stop()` cancels the worker's context and waits for the loop to drain. There is **no panic recovery** inside the loop — an indexer panic is a non-recoverable invariant violation (see `feedback_no_soft_wall_crash_on_invariant`).

### Boot

On `Start()`, the builder runs a boot prologue (`bootInit`) that rebuilds the in-memory index-config cache and seeds the progress cursors as a single **retryable unit**:

1. Pins one read-store snapshot and reads the main progress cursor, every durable per-ledger `EMPTY`/`NON_EMPTY` history byte (`SubInternalLedgerHistory`), and all `IndexVersionState` entries from that same view.
2. Rebuilds the index-config cache (`initIndexConfig`) at that recovered cursor. Ledger history seeds the historical ledgers; active version identities restore their dispatch entries, even when a newer main-store snapshot already contains their drop or ledger deletion. Current versions are live; pending-only versions resume historical backfills; current plus pending resumes a reverse-map schema rewrite with the persisted type binding and task cursor. Tombstones retain their version allocation high-water mark without activating an index. The main snapshot supplies bucket-scoped declarations and replay obligations: a registry row without a local active version must be resolved by its `CreatedIndexLog`, and a historical ledger already absent from main must reach `DeleteLedger`. That snapshot must contain every log up to the recovered cursor. Both stores commit with `pebble.NoSync` and lose unsynced writes independently on a crash, so the main store can reopen behind the read store; on an out-of-sync restart the builder also starts before follower sync installs the leader's checkpoint. Init then returns a retryable error rather than deriving obligations for a ledger or index the read store has already seen deleted, which no later log could resolve. Init resets its builder-local state, so retry cannot duplicate tasks.
3. Reads AppliedProposal progress and the last-known Pebble sequence — see [Progress Cursors](#progress-cursors).

`bootInit` is wrapped in `worker.RetryWithBackoff` (100 ms → 10 s). A transient Pebble / read-store failure at boot must **not** advance the persisted cursor against an incomplete config, so boot retries until it succeeds or shutdown is requested. Durable tracker corruption and history/config invariant violations are terminal instead: the retry loop stops, the read projection is marked failed, gRPC health becomes `NOT_SERVING`, and projection waiters return `ErrReadProjectionFailed`. The config rebuild (including a main store still behind the read-store cursor), `LastIndexedSequence`, and the Pebble read-handle open otherwise remain retryable; the AppliedProposal-progress and last-sequence reads stay best-effort. After the retry returns, a `ctx.Err()` check distinguishes "init succeeded" from "shutdown requested" so the loop never processes logs against a failed init.

Only once boot init succeeds does the builder perform an **initial catch-up pass** with a larger batch size, stripping locally unbuilt indexes from the dispatch set so partially built keyspaces do not receive ordinary live writes before backfill resumes. At the first clean EOF it validates that every registry row was resolved, every expected ledger deletion was replayed, and every active ledger has a coherent history byte.

The main registry must not decide which historical logs receive index writes.
In particular, a live read can pin main before an index drop while startup
later observes the dropped registry. Replay can publish a query-checkpoint's
intermediate Raft certificate and then wait for audit catch-up before folding
the drop. That certificate must already cover the pre-drop index rows. Restoring
dispatch from the durable read-store cursor preserves this completeness without
changing the reader's fixed horizon or readiness checks.

## `processLogs` — Two-Pass Commit

```mermaid
flowchart TB
    A[Open Pebble read handle on MainStore] --> B[Pass 1: iterate logs from cursor]
    B --> C{Dispatch handler}
    C -->|CreatedTransaction| H1[indexCreatedTransaction]
    C -->|RevertedTransaction| H2[indexRevertedTransaction]
    C -->|SavedMetadata| H3[indexSavedMetadata]
    C -->|AccountMetadataUpdated| H3
    C -->|DeletedMetadata| H4[indexDeletedMetadata]
    C -->|SetMetadataFieldType| H5[addSchemaRewriteTask]
    C -->|CreateIndex / DropIndex| H6[config mutation]
    H1 & H2 & H3 & H4 --> WB[Buffer writes into WriteBatch]
    H5 & H6 --> WB
    WB --> D{Checkpoint action pending?}
    D -->|yes| G[Commit projection batch<br/>without progress cursor]
    G --> H[Run checkpoint filesystem action]
    H --> I[Commit progress cursor separately]
    D -->|no| J{Index writes or<br/>fixed target reached?}
    J -->|yes| E[Pass 2: write progress cursor +<br/>commit batch to ReadStore]
    J -->|no| F[Defer progress write to next committed batch]
```

`internal/application/indexbuilder/process_logs.go` owns the fold and progress
commits; `process_logs_checkpoint.go` owns checkpoint provenance,
materialization, and deletion; `process_logs_indexing.go` owns payload dispatch
and index handlers.

### Pass 1 — iterate + dispatch

- Opens a Pebble snapshot on the **main store** (`query.ReadLogsSince(ctx, handle, cursor, ...)`) so the native sequence and Raft horizon are captured atomically.
- Iterates committed logs starting at `cursor + 1`.
- For each log entry, calls `b.indexPayload(kb, cfg, ledger, payload, excludedVolumes)`, which switches on the payload type and dispatches to the matching handler.
- Handlers buffer their key/value writes into a single `readstore.WriteBatch` (`b.wb`) that wraps an underlying `dal.WriteSession`; they never `Commit()` themselves.
- An `AppliedProposal` cursor is advanced in lock-step so the next pass can filter transient-account postings deterministically.

### Pass 2 — commit (or skip)

- When a batch without a checkpoint action is committed, the progress cursor is **written into the same batch** as its index writes. A crash mid-pass cannot leave progress ahead of the data.
- If a batch has no index writes, has not reached the fixed native target, and has no checkpoint action, its Pebble batch is skipped. The progress cursor is persisted with the next committed batch or in one dedicated batch at loop exit. This coalesces progress writes across empty batches.
- Query-checkpoint create/delete operations force a batch boundary so the checkpoint state is never persisted across two passes.
- A continuation retains the first main-store snapshot's native and Raft target.
  Its consumed native frontier bounds each batch, including empty batches whose
  progress write is coalesced. Logs committed after that target wait for a new
  pass. A checkpoint log is carried into its own batch. Its projection batch
  commits first, then the filesystem create/delete action runs, then a separate
  progress batch moves the durable cursor past that log. Failure before the last
  commit leaves the cursor before the checkpoint log for retry; a ready
  directory makes a repeated materialization harmless. Restored checkpoints
  and checkpoints already deleted in the fixed snapshot wait for the full
  destination Raft target before certification.
- A run of batches without projection writes commits native and
  AppliedProposal progress once at exit. It includes the Raft certificate only
  after reaching the fixed native target. When Raft advances without a native
  log, the builder commits the certificate alone after reaching that target.
- `WriteBatch` records which event zones actually received an event-key put.
  The builder snapshots that mask before commit and advances the corresponding
  in-memory GC write epochs only after `Flush` succeeds. Failed, cancelled,
  no-op, progress-only, range-delete-only and switch-only batches therefore do
  not publish event work that was not committed.

The tracker, index config, version cache, task lists, and expected ledger deletions mutate optimistically so
later logs in the same fold see one coherent state. Their durable tracker,
`IndexVersionState`, task cursor, and main-progress writes share that fold's
Pebble batch. An undo journal is discarded only after commit; any handler,
progress-write, or commit failure restores all builder-local mutations and the
cancelled batch leaves durable state at the prior cursor. The next fold retries
the exact log range.

### Ledger-history classification and late indexes

The generated `LedgerLogCategoryOf` table classifies every ledger-local payload. `CreateLedger` writes `EMPTY`; the first `HISTORY` payload writes `NON_EMPTY`; CONTROL payloads do not change it; and `DeleteLedger` removes the incarnation's tracker and local config/version/tasks. Unknown payload classes, duplicate creates without a delete, missing tracker state, and unknown persisted state bytes fail loudly.

At `CreateIndex`, `EMPTY` promotes a fresh version directly (`current > 0`, `pending = 0`) with no task or cursor. `NON_EMPTY` follows the normal backfill path. The decision therefore survives arbitrary proposal boundaries and restart. For `log_date`, which indexes CONTROL too, the live fold pre-populates date rows while `EMPTY`; the first HISTORY deletes those speculative rows if the date index is not active. If the incarnation stays `EMPTY` and never declares `log_date`, the speculative rows remain by design so a later direct promotion can include every earlier CONTROL log; they are bounded by that incarnation's CONTROL-log count and disappear on first HISTORY or deletion.

## Handlers

### Current account cells and historical transaction addresses

Users must be able to discover a transaction by the exact posting address after
an EPHEMERAL cell disappears from current account storage, while `has asset`
lists only accounts that still hold a cell. Each log therefore classifies the
cells its postings touch into two sets, keyed by account, asset and color: the
proposal's TRANSIENT cells and the log's evicted (purged or ephemeral) cells.
TRANSIENT cells produce no has-asset event and no address mapping; a cell
persisted before its account type became TRANSIENT is kept or purged like an
EPHEMERAL cell instead. Evicted cells keep their ANY, SOURCE and DESTINATION
mappings and record a has-asset `DEL`;
every other cell records a has-asset `ADD`. The shared posting writer applies
this in live folding and both backfill engines. Cached proposal TRANSIENT sets
remain immutable.

The FSM decides eviction once a proposal commits and stamps it on every log of
the proposal that touched the cell, so a cell funded and drained inside one
proposal records only `DEL` events, exactly as when the drain comes in a later
proposal: membership does not depend on how orders were grouped.

The account-by-asset index (`0x0C`) stores append-only cell events keyed by
ledger, asset base, precision, account, color, and fold sequence (see
[read-store event keys](../read-path/readstore-event-keys.md)). The writer
mirrors each event under account, asset, precision, and color in `0x0E`.
That account-first range lets a terminal account purge enumerate its held
cells at the preceding native sequence without scanning other accounts. The
lookup combines committed events with the current uncommitted fold batch so
funding and purge in one batch resolve identically to separate batches.
The committed lookup visits each retained cell once and uses at most two
seeks per cell to resolve the pin and skip the remaining history. Its iterator
operation count is independent of the number of retained touches; Pebble seek
cost still depends on the table layout. The uncommitted overlay groups events
by cell and binary-searches each cell's ordered history, so a lookup costs one
logarithmic search per distinct buffered cell instead of scanning every
preceding event. Buffer writes insert older backfill events into that ordered
history; ordinary live events append. Each posting-derived event writes two
event keys. Neither lookup nor mirror
write touches the FSM hot path. Both zones use the same lease-bounded GC.
At a terminal purge, the builder also removes reverse events through that log's
sequence in the same batch as the forward DELs. Reverse rows are bookkeeping,
so earlier query pins continue to use retained forward events. Buffered closed
cells are discarded, and the batch masks deleted committed rows. Repeated
closures therefore visit cells from the current lifetime rather than all prior
lifetimes, even during startup catch-up without GC. Each visited cell adds one
range tombstone; cumulative cell visits and range tombstones are linear in the
distinct cells touched across completed lifetimes. Buffered histories add
logarithmic searches per cell, and Pebble seeks depend on table layout. The
first closure may reclaim accumulated reverse groups.
Newer events are preserved when pruning an earlier sequence.

While an account-asset index has only a pending version, live folding still
appends forward posting events but leaves reverse bookkeeping and terminal
membership reconstruction to its ordered backfill. Otherwise a live purge could
erase an earlier backfill batch's funding before replay reaches its closure.
Both backfill engines own that context until they catch up to the live cursor;
only then can promotion make the index ready and return ownership to live
folding. Failed or canceled batches discard their tombstones and masks, leaving
the previously committed context available to retry.
RC.7 creates both zones within its fresh-storage epoch. The writer
deduplicates identical events within a batch and never probes committed
membership. A late historical backfill can append an earlier sequence after a
live fold; readers resolve the latest event of each cell at or below their pin.
`LedgerLog.purged_accounts` names terminally removed account addresses. After
folding that log's payload, the indexer resolves each address's cells at the
preceding sequence and writes DELs at the log sequence. It also deletes that
address's account metadata memberships in each active and pending encoding
version, retaining prior event history for pinned reads while removing the
reverse-map bookkeeping rows. For an initial metadata build with only a pending
version, live terminal cleanup defers to the ordered backfill: the backfill must
retain its reverse value until it reaches the matching historical closure and
replay every later purge before promotion. Same-log metadata writes and deletes
for a purged address defer to that terminal handler, so they cannot consume its
reverse context early or let ADD win a same-sequence tie. Generic historical replay and fast posting backfill also fold this signal,
including on metadata-only logs and CONTROL logs such as account-type additions.
Generic backfill folds the annotation without rerunning CONTROL handlers.
Exact account existence and address-prefix
reads use current main-store attributes; historical account-to-transaction
address and role mappings remain unchanged.
The event GC uses the same lease watermark and committed-write epoch as metadata
events and reclaims evicted cells whole. Dropping the account-asset index or
deleting the ledger range-deletes both zones for that ledger. Reads aligned
against a snapshot that has folded the index drop fail with index-not-found.
RC.7 creates these keyspaces in per-cell form and does not migrate older
read-store formats.

The work stays linear in posting count, with constant-time membership probes and
at most four historical puts per posting (two ANY, one SOURCE, one DESTINATION)
before duplicate-key coalescing. Purged EPHEMERAL postings now incur their
legitimate historical puts. Exclusion construction uses space proportional to
the proposal's transient cells plus the log's evicted cells; no account scan or
FSM-path read is added. Exact address lookup retains the existing materialized
union cost, proportional to matching transaction IDs, rather than page size.

Index writes and cursor/progress publication retain the existing batch order
and rollback contract. Previously omitted rows require explicit repair; see
[Upgrades](../../../../ops/upgrades.md#repairing-historical-transaction-address-indexes).
Current-account cleanup remains a separate lifecycle contract. Exact historical
matching and prefixes over current accounts are documented in the
[query pipeline](../read-path/query-pipeline.md).

`internal/application/indexbuilder/process_logs_indexing.go` — the `indexPayload` dispatcher and every per-payload handler live in this file.

| Log type | Handler | What it writes |
|----------|---------|---------------|
| `CreatedTransaction` | `indexCreatedTransaction` | Postings-address mappings (any / source / destination via `WriteAccountTxMapping` + `WriteSourceAccountTxMapping` + `WriteDestinationAccountTxMapping`), reference / timestamp / inserted-at builtin indexes, account-metadata via `dualWriteMetadataIndex`, transaction-metadata via the insert-known-absent path. Existence rows are written only for entities that carry an indexed metadata key — there is no standalone transaction-existence or account-existence write. |
| `RevertedTransaction` | `indexRevertedTransaction` | Inverse adjustments to the postings mappings; the revert link is kept (not deleted) so revert lookups stay queryable. Metadata on the newly minted revert transaction uses the insert-known-absent path. |
| `SavedMetadata` | `indexSavedMetadata` → `dualWriteMetadataIndex` | New `(value, entity)` row in the metadata index, plus a reverse-map row for later schema rewrites. |
| `AccountMetadataUpdated` | `indexSavedMetadata` for each account | Each account's updated metadata follows the same metadata-index and reverse-map path as `SavedMetadata`. Both live indexing and historical backfill dispatch this `HISTORY` payload; it creates no transaction index rows. |
| `DeletedMetadata` | `indexDeletedMetadata` → `dualDeleteMetadataEntry` | Removes the metadata index row and the reverse-map row. |
| `SetMetadataFieldType` | `addSchemaRewriteTask` | Schedules a deferred rewrite that re-encodes the existing values under a new type tag (see [Changing a Metadata Key's Type](#changing-a-metadata-keys-type-setmetadatafieldtype)). |
| `CreateIndex` / `DropIndex` | `handleCreatedIndexLog` / `handleDroppedIndexLog` | Mutates the in-memory config and per-replica version state. `DropIndex` tombstones the state so `HighWater` survives, cancels local work, and purges all metadata-index forward (`0x01`), existence (`0x02`), and reverse-map (`0x03`) rows in the same fold batch. |

### Dual-write while a rewrite is in flight

When `IndexVersionState.PendingVersion != 0`, metadata-index handlers go through `dualWriteMetadataIndex` (`builder.go`) and write to **both** `v_current` and `v_pending` keyspaces, encoding the value once per version under **that version's bound type** (`coerceForVersion`): `v_current` rows keep `CurrentType`'s encoding, `v_pending` rows carry `PendingType` — the retype's target (EN-1724). During a retype the two versions therefore differ both by the version embedded in their keys and by the encoding of the value; the per-version binding is what keeps `v_current`'s view complete and correctly typed until the atomic switch. The `CreatedIndexLog` itself carries the first version's binding (`bound_type`, stamped by the FSM at mint time), so a replica folding it at any replay distance binds the same type.

This is what allows the atomic switch (see below) to flip the served version with zero rebuild cost at the moment of the switch — `v_pending` is already fully consistent with live writes by the time the rewrite cursor reaches the head. See the [Changing a Metadata Key's Type](#changing-a-metadata-keys-type-setmetadatafieldtype) section for the transient query semantics this design produces during the rewrite window.

### New-transaction insert fast path

`CreatedTransaction` and `RevertedTransaction` mint transaction IDs exactly once. Their transaction metadata therefore uses `dualInsertKnownAbsentMetadataIndex`, which writes the forward event, existence event, reverse-map row, and reverse-map batch overlay without first issuing a Pebble point read for an old reverse-map value. This avoids one negative read per indexed transaction-metadata field on the ingestion hot path. Account metadata on `CreatedTransaction` does not use this path because an account can already exist; `SavedMetadata`, `DeletedMetadata`, and schema rewrites also retain authoritative reverse-map lookups.

The absence guarantee also holds during index creation backfill. The backfill owns a single-use pending version, and a retype received mid-backfill bumps `PendingVersion` before resetting the log cursor, abandoning the partially built version and replaying into a fresh keyspace. A READY-index schema rewrite cannot pre-populate a pending row for an as-yet-unfolded transaction: it enumerates candidates from the current-version reverse map, which is itself created by folding the transaction log. Later same-batch metadata mutations remain correct because the insert writes the reverse-map overlay consumed by the replacement path.

#### Operational motivation and scope

During sustained ingestion on the `sylvain` development cluster on 2026-09-01,
filtered reads failed while waiting for local read-index alignment. After an
operator restart, one replica started 167,642 Pebble sequences behind the
primary store (cursor 850,223 versus sequence 1,017,865), with no index
backfill active; folding batches of 10,000 logs took approximately 40–50
seconds. A 2.18-hour process-CPU profile attributed 1.16 hours to
`reverseMapValue` below the indexbuilder's 1.20-hour processing branch. The
Pebble point-read path, including index-block reads and Snappy decoding, was
therefore the dominant measured indexbuilder cost rather than a speculative
micro-optimization.

The operational requirement is to keep the local read index close enough to
the primary cursor for aligned reads to complete during ingestion, without
weakening overwrite, delete, or rewrite correctness. Keeping one uniform
replacement path was the simpler alternative, but retained the measured
negative read for every newly minted transaction-metadata field. The selected
path removes reads only where absence is established by the transaction-ID and
single-use-version lifecycle; all other callers retain the authoritative
lookup. The restart ownership guard belongs to the same safety boundary: an
initial backfill accidentally resumed as a schema rewrite could pre-populate
the supposedly fresh pending version and invalidate the absence proof. The
documentation/comment audit was used to challenge that lifecycle against the
code and is included because it exposed this prerequisite rather than as an
independent behavior change.

## Read Store Key Layout

`internal/storage/readstore/keys.go`.

The read store partitions its keyspace by a single leading byte:

| Prefix | Purpose | Helper |
|--------|---------|--------|
| `0x01` | Metadata index (forward, append-only events — see [readstore-event-keys.md](../read-path/readstore-event-keys.md)) | `MetadataIndexPrefixV` / `MetadataIndexEventKeyV` |
| `0x02` | Entity existence (null / non-null, append-only events) | `EntityExistsEventKeyV`, `EntityExistsNonNullPrefixV`, `EntityExistsNullPrefixV` |
| `0x03` | Reverse map (field/version → entity → encoded value, for mutation lookup and rewrites). Field and field/version prefixes support bounded maintenance; readstore integrity remains index-builder work — see [Reverse-map integrity](indexes.md#reverse-map-integrity) | `AccountReverseMapKeyV`, `TransactionReverseMapKeyV`, `ReverseMapFieldPrefix`, `ReverseMapVersionPrefix` |
| `0x04` | Account → transaction mapping | `AccountTxKey` |
| `0x05` | Source-account → transaction | dedicated key builder |
| `0x06` | Destination-account → transaction | dedicated key builder |
| `0x07` | Transaction reference index | dedicated |
| `0x08` | Transaction timestamp index | dedicated |
| `0x09` | Per-ledger logs | dedicated |
| `0x0A` | Per-ledger log date index | dedicated |
| `0x0B` | Transaction inserted-at index | dedicated |
| `0xFE` | Internal | sub-prefix below |

Internal sub-prefixes (`0xFE` + 1 B):

| Sub | Purpose | Helper |
|-----|---------|--------|
| `0x01` | Last-indexed log sequence (main progress cursor) | `ProgressKey` |
| `0x02` | Last-indexed AppliedProposal sequence | `AppliedProposalProgressKey` |
| `0x03` | Backfill cursors (per index) | `BackfillCursorKey` |
| `0x04` | Per-replica `IndexVersionState` (per index) | `IndexVersionStateKey` |
| `0x09` | Per-ledger `EMPTY`/`NON_EMPTY` history tracker | `LedgerHistoryStateKey` |

### The versioned metadata-index key

```
[0x01] [ledger 64B] [ns:] [metadataKey \x00] [version 4B BE] [typedValue] [entityID] \x00 [raftSeq 8B BE] [op 1B]
```

The `\x00 + sequence + op` tail makes the limb an append-only event log: a
mutation appends `ADD`/`DEL` rather than rewriting a row, and a read resolves
the membership that held at its pinned sequence. See
[readstore-event-keys.md](../read-path/readstore-event-keys.md) for the
resolution and reclamation rules.

`ledger` is fixed-width (`dal.LedgerNameFixedSize` = 64B, zero-padded). `ns:` is the entity namespace — currently `"a:"` for accounts and `"t:"` for transactions; not a fixed width, but always followed by `\x00` after `metadataKey`.

Two adjacent versions share the same prefix up to the `version` field, so a single Pebble `DeleteRange` over `MetadataIndexPrefixV(..., v)` cleanly drops a whole version in one operation (used by GC after an atomic switch).

### Reverse-map keying

```
[0x03] [ledger 64B] [ns:] [metadataKey \x00] [version 4B BE] [entityID]
```

The account entity suffix is the raw address; the transaction suffix is its
8-byte big-endian ID. `metadataKey` and `version` deliberately precede the
entity so a rewrite scans exactly one `ReverseMapVersionPrefix` and a dropped
field is removed with one `DeleteRange` over `ReverseMapFieldPrefix`. The hot
path still performs an exact reverse-map point lookup to recover the old
encoded value before appending `DEL(old)` and `ADD(new)` forward events. Its
`WriteBatch` overlay preserves read-your-writes, including range tombstones;
no FSM cache coverage or preload is added.

This layout is an operational maintenance tradeoff (EN-1957). The former
entity-first layout grouped all metadata for one entity but forced schema
rewrite, old-version GC, and field removal to scan the whole namespace.
Field/version-first makes those operations proportional to the affected field
and version. The ingestion benchmarks cover 1, 4, and 12 indexed fields so the
lost per-entity write locality remains measurable. This format change preceded
`v3.0.0-rc.1`; later releases must preserve or migrate existing data under the
[upgrade policy](../../../../ops/upgrades.md#release-requirement-from-v300-rc1).

### Value encoding

`internal/storage/readstore/encoding.go` — a single-byte type tag plus a sort-preserving encoding:

| Tag | Type | Encoding note |
|-----|------|---------------|
| `S` | string | raw bytes + `\x00` terminator |
| `I` | int64 | XOR-flipped sign bit so byte-order matches numeric order |
| `U` | uint64 | big-endian |
| `B` | bool | one byte |
| `N` | null | original raw string + `\x00` terminator — preserved so a re-encoded null row keeps its source value visible through `NullValue.Original` (`encoding.go:73-81`) |

`DecodeValue` reads the tag and dispatches. The `SetMetadataFieldType` rewrite path is the *only* place where two different tags coexist for the same `(entity, metadataKey)` — and only briefly, across `v_current` / `v_pending`.

## Progress Cursors

Native fold cursors and causal certificates live under the internal prefix:

| Cursor | Key | Encoding |
|--------|-----|----------|
| Main log progress | `[0xFE][0x01]` | `uint64` big-endian — the highest log sequence whose effects are fully written to the read store. |
| AppliedProposal progress | `[0xFE][0x02]` | `uint64` big-endian — paired cursor used for transient-account filtering. |
| Audit native progress | `[0xFE][0x06]` | `uint64` big-endian — highest audit sequence folded. |
| Read projection Raft progress | `[0xFE][0x07]` | `uint64` big-endian — fixed main-store applied index fully covered by the normal read projection. |
| Audit projection Raft progress | `[0xFE][0x08]` | `uint64` big-endian — fixed main-store applied index fully covered by the audit projection. |

Native cursors resume folds and preserve the event-history/trimming contract.
They are not interchangeable with Raft certificates: an applied entry can emit
zero, one, or several native records. Each indexer captures one fixed main-store
snapshot and its applied index `H`. Intermediate batches may advance only the
native cursor. The target-completing batch writes its final projection changes,
native cursor, and Raft certificate `H` atomically. If the bounded snapshot has
no native work, a standalone certificate write records `H`. `NotifyProgress()`
wakes readers waiting for either certificate.

### Audit secondary index

The audit index is a rebuildable, per-replica read-store projection. String
keys use `[0xFE][0x05][field][value\x00][audit sequence BE8]`; exact lookup
includes the terminator and an exact-length check, while a value-prefix lookup
uses the raw value prefix and its exclusive byte successor. Both access paths
stay inside one field subspace and return audit sequences, so indexed filters
never fall back to a full audit-zone predicate scan.

`idempotency_key` is projected from the hash-bound
`AuditEntry.idempotency.key`. The expiring main-store deduplication row is not
an index source: after its TTL expires, a later proposal may legitimately reuse
the same key, and every matching audit sequence remains searchable. Rebuild
drops the local index and replays the authoritative audit zone, including after
checkpoint restore. Until that rebuild reaches and
certifies the fixed main-store horizon, dependent reads fail explicitly rather
than reporting a false absence.

## Backfill — Atomic Switch

Two distinct backfill paths share the same atomic-switch primitive:

| Path | When | Cursor |
|------|------|--------|
| Index backfill | `CreateIndex` for a new index, or a fresh replica catching up | A log-sequence cursor (replay history from 0 to head). |
| Schema rewrite | `SetMetadataFieldType` for an existing index | A reverse-map cursor (iterate live entities, re-encode under the new type tag). |

**Index backfill** (a `CreateIndex` on a `NON_EMPTY` ledger): the builder allocates `pending = HighWater + 1`, keeps `Current = 0`, and queries return `ErrIndexBuilding` until the switch — there is no served `v_current` yet. `effectiveCurrentVersion` maps `0 → pending` for live writes, so the dual-write call site degenerates to a single write in the pending version, which is also where the backfill replays history. No real dual-write occurs.

Both generic and posting/address backfills still scan the global log from their persisted cursor and filter foreign ledgers after reading each entry. EN-1771 removes that cost entirely for `EMPTY` ledgers; genuine late indexes on `NON_EMPTY` ledgers retain `O(global log entries traversed)` decompression/read cost per index, per replica. Redesigning log locality is outside this mechanism.

**Schema rewrite** (`SetMetadataFieldType` on an already-built index): the builder preserves `Current = N` and allocates `Pending = max(Current, Pending, HighWater) + 1`. In steady state that is `N+1`; repeated retypes keep climbing rather than reusing an abandoned version. Queries continue to serve `v_current = N` while live writes are dual-written to both keyspaces (see [Dual-write while a rewrite is in flight](#dual-write-while-a-rewrite-is-in-flight)), and the rewrite scan re-encodes pre-existing rows into `v_pending`.

### `completeBackfill` — the switch

The two paths use the **same** switch primitive but write **different** batches.

**Index backfill path** (`internal/application/indexbuilder/backfill.go:1197+`, `completeBackfill`). There is no `v_old` keyspace to reclaim — the index has never been served before, the previous "version" is the empty sentinel `v=0`. The batch performs a single operation:

1. `WriteIndexVersionState(batch, ledger, canonicalID, {Current: pending, Pending: 0, CurrentType: PendingType})` — flips the served version and promotes the pending type binding with it.
2. `batch.Commit()`.

No `gcVersionAt` call is needed (and none is made — see the explicit comment in `backfill.go`).

**Schema-rewrite path** (`processSchemaRewrite` and the deferred `tryCommitScanCompleteSwitch` in `backfill.go`). The batch retains the old version instead of reclaiming it:

1. `WriteIndexVersionState(batch, ledger, canonicalID, {Current: pending, Pending: 0, CurrentType: PendingType, Previous: old, PreviousType: CurrentType, PreviousActivationSequence: ActivationSequence, PreviousValidThrough: fold cursor})` (`promotedState`).
2. `batch.Commit()`.

The old keyspace stays on disk, named by `Previous*`, and is reclaimed later by `retirePrevious` (below): `gcVersionAt(batch, old)` — `DeleteRange` over `MetadataIndexPrefixV(..., old)`, `EntityExistsKey…PrefixV(..., old)`, and `ReverseMapVersionPrefix(..., old)` — in the same batch that zeroes `Previous*`, so there is no instant at which a query could resolve the retained version and find its keys gone.

**Both paths flush the read store after the commit, and the promotion is not served until that flush completes.** The read store has no WAL, so the committed switch lives only in the memtable until Pebble flushes it; a hard kill in that window reopens the store at the pre-switch state. Unlike a fold-inline transition (born-empty initial version, drop tombstone), a switch is not re-ordered by the fold cursor after a rewind — the fold catches up while the rewrite or backfill is redone, so the node would serve the superseded binding at states where it had already served the promoted one. The order on every promotion path is: `writePromotion` writes the promoted state into the batch; `commitPromotion` marks the promoted version in flight in the read store and then commits the batch — the mark immediately precedes the commit, so no reader can observe a committed switch and serve it; `finishPromotion` publishes the state to the builder's cache, queues the retirement of the replaced version (rewrite paths), and calls `readstore.Store.FlushPromotions`, which flushes Pebble and releases the mark. While the mark is up, `PinnedVersionResolver` (and `InspectIndex` through it) serves the version the switch replaced: a rewrite switch retains it in the state (`IndexVersionState.Previous*` — version, binding, activation, and the fold cursor at the switch as the last log its keyspace received) and leaves its keyspace on disk, so a read the promoted version cannot yet serve — the flush is pending, or the read is pinned below the promoted version's activation — gets the replaced version under its own binding, exactly as during the rewrite. A creation promotion (`completeBackfill`) has no replaced version and reads as `INDEX_BUILDING` while in flight, as it did throughout the backfill; the status endpoints (`GetIndexStatus`, `GetIndexEntryStatus`) report `current_version` without either gate. Marks are keyed by version, so a snapshot taken before the commit resolves the standing version unaffected. The mark's lifecycle follows the commit, not the flush: a commit that fails withdraws its mark (`commitPromotion`), a batch released before its commit never carried one (`discardBatch`), while a flush that fails after a successful commit leaves the promotion committed and cached, keeps the mark, and is logged — the replaced version keeps serving, and `flushPromotions`, run at the top of every steady-state loop wake, re-attempts the flush until one succeeds (a live Pebble store retries a failed memtable flush internally and returns only on success, so no such error is expected; the path exists so a returned error can never strand a committed promotion). The replaced version is retired by `retirePrevious`, run after every flush attempt over every state with `Previous*` set: once the promotion is flushed and no live read lease (`LeaseRegistry.AnyLiveIn`) sits in `[PreviousActivationSequence, ActivationSequence)` — the only positions the resolver can still serve from the replaced version; a lease below is refused it, one at or above is served the promoted version — one batch zeroes the `Previous*` fields and range-deletes the replaced keyspace, so a snapshot sees the retained version with its rows or neither. Leases are bucket-wide, not per ledger: any long-lived read in the bucket reserved in that window holds the retirement, and with it the next switch on that key (`promotionBlocked` defers a switch while an earlier promotion is unflushed or its replaced version is retained, so at most one version is retained per index). Retirement is not flushed: a kill before Pebble's next flush reopens with the version retained and the first loop wake retires it; `purgeOrphanVersions` treats a retained version as live. A drop or ledger delete purges the retained keyspace with the rest. A tick with no mark pending triggers no flush, so ordinary ticks pay nothing; a promotion itself flushes synchronously on the builder goroutine, so the fold batch after it — and the Raft certificate it publishes — waits for that flush.

### Deferred switch (`scanComplete` gate)

If the rewrite's scan cursor has reached the head **but** `LastIndexedSequence < requiredIndexedSeq` (i.e. the FSM has committed logs past what the indexer has applied), the switch must be deferred: flipping early would expose `v_new` keys that do not yet contain the late writes. The builder sets `task.scanComplete = true`, commits the `v_pending` writes alone, and the next loop tick calls `tryCommitScanCompleteSwitch()`, which re-checks the gate and fires the switch as a small standalone batch once the indexer catches up. See `backfill.go`.

## Changing a Metadata Key's Type (`SetMetadataFieldType`)

Re-typing a metadata key (e.g. `category: string → int`) is the most subtle path the indexer handles. It is the operation that **re-encodes all live entities at a new type tag** while continuing to serve queries against the old encoding — and it is the original motivation for the dual-write + versioned-keyspace machinery described above. (A second `SetMetadataFieldType` arriving while a previous rewrite is still in flight is the only other trigger: it resets the in-flight task's cursor to start over under the new target type, see `addSchemaRewriteTask` → `backfill.go`.)

### Order flow

1. **Admission** receives a `SetMetadataFieldTypeRequest` and emits a `SetMetadataFieldTypeOrder(target, key, type)` (`internal/application/admission/admission.go:1391-1405`). The admission layer preloads the matching `MetadataID` registry slot so the FSM can update an attached index deterministically (`admission.go:995-1002`). **There is no pre-validation of value convertibility** — admission only validates the metadata key shape via `ValidateMetadataKey`.
2. **FSM apply** updates the per-ledger schema in `LedgerInfo` and emits a `SetMetadataFieldType` audit log. The corresponding `Index.forward_encoding_version` is bumped (cluster-wide).
3. **Indexer**, on the next tick, sees the log in `processLogs` and dispatches to `addSchemaRewriteTask` (`internal/application/indexbuilder/backfill.go:247+`). Two transitions happen in the same Pebble batch as the indexer's progress write:
   - `bumpPendingVersion(ledger, indexID)` — sets `IndexVersionState.PendingVersion = max(pending, current, highWater) + 1`, advances `HighWater` to the same value, binds `PendingType` to the retype's target, and persists it. In steady state this is `current + 1`; the maximum matters after abandoned work or a prior incarnation, where the version must keep climbing rather than be recycled.
   - A `schemaRewriteTask` is registered in memory with the target type, an empty reverse-map cursor, and `requiredIndexedSeq = 0`. The gate watermark is **not** sampled at task creation — it is sampled per batch later, see [below](#atomic-switch--and-why-it-is-gated).

### What runs during the rewrite — a state scan, not a log replay

`processSchemaRewrite` (`backfill.go`) is the workhorse. The important framing: the rewrite is a **scan of derived state**, not a replay of logs. There is **no log-sequence upper bound** — the iterator runs from the persisted cursor to the EOF of the reverse-map keyspace under a Pebble snapshot. Each indexer tick runs one budget-bounded slice:

The implementation keeps the phases explicit: `openSchemaRewriteSnapshots` pairs the read-store and FSM views and samples the FSM watermark; `scanSchemaRewrite` walks the cursor-bounded range; `rewriteSchemaEntry` updates one pending row; `commitSchemaRewriteScan` commits pending rows and cursor, optionally with the gated promotion. A completed scan waiting on either gate uses `tryCommitScanCompleteSwitch` on a later tick without resampling the FSM.

1. **Iterate the reverse map** for exactly `(ledger, namespace, key, v_current)` between the persisted cursor and the `ReverseMapVersionPrefix` upper bound (`backfill.go`). The iterator runs on a read-store snapshot taken at the start of the batch, so unrelated fields and versions are never visited. `v_pending` lives outside the iterator range and continues to receive live dual-writes.
2. **Fetch the raw value** from the FSM-side canonical attribute store (`fetchStoredMetadataValue`) — *not* from the forward index, not from a log. This is the load-bearing design choice: the FSM is the source of truth for stored values, so the rewrite is a pure function of stored state and is safe to cancel-and-restart on a new `SetMetadataFieldType`. **Convert** through `commonpb.ConvertMetadataValue` to the new type. Notable behaviour: **conversion failures silently downgrade to `NullValue`** with the original payload preserved in `value.Original` (`internal/proto/commonpb/metadata_convert.go:221-260`). There is no error returned, no `LastError` set on the `Index` — a "category" field that was numeric strings retyped to `int` will lose its non-numeric rows to `null`. This is a known limitation of the current path.
3. **Write to `v_pending`** via `ReplaceMetadataIndexV` (`backfill.go`): delete any prior `v_pending` forward-index + existence keys for that entity, write the new ones, update the reverse-map row at the pending version.
4. **Persist the cursor** in the same batch as the writes, so a crash resumes from exactly the same reverse-map position.

While this loop runs, new `SavedMetadata` / `DeletedMetadata` logs continue to land in `processLogs`. The handlers detect `PendingVersion != 0` and dual-write, encoding each value once per version under that version's bound type — `v_current` under `CurrentType` (the old declared type), `v_pending` under `PendingType` (the retype's target). The rewrite never has to "catch up" to live writes — they keep `v_pending` fresh autonomously.

> **Consequence — query semantics during a rewrite.** Queries continue to scan `v_current` (the gate `requireIndexReady` returns `CurrentVersion`), and the query condition is validated and encoded under `CurrentType` — the type `v_current`'s rows actually carry, which during the window is still the *old* declared type. The old view stays complete and correctly typed for the whole rewrite: pre-existing rows and post-retype live writes alike are served under the old semantics (live writes are dual-written into `v_current` under `CurrentType`). After the atomic switch, queries land on `v_pending`'s keyspace, fully encoded under the retype's target, and the new declared type becomes visible atomically with it (EN-1724).

> **Design note — why not bound the rewrite to the log that triggered it?**
> A possible alternative design is to bound the scan at the log sequence of the `SetMetadataFieldType` log itself and rely entirely on the dual-write path for everything that comes after. The current code does *not* do that: because step 2 reads the **latest** stored value from the FSM rather than reconstructing the value at the triggering sequence, a row written to `v_pending` may reflect a state newer than the triggering log. This trades off an extra consistency gate at the end (next section) for a much simpler scan loop — no per-row "what was this value at sequence S?" reconstruction, no replay machinery. The gate makes that trade safe.

### Atomic switch — and why it is gated

Once the reverse-map iterator hits EOF, the rewrite *could* fire the switch. But there is a hazard introduced by step 2 above: because the rewrite reads FSM-latest values, a row in `v_pending` may correspond to a log sequence the **read store has not yet applied to its non-versioned keyspaces**. Flipping `Current = pending` early would expose `v_pending` rows whose log sequence is past `LastIndexedSequence()`, breaking the contiguous-prefix invariant aligned queries rely on.

The fix is the **`requiredIndexedSeq` gate**. It is *not* the bound of the rewrite — it is a post-scan consistency gate:

- **It is sampled per batch, not at task creation.** At the start of every batch of `processSchemaRewrite`, the builder calls `query.ReadLastSequence(fsmHandle)` (`backfill.go`) and **accumulates the result as a max** into `task.requiredIndexedSeq`. The longer the rewrite takes, the higher the watermark climbs — it tracks the freshest FSM state that any of this task's batches could possibly have observed and encoded into `v_pending`.
- **It is checked at the switch attempt.** Once the scan is exhausted, the switch tries to fire (`backfill.go`):
  - If `readStore.LastIndexedSequence() >= task.requiredIndexedSeq` and no earlier promotion of the index is unflushed or still retained (`promotionBlocked`), fire immediately: `{Current: pending, Pending: 0, Previous: old}` in one Pebble batch.
  - Otherwise, set `task.scanComplete = true`, commit the `v_pending` writes alone, and the next loop tick calls `tryCommitScanCompleteSwitch()` (`backfill.go`), which re-checks the gate and fires the switch as a small standalone batch once the indexer catches up. Note: under steady write load, `requiredIndexedSeq` will *not* keep climbing during this phase because no further `processSchemaRewrite` batches run for this task — `scanComplete` short-circuits the scan setup (`backfill.go`).

The GC step (`gcVersionAt` → `gc.go`) reclaims the old forward-index, existence, and reverse-map ranges with three range tombstones. **For the schema-rewrite path it runs in the retirement batch** (`retirePrevious`, `builder.go`), once the switch is flushed and no live read lease is pinned below the promoted version's activation, together with the write that zeroes `Previous*` — unlike the index-backfill path where there is no `v_old` to reclaim.

### Cancellation: `RemovedMetadataFieldType`

If the field type is removed mid-rewrite (`RemovedMetadataFieldType`), the indexer purges every versioned namespace for that key (`process_metadata_field_removal.go:37-111`) and `removeSchemaRewriteTaskByField` (`backfill.go`) drops the in-flight task. Any orphan `v_pending` rows are reclaimed by the same purge. No special end-state is needed: the entire key is gone.

All three limbs use a field-bounded `DeleteRange`. On the reverse-map side,
`WriteBatch.DeleteReverseMapRange` also records the tombstone in the batch
overlay: an exact lookup after the purge observes deletion instead of falling
through to committed Pebble state, while a later exact write supersedes the
range in the same order Pebble applies the batch. A missing write batch remains
a hard error (invariant #7), since a silent skip would strand all three limbs.

A live `DeleteLedger` purges the ledger's reverse-map range through the same
overlay (`WriteBatch.DeleteLedgerIndexes`). This is defensive: the service
keeps a deleted ledger's `LedgerInfo` and `CreateLedger` rejects its name with
`ErrLedgerDeleted`, so no supported sequence recreates a ledger under a deleted
name. The fold must still stay correct if a `CreatedLedger` log ever followed a
`DeletedLedger` log for the same name. The recreated index could then reuse the
deleted incarnation's version. Without the recorded range, a reverse-map lookup
later in the batch would fall through to committed Pebble state, which cannot
see the uncommitted tombstone, and return the deleted incarnation's value.
Re-setting an equal value would skip its write, and the tombstone would remove
the old row at commit.

The other ledger-scoped prefixes are deleted with plain range tombstones. No
fold path reads them through committed state after the purge in the same batch:
the forward metadata and entity-exists events follow the reverse-map lookup,
while account-by-asset writes append sequence-keyed events without a committed
membership read. Deletion clears the in-batch account-by-asset deduplication
set, so later events for that ledger are not suppressed. Every range delete
counts as a batch write, so a batch whose only writes are a repeated
`DeleteLedger` commits instead of being cancelled as empty.
The main-store checker does not scan `0x03`; readstore corruption detection and repair remain index-builder work (EN-1514 / EN-1323).

### Recovery and observability

| Failure mode | What survives | What replays |
|--------------|---------------|--------------|
| Indexer crashes mid-scan | `IndexVersionState.PendingVersion`, reverse-map cursor (`SubInternalBackfill`), partial `v_pending` writes | The task is re-registered on boot from `IndexVersionState`; the loop resumes from the persisted cursor. |
| Crash *after* `v_pending` writes but *before* the switch | Everything in step 3 above | The next tick re-evaluates the gate and fires the switch. `v_pending` rows already in place are idempotent (`ReplaceMetadataIndexV` deletes-then-writes). |
| Crash *after* the switch committed, *before* its flush completed | Either nothing of the switch — the memtable is lost, so `IndexVersionState` reopens at `{Current: old, Pending: new}` with the pre-switch cursor — or, if Pebble rotated the memtable on its own before the kill, the switch itself with the replaced version retained. No query served the promoted version either way — its mark had readers served from the retained version (or refused, on a creation). | If the switch was lost, boot re-registers the rewrite (or, with `CurrentVersion == 0`, the backfill) from the surviving `PendingVersion`; the gate is re-evaluated and the switch fires again. If Pebble had rotated the memtable, the state reopens as `{Current: new, Previous: old}`, nothing is re-registered, and boot queues the retirement. |
| Crash *after* the switch's flush completed | The switch itself and every fold write before it. The replaced version's keyspace is still on disk unless its retirement had committed and been flushed. A state a query could have observed is never rewound past. | Nothing for the switch; the fold resumes from its flushed cursor and live writes target the promoted version. A version still retained is queued for retirement at boot. |
| Conversion error on a row | `Null` row in `v_pending` with `Original` payload | Nothing — the row is converted once and not retried. **No `LastError` is surfaced**; operators who care must inspect via `InspectIndex` to spot unexpected null counts. |

Queries that need to know whether a rewrite is in flight can read `IndexVersionState` for the target index — `PendingVersion != 0` signals an active rewrite. There is no dedicated wire-level "rewrite progress" endpoint today.

## Read barrier — Raft projection horizon

EN-1946 removed client-facing `min_log_sequence`. After `ReadIndexAndWait`
returns `R`, the query opens its main snapshot, reads durable applied index `H`
and waits only for the projections it uses to certify `H`. The certificate is
re-read from the projection snapshot used by the query. `stale` skips `R` but
retains the fixed local `H` alignment.

This causal certificate deliberately says nothing about initial build or schema
rewrite readiness. `IndexVersionState.CurrentVersion/PendingVersion` remains the
readiness/generation mechanism, and a query still returns `ErrIndexBuilding`
until the requested local generation is servable. See
[api-comparison.md](../../../contributing/api-comparison.md).

## No Cluster-Wide `IndexReady`

There is **no audit-bound `IndexReady` order** in v3. Each replica builds its own indexes independently against the same hash-bound log:

- `CreateIndex` (cluster-bound) defines the index.
- Each replica replays history through its own indexer and decides locally when to flip its `IndexVersionState.CurrentVersion`.
- The query path always reads the **local** `CurrentVersion`. A replica that has not yet completed its local backfill simply reports "index not built locally" and the client retries or contacts another replica.

This is by design: a cluster-wide `IndexReady` would force the slowest replica to gate all readers, defeating the point of building indexes locally. Every healthy replica eventually builds logically equivalent contents from the deterministic audit log, but its numeric `CurrentVersion` can differ because local `HighWater` histories are intentionally per-replica.

## Summary

| Concern | Mechanism | File |
|---------|-----------|------|
| Wake-up | `signal.LogCommitted` + 100 ms ticker | `builder.go` |
| Atomicity | Two-pass commit: writes + progress cursor in one Pebble batch | `process_logs.go` |
| Cost control | Empty-batch elision — skip fsync when nothing to write | `process_logs.go` |
| Live dual-write | `v_current` + `v_pending` while a rewrite is in flight | `dualWriteMetadataIndex` |
| Atomic switch | Single batch: `CurrentVersion ← Pending`, old version retained as `Previous*`; `retirePrevious` GCs it after the flush and lease gate | `backfill.go`, `builder.go` |
| Deferred switch | `scanComplete` flag + `tryCommitScanCompleteSwitch` gate | `backfill.go` |
| Per-replica readiness | Local `IndexVersionState`, no cluster `IndexReady` order | `readstore/store.go` |
