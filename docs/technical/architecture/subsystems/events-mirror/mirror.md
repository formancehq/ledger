# Mirror Worker

## Overview

A **mirror ledger** is a Ledger v3 ledger that **ingests its transactions from an external source** rather than from client API calls. The source is typically a Ledger v2 instance (HTTP API or direct PostgreSQL read), and the mirror worker translates v2 logs into v3 Raft commands, one batch at a time, until the ledger is either promoted to normal mode or deleted.

The mirror exists for migration: it lets a v3 cluster stand up alongside a live v2 system, replay history, and stay in sync until a cutover. It also doubles as a generic "read-only follower of an external source" primitive.

Source: `internal/application/mirror/` (worker + manager) and `internal/adapter/v2/` (source adapters).

## Worker model

One mirror worker runs per mirror ledger, **on the leader only**. The Manager (`internal/application/mirror/manager.go`) reconciles workers against the current set of mirror ledgers (`ReadMirrorLedgers`) on leader readiness, on leadership loss, and on relevant Raft commits:

- Ledger created in mirror mode → spin up a worker.
- Ledger promoted, deleted, or mirror config changed → stop the corresponding worker.

The Raft observer records leader readiness (`LeaderReadyEvent`, once the FSM
has applied the new leader's no-op entry) and leadership loss synchronously, in
observer order. The Manager's lifecycle-owned loop performs the potentially slow Pebble
scan and worker reconciliation against the latest generation. Superseded
generations cannot retain newly started workers. The Manager records which
generation owns the active worker set, so a complete leadership loss and regain
recycles it even when the buffered notification coalesces both transitions.
`Stop` closes the leadership gate before draining the loop so a late callback
cannot recreate a mirror worker during Fx teardown.

Reconciliation is in `Manager.reconcileGeneration()`.

### Source initialization and cancellation

Each leader generation owns an initialization context. The Manager captures
that context together with the generation when reconciliation starts, and
passes it to source construction, including PostgreSQL's `_system.ledgers`
bucket lookup. Recording a newer leadership transition cancels the previous
context synchronously. `Stop` cancels it before waiting for the reconciliation
loop. A source database lock therefore cannot keep that lookup waiting after
leadership loss or shutdown until a database timeout or manual lock release.

The leadership mutex protects the generation and its context; it is never
held during database I/O, worker teardown, or loop draining. Reconciliation
owns the worker-map mutex and may briefly take the leadership mutex for a
snapshot or generation check. Leadership callbacks and `Stop` release the
leadership mutex before notifying, draining, or acquiring the worker-map mutex.

Rewrite rules are compiled before allocating a source. A failed PostgreSQL
constructor closes its pool; a successful source whose generation has become
stale is closed before worker startup. Once ownership transfers to a Worker,
`Worker.Stop` cancels and joins its runtime loop and closes the source.
Existing workers are torn down by reconciliation after canceled construction
unwinds, or by `Stop` after the manager loop exits.

Initialization cancellation does not provide atomic authorization for worker
startup or proposals. The existing post-start generation check still stops a
worker if leadership changes across startup. Shared Node leadership leases and
lease-scoped runtime execution are separate work (EN-1963). Cancellation also
cannot undo an external operation that has already completed.

The Worker (`worker.go:27-175`) is a polling loop:

| Setting | Default | Source |
|---------|---------|--------|
| Batch size | 100 logs | `MirrorSourceConfig.batch_size` |
| Poll interval | 5 s | Worker-local |
| Prefetch | Next batch fetched async while previous one is applying | `worker.go:464-490` |

On startup the worker reads `LedgerBoundaries` from Pebble once, before its first fetch, and takes both its ingestion position (`last_mirror_v2_log_id`) and `NextTransactionId` from it. The value it keeps in memory afterwards is a cache, not an authority: it advances only after both Raft acceptance and successful FSM application, and it is dropped on any batch error so the next tick re-reads the durable boundary. See [Audit-Bound vs Technical State](../../audit-vs-technical-state.md) for why this is the only durable ingestion position.

## Metadata limits

The translator rejects created and reverted transactions whose parsed business
timestamp is before the Unix epoch. The v3 unsigned timestamp representation
cannot preserve their chronological order. Translation fails before proposing
the batch, so the applied mirror boundary does not advance; the source must be
corrected before ingestion can resume. This is a leader-side admission change:
already committed orders retain their interpretation during a rolling upgrade.
Upgrade all possible mirror leaders to enforce the rejection consistently.

After translation and CEL rewriting, the worker validates each order's metadata
shape and size and the whole batch's metadata bytes against the destination's
committed cluster policy before proposing it. FSM apply rechecks those limits
before mutation, using its committed policy in case the policy changed since
the worker read it. External source metadata is subject to the same limits as
public API metadata; the source's own validation is not trusted.

A rejected batch does not advance the applied boundary. The worker records the
error and retries from the durable position. Reduce `batch_size` when otherwise
valid entries exceed the aggregate command ceiling; an oversized individual
entry requires correcting source/rewrite output or raising the destination's
limits with a newer cluster-policy revision. See the [metadata size contract](../admission/metadata-limits.md).

## Source adapters

`internal/adapter/v2/source.go:6-10` defines the contract:

```go
type Source interface {
    FetchLogs(ctx, afterID, pageSize) (logs, hasMore, error)
}
```

Two concrete implementations:

| Adapter | Mechanism | File |
|---------|-----------|------|
| HTTP | `GET /v2/{ledger}/logs` with `pageSize`, `sort=id:asc`, and a numeric `query` filter `{"$gt":{"id":Y}}`, OAuth2 credentials supported | `source_http.go` |
| PostgreSQL | Direct `SELECT` on the v2 `{bucket}.logs` table; the v2 schema is discovered via `_system.ledgers` | `source_postgres.go:17-79` |

Both adapters return v2 log entries in their native shape; translation to v3 orders happens upstream of the source interface.

### PostgreSQL parsing diagnostics

PostgreSQL source construction parses the configured DSN before allocating a
pool or accessing the source database. Parser failures return a fresh static
`parsing mirror DSN: invalid PostgreSQL configuration` diagnostic for every
parse failure, without inspecting pgx error text. No DSN, option value or
original parser error is retained in the returned error chain: pgx errors can
contain query passwords, TLS key passwords, and invalid option values even when
userinfo is redacted.

Admission checks generic URL shape and required IAM region, without parsing
PostgreSQL options or loading driver defaults. Construction diagnoses invalid
configurations loaded from authoritative storage, including unsafe IAM TLS
settings, before installing credentials or accessing the database. Manager reconciliation
logs the safe diagnostic with the destination ledger identity and starts no
worker. This constructor failure does not propose a worker error status or
advance ingestion. Stored configuration and audit evidence remain unchanged.
The change affects leader-side diagnostics only, with no persisted format,
committed-order, API or protocol revision change. Upgrade all possible leaders
to protect constructor diagnostics throughout leadership changes.

### PostgreSQL visibility and permanent gaps

A live migration must retain every committed source log, including a lower ID
that commits after a higher ID becomes visible. Sequence allocation order is
not commit order. A plain ascending query cannot establish that a missing row
is permanently absent, and an arbitrary delay cannot establish it either.

The PostgreSQL source first reads a bounded ascending page. Contiguous pages
use this single query, even while later source writes are uncommitted. When a
page skips an expected ID, the adapter discards that speculative page and
rereads from the same boundary in an explicit `READ COMMITTED` transaction,
after acquiring `SHARE` on the bucket's logs table with `NOWAIT`. The lock
conflicts with source inserts. If a writer is still active, acquisition fails
immediately, the transaction is rolled back, and the fetch returns an error
without rows. The worker retries from its applied boundary on a later tick.
This avoids queuing a lock that would hold up new source writers.

Once acquired, the lock excludes pending and new inserts while the fresh query
runs. Holes that remain can therefore become `FillGap`, including IDs consumed
by rolled-back transactions. The adapter reads the complete bounded page and
commits the source transaction before returning any rows. A query, decode or
commit failure returns no batch. No source lock is held during translation,
preload, Raft submission or FSM application. The destination boundary is only
written when the resulting orders apply successfully; the worker's cached
position advances after application is confirmed. A failed fetch changes
neither position, and a restarted worker reads the durable boundary again.

Source requirements are checked during PostgreSQL source construction:

- A writable PostgreSQL primary connection; recovery/standby and read-only
  sessions are rejected.
- `SELECT` access to `_system.ledgers` and the source logs table, plus table
  ownership or an effective `UPDATE`, `DELETE` or `TRUNCATE` privilege on the
  logs table, as required for `SHARE` locks. The adapter never modifies source
  rows.
- The upstream per-ledger `log_id_<ledger ID>` sequence with increment one,
  `CACHE 1` and no cycling. Keep these settings unchanged while mirroring.
- Ordinary append-only source writes. Concurrent imports with explicit IDs,
  historical backfills and sequence reseeding are unsupported: they can insert
  an old ID after a synchronized read has already completed.

For PostgreSQL 16, a committed `ALTER SEQUENCE ... CACHE 1` before ingestion
invalidates unissued reservations in existing backend sessions. The cache
option makes `AlterSequence` replace the sequence storage transactionally;
`init_sequence` detects the changed file identity and discards the backend's
unissued cache before `nextval` can return it. See the
[PostgreSQL 16 implementation](https://github.com/postgres/postgres/blob/REL_16_4/src/backend/commands/sequence.c).
`TestPostgresSourceCacheChangeInvalidatesReservations` reserves a larger cache
in an idle session, changes it from another session, fetches source log ID 5,
then verifies that the original session allocates ID 6 and that a fetch with
the manually supplied `afterID=5` returns it. This is source-adapter and
sequence-allocation coverage; it does not run the worker or FSM or establish a
durable applied boundary. It covers backend-held unissued reservations;
IDs already returned to application code are outside that mechanism.
Do not retain such IDs for later insertion across source
preparation, or change sequence settings during ingestion.

The lock covers the bucket, including other ledgers sharing it, and lasts only
for the bounded reread and transaction completion. A gap adds one discarded
page and one locked reread, each bounded by `batch_size + 1`; contiguous pages
add no transaction or stronger lock. With the upstream `(ledger, id)` index,
each read costs an indexed seek plus the selected rows; decoding also scales
with their payload bytes. The worker bounds fetching with its 30-second context,
and cancelled transaction cleanup has a separate five-second timeout. This adds
no destination proposal or WAL amplification beyond the intended imported logs.
Long-running or continuously overlapping
source writers can delay progress across a gap. Reduce source write activity
or finish the outstanding transaction if repeated lock conflicts prevent
catch-up. Never replace this proof with a timeout-based synthetic gap.

The source's reported head remains observational and may include a higher
committed ID while ingestion is waiting for a lower one. HTTP sources do not
gain this PostgreSQL synchronization guarantee.

This changes leader-side source fetching only. It changes no persisted format,
accepted order interpretation or service protocol revision, so old and new
servers still apply the same committed orders identically. Upgrade all possible
leaders to obtain the protection; an old leader can still synthesize an unsafe
gap. Before rolling the servers, point each PostgreSQL source at its primary,
grant the required logs-table privileges and verify the sequence settings.
New leaders reject unsupported sources at construction instead of ingesting
from them. Previously consumed gaps are not repaired automatically. If a mirror has
already skipped committed source history, rebuild it from the source into a
fresh destination ledger rather than rewinding its immutable audit history.

### HTTP URL diagnostics

At creation, admission parses `mirrorSource.http.baseUrl` and requires an
absolute HTTP(S) URL with a nonempty hostname. Invalid configuration returns
`mirrorSource.http.baseUrl must be a valid absolute HTTP(S) URL with a host`
before any Raft proposal, ledger/audit persistence, or worker startup. The check
performs no network I/O and never returns the URL or the raw parser error.
Valid configuration is not rewritten. Reachability and authentication failures
remain runtime concerns.

The adapter also protects configurations loaded outside creation admission,
including restored state: malformed URLs fail before any network request and it returns
the fixed diagnostic `parsing URL: invalid mirror source URL`, without wrapping
the original parser error: both `url.Error.URL` and its underlying error may
contain credentials or fragments of the supplied URL. This boundary covers
both latest-head discovery and batch fetching. Ledger identity remains in the
worker's structured log fields and the `MirrorSyncUpdate` ledger name.

A failed head lookup is logged and does not suppress the batch fetch. A failed
batch is logged, then its safe diagnostic is proposed as `MirrorSyncError`.
The FSM writes that reporting status when the proposal applies; ledger progress
reads expose the same safe message. The ingestion boundary does not advance.
This sanitization does not alter the configured source, accepted orders, or
audit evidence, and does not change the status retry/clear lifecycle.

`TestAdmission_MalformedHTTPMirrorRejectedBeforeProposal` proves rejection
before Raft and absence of a new ledger or mirror status.
`TestWorker_MalformedURLDoesNotDisclosePassword` separately seeds persisted
configuration after checking admission rejection, retaining coverage of both real
HTTP source calls, worker logs, serialized proposals, real FSM application and
ledger progress reads with a synthetic password and a transport that rejects
any attempted network request. Adapter tests also cover invalid ports,
userinfo escapes and control characters, including wrapped error chains.

Valid HTTP(S) source URLs may carry passwordless userinfo tokens or a
username/password pair. A transport failure is a separate diagnostic boundary:
`net/http` can include passwordless userinfo in its URL wrapper, and a transport
cause can repeat the credential-bearing URL. Before returning that failure,
HTTPSource observes the original and redirected request credentials through a
per-call copy of the HTTP client, preserving the configured redirect policy
and the default ten-request limit. It removes userinfo and its raw and
URL-encoded credential forms from the rendered diagnostic and detaches it from the original error chain. Safe
transport markers remain available; cancellation and deadline identity are
preserved using their credential-free context sentinels. The original source
configuration and request authentication remain unchanged. Replacement text
must not reintroduce a credential equal to the redaction marker; such values
are removed instead.

A redirect with an invalid `Location` fails parsing before `CheckRedirect`
can observe its credentials. A per-call transport observer detects this parse
failure without changing the response or redirect policy. When the client
returns that failure, the adapter discards its unsafe error chain and emits
`invalid mirror redirect URL`. The diagnostic retains the fetch operation and
ledger identity, while omitting the unparseable target and its parser cause.

`TestHTTPSource_TransportDiagnostics` exercises both head and batch calls with
a deterministic failing transport, raw/escaped tokens and password controls,
including causes that echo the request URL, redirects introducing different
credentials, and credentials equal to the replacement marker. It checks
returned errors and alternate formatting through the safe chain.
`TestHTTPSource_MalformedRedirectDiagnostics` independently covers redirect
parsing failures for both source calls, including distinct redirect credentials;
the worker transport regression also retains this trigger alongside direct
transport failures and parseable redirects. The worker transport regression
captures both log paths and serialized accepted technical proposals, applies
the status through the real FSM and checks the stored status and progress.
Failure retains ledger identity and the harmless marker without advancing the
ingestion boundary. These tests supplement the malformed-URL regressions.
This changes newly emitted diagnostics only; persisted formats, accepted orders,
audit evidence and historical status records are unchanged.

Ingestion must return the oldest available logs strictly after the supplied
boundary, so replaying history cannot replace available transactions with
synthetic gaps (EN-2024). The HTTP adapter uses the public sort and numeric
ID-filter contract supported by Ledger v2.4.7. That API defaults to descending
order and ignores `after`; reversing a truncated descending page would still
omit older history. Every fetch builds a new ascending query from `afterID`,
including after an empty tail, a retry, or worker restart. It does not retain
the response's opaque continuation token. `LedgerBoundaries` remains the only
durable ingestion position, and a speculative prefetch cannot advance it.
The numeric filter preserves uint64 precision and needs no `afterID + 1`
arithmetic. `GetLatestLogID` separately requests `sort=id:desc&pageSize=1`
without a boundary filter; an ingestion batch of size one still reads ascending.

The HTTP regression fixture follows upstream's default descending order,
explicit sort/filter, and lookahead pagination independently of page size.
Tests cover multiple pages, nonzero-boundary resume, append after an empty
tail, fail-then-success fetching, large IDs, and absence of fabricated gaps.

## The translation layer

`internal/adapter/v2/translator.go` (`TranslateBatch`) walks the fetched v2 logs, fills gaps if the source jumped log IDs (e.g. due to deletions or filtered logs on the v2 side), and produces a sequence of v3 `MirrorLogEntry` payloads. Each entry carries the v2 log ID plus a oneof:

```
oneof payload {
    CreatedTransaction
    SavedMetadata
    RevertedTransaction
    DeletedMetadata
    FillGap            // synthesised when a v2 log ID is missing
}
```

When `V2Log.Date` is present, the translated entry carries that parsed source
log `date`. Created and reverted transactions require it: the FSM uses the
chain-bound value for the resulting transaction's `insertedAt` and `updatedAt`
and does not substitute the v3 apply time. This preserves the source insertion
chronology during a long-running migration while keeping the transaction's
business `timestamp` as a distinct field. A created or reverted transaction
without a source date is rejected before mutation. Under `TransactionUpdatedAt` the same
source date stamps `updatedAt` on a transaction whose metadata a SavedMetadata
or DeletedMetadata entry changes (a new key, a different value, a removed key),
or that a RevertedTransaction entry reverts;
such a metadata entry without a source date is rejected. Synthetic `FillGap` entries
created for missing source log IDs carry no date because no source row exists.

The resulting transaction, including these dates, is embedded in the persisted
ledger log. The next complete checkpoint includes that log row and the
transaction projection, so a post-checkpoint mirror ingest
keeps the same `insertedAt` and `updatedAt` across a cross-cluster restore.

For v2 `REVERTED_TRANSACTION`, the original identity comes from
`data.revertedTransaction.id`, and the compensating transaction comes from
`data.transaction` (its ID, reverse postings, metadata and timestamp). In
v2.4.7, `logs.data` stores this full nested payload; the separate hash
`logs.memento` contains `revertedTransactionID`. PostgreSQL ingestion selects
`data`, so the memento field must never substitute for the nested identity.
Missing or null original IDs fail translation; an explicit original ID of zero
is valid. No orders or advanced source cursor are returned for a failed batch.

This mapping preserves the existing apply contract: reverse postings update
volumes, the original transaction is marked reverted and linked to the
compensating ID, and the compensating state and ledger log link back to the
original. Plausible balances alone cannot establish correct ingestion. The
upstream-encoded fixtures under `internal/adapter/v2/testdata/` exercise both
translation and its composition with order processing, including an unrelated
transaction zero. These tests do not exercise PostgreSQL I/O or HTTP pagination.

`FillGap` is the explicit "we know there's a v2 log here but we have no payload for it" marker — it lets the v3 ledger advance its own logical sequence even when the source skipped one.

### CEL rewrite rules

Optional `rewrite_rules` on `MirrorSourceConfig` are CEL rewrite rules applied, in order, to every mirror log entry as v2 logs are translated. They can rename address segments, transform metadata, or drop transactions. See [Mirror CEL rewrite engine](cel-rewrite.md) for the full CEL surface, determinism model, and drop→fill-gap behaviour.

Each rule carries a `scope` (one of `created_transaction`, `reverted_transaction`, `saved_metadata`, `deleted_metadata`, `any_variant`), a `match` CEL predicate typed against that scope, and a list of typed `actions` (rewrite_address, set_metadata, delete_metadata, set_account_metadata, drop, …). Actions available in a rule are constrained by its scope at the wire level. When `stop` is true and the rule matches, no further rules run. The engine is applied once per assembled `MirrorLogEntry` in `TranslateBatch` (`internal/adapter/v2/celrewrite`).

Properties:
- **Pure, deterministic projection** — the source v2 ledger is untouched; rewriting only shapes the v3 orders the leader proposes, so followers apply identical bytes. The CEL environment exposes no non-deterministic function.
- **Wire-level scope safety** — the rule's `scope` oneof restricts which actions can appear inside it: `set_account_metadata` inside a `saved_metadata` rule is impossible to construct because the proto doesn't include that variant in `SavedMetadataAction`.
- **Compile-checked at admission** — rules are validated by `celrewrite.NewRewriter` via `ErrMirrorRewriteRuleInvalid` before the config is persisted; at translation time a rewrite that produces an invalid address fails the batch, so the cursor does not advance and the worker retries (the standard translation-error path).
- **Drop preserves IDs** — a `drop` action emits a `FillGap` carrying the dropped transaction ID in `skipped_transaction_ids`, so log-ID contiguity and transaction-ID advancement are both preserved.

### Asset mappings

v2 and v3 disagree on what an asset string may contain. v2 encodes a Numscript
color into the asset name (`USDT_ETHEREUM/6`), and v2.4+ also accepts `_` in
plain asset names. v3 forbids `_`, requires a precision in `[1, 255]` without a
leading zero, and carries the color in the separate `Posting.Color` field. An
asset copied verbatim from v2 can therefore be unrepresentable in v3, or alias
another asset: `ParseAssetPrecision` reads `USD/0`, `USD/02` and `USD/1000` as
different spellings of existing buckets.

Optional `asset_mappings` on `MirrorSourceConfig` translate such assets. Each
`MirrorAssetMapping` maps one v2 `source_asset` to one v3 `(asset, color)`
bucket:

- **Exact match** — `source_asset` is compared byte for byte with the posting
  asset. There are no patterns or prefixes.
- **After rewrite rules** — `TranslateBatch` applies the mappings to each entry
  once the CEL rules have run, to the postings of `CreatedTransaction` and the
  reverse postings of `RevertedTransaction`. Rule `match` predicates therefore
  see v2 asset names, and a `drop` rule can discard a transaction whose assets
  have no v3 representation before mapping rejects it.
- **Every proposed posting is validated** — an unmapped posting passes through
  unchanged and must already be a valid v3 asset. Validation runs in
  the mirror worker before proposal, never in the FSM, so apply stays
  independent of the node's binary version.
- **Pass-through collision** — an unmapped asset equal to the `asset` of a
  mapping whose `color` is empty would share that mapping's bucket with a
  different v2 asset. Translation rejects it.

Translation fails the batch on the first rejected posting. The cursor does not
advance, the worker retries with backoff, and the error is persisted as the
mirror's sync error until the mirror is recreated. `MirrorSyncError.message` is
`(sensitive)`, so ledger reads return it as `[redacted]` with its `occurredAt`;
the full text is in the worker's `Mirror sync error` log line. The messages are:

```text
mapping assets of v2 log N (type=NEW_TRANSACTION): no mapping for v2 asset "X"; recreate the mirror with an assetMappings entry or a drop rewrite rule for it
mapping assets of v2 log N (type=NEW_TRANSACTION): pass-through asset "X" collides with mapping target ("X", "") of sourceAsset "S"; recreate the mirror with an assetMappings entry for it
```

Admission compiles the list with `v2.NewAssetMapper`, the same function the
worker uses, and rejects an invalid list with the `VALIDATION` reason;
the message names the first offending entry, such as
`mirrorSource.assetMappings[1]: duplicate sourceAsset "USD/0"`. A valid list has at most 256 entries. Each entry has a unique non-empty
`source_asset` of at most 64 bytes, a valid v3 `asset`, and a `color` matching
`^[A-Z]{0,32}$`. No two entries share an `(asset, color)` target.

**Stored-asset inventory.** A mirror that ingested v2 logs before mappings were
validated may already hold volumes whose asset or color v3 cannot represent.
When a worker for a mirror without asset mappings starts, it scans the ledger's
volumes once (`Worker.checkStoredAssets`). A mirror with mappings was created
by a release that validates every proposed asset, so its worker skips the scan. If any stored `(asset, color)` fails v3
validation, the worker persists the following sync error, naming at most ten
offenders, and ingests nothing for its lifetime:

```text
ledger contains assets ingested before asset-mapping support: A, B; delete and recreate the mirror with assetMappings
```

The scan cannot detect precision aliasing that already happened. A v2 `USD/0`
stored before validation landed in the valid `USD` bucket and reads as valid.

**Uncompilable persisted configuration.** Admission compiles rewrite rules and
asset mappings with the functions the manager uses, so a persisted
configuration that fails to compile is an invariant violation. The manager
raises an Antithesis `Unreachable` assertion, still starts the worker, and
blocks it the same way: the worker persists `persisted rewrite rules do not
compile: …` or `persisted asset mappings do not compile: …` as the sync error
and ingests nothing.

**Fixing a stalled mirror.** Mirror source configuration is immutable, so
mappings cannot be added to an existing mirror. Create a replacement mirror under a new ledger name with the needed
`asset_mappings` or `drop` rules; it re-ingests the source from the first log.
A deleted ledger name remains tombstoned and cannot be reused. Retire the old
mirror once the replacement and cutover are verified.

## The Raft command

`misc/proto/raft_cmd.proto:200-212` — `MirrorIngestOrder{MirrorLogEntry entry}`. Each order ingests **one** v2 log entry. A batch of 100 fetched logs becomes 100 orders inside one proposal.

The ingestion position itself is advanced by the order-apply path (`processMirrorIngest` writes `LedgerBoundaries.last_mirror_v2_log_id`), not by the technical update. `applyMirrorSyncUpdate` (`internal/infra/state/machine_technical_updates.go`) queues only the two reporting projections in the WriteSet, **atomically with the orders**:

- `MirrorSourceHead` — the latest v2 log count observed (so the controller can report a `FOLLOWING` vs `CATCHING_UP` status).
- `MirrorStatus` — the last error, if any.

Atomicity matters: if any of the orders in the batch fails (e.g. balance mismatch in a translated CreatedTransaction), the whole proposal rolls back and the boundary does **not** advance. The worker will retry the same batch on the next tick.

When the worker is fully caught up it fetches no logs, so the ingest path never runs — and that path is what normally carries both the source head and the error clear. The caught-up worker therefore publishes them on its own via a standalone `MirrorSyncUpdate` (`Worker.publishIdleStatus`). Two separate conditions trigger it, because they move independently:

- **The observed head changed.** Without this the reported state can stay pinned at `SYNCING`, including after a restore when the mirror has nothing left to ingest; the worker must publish the current source head without waiting for a new source log.
- **A recorded error still needs clearing.** A source that fails and then recovers *without producing a new log* leaves the head unchanged, so gating on the head alone would suppress the clear and the API would keep serving a stale error indefinitely. An empty source could never clear at all.

A head that has never been observed carries no information and is skipped, but an observed head of zero is a legitimate value that must still be able to clear an error — which is why the worker records *that* it has observed a head, separately from the value. Once a publication is confirmed applied, an idle mirror stops re-proposing (EN-1773).

The error report marks the status as needing a clear *before* it proposes, not after the apply is confirmed. The propose helper reports confirmation, not application — a wait abandoned on context cancellation does not un-commit the Raft entry — so waiting for confirmation could leave the worker believing the status is clean while an error is persisted. The failure directions are asymmetric: marking dirty for a proposal that never applied costs one idempotent idle publish, while the reverse costs a permanent error on a healthy mirror.

## Storage layout

`internal/query/mirror.go` — reporting keys under the per-ledger zone:

| Key prefix | Content | Read helper |
|------------|---------|-------------|
| `[ZonePerLedger][SubPLMirrorStatus][ledger]` | Persisted last error. | `ReadMirrorStatus` |
| `[ZonePerLedger][SubPLMirrorSourceHead][ledger]` | `uint64` — latest count observed from source. | `ReadMirrorSourceHead` |

Sub-prefix `0x05` under this zone is **reserved and unused**: it formerly held a `MirrorCursor` row, removed in EN-1513.

The ingestion position is not stored here. It lives on the per-ledger `LedgerBoundaries` record as `last_mirror_v2_log_id`, which `ReadMirrorSyncProgress` derives the reported `cursor`, `FOLLOWING` state, and `remaining_logs` from. It is **monotone** by design: the FSM only ever advances it by one contiguous source log at a time, so it never moves backwards even if the source is reconfigured.

## Promotion

A mirror ledger can be promoted to a normal ledger via `PromoteLedgerOrder` (`raft_cmd.proto:246`). The FSM emits a `PromotedLedgerLog` (`common.proto:315`), the WriteSet flags `mirrorConfigChanged = true`, and `Manager.reconcile()` stops the worker on the next reconciliation tick.

After promotion, the ledger accepts normal write requests. The boundary's `last_mirror_v2_log_id` and the source-head row are kept for forensic purposes but no longer advance.

## Configuration

Mirror mode is configured at ledger creation:

```protobuf
message CreateLedgerOrder {
  ...
  optional MirrorSourceConfig mirror_source = N;
}

message MirrorSourceConfig {
  string ledger_name = 1;
  oneof type {
    HttpMirrorSourceConfig     http     = 2;
    PostgresMirrorSourceConfig postgres = 3;
  }
  uint32 batch_size = 4;
  repeated MirrorRewriteRule  rewrite_rules  = 5;  // see "CEL rewrite rules"
  repeated MirrorAssetMapping asset_mappings = 6;  // see "Asset mappings"
}

message MirrorAssetMapping {
  string source_asset = 1;  // v2 asset, matched exactly
  string asset        = 2;  // v3 asset
  string color        = 3;  // v3 color, empty for the uncolored bucket
}
```

The whole `MirrorSourceConfig`, including rewrite rules and asset mappings, is
fixed at ledger creation.

Creation in `MIRROR` mode requires a source configuration. To create a `NORMAL` ledger, omit the source. Both REST and gRPC enforce this in admission before persisting a ledger. This applies to fresh submissions and retries of a formerly accepted invalid shape; already committed entries still replay.

## Client writes on a mirror ledger

The source owns a mirror ledger's business data. A client may change only local
configuration that mirror ingestion never reads. Ingestion reads the ledger
mode, its boundaries, volumes, transaction state, account metadata and the
cluster metadata limits. Promotion lifts these restrictions.

| Request | On a mirror ledger | Why |
|---------|--------------------|-----|
| CreateTransaction, ExecuteNumscript, RevertTransaction, SaveMetadata, DeleteMetadata (account or transaction) | Refused with `LEDGER_IN_MIRROR_MODE` | Business data would diverge from the source. |
| AddAccountType with TRANSIENT persistence | Refused with `LEDGER_IN_MIRROR_MODE` | Ingestion would stall (below). |
| AddAccountType with NORMAL or EPHEMERAL persistence, RemoveAccountType | Accepted | Ingestion skips chart validation. The end-of-batch persistence handling reads the types: EPHEMERAL changes only local persistence. |
| SetDefaultEnforcementMode | Accepted | Ingestion bypasses chart enforcement. |
| SetMetadataFieldType, RemoveMetadataFieldType, CreateIndex, DropIndex | Accepted | They affect local reads and indexes only. |
| SaveLedgerMetadata, DeleteLedgerMetadata | Accepted | Ingestion never reads ledger metadata. |
| SaveNumscript | Accepted | Ingestion never executes library scripts. Executing one is a refused business write. |
| CreatePreparedQuery, UpdatePreparedQuery, DeletePreparedQuery | Accepted | Prepared queries are read definitions. |

`CreateLedger` in `MIRROR` mode with a TRANSIENT initial account type is
rejected at admission with a `VALIDATION` error. This applies to fresh
submissions and to retries of a formerly accepted creation; already committed
entries still replay.

Ingestion applies source postings with force, so chart validation never runs:
an unmatched account, a pattern mismatch or a STRICT enforcement mode cannot
reject a batch. Account types are still read at the end of each proposal, for
persistence. EPHEMERAL purges zero volumes, and the TRANSIENT zero-balance
check runs on every proposal, including mirror ingestion. A TRANSIENT type on a
mirror would therefore reject every ingest batch that leaves a matching account
non-zero, and the worker would retry that batch from the same position forever.

## Declaring indexes on a mirror ledger (operator)

A mirror ledger accepts index create/drop (see [client writes](#client-writes-on-a-mirror-ledger)), so a mirror can carry the same query indexes as its source. Because mirror ledgers are typically provisioned entirely through the Kubernetes operator's `Ledger` CRD, the CRD exposes a declarative `spec.indexes` block so the index set is part of the same GitOps manifest:

```yaml
apiVersion: ledger.formance.com/v1alpha1
kind: Ledger
spec:
  name: my-ledger
  clusterRef: my-cluster
  mode: mirror
  mirrorSource: { ... }
  indexes:
    transaction: [reference, address, sourceAddress]   # transaction builtins
    account: [asset]                                    # account builtins
    metadata:                                           # metadata-key indexes
      - target: account
        key: category
        type: string
```

Separate ledger and index creation calls allow the mirror worker to ingest history between them, triggering unnecessary historical backfill during initial provisioning (EN-2070).

For initial provisioning, the operator calls `ledgerctl ledgers create` with all desired indexes (`--index`) and their metadata schema (`--schema`). The CLI sends one existing `ApplyBatch`: `CreateLedger(initialSchema, mirrorSource)` followed by every `CreateIndex`. The mirror manager can discover the ledger after apply, but no ingestion can commit between these orders. The indexbuilder therefore sees EMPTY when folding each initial index, on leaders and followers alike, and activates it without historical backfill (EN-2070). Invalid initial declarations reject the whole batch.

The creation batch uses an idempotency key derived from the Kubernetes object UID and generation. After an exec timeout or failed status write, an identical retry recovers the original success within the server's retention window. Ownership of the initial indexes does not depend on that response: the operator rebuilds it from the audit entry of the creation batch, queried by the UID prefix `operator-ledger-create:<uid>:` regardless of generation. A lost response, a generation change or an expired idempotency outcome therefore still leaves the committed initial indexes managed and droppable. `AlreadyExists` alone never adopts external indexes; a ledger the batch did not create carries no attributable evidence.

Later index changes still use `indexes create` / `indexes drop` / `ledgers set-metadata-type` over pod-exec. An index added after ingestion may legitimately need a backfill. Key semantics (see `misc/operator/internal/controller/ledger_index_reconcile.go`):

- **Audit attribution.** The operator reconstructs `status.appliedIndexes` from successful, freshly applied creation batches identified by the CR UID in audit idempotency keys: standalone `indexes create` calls and the initial ledger creation batch. An index is attributed when the batch creates it exactly once, does not drop it, and its timestamp matches the current index creation date. Existing external indexes and unrepresentable index kinds are not adopted. Manage operator-created indexes through the spec: manual replacement after verification but before an unconditional drop is an accepted race. See [the attribution contract](../indexer/operator-ownership.md).
- **Unmanaged by default.** Omitting `spec.indexes` (nil) means the operator never lists, creates, or drops indexes on the ledger. A present-but-empty `indexes: {}` means "managed with zero indexes" — it drops only the indexes the operator previously created.
- **Mutable, unlike the ledger itself.** `spec.indexes` is excluded from the immutability spec-hash, so editing it reconciles instead of raising `SpecDrifted`. Convergence is reported via the `IndexesSynced` status condition.
- **Metadata schema is reconciled too.** A metadata index requires its field to be declared in the schema first, so initial provisioning passes it in `--schema`; for later additions the operator issues `ledgers set-metadata-type` before creating the index — and re-issues it when the declared `type` changes (which the server treats as a schema change that bumps the index forward-encoding version).

This applies to any mode; it is documented here because mirror ledgers are the primary case where the ledger has no other declarative surface for indexes.

## Lifecycle on failure

| Trigger | Worker behaviour |
|---------|------------------|
| Manual delete | Manager stops the worker on reconcile. The deletion apply range-deletes status/source-head rows along with ledger data. |
| Source unreachable | `FetchLogs` returns an error → the worker writes the error into `MirrorStatus` via a small technical-update proposal, then retries with exponential backoff (`worker.go:253-275`). |
| Translation error (e.g. malformed v2 log) | Same path — error persisted, batch is **not** advanced, retried until the operator intervenes or the source heals. |
| Promotion | Manager stops the worker. The boundary's `last_mirror_v2_log_id` is preserved for audit. |
| Pebble write-stall | The worker pauses (`worker.go:240-250`) until back-pressure clears, then resumes. |

There is no automatic "skip the broken log" mode. Operators investigate, fix the upstream condition, and the worker resumes.

## Performance notes

- **Async prefetch**: the next batch is fetched from the source while the previous batch is still applying through Raft + FSM. This overlaps source latency with consensus latency.
- **Coverage pre-declaration**: the worker computes per-order `plan.Coverage` for the whole batch in one pass (`extractMirrorNeeds`). The `MirrorIngest` payload keys use the same application helper as admission; the worker adds the ledger and boundary wrapper keys and the `MirrorSync` technical-update key separately. The per-proposal preload work is amortised.
- **Single-writer on the live path**: `last_mirror_v2_log_id` is only ever written by the FSM applying a `MirrorIngestOrder`, so there is no contention to manage. A checkpoint restore copies the persisted mark while no worker or FSM is running (EN-1776).

## What the mirror does not do

- **It does not reconcile against v2 hashes.** The worker trusts the source's log content; it does not cross-check that the resulting v3 state has the same balances as v2. That kind of comparison is a future work item (and would require v2 exposing canonical state hashes).
- **It does not run on followers.** Leadership change suspends the worker until the new leader's manager picks it up.
- **It does not act as a generic CDC sink.** The only sources are Ledger v2 instances; arbitrary event streams are the [events](events.md) subsystem's concern.

## PostgreSQL connection URL admission

New mirror configurations require a hierarchical URL with an explicit scheme;
keyword/value DSNs are rejected before Raft. Admission does not restrict the
scheme or interpret PostgreSQL options. Use `postgres://` or `postgresql://` for
the worker's PostgreSQL driver; socket URLs remain supported. Admission requires
an IAM region; source construction enforces explicit TLS before installing IAM
credentials. Invalid driver settings can be committed but start no worker. Existing stored keyword DSNs
remain usable by workers but are fully masked in public projections. See the
[connector admission contract](../admission/validation.md#connector-url-admission).
