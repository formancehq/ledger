# Read Snapshot Consistency

A read that assembles its response from more than one Pebble read must reflect a
single committed state. Otherwise it can *tear*: stitch together values from two
different points in time that never coexisted, and return a response that
matches no state the ledger was ever in.

## The rule

**Any controller read that stitches a `LedgerInfo` lookup together with
follow-up attribute reads opens ONE `*dal.ReadHandle` and routes every read
through it — the existence/name lookup included.**

`*dal.Store.NewReadHandle()` opens a Pebble snapshot: a fixed point-in-time view
that ignores writes committed after it. Reading everything from one handle
guarantees the whole response comes from one committed state.

### Canonical pattern

```go
// One snapshot up front; the existence check and the payload reads share it.
handle, err := ctrl.store.NewReadHandle()
if err != nil {
    return nil, fmt.Errorf("creating read handle: %w", err)
}
defer func() { _ = handle.Close() }()

ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName) // via handle
if err != nil {
    ...
}

// ...all subsequent attribute reads also go through `handle`.
```

Cursor-returning reads keep the handle open for the cursor's lifetime via
`cursor.NewClosingCursor(c, handle)` and close it on every error path instead of
`defer`.

### Anti-pattern

```go
// TORN: LedgerInfo is read from the live store, the payload from a *later*
// snapshot — the two can straddle a commit.
ledgerInfo, err := query.GetLedgerByName(ctx, ctrl.store, ledgerName) // live store
...
handle, err := ctrl.store.NewReadHandle()                            // separate snapshot
```

The tell is `query.GetLedgerByName(ctx, ctrl.store, …)` (or `impl.store`) — the
name/existence lookup reading the *live store* rather than a snapshot handle.

## Why

`GetLedger` returns account types (from the `LedgerInfo` proto) **and** ledger
metadata (a separate attribute) in one response. Read from two points in time,
the pair can reflect no committed state — an externally observable
inconsistency. `ListTransactions`, `ListAccounts`, `AnalyzeTransactions`, and the
rest of the read handlers were swept onto the single-handle pattern for this
reason.

Most of those handlers do not *today* embed two mutually-constrained mutable
values in their response — often the `LedgerInfo` read only supplies the
immutable ledger name — so the sweep is largely **defense-in-depth**. The point
of the rule is that it holds *by construction*: a future change that starts
embedding `LedgerInfo` content (schema, account types, metadata) next to
attribute data cannot silently reintroduce a torn read.

`AnalyzeTransactions` retains this handle across both log scans. Its iterator
checks the request context before opening a cursor and before each log read,
including logs skipped by the analysis filter. Cancellation ends the scan and
closes both cursors and the handle on return. This releases the handle's
`dbMu.RLock` promptly so store close and checkpoint restore can proceed.

`ListIndexes` is the case where the pair *is* mutually constrained today: the
registry scan and the per-entry owner-ledger liveness check (`SCOPE_ALL` drops
entries whose ledger is gone) must observe the same commit. A Pebble iterator
pins its view when it opens, so a registry iterator over a direct handle paired
with live liveness reads could skip an entry whose ledger was deleted after the
scan began while never seeing an index created in between — a response matching
no committed state. The cursor therefore owns one snapshot handle for both.

## Listed mirror progress

ListLedgers enriches each consumed mirror through its existing listing handle,
with three point reads for boundaries, source head and status. Normal ledgers
do not incur those reads. The cursor retains snapshot ownership through Close
and returns mirror-read errors. See [LedgerInfo](../api/ledger-info.md).

## Exceptions

These read from the live store / a direct handle deliberately; a snapshot would
add nothing or actively hurt:

- **`GetMetadataSchemaStatus`** — a single read (no follow-up), so it is
  self-consistent regardless of snapshotting.
- **`GetIndexStatus`** — reports the *lag* between the main store and the read
  store; a snapshot of one store would make the reported lag stale.

A new read handler that stitches `LedgerInfo` with attribute reads and does *not*
open a single handle is a bug unless it is added to this list with a reason.

## Enforcement

Convention and review today. A precise lint is expressible with `go-ruleguard`
(match `query.GetLedgerByName($ctx, $r, …)` where `$r` is `ctrl.store` /
`impl.store`, outside the exceptions above); `forbidigo` cannot express it
because it matches call names, not arguments.

See also [query-checkpoints.md](query-checkpoints.md) for point-in-time reads
across the main store and the read index.

## Cross-store alignment (EN-1748)

The single-handle rule covers the main store; an *indexed* query additionally
reads the peer read index, which folds asynchronously behind it. Two
independently-taken views therefore disagree about the freshest commits: a
transaction visible in the main handle whose index rows have not folded yet
leaks through complements (`not(ts[..])` returns "a transaction with no
timestamp") and mis-windows conjunctions — a response no single committed
state ever produced.

**Rule: an indexed read opens the main `ReadHandle` first, then takes its
index snapshot through `query.AlignedIndexSnapshot`, and wraps the compiled
iterator with `query.MainHorizonKeep`.**

For linearizable reads, routing first obtains the Raft `ReadIndex` horizon `R`.
`AlignedIndexSnapshot` then reads the durable `LastAppliedIndex` `H` from the
already-open main handle and verifies `H >= R`. For `stale`, there is no `R`,
but the local main handle still supplies the fixed `H`. The function waits for
the read projection's independent Raft certificate to reach `H`, opens a
projection snapshot, and re-reads the certificate through that snapshot so the
proof cannot race the view it vouches for. There is no server-side timeout: the
caller context owns the deadline, and the wait targets fixed `H`, never the
moving store head.

The native log sequence remains the query's **pin** for event resolution,
reclamation leases and ahead-of-main trimming. It is deliberately not used as
the causal cross-projection certificate:

- main-store leaves and enrichment reflect the pin exactly;
- metadata, exists, and has-asset index leaves resolve their append-only event groups at
  the pin (see [readstore-event-keys.md](readstore-event-keys.md)) — events
  folded past the handle are invisible, so selection and enrichment cannot
  disagree about a value flip in either direction;
- add-only index leaves (timestamp, inserted_at, address→tx, reference,
  reverted_at) keep plain keys and can only *exceed* the handle
  (entities committed after it); the `MainHorizonKeep` filter trims those
  back for TRANSACTIONS and LOGS. ACCOUNTS get no trim: main-store existence
  is not a horizon signal there (purged accounts legitimately live on in the
  monotonic has-asset and metadata indexes), and account enrichment renders
  absent accounts as address-only rows. The has-asset event leaf still resolves
  membership at the pin, so fold-ahead touches do not leak into account results.

Consumers: `listEntities` (ListTransactions/ListAccounts/ListLogs — including
the reverse LOGS arm, whose unfiltered scan also iterates the read index),
`AggregateVolumes`, `BatchAggregateVolumes`, and the prepared-query executor.
`BatchAggregateVolumes` shares one handle and one aligned snapshot across the
ledgers of a batch and re-checks each other indexed ledger's liveness; see
[batch-aggregate-volumes.md](batch-aggregate-volumes.md). `InspectIndex` is a
projection consumer too: it waits for a read-index Raft certificate covering
the fixed main snapshot, pins that snapshot's native sequence, resolves the
servable index version at the pin, and ignores later membership events while
scanning distinct values, facets, and summaries. The reservation-to-lease
handoff protects the event history needed by that trimming. Operational status
endpoints (`GetIndexStatus`, `GetIndexEntryStatus`) report the projection's
current local state and do not make that data-read freshness promise.

Audit follows the same rule independently. Unfiltered audit reads and filters
made only of audit `sequence` bounds scan the authoritative main snapshot and
do not wait for the audit projection. Other supported audit filters wait for
the audit Raft certificate, compile against that verified audit snapshot, and
load `AuditEntry` values from the original main snapshot. Candidates ahead of
the main audit sequence are trimmed. The audit lifecycle generation is captured
before opening the projection snapshot and rechecked before accepting its
certificate, so a concurrent rebuild cannot expose the previous generation.
A disabled/rebuilding audit index fails a dependent query explicitly; it does
not affect independent audit reads.

**Version activation**: a rewrite stamps every event it writes with the one
FSM sequence it read from, so a promoted version resolves as EMPTY at any pin
below that sequence — and the pin can sit arbitrarily far below the serving
snapshot's cursor, since the bounded wait sits between the two acquisitions.
`IndexVersionState.ActivationSequence` records that sequence and
`PinnedVersionResolver` withholds the version from pins beneath it, so the
query returns `ErrIndexBuilding` rather than an empty page for a fully
populated index (see
[readstore-event-keys.md](readstore-event-keys.md)).

**Index removal is a rejection, not a stale read**: `checkIndexed` resolves
index existence from the mainstore handle, so it reflects the read's pin,
while the rows and the per-replica `IndexVersionState` come from the readstore
snapshot, which can already have folded a removal. The rows are gone at that
point, so the read cannot be served — but it must be rejected *honestly*. The
builder always writes the version record when it folds `CreateIndex`, and
alignment guarantees the fold cursor has reached the pin, so an absent record
can only mean the index was removed after the pin. `requireIndexReady` reads
it that way and returns `ErrIndexNotFound`; a record present at version 0
still means a build in progress and returns `ErrIndexBuilding`. Telling a
client to wait for readiness that will never arrive is the failure this
prevents.

**A deleted ledger rejects the aligned read**: `DeleteLedger` folds
as a wipe of every ledger-scoped projection row while the mainstore handle
that admitted the read still holds the ledger live. Index leaves then fail
readiness as removed, and the unfiltered LOGS universe — served from the
projection alone — has nothing left to fail on: a deletion folded between the
two acquisitions would answer a successful empty page for a ledger the pin
holds logs for. Every aligned read is therefore gated on the ledger still
being live, re-read through the handle's live view — `dal.ReadHandle.Live`,
which observes whatever is committed when it runs and so is at or ahead of
the projection snapshot opened just before. At the gate a deleted ledger is
`*domain.ErrLedgerNotFound`, the answer every later read gives. A read that
starts after the deletion never reaches the gate: the ctrl callers' own
pre-alignment lookup answers it through `commonpb.NewNotFoundError`. The two
carry different error details and the same gRPC `NotFound`, so a client sees
one status either way. A ledger whose
`LedgerInfo` row is absent altogether is unreachable by contract, since
`DeleteLedger` only stamps `DeletedAt`, and fails as an invariant rather
than as a deletion. `requireLedgerLive` in
`internal/query/aligned_snapshot.go` carries the ordering argument that
makes the re-read sufficient.
