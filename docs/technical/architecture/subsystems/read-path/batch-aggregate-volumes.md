# Batch aggregate volumes

`BucketService.BatchAggregateVolumes` evaluates up to 64
`AggregateVolumes` items, on any ledgers of the bucket, at one read cut. A
caller that compares balances across ledgers, such as a reconciliation rule
that reads a PSP ledger and a product ledger, gets results that one committed
state produced. Separate `AggregateVolumes` calls take one cut each, so a write
that lands between them can make two consistent ledgers look unbalanced.

## Request and response contract

| Field | Contract |
|---|---|
| `items` | 1 to 64 `AggregateVolumesItem`s. `ledger`, `filter`, `use_max_precision`, `group_by_prefixes` and `collapse_colors` mean what they mean on `AggregateVolumesRequest`. A ledger may appear in several items. |
| `checkpoint_id` | When non-zero, every item reads that query checkpoint. A batch never mixes live and checkpoint state. |
| `results` | One `AggregateResult` per item, in request order. Each result equals `AggregateVolumes` with the same ledger, filter and options at the same cut. |
| `log_sequence` | The last log sequence the cut reflects. Two responses with the same value read the same main-store state. It is a consistency anchor, not a replay token and not a signed proof. |

Errors fail the whole batch; there are no partial results:

- an empty batch, more than 64 items, or an item without a ledger name returns
  `InvalidArgument`;
- an unknown ledger or an unknown query checkpoint returns `NotFound`;
- a ledger that an indexed item reads and that was deleted after the read
  handle opened returns `NotFound`: alignment re-checks its liveness on the
  live view (see below).

The RPC requires `ledger:ReadAccount`, like `AggregateVolumes`. Scopes are not
ledger-scoped, so a batch grants no access that separate calls would not.

There is no HTTP route.

## Routing

Routing runs once per batch. A default live read pays one `ReadIndex` barrier
for all items; `x-consistency: stale` skips it. A checkpoint read uses its
frozen stores and does not pay a live `ReadIndex` barrier. The batch runs on
one node and is never split across nodes. A non-zero `checkpoint_id` binds
the whole batch to the checkpoint's main store and read index.

## Execution

`DefaultController.BatchAggregateVolumes` runs these steps in order:

1. **Classify items.** An item whose filter uses the read index
   (`query.AlignmentOwed` for the ACCOUNTS target) needs an aligned index
   snapshot. An item without a filter, or with a filter served by the main
   store alone, does not.
2. **Open one main-store `ReadHandle`.** It is the shared cut. When an item
   needs alignment, `query.OpenReservedQueryHandle` also reserves the
   read-index reclaim floor; otherwise `query.OpenQueryHandle` opens a plain
   handle.
3. **Read the cut and the ledgers.** `log_sequence` and every distinct ledger
   are read through that handle. An unknown ledger fails the batch.
4. **Take one index snapshot for the batch.**
   - When an item needs alignment, `query.AlignedIndexSnapshot` aligns the
     snapshot against the first indexed ledger, as a single indexed read does
     (see [read-snapshot-consistency.md](read-snapshot-consistency.md#cross-store-alignment)).
     The read projection certificate is bucket-wide, so it vouches for every
     indexed ledger at the handle's horizon. The liveness gate is per ledger:
     `query.RequireLedgerLive` re-checks each other indexed ledger on the live
     view, which is at or ahead of the snapshot. The aligned sequence must
     equal `log_sequence`; a difference is an invariant failure.
   - Otherwise the reservation is released. The first filtered item opens a
     plain index snapshot and later filtered items reuse it.
5. **Evaluate items serially, in request order.** An item without a filter
   runs `query.AggregateAllVolumesWithContext` on the handle. An indexed item compiles
   against the aligned snapshot with the pinned version resolver and the
   `query.MainHorizonKeep` trim. The first successful version and binding
   resolution for each (ledger, canonical index) is reused by later items,
   including when a promotion flush completes between items.
   A main-store item compiles against the
   batch's index snapshot, which serves compile-time validation only.
6. **Release on return.** The index snapshot, the read lease and the handle
   are released when the call returns, on success and on error.

The call proposes nothing through Raft and writes nothing.

## Cancellation and lock hold

The gRPC handler starts a 30-second server-side deadline before routing or
checkpoint selection; direct controller calls apply the same maximum to their
own execution. The caller's earlier deadline still applies. Exceeding the
server limit returns terminal gRPC `DeadlineExceeded`, not retryable
`Unavailable`: retrying the same expensive batch would allocate a fresh
budget. The context is checked before each
item, between filtered accounts, and every 256 volume entries in both filtered
and unfiltered scans. A cancelled scan returns the context error and releases
its iterator before the batch releases its snapshot and handle. An individual
Pebble iterator or filter-compilation operation is not interruptible, so
cleanup follows the current operation and the next context check.

The `ReadHandle` holds the main store's `dbMu` read lock until the call
returns. A batch holds it for the sum of its items' work, which can be many
times a single call. For that time, `RestoreCheckpoint` and store `Close`
wait, and once one of them waits, every new read queued behind it waits too.
The 64-item limit bounds the number of items; the 30-second deadline caps
cancellable work while the shared read lock is held. An in-progress storage or
filter-compilation operation can extend the lock hold beyond that deadline.

Single-call `AggregateVolumes` also honors caller cancellation on both scan
paths. Its HTTP and gRPC handlers start a 30-second budget before read routing.
A server-imposed timeout returns HTTP 504 (`AGGREGATE_TIMEOUT`) or gRPC
`DeadlineExceeded`. The current storage or compile operation must still return
before the scan can observe cancellation.

## Rolling upgrades

The RPC is additive and protocol revision 40 is unchanged, so a client cannot
tell from the revision whether a node serves it. A server without it returns
`Unimplemented`. During a rolling upgrade, a client either waits for the server
rollout or falls back to one `AggregateVolumes` call per item and accepts that
those reads may observe different cuts. See
[protocol-compatibility.md](../api/protocol-compatibility.md).

When response signing is configured on the serving node, the response also
contains a detached read attestation over the request, results and cut. An
older batch-capable server may return the same results without an attestation;
clients requiring a signed read must reject that unsigned response. See the
[verification contract](../admission/signing.md#read-attestation-one-aggregate-batch).

## Query profile

The transport records one query profile per batch. Index durations add up
across filtered items, and enrichment durations add up across both filtered and
unfiltered items. The response is unary, so the profile has no
delivery phase (see [query-profile.md](query-profile.md)).

## Tests

- `tests/e2e/business/batch_aggregate_volumes_test.go`: one cut under concurrent
  multi-ledger settlements, item results equal to single calls on every item
  path, and rejections.
- `tests/stress/batchaggregate`: a manual harness for latency, batch size,
  concurrency, the effect on write throughput, and the server's drain time
  after a cancellation. The smoke write settles the same ledger group as the
  writes scenario, so it preserves the equality that the batch readers check.
  Reuse requires completed fixtures with the same effective settlement group
  size. Fixtures seeded by older versions of the harness require a fresh
  `-run` prefix. A server timeout during a timed phase fails the run unless the
  phase itself has ended or the status arrives within the deadline tolerance.
  The harness is run manually.
