# Usagebuilder Pipeline

## Overview

The **usagebuilder** (`internal/application/usagebuilder`) is the background goroutine that turns committed audit entries into per-ledger housekeeping counters + per-Numscript-template invocation records. It runs on every node, tails the FSM audit chain, and writes to the **usagestore** — a Pebble instance dedicated to usage projections, peer to the read store.

This page covers the pipeline mechanics. For the **what** of counters (definitions, storage keys, log-payload plumbing), see [counters.md](counters.md).

## Why the audit chain, not the log stream

The subsystem tails `AuditEntry + AuditItem` (`ZoneHistory` / `SubHistoryAudit` + `SubHistoryAuditItem`), not `ZoneHistory` / `SubHistoryLog`. The reason is Numscript template usage: the log's `CreatedTransaction` payload does not carry the `NumscriptReference` of the order — only the resolved postings and metadata. The reference survives on `AuditItem.SerializedOrder`, which is the deterministic serialised bytes of the original `raftcmdpb.Order`. Reading the audit chain lets the usagebuilder unmarshal the order, extract `NumscriptReference.Name` for template tracking, and decide whether the order should feed the numscript-execution counter.

For counters that live on the log directly (posting count, purge lists), the usagebuilder fetches the specific log at `AuditItem.LogSequence` via `query.ReadLogBySequence` — a single point read on the hot Pebble cache.

## Builder Lifecycle

### Wake-up

```mermaid
flowchart LR
    FSM["FSM Commit<br/><i>infra/state/machine.go</i>"] -->|NotifyLogsCommitted| SIG["signal.Notifications.LogCommitted<br/><i>name:\"usage\" FanOut target</i>"]
    SIG -->|select case| LOOP["Builder.loop()"]
    TICK["100 ms Ticker"] -->|fallback case| LOOP
```

| Trigger | Source |
|---------|--------|
| FSM commit signal | `signal.Notifications.LogCommitted.C()` — fired by the FSM via `NotifyLogsCommitted(lastSeq)`. The FanOut in `bootstrap/module.go` dispatches to a dedicated `name:"usage"` `Notifications` so the usagebuilder does not compete with the indexer, events, or mirror consumers. |
| 100 ms fallback ticker | `time.NewTicker(100 * time.Millisecond)` in `Builder.loop()`. Same rationale as the indexer's — bound query staleness even if the signal layer is starved. |
| Cancellation | `ctx.Done()` (wired through `worker.Worker`). |

### Constructor injection for notifications

Unlike the indexer (which uses `SetNotifications` after construction), the usagebuilder receives its `*signal.Notifications` through the `NewBuilder` constructor — the fx graph passes the correctly-tagged `Notifications` at wire time. See `feedback_constructor_injection` in the project memory: setters create a hidden init protocol that constructor parameters do not.

### Boot

Writable usage-store open first checks its projection version. A store without
the version marker and with a nonzero progress cursor lacks the per-account
counts needed to resume safely. Open calls `Reset()`, which commits projection
and cursor deletion and flushes it, then commits version 1 at `[0xFE][0x02]`
and flushes again. Only then can builder startup read cursor zero and rebuild
from permanent history. Failure at either boundary aborts open; before a
successful reset flush, recovery may retain the prior coherent projection;
after it, recovery has an empty projection and can repeat version initialization.
The marker alone never advances progress. New empty stores only install the
marker; read-only opens leave the store untouched. An unsupported marker fails
open. This rebuild affects only the peer usage projection, preserving primary
business state and audit history.

On `Start()`, the builder:

1. Reads the persisted progress cursor from `usagestore` (key `[0xFE][0x01]` — highest processed audit sequence).
2. Samples the current audit-chain head via `query.ReadLastAuditSequence` on a short-lived read handle. The handle is closed immediately to release the `dbMu.RLock` so a concurrent `RestoreCheckpoint` is not blocked while the builder is idle.
3. Runs an **initial catch-up pass** with a larger batch size (`max(configured, 2_000)`), split into 5-second slices so a single Pebble snapshot is not held for the full catch-up duration on large stores. Between slices the snapshot is released; between passes cache-warmed reads keep it cheap.
4. Flushes every catch-up slice that advanced the cursor. Each completed slice
   therefore becomes a durable replay watermark before the next slice begins.

## `processAuditEntries` — Batched Commit

```mermaid
flowchart TB
    A[Open Pebble read handle on FSM main store] --> B[Open audit-chain cursor at persisted seq]
    B --> C{Iterate AuditEntry}
    C -->|Success outcome| D[Fetch AppliedProposal by audit_seq]
    C -->|Failure outcome| C
    D --> E[Feed TransientVolumes → CounterTransientUsed]
    E --> F[Read AuditItems for entry]
    F --> G{Iterate items}
    G -->|LogSequence == 0| G
    G -->|non-zero| H[Unmarshal SerializedOrder → raftcmdpb.Order]
    H --> I[dispatchOrder — switch on Apply payload]
    I --> J[Fetch log via ReadLogBySequence for posting / volume counts]
    J --> K[Accumulate ledger/account/template changes in batchState]
    K --> P[Derive remaining counts and clear accounts closed by this operation]
    P --> G
    G -->|EOF for entry| C
    C -->|batchCount reached OR EOF| L[commitBatch: apply deltas + advance cursor]
```

`internal/application/usagebuilder/process_audit.go`.

### Pass 1 — collect

- Opens a direct Pebble read handle on the FSM main store (`b.pebbleStore.NewDirectReadHandle()`).
- Opens an audit-entry cursor at `cursor + 1` (`query.ReadAuditEntries(ctx, handle, &cursor)`).
- For each entry:
  - Failure outcomes are skipped — no state change to project.
  - For successful entries, fetches the matching `AppliedProposal` (`query.ReadAppliedProposal(ctx, handle, entry.GetSequence())`) once. Its `TransientVolumes` map (per-ledger) feeds `CounterTransientUsed` — a single per-entry Get that avoids re-reading it per item.
  - Reads all `AuditItem` rows for the entry (`query.ReadAuditItems`).
  - For each item with `LogSequence != 0` (skipping idempotent replays and non-log-producing orders), unmarshals `SerializedOrder` and dispatches on the order variant. Every fresh ledger apply log, including metadata, account-type changes and mirrored metadata, is read via `ReadLogBySequence` to fold per-cell and complete-account closure annotations. Transaction dispatch also extracts the resolved posting count — see [counters.md](counters.md) for the fields.
  - Immediately after each item is folded, processes its `purged_accounts`
    using the persisted per-account baseline and accumulated per-cell deltas.
    Closure clears the baseline before later operations can recreate the same
    address, including within that proposal. Volume annotations are
    deduplicated within each operation log, so repeated lifetimes count
    independently.
- All changes accumulate into a per-batch `batchState` (ledger counters,
  per-account volume counts and per-template usage). See
  [complete account closure](counters.md#complete-account-closure) for arithmetic
  and cost bounds.

### Pass 2 — commit

`commitBatch` does read-modify-write against the usagestore in a single Pebble batch:

1. Range-delete rows for any deleted ledger before writing the surviving
   post-recreation state, ignoring old persisted baselines for those ledgers.
2. For each `(ledger, counterID)` in the batch state, `Get` the current counter, apply the signed delta with `applyDelta` (clamps at zero on underflow), `PutCounter` the new value.
3. Resolve each modified account count against its persisted baseline, or zero
   after closure/deletion, and put the result (delete the row at zero). Account
   underflow or overflow is an invariant error and cancels the batch.
4. For each `(ledger, template)` template delta, `Get` the current `TemplateUsage` proto, fold the batch aggregation into it (add counts, take max of `last_used` timestamps), `PutTemplateUsage`.
5. `WriteProgress(batch, lastAuditSeq)` — persists the cursor in the **same batch** as the counter mutations.
6. `batch.Commit()`.

The batch commit makes cursor and counter deltas atomically **visible**, but the
usagestore deliberately has no WAL. A committed mutable memtable is not durable
until `Store.Flush()` writes it to an SST. The builder maintains that second
boundary explicitly: every progressing boot catch-up slice is flushed. In
steady state, each processing pass is bounded by the next 30-second durability
deadline; the deadline is checked after every committed batch, then the single
builder goroutine flushes if its cursor advanced since the last successful
flush. A large backlog can delay the deadline by at most one batch, not by the
full drain. A failed flush does not advance the in-memory durable watermark and
remains eligible for retry.

At every successful flush the durable invariant is:

```text
SST state = ledger counters, account counts and templates corresponding exactly to cursor F
mutable memtable = contributions F+1…M
```

An abrupt stop may discard the mutable suffix, but startup reads `F` and
replays `F+1…auditHead` from permanent primary-store history. Cursor and
counter mutations cannot roll back to different points because they share the
same atomic batches and the same flush.

### Batch sizing

Default is 200 audit entries per commit (`DefaultBatchSize` in `builder.go`). Higher during initial catch-up (`max(configured, 2_000)`). The trade-off is batch mutation overhead vs snapshot lifetime; durability is controlled separately by the explicit flush watermark.

## Snapshot on the reader side

`GetLedgerStats` reads seven counters (posting, revert, numscript-exec, reference, ephemeral, transient, volume) plus optional template-usage records. If each `GetCounter` opened its own Pebble read, a concurrent usagebuilder commit could land between two `Get`s and produce a partial view (e.g. VolumeCount reflects a commit that PostingCount does not). To avoid this the API opens a single `usagestore.Snapshot` and routes all reads through it:

```go
snap := ctrl.usageStore.NewSnapshot()
defer snap.Close()
stats.PostingCount, _ = snap.GetCounter(ledger, usagestore.CounterPosting)
// … all six other event counters read from the same snap
```

`Snapshot` wraps `*pebble.Snapshot` and re-exposes the read helpers. Writes stay batched atomically on the usagebuilder side; reads see a consistent point-in-time view.

This snapshot is intentionally not aligned with the separate main-store
snapshot used for the ID-generator counters in `GetLedgerStats`. The usage
projection remains eventual consistency: writes concurrent with a live stats
request can put the two groups of response fields at different horizons. The
Raft-horizon alignment introduced for read and audit indexes by EN-1946 does
not include usagestore.

## Failure semantics

| Failure mode | What survives | What replays |
|--------------|---------------|--------------|
| Controlled shutdown / rolling restart | After the builder goroutine stops, `Store.Close()` first flushes every committed batch and then closes Pebble. On success, the full cursor/counter state survives. If the flush fails, `Close` still releases the DB and returns the joined flush/close error; visible commits since the previous successful flush are no longer accessible in that process and are not guaranteed durable. | On success, nothing when the primary head is unchanged. After a failed close flush, restart opens the previous durable SST watermark and replays the missing suffix from permanent audit history. |
| Abrupt process or pod stop | Ledger counters, account counts, templates and cursor through the last successful flush watermark | Only the committed mutable suffix after that watermark (the steady-state flush interval plus at most one batch under a healthy store). |
| Usagebuilder crash mid-batch | The previous atomic batch and flush watermark | The incomplete batch plus any committed mutable suffix. |
| Ledger deletion (audit log `DeleteLedger`) | Usagestore range-deletes every counter, account-count and template row keyed on the ledger via `DeleteLedger(batch, ledgerName)` | Re-created ledgers start at zero counters; audit-chain history for the old incarnation is idempotent to re-process. |
| Primary store rolled back beneath the persisted cursor | `usagestore.Reset()` first atomically commits the visible range-delete and cursor delete, then flushes them, and only after a successful flush does the builder publish cursor zero. If the flush fails, the live store is already visibly empty but the builder retains its old published cursor and returns the error; an abrupt restart before a successful retry may reopen the previous SST state. | After success, the next boot/tick replays from audit sequence 0 into the durably reset store. After a flush failure, the next tick retries rollback detection while the process lives; after an abrupt restart, detection runs against whichever coherent pre-reset or reset SST state Pebble recovered. |

## Reconstruction semantics

Ledger v3 audit history is permanent. The usagestore may
therefore be reconstructed from audit sequence 0 of the cluster's audit
chain. The [RC.7 fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7)
may start a new chain. In that case the reconstructed counters describe the
new cluster. Other supported upgrades must preserve audit history.
Fresh and rebuilt ledgers converge to the same counters derived from the full
audit chain.

## 30-second flush policy load evidence

The interval is exercised by two reproducible benchmarks:

- `BenchmarkStoreFlushCadence` models five minutes of steady state at 100 active
  ledgers, updating all seven counters plus the cursor every simulated second.
  It compares a flush every second with the production 30-second cadence and
  reports flush count, L0 tables/bytes, and compaction count.
- `BenchmarkUsageBuilderCatchUp30SecondWindow` models the maximum healthy suffix
  at 100 audit entries per second: 3,000 successful two-posting transactions
  spread across 100 ledgers. It measures the complete primary-store read,
  projection fold, commit, and final durability flush.

Run both on the pinned development toolchain with:

```sh
bash scripts/agent-validation-env --ephemeral nix develop --command go test ./internal/storage/usagestore ./internal/application/usagebuilder \
  -run '^$' -bench 'Benchmark(StoreFlushCadence|UsageBuilderCatchUp30SecondWindow)$' \
  -benchtime=1x -count=3
```

EN-1953 baseline on Apple M5 Pro, Go 1.26.5 (`-benchtime=1x -count=3`):

| Policy / workload | Result across three samples |
|-------------------|-----------------------------|
| Flush every simulated second | 300 flushes, 300 L0 tables, 2,917,036 L0 bytes, and 149 compactions per five-minute operation |
| Flush every 30 simulated seconds | 10 flushes, 10 L0 tables, 97,249 L0 bytes, and 4 compactions per five-minute operation |
| Replay a 3,000-entry / 30-second suffix | 37.9–78.2 ms (median 43.1 ms), 38,341–79,249 audit entries/s |

At this representative rate, 30 seconds reduces flush/L0-table/byte churn by
30× and observed compaction count from 149 to 4, while the bounded replay costs
well under one second. Rerun the command when changing the interval, batch
policy, Pebble configuration, or representative rate; absolute timings are
machine-dependent, while the operation counts are the stable comparison.

## Snapshot / restore

The usagestore is not part of main-store checkpoints or backups: it is a projection that is trivially rebuildable from the audit chain. On restore, the running usagebuilder catches up organically from its last successfully flushed cursor; if the primary store was rolled back beneath that cursor, `usagestore.Reset()` durably clears the projection before the next boot/tick repopulates it from audit sequence 0.

The audit chain remains the source of truth in every case.

> **3.0 limitation.** There is no offline drop-and-rebuild-from-scratch command. In 3.0, reconvergence relies exclusively on the online boot/tick fold + `Reset()`; the audit chain is permanent in the primary store, so the fold's source is always complete.

## Integrity verification (checker scope)

The usagestore is **deliberately excluded from `internal/application/check/checker.go`**. Invariant #8 ("every persisted projection must be verified by the checker") is scoped to projections that live in the **primary** Pebble store — the store that participates in Pebble snapshots and backups, and that an operator cannot rebuild without stopping the cluster. The usagestore, like the read store (`readstore`), is a physically separate secondary Pebble instance at `<data-dir>/usage/`: it is never snapshotted, never backed up, and is rebuildable from the audit chain via the online boot/tick fold (and `usagestore.Reset()` on rollback detection). Corruption is repaired by resetting the usage projection and replaying the permanent history, whose audit chain the checker verifies. An ordinary incremental fold does not detect or repair arbitrary corruption; account-count underflow or overflow stops progress with an invariant error. Extending the checker to walk a peer store would couple it to a subsystem it has no authority over and duplicate the rebuild logic that already re-derives every counter from the same source of truth.

The peer-store classification keeps usage counts outside the primary checker; full reconstruction requires replay from zero after reset.

## Summary

| Concern | Mechanism | File |
|---------|-----------|------|
| Loop skeleton | `tailworker.TailWorker` — shared boot/tick/wake driver used by every tail-worker subsystem (audit indexer, usagebuilder, …) | `internal/pkg/tailworker/tailworker.go` |
| Wake-up | Dedicated `name:"usage"` `Notifications` from the FSM FanOut fed into the tailworker's `Wake` channel + `TickInterval` fallback | `builder.go` |
| Source | Audit chain (`ReadAuditEntries` + `ReadAuditItems`), not the log stream — needed for Numscript template ref survival | `process_audit.go` |
| Atomicity | `WriteProgress` shares the same Pebble batch as ledger-counter / account-count / template mutations | `process_audit.go`, `usagestore/store.go` |
| Durability | WAL-less explicit watermark: flush each progressing boot slice, every 30 seconds after steady-state progress, on rollback reset, and before controlled close | `builder.go`, `usagestore/store.go` |
| Read consistency | Multi-counter reads via `usagestore.NewSnapshot()` | `usagestore/snapshot.go`, `ctrl/controller_default.go` |
| Isolation | Dedicated Pebble instance at `<data-dir>/usage/`, own comparer, WAL disabled | `usagestore/{store,comparer,keys}.go` |
| Metrics | `tailworker.RegisterTailGauges` — 3 shared gauges (`last_indexed_sequence`, `audit_last_sequence`, `lag`) | `builder.go`, `internal/pkg/tailworker/gauges.go` |
| Rebuild | Online boot/tick fold from the persisted cursor; `usagestore.Reset()` drops rows + replays from 0 on rollback detection (offline rebuild-from-scratch deferred to 3.1 — see Snapshot / restore) | `builder.go`, `usagestore/store.go` |
