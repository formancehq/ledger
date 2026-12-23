# Counters and Storage Schema

This page documents the projections the usagebuilder materialises: what each counter counts, how the FSM plumbs the source data through the log payload, and how the counters are keyed in the usagestore.

These counters live in the **usagestore**, a peer secondary store. Per the checker-scope framing (CLAUDE.md invariant #8), a peer secondary store is out of the **main-store checker's** scope as a rule, and the usagestore is out of it entirely — `Check()` never opens the usagestore — so the checker does **not** verify these counters. Their integrity is a per-replica rebuild-health concern (rebuildable from the audit on demand), not a main-store invariant-#8 projection.

For the pipeline that populates these keys, see [usagebuilder.md](usagebuilder.md).

## Counter Catalogue

Every counter is keyed by `(ledger, counter_id)` in the usagestore (`internal/storage/usagestore/keys.go`) — one byte per counter, stable on-disk identifiers, never renumbered.

| ID | Name | Source | Delta per event |
|----|------|--------|-----------------|
| `0x01` | `CounterPosting` | `Transaction.Postings` (`CreatedTransaction`) + `RevertTransaction.Postings` (`RevertedTransaction`) | `+len(Postings)` per applicable log |
| `0x02` | `CounterRevert` | Native `RevertTransactionOrder` or mirror-ingested `MirrorLogEntry.RevertedTransaction` | `+1` per **successful** revert (gated on the produced log being a `RevertedTransaction`; a skipped order — `OrderSkipped` log — counts nothing) |
| `0x03` | `CounterNumscriptExecution` | `CreateTransactionOrder` or `ExecuteNumscriptOrder` with a non-empty script or library reference | `+1` per successful transaction-producing or metadata-only script execution; skips count nothing |
| `0x04` | `CounterReference` | Non-empty reference on `CreateTransactionOrder`, `ExecuteNumscriptOrder`, or mirror-ingested `MirrorCreatedTransaction` | `+1` per **successful** transaction creation (gated on a produced `CreatedTransaction`; metadata-only executions and skips count nothing) |
| `0x07` | `CounterVolume` | `AuditSuccess.new_volume_counts` per ledger | net change in live volume-key cardinality |

Missing keys read as `0`. Counter increments use unsigned arithmetic with checked addition both during batch accumulation and against the stored baseline. Overflow fails the batch without advancing its cursor or publishing partial counter changes.

## Template Usage

Per-Numscript-template records live under a separate key shape:

```
[usagestore prefix][ledger 64B][template_name]  → TemplateUsage { fixed64 count; Timestamp last_used }
```

Populated when a successful `CreateTransactionOrder` or `ExecuteNumscriptOrder`
carries a library reference. `last_used` uses the caller-supplied timestamp when
present, otherwise the effective transaction timestamp or metadata-only log date
(deterministic on every replica). Multiple invocations in the same batch fold via max on `last_used` and sum on `count`.

Read path: `GET /v3/{ledger}/numscripts/{name}/usage` (`internal/adapter/http/handlers_get_numscript_usage.go`) — returns the persisted `TemplateUsage` proto or a zero-valued one when the template has never been invoked (not a 404).

## The Log-Payload Contract

The counters plus template usage need FSM-side annotations on the log or the audit chain. Two categories:

- **From orders and their produced logs** (posting, revert, numscript-exec, reference, template usage): the order supplies intent such as library references; the produced log supplies resolved postings, success/skip classification, and fallback dates. Scripted posting counts cannot be derived from raw orders alone.
- **New volume counts on audit success**: during `WriteSet.Merge`, the FSM counts final merged volume updates whose preloaded `Old.IsDefined()` is false. Each full account/asset/color key occurs once in those updates. Existing cells, including zero balances, contribute nothing. Deleted ledgers contribute no new cells.

`AuditSuccess.new_volume_counts` carries one `(ledger, count)` per nonzero ledger count, sorted by ledger name for deterministic replicas. The canonical audit header binds these counts into the audit chain. The usage builder folds these counts once per successful audit entry after its orders; ledger deletion resets the ledger's counters. It needs no per-order volume tracking or tuple deduplication.

Checkpoint backups preserve these counts with audit history. An empty usage store rebuilds them from that history; a restored primary whose head precedes the usage cursor resets and replays the usage store. The volume preload contract remains mandatory to distinguish new cells from existing cells.

## Usagestore Layout

```
[template_prefix][ledger 64B][template_name]   → TemplateUsage proto
[counter_prefix][ledger 64B][counter_id 1B]    → uint64 BE
[0xFE][0x01]                                    → progress cursor (uint64 BE, last consumed audit sequence)
```

Full keyspace conventions in `internal/storage/usagestore/keys.go`. The `[ledger 64B]` block is zero-padded fixed-width (`dal.LedgerNameFixedSize`) so the comparer can extract a per-ledger prefix for bloom-filter scoping — same technique as the readstore.

## Consumers

### API — `GetLedgerStats` reader

`internal/application/ctrl/controller_default.go` — opens a single `usagestore.Snapshot` and routes all five counter Gets through it. See [usagebuilder.md § Snapshot on the reader side](usagebuilder.md#snapshot-on-the-reader-side).

### API — template usage endpoint

`internal/adapter/http/handlers_get_numscript_usage.go` → `ctrl.Controller.GetTemplateUsage` → `usagestore.GetTemplateUsage`. Single point-read against the live store (no snapshot needed for a single-value query).

### Why the usagestore counters are not a checker target (design decision, not a gap)

The checker (invariant #8) verifies projections persisted **in the primary Pebble store** — the store it operates on: `Volume`, `Metadata`, `Transaction`, `Reference`, `Boundary`, idempotency outcomes, the index registry,. The usagestore is a **distinct, peer secondary Pebble instance** (`<data-dir>/usage/`) holding a *derived cache* of counters, rebuilt from the permanent audit chain by the boot/tick fold. The fold resumes from the last explicitly flushed cursor; an empty or wiped store replays from audit sequence 0. If a primary restore leaves the usage cursor ahead of the new audit head, the builder automatically performs a durably flushed `usagestore.Reset()` before replaying from zero. Its authoritativeness is explicitly bounded by "eventually consistent with the FSM".

The audit-success counts are protected by audit-chain verification. The checker does not open or compare the separate usagestore; corrupted counters require dropping and rebuilding that peer projection from audit history.

## Metrics

Registered in `misc/devenv/monitoring-dashboards/jsonnet/lib/metrics.libsonnet`:

| Metric | Description |
|--------|-------------|
| `usage.builder.last_indexed_sequence` | Highest audit sequence the builder has committed for this replica. |
| `usage.builder.audit_last_sequence` | Highest audit sequence present in Pebble on this replica. |
| `usage.builder.lag` | Difference between the two (indicator of the eventual-consistency window). |
| `usagestore.level.size` / `memtable.size` / `cache.hits` / `cache.misses` | Pebble-internal metrics for the usagestore instance (parallel to the readindex namespace). |

The three progress gauges are registered through `tailworker.RegisterTailGauges` — the same helper the audit indexer uses — so the naming pattern (`{ns}.last_indexed_sequence`, `{ns}.{source}_last_sequence`, `{ns}.lag`) stays consistent across every tail-worker subsystem.
