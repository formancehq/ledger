# Counters and Storage Schema

This page documents the projections the usagebuilder materialises: what each counter counts, how the FSM plumbs the source data through the log payload, and how the counters are keyed in the usagestore.

These counters live in the **usagestore**, a peer secondary store. Per the checker-scope framing (CLAUDE.md invariant #8), a peer secondary store is out of the **main-store checker's** scope as a rule, and the usagestore is out of it entirely — `Check()` never opens the usagestore — so the checker does **not** verify these counters. Their integrity is a per-replica rebuild-health concern (rebuildable from the audit on demand), not a main-store invariant-#8 projection.

For the pipeline that populates these keys, see [usagebuilder.md](usagebuilder.md).

## Counter Catalogue

Every counter is keyed by `(ledger, counter_id)` in the usagestore (`internal/storage/usagestore/keys.go`) — one byte per counter, stable on-disk identifiers, never renumbered.

| ID | Name | Source | Delta per event |
|----|------|--------|-----------------|
| `0x01` | `CounterPosting` | `Transaction.Postings` (`CreatedTransaction`) + `RevertTransaction.Postings` (`RevertedTransaction`) | `+len(Postings)` per applicable log |
| `0x02` | `CounterRevert` | `RevertTransactionOrder` unmarshalled from `AuditItem.SerializedOrder` (covers both direct and mirror-ingested reverts) | `+1` per **successful** revert (gated on the produced log being a `RevertedTransaction`; a skipped order — `OrderSkipped` log — counts nothing) |
| `0x03` | `CounterNumscriptExecution` | `CreateTransactionOrder` or `ExecuteNumscriptOrder` with a non-empty script or library reference | `+1` per successful transaction-producing or metadata-only script execution; skips count nothing |
| `0x04` | `CounterReference` | `CreateTransactionOrder.Reference != ""` | `+1` per **successful** order (gated on a produced `CreatedTransaction`; skips count nothing) |
| `0x07` | `CounterVolume` | Deduplicated `NewKeptVolumes` per proposal | net change in live volume-key cardinality |

Missing keys read as `0`. Every counter clamps at zero on underflow via `applyDelta` — a subsystem bug that emits a spurious `−1` cannot drive the counter into an out-of-band representation.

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
- **Volume annotations on the log** (volume count): the FSM computes a per-log list during `WriteSet.Merge` and injects them into the `LedgerLog` message.

### `LedgerLog` volume annotations

`misc/proto/common.proto` — one volume-annotation field on `LedgerLog`:

```protobuf
message LedgerLog {
  LedgerLogPayload data       = 1;
  Timestamp        date       = 2;
  fixed64          id         = 3;
  repeated TouchedVolume new_kept_volumes  = 4;  // new + survives
}
```

The annotation sets classify every volume update the log touched into DISJOINT categories:

| Category | Prior value | Post-commit state | Field |
|----------|-------------|-------------------|-------|
| New + kept | undefined/tombstoned | persisted | `new_kept_volumes` |
| Normal update | defined, including `{0, 0}` | still persisted (updated value) | (none — no annotation needed) |

### FSM emission and preload

The FSM records new persisted cells by testing each touched cell's preloaded
`Old.IsDefined()` value. Existing zero-balance cells remain defined and do not
increment cardinality again. Per-order touched-cell tracking assigns annotations
to produced logs; deterministic account/asset/color sorting gives identical
payloads on all replicas. New cells are deduplicated per proposal by the usage
builder. The volume preload contract remains mandatory for correct classification.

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

Consequently, the volume annotations are deliberately **not** given a dedicated usagestore checker pass:

- `NewKeptVolumes` has **no** primary-state consumer: it feeds the rebuildable usagestore and is explicitly excluded from main-store checker comparison as a usage-only, non-hash-bound log annotation.
Corruption of a usagestore counter is therefore a *rebuild*, not an integrity incident: the recovery contract is "drop and replay from the audit chain", and the audit chain itself **is** cryptographically verified (`verifyAuditHashChain`). Serving a derived, rebuildable value through `GetLedgerStats` / `GetTemplateUsage` does not make it authoritative primary-store state. Extending audit-derived tamper coverage to the usagestore counters (which would require threading a new-volume collector through the shared `internal/domain/replay` package, also used by backup restore) is a separately-scoped effort tracked under the historical change — not a prerequisite for this subsystem.

## Metrics

Registered in `misc/devenv/monitoring-dashboards/jsonnet/lib/metrics.libsonnet`:

| Metric | Description |
|--------|-------------|
| `usage.builder.last_indexed_sequence` | Highest audit sequence the builder has committed for this replica. |
| `usage.builder.audit_last_sequence` | Highest audit sequence present in Pebble on this replica. |
| `usage.builder.lag` | Difference between the two (indicator of the eventual-consistency window). |
| `usagestore.level.size` / `memtable.size` / `cache.hits` / `cache.misses` | Pebble-internal metrics for the usagestore instance (parallel to the readindex namespace). |

The three progress gauges are registered through `tailworker.RegisterTailGauges` — the same helper the audit indexer uses — so the naming pattern (`{ns}.last_indexed_sequence`, `{ns}.{source}_last_sequence`, `{ns}.lag`) stays consistent across every tail-worker subsystem.
