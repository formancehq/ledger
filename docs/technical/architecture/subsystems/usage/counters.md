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
| `0x05` | `CounterEphemeralEvicted` | Per-cell purges plus complete-account range purges | `+len(EphemeralVolumes) + len(PurgedVolumes) + remaining cells of closed accounts`, with duplicate annotations collapsed until an opposite cell transition or account closure |
| `0x06` | `CounterTransientUsed` | `len(AppliedProposal.TransientVolumes[ledger].Volumes)` — batch-level, keyed by audit sequence | `+len(TransientVolumes[ledger])` per proposal |
| `0x07` | `CounterVolume` | `NewKeptVolumes` minus `PurgedVolumes`, deduplicated between cell transitions, minus remaining cells of closed accounts | net change in live volume-key cardinality |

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

Six of the seven counters plus template usage need FSM-side annotations on the log or the audit chain. Two categories:

- **From orders and their produced logs** (posting, revert, numscript-exec, reference, template usage): the order supplies intent such as library references; the produced log supplies resolved postings, success/skip classification, and fallback dates. Scripted posting counts cannot be derived from raw orders alone.
- **Volume annotations on the log** (ephemeral evicted, volume count): the FSM stages three DISJOINT per-log lists at each ephemeral order boundary; ordinary proposal-final annotations are injected during `WriteSet.Merge`.

### `LedgerLog` volume annotations

`misc/proto/common.proto` — three disjoint fields on `LedgerLog`:

```protobuf
message LedgerLog {
  LedgerLogPayload data       = 1;
  Timestamp        date       = 2;
  fixed64          id         = 3;
  repeated TouchedVolume purged_volumes    = 4;  // DRAINING only
  repeated TouchedVolume new_kept_volumes  = 5;  // new + retained at boundary
  repeated TouchedVolume ephemeral_volumes = 6;  // new + purged same log
  repeated string purged_accounts = 7;           // complete account closure
}
```

The three sets classify cells into DISJOINT categories at their lifecycle
boundary: after each successful EPHEMERAL order, or at proposal finalization
for the ordinary merge path. A later order can produce a new transition for
the same cell.

| Category | Prior value | State after transition | Field |
|----------|-------------|-------------------|-------|
| Draining | defined in the current lifetime | evicted (zero balance) | `purged_volumes` |
| New + kept | undefined/tombstoned | persisted | `new_kept_volumes` |
| Pure ephemeral | undefined/tombstoned | evicted (zero balance) | `ephemeral_volumes` |
| Normal update | defined, including `{0, 0}` | still persisted (updated value) | (none — no annotation needed) |
| Transient | any | never persisted | (none — carried on `AppliedProposal.TransientVolumes` at batch level) |

### Complete account closure

A NORMAL account can retain zero-balance cells across assets and colors. After
an account-type change, a later metadata-only write can convert and close it as
EPHEMERAL without touching those cells. Per-cell annotations cannot enumerate
this range deletion without expanding proposal coverage or scanning storage.

The FSM emits `purged_accounts` on the successful order that closes an
EPHEMERAL account. Final-chart fallback closures remain on the proposal's final
fresh apply log. The usagebuilder maintains a persisted cell count per
`(ledger, account)` from `new_kept_volumes` (+1) and `purged_volumes` (−1).
Pure ephemeral cells contribute no persisted count and count as eviction
events once per distinct cell in each order log, including repeated zero-amount
orders while another asset keeps the account open.

The builder folds each log's cell annotations first, then resolves each closed
account's remaining count from its usage-store baseline plus batch-local
changes. It subtracts that count from VolumeCount, adds it to
EphemeralEvictedCount, and clears the account count before the next order.
Individually purged cells have already been deducted, so closure cannot count
them twice. A later order in the same proposal may recreate the address; its
annotations use fresh deduplication sets and its projected count starts at zero.
Repeated new-kept and purged annotations within one lifetime remain
deduplicated for compatibility with proposal-final logs. An opposite new-kept/purged cell transition permits
that cell's next transition even when another asset keeps the account open.
TRANSIENT usage remains proposal-wide, and never-closed NORMAL and TRANSIENT
addresses retain the existing proposal deduplication path. Ledger deletion
clears its account counts and accumulated changes before any same-name recreation.
The builder never consults current primary account state to derive this count:
that state may be ahead of the replay cursor, deleted, or from a newer lifetime.

Per-account counts are rebuildable peer-store state. They commit atomically with
ledger counters, templates and the progress cursor; the existing WAL-less flush
watermark makes all of them durable together. An unsuccessful processing batch
publishes none of its changes. Checkpoints retain the source logs and audit
history, while the separate usage store is rebuilt as described in
[the pipeline contract](usagebuilder.md#snapshot--restore).

The operational tradeoff is one projected row per account with persisted cells,
with zero counts deleted. A usage batch performs O(distinct modified accounts)
account-row writes and uses O(distinct modified accounts) accumulator space,
in addition to existing per-cell deduplication. Closure performs a point lookup
and arithmetic per account, with no asset/color enumeration or primary scan.
The existing audit batch size and proposal account cardinality bound work;
there is no new log field or Raft payload cost. Functional regression tests must
cover duplicate annotations, untouched colors/assets, closure/refund across
batch boundaries and full rebuild. Cost-shape tests and representative
benchmarks should distinguish changed-account cardinality from cells per account.
`TestAccountVolumeCountsCostShape` exercises one account with 1 and 1,000 cells.
`BenchmarkAccountVolumeCountsFold` measures creation and closure commits for
100 and 1,000 accounts with four cells each. On an Apple M5 Pro, 100 iterations
measured about 409 µs and 6.21 ms per creation/closure pair respectively;
these figures exclude store setup and flushes. Reproduce through the pinned
validation environment:

```bash
bash scripts/agent-validation-env --ephemeral nix develop --command \
  go test ./internal/application/usagebuilder \
  -run '^TestAccountVolumeCountsCostShape$' \
  -bench '^BenchmarkAccountVolumeCountsFold$' -benchtime=100x
```


### Why disjoint (and not overlapping)

An earlier encoding included ephemeral tuples in BOTH `purged_volumes` (as "evicted") and `new_volumes` (as "newly created"). Every ephemeral (account, asset, color) tuple paid its wire cost twice. On workloads with high ephemeral throughput (payout fan-out, escrow pass-throughs — 100+ ephemeral accounts per transaction is normal), the doubling adds a few MB/s of WAL / audit-chain growth for no functional benefit — the ephemeral net delta on `VolumeCount` is +0.

The disjoint encoding pays exactly `len(ephemeral)` per log instead of `2 × len(ephemeral)`. The three lists are still complete: consumers that need "everything evicted from Pebble" take the union (see [indexer consumer](#indexer-consumer)); the volume-count formula becomes clean subtraction (`new_kept − purged`) with ephemeral contributing zero.

### FSM emission

For ordinary proposal-final annotations, `internal/infra/state/write_set.go`
computes the three sets during `Merge`. EPHEMERAL order transitions are staged
separately by `internal/infra/state/ephemeral_orders.go`, using each order's
prior and resulting cells; the usage fold consumes them in log order.
The proposal-final path is:

1. `partitionVolumes(volumeUpdates)` (existing) yields `partResult.{kept, purged, transient}`.
2. `splitPurged(partResult.purged)` (new, in `write_set_new_volumes.go`) partitions `purged` further into:
   - **ephemeral**: `!Old.IsDefined()` — the key had no prior persisted state, was touched, immediately purged.
   - **draining**: `Old.IsDefined()` — it had a prior persisted value, reached zero balance, and was evicted.
3. `makeNewKeptKeySet(partResult.kept)` (new) yields the subset of `kept` where `!Old.IsDefined()` — the same defined-versus-tombstoned distinction — i.e. new persistent volumes.
4. `buildTouchedByLog(volumes.Slots(), setX)` (new, generalised from the previous `buildPurgedByLog`) intersects the per-order touched-volume tracking with each of the three sets to produce the per-log annotation lists. Deduplication + deterministic sort by (account, asset, color) keeps the log payload byte-identical across nodes.

The three lists are injected into each `LedgerLog` inside the same `createdLogs` build loop that also injects `purged_volumes`. Note the audit hash chain does **not** cover `LedgerLog` content — it binds the audit header plus each item's order index, log sequence, and serialized order (see [Checker consumer](#checker-consumer) for what this means for tamper detection of the derived counters).

### The preload contract this depends on

The classification "new vs existing" is decided by the preloaded prior value at merge time. `Update.Old.IsDefined()` distinguishes a persisted row, including a legitimate `{0, 0}` row, from a fresh or deliberately purged cell. Purge/transient paths retain a cache tombstone rather than a live zero value: admission still sees a cache hit, while FSM reads normalize the tombstone to `ErrNotFound` and `readVolumeOrZero` synthesizes the zero balance. This distinction survives account-type changes and cache snapshot/restore without adding a parallel persistence signal. It is safe **because volume and ledger-type preloads are structurally required by the FSM**; the contract is documented as invariants #6 and #9 in AGENTS.md.

The comparable metadata preload was removed opportunistically once the indexer no longer needed it — the corresponding `MetadataCount` counter had to be dropped (see the EN-1420 commit) because `Old.IsDefined()` no longer distinguished "new key" from "overwrite" on the metadata merge. The volume analog holds because the FSM cannot function without those old values.

## Usagestore Layout

```
[template_prefix][ledger 64B][template_name]   → TemplateUsage proto
[counter_prefix][ledger 64B][counter_id 1B]    → uint64 BE
[0x03][ledger 64B][account]                    → uint64 BE (nonzero cell count)
[0xFE][0x01]                                    → progress cursor (uint64 BE, last consumed audit sequence)
[0xFE][0x02]                                    → projection version (one byte, currently 1)
```

Full keyspace conventions in `internal/storage/usagestore/keys.go`. The `[ledger 64B]` block is zero-padded fixed-width (`dal.LedgerNameFixedSize`) so the comparer can extract a per-ledger prefix for bloom-filter scoping — same technique as the readstore.

## Consumers

### API — `GetLedgerStats` reader

`internal/application/ctrl/controller_default.go` — opens a single `usagestore.Snapshot` and routes all seven counter Gets through it. See [usagebuilder.md § Snapshot on the reader side](usagebuilder.md#snapshot-on-the-reader-side).

### API — template usage endpoint

`internal/adapter/http/handlers_get_numscript_usage.go` → `ctrl.Controller.GetTemplateUsage` → `usagestore.GetTemplateUsage`. Single point-read against the live store (no snapshot needed for a single-value query).

### Indexer consumer

`internal/application/indexbuilder/applied_proposal_sync.go`'s `extractPurgedVolumes` returns the UNION of `LedgerLog.PurgedVolumes ∪ LedgerLog.EphemeralVolumes` because both categories share the same downstream treatment (Pebble entry gone → update current asset membership while preserving historical transaction mappings). The protowire fast path (`protowire_postings.go`) parses field 6 alongside field 4 and exposes `GetEphemeralVolumes` on `parsedLog`.

### Checker consumer

`compareExclusionProjections` (`internal/application/check/checker.go`) accumulates `PurgedVolumes` and `EphemeralVolumes` from every log into the stored projection set, then compares against the exclusion set derived by replaying the audit chain (`AppliedProposal.TransientVolumes` union). Both eviction lists have identical semantics for the checker — the split is a pure log-payload compaction, not an invariant change. This pass verifies the exclusion projection *in the primary store* — the set the indexbuilder consumes.

### Why the usagestore counters are not a checker target (design decision, not a gap)

The checker (invariant #8) verifies projections persisted **in the primary Pebble store** — the store it operates on: `Volume`, `Metadata`, `Transaction`, `Reference`, `Boundary`, idempotency outcomes, the index registry, and the exclusion projection above. The usagestore is a **distinct, peer secondary Pebble instance** (`<data-dir>/usage/`) holding a *derived cache* of counters, rebuilt from the permanent audit chain by the boot/tick fold. The fold resumes from the last explicitly flushed cursor; an empty or wiped store replays from audit sequence 0. If a primary restore leaves the usage cursor ahead of the new audit head, the builder automatically performs a durably flushed `usagestore.Reset()` before replaying from zero. Its authoritativeness is explicitly bounded by "eventually consistent with the FSM".

Consequently, the three volume-annotation categories are deliberately **not** given a dedicated usagestore checker pass:

- `NewKeptVolumes` has **no** primary-state consumer: it feeds the rebuildable usagestore and is explicitly excluded from main-store checker comparison as a usage-only, non-hash-bound log annotation. Per-account usage counts likewise remain outside the primary checker; `PurgedAccounts` and primary incarnation state retain their audit-derived verification.
- The primary-store-relevant signal, the exclusion set `PurgedVolumes ∪ EphemeralVolumes` consumed by the indexbuilder, **is** already verified by `compareExclusionProjections` above. The indexbuilder consumes the union and is indifferent to the Purged-vs-Ephemeral split, so the union is the correct verification granularity for the primary store.

Corruption of a usagestore counter is therefore a *rebuild*, not an integrity incident: the recovery contract is "drop and replay from the audit chain", and the audit chain itself **is** cryptographically verified (`verifyAuditHashChain`). Serving a derived, rebuildable value through `GetLedgerStats` / `GetTemplateUsage` does not make it authoritative primary-store state. Extending audit-derived tamper coverage to the usagestore counters (which would require threading a new-volume collector through the shared `internal/domain/replay` package, also used by backup restore) is a separately-scoped effort tracked under EN-1422 — not a prerequisite for this subsystem.

## Metrics

Registered in `misc/devenv/monitoring-dashboards/jsonnet/lib/metrics.libsonnet`:

| Metric | Description |
|--------|-------------|
| `usage.builder.last_indexed_sequence` | Highest audit sequence the builder has committed for this replica. |
| `usage.builder.audit_last_sequence` | Highest audit sequence present in Pebble on this replica. |
| `usage.builder.lag` | Difference between the two (indicator of the eventual-consistency window). |
| `usagestore.level.size` / `memtable.size` / `cache.hits` / `cache.misses` | Pebble-internal metrics for the usagestore instance (parallel to the readindex namespace). |

The three progress gauges are registered through `tailworker.RegisterTailGauges` — the same helper the audit indexer uses — so the naming pattern (`{ns}.last_indexed_sequence`, `{ns}.{source}_last_sequence`, `{ns}.lag`) stays consistent across every tail-worker subsystem.
