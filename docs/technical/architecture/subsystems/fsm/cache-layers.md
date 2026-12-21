# FSM Cache Layering

**Status:** Implemented
**Scope:** the FSM-side read/write path during apply — how the `Scope` facade (interface), the gate decorator, the `WriteSet` engine, `Plan`, `KeyStore`, and `AttributeCache` compose, and which paths are allowed to mutate the cache
**Non-goals:** admission-side Preload building, Pebble layout, snapshot/restore (covered in [deterministic-fsm.md](deterministic-fsm.md) and [storage.md](../storage/storage.md))

## Why this exists

The FSM apply path holds two hard invariants:

1. **No Pebble reads on the hot path.** Every read during apply must come from the in-memory cache or from the proposal payload itself. This is compiler-enforced: the FSM only holds `*dal.WriteSession`, a type that exposes no `Get`/`NewIter`.
2. **Reads are scoped by what the proposer declared.** A read of a key the proposer never declared surfaces as `*ErrCoverageMiss`, propagated to the order handler as a normal error and returned as an uncommitted `BusinessError` on `ApplyResult`, without an audit entry or frozen idempotency result. The cache stays in lockstep with Pebble because the `gatedScope` decorator refuses to forward the read before any mutation lands.

These invariants are upheld by a layered stack between the order processor and the in-memory cache.

## Read path

```mermaid
flowchart TD
  Handler[Order or technical-update handler] --> Scope[processing.Scope]
  Scope --> Gate[gatedScope accessors: Get and Delete coverage checks]
  Gate --> Overlay[WriteSet / DerivedKeyStore overlay]
  Overlay --> KeyStore[KeyStore: collision tags and tombstones]
  KeyStore --> Cache[AttributeCache: Gen0 then Gen1]
```

The scope exposes typed accessors such as `Ledgers()` and `Volumes()`.
`gatedAccessor.Get` and `Delete` check declared coverage before delegating;
`Put` stages an overlay mutation without requiring a preload of the new key.
Business volume mutations use the separate `VolumeWriter.PutVolume` operation,
which can return coverage/read errors while capturing candidate before/after
state. Successful order finalization consumes those captures; it alone decides
closure. Skippable orders defer this operation until their staged volumes flush
on success.
The parent `WriteSet` supplies the raw accessors. See
[`accessor.go`](../../../../../internal/infra/state/accessor.go) and
[`scope.go`](../../../../../internal/infra/state/scope.go).

## Account lifecycle ownership

`accountLifecycle` composes with `WriteSet` over the same proposal-local
`DerivedRegistry`. It owns account persistence classification, incarnation
creation and closure, first usage, transient validation, and lifecycle log
annotations. Successful order completion passes explicit `AccountEffects` to
this component through the original covered scope; skipped orders contribute
no effects. Live apply and audit replay use the same component.

Within the lifecycle component, `accountOrder` stages one selected account's
successful order through its original covered scope. Pure cell and incarnation
transition functions decide row disposition, counts, and closure without reading
or mutating the overlay. The staging adapter retains coverage checks and cache
identity resolution, applies cell removals, updates incarnation counts, records
logical/persisted accounting effects, clears closed-lifetime metadata, and then
annotates the closing log in that order. These transitions borrow immutable
values and add no per-cell snapshots or retained-state scans. Ordinary accounts
keep the proposal-boundary path. Admission prediction and independent
verification retain their own state and arithmetic policies; only conservative
pattern selection utilities are shared across processing, admission, and replay.

At merge, the component resolves logical accounting transitions separately
from final stored rows and supplies account range deletions and cache updates.
This preserves accounting evidence from closed lifetimes even when only a later
incarnation survives. `WriteSet` consumes these resolved effects without
branching on account persistence modes. It alone publishes shared-cache changes
and stages Pebble writes, with account range deletions before surviving rows.
The component has no `Machine` or storage handle; proposal rejection and fatal
merge/commit failure behavior remain as described below.

## WriteSet merge phases

`WriteSet.Merge` coordinates one proposal through ordered, private phases. `drainDerived` first merges the derived stores into a local `mergeDrained` snapshot and partitions volumes using the ledger types resolved by the gated validation pass. The overlay merge may already mutate the in-memory cache; a later validation failure is fatal to the applier, which discards the uncommitted Pebble batch rather than retrying with that cache.

Successful order finalization closes and reopens EPHEMERAL incarnations in the proposal overlay before the next order. Only addresses matching current or proposed EPHEMERAL patterns use that path; earlier NORMAL writes to conversion candidates are included under their own coverage. Ordinary NORMAL and TRANSIENT accounts retain proposal-boundary finalization and proposal-minimum birth sequences. The shared cache remains untouched until Merge. Account range tombstones precede surviving writes so later incarnations survive old-state cleanup.

`prepareMerge` checks the full double-entry invariant, checks the persisted partition in sentinel mode, records final surviving updates for post-commit verification using ordinary final updates plus ephemeral transition journals, updates the in-memory reversion bitset, and annotates newly created logs by their original order slot. A replay reference consumes its slot but produces no new log. `flushAttributes` writes kept, purged, and transient volume cache state before the other attribute sub-prefixes; `flushPerLedger` writes reversions and mirror state; `AppendLogs` writes history; then idempotency and `flushGlobal` write their zones. `finalizeMerge` performs deleted-ledger cleanup and updates FSM counters.

The helper boundaries preserve the existing order of cache mutations and Pebble writes. The `mergeDrained` slices stay private to this call. The existing `WriteSet` accounting slices are populated before commit for the applier’s later checks, with the same fatal-error semantics as before. The exact zone and sub-prefix order is documented beside `WriteSet.Merge` in `internal/infra/state/write_set.go`.

## TechnicalUpdate envelope (per-update coverage on tech-side writes)

Execution batches carry `TechnicalUpdate` messages, each with its own
`coverage_bits`. Current variants cover mirror sync, event-sink progress,
idempotency eviction, cluster configuration, backup lifecycle, audit-key
initialization, and drain marker/release. Metadata conversion and index-ready
updates are not current variants. Use
[the schema](../../../../../misc/proto/raft_cmd.proto) for exact tags.
The FSM builds a scope narrowed to each update's bits before dispatch.

Two consequences fall out of the envelope:

1. **Per-update isolation, like orders.** A `MirrorSyncUpdate` on ledger `A` whose bits flag only `A` cannot read `Ledgers[B]` even if `B` is declared elsewhere in the same proposal's `ExecutionPlan`. The proposal-wide loophole the old asymmetry left open is structurally gone — proposers must declare what each update reads.

2. **Uniform shape for non-reading payloads.** `EventsSinkUpdate`, `IdempotencyEviction`, `ClusterConfig` ship with empty `coverage_bits` because their handlers consult no cache state; the scope they get back has every slot empty, so any cache read would miss — and these handlers consult no cache state, so the gate is never invoked. No special-case branch in the loop.

Coverage bits for technical updates are computed by the runner's per-`WriteOperation` `bitsForNeeds` (same lifecycle hook as for orders) — the `ExecutionPlan` is finalized only after `Build`, and may be swapped on rebuild, so bit positions are re-resolved at marshal time.

### Layer-by-layer

- **`processing.Scope`** (`internal/domain/processing/store.go`). The handler-facing interface. Defined in the domain package so handlers (both order processors in `processing/` and technical-update handlers in `state/`) depend only on a domain contract — never on the concrete engine.
- **`state.gatedScope`** (`internal/infra/state/scope.go`). The decorator that adds the coverage gate. One instance per proposal, reused across `NewScope` calls (the FSM apply path is strictly sequential). It embeds `*WriteSet` so non-accessor methods forward to the inner engine, while its typed accessors gate both `Get` and `Delete`. The gate uses `coverageSlotIndex[kind]` + a linear scan over the slot's `[]U128`; on a miss they log, increment the OTel counter and return `*ErrCoverageMiss`. The decorator owns *only* the gate concern — no overlay logic, no Merge.
- **`processing.ScopeFactory`** is implemented directly by `gatedScope`: each `NewScope(bits)` truncates the slots and re-applies the selected plans, returning the same `*gatedScope` instance. `NewProposalScope()` is the separate entry point used by `ValidateTransientVolumes` to admit every declared plan. Both return `*domain.ErrInvalidExecutionPlan` when the bits flag positions past the plans slice, when a plan declares an unknown attr_code, or when an AttributeID is missing / not 16 bytes / has no intent — surfaced as a business rejection in `applyProposal` (`planInvariantDescribable`), no cache mutation lands.
- **`state.WriteSet`** (`internal/infra/state/write_set.go`). The engine — the inner that `gatedScope` wraps. Raw overlay/merge: read methods read directly from `Derived` with no inline coverage check; write methods queue in `Derived` for the eventual `Merge()`.
- **`DerivedKeyStore[K,T]`** (`internal/infra/attributes/key_store.go`). The in-batch overlay used by every handler. Reads check `deletions` first (`ErrNotFound` for an in-batch delete), then `values` (in-batch Put), then fall through to the parent `KeyStore`. This is what lets handler *N* read a value that handler *N-1* wrote within the same proposal. Coverage is gated upstream by `gatedScope`, so the overlay never serves a value the reader didn't declare.
- **`KeyStore[K,T]`** (`internal/infra/attributes/key_store.go`). Wraps a `kv.KV[U128, Entry[T]]`. The `Entry.Tag` field carries the xxh3 collision tag; `Entry.Deleted` carries the tombstone bit. For the FSM hot path, the underlying KV *is* the AttributeCache's gen0+gen1, so a KeyStore read is a cache read.
- **`AttributeCache[T]`** (`internal/infra/cache/cache.go`). The terminal layer. Two `ShardedMap[U128, Entry[T]]` instances, Gen0 and Gen1. `Get` checks Gen0 first, falls back to Gen1. Rotation is driven by Raft index thresholds — see [deterministic-fsm.md](deterministic-fsm.md).

A read at the handler level therefore travels: `Scope` (gate) → overlay → underlying KeyStore → cache, with **no Pebble Get** anywhere on the path.

## Ledger configuration ownership

`Context.LedgerInfo` is an immutable `LedgerInfoReader`. Read-only apply
handlers and mirror ingest use the scoped reader without calling `Mutate()`
or writing the unchanged configuration back. `processApply` assigns the
reader for every order, including nil on a missing ledger, so a prior order's
configuration cannot leak into the next order.

Configuration-changing handlers use `loadLedger`, which acquires one owned
deep clone through `Mutate()`. They modify and `Put` that same clone without
an additional `CloneVT()`. The scoped overlay makes the update visible to
later orders in the batch. Account-type changes also invalidate the compiled
type cache: `CompiledType.Original` is a read-only view of the configuration,
not an independently owned message. Generated oneof views preserve this ownership
boundary through typed reader getters and `Which<Group>()` discriminators,
including nested configuration constraints; they never return the mutable
protobuf arm wrapper. See [read-only protobuf views](../../../contributing/protobuf.md#read-only-protobuf-views)
for nil/presence semantics and allocation costs.

Mirror bypasses application admission, but still declares `SubAttrLedger`
for ingest and standalone `MirrorSync` and uses the shared `Builder.Build/Run`
preload pipeline. When a Gen1-only ledger would be evicted by the predicted
rotation, `CheckCache` reports a miss, the builder loads a seed from Pebble,
and `Machine.Preload` restores it before processing. Rewriting unchanged
`LedgerInfo` on each mirror order is therefore unnecessary for correctness;
it would add a clone and a persisted write merely to keep the cache warm.

## Write paths

The cache and Pebble are mutated by two paths during apply, both honoring the same alignment guarantee — `AttributeCache.Gen0` is updated in-memory; Pebble 0x01 and 0x02 rows are batched and persisted at `batch.Commit()`:

```
 Preload phase                Commit phase
 (before processing)          (after all handlers — tech + orders)
 ┌──────────────────────┐    ┌──────────────────────────────────────────┐
 │ CacheSnapshotter     │    │ WriteSet.Merge                           │
 │ • MirrorPreload      │    │ • derived.Merge() → writer.Put →         │
 │   (seed entries only)│    │   KeyStore.Put → Gen0 (immediate)        │
 │   raw→Gen0+Gen1      │    │ • mergeSimpleWithCache → batch 0x01+0x02 │
 │ Coverage-only entries│    │ • KeyStore.Tombstone → Gen0 Put          │
 │ are skipped: Get     │    │   (overwrites Gen0 with a tombstone;     │
 │ falls back Gen0→Gen1 │    │    a Gen1 live row remains shadowed) →   │
 │ and Tombstone writes │    │    writeCacheTombstone → 0x02 gen0Byte   │
 │ a Gen0 tombstone.    │    │ • SaveLedger / signing writes / …         │
 │                      │    │                                          │
 │                      │    │ One Merge drains BOTH tech-update writes │
 │                      │    │ AND order writes — single atomic batch.  │
 └──────────┬───────────┘    └──────────┬───────────────────────────────┘
            │                           │
            ▼                           ▼
        AttributeCache (Gen0 / Gen1)  ◄────── shared ──────► Pebble (write-only
                                                              via WriteSession)
                       0x02 mirror is the restart-restore source for the cache
                       — see CacheSnapshotter.RestoreFromStore.
```

Pebble is reachable only through `*dal.WriteSession`, a write-only handle. The hot path holds nothing else. Within the FSM lifecycle, Pebble reads belong to recovery paths (`state.Recovery`, `state.Synchronizer`) — see [deterministic-fsm.md](deterministic-fsm.md).

## Why this layering matters

Each layer enforces exactly one invariant that the layer above doesn't have to think about:

| Layer | Invariant it enforces |
|-------|----------------------|
| `processing.Scope` (interface) | Single handler-facing API. Hides the engine — a handler can call only what the interface exposes, never reach into `Derived`/`view` directly. |
| `state.gatedScope` (decorator) | Coverage enforcement. `CheckCoverage(kind, canonical)` runs once at the top of every cache-attribute read, against a dense `coverageSlots` array selected by the `coverageSlotIndex` sub-attribute-byte lookup; an undeclared read returns `*ErrCoverageMiss`. The engine below stays ignorant of the gate. |
| `state.WriteSet` (engine) | One proposal = one read/write context. Overlay/Merge mechanics, counters. No gate logic — pure engine. |
| `DerivedKeyStore` | Same-batch read-your-own-writes. Handler *N* sees what handler *N-1* wrote without going through the view. |
| `KeyStore` | Collision safety + tombstone visibility. `Entry.Tag` distinguishes U128 collisions; `Entry.Deleted` propagates deletes. |
| `AttributeCache` | Generation isolation. Gen0 = current epoch, Gen1 = previous epoch retained for in-flight proposals. |

If you find yourself wanting to bypass a layer (e.g. read from Pebble inside a handler, or skip Scope "just for this one read"), the answer is always to declare the key in the ExecutionPlan upstream and let the existing layering carry the read. The layers are not optional — every one of them is load-bearing for at least one safety property.

## Related

- [deterministic-fsm.md](deterministic-fsm.md) — generation rotation, Preload building (admission side), AttributeLoader concurrency
- [admission-cache-horizon.md](../admission/admission-cache-horizon.md) — admission-side rejection when ≥ 2 generations are predicted between propose and apply
- [attributes.md](../attributes/attributes.md) — Pebble layout (0x01 attribute zone, 0x02 cache mirror)
- [attribute-key-hashing.md](../attributes/key-hashing.md) — U128 derivation and collision tag scheme
