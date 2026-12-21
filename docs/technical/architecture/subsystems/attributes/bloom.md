# Bloom Filters

## Overview

A bloom filter sits in front of each attribute cache. Its job is to **short-circuit "key absent" lookups** during preload: when `MayContain(k) == false`, the loader knows the key is *certainly* missing and can skip the Pebble `Get` entirely. When `MayContain(k) == true`, the key *might* be present and the loader proceeds normally — a false-positive costs one Pebble read.

The bloom filter is a **preload-time performance optimisation** that materially reduces the load on Pebble for workloads dominated by writes to fresh accounts (the common case). The system is correct without consulting it, but a filter published as ready must be a superset of the installed attribute store: admission trusts a negative result and skips the Pebble read. Lifecycle transitions therefore keep readiness false whenever completeness is uncertain.

Source: `internal/infra/bloom/bloom.go`.

In RC.7, application Bloom filters are experimental and disabled by default.
Operators opt in per type with a positive `expectedKeys`. See the
[revision and sizing procedure](../../../../ops/deployment-profiles.md#enable-application-bloom-filters-only-with-a-cardinality-plan).

## Per-attribute filters

There are **12 configured filters** for the attribute kinds below. The
[coverage gate](../fsm/coverage-gate.md) additionally includes account
incarnations; that kind does not have a configured Bloom slot:

```
Volume, Metadata, Reference, Ledger, Boundary, Transaction,
SinkConfig, NumscriptVersion, NumscriptContent, LedgerMetadata,
PreparedQuery, Index
```

Adding a new attribute kind requires adding both a coverage-gate entry and a bloom-filter slot (`filterSnapshot.filterForAttrType` dispatch in `bloom.go:244` and the `bloomTypes()` descriptor at `bloom.go:633`). The two pieces were historically forgotten in isolation; landing them together is the convention now (the wire-up of `PreparedQuery` in `bloom.go:237, 488` is the most recent example — added by EN-1321).

## Startup rate validation

Startup validation prevents a direct server rate from reaching the panic-prone filter
constructor. `bootstrap.Config.Validate` checks all twelve enabled types before
Fx constructs `NewFilterSet`: each rate must be finite and strictly in `(0,1)`.
CLI loading first maps a zero rate to `0.01`; `expectedKeys=0` disables the type
and its rate is unused. Invalid enabled rates identify the offending CLI flag.
The operator validates supplied rates with the same probability predicate,
including rejection of `NaN` and infinities; its empty rate retains defaulting,
and an explicit zero remains invalid.

This is a startup boundary on desired configuration. It does not change
replicated configuration, persistence, or FSM apply. Validation examines a fixed
set of twelve descriptors without allocating filters or reading storage. The
server regression exercises command flags through loading and public config
validation, then constructs filters for accepted configurations. The operator
regression covers its existing spec validator independently.

## Structure — blocked filter

Each filter is a **blocked** bloom filter (`internal/infra/bloom/filter.go:72-98`). Memory is laid out as fixed-size 512-bit blocks (one cache-line each), with `k` hash functions chosen via the standard `c · ln(2)` formula against the target false-positive rate.

For each key:

1. Compute two 64-bit hashes (a `double-hash` to avoid running `k` distinct hash functions).
2. Pick a block via `reducerange(h1, numBlocks)` — Lemire's range reduction, faster than modulo.
3. Set `k` bits inside that block via further reductions.

A `MayContain` lookup is the same shape, with atomic loads on the bit words.

`optimize()` (`filter.go:201-252`) computes `nbits` from the target false-positive rate and the expected key count, then derives `nhashes`. Concrete sizing is per-attribute.

## Concurrency model

The filter is **lock-free on read, single-writer on write**:

- **Readers** (preload loaders calling `MayContain`) use `atomic.LoadUint32` on the bit words. Any number of them can run concurrently.
- **Writer** (the FSM `Add` path, `bloom.go:86-91`) uses `atomic.OrUint32` to set bits. The FSM is the single writer by construction — it runs as a single goroutine.
- **Snapshot swap** (replacing one `filterSnapshot` with another after a rebuild) uses `atomic.Pointer[filterSnapshot]` plus a `readyMu` mutex (`bloom.go:292`) to close the TOCTOU window during the swap.

There is no per-block lock. The blocked layout means contention between writers is non-existent (one writer) and contention between a writer and a reader is on a single 512-bit block (a cache line), which atomic ops handle without coordination.

## Lifecycle

### Adds happen on the FSM apply path

When the FSM commits a batch, it calls `AddCanonicalKeys(snap.<kind>, updates.<kind>)` for every attribute kind touched (`bloom.go:488`, called from `machine.go:1527`). The updates were collected by the `WriteSet.Merge` step. `Add` itself is a tight loop of atomic ORs; for batches, `addBatch()` (`bloom.go:96`) amortises the OTel counter increments.

There is **no preload-time `Add`**. `MirrorPreload` writes to the cache and Pebble but does not touch the bloom — the bloom learns about a key only when the FSM has actually committed something for it. This is intentional: preload-time adds would pollute the filter with values that ended up not being written if the proposal was rejected.

### Persistence

Dirty blocks are flushed to Pebble at cache rotations. Each successful
proposal also writes its canonical volume and account-metadata blocks while
Bloom is ready:

- Key layout: `[ZoneClusterPersistent][SubGlobBloom][attrCode][blockIdx 8B BE]`.
- `PersistDirtyBlocks()` (`bloom.go:113-131`) iterates dirty blocks and queues writes into the FSM batch — so the bloom flush is atomic with the rest of the batch's effects.
- A complete projection carries a seal at `[ZoneClusterPersistent][SubGlobBloomProjectionSeal]`, outside the block namespace so an older binary can still read the blocks after rollback. The seal records the durable applied Raft index. The first rotation after a full attribute scan replaces the old Bloom namespace and writes the seal in the same batch. Further rotations in that prepared batch flush only dirty blocks for the same rebuild epoch. A separate prepared batch repeats the complete replacement until an earlier replacement commits, because its commit may still be pending. Every later ready applied batch advances the seal alongside `LastAppliedIndex`; each proposal has already staged its touched volume and account-metadata blocks, and rotations still flush all dirty blocks. A committed Bloom configuration change deletes both the blocks and the seal.
- On boot, blocks with a seal matching the durable applied index are restored synchronously and merged via OR. Missing or stale seals require a full attribute scan. This catches writes by an older binary with Bloom locally disabled after a rollback: it advances `LastAppliedIndex` but cannot advance the seal.

### Boot path — populate from the attribute store

The active filter set is constructed from the persisted, Raft-committed
`ClusterConfig`, never the node's CLI Bloom settings. An empty configuration
still creates a lifecycle handle with no enabled filters, so a later committed
update can enable Bloom without restarting. Recovery (including follower
checkpoint installation) rebuilds that handle from `LastClusterConfig` before
cache restore or WAL replay. A committed change purges old Bloom blocks and
publishes a not-ready snapshot before a full population; admission then reads
Pebble until the rebuild completes. Local Bloom settings are only desired
values used by the leader's cluster-config reconciler.

`PopulateFromStore()` (`bloom.go:536`) scans the attribute zones at boot and re-adds every key to the relevant filter. This handles these cases:

1. The node has never run before (no persisted bloom rows).
2. A snapshot was installed — the bloom rows from the donor node may not match this node's view.
3. Persisted rows exist for a known attribute type disabled by the committed configuration, so the enabled filters require a full rescan.
4. Persisted blocks lack the completeness seal, or the seal trails the durable applied index. Older nodes could continue writing attributes with Bloom locally disabled and leave those blocks stale while committed configuration remained enabled.

The populate runs **asynchronously** after boot (`StartAsyncBloomPopulate` in `cache_snapshotter.go`). Until it completes, the bloom is in a "not-ready" state and the plan builder ignores it — meaning preload behaves as if the bloom didn't exist and every cache miss reaches Pebble. `SetReadyIfEpoch()` (`bloom.go`) closes the window via an epoch number, preventing a stale rebuild from publishing over a fresh one.

### Follower checkpoint synchronization

Follower synchronization pauses Bloom background work before replacing Pebble so no iterator survives the close/reopen boundary. If it interrupts a not-ready population, the request is kept pending so an early sync failure can resume it against the unchanged store. Once replacement succeeds, `RestoreFromStore()` publishes the current filter snapshot as not-ready before its first fallible restore step: the incoming checkpoint may contain keys the follower's previous ready filter never observed. A fetch failure leaves an already-ready filter for the untouched store unchanged.

`RestoreFromStore()` then chooses one of two paths while the snapshotter is paused:

- persisted compatible, sealed blocks are restored synchronously and canonical cache slots are replayed before readiness is republished; volume and account-metadata slots use birth-scoped IDs and are excluded from this replay;
- missing blocks, unsealed or stale legacy blocks, or configuration drift request a full population. The request is recorded without retaining a Pebble reader on `CacheSnapshotter`.

`Synchronizer` always resumes through `Recovery`, including on error paths. On success, `Recovery` supplies its reader and starts any deferred full population. Until that scan completes, readiness stays false and admission falls back to Pebble, preventing a ready-but-stale follower filter from producing false negatives.

### Cache rotation interaction

The attribute cache rotates Gen0 → Gen1 → discard at every `--cache-rotation-threshold` Raft indices. The bloom must stay coherent across the rotation because the cache-prediction primitive depends on it.

The mechanism:

1. **Before commit**: `PersistDirtyBlocks()` runs at rotations in the same batch as the FSM writes. Each successful proposal additionally calls `PersistAccountBlocks()` for its canonical volume and account-metadata keys while ready. Each volume or account-metadata addition is persisted before its batch commits; other cache slots retain canonical replay coverage. After a legacy scan, the first rotation writes all nonzero blocks and the seal together. Later rotations within that batch write only newly dirty blocks; a second prepared batch still writes the full projection until the first commits. While the sealed filter stays ready, each applied batch advances the seal with its durable Raft index.
2. **Before publishing readiness**: `replayBloomFromCache()` walks Gen0 + Gen1 for cache slots whose IDs remain canonical. It excludes volumes and account metadata: their cache IDs bind the incarnation birth and cannot reconstruct canonical Bloom hashes. Their canonical blocks commit with their proposal, so a sealed restart needs no full attribute scan.

The "bloom must follow rotations strictly" rule appears in [CLAUDE.md invariant #5](../../../../../AGENTS.md): never delete cache entries outside of rotations. Adding a one-off `Remove` operation to the bloom would break the prediction primitive (false negatives are not recoverable in a standard bloom).

The FSM adds canonical membership in memory while applying proposals, then
stages the volume and account-metadata blocks selected by that proposal. It
stages the applied-index seal at the end of the ready Pebble batch. Commit makes
the attribute rows, blocks, and seal durable together. A preparation or commit
failure remains fatal: memory may be ahead, but no newer durable seal certifies
uncommitted blocks. A rebuild epoch is acknowledged only after commit. The
additional persistence visits only the proposal's canonical volume and metadata
keys, deduplicating their selected blocks (64 bytes each) per proposal. It
neither scans nor clears the capacity-sized dirty bitmap, which remains owned
by rotation persistence. No storage read enters apply.

### Rebuilds while writes await commit

An attribute scan cannot see writes still staged in a prepared batch. Replacing
filters must therefore preserve canonical volume and account-metadata membership
from every uncommitted proposal, including preceding pipelined batches. Cache
replay cannot recover those canonical hashes from birth-scoped cache IDs.

The FSM Machine owns the pending-write queue and retains owned copies of those
two kinds of hashes, indexed by proposal Raft index, before adding membership.
The FSM supplies the retained hashes to Rebuild, which seeds the replacement
filters under the readiness mutex before publishing their not-ready snapshot.
The subsequent store scan covers committed rows. Only after a successful Pebble
commit does the committer retire hashes through that batch's
last applied index. Retirement and the rebuild handoff use the same FSM-owned
mutex: either the replacement receives a pending key, or the key is already
visible to its scan. Hashes are retained even for disabled types so a later enable can include pending
writes. Preparation and commit failures remain fatal; retained memory is not a
rollback mechanism, and no new projection seal is acknowledged on failure.

Retention and copying are proportional to canonical account keys in outstanding
proposals, independent of stored account count and filter capacity. Commit
retirement visits only completed proposals; rebuild replays outstanding keys
once per configuration change. Ordinary adds retain their existing key-sized
work, with one short FSM mutex acquisition per proposal. FilterSet retains no
pending writes or Raft indexes and receives seeds only for the rebuild call.
A configuration rebuild holds the FSM mutex for this queue through replacement
allocation, seeding and publication; commit retirement may wait for that work.
No extra Pebble reads, writes, proposal bytes, or WAL fields are introduced.
The existing complete replacement and seal persist the rebuilt filter at a
subsequent rotation; recovery uses the existing sealed restore or full scan.

## Metrics

All four counters are OTel `Int64Counter`s registered in `bloom.go:641-659`, each labelled with `type=<attribute kind>` via `withAttr()` (`bloom.go:716`):

| Counter | When it increments | Operator signal |
|---------|--------------------|-----------------|
| `bloom.lookups` | Every `MayContain` call. | Total work the bloom is doing. |
| `bloom.negatives` | `MayContain` returned `false`. | Pebble reads the bloom saved. |
| `bloom.adds` | A key was inserted via `Add`. | Growth rate per attribute kind. |
| `bloom.false_positives` | `MayContain` said `true` but the loader's Pebble `Get` returned `NotFound`. | Filter saturation indicator — a rising rate means more keys than the filter was sized for. |

A rising `false_positives / lookups` ratio (above ~1%) is the usual operator trigger to bump filter sizing.

## What the bloom does not do

- **It is not a tombstone source.** For a ready, complete filter, `MayContain == false` proves the key is absent
  from the installed attribute store. It does not prove a key has never existed: a
  full rebuild scans current rows and may forget keys deleted before the scan. It cannot represent "key was deleted" because the filter doesn't support deletion.
- **It does not gate the FSM.** The coverage gate (`Scope.GetX`) is the structural apply-time guarantee, while the bloom only optimises the preload-time loader. This does not make Bloom readiness optional: publishing an incomplete filter as ready can suppress a required Pebble preload and produce an incorrect business result. A not-ready filter is always safe because admission ignores it.
- **It is not consulted on the apply path.** The FSM holds a `*dal.WriteSession` with no read methods — see [invariant #3](../../../../../AGENTS.md). Bloom is preload-only.
