# Deterministic FSM cache and preload

**Status:** Implemented
**Scope:** Raft FSM apply determinism, cache strategy, admission + Preload, AttributeLoader for concurrent loads, storage layout, snapshots, backpressure
**Non-goals:** consensus algorithm changes, networking, client API semantics beyond admission/preload requirements

---

## 0. Executive Summary

We need to enforce ledger invariants (e.g. `balance >= threshold`) deterministically on **all Raft nodes** while keeping the FSM apply loop **RAM-only** (no `Pebble.Get()` in `Apply()`).

We achieve this with:

1. A **deterministic working set** based on Raft log **generations** (`gen0/gen1`) derived only from Raft indexes.
2. An **Admission** path (leader-side, parallel) that builds a **Preload** payload at a **canonical generation boundary** `B(i)` and attaches it to the Raft entry.
3. A storage model that persists **absolute values** (single-entry, last-write-wins per canonical key), enabling Admission to read the latest known values for Preload.

Snapshots are **not synchronized** across nodes (etcd/raft), therefore snapshots must include `gen0 + gen1`.

---

## 1. Problem

We operate a Raft-based ledger (3 nodes):

- Leader proposes transaction entries.
- Entries replicate, commit, and apply on **all nodes**.

### 1.1 The bug class we are preventing

During in-flight replication/apply:

- Pebble may return an **older** balance than what is logically implied by already-committed / soon-to-be-applied entries.
- Followers may not have required accounts in RAM.
- We must prevent a scenario where:
  - the leader accepts a transaction,
  - but a follower cannot apply it deterministically (or “rejects” it) due to local cache state.

### 1.2 Workload patterns

- **Hot accounts:** frequently reused (wallets, clearing accounts)
  → should remain in RAM nearly always.

- **Cold / one-shot accounts:** touched once (or twice) then never again
  → often absent from RAM, but must not degrade apply correctness.

- **Mixed:** a few hot accounts + many cold accounts
  → this is the primary motivation for deterministic cache + Preload to avoid Pebble Get storms and follower divergence.

---

## 2. Goals and Non-Goals

### 2.1 Goals

- **Deterministic apply:** every committed Raft entry is applicable on every node.
- **Checks on all nodes:** invariants like `balance >= threshold` run during apply on every node.
- **Business reads are RAM-only:** no Pebble reads in order execution; the apply pipeline still stages and commits writes.

### 2.2 Non-goals

- Forcing snapshots to occur at generation boundaries.
- Achieving identical *timing* of persistence across nodes.
- Eliminating all Pebble reads: Admission can read Pebble; Apply must not.

---

## 3. Definitions

### 3.1 FSM (Finite State Machine)

The **FSM** is the deterministic state transition function:

- Consumes committed Raft entries sequentially (strict index order).
- Updates ledger state (volumes, metadata, internal indexes, etc.).
- Maintains the deterministic working set (in-memory cache).

**FSM constraints:**

- deterministic
- single-threaded in order
- no Pebble reads in business processing

### 3.2 Admission

**Admission** is the leader-side phase executed before proposing an entry to Raft.

- runs on a parallel path (not in the apply loop)
- resolves inputs optimistically, then serializes final proposal submission through the proposal guard
- builds and embeds Preload to guarantee apply determinism

### 3.3 Preload

**Preload** is data attached to the Raft entry so that Apply can execute decisions without store reads.

Preload provides **base values** (volumes and optionally metadata) aligned to a **canonical boundary index**.

### 3.3.1 Replicated caller attribution

Every replicated write proposal carries a `CallerSnapshot`. Before cache
rotation, HLC advancement, audit construction, or business-state writes, each
replica validates the snapshot using only replicated bytes. Invalid attribution
produces the same internal trust-boundary rejection on every replica. The FSM advances
the applied Raft index past that already-committed entry but performs no other
state transition. Empty Raft entries and explicit orderless barriers are
consensus progress records rather than writes and are the sole unattributed
proposal form.

### 3.4 Node-local configuration and rolling upgrades

A flag, environment variable, startup setting, operator value, or default compiled into a particular binary is **node-local configuration**. It is not part of the ordered Raft input, so two nodes may legitimately observe different values during configuration drift or a rolling upgrade.

That creates a strict boundary:

| Decision point | May use node-local configuration? | Required property |
|----------------|-----------------------------------|-------------------|
| Admission, before proposal | Yes | The active leader may accept or reject the request according to its local operational policy. |
| Raft apply, after commit | No | Every replica must produce the same outcome and writes for the committed entry. |
| Recovery or replay of committed entries | No | Replaying the log must not depend on the recovering node's flags, environment, or binary defaults. |

Bloom filter dimensions and enabled types follow the last committed
`ClusterConfig` on boot, follower synchronization, and apply. The node-local
Bloom configuration only supplies a desired value for the leader to propose.
This also applies to persisted Bloom blocks: two replicas applying the same
entries must use the same filter shape when they write that projection.

An admission-only policy can therefore behave differently as leadership moves between differently configured nodes. During a rolling upgrade, an old leader may accept a request that an upgraded leader would reject, or the reverse. This is an availability/admission difference, not replicated-state divergence: once the command is committed, the FSM applies it without consulting the local policy.

For example, a node-local limit on live query checkpoints may reject `CreateQueryCheckpoint` before proposal. A committed `CreateQueryCheckpoint` must remain unconditional with respect to that limit in the FSM. Moving the check into apply would let the same Raft entry succeed on one node and fail on another.

Validation libraries can read node-local state implicitly. Time zone lookup reads the installed tzdata and the `ZONEINFO` environment variable, so apply must not accept an input whose validity depends on it. Admission rejects query checkpoint cron expressions with a time zone prefix other than UTC for this reason; see [query checkpoints](../read-path/query-checkpoints.md#time-zone-prefix).

Admission-side count checks are soft unless the admission path also serializes or reserves the constrained resource. Two concurrent requests can both observe `count = limit - 1`, both be proposed, and leave the live count above the configured limit until an item is deleted. If that overshoot is operationally acceptable, document it as a deliberate consequence of the design. If the limit must be strict, use an explicit leader-side serialization/reservation design or a replicated protocol whose rollout semantics have been reviewed; do not quietly turn a local setting into an FSM input.

Every binary in a rolling upgrade must apply committed commands identically.
For a data-preserving RC upgrade, a change that old and new voters would
apply differently requires a staged rollout that keeps them deterministic or
a full stop at a boundary listed in the operator's `mandatoryStopVersions`.
At a listed boundary, every source node exits before any target starts, and
the data and WAL volumes are retained. The operator enforces the stop.
Unmanaged deployments need an equivalent coordinated shutdown. An implicit
version-dependent default cannot establish a replicated semantic boundary.
See the [upgrade contract](../../../../ops/upgrades.md#release-requirement-from-v300-rc1).

If RC.7 uses the
[fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7),
stop every source node before starting the target on fresh data and WAL
volumes. The retained-volume procedure in `mandatoryStopVersions` and the
source replay requirements apply to data-preserving upgrades.

Before allowing configuration to influence a write path, answer:

1. Can the value differ between nodes or binary versions?
2. Does it only decide whether admission proposes the command?
3. Once committed, will every supported node produce the same outcome and writes without reading that value?
4. Is a concurrent admission overshoot acceptable, or does the resource require strict reservation?

If question 3 is not unconditionally true, the configuration is on the wrong side of the admission/FSM boundary.

### 3.5 Sequence exhaustion

The authoritative transaction ID, per-ledger log ID, global log sequence, and
audit sequence are `uint64` next-value counters. They share one terminal
contract: a counter never wraps. `MaxUint64 - 1` is the last allocatable value;
the successful allocation advances the stored next value to `MaxUint64`, and a
later allocation fails deterministically with `SEQUENCE_EXHAUSTED` before the
affected business, cache, or durable mutation is staged. When the failure is
still auditable, the failure audit entry is the only committed effect and
consumes its own audit sequence. Exhausting the audit sequence itself stops a
proposal before preload, HLC advancement, technical updates, or audit-hash and
durable mutation. Saturating or wrapping to zero would permit an existing
transaction or sequence-derived Pebble key to be reused.

Externally supplied v2 mirror log and transaction IDs obey the same boundary
while translation needs to return a next cursor. Mirror apply also validates
the supplied transaction ID and the local per-ledger log allocation before
changing boundaries. A terminal `last_mirror_v2_log_id == MaxUint64` remains a
valid applied high-water mark: every representable replay is at or below it and
is therefore a no-op; contiguity checks never compute `last + 1` in that state.

Recovery and checker replay use the same
checked transition. A persisted terminal key is detected and rejected instead
of being hidden by an exclusive iterator bound or reconstructed as zero. This
keeps retry, replay, and restart behavior deterministic (EN-1860).

### 3.6 Raft-replicated cluster policy

When a setting must influence FSM apply identically on every node — not merely gate admission — it cannot stay node-local. The **cluster policy** (`ClusterPolicy`) is the Raft-replicated home for such settings: metadata ceilings, the idempotency TTL and the query-checkpoint limit. It is a single global row (`ZoneGlobal` / `SubGlobClusterPolicy`) carried in `FSMState`, so it rides inside snapshots and cold backups and has an explicit [operational exemption](../../audit-vs-technical-state.md#operational-cluster-policy) from business-audit verification.

The idempotency TTL is applied without ever re-reading the policy in the expiry check: each apply freezes the outcome's absolute `expires_at` once, as `created_at + IdempotencyTtlMicros` from the policy committed *before* that proposal, and stores it on the outcome (and chain-binds it in the audit header). Every later decision reads only committed state — `IsExpired` and the leader eviction scan compare the stored `expires_at` against the HLC / the eviction cutoff — so a node whose desired TTL differs (mid-rollout, or misconfigured) cannot diverge a committed outcome's lifetime. Reading the live policy TTL inside the expiry check instead would let two nodes disagree on whether the same committed outcome is still live (EN-1797).

The preload re-injection gate is the one place that must not use the HLC. An `IdempotencyEviction` is a technical-only proposal, so it never advances `LastAppliedTimestamp`; on an idle cluster the HLC lags the eviction's wall-clock cutoff, and a proposal whose plan predates the eviction would re-inject the already-removed outcome into the cache (map ahead of Pebble). The gate therefore consults a separate committed high-water mark, `FSMState.LastIdempotencyEvictionCutoff` (advanced by `applyIdempotencyEviction`, persisted at `ZoneGlobal`/`SubGlobLastIdempotencyEvictionCutoff`): the gate skips re-injecting any outcome whose `expires_at` is at or below it. This cutoff is a scan horizon, not a proof that every such outcome is already gone — a tick that finds more than `maxEvictionBatchSize` expired entries advances it to the full wall-clock now while removing only the first batch, leaving the rest live below the cutoff until a later tick. Correctness rests on the map-superset invariant, not on the cutoff being exact: a still-live outcome is always present in the in-memory map (eviction removes its map and Pebble entries in one atomic batch; restart and snapshot restore rebuild the map from Pebble), so skipping its re-injection is a no-op. Because the cutoff is committed FSM state, replay and snapshot restore reach the same decision on every node.

Every policy carries a monotonic `revision`. Node-local configuration still names the *desired* policy — the admission-side use the boundary permits — but the FSM alone decides whether a committed update applies, purely from committed state (`FSMState.ClusterPolicy`) and the committed proposal:

| Committed revision vs applied | FSM outcome |
|-------------------------------|-------------|
| Higher | Apply the new policy without business log or audit. |
| Equal, identical payload | Idempotent no-op (no log). |
| Equal, different payload | Rejected `CLUSTER_POLICY_REVISION_CONFLICT`: the control plane assigned one revision to two policies. |
| Lower | Rejected `STALE_CLUSTER_POLICY`: a newer policy already won. |

Because the decision reads only committed state, every replica resolves a given entry identically, and a stale proposal committed after a leadership change can never overwrite a newer policy.

**Rollout.** The desired policy is sourced from node-local startup configuration (the control plane owns it in the full rollout). A leader-gated reconciler runs periodically: each tick it reads the applied revision and proposes the desired policy only when its revision is greater; a lower desired revision is left alone, and an equal revision carrying a different payload is surfaced as an operational error rather than re-proposed. Reconciling on a ticker (rather than once on leadership acquisition) lets a transient proposal failure self-heal on the next tick instead of leaving the node stuck not-serving until another leadership event. The update travels through admission as a native `SetClusterPolicyProposal` and persists operational state without entering the business audit chain. Write readiness gates on the policy at two levels: the node reports not-serving until a policy has been committed at least once, steering load-balancers away, and admission holds every business write until it observes a committed policy — so a write never precedes the agreed policy, including from a client that connected directly or before the not-serving signal propagated. Admission latches on the first committed policy it observes, so the hold is a startup-window cost that a fresh leader clears within a reconcile interval. The `SetClusterPolicy` proposal itself is exempt from the admission hold, so the policy-setting path cannot deadlock against its own readiness condition.

Every node reports its configured revision, its locally applied revision, and
a convergence status through [cluster-policy metrics](../../../../ops/monitoring.md#cluster-policy-convergence).
The comparison excludes independently activated capabilities. A revision gap
or payload conflict is never reported as converged, including on followers
and after a leader change. The metrics do not assign a policy revision to a
Raft commit index: committing an entry and applying its policy are distinct
events, and the Raft index may refer to another command.

---

## 4. Deterministic Cache via Generations

We use a deterministic cache rule derived only from Raft indexes (not time, not LRU).

### 4.1 Generation definition

A **generation** is a fixed-size block of the Raft log.

Pick a constant `K` entries per generation.

All nodes see identical Raft indexes → identical generations.

### 4.2 Functions (spec)

Raft indexes start at 1.

- `gen(i) = (i - 1) / K`
- `genStartIndex(g) = g*K + 1`
- `genEndIndex(g) = (g + 1)*K`

### 4.3 Working set

We keep two generations:

- `gen0`: accounts touched in the current generation
- `gen1`: accounts touched in the previous generation

Guarantee:

```
Cache(i) = gen0 ∪ gen1
```

Any account touched in the last `~2K` entries is guaranteed in RAM at apply time.

### 4.4 Rotation (deterministic)

On apply of entry `i`:

- if `gen(i) != currentGen`:
  - `gen1 = gen0`
  - `gen0 = empty`
  - `currentGen = gen(i)`

Rotation depends only on the index.

---

## 5. Canonical Boundary for Preload (Borne)

Admission forges Preload at a canonical boundary index `B(i)` that depends only on the index being applied.

Let `g = gen(i)`.

- If `g >= 1`:

```
B(i) = genEndIndex(g - 1)   // end of gen1
```

- If `g = 0`:

```
B(i) = 0   // initial state
```

**Key property:** Preload may embed a volume that is older than the latest value, as long as it is correct at boundary `B(i)`. All Raft entries since `B(i)` have already been applied in the in-memory cache (absolute volume updates), so the preloaded value is only used to seed the cache for accounts not yet present.

Correctness model:

```
Volume@apply(i) = absolute VolumePair in cache (seeded from Preload@B(i) if not yet present, then updated in place by each Apply)
```

---

## 6. Preload

### 6.1 Contents

The proposal carries `ExecutionPlan` attribute coverage, optional serialized
seeds, cache epoch, generation boundary, and a separate idempotency reload
channel. It does not carry the former `preload_volumes`/`preload_meta` fields.
See [preload.md](preload.md#the-executionplan-handoff) for the current schema.

### 6.2 Why an older seed can be safe

A seed is used only under the generation, cache-epoch, and predicted-index
checks. It is not a request to overwrite a newer visible cached value.
Admission reads current local state; it does not reconstruct a historical
Pebble snapshot exactly at `B(i)`. The boundary governs loader/cache reuse,
and committed intervening writes remain represented in the deterministic cache.

---

## 7. Admission (Leader-side, Parallel)

Admission must ensure that the entry is applicable everywhere.

### 7.1 Parallel path and locking

Admission prepares requests concurrently outside FSM apply. Attribute loaders
single-flight duplicate reads; the proposal guard serializes final index
allocation and submission. A generation-boundary shift can require rebuilding
the preload plan. This is not a per-account lock protocol. See
[preload.md](preload.md#predictedindex-and-the-proposal-guard).

### 7.2 Numscript requirements

To decide Preload correctly, Admission needs **ahead-of-time** information about which accounts require base values and metadata.

The dependency discovery uses the upstream **`ResolveDependencies`** API via `DiscoverNumscriptDependencies` (in `internal/domain/processing/numscript/discover.go`). It replaces the previous emulation-based approach (the old `emulate.go` / `discoveryStore` that returned infinite balances and rejected `meta()`): var origins and posting selectors are resolved against a real `ValueSource` reading the admission-time Pebble snapshot, so `meta()` is honoured, every `oneof` branch is explored, and multiple `send` blocks are supported.

#### 7.2.1 Discovery Approach

`DiscoverNumscriptDependencies` wraps the resolved values in a `CheckpointStore` over a `numscript.Store`-backed `ValueSource`:

- `Balance(account, asset, color)` returns the `(input − output)` balance from the snapshot (a fresh account resolves to zero). Under `force`, the store short-circuits to `MaxForceBalance` (`2^256`) so bounded sources still resolve without reading real balances.
- `Metadata(account, key)` returns the verbatim stored value and a presence flag; `meta()` reads are recorded, not rejected.
- Colors select distinct volume buckets and are preserved through dependency
  discovery and execution. Scope-qualified balance or metadata reads are
  rejected because Ledger does not model Numscript scopes.
- Every distinct value read joins a sorted new-key batch chained to the preceding eight-byte XXH3 checkpoint; the FSM compares checkpoints during re-resolution and rejects with `domain.ErrStaleInputsResolution` if a bound input changed before a dependent read.

```go
func DiscoverNumscriptDependencies(
    cache *NumscriptCache,
    script string,
    vars map[string]string,
    ledgerName string,
    source ValueSource,
    force bool,
) (*DiscoveryResult, error)
```

The `DiscoveryResult` contains:
- `ReadVolumes`: `(account, asset, color)` balances resolution consulted (bounded sources, capped/allotment amounts, `balance()`/`overdraft()` in vars or selectors);
- `WriteVolumes`: `(account, asset, color)` tuples the script credits or debits (sources — including unbounded ones — and destinations); a key can be in both;
- `ReadMetadata`: `(account, key)` entries `meta()` consulted;
- `WriteMetadata`: `(account, key)` entries `set_account_meta` writes;
- `Checkpoints`: chained distinct-input digests, empty for a fully static script that read no balance or metadata;
- `NetBalanceDeltas` / `MetadataWrites`: the script's would-be effects, used to layer an earlier order's writes into a later same-batch order's resolution (EN-1406 P1-1, intra-batch effect accumulation — see the Numscript contributing doc).

Admission preloads the union of `ReadVolumes` and `WriteVolumes` (and `ReadMetadata`/`WriteMetadata`) so the FSM apply path reads and mutates every touched key from cache.

### 7.3 Deterministic Preload decision rule

For each account with volume or metadata needs:

- if it is not guaranteed in `Cache(nextIndex)` (i.e., outside `gen0 ∪ gen1` at `nextIndex`)
  → include the required volumes/metadata in Preload.

This rule is deterministic (index-based) and must not depend on best-effort caches.

### 7.4 Admission algorithm

1. Extract per-order coverage and discover script dependencies.
2. Resolve cache misses through typed loaders and Pebble reads.
3. Build the aggregate execution plan and per-operation coverage bitsets.
4. Marshal outside the proposal guard, then acquire the guard and revalidate
   the generation boundary; rebuild when needed.
5. Stamp the predicted Raft index and submit under the guard.

### 7.5 Admission invariants

Business processing reads only the keys declared in coverage. Missing
coverage is an uncommitted `COVERAGE_MISS`, not a definitive business rejection.
Malformed plans and stale observations follow their separate rejection paths.
See [coverage-gate.md](coverage-gate.md).

### 7.6 Concurrent Load Coordination (AttributeLoader)

When multiple concurrent requests need the same attribute (e.g., same account balance), we avoid duplicate store loads using an `AttributeLoader` per attribute type.

#### Problem

Without coordination:
- Request A needs balance for account X, starts loading from store
- Request B needs balance for account X, also starts loading from store
- Both requests read the same data redundantly

#### Solution: AttributeLoader

Each attribute type (Volumes, References, Ledgers, Boundaries, SinkConfigs, AccountMetadata, etc.) has a dedicated `AttributeLoader[T]` that:

1. **Tracks loading keys**: When a goroutine starts loading a key, it's marked as "loading"
2. **Wait on pending loads**: Other goroutines needing the same key wait for the ongoing load
3. **Cache loaded values**: Once loaded, the value is cached with its boundary
4. **Cleanup after apply**: Values are removed from the loader after the command is applied (data is then in the FSM cache)

The `AttributeLoader` uses 256-shard partitioning (`loaderShards = 256`) keyed by `U128.Lo()` to reduce contention under high concurrency. Each shard has its own `sync.RWMutex` and independent loading/loaded maps, with cache-line padding to prevent false sharing. Located in `internal/infra/preload/loader.go`.

```go
type loaderShard[T any] struct {
    mu      sync.RWMutex
    loading map[attributes.U128]chan struct{}
    loaded  map[attributes.U128]*loadedEntry[T]
    _       [64]byte // cache-line padding
}

type AttributeLoader[T any] struct {
    shards [loaderShards]loaderShard[T]
}

type loadedEntry[T any] struct {
    boundary uint64  // Boundary at which value was computed
    cacheEpoch uint64 // Cache reset epoch
    value    T
}
```

#### Loading Flow

```mermaid
flowchart TD
    REQ[Request needs key K] --> CHECK_CACHE{Key K in<br/>loaded cache?}
    CHECK_CACHE -->|Yes, boundary OK| RETURN_CACHED[Return cached value<br/>FromLoad=false]
    CHECK_CACHE -->|No| CHECK_LOADING{Key K being<br/>loaded?}
    CHECK_LOADING -->|Yes| WAIT[Wait on channel]
    WAIT --> CHECK_CACHE
    CHECK_LOADING -->|No| MARK_LOADING[Mark K as loading<br/>Create wait channel]
    MARK_LOADING --> LOAD[Load from store<br/>Outside of lock]
    LOAD --> STORE_RESULT[Store in loaded cache<br/>Close wait channel]
    STORE_RESULT --> RETURN_LOADED[Return value<br/>FromLoad=true]
```

#### RWMutex Optimization

The loader uses `sync.RWMutex` for optimal concurrency:

| Operation | Lock Type | Allows |
|-----------|-----------|--------|
| Check loaded cache (fast path) | `RLock` | Concurrent reads |
| Check if loading | `RLock` | Concurrent reads |
| Add to loading map | `Lock` | Exclusive |
| Update loaded cache | `Lock` | Exclusive |
| Remove from cache | `Lock` | Exclusive |

#### Cleanup with CleanupToken

The `CleanupToken` tracks which keys were loaded for each attribute type during a preload build. It pairs each loader with the keys loaded through it:

```go
type trackedLoader struct {
    loader LoaderOps
    keys   []attributes.U128
}

type CleanupToken struct {
    tracked []trackedLoader
}
```

> **Note:** Reversions do not use an `AttributeLoader` — they are stored as an in-memory `bitset.Bitset` (from `internal/pkg/bitset/bitset.go`) that is always authoritative. No preloading or Pebble lookups are needed. See [Attributes - Reversions](../attributes/attributes.md#reversions) for details.

After the command is applied (success or error), `CleanupToken.Release()` removes the keys from their respective loaders. This is safe because:
- On success: The FSM cache now has the values
- On error: The values should not be retained (stale boundary)

---

## 8. FSM Apply (All nodes)

FSM Apply is deterministic and RAM-only.

### 8.1 Apply checks

The FSM first checks staleness and validates the execution plan before seeding
cache generations. Each order then reads through its narrowed coverage gate,
executes deterministic business checks, and stages absolute updates in the
WriteSet. Merge publishes cache mutations and stages Pebble writes only after
order processing and proposal-wide checks succeed.

### 8.2 Rejections

Business rejection (e.g., insufficient funds) is a deterministic outcome of apply and must be encoded as a deterministic result of the command execution (response semantics outside scope).

---

## 9. Absolute Volumes in RAM Cache

The in-memory cache stores **absolute volumes** (`VolumePair {input, output}`), not deltas.

Model:

```
Volume@apply(i) = absolute VolumePair in gen0/gen1 cache, updated in place by each Apply
Balance = Volume.Input - Volume.Output
```

When a previously uncached account is needed at apply time:

- seed the cache entry from the Preload value (absolute volume at `B`)
- subsequent applies update the cached volume in place (add to Input or Output)
- the account is touched into `gen0`

---

## 10. Snapshots (etcd/raft)

Snapshots are not synchronized across nodes. We do not force snapshots at generation boundaries.

Therefore, replay alone cannot reconstruct the same working set reliably.

### 10.1 Checkpoint contents and recovery

Cache generations are mirrored in the main store's `ZoneCache`. A complete
Pebble checkpoint carries those rows and the persisted FSM state. Raft snapshot
installation itself updates the snapshot frontier; if the main store is behind,
the node fetches a peer checkpoint and reconstructs its cache from that store
before replay. It does not deserialize a `MemorySnapshot` containing the maps.
See [follower synchronization](../storage/follower-sync.md).

---

## 11. Commit barrier at cache rotation

### 11.1 persistedIndex definition

`persistedIndex` is the last Raft index whose effects are visible in Pebble after successful `Batch.Commit()`.

It is useful for observing persistence lag and diagnosing restarts. Raft indexes
still determine when the cache rotates. Before preparing an entry that crosses
a generation boundary, the applier waits for the previous Pebble commit. Thus,
when rotation evicts the old Gen1, every write from the preceding generation
is already visible in Pebble. Admission can safely load a key that is no longer
in Gen0 for a proposal in the next generation (`CheckCache` case 1).

### 11.2 Threshold changes

A cluster configuration entry that changes the rotation threshold resets the
cache. The applier waits for the previous commit before preparing that entry,
then uses the new threshold for subsequent entries. A configuration update
that keeps the threshold follows the normal pipelined path.

Admission separately rejects a proposal predicted to land two or more
generations ahead of the applied cache; such a proposal must be rebuilt after
the FSM catches up. This horizon guard does not depend on `persistedIndex`.

---

## 12. Storage model (Pebble): single-entry last-write-wins

### 12.1 Data model

Each canonical key has **exactly one Pebble entry**, overwritten in place on every apply. There is no Raft index in the key and no per-index history.

All volumes are always preloaded (sources AND destinations) before processing, so the FSM always has absolute values. Admission reads the latest persisted value via a simple `Get` on the canonical key.

### 12.2 FSM writes

FSM flushes at apply time (batch, no sync):

- overwrite the absolute volume value for each touched canonical key (a single `Set` per key)
- no cleanup needed: `Set` overwrites the previous value in place

### 12.3 Backup preparation (backup only)

There is exactly one entry per canonical key, so there is no attribute compaction. Backup preparation (`PrepareForBackup`) leaves the attribute zone byte-for-byte intact and only resets cluster-local and checkpoint-era state: applied index preserved as the genesis boundary (the restored genesis’ WAL-snapshot index — the new log starts just above it, forcing joiners through checkpoint sync; a genesis checkpoint falls back to 1), persisted config deleted, cluster-transient zone wiped, persisted bloom blocks and Raft peers dropped, and the cache zone cleared (checkpoint-era cache rows would otherwise serve stale CacheHits on the restored node).

### 12.4 Pebble key layout

All attributes use a unified key format:

```
[KeyPrefixAttributes(1B)][attr type(1B)][canonical key(NB)]
```

Each canonical key has exactly one Pebble entry, overwritten in place. Reads are simple point lookups via `Get`.

---

## 13. Compact cache identifiers

Cache keys already use a 128-bit identifier with a separate collision tag.
Canonical keys remain available for persisted attribute lookup. See
[key hashing](../attributes/key-hashing.md) for the implemented representation.

---

## 14. Mermaid diagrams

### 14.1 Global flow (Admission → Raft → FSM → Pebble)

```mermaid
flowchart TD
  C[Client] -->|AppendTransaction| A[Admission - Leader<br/>Parallel path]
  A -->|Numscript analysis<br/>Build Preload| P[Raft Propose Entry]
  P --> R[Raft Replication / Commit]
  R -->|CommittedEntries| F[FSM Apply - all nodes<br/>Sequential + deterministic<br/>RAM-only checks]
  F -->|Flush - batch, no sync<br/>Overwrite absolute values| S[Pebble Storage<br/>Single entry per canonical key<br/>Last-write-wins]
```

### 14.2 Generations and canonical boundary

```mermaid
flowchart LR
  subgraph Spec["Index/generation spec - Raft index starts at 1"]
    K["K = generation size"]
    G["gen - i = i-1 / K"]
    GS["genStartIndex - g = g*K + 1"]
    GE["genEndIndex - g = g+1 * K"]
    B["B - i = genEndIndex gen i - 1<br/>end of gen1 when gen i >= 1"]
  end

  subgraph Timeline["Conceptual log timeline"]
    I1["1"] --- IK["K"] --- I2K["2K"] --- I3K["3K"]
  end

  IK -->|end of gen0| GE
  I2K -->|end of gen1| B
```

---

## 15. Checkpoint orders and the "single committer" invariant

The Pebble main store has exactly one writer: the `runCommitter` goroutine
owned by the applier. Every write goes through `Machine.CommitPreparedBatch`,
which `runCommitter` calls sequentially — one batch in flight at any time.

To preserve this invariant in the presence of orders that require a Pebble
**physical checkpoint** to be created (currently `CreateQueryCheckpoint`),
we enforce:

1. **Admission constraint.** A `raftcmdpb.Proposal` may carry N orders, but
   if any order is a checkpoint trigger (`CreateQueryCheckpoint`),
   it **must be the last order** in the execution batch.
   `internal/application/admission` rejects bulk requests that violate this
   with `ErrCheckpointOrderNotLast`.

2. **FSM safety net.** `PrepareEntries` calls
   `state.ValidateCheckpointEntryPositions` upfront — before taking the lock
   or mutating any in-memory state — and `applyProposal` re-validates the
   per-proposal ordering with `state.ClassifyCheckpointOrderPosition`. Any
   proposal slipping past admission (replay of pre-fix proposals, hand-crafted
   bypass) makes the FSM return a fatal error rather than silently committing,
   and the upfront placement check guarantees no partial state mutation
   occurs before rejection.

3. **Applier pre-split.** Before passing a `[]raftpb.Entry` slice to
   `PrepareEntries`, the applier scans for checkpoint triggers and splits
   the slice so any trigger entry is always the LAST in its sub-batch
   (`findApplyBoundaryDecoded`). Entries past the trigger go to the spool
   and are replayed once the maintenance window clears.

Result: every `PrepareEntries` → `CommitPreparedBatch` pair commits exactly
one Pebble batch, and the post-commit sentinel reads a snapshot pinned to
that commit. There is no concurrent commit path on the main store; any
unexpected cache/pebble divergence remains fatal.

The applier also splits an apply slice before an entry whose Raft index moves
the cache to a new generation. It waits for the preceding Pebble commit before
preparing that entry. Preparation can mutate the cache, so waiting only when
submitting the new commit would be too late: rotation could evict a Gen1 value
that admission still needs from Pebble. Replay uses the same split, with each
sub-batch committed synchronously. A cluster configuration entry that changes
the rotation threshold is isolated and waits for the preceding commit before
preparation because that change resets the cache. The next sub-batch then uses
the new threshold. A configuration update that retains the threshold keeps
the normal pipelined path.

The sentinel's expected-volume reduction follows the durable batch's lifecycle
order: a successful `WriteSet` deletion cascade invalidates that ledger's
updates from earlier results and the same result (the cascade is staged after
projection writes). Account closure invalidates cells from earlier results. Each result carries
only its final surviving cells, so re-funding within the closing proposal is
still checked under the new lifetime.
Ephemeral cell purges invalidate individual keys; surviving keys retain their
latest expected values. `ApplyResult` owns a copy of the deleted ledger names and closed account keys because the next proposal reuses
the `WriteSet` backing arrays. Rejected proposals supply no successful deletion
cascade.
The post-commit aggregate scan also requires a successfully deleted ledger to
have no volume rows. This catches a partial cascade whose remaining volumes
are balanced, including when deletion is the only order in a batch. A residual
row also emits a dedicated Antithesis safety property before the fatal error.

`PrepareEntries` mutates the in-memory FSM, stages writes and captures these
expectations. `CommitPreparedBatch` commits first, then verifies the pinned
snapshot. A verification failure leaves the committed writes durable and
propagates as a fatal apply/replay error; there is no post-commit rollback.
The same reduction is used for live application, follower catch-up and startup
WAL replay. See [Sentinel mode](../../../../ops/sentinel-mode.md).

See issue [#424 / EN-1235](https://github.com/formancehq/ledger/issues/424)
for the race this design eliminated.

### Accounting sentinels

`--sentinel-mode` checks gross input/output deltas against create and revert
postings using the full `(ledger, account, asset, color)` identity, including
`world`. Every expected delta must match, and every nonzero actual delta must
have a posting; a balanced but unexplained debit/credit pair fails. Unchanged
touches and undefined `Old` values (zero baseline) remain valid. These checks
impose no nonnegative balance requirement on forced transfers or world funding.

`WriteSet.Merge` drains the overlay into the cache before its conservation
checks. It retains the logical updates before transient cache resets and
ephemeral purges, so those lifecycle effects cannot masquerade as negative
posting deltas. The ordinary conservation check covers all updates; the
sentinel also checks the persisted partition, excluding transient updates.
Merge failures remain fatal to the applier: the cache may already be mutated,
while the uncommitted Pebble batch is discarded.

After commit, the sentinel compares retained values against its pinned snapshot
and checks aggregate conservation. Across entries in one apply batch, it keeps
the last update per key and excludes keys purged by later entries. Missing
values, mismatched deltas and conservation failures emit distinct Antithesis
safety properties. The failure *class* is unchanged: each one still returns at
the same point and stays fatal to the applier, and none became a per-proposal
rejection. The failure *text* is not. Each message now names the full
`(ledger, account, asset, color)` identity of the offender it reports, so that
one deterministic representative is identifiable among offenders that differ
only by color, and appends how many keys offended. The unexplained-delta check
is new, so a balanced but unrelated debit/credit pair fails where it previously
passed. Anything matching sentinel output on exact text has to be updated with
it. Pebble read errors remain I/O failures and do not assert missing data. The
aggregate check sums input and output per `(asset, color)` in arbitrary
precision: each account volume is bounded to 2^256 by the FSM, but a
ledger-wide total is not. The `nonempty sentinel
verification completed` coverage property is emitted only inside an executed,
nonempty sentinel callback after all checks succeed; disabled sentinels cannot
satisfy it.

## 16. Summary

- Deterministic cache uses `gen0/gen1`, derived only from Raft index.
- Admission (leader, parallel) builds Preload aligned to canonical boundary `B(i)`.
- Business reads are RAM-only; the apply pipeline stages and commits durable writes.
- Seed safety depends on generation, epoch, predicted-index checks and newer cached values; admission does not fetch historical values exactly at `B(i)`.
- Pebble checkpoints preserve mirrored cache generations; Raft snapshot metadata alone does not carry the cache maps.
- Pebble stores one entry per canonical key (last-write-wins, overwritten in place).
- The applier waits for the preceding Pebble commit before a cache rotation or threshold-changing reset, so evicted values are durable when admission reads them.
- Checkpoint-triggering orders are always the last in their proposal AND the last in their PrepareEntries slice, keeping `runCommitter` the sole writer to the main store.
- `AttributeLoader` coordinates concurrent attribute loads to prevent duplicate store reads.
