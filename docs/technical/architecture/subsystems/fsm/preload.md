# Preload

## Overview

The FSM apply path is forbidden from reading Pebble (see [CLAUDE.md invariant #3](../../../../../AGENTS.md)). Every attribute it consults during apply must therefore already be resident in the in-memory **attribute cache** by the time the proposal lands. The job of preload is to make that true.

Preload **resolves** at propose time, before the proposer acquires the proposal guard: it reads the cache first and falls back to Pebble on a miss. What it produces is not a cache mutation but a set of `AttributeCoverage` entries carried on the proposal's `ExecutionPlan` (`internal/infra/plan/resolve.go` only appends values). Those entries come in two kinds — **seeds**, carrying a value the resolver had to fetch from Pebble, and **coverage-only**, carrying no value because the cache already holds the key or it is confirmed absent. Only seeds are written into the cache; coverage-only entries just authorise the gated read. The distinction is spelled out under [seed vs coverage-only](#attributecoverage--seed-vs-coverage-only).

The cache write happens later, on the **FSM apply path**: `CacheSnapshotter.MirrorPreload`, called from `Machine.Preload` strictly after `checkStaleProposal` has passed. That ordering is what makes the mechanism deterministic — every replica seeds from the same committed bytes, and a stale proposal is rejected before it can touch the cache — so the FSM sees the same value on every replica when it later does `Scope.GetX(...)`.

**Scope of this page.** It owns the propose side: how a producer *declares* what its apply path will read, how those declarations are *resolved* and *loaded*, and how the result is handed to the FSM through `ExecutionPlan`. It does **not** own:

- apply-time enforcement of the declaration → [coverage gate](coverage-gate.md)
- generation rotation, bloom filters and cache internals → [cache layers](cache-layers.md)
- rejection of proposals whose target index is out of cache reach → [admission cache horizon](../admission/admission-cache-horizon.md)

## The three layers

The single most important thing to internalise: **declaration is generic; resolution and loading stayed typed.**

An earlier design carried one typed field per attribute kind all the way from the producer down to the loader. Only the *declaration* layer was collapsed into a generic map keyed by attribute code. Below it, `internal/infra/plan/attribute_resolvers.go` still holds a typed resolver per code, and `preload.Loaders` still has one named field per attribute type. Reading a generic shape at the top and concluding that the whole pipeline went generic is the mistake to avoid.

```mermaid
flowchart TB
    D["Declaration — GENERIC<br/>plan.Coverage<br/>Attributes[attrCode][U128] = CoverageEntry"]
    R["Resolution — TYPED<br/>attrResolver registry<br/>13 dal.SubAttr* codes"]
    L["Loading — TYPED<br/>preload.Loaders<br/>13 named fields"]
    D -->|"attrCode dispatch"| R --> L
```

## Layer 1 — declaring coverage (generic)

`Coverage` (`internal/infra/plan/coverage.go`) is what a producer fills in:

```go
type CoverageEntry struct {
    Canonical []byte // canonical bytes, retained for the resolver's Pebble Get
    Tag       uint64 // XXH3-64 collision detector, precomputed at Add time
}

type Coverage struct {
    Attributes      map[byte]map[attributes.U128]CoverageEntry
    IdempotencyKeys map[domain.IdempotencyKey]struct{}
    collision       error // first XXH3-128 collision, surfaced at Build via Err()
}
```

The map-of-maps dispatch is keyed by attribute code — the same code the FSM uses
to route `AttributeCoverage.attr_code`. Account incarnations are included among
the 13 current attribute kinds. Idempotency remains a separate `IdempotencyKeys`
field and is never routed by `attr_code`. See [idempotency keys are a separate channel](#idempotency-keys-are-a-separate-channel) for why.

**`Coverage.Add(attrCode byte, canonical []byte)`** records one key. `attributes.MakeKey(canonical)` returns `(id attributes.U128, tag uint64)`; the `id` becomes the map key and the `tag` is stored alongside the canonical bytes. `Add` is **idempotent** — a repeat `Add` for the same key is a no-op, so duplicate declarations within one proposal deduplicate for free. The caller **transfers ownership** of the slice: it must not mutate `canonical` afterwards.

**Why `CoverageEntry.Tag` exists.** The map holds exactly one entry per 128-bit `id`. If two genuinely distinct canonical keys collide on that id (~2^-128), the second would be **silently dropped**, and the order would reach apply without its Pebble seed — a silent cache miss, which is precisely the failure mode preload exists to prevent. The stored `Tag` makes that case detectable: same `id`, different `tag` means a real collision. `Add` then fails loudly rather than quietly — `assert.Unreachable(...)` plus a recorded, returnable `attributes.ErrCollisionDetected` that `Build` picks up through `Coverage.Err()` and turns into a hard proposal failure. This is [invariant #7](../../../../../AGENTS.md): never silently skip a branch that is impossible by design.

**`Coverage.AddIdempotencyKey(key string)`** allocates the `IdempotencyKeys` map lazily. Most proposals — system-scoped orders, index management — carry none, so paying an empty-map header per order would be waste.

**`Coverage.Merge(src *Coverage)`** unions every key set from `src` into the receiver. Admission uses it to fold per-operation coverage into a single proposal-wide aggregate while keeping the per-operation `Coverage` values available for `coverage_bits` computation. `Merge` performs the same collision check as `Add`, and propagates a collision already recorded on the source.

**`WriteOperation`** (`internal/infra/plan/write_operation.go`) pairs a declaration with where its bitset must land:

```go
type WriteOperation struct {
    Coverage *Coverage // nil or empty == "no reads"
    Target   *[]byte   // address of the []byte field the bitset is written into; nil == discard
}
```

The two fields are independent, and the common no-read case is **not** "both nil". Every technical-update producer whose handler reads no cache state — the events emitter, the backup proposer, cluster config, idempotency eviction — still sets `Target` to the technical update's `CoverageBits` and leaves only `Coverage` nil, so the empty bitset is always stamped:

```go
operations := []plan.WriteOperation{{
    Coverage: nil, // apply reads no FSM cache state
    Target:   &proposal.GetTechnicalUpdates()[0].CoverageBits,
}}
```

`Target` is nil only when the bitset is genuinely to be discarded. A nil `Coverage` contributes nothing to the fast-path decision on its own: `Builder.Run` gates on the **aggregate** across the whole proposal (`build.aggregate.AttributeKeysCount() == 0`), so one operation's nil `Coverage` does not select the fast path if another operation contributes cache-attribute keys. Either way it says nothing about where the bits land.

## The producer owns its declaration

Every component that emits a proposal declares its own `Coverage`, next to the code that knows what the apply path will read:

| Producer | Where it builds `Coverage` |
|----------|----------------------------|
| Admission | `collectPreloadNeeds`, `extractLedgerScopedNeeds`, `extractSystemScopedNeeds`, `addTransactionTargetNeeds`, `prepareOrderEffects` — `internal/application/admission/admission.go`; `MirrorIngest` payload needs use `internal/application/coverage/mirror_ingest.go` |
| Mirror worker | `extractMirrorNeeds` — `internal/application/mirror/worker.go`; the same `MirrorIngest` payload helper is used, while the worker declares its own `MirrorSync` technical-update needs |
| Events emitter | `internal/application/events/emitter.go` — empty `Coverage` |
| Backup proposer | `internal/bootstrap/backup_proposer.go` |
| Cluster policy reconciler | `reconcileClusterPolicy` in `internal/bootstrap/module.go` calls `AdmitClusterPolicy` with empty `Coverage`. |
| Idempotency-eviction scheduler | `internal/infra/state/idempotency_eviction_scheduler.go`, wired in `internal/bootstrap/module.go` — empty `Coverage` |

There is **no central proposal-type → `Coverage` registry**. Such a registry was rejected: it couples the preload package to every proposal type and reliably falls behind reality. The component knows what it reads, so the component declares it.

### Coverage derived from a read must bind that read

A posting-based create names its own accounts. Admission and apply use the
same projection of each explicit posting to obtain its debit key, credit key
and amount. Admission declares both volume keys and their account
incarnations, and folds the signed balance changes into the view used to
prepare later orders. Apply processes the postings in order, updating
cumulative output on the debit and cumulative input on the credit through
the covered scope. Both updates still occur when the keys are equal.

Admission reads the stored target of a revert and records its key and
presence in the preparation journal. It projects the compensating postings
from the immutable original postings to declare coverage and predict balance
changes. After checking target presence, apply uses the same
compensation: swap the debit and credit of each posting and execute the
postings from last to first. This order returns funds to intermediate
accounts before debiting them along the earlier hop.

The final order check requires a complete preparation journal on success.
When a handler returns an error, the processor preserves that verdict and
lets the batch decide whether it can skip the order. The handler may stop
with unread entries. Reads it reached still pass through their local
journal verification and the coverage gate. A Numscript preparation failure
that reaches deferred verification still checks the recorded prefix.

The attribute interceptor loads the revert target through the covered scope.
It verifies the target's presence after the revert's state and metadata
validation. The revert handler classifies a newly visible target using the
batch's initial transaction boundary. The execution component
resolves Numscript selectors using the same attribute read interceptor as
admission and the live scope. It handles the read limit and deferred verification after the
transaction reference check and classifies uncovered destinations reached
after a changed observation.

An observation can be wrong by the time apply runs. Admission reads the local store with no read barrier, so a target that is committed but not yet applied on that node reads as absent and the order declares nothing, while apply reads the real postings and touches undeclared volumes. The producer must therefore bind what it observed — for reverts, the revert target read in `OrderTechnical.preparation_read_journal` — and the apply path must re-derive it from state it is *already* authorized to read and reject a mismatch before performing the dependent reads.

Re-deriving from an already-declared key is what keeps this from widening the read horizon: a revert's `TransactionState` is declared unconditionally by `addTransactionTargetNeeds`, so the comparison needs no new coverage and always runs before the volume reads.

The [preparation journal](#ordered-preparation-reads) lets Numscript apply
use current values while its accesses stay covered. A change that leads to
a new uncovered key triggers a retry before lookup. Library selectors and
deferred planning verify observations strictly. Revert verification binds
the target ID and presence before any volume read. Audit replay
derives the postings from replayed business state. If the bound target
observation differs because an earlier order in the same proposal created
the target, apply audits `REVERT_TARGET_CREATED_IN_BATCH`. If the target
predates the proposal, a changed observation requests re-admission
without writing audit.

That is a different thing from the `attrCode` → resolver registry described in the next section, which **is** central. Conflating the two is what made the older wording confusing:

- **no** central mapping from *proposal type* to *which keys it needs* — that lives with each producer;
- **one** central mapping from *attribute code* to *how to resolve a key of that kind* — that lives in `internal/infra/plan/attribute_resolvers.go`.

The shared submitter for technical proposals is:

```go
func SubmitTechnical(
    ctx context.Context,
    builder *Builder,
    proposer Proposer,
    cmd *raftcmdpb.Proposal,
    operations []WriteOperation,
    identity string,
) error
```

in `internal/infra/plan/submit_technical.go`. It never inspects the command body — the caller supplies the `WriteOperation` slice, coverage included, along with an `identity` string used in error messages. Callers whose apply path performs no cache-keyed reads pass an empty `Coverage` (or a nil one). `SubmitTechnical` owns the shared lifecycle that the bootstrap technical proposals and the events emitter's cursor updates used to duplicate: per-attempt reset of `Id`/`PredictedIndex`/`ExecutionPlan`, `Build`/`Run` with coercive loader release, Raft-acceptance and FSM-apply waits, and a bounded retry of `domain.ErrStaleProposal` up to `maxTechnicalStaleRetries` (5) before giving up. The two production triggers are `bootstrap.proposeTechnical` (`internal/bootstrap/propose_technical.go`) and `events.Emitter.proposeSinkUpdate` (`internal/application/events/emitter.go`), both thin wrappers that stamp their caller `identity` and delegate here. Note the package: the stale sentinel lives in `internal/domain`. The `plan` package exports no `ErrStaleProposal` — its own errors are `ErrCacheHorizonExceeded`, `ErrMarshalProposal` and `ErrAcquireProposalGuard`.

### Ordered preparation reads

From the RC.7 fresh-storage cutover, live scripted orders and reverts carry
`OrderTechnical.preparation_read_journal` for their preparation observations.
Direct orders can omit the journal or carry an empty `READY`. The FSM rejects missing evidence when
the handler reaches preparation, after retained idempotency outcomes and
applicable order checks. An intent-only proposal that reports a
serialized-size limit can reach idempotency lookup without executable orders.
Audit replay derives preparation from business intent.

Admission compiles the script and runs a single VM simulation against the
state predicted at this order's position in the batch. The preloads cover
the VM's reads and the existing volumes needed to apply postings.
`READY` journals the library selector observations, including absences,
followed by any VM balance and metadata reads. Admission also declares predicted account-metadata
destinations. Coverage declarations use one entry per distinct key.
The journal preserves the completed reads leading to a simulated business
failure. A completed `meta()` lookup with an absent or invalid value is
evaluated on the current state at apply. Numscript validates an `account` or
`asset` origin at the read, even when the script leaves that variable unused. A definitive VM failure is audited and
retained under the idempotency key when present. An I/O error during the lookup
leaves preparation incomplete and returns `PRELOAD_UNAVAILABLE` before
submission, including loader failures for a library selector or revert target.
An empty trace is valid for a static inline script.
Each entry contains separate XXH3-64 fingerprints of the typed key and its
observed value, each encoded in 8 little-endian bytes. The journal and coverage use the same attribute code and
canonical key. One-byte domain tags distinguish read keys (`0x01`) from read values
(`0x02`). A key fingerprint hashes its tag and attribute code followed by
the length-prefixed canonical key. An absent value
hashes only its tag. A present value also hashes its length-prefixed
observation, including the zero length for a present empty value. Each reader
supplies the value its operation consumes, such as the net balance for
`balance()` or the ordered postings for a revert.

Admission and apply read the same execution intent from
`CreateTransaction` and `ExecuteNumscript`. The intent identifies explicit
postings, inline Numscript or a library selector. They classify the producer
output by the original command and whether it emitted postings.
`ExecuteNumscript` can apply account metadata without creating a transaction,
and `CreateTransaction` requires postings. Admission adds eligible predicted
effects to its batch view. Apply classifies again after production on the
current covered inputs and owns the verdict and writes.

Admission and apply use the same library resolver. An exact selector reads
its content directly. A latest selector reads the greatest version first and
then its content. Admission reads Pebble and overlays earlier saves. Apply
reads its covered scope after idempotency, ledger and transaction-reference
checks. A changed pointer or content observation yields
`STALE_INPUTS_RESOLUTION` before following it.

The journal decoder validates the preparation envelope without inspecting
the order payload. The component that consumes an observation selects its
verification rule. Before accepting a success or an auditable failure,
including a failure that produces a skip, the FSM checks that the trace
was consumed under its verification rules and any preparation failure marker
was handled.
An independent business check can decide an order before its observations
are needed. After idempotency lookup and journal envelope validation, shared
ledger prerequisites read current covered state. Ledger apply checks deletion,
then loads the boundary, then checks whether the action may run in mirror
mode. An absent boundary returns `LEDGER_NOT_FOUND`. If a boundary exists
without a ledger row, dispatch receives a nil ledger reader and the action
keeps its own verdict. The FSM returns the ledger verdict and does not
require the handler's later observations to be consumed. A definitive
failure is audited and retained under a fresh idempotency key. A matching
retry replays the outcome without a second audit entry.

A successful ledger check leaves the journal available for the handler.
A transaction reference conflict or an already-reverted target can also
decide the order independently of preparation, including when a deferred
Numscript marker is present. If an explicit posting order continues past
its reference check, it rejects unused preparation evidence before
staging postings. If a revert reaches target verification, it requires a
`READY` journal with the target presence observation. An unhandled journal
rejects the proposal and
discards its staged effects without audit or a retained outcome.

The shared preparation attribute reader takes a local loader and a
projection of the observed value and its presence. Admission supplies its
preparation view. The FSM supplies a coverage-gated loader. A failed
lookup does not produce an observation. A revert records its target key
and presence. Admission uses the original postings separately to declare
coverage for the compensation. Apply verifies the presence of
`TransactionState` after the target and metadata checks
and before reading balances for the compensation. Ledger prerequisites use
current covered state directly and do not add a preparation observation.

The ordered read sequence and each observation projection are part of the
Raft apply contract. When evolving which attributes a handler reads, review
whether previously written journals remain replayable and how the decoder
will select the corresponding verification rules for supported entries.

Admission predicts reference conflicts and repeat reverts in the view
formed by storage and preceding orders. A transaction reference present in
storage or guaranteed by an earlier order stays occupied on every path
that reaches the next order. An earlier order carrying that reference
either creates a transaction, skips the same conflict, or aborts the batch.
Execution whose output is metadata-only rejects a transaction reference.
When a conflict is predicted and the caller allows the skip, admission
stops before script preparation and supplies coverage for the apply
prerequisites and reference check. Apply owns the skip verdict.

An account metadata delete projects the key as absent regardless of whether
apply deletes an existing value or skips a missing key. Admission can fold
that effect without a separate presence read. Apply retains coverage for the
metadata key and account incarnation and decides from current state. If a
changed skip changes a later Numscript observation, the VM can use the
current covered inputs and requests re-admission before reading a newly
reached uncovered key.

The journal verifier starts in strict mode. A handler can switch to covered
verification after consuming its strict prefix. For a live `READY` Numscript,
the FSM switches when the script is available after verifying any library
selectors. It verifies the remaining trace during a single VM execution.
The remaining trace can be empty. The VM uses the current covered
values. If an observation changed, the VM may
take a different path using keys already covered for that order. A newly
reached key outside both the trace and coverage yields
`STALE_INPUTS_RESOLUTION` before it is read. An expected key missing from
coverage reaches the gate and yields `COVERAGE_MISS`. Applying a posting
reads the existing source and destination volumes, so both reads require
coverage. Admission and apply project Numscript postings to the same
debit and credit volume keys, including color. Both walk postings in VM
order and validate each amount against the Ledger representation before
visiting that posting. Admission keeps coverage for the valid prefix and
discards the predicted effects on a conversion failure. Apply checks and
stages each posting's volumes before the next conversion, so an earlier
posting's failure takes precedence. Both project volume pairs to signed
balances and preserve the distinction between absent and empty metadata.
Admission records coverage for the projected posting volumes. The FSM
checks the same volume keys before reading their accumulators. When a covered
VM input changes, an uncovered posting volume requests re-admission. If the
inputs match, that uncovered access reaches the coverage gate and yields
`COVERAGE_MISS`. The journal records observations, while the plan carries
coverage for the projected writes.

Admission and apply validate and project VM account metadata in VM order
and use the same merge with caller metadata. Caller values take precedence
on the same account and key. Admission uses that merged view for subsequent
`meta()` calls. Apply also checks the merged metadata against its limits.
Executions with covered reads also check destination coverage before
staging metadata writes.

An account-metadata assignment stages the new value directly. The indexer
gets the previous value from its reverse index. An execution with no VM
reads can stage the assignment without coverage for the metadata key.
Account incarnation checks still apply. An order that later calls `meta()`
on the same key needs coverage for its own read, even when the value comes
from an earlier write in the batch.

When an execution has journaled VM reads, apply checks the declared
account-metadata destinations. A changed input can make an uncovered
script-generated assignment request re-admission. With matching inputs,
an undeclared metadata key yields `COVERAGE_MISS`. Otherwise the FSM stages
the covered assignment.

A trace mismatch without an observed change or a malformed entry reached
by the verifier yields `INVALID_EXECUTION_PLAN`. Uncommitted rejections
discard staged writes and leave audit and idempotency outcomes untouched.

RC.7 always journals the selector reads of unresolved library references,
including the final absent pointer or content. After a matching absence,
apply consumes the entire journal before returning `NUMSCRIPT_NOT_FOUND`.
Deferred planning failures carry their selector reads and the exact prefix
of preparation reads completed before the failure. After the usual prologue,
the FSM repeats compilation and, if compilation succeeds, runs the VM
without staging its effects. It can return the reproduced failure after
consuming the entire journal. An input or sequence mismatch and a script
that now succeeds return `STALE_INPUTS_RESOLUTION`. A malformed
journal entry returns `INVALID_EXECUTION_PLAN`. A matching call whose key is
undeclared propagates `COVERAGE_MISS` from the coverage gate.

An unavailable preparation read returns retryable `PRELOAD_UNAVAILABLE`
at admission, before submission. No proposal reaches the FSM to replay a
retained outcome or audit a business failure on that attempt.

Admission records at most 16,384 reads in one scripted order and 524,288
across the scripted orders in a batch. Each completed call takes 34 wire
bytes, including framing. These limits count repeated reads of the same key. Repeated postings to the
same keys consume coverage once per key and do not consume the read budget.
When the next call would exceed a limit, admission records
`READ_LIMIT_EXCEEDED` with the size, limit, and unit. The static compilation
pass has already checked the batch. Admission continues preparing later
orders only if this order carries a transaction reference and opts into
skipping on its conflict. The FSM first checks
idempotency, processes earlier orders, and evaluates the scripted order's
ledger and transaction-reference prologue. If it reaches preparation, it
returns `EXECUTION_PLAN_TOO_LARGE` for the batch, discards staged writes,
and leaves the audit chain and the key untouched. The limit applies to the
work done in that admission attempt. Apply does not recheck the inputs of the
interrupted preparation when it reaches the limit marker. A new submission
can prepare against newer state.

The proposal producer limits the serialized payload to 64 MiB minus 4 KiB
to leave room for the predicted index and transport envelopes. If a keyed
batch exceeds this limit or the attribute-count limit, admission rebuilds
once with its original business intent, only its idempotency preload, and an
`ExecutionBatch.plan_limit_exceeded` marker. The FSM processes the key using
the normal hash, expiry and conflict checks. A key miss returns
`EXECUTION_PLAN_TOO_LARGE` before order processing, without audit or a frozen
outcome. The reduced batch must also fit the transport envelope. An unkeyed
oversized batch fails at admission.

## Layers 2 and 3 — resolution and loading (typed)

`internal/infra/plan/attribute_resolvers.go` holds a `map[byte]attrResolver`, with **13** registered `dal.SubAttr*` codes:

`SubAttrLedger`, `SubAttrBoundary`, `SubAttrVolume`, `SubAttrReference`, `SubAttrSinkConfig`, `SubAttrNumscriptVersion`, `SubAttrNumscriptContent`, `SubAttrTransaction`, `SubAttrMetadata`, `SubAttrPreparedQuery`, `SubAttrLedgerMetadata`, `SubAttrIndex`, `SubAttrAccountIncarnation`.

Each is a `protoAttrResolver[T]` carrying its `attrCode`, `typeName`, `cache`, `loader`, `getValue` and `bloom`. The generic `Coverage.Attributes` key — the `attrCode` byte — is what selects the resolver, and from there everything is typed again.

The bloom filter is consulted **here**, at the resolution layer, not below it: `bloom` is a field on the resolver, and it is held as a closure rather than a captured pointer because `bloom.FilterSet` is swappable across the ledger's lifetime.

`internal/infra/preload/loader.go` defines the typed loading layer. `Loaders`, built by `preload.NewLoaders()`, has **13 named fields** — one per attribute type, each an `*AttributeLoader[T]`:

`Volumes`, `References`, `Ledgers`, `Boundaries`, `SinkConfigs`, `AccountMetadata`, `NumscriptVersions`, `Transactions`, `NumscriptContents`, `PreparedQueries`, `LedgerMetadata`, `Indexes`, `AccountIncarnations`.

This is the surviving typed shape, and `loader.go` (plus its test) is the entire package — the loaders are the only thing `internal/infra/preload` contains. Everything upstream of them, including the parallel resolution that drives them, lives in `internal/infra/plan`.

The division of labour between the two layers is easy to get wrong: **the loader never touches the attribute cache.** The hit/miss verdict is taken above it, in the `plan` package — `resolveCoverage` asks `AttributeCache.CheckCache(nextIndex, id)` (`internal/infra/plan/resolve.go`) and only on a miss hands the loader a Pebble-`Get` closure. `loader.go` holds no cache reference at all; the only cache-derived thing it sees is a `cacheEpoch` scalar.

Each loader then:

1. **single-flights** the load per key (`loading map[attributes.U128]chan struct{}`), so concurrent proposals resolving the same key perform one Pebble read and observe the same value;
2. **memoizes** the loaded value (`loaded map[attributes.U128]*loadedEntry[T]`), validity keyed by `validFor(boundary, cacheEpoch)`, so a later proposal in the same generation reuses it;
3. **shards its own two maps** 256 ways, keyed by `U128.Lo()`, to avoid mutex contention — the sharding is over the loader's maps, not over the cache.

`Release()` deletes the memoized entry — it does **not** decrement a refcount, and it **evicts nothing** from the attribute cache, whose entry survives for as long as the rotation policy allows.

### `MirrorPreload` — two functions, one name

The **FSM-facing** entry point is on `CacheSnapshotter` (`internal/infra/state/cache_snapshotter.go`):

```go
func (s *CacheSnapshotter) MirrorPreload(
    batch *dal.WriteSession,
    gen0Byte, gen1Byte byte,
    attrID *raftcmdpb.AttributeID,
    attrCode byte,
    value *raftcmdpb.AttributeValue,
) error
```

It populates **both** in-memory generations and mirrors to `BucketZoneCache` (`0x02`) at both byte positions. `attrCode` picks the slot; `value.raw_value` carries the vtproto-marshalled bytes; `attrID` carries the U128 plus the xxh3 collision tag.

There is **also** a slot-level `MirrorPreload` on `protoSnapshotSlot[V]` — the inner call the `CacheSnapshotter` method dispatches to once `attrCode` has selected the slot. It takes the two generation bytes, the `attrID` and the marshalled bytes directly, with no `attrCode` and no `*raftcmdpb.AttributeValue`, because the slot already knows its own type.

The discriminator between them: **only the `CacheSnapshotter` method takes `attrCode`.** A signature without `attrCode` is the slot-level call, and it is not what `Machine.Preload` invokes.

## The `ExecutionPlan` handoff

`Builder.Build(aggregate *Coverage, operations []WriteOperation) (*BuildResult, error)` (`internal/infra/plan/builder.go`) resolves the aggregate and produces the `ExecutionPlan` the proposal carries. `Builder.Run(...)` (`internal/infra/plan/runner.go`) drives the whole propose sequence around it.

`ExecutionPlan` (`misc/proto/raft_cmd.proto:756`):

| Field | Meaning |
|-------|---------|
| `fixed64 lastPersistedIndex = 1` | cache-generation boundary index computed at propose time from the *predicted* next Raft index (`cache.BoundaryIndex(nextIndex, GenerationThreshold)`, `internal/infra/plan/builder.go`); `Machine.Preload` requires it to equal the base index of Gen0 or Gen1, else the seeds would target a generation that no longer exists (hard error + `assert.Unreachable`). Despite the name it is **not** a persistence cursor — that is `Machine.LastPersistedIndex()`, an unrelated value. |
| `fixed64 cache_epoch = 2` | cache epoch at admission time; the FSM rejects on mismatch |
| `repeated AttributeCoverage attributes = 3` | the resolved coverage entries |
| `repeated ReloadIdempotencyKey idempotency_keys = 4` | the separate idempotency channel |

### `AttributeCoverage` — seed vs coverage-only

`AttributeCoverage` (`misc/proto/raft_cmd.proto:793`) carries `AttributeID id = 1`, `uint32 attr_code = 2`, an **optional** `AttributeValue value = 3`. The optionality of `value` is the whole distinction:

- **`value` set ⇒ seed.** The key was a cache miss at admission and the Pebble load hit, so the entry carries the value and the FSM seeds the cache through `MirrorPreload`.
- **`value` nil ⇒ coverage-only.** The entry authorises the read but writes nothing. No preemptive promote pass is needed: `AttributeCache.Get`'s gen0→gen1 fallback handles the read, and `KeyStore.Tombstone`'s lazy Gen0-tombstone fabrication handles the delete.

`AttributeValue` holds `bytes raw_value = 1`. The value is type-erased on the wire, and the FSM dispatches typed unmarshal through the parent entry’s `attr_code`. Coverage-only entries carry no value.

### `coverage_bits`, computed per operation at marshal time

`bitsForNeeds(needs *Coverage, plans []*raftcmdpb.AttributeCoverage) []byte` and `bitsForNeedsWithIndex(...)` (`internal/infra/plan/coverage_bits.go`) turn one operation's `Coverage` into a packed bitset over `ExecutionPlan.attributes`.

`Builder.Run` assigns the result onto each operation's `Target` **immediately before every marshal** — the happy path and the rare rebuild under the proposal guard alike. Bit positions must be re-resolved at marshal time because the `ExecutionPlan` is only finalised after `Build` and may be swapped out on a rebuild; a bitset computed once and reused would index into the wrong plan.

The bitset lives on `OrderTechnical` (`misc/proto/raft_cmd.proto:64`) and `TechnicalUpdate` (`misc/proto/raft_cmd.proto:486`) — **not** on the order body. That move was EN-1558: technical execution data is kept out of the audit hashes, so stamping `coverage_bits` does not disturb the business-intent bytes the audit chain binds.

### `PredictedIndex` and the proposal guard

Between the moment a producer resolves `(key=K, value=V)` and the moment the FSM applies the proposal at Raft index `I`, another proposal may mutate `K`. The preloaded `V` would then be stale at apply.

`Proposal.SetPredictedIndex(index)` (`internal/infra/node/proposal.go`) stamps the expected index onto the already-marshalled proposal by appending the raw wire encoding of `Proposal.predicted_index` (a `fixed64`, under the field number read from the descriptor at init rather than a hardcoded literal); it is a no-op when the index is 0. Appending raw bytes avoids re-marshalling a possibly-megabyte `Proposal` while holding the proposal lock. The full proposal is first marshalled with `PredictedIndex = 0` outside the lock on both the common and no-preload paths. After the guard is acquired, `SetPredictedIndex` appends the bounded field. If the guard detects a boundary shift, the rebuilt command is re-marshalled under the guard and the same `SetPredictedIndex` patch is then applied to the rebuilt bytes.

At apply, the FSM compares the predicted index against the actual one. A mismatch means the observed cache state may no longer hold, so the proposal is rejected with `ErrStaleProposal` and the producer rebuilds and retries.

## Idempotency keys are a separate channel

Idempotency keys are declared through `Coverage.AddIdempotencyKey` but are **not** a cache attribute:

- They are **loaded** in `Builder.Build` as a dedicated slot running in parallel with the per-`attrCode` resolver slots. That slot opens its own `store.NewReadHandle()` and reads Pebble directly — **no bloom filter, no dual-generation cache**.
- They are emitted as `[]*raftcmdpb.ReloadIdempotencyKey` and ride on `ExecutionPlan.idempotency_keys`, deliberately outside the `AttributeCoverage` list so the wire makes the distinction visible.
- At apply they go to the dedicated `IdempotencyStore`, not the attribute cache — hence "Reload" rather than pre-load — and the coverage gate does not track them.

`Builder.Run`'s **no-preload fast path** (`runWithoutPreload`, taken whenever `AttributeKeysCount() == 0`) strips `attributes` and `cache_epoch` from the plan but deliberately keeps `IdempotencyKeys`. This is the path an **idempotency-only proposal** actually takes, not the proposal-guard rebuild: `AttributeKeysCount` excludes idempotency keys (`internal/infra/plan/coverage.go`), so a proposal declaring no cache reads has a zero count and never reaches the guard's revalidation at all. Treating "no attribute coverage" as "no plan to apply" would drop the keys and let a duplicate order apply twice.

## Cache horizon and cache epoch

`ExecutionPlan.cache_epoch` is stamped at admission time on any plan that carries attribute coverage. The FSM rejects such a proposal when its epoch does not match the current one — a mismatch means the cache was reset in between, so nothing the plan resolved can be trusted.

The gate is therefore scoped, not universal: a proposal that reads nothing from the cache carries no `cache_epoch` at all, because `runWithoutPreload` strips it along with `attributes` (see the no-preload fast path above). That is deliberate — an idempotency-only proposal resolved nothing the reset could invalidate, so letting a cluster-config cache reset between `Build` and apply reject it would fail a proposal that is still perfectly valid.

The related question of whether the proposal's target index is still within cache reach at all is answered on the admission side; see [admission cache horizon](../admission/admission-cache-horizon.md) rather than duplicating the rules here.

## Putting it together

```mermaid
sequenceDiagram
    participant P as Producer<br/>(admission / mirror / ...)
    participant B as plan.Builder
    participant C as Cache<br/>(infra/cache)
    participant Peb as Pebble
    participant FSM as FSM apply

    P->>P: build per-operation plan.Coverage
    P->>P: aggregate = Merge(all per-operation Coverage)
    P->>B: Build(aggregate, []WriteOperation)
    loop per active attrCode (parallel)
        B->>C: resolver: Gen0 → Gen1
        alt cache miss
            B->>Peb: bloom-checked Get
        end
    end
    opt IdempotencyKeys present
        B->>Peb: dedicated slot, own read handle (no bloom, no cache)
    end
    B-->>P: BuildResult (ExecutionPlan + loader cleanup token)
    P->>P: Run: bitsForNeeds → coverage_bits per operation
    P->>P: marshal — outside the critical section
    P->>B: AcquireProposalGuard: lock IndexTracker, re-check Gen(nextIndex)
    B-->>P: ProposalGuard
    P->>P: Proposal.SetPredictedIndex(TrackerNext()) (bounded patch under the lock)
    alt boundary shifted between Build and guard (rare)
        B-->>P: rebuilt ExecutionPlan → re-apply bits, re-marshal with index zero
        P->>P: Proposal.SetPredictedIndex(TrackerNext())
    else common path
        P->>P: Proposal.SetPredictedIndex(TrackerNext()) onto the pre-marshalled buffer
    end
    P->>P: Propose under the guard
    Note over P,FSM: Raft commit (no Pebble reads on the hot path)
    FSM->>FSM: checkStaleProposal: predictedIndex == raftIndex? cache_epoch match?
    alt mismatch
        FSM-->>P: ErrStaleProposal — rebuild and retry
    else match
        FSM->>FSM: Machine.Preload: pre-validate ALL AttributeCoverage
        alt entry carries a value
            FSM->>C: MirrorPreload → both generations + BucketZoneCache mirror
        else coverage-only
            FSM->>FSM: authorize the read, write nothing
        end
        FSM->>C: Scope.GetX(...) gated by coverage_bits
        Note over FSM,C: see coverage-gate.md
    end
```

The phase order in the diagram is load-bearing, and the code calls it out: `checkStaleProposal` runs **before** `Preload` (`internal/infra/state/machine.go`, with an explicit *"Phase ordering matters"* comment). A stale proposal must be rejected before it can seed the cache. Note also that `checkStaleProposal` gates **both** `predicted_index` and `cache_epoch` — the two are one gate, not two.

`Machine.Preload(executionPlan *raftcmdpb.ExecutionPlan, batch *dal.WriteSession, genByte byte) error` (`internal/infra/state/machine.go`) validates **every** `AttributeCoverage` entry before restoring idempotency or performing the first `MirrorPreload`. It checks the full `uint32` attribute code before narrowing to the cache slot byte, the 16-byte ID, duplicate `(code, ID)` entries, and each seed's typed encoding and existing cache tags in both generations. The generation boundary is checked before idempotency restoration when attributes are present. This ordering ensures a malformed late entry cannot leave valid earlier seeds or idempotency keys partially installed. Idempotency-only plans still restore their keys without a generation boundary.

Admission's coverage-bit construction also checks that every declared attribute need resolves to a plan entry with the expected tag. A missing need or mismatched tag aborts proposal submission instead of silently omitting the coverage bit.

## Where enforcement happens

Preload establishes declarations. `Scope.CheckCoverage` enforces them at apply
through `gatedScope`: `NewScope(bits)` supplies the per-order read horizon and
`NewProposalScope()` admits every declared plan for proposal-wide account-date
updates. Neither path authorizes undeclared keys. See the
[coverage gate](coverage-gate.md) for validation and rejection rules.
