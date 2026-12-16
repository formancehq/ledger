# Idempotency Keys

## Overview

Idempotency keys provide a mechanism to safely retry requests without risking duplicate operations. When a client includes an idempotency key with a request, the system guarantees that the operation will only be executed once, even if the request is sent multiple times.

Idempotency keys are stored under the dedicated `ZoneIdempotency` zone (`0x05`) with an in-memory bridge map for inter-proposal visibility. They are not part of the shared attribute/cache system.

## Key Characteristics

| Characteristic | Description |
|----------------|-------------|
| **Scope** | System-level (not per-ledger) |
| **Uniqueness** | Keys must be globally unique across all ledgers |
| **Hash verification** | Content is hashed (BLAKE3) to detect conflicts |
| **Persistence** | Stored under `{0x05, 0x01}` (`ZoneIdempotency` + `SubIdempKeys`) with a time index at `{0x05, 0x02}` (`ZoneIdempotency` + `SubIdempTimeIdx`) |
| **TTL** | Set by the Raft-replicated cluster policy (default: 24h, 0 = no expiration); frozen per outcome as an absolute `expires_at` at write time |
| **Eviction** | Deterministic cleanup via Raft `IdempotencyEviction` commands |

## How It Works

### Request Flow

```mermaid
flowchart TD
    REQ[Request with Idempotency Key] --> CHECK{Key exists?}
    CHECK -->|No| PROCESS[Process request normally]
    PROCESS --> STORE[Store key + hash + sequence + created_at + expires_at]
    STORE --> RETURN[Return response]
    
    CHECK -->|Yes| EXPIRED{TTL expired?}
    EXPIRED -->|Yes| PROCESS
    EXPIRED -->|No| HASH{Hash matches?}
    HASH -->|Yes| CACHED[Return cached response<br/>Reference to original log]
    HASH -->|No| CONFLICT[Return conflict error]
```

### Hash Computation

When processing a request with an idempotency key:

1. **Hash computation**: The request content (excluding the idempotency key itself) is hashed using BLAKE3
2. **Storage**: The idempotency key maps to:
   - `LogSequence`: The global log sequence number of the original response
   - `Hash`: BLAKE3 hash of the request content
   - `CreatedAt`: HLC microsecond timestamp from the Raft entry
   - `ExpiresAt`: absolute HLC-microsecond expiry, frozen from the committed policy TTL (`created_at + ttl`; 0 = never)

The complete [`IdempotencyKeyValue` schema](../../../../../misc/proto/common.proto)
stores a contiguous success log range (`first_log_sequence`, `log_count`) or a
typed definitive failure, plus the content hash and creation/expiry timestamps.
It is not a single-log-only cache.

### Behavior Matrix

| Scenario | Result |
|----------|--------|
| New idempotency key | Process normally, store key |
| Same key + same content (within TTL) | Return reference to original log |
| Same key + different content (within TTL) | Return `idempotency key conflict` error |
| Same key (after TTL expiration) | Process normally (key treated as new) |
| No idempotency key | Process normally, no idempotency tracking |

Prepared-query updates carrying an explicit target are hashed independently of
the stored query's current target. Repeating the same target and filter with the
same key therefore follows the ordinary frozen-outcome path, even after the
query has been deleted or recreated. Changing either field produces a normal
idempotency-key conflict.

## Historical outcomes and checkpoint readiness

The FSM marks a replay explicitly in its transient `ApplyResult`. Admission
resolves the historical log references and retains that `Replayed` flag in
`domain.ApplyResult`; controllers must preserve both. The flag changes neither
persisted state nor business intent. The gRPC forwarding response carries it
as server-produced metadata so a follower cannot mistake a replay for a new
execution.

A replay is evidence of the original committed outcome, not a current resource
read. In particular, checkpoint-create retries return their historical success
after deletion and while the original call is still waiting for materialization.
They do not wait again or recreate anything. New creations retain the
[checkpoint lifecycle wait](../read-path/query-checkpoints.md#readiness-and-error-contract).

## Replay after metadata limits tighten

A retained outcome must remain recoverable when the committed metadata policy
becomes stricter than the original accepted payload. Otherwise a client whose
response was lost could see `METADATA_LIMIT_EXCEEDED` instead of its committed
success or definitive failure, despite retaining the original key and content.

Admission preserves authentication, signature, key-shape, structural validation,
write-readiness and safe preload construction. Metadata ceilings are mutable
replicated policy, so admission does not return a definitive limit verdict.
A safely prepared request follows the ordinary business-proposal path, including
its original orders and declared coverage. Internal mirror producers retain
their own pre-proposal checks and retry contract.

At apply, the existing FSM idempotency lookup runs before business handlers:

- A matching live key returns its frozen success or definitive failure with
  `Replayed`, without executing business orders or adding an audit entry.
- Live different content is an audited conflict and cannot replace the retained
  outcome.
- A missing, expired or evicted key is a new attempt. The handlers evaluate the
  policy committed before that proposal at its apply index. A definitive limit
  refusal discards the business WriteSet and commits a failure audit containing
  the attempted orders. A keyed failure is frozen under the existing TTL rules.

A fresh refusal has no durable business effects or business logs. Handlers can
stage speculative mutations before later validation fails; those mutations are
discarded, while the failure audit and keyed outcome survive durable commit.
Loosening policy later does not change a retained refusal. Maintenance, drain,
audit capacity and other existing readiness/apply gates retain their precedence.
Earlier structural or preparation errors still need not reach the FSM; this
change does not provide a general replay bypass for admission failures.

Raft orders an original and retry by proposal submission, even if the original
is still awaiting apply. The retry waits for its own durable apply before
returning the earlier frozen outcome. If it is proposed first, it is the first
attempt and evaluates the policy at that index. There is no snapshot-only
missing-key decision or reservation outside the FSM.

The cost is the ordinary request-sized conversion, dependency discovery,
preload, hashing, proposal serialization and one Raft/WAL entry. A retry now
replicates its original business payload; a fresh policy refusal also stores it
in the failure audit. Transport caps bound submitted bytes; replicated metadata
ceilings govern business effects rather than limiting the bytes of a refused
proposal. Coverage can grow with request keys and script dependencies, as on
the existing path. No new history scan or lifecycle lock spans consensus.
Requests fitting policy keep their existing path. Cost-shape tests compare
ordinary proposal sizes before and after tightening; local benchmarks use real
FSM/Pebble state with an in-process proposer and do not measure network latency
or concurrent saturation.

This placement follows the [replicated-policy rule](validation.md#replicated-policy-refusals).
An admission-only barrier and snapshot lookup was rejected because a new policy
refusal would leave no audit evidence and its observed policy could be stale.
Using the existing handlers changes no committed-entry interpreter, persisted
format, failure encoding or restore reconstruction.

## Replay after a referenced script is removed

A transaction can reference a Numscript library entry by name and selector
(`latest` or an exact semver). The library is mutable replicated state: deleting
a ledger purges it. A keyed retry of a committed reference must still return its
retained outcome, so admission does not refuse a reference it cannot resolve.

Admission forwards the business order unchanged, with the coverage the FSM
resolution reads: the exact content key, or the latest pointer plus the content
key of any greatest version admission observed. It plans no script dependencies,
binds no input checkpoints and records the missing key, the exact
content key or the `latest` pointer, as an absence expectation of the order
(`AttributeCoverage.expected_absent_for_orders`).
This is not `preload_unavailable`: a refusal is definitive, not a retryable
preparation gap.

At apply, the idempotency lookup runs first. A matching live key replays its
outcome without an audit entry. Otherwise `processCreateTransaction` resolves the
selector from the covered cache entries and returns `NUMSCRIPT_NOT_FOUND`, with
the name and, for an exact or observed version, the version. The failure audit
records the attempted orders, and a keyed refusal is frozen like any other
definitive failure. Earlier apply checks keep their precedence: a retry with a
new key on a deleted ledger is refused `LEDGER_DELETED`. Keyed and unkeyed
requests take the same path; the cost is one ordinary proposal and failure audit.

A save can commit between admission's read and apply, for example when it was
proposed but not yet applied locally. The FSM then resolves the script, but
admission planned none of its reads:

the coverage gate finds the key the order expected absent present, and the
FSM returns `STALE_INPUTS_RESOLUTION` before executing the script: for an exact
selector on the content read, for `latest` on the pointer read, before any
content read. The gate rejects the read without recording a coverage miss, so
the unplanned script never executes. The rejection is retryable and leaves no
audit entry or frozen outcome. A retry re-admits, resolves the saved script and
plans it.

A reference that resolves can still fail planning, for example when the
request passes no value for a variable the script declares. Under an
idempotency key admission does not refuse that failure either. The script's
content is stored state: the version may have been missing on an earlier
attempt, with `NUMSCRIPT_NOT_FOUND` frozen under the key, and saved since. When
no balance or metadata read caused the failure, admission forwards the order
marked `OrderTechnical.numscript_planning_failed`, for an exact selector and
for `latest`. The FSM replays a frozen key. Otherwise it
[re-plans the script](#replay-after-a-skipped-scripted-transaction) and returns
the failure admission observed, audited and frozen when it is definitive. A
failure a state read caused keeps the
[`preload_unavailable` path](#numscript-dependency-resolution-failures). An
inline script that fails before any balance or metadata read is refused at
admission: its content is in the request, so every attempt fails the same way.
One that reads state first is
[forwarded too](#failures-reached-through-a-state-read). An unkeyed request
keeps the fail-fast refusal.

The placement follows the [replicated-state rule](validation.md#replicated-policy-refusals)
and the [terminal-verdict criterion](admission-terminal-verdicts.md).
The expectation is an internal Raft field that RC.6 voters ignore, so the change
relies on the RC.7 fresh-storage cutover; see
[the upgrade note](../../../../ops/upgrades.md#numscript-reference-replay-recovery).

## Replay after a skipped scripted transaction

A `CreateTransaction` or `ExecuteNumscript` that carries a `reference` and lists
`TRANSACTION_REFERENCE_CONFLICT` in `skippable_reasons` is skipped by the FSM
when the reference exists. The FSM checks the reference before it looks at the
script, so a skipped order commits whatever its script is. The reference
registry is mutable replicated state: deleting a ledger purges it. A keyed
retry of a batch that committed through such a skip must still return its
retained outcome, so admission does not refuse the script of a keyed order the
FSM can skip, nor of an order it predicts to skip. The FSM decides between the
skip and the script's failure.

Admission plans the script of every such order, whether or not it predicts the
skip. An order predicted to skip adds nothing to the batch effects that later
orders resolve against, but it carries its script coverage and input
checkpoints like any other planned order.

When planning fails, admission forwards the order instead of refusing it:

- for an order it predicts to skip, on any planning failure, keyed or not;
- for a keyed order it does not predict to skip, on a failure it would
  otherwise refuse. A state-dependent failure keeps the
  [`preload_unavailable` path](#numscript-dependency-resolution-failures).
  The FSM still checks that order's reference before it fails it: a reference
  committed since admission skips the order, and only a free one returns
  `PRELOAD_UNAVAILABLE`.

Two failures are never forwarded: a host-context error (the request was
cancelled or timed out) and a recovered Numscript panic, which must surface
loudly. Admission refuses both, whatever the skip prediction or key.

The forwarded order carries `OrderTechnical.numscript_planning_failed`. Its
coverage holds the keys planning read before it failed, and
`input_checkpoints` binds their values. An unkeyed order that admission
does not predict to skip keeps the fail-fast refusal: no outcome is retained
for it.

At apply, the idempotency lookup runs first. A matching live key replays its
outcome without an audit entry. Otherwise `processCreateTransaction` runs its
usual checks: ledger deletion, then the reference. An existing reference skips
the order. Past the reference check, the marked order is not executed.
`replanFailedScript` re-runs admission's planning (`DiscoverNumscriptDependencies`)
over the order's coverage:

| Apply-time planning | Outcome |
|---|---|
| Fails after matching every checkpoint in `input_checkpoints` | That failure. A definitive failure is audited and frozen under the key. A failure that cannot be committed, such as an unclassified compile error or a recovered library panic, rejects the batch without an audit entry and leaves the key free, as at admission. |
| Reads a value that breaks a checkpoint, fails before the last checkpoint, or reads a key the order did not declare | `STALE_INPUTS_RESOLUTION`: retryable, no audit entry, nothing frozen |
| Succeeds | `STALE_INPUTS_RESOLUTION`: admission's failure no longer holds |

Planning is a function of the script, its variables and the values it reads,
so the same values give the failure admission observed, with the same reason
and details. A read outside the declared keys can only follow a value that
changed. It is probed with `Scope.IsCovered`, not fetched, so it records no
coverage miss. A retry after a stale rejection re-admits against current state.

The marker is an internal Raft field that RC.6 voters ignore, and RC.6 voters
fail a `preload_unavailable` order before its reference check, so the change
relies on the RC.7 fresh-storage cutover; see
[the upgrade note](../../../../ops/upgrades.md#skipped-script-replay-recovery).

## Numscript Dependency-Resolution Failures

Idempotency keys also govern a narrower, forward-vs-terminate decision admission has to make while *preparing* a `CreateTransaction` order that references a Numscript script. Before a script's order can be proposed, admission statically discovers the accounts, assets, and metadata it depends on (`DiscoverNumscriptDependencies`, `internal/domain/processing/numscript/discover.go` — see [Numscript Library](../scripting/numscript-library.md)) so the FSM never has to touch Pebble to resolve them. When that discovery fails, admission must decide whether the failure is **deterministic** — the script could never have succeeded, no matter how many times it is retried — or **state-dependent** — current state caused it, and a different (or later) state might not. `Admission.classifyResolutionFailure` (`internal/application/admission/admission.go`) makes this call from two signals Ledger already owns; it never inspects error strings or Numscript internals. The error's kind refines one case: `convertNumscriptError` maps the library's public resolver error types to `ErrNumscriptExecution` (`NUMSCRIPT_EXECUTION_ERROR`, `KindPrecondition`) when the script, its vars, or the state it read caused the failure.

### The two signals

1. **Where the script comes from.** An inline script is part of the request: a retry carries the same text, so a failure no state read caused repeats on every attempt. A library reference, exact or `latest`, names stored state. An exact version's content never changes once saved, but the version can be missing on one attempt and present on the next, and `latest` can move to a newer version. A keyed attempt made while the version was missing froze `NUMSCRIPT_NOT_FOUND`, so a later failure of the same request must reach the FSM dedup gate.
2. **Read-attempt provenance.** `CheckpointStore.MutableReadAttempted()` (`internal/domain/processing/numscript/checkpoint_store.go`) reports whether resolution delegated any balance/metadata lookup to the inner store before failing — **including a lookup that itself returned an error**. This is carried out of `DiscoverNumscriptDependencies` through the typed `DependencyResolutionError` (`internal/domain/processing/numscript/resolution_error.go`). The presence of checkpoints only records successful reads, so it cannot distinguish an unattempted read from a failed read.

### Decision flow

```mermaid
flowchart TD
    FAIL[Planning fails] --> LOUD{Recovered Numscript panic,<br/>or context canceled /<br/>deadline exceeded?}
    LOUD -->|Yes| LOUD1[Surface loudly<br/>never forwarded]
    LOUD -->|No| SKIP{Skip on the transaction<br/>reference predicted?}
    SKIP -->|Yes| REPLAN["Forward: numscript_planning_failed<br/>(FSM skips or re-plans)"]
    SKIP -->|No| KEY{Idempotency<br/>key present?}
    KEY -->|No| TERM1[Terminate: fail fast]
    KEY -->|Yes| STATE{Caused by a state read?<br/>precondition or non-freezable failure<br/>after a mutable read,<br/>or non-freezable with no provenance}
    STATE -->|Yes| FWD["Forward: preload_unavailable<br/>(FSM replays, or PRELOAD_UNAVAILABLE)"]
    STATE -->|No| WHO{Library reference, order the FSM can skip<br/>on its transaction reference, or failure<br/>reached after a balance or metadata read?}
    WHO -->|Yes| REPLAN
    WHO -->|No: inline script,<br/>no state read| TERM2[Terminate:<br/>surface the real cause]
```

`classifyResolutionFailure` covers the middle of that flow: it marks a failure a state read caused `preload_unavailable`, and returns every other failure as an error. `resolveScriptsAndEnrichNeeds` then applies the [terminal-verdict criterion](admission-terminal-verdicts.md): the error is admission's answer for an inline script the FSM cannot skip that read no balance or metadata value, and is forwarded with `numscript_planning_failed` for a library reference, an order the FSM can skip on its transaction reference, or a failure reached after such a read.

A recovered Numscript panic and context cancellation/deadline are surfaced loudly and never forwarded — they are "should not happen" or host-level conditions (invariant #7), not business outcomes with a frozen replay to preserve.

A freezable rejection (parse error, validation failure, not-found, already-exists, …) no state read caused is never marked `preload_unavailable`: no later state can change it, so a fresh key would loop on `PRELOAD_UNAVAILABLE` (EN-1557). Asset scaling (`… with scaling through …`) is a member of that class worth calling out: resolution rejects it unconditionally, independent of any balance/metadata, yet a `balance()`/`meta()` var origin bound *before* the scaling statement is walked will already have set the read-attempt flag. `convertNumscriptError` therefore maps the one publicly-exposed deterministic sentinel (`numscriptlib.ErrScalingNotSupported`) to the freezable `ErrNumscriptScalingUnsupported` (`KindValidation`), so it is classified before the provenance signal is consulted. Under a key, that earlier read still decides whether planning reaches the scaling statement, so the order is forwarded for [re-planning](#failures-reached-through-a-state-read), never as `preload_unavailable`.

A Numscript execution failure (`NUMSCRIPT_EXECUTION_ERROR`) is freezable but `KindPrecondition`: amounts, portions, accounts and assets can come from `balance()` or `meta()`, so the same script and vars may succeed against other state. Under an idempotency key, one raised after a mutable read is therefore state-dependent and forwarded as `preload_unavailable`. Terminating it would deny the replay of a key whose original attempt succeeded before the state changed (for example a `meta()`-referenced key deleted since). Without a key, or without a mutable read, it is returned as the execution error itself.

A mutable read attempted before failing — even one that itself errored — makes a non-freezable failure state-dependent. A *forced* balance query is not such a read: under force the resolver's store short-circuits to a synthetic max without consulting the value source, so it never sets the read-attempt flag (metadata reads consult real state even under force and still do); this keeps a forced `balance()` origin followed by a deterministic error from being misclassified as state-dependent and forwarded into an indefinite retry loop. When the failure is state-dependent: with an idempotency key, the order is stamped `PreloadUnavailable` on its `OrderTechnical` (the one field invariant #10 permits mutating post-acceptance) and forwarded, so the FSM can replay a frozen outcome if the batch is a retry. If it is not, the FSM fails the order at its position with the retryable, non-frozen `ERROR_REASON_PRELOAD_UNAVAILABLE`, after checking the transaction reference of an order that can skip on it. Without a key there is no frozen outcome to preserve, so admission fails fast instead.

A failure no state read caused is forwarded with `numscript_planning_failed` when the script is a library reference under a key. The FSM re-plans it over the keys admission declared and reaches the same failure, which it audits and freezes when it is definitive. For an inline script the FSM cannot skip, admission terminates immediately and surfaces the real Numscript cause when planning read no balance or metadata value.

### Failures reached through a state read

A failure that no state can change can still sit behind a state read. Planning the script below stops on the missing metadata while `cfg` has no `dest`, and reaches the scaling source once it has one:

```numscript
vars { account $dest = meta(@cfg, "dest") }
send [USD/2 100] (
  source = @bank with scaling through @pool
  destination = $dest
)
```

Take a keyed batch whose first order references a missing library script and whose second order is this script. While `dest` is absent, admission forwards the second order as `preload_unavailable`, and the FSM refuses the first order and freezes `NUMSCRIPT_NOT_FOUND` under the key. Once `dest` is set, refusing the scaling failure at admission would answer the retry with a validation error in place of the frozen outcome.

Under a key, admission therefore forwards with `numscript_planning_failed` every failure it would otherwise refuse when planning read state on the way (`failedAfterStateRead`). A resolution failure carries the read-attempt flag. A compile failure or a scope-qualified write is raised after resolution and carries none, so admission checks whether resolution returned any balance or metadata read dependency. The FSM replays a frozen key. Otherwise it [re-plans the script](#replay-after-a-skipped-scripted-transaction) and returns the failure admission observed, audited and frozen when it is definitive. Without a key, admission keeps the fail-fast refusal.

## TTL and Eviction

### Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--idempotency-ttl` | `24h` | Seeds the *desired* idempotency TTL in the cluster policy (0 = no expiration; a positive value must be at least `1µs`) |
| `--idempotency-eviction-interval` | `60s` | How often the leader proposes eviction |

`--idempotency-ttl` is node-local admission-side configuration: it names the desired TTL that the reconciler proposes into the Raft-replicated [cluster policy](../fsm/deterministic-fsm.md#36-raft-replicated-cluster-policy). The FSM never reads the flag during apply. Instead, each apply freezes the outcome's absolute `expires_at` once, from the TTL in the committed policy (`FSMState.ClusterPolicy.IdempotencyTtlMicros`), as `created_at + ttl` (0 = never; overflow saturates). Because the expiry is stamped from committed state and stored on the outcome, every node computes the same value and the expiry decision (`IsExpired`) reads no node-local configuration — the FSM-determinism requirement. Changing the TTL is a cluster-policy revision bump, not a boot-config change, so it needs no `--unsafe-skip-config-validation`.

The policy stores whole microseconds. Boot validation rejects a positive TTL below `1µs`, because truncation would turn it into the `0` never-expire sentinel.

### Eviction Mechanism

Expired idempotency keys are cleaned up via a dedicated Raft command (`IdempotencyEviction`):

1. The leader periodically takes `cutoff = now` (wall-clock) and scans the time index — keyed by `expires_at` — for entries whose `expires_at <= cutoff`, embedding their key hashes in the proposal
2. All nodes apply the eviction deterministically: delete exactly the pre-scanned hashes from the in-memory map + Pebble, guarding against evicting a still-live or never-expiring entry named by a stale scan
3. The cutoff and hashes are embedded in the Raft proposal, so all nodes agree on exactly what to evict and the apply path performs no Pebble reads
4. No race conditions: eviction is serialized with business proposals in the FSM

### Memory Bounds

The bridge retains live outcomes for their TTL, not only until the next eviction
tick. At a sustained rate of `r` new keys per second and retention `T`, expect
roughly `r × T` live entries, plus expired entries waiting for bounded eviction.
With the default 24-hour TTL, 1,000 new keys/s implies about 86.4 million retained
outcomes before accounting for backlog. Actual memory depends on hash, outcome,
key and map overhead; failure payloads vary in size. TTL zero has no expiration
bound. Eviction interval alone is not a memory-capacity limit.

## Storage Architecture

### Pebble Layout

```
[0x05][0x01][key_hash 16 bytes]                -> IdempotencyKeyValue protobuf
[0x05][0x02][expires_at BE 8 bytes][key_hash 16 bytes]  -> empty (time index for eviction scan; never-expiring outcomes are omitted)
```

The key hash is a 16-byte BLAKE3 truncation of the idempotency key string.

### In-Memory Bridge

An in-memory map (`IdempotencyStore`) bridges state between consecutive proposals. A key written by proposal N must be visible to proposal N+1 even if N+1's preload ran before N was applied to Pebble.

```
Admission (preload) ─── direct Pebble Get ──> ExecutionPlan
                                                  │
FSM (apply) ─── in-memory map (bridge) ──────────>│
                │                                  │
                └── DerivedIdempotencyStore ───> Merge ──> Pebble [0x05][0x01]
```

### Preloading

During admission, idempotency keys are loaded directly from Pebble (no bloom filter, no dual-generation cache). The loading happens in `Builder.Build` (`internal/infra/plan/builder.go`) as a dedicated slot running in parallel with the per-`attrCode` resolver slots, opening its own read handle and emitting a `ReloadIdempotencyKey` on a dedicated channel of `ExecutionPlan` (separate from the `AttributeCoverage` channel that drives the coverage gate):

```go
value, err := state.LoadIdempotencyKey(reader, ik.Key)
if err != nil {
    results[i].err = err
    return
}

if value != nil {
    keys = append(keys, &raftcmdpb.ReloadIdempotencyKey{
        Key:   ik.Key,
        Value: value,
    })
}
// ...
// The slot stores `keys` on its resolveResult; Build then folds every
// slot's result into the plan:
//     executionPlan.IdempotencyKeys = append(
//         executionPlan.IdempotencyKeys, results[i].resolve.idempotencyKeys...)
```

## API Usage

### HTTP API

Include the idempotency key in the `Idempotency-Key` HTTP header:

```bash
curl -X POST http://localhost:9000/v3/my-ledger/transactions \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-request-id-123" \
  -d '{
    "postings": [
      {"source": "world", "destination": "bank", "amount": 100, "asset": "USD"}
    ]
  }'
```

### gRPC API

Include the idempotency key in `ApplyBatch.idempotency_key`; it identifies the
whole ordered batch, not an individual `Request`.

## Supported Operations

All write operations support idempotency keys:

| Operation | Endpoint | Idempotency Support |
|-----------|----------|---------------------|
| Create transaction | `POST /{ledger}/transactions` | Yes |
| Revert transaction | `POST /{ledger}/transactions/{id}/revert` | Yes |
| Save account metadata | `POST /{ledger}/accounts/{addr}/metadata` | Yes |
| Delete account metadata | `DELETE /{ledger}/accounts/{addr}/metadata/{key}` | Yes |
| Save transaction metadata | `POST /{ledger}/transactions/{id}/metadata` | Yes |
| Delete transaction metadata | `DELETE /{ledger}/transactions/{id}/metadata/{key}` | Yes |
| Create ledger | `POST /{ledger}` | Yes |
| Delete ledger | `DELETE /{ledger}` | Yes |
| Bulk operations (non-atomic, default) | `POST /{ledger}/bulk` | Per-element `ik`; `Idempotency-Key` header ignored |
| Bulk operations (atomic) | `POST /{ledger}/bulk?atomic=true` | Batch-level `Idempotency-Key` header; per-element `ik` ignored |

## Key Validation

| Rule | Limit | Error |
|------|-------|-------|
| Maximum length | 256 UTF-8 bytes | `VALIDATION` (HTTP 400 / gRPC `INVALID_ARGUMENT`) |

## Error Handling

### Conflict Error

When a conflict is detected (same key, different content, within TTL):

**HTTP Response:**
```json
{
  "errorCode": "IDEMPOTENCY_KEY_CONFLICT",
  "errorMessage": "idempotency key conflict: same key used with different request content"
}
```

**Status Code:** `409 Conflict`

### Best Practices

1. **Use unique keys**: UUIDs or composite keys (e.g., `{client-id}-{request-id}`)
2. **Be aware of TTL**: Keys expire after the configured TTL (default 24h)
3. **Don't reuse keys**: Even for "similar" operations
4. **Handle conflicts**: Investigate key reuse and the original outcome before
   submitting a different operation under a new key. Replacing the key is a new
   attempt and does not resolve an unknown earlier outcome.

## Related Documentation

- [Numscript Library](../scripting/numscript-library.md) — the versioning model behind selector mutability, and dependency discovery / resolution.
- [Admission Pipeline](pipeline.md) — where numscript resolution and coverage enrichment sit in the overall admission flow.
