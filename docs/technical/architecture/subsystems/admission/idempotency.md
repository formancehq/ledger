# Idempotency Keys

## Overview

Idempotency keys provide a mechanism to safely retry requests without risking duplicate operations. When a client includes an idempotency key with a request, the system guarantees that the operation will only be executed once, even if the request is sent multiple times.

Idempotency keys are stored under the dedicated `BucketZoneIdempotency` zone (`0x05`) with an in-memory bridge map for inter-proposal visibility. They are not part of the shared attribute/cache system.

## Key Characteristics

| Characteristic | Description |
|----------------|-------------|
| **Scope** | System-level (not per-ledger) |
| **Uniqueness** | Keys must be globally unique across all ledgers |
| **Hash verification** | Content is hashed (BLAKE3) to detect conflicts |
| **Persistence** | Stored under `[0x09][bucketID BE8][0x05][0x01]` (`BucketZoneIdempotency` + `SubIdempKeys`) with a time index at `[0x09][bucketID BE8][0x05][0x02]` (`BucketZoneIdempotency` + `SubIdempTimeIdx`) |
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
key of any greatest version admission observed. It plans no script dependencies
and records the selector reads through the final absence in the order's
preparation journal. A matching absence produces a definitive refusal.

At apply, the idempotency lookup runs first. A matching live key replays its
outcome without an audit entry. Otherwise `processCreateTransaction` resolves the
selector from the covered cache entries and returns `NUMSCRIPT_NOT_FOUND`, with
the name and, for an exact or observed version, the version. The failure audit
records the attempted orders, and a keyed refusal is frozen like any other
definitive failure. Earlier apply checks keep their precedence: a retry with a
new key on a deleted ledger is refused `LEDGER_DELETED`. Keyed and unkeyed
requests take the same path; the cost is one ordinary proposal and failure audit.

A save can commit between admission's read and apply, for example when it was
proposed but not yet applied locally. The journal detects that a covered key
has become present and returns `STALE_INPUTS_RESOLUTION` before script execution.
For an exact selector this happens at the content read. For a previously absent
`latest` pointer it happens before any content read. The rejection is retryable
and leaves no coverage miss, audit entry or frozen outcome. A retry re-admits,
resolves the saved script and plans it.

A reference that resolves can still fail planning, for example when the
request passes no value for a variable the script declares. Under an
idempotency key admission does not refuse that failure either. The script's
content is stored state: the version may have been missing on an earlier
attempt, with `NUMSCRIPT_NOT_FOUND` frozen under the key, and saved since. When
no balance or metadata read caused the failure, admission forwards the order
with a `REPLAN` preparation journal, for an exact selector and
for `latest`. The FSM replays a frozen key. Otherwise it
[re-plans the script](#replay-after-a-skipped-scripted-transaction) and returns
the failure admission observed, audited and frozen when it is definitive. An
incomplete storage read can use the
[`PRELOAD_UNAVAILABLE` path](#numscript-dependency-resolution-failures). An
unkeyed request keeps the fail-fast refusal for compile and argument errors.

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
FSM can skip. The FSM decides between the skip and the script's failure.
An unkeyed inline script that fails to parse, compile, or bind its arguments
is refused at admission even if admission predicts a skip.

Admission plans the script of every such order, whether or not it predicts the
skip. An order predicted to skip adds nothing to the batch effects that later
orders resolve against, but it carries its script coverage and preparation journal when forwarded.

When planning fails, admission forwards the order instead of refusing it:

- for a predicted skip, except an unkeyed inline parse, compile, or argument-binding failure;
- for a keyed order it does not predict to skip, on a failure it would
  otherwise refuse. An incomplete storage read can use the
  [`PRELOAD_UNAVAILABLE` path](#numscript-dependency-resolution-failures).
  The FSM still checks that order's reference before it fails it: a reference
  committed since admission skips the order, and only a free one returns
  `PRELOAD_UNAVAILABLE`.

Two failures are never forwarded: a host-context error (the request was
cancelled or timed out) and a recovered Numscript panic, which must surface
loudly. Admission refuses both, whatever the skip prediction or key.

The forwarded order carries a `REPLAN` preparation journal. Its
coverage holds the keys planning read before it failed, and
`preparation_read_journal` binds the completed reads, including library selector reads. An unkeyed order that admission
does not predict to skip keeps the fail-fast refusal: no outcome is retained
for it.

At apply, the idempotency lookup runs first. A matching live key replays its
outcome without an audit entry. Otherwise `processCreateTransaction` runs its
usual checks: ledger deletion, then the reference. An existing reference skips
the order. Past the reference check, `replanFailedScript` repeats compilation and, if
compilation succeeds, runs the VM against the order's coverage without staging
effects:

| Apply-time planning | Outcome |
|---|---|
| Fails after consuming the preparation journal | That failure. A definitive failure is audited and frozen under the key. A failure that cannot be committed, such as an unclassified compile error or a recovered library panic, rejects the batch without an audit entry and leaves the key free, as at admission. |
| Observes a changed value or call sequence | `STALE_INPUTS_RESOLUTION`: retryable, no audit entry, nothing frozen |
| Makes a matching journaled call for an undeclared key | `COVERAGE_MISS`: coverage contract violation |
| Succeeds | `STALE_INPUTS_RESOLUTION`: admission's failure no longer holds |

Planning is a function of the script, its variables and the values it reads.
Matching calls and values reproduce the failure admission observed. Apply
checks each call before lookup, then lets the coverage gate authorize the
lookup. A retry after a stale rejection re-admits against current state.

An exhausted preparation budget forwards a terminal limit at that order's
preparation step. A batch that grows beyond the serialized size limit on a
retry keeps its original orders and preloads only the idempotency key.
Both paths preserve the retained result. See the [preparation limits](../fsm/preload.md#ordered-preparation-reads).

The marker is an internal Raft field that RC.6 voters ignore, and RC.6 voters
fail a `PRELOAD_UNAVAILABLE` order before its reference check, so the change
relies on the RC.6 to RC.7 stopped upgrade; see
[the upgrade note](../../../../ops/upgrades.md#skipped-script-replay-recovery).

## Numscript Dependency-Resolution Failures

Admission compiles the script and simulates its VM execution to prepare
coverage for the FSM. It uses the script origin and the cause of a planning
failure to choose whether to forward the order.

- A storage read error can leave preparation incomplete. Admission can forward
  a retryable `PRELOAD_UNAVAILABLE` under a key or when it predicts a reference
  skip. The FSM can first replay a retained outcome or apply the skip.
- Completed reads can lead to VM business failures such as a missing or invalid
  `meta()` value or a negative balance read as a `monetary` value. Admission
  proposes the covered order. The FSM uses current inputs and audits a
  definitive business refusal, retaining it under the key when present.
- An unkeyed inline parse, compile, or argument-binding failure is returned
  before proposal, including when admission predicts a reference skip.
  Under a key, deferred planning preserves the retained outcome and eligible
  reference skip for a library reference or a skippable order.
- A recovered Numscript panic or canceled host context stays an admission
  failure.

For deferred planning, the FSM verifies the recorded observations through the
covered scope. A matching definitive failure is audited and retained. A
mismatch or a newly successful preparation requires another admission.

### Failures reached through a state read

After a completed balance or metadata read, a VM business failure produces an
`EXECUTION_READY` order with the observed coverage. The FSM first looks up the
idempotency key and runs the order's prologue. A fresh request executes using
current covered values. For example, a completed lookup that finds an absent
`meta()` value can succeed on the same attempt if the value is present at apply
and the resulting accesses are covered. A definitive refusal is audited and
retained under the key. A deferred planning failure, such as a compile error
in a keyed library reference, instead uses strict `REPLAN` verification.


## TTL and Eviction

### Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--idempotency-ttl` | `24h` | Seeds the *desired* idempotency TTL in the cluster policy (0 = no expiration; a positive value must be at least `1µs`) |
| `--idempotency-eviction-interval` | `60s` | How often the leader proposes eviction |

`--idempotency-ttl` is node-local admission-side configuration: it names the desired TTL that the reconciler proposes into the Raft-replicated [cluster policy](../fsm/deterministic-fsm.md#36-raft-replicated-cluster-policy). The FSM never reads the flag during apply. Instead, each apply freezes the outcome's absolute `expires_at` once, from the TTL in the committed policy (`FSMState.ClusterPolicy.IdempotencyTtlMicros`), as `created_at + ttl` (0 = never; overflow saturates). Because the expiry is stamped from committed state and stored on the outcome, every node computes the same value and the expiry decision (`IsExpired`) reads no node-local configuration — the FSM-determinism requirement. Changing the TTL is a cluster-policy revision bump, not a boot-config change, so it needs no `--unsafe-skip-config-validation`. Each applied revision is audited, so the checker verifies every frozen `expires_at` against the TTL in force at its audit sequence.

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
[0x09][bucketID BE8][0x05][0x01][key_hash 16 bytes]                -> IdempotencyKeyValue protobuf
[0x09][bucketID BE8][0x05][0x02][expires_at BE 8 bytes][key_hash 16 bytes]  -> empty (time index for eviction scan; never-expiring outcomes are omitted)
```

The key hash is a 16-byte BLAKE3 truncation of the idempotency key string.

### In-Memory Bridge

An in-memory map (`IdempotencyStore`) bridges state between consecutive proposals. A key written by proposal N must be visible to proposal N+1 even if N+1's preload ran before N was applied to Pebble.

```
Admission (preload) ─── direct Pebble Get ──> ExecutionPlan
                                                  │
FSM (apply) ─── in-memory map (bridge) ──────────>│
                │                                  │
                └── DerivedIdempotencyStore ───> Merge ──> Pebble [0x09][bucketID BE8][0x05][0x01]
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
