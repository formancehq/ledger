# Admission Pipeline

## Overview

Admission (`internal/application/admission`) prepares proposals for the Raft proposer. Client `Apply` requests become audited execution batches; the leader's cluster-policy reconciler emits a separate operational-control payload. Both forms must be applicable deterministically on every replica.

In one sentence: **admission turns external requests into preloaded, structurally-validated, signed Raft proposals; the FSM decides refusals governed by mutable, Raft-replicated policy**.

For client `Apply`, admission verifies signatures, validates structure, and resolves the state needed before consensus. Internal policy reconciliation carries no client signature or business orders.

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant I as gRPC auth interceptor<br/>(auth_interceptor.go)
    participant G as gRPC handler<br/>(server_bucket.go)
    participant Ctrl as Controller<br/>(controller_default.go)
    participant A as Admission<br/>(admission.go)
    participant Pre as Preload<br/>(infra/preload, infra/plan)
    participant N as Node<br/>(infra/node)
    participant FSM as FSM<br/>(infra/state)

    C->>I: Apply(SignedApplyBatch)
    I->>I: Authenticate credentials + PeekBatch<br/>if parseable, authorize every embedded request
    I->>G: unverified request + authenticated caller state<br/>+ optional peeked batch size
    G->>G: If cluster-internal, adopt forwarded caller snapshot
    G->>Ctrl: ctrl.Apply(batch)
    Ctrl->>A: Admit(batch)
    A->>A: Resolve + validate caller capability
    A->>A: Health + maintenance check
    A->>A: Verify Ed25519 signature, unwrap batch
    A->>A: Read committed policy snapshot
    A->>A: Convert requests → orders
    A->>A: Extract preload Coverage and select proposal capabilities
    A->>A: Resolve numscript + enrich Coverage
    A->>Pre: Build(aggregate, operations) → ExecutionPlan
    Pre->>Pre: Cache (gen0/gen1) → Pebble fallback
    Pre-->>A: BuildResult (ExecutionPlan + loader cleanup token)
    A->>A: marshalCommand(proposal) — outside the critical section
    A->>N: AcquireProposalGuard (tracker locked ⇒ predicted index known)
    A->>A: AppendProposalPredictedIndex(buf, idx)
    A->>N: Propose → release guard
    N->>FSM: (WAL → replicate → applier → apply)
    FSM-->>A: Future.Wait() resolves
    A-->>Ctrl: per-order ApplyResult
    Ctrl-->>G: response
    G->>G: SignLog (response signature)
    G-->>C: ApplyResponse (signed)
```

## Entry points and forwarding

| Layer | Location | Role |
|-------|----------|------|
| gRPC interceptor | `authUnaryInterceptor` — `internal/adapter/grpc/auth_interceptor.go` | Authenticate the caller and inspect the request with `PeekBatch`. If the payload is parseable, authorize every embedded request and attach its non-authoritative batch size to the context. Signed payloads that cannot be peeked continue to admission so signature verification retains precedence. The interceptor does not verify the signed payload or adopt a forwarded caller snapshot. |
| gRPC handler | `BucketServiceServerImpl.Apply` — `internal/adapter/grpc/server_bucket.go` | At the forwarding trust boundary, adopt a forwarded caller snapshot only from a cluster-internal connection, short-circuit cross-node forwarding, record metrics from the interceptor batch-size observation or a non-authoritative `PeekBatch` fallback for direct HTTP service invocation, then delegate. |
| Controller | `DefaultController.Apply` — `internal/application/ctrl/controller_default.go` | Forwarding layer. Peeks the batch for metrics and traces, delegates to `Admission.Admit`, records duration. No mutation. |
| Admission | `Admission.Admit` — `internal/application/admission/admission.go` | Verify and extract signed payloads, then run the real pipeline. Only this verified extraction makes a signed batch authoritative. |

The gRPC interceptor, handler, and controller layers exist so the same admission logic can sit behind multiple transports (HTTP REST is a thin wrapper over the same controller) and so cross-cutting concerns (auth, telemetry, forwarding, and peek-then-delegate) stay outside the pipeline body.

`POST /v3/_/apply` enters the service handler directly after HTTP authentication,
per-command scope checks and signed-intent equality. It retains service-level
checkpoint readiness and response signing; ordinary legacy HTTP writes keep
their existing controller entry points. The batch-size fallback is telemetry
only and does not authenticate a signed payload or change admission precedence.

## The Admit pipeline

`Admit` is structured as a sequence of stages, each of which can short-circuit the whole batch:

The two payload forms share caller attribution, the write gate, leader
readiness, the drain fence, preload construction, guarded Raft submission,
and result resolution. `Admit` alone verifies the client batch, waits for the
audit key and committed policy, converts orders with `prepareBatchOrders`,
checks metadata shape, and resolves order/script coverage. `AdmitClusterPolicy`
constructs the native policy payload directly with empty coverage; it cannot
wait for the first policy or audit key
because the reconciler may be establishing them. The common `admit` tail calls
`proposeAdmission` and `resolveAdmissionResult` for either form. The command
timer starts after caller, write-gate, and leader-readiness checks; per-order
action counters apply only to execution batches.

This split follows the protobuf `Proposal.payload` alternatives. Future
payload forms should declare their own admission requirements and coverage,
then use the common guarded submitter only when those requirements match. A
form with no orders must not manufacture an empty execution batch to enter
the order-conversion path.

The split removes order conversion, script resolution, and per-order coverage
allocation from policy reconciliation. Its preload declaration is empty, so
its work does not grow with the number of business orders or persisted keys;
the guarded proposal and WAL entry remain one per policy update. Execution
batches retain work proportional to their orders and declared coverage.

Metadata policy refusals and retained retries use the same proposal/FSM path
as other business outcomes.

### 0. Caller attribution

`ResolveCallerAttribution()` converts authenticated request state, a trusted
follower capability, or an allowlisted system actor into an opaque capability.
Missing, malformed, or non-canonical attribution fails here, before the write
gate and before any batch parsing, preload, proposal, or Raft work. Admission
attaches a clone from the capability to the proposal. Direct clients cannot
supply the peer-only forwarded snapshot; the gRPC boundary accepts it only on a
cluster-secret-authenticated connection.

### 1. Write gate

`writeGate.CheckWritesAllowed()` rejects the batch if the node is in a state that forbids writes — disk-full predicate, paused leader, etc. This is the cheapest possible reject and runs before any signature crypto.

### 2. Maintenance mode

If the cluster is in maintenance mode, only `SetMaintenanceMode` client requests are allowed through (`allRequestsAreMaintenanceMode()`). Any other request type in the batch fails the whole batch atomically — there is no partial admission. Leader-internal `SetClusterPolicy` reconciliation uses its separate policy path and may proceed during maintenance; both paths remain blocked by an active drain.

### 3. Signature verification

`resolveBatch()` looks up the signing key by ID, calls `signing.Verify(pubkey, payload, sig)` (`internal/domain/crypto/signing/signing.go`), and unwraps the opaque payload into an `ApplyBatch`. The verifier is fed the **exact bytes the client signed** — the server never re-serializes the batch before verification, which is what makes cross-language clients work. See [signing.md](signing.md) for the full signing model.

If `RequireSignatures()` is true cluster-wide, an unsigned batch is rejected here. If signing is not required, an unsigned batch follows `authorizeUnsignedBatch()` and continues. Leader-internal proposals (a system actor set by `WithSystemActor` — the query-checkpoint scheduler and other schedulers) are exempt even when signing is mandatory: they originate in server-internal code, never carry client-supplied identity, and are audited under a named `system` principal. See [signing.md](signing.md#leader-internal-proposals).

### 4. Order conversion

`requestsToOrders()` walks every `Request` in the batch. `requestToOrder()` routes Apply through its admission checks and action converter, ledger-scoped requests through `ledgerRequestToOrder()`, and cluster-wide requests through `systemRequestToOrder()`. Each family retains an explicit protobuf request-to-order mapping. The common final `validateOrder()` checks storage safety for every converted order. SaveNumscript and events-sink requests also update the intra-batch overlay; signing-key registration takes its parent key ID from the batch signature. Orders are the FSM's input language; requests are the wire language. Revert conversion observes the target transaction locally so admission can declare coverage and bind an observation digest; the FSM still makes the authoritative business decision.

Metadata shape is checked during conversion. The mutable replicated metadata
ceilings are decided by the existing FSM handlers after idempotency lookup,
using the policy at apply. A safely prepared fresh refusal creates a failure
audit with no committed business effects; retained retries replay without a new
audit. See [the replay contract](idempotency.md#replay-after-metadata-limits-tighten).

### 5. Preload coverage extraction

`prepareBatchOrders()` reads a committed policy snapshot before converting
requests to orders. It then calls `collectPreloadNeeds()` once for the batch.
The collector fills `preparedBatchOrders.needs` with proposal-wide
`plan.Coverage`, `perOrder` with the coverage used to compute `coverage_bits`,
and `requiredCapabilities` with the selected proposal marker when the snapshot
activates the capability and an order requires it. The selected marker is
copied into the proposal before serialization.

For `CreateTransaction` and `ExecuteNumscript`, admission declares coverage
for caller-supplied account metadata and each target account's incarnation.
The script resolution step adds coverage for accounts the script itself
touches.

**Each component owns its own coverage declaration** (per
[invariant #6](../../../../../AGENTS.md)): each order producer declares its
read needs. Admission, the mirror worker, the events emitter and the
idempotency-eviction scheduler each declare their own.

### 6. Numscript resolution + coverage enrichment

For every script-backed `CreateTransaction` or `ExecuteNumscript` order, `resolveScriptsAndEnrichNeeds()` resolves the `NumscriptReference` against an intra-batch overlay (programs being created in the same batch) and falls back to the persisted numscript library. Each resolved program is parsed for its account / metadata / volume dependencies; those become additional coverage entries on the `plan.Coverage` that step 5 already produced — this stage enriches that aggregate and the matching per-order entry in place, it does not build a new one. That is why it runs second: it takes the aggregate and per-order slices as parameters. A script that emits account metadata but no postings can commit those updates through `ExecuteNumscript`, subject to the usual validation. The same script submitted through `CreateTransaction` returns `EMPTY_TRANSACTION`.

This stage is the reason numscript is admission-time work, not FSM work: the FSM's apply path is forbidden from reading Pebble (see [FSM cache layers](../fsm/cache-layers.md)), so the program's dependencies must be turned into declared `plan.Coverage` entries before consensus.

### 7. Build the execution plan

`builder.Build(aggregate, operations)` (`internal/infra/plan/builder.go`) dispatches each `plan.Coverage` entry to its `attrCode` resolver, hits the gen0/gen1 attribute cache first, and falls back to Pebble for misses. The result is an `ExecutionPlan` — the read-only view the FSM apply path will see when it runs.

`Build` returns a `*BuildResult` holding the resolved `ExecutionPlan` and a loader cleanup token. A separate `AcquireProposalGuard(build)` (`internal/infra/plan/builder.go`) then locks the **`IndexTracker`** and re-computes `cache.Gen(nextIndex)`, comparing it against the value `Build` observed; if the predicted index crossed a generation boundary in between, the plan is rebuilt under that lock. It yields the `ProposalGuard` that keeps the loaders in scope for the propose call. Note what this does **not** do: it takes no lock on the FSM attribute cache, whose generation may still advance concurrently — the guard detects a boundary crossing on the *predicted index*, it does not freeze rotation. The two-step split is the point: `Build` resolves coverage *without* holding the tracker lock, so the expensive work stays outside the critical section. On error paths where the guard was never acquired, `BuildResult.ReleaseLoaders()` releases the token.

### 8. Marshal + predicted-index trick

The proposal is serialized with `vtprotobuf.MarshalCopy(cmd)` (`internal/pkg/vtmarshal`) **before** the proposal guard is acquired, so the heavy CPU work happens outside the critical section. Then, once the guard is acquired (next step) and the predicted Raft index is known under the lock, `AppendProposalPredictedIndex(buf, idx)` (`internal/infra/plan/predicted_index.go`) appends the index as raw wire bytes (a `fixed64`, under the field number read from the `Proposal` descriptor at init rather than a hardcoded literal) onto the already-marshalled buffer — no re-marshalling of the whole proposal just to stamp a single field. The trick is what keeps the critical section short while still letting the predicted index live inside the signed proposal payload.

### 9. Acquire guard → propose → release

Under the proposal guard lock:

1. Re-check the cache generation hasn't rotated since the preload (`build.nextIndexGen == nextIndexGenAfter`). On a rare miss, rebuild the preload still under the lock.
2. Call `proposer.Propose(ctx, proposal)` (`internal/infra/node`). Raft assigns the proposal a real index, increments the tracker.
3. Release the guard. The future returned by `Propose` is what admission waits on.

The guard's job is to make sure the cache state observed during preload is the same cache state the FSM will see on apply. Releasing loaders "after apply" is a **performance optimisation**, not correctness — the cache FSM is protected by `putAttributeIfAbsent` (`internal/infra/state/cache_snapshotter.go`, reached only from `MirrorPreload`), which never overwrites an entry that is already present.

### 10. Wait for commit

`proposal.Wait(ctx)` blocks until the FSM has applied the proposal and the committer has resolved the future. The result is the per-order `ApplyResult` — either a successful log range or a `Failure` with the reason. Admission then assembles the per-request response and returns up the stack.

A response signature (`SignedLog`) is attached at the gRPC layer on the way out — see [signing.md](signing.md).

## Admission cost boundary

Admission may read the local store to build a proposal. It may enumerate
persisted state or expand coverage when the semantics require that information.
The design must state whether the work scales with the request, with persisted
state, or with both, and why that trade-off is acceptable.

Admission must release every lifecycle lock before it waits for the proposal
future. A lifecycle lock must never remain held through FSM application. The
FSM owns the committed lifecycle transition; admission prepares and validates
the proposal only.

The proposal guard is not a lifecycle lock. It protects cache-generation
correctness and loader lifetime until `Propose` returns. Release it before
`proposal.Wait(ctx)` and never reuse it to serialize lifecycle state.

Before implementation, a state-dependent read or coverage expansion must state
all of the following:

- the product or operational need that requires the read or expansion;
- the complexity and the cardinality that bound it;
- the proposal, WAL, cache, and storage amplification;
- the alternatives considered, including a bounded or asynchronous design;
- the deterministic cost-shape test and the representative throughput and
  latency evidence that validate the budget;
- the trigger that causes the extra work and the path that does not.

If a proposal needs a lifecycle lock while it is pending, raise an architecture
decision before implementation. Do not introduce that lock through an ordinary
PR.

### Mirror promotion admission budget

`PromoteLedger` must be refused before proposal when the mirror has not caught
up to the observed source head. For a batch of `N` orders with `P` promotions
and `C` distinct ledger creations, admission scans for promotion candidates
and, only when one exists, scans once more to collect created names. This uses
`O(N)` CPU and `O(C + P)` temporary memory before opening any store read
handle. Each promotion opens and closes its own snapshot, reads one ledger row,
and, for a live mirror, performs three point reads for cursor, source head, and
sync error. A keyed retry adds one idempotency-key point read. If that key holds a frozen failure
for the same batch while the ledger remains a mirror, admission reconstructs
the recorded error instead of allowing current sync progress to replace it.
This path also reads the last applied HLC to check the frozen expiry. The batch
hash is computed once on this uncommon path, keeping the scan bound
at `O(N + P)`. Expired keys and keys for different batches still face the
catch-up gate. There are no range scans or per-promotion batch scans. Batches
without promotion do only the first in-memory pass, allocate no map, and open
no snapshot.

The public gRPC service caps an encoded request at 64 MiB; there is no separate
promotion-count limit. The supported work budget is therefore linear in the
accepted request size and promotion count, with one bounded snapshot lifetime
per promotion. Admission checks cancellation before each snapshot. Pebble
point reads do not take a context, so cancellation during one read takes effect
before the next promotion. Each snapshot holds the store lifecycle read lock
only through its own point reads and is closed before the proposal guard or
future wait. This gate adds no coverage keys, proposal bytes, WAL writes, or
cache mutations.

`TestMirrorPromotionBatchPlanCardinality` covers a mixed 1,033-order batch,
including a create after its promotion. On an Apple M5 Pro, the
`BenchmarkCheckMirrorPromotionsBatchSize` command with `-benchtime=1s` measured
1.98 µs for one promotion, 51.1 µs for one promotion plus 1,000 unrelated
creates, and 129 µs for 32 promotions plus 1,000 creates (about 506,000,
19,600, and 7,750 checks/s respectively). These are local comparison
measurements, not latency guarantees. Precomputing created names removes the
former `O(P × N)` scan. A single shared snapshot would reduce
snapshot creation but hold the lifecycle lock across all promotions; an
asynchronous check would not prevent an unsafe proposal, so neither is used.

## Idempotency

Ordinary requests use a two-stage check:

- **Admission**: the idempotency key's *shape* is validated (UTF-8, length ≤ 256). The key becomes part of the proposal's `plan.Coverage` — on its separate `IdempotencyKeys` channel, not as a cache attribute — so the FSM can look it up. The mirror-promotion guard also reads a matching frozen failure to return that prior error if the ledger remains a mirror; this is an early replay, with no new proposal or audit entry.
- **FSM**: `processProposal` consults the replay cache (`SubIdempKeys` in Pebble). A hit returns the stored outcome reference (sequence + outcome) without re-executing the orders. A miss falls through to normal processing, and the outcome gets recorded under the same key on the way out.

The usual uniqueness check requires committed state and remains in the FSM. Metadata policy checks run in the existing handlers after that uniqueness check.

## Validation: structural vs behavioural

Admission validates **structural correctness** (UX-fast feedback before Raft): caller attribution, account address shape, asset code shape, metadata key shape, idempotency-key length, etc.

The FSM validates **behavioural invariants** (audit-bound): balance sufficiency, account-type constraints, overflow, already-reverted transactions, etc.

For authenticated, structurally valid client requests, a definitive refusal
that depends on mutable, Raft-replicated policy is an FSM decision at the
proposal's apply index, after idempotency replay is checked. See the
[placement rule](validation.md#replicated-policy-refusals). The rule defines
where such checks belong; moving existing admission checks requires a separate
behavior change.

Both layers share the same domain sentinels (`domain.BusinessError`, `domain.ErrXxx`) so that an end-state caught at both layers reports the same error. The caller-attribution guard is deliberately an internal `Classifiable` rather than a `BusinessError`: it is a trust-boundary violation, not a client-visible business outcome. See [validation.md](validation.md) for the per-rule split and the rationale.

Node-local operational policy is a separate category. Flags, environment variables, startup configuration, and version-dependent defaults may reject a request in admission, but must never alter how the FSM applies a committed entry. Differently configured leaders may therefore make different admission decisions during a rolling upgrade without risking replica divergence. See [FSM configuration boundary](../fsm/deterministic-fsm.md#34-node-local-configuration-and-rolling-upgrades), including the distinction between a soft admission limit and a strict reserved limit.

## Mockability

`Admission` is an interface (`internal/application/ctrl/controller_default.go` — `//go:generate mockgen`), so `DefaultController` tests can stub it. The mock is the standard `MockAdmission` generated by `go generate ./...`. Hand-rolled fakes are forbidden by [`feedback_use_mockgen`](../../../../../AGENTS.md).

## Failure semantics

| Where rejected | What happens | Visible to | Audit entry produced? |
|----------------|-------------|------------|------------------------|
| Write gate / maintenance / signature / structural validation | gRPC returns error, no Raft proposal | Client only | **No** — admission did not propose. |
| Metadata policy | Existing FSM handlers, after idempotency lookup | Client | **Yes** for fresh refusals and conflicts; **no** new audit for a retained replay. |
| FSM apply (validation, overflow, balance, etc.) | Proposal returned with `Failure` outcome | Client + Raft log | **Yes** — `AuditEntry` with `outcome = Failure`, bound by the hash chain. |

This distinction matters: anything that lands in the audit chain is replayable and verifiable by the checker. A new rejection at admission is invisible to history because its orders never reached the cluster. A retained FSM replay returns an earlier historical outcome without adding to history.
