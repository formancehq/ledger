# Admission Pipeline

## Overview

Admission (`internal/application/admission`) prepares proposals for the Raft proposer. Client `Apply` requests become audited execution batches; the leader's cluster-policy reconciler emits a separate operational-control payload. Both forms must be applicable deterministically on every replica.

In one sentence: **admission turns external requests into preloaded, structurally validated Raft proposals carrying optional client batch signatures; the FSM decides refusals governed by mutable, Raft-replicated policy**.

For client `Apply`, admission verifies signatures, validates structure, and resolves the state needed before consensus. Internal policy reconciliation carries no client signature or business orders.

Admission uses the primary store, committed state, and proposal preloads.
A derived store's state, availability, generation, or progress cannot gate
admission. `CreateQueryCheckpoint` follows the same rule for public `Apply`
and the scheduler. The [checkpoint builder and read path](../read-path/query-checkpoints.md)
own local certification and availability.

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

`prepareBatchOrders()` converts requests to orders, then calls
`collectPreloadNeeds()` once for the batch. The collector initializes each
order's coverage with the keys the request declares independently of a
preparation read. The ordered preparation pass adds the keys it reads and
the writes it predicts. The union supplies the proposal-wide preload and
the per-order sets determine the access declarations in each operation journal.

For `CreateTransaction` and `ExecuteNumscript`, admission declares coverage
for caller-supplied account metadata and each target account's incarnation.
The script resolution step adds coverage for accounts the script itself
touches.

**Each component owns its own coverage declaration** (per
[invariant #6](../../../../../AGENTS.md)): each order producer declares its
read needs. Admission, the mirror worker, the events emitter and the
idempotency-eviction scheduler each declare their own.

### 6. Ordered preparation and coverage enrichment

The ordered preparation pass pins a local Pebble snapshot on its first
state-dependent read. Reference conflict checks, reversion status, revert
targets, Numscript version and content, balances, account metadata, and
fixed-key index, prepared-query, and sink lookups share that base. Predicted effects from earlier orders supply the in-batch
view. Admission closes the snapshot before building or submitting the
proposal. Apply uses its own covered state at the committed position.

Ledger prerequisites share the preparation snapshot and include earlier ledger
creates, deletes, and promotions. Orders submitted through admission record
ledger presence, deletion and mode, and the apply wrapper also records
boundary presence. The FSM first evaluates those gates against current covered
state. The prerequisite reads occupy the prefix of the order's journal, before
any selector, transaction state, or VM reads. The FSM consumes the prefix with
current-value verification and then continues at the same cursor. A ledger
rejection can stop before consuming the prefix or the later reads. A
`READ_LIMIT_EXCEEDED` outcome retains the prefix and applies only if execution
reaches Numscript planning.
Mirror ingestion still uses the mirror worker's coverage producer.

A Numscript save observes the exact version slot. If absent, it also observes
the greatest existing version, including earlier saves in the same batch.
Apply uses the current covered slot to reject duplicates and reads the
current greatest version before updating the pointer. The latest pointer
key is covered even when admission observed a duplicate because apply can
reach that key on a changed observation.

Request conversion constructs the order without a speculative state. The ordered
preparation pass owns the snapshot, projected effects, and read budget.
Admission and apply reuse the sink registry and prepared query target checks.
Only predicted successes update the admission projection. Apply repeats the
checks with current state after its gates and remains responsible for the
authoritative verdict and audit.

Explicit postings and compensating postings execute the shared volume
transition against the admission snapshot plus speculative counter changes.
An order stages its changes separately and only contributes them to later
preparation if the transition succeeds. Its journal also records the reads
of the resulting volumes. Apply verifies call identities against its
covered store and uses the committed counters when executing the same
transition.

Reference conflict and repeat-revert checks use the same domain verdict
and skip matching in admission and apply. The reference lookup is an indexed
`Get` even when it decides a skip before script execution. A blind index drop
records a `Delete` without fabricating a read. Prepared query preparation
applies the same slot change as live execution and records its `Put` or
`Delete` after the presence observation.

### Admission and apply by order family

The order position matters for each row below. Admission reads its pinned
snapshot plus preceding projected effects. Apply reads the current covered
state after idempotency, and a failure can end the order before its journal
is exhausted. Later preparation sees only the effects relevant to its reads.
IDs, timestamps, mutation, and audit remain on the apply path.

| Dispatch family | Prepared reads and projected effects | Apply prerequisites and explicit coverage |
|---|---|---|
| CreateLedger | Ledger slot and shared name-availability decision. A predicted create makes the ledger and boundary available to later orders. | Existing or deleted ledger verdict precedes its observation. Apply validates metadata and initial account types, then allocates identity and writes the new boundary. |
| DeleteLedger | Ledger slot. Later preparation sees a deleted ledger and absent boundary. | Boundary tombstone is declared explicitly. Apply owns the deletion cascade and can restamp an existing tombstone. |
| PromoteLedger | Ledger slot and shared mirror-mode decision. Later preparation sees the promoted mode. | Apply rejects missing or deleted ledgers before checking the source mode. |
| SaveLedgerMetadata / DeleteLedgerMetadata | Common ledger prefix. Ledger metadata does not feed the script store. | Request keys cover update and tombstone operations. Apply owns current-value and metadata-policy checks. |
| SaveNumscript | Target version slot, then latest pointer on an empty slot. The shared decision projects the immutable entry and resulting pointer. | The known pointer is also declared for the duplicate prediction. Static validation and the live-ledger check precede both reads. |
| CreatePreparedQuery / UpdatePreparedQuery / DeletePreparedQuery | Shared target presence and update decision, with preceding writes and tombstones visible to later queries. | Live-ledger and request-shape checks retain their precedence. The target read also covers a replacement or delete. |
| Apply: postings / inline script / library script | Ledger and boundary prefix, reference skip prediction when enabled, and typed selector or VM reads when reached. Shared posting, metadata and result projections feed later orders. | Reference and caller-metadata keys come from the request. Posting destinations, including color and account incarnation, come from the intent or VM output. Apply owns validation, allocation, and final posting effects. |
| Apply: RevertTransaction | Reversion-bit lookup for predicted skips, then shared typed transaction presence. A successful prediction contributes reversing posting effects. | A repeat skip needs no target or volume keys. Apply checks the original state and metadata before observing the target and classifies an intra-batch target against the initial ID horizon. |
| Apply: AddMetadata / DeleteMetadata | Account assignments and tombstones feed later script reads. A successful or allowed missing-key delete leaves the same absent value. | Request target declares the account attributes or transaction row. Apply alone needs the live target, metadata policy, and transaction timestamp. |
| Apply: CreateIndex / DropIndex | Creation observes registry presence and leaves a projected entry. Drop calls the shared tombstone operation without observing the registry. | Creation uses the covered row and current ledger schema. Drop declares the write key independently. |
| Apply: SetMetadataFieldType / RemoveMetadataFieldType | Registry presence is observed. Removal projects the index tombstone for later orders. | Ledger configuration is validated and updated in apply. The registry read covers the index-version bump or conditional cascade. |
| Apply: AddAccountType / RemoveAccountType / UpdateDefaultEnforcementMode | Common ledger and boundary prefix. Admission does not simulate the apply validator against earlier configuration writes. | Apply uses and updates the covered ledger configuration. The boundary write is covered by the prefix. |
| MirrorIngest: FillGap / CreatedTransaction / RevertedTransaction / SavedMetadata / DeletedMetadata | The mirror worker supplies coverage from source actions. No admission-path prediction or journal prefix. | The FSM checks the mirror ledger and boundary, then applies the source log. Source posting, metadata and target dependencies are declared by the mirror producer. |
| CreateBucketIndex / DropBucketIndex | Shared typed registry slot for create, projected entry or tombstone. | Drop authorizes its tombstone through the indexed delete call and reads no row. Both handlers check the audit-field target. |
| AddEventsSink / RemoveEventsSink | Shared slot and controller decision. The projected row or tombstone supplies subsequent reads. | Apply preserves batch-size validation and uses the current covered sink. The slot also covers the logged mutation. |
| CreateQueryCheckpoint / DeleteQueryCheckpoint | Shared capacity and presence decisions over the replicated checkpoint set. A preceding delete reduces the projected count. | No cache keys. Apply assigns identity at the terminal create trigger and performs the durable checkpoint operation. |
| RegisterSigningKey / RevokeSigningKey | Shared duplicate decision and cascade traversal. The ordered registry view includes earlier registrations and revocations. | No cache keys. A noncascade revoke writes only its target and records no observation. Apply validates identifiers before changing the registry. |
| SetSigningConfig / SetMaintenanceMode | No preparation reads or projected effects. | Apply records the requested replicated setting. Admission-only eligibility checks do not become FSM inputs. |
| SetQueryCheckpointSchedule / DeleteQueryCheckpointSchedule | No preparation reads or projected effects. | Apply validates and logs the schedule change. |

For index creation and metadata schema changes, prepared query mutations, and
sink mutations, the journal records the presence of the target attribute.
Admission layers earlier creates and deletes over the snapshot. Apply checks
the lookup identity after its prerequisites and uses the current covered row
for the business decision, including sink ownership and previous query values.
A presence change cannot introduce a dependent key for these lookups. Index
drop tombstones its declared key without a lookup.

For every script-backed `CreateTransaction` or `ExecuteNumscript` order, `prepareOrderEffects()` resolves the `NumscriptReference` against earlier saves in the same batch and the persisted library using the same version precedence as apply. The program's observed and projected dependencies enrich the order's coverage from step 5 before admission computes the union. A script that emits account metadata but no postings can commit those updates through `ExecuteNumscript`, subject to the usual validation. The same script submitted through `CreateTransaction` returns `EMPTY_TRANSACTION`.

Dependency discovery must run before consensus because FSM apply cannot read
Pebble (see [FSM cache layers](../fsm/cache-layers.md)). The FSM still compiles
and executes the accepted script against its covered inputs; admission does
not replace deterministic execution.

A reference admission cannot resolve is not refused here. The library is
mutable replicated state: deleting a ledger purges it. Admission forwards the
order with the reads the FSM resolution makes: the exact content key, or the
latest pointer and the content key of any greatest version it observed. It
plans no dependencies and journals the selector reads through the final
absence. A script saved before apply makes the journal stale before execution.
The FSM verifies the journal after the ledger and transaction-reference
checks. If it confirms the absence, the FSM returns
`NUMSCRIPT_NOT_FOUND` after idempotency lookup, so a fresh refusal is audited
and a retained outcome replays. See
[the replay contract](idempotency.md#replay-after-a-referenced-script-is-removed).

For an opted-in transaction reference conflict that admission predicts,
preparation stops at the reference check. The order carries coverage for
the ledger prerequisites and the reference. If a keyed order reaches
planning and encounters a refusal that apply must decide, admission
forwards its declared keys and a `VERIFY_PREPARATION_FAILURE` journal.
The FSM decides the conflict or repeats planning. An unkeyed inline
parse, compile, or argument-binding failure still follows the static
admission checks. A canceled or timed-out request or a recovered Numscript
panic also stops admission.

Completed reads can produce a VM business failure, such as a missing or invalid
`meta()` value. Admission forwards the covered order as `READY` with
or without a key. The FSM uses current inputs, audits definitive refusals, and
retains them when the batch carries a key.

A failed dependency read or skip-prediction read returns retryable
`PRELOAD_UNAVAILABLE` at admission, before proposal submission. Retry the
same request with the same idempotency key after preparation recovers.

A keyed order whose library reference resolves is forwarded the same way when
its planning fails without a state read having caused it, whether or not the
FSM can skip it: the script's content is stored state, and the key may hold a
`NUMSCRIPT_NOT_FOUND` frozen while the version was missing. Only an inline
script's failure is admission's to refuse. See
[the terminal-verdict criterion](admission-terminal-verdicts.md).

### 7. Build the execution plan

`builder.Build(aggregate, operations)` (`internal/infra/plan/builder.go`) dispatches each `plan.Coverage` entry to its `attrCode` resolver, hits the gen0/gen1 attribute cache first, and falls back to Pebble for misses. The result is an `ExecutionPlan` — the read-only view the FSM apply path will see when it runs.

`Build` returns a `*BuildResult` holding the resolved `ExecutionPlan` and a loader cleanup token. A separate `AcquireProposalGuard(build)` (`internal/infra/plan/builder.go`) then locks the **`IndexTracker`** and re-computes `cache.Gen(nextIndex)`, comparing it against the value `Build` observed; if the predicted index crossed a generation boundary in between, the plan is rebuilt under that lock. It yields the `ProposalGuard` that keeps the loaders in scope for the propose call. Note what this does **not** do: it takes no lock on the FSM attribute cache, whose generation may still advance concurrently — the guard detects a boundary crossing on the *predicted index*, it does not freeze rotation. The two-step split is the point: `Build` resolves coverage *without* holding the tracker lock, so the expensive work stays outside the critical section. On error paths where the guard was never acquired, `BuildResult.ReleaseLoaders()` releases the token.

### 8. Marshal + predicted-index trick

The proposal is serialized with `vtprotobuf.MarshalCopy(cmd)` (`internal/pkg/vtmarshal`) **before** the proposal guard is acquired, so the heavy CPU work happens outside the critical section. Then, once the guard is acquired (next step) and the predicted Raft index is known under the lock, `AppendProposalPredictedIndex(buf, idx)` (`internal/infra/plan/predicted_index.go`) appends the index as raw wire bytes (a `fixed64`, under the field number read from the `Proposal` descriptor at init rather than a hardcoded literal) onto the already-marshalled buffer — no re-marshalling of the whole proposal just to stamp a single field. The trick is what keeps the critical section short while still carrying the predicted index in the Raft proposal; it is technical execution
metadata outside the client-signed ApplyBatch.

### 9. Acquire guard → propose → release

Under the proposal guard lock:

1. Re-check the generation of the predicted next index (`build.nextIndexGen == nextIndexGenAfter`); this does not lock or freeze the FSM cache. On a rare miss, rebuild the preload still under the lock.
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

## Idempotency

Ordinary requests use a two-stage check:

- **Admission**: the idempotency key's *shape* is validated (UTF-8, length ≤ 256). The key becomes part of the proposal's `plan.Coverage` — on its separate `IdempotencyKeys` channel, not as a cache attribute — so the FSM can look it up.
- **FSM**: `applyProposal` consults the dedicated in-memory idempotency bridge populated
  from persisted `SubIdempKeys` outcomes and proposal reloads. A hit returns the stored outcome reference (sequence + outcome) without re-executing the orders. A miss falls through to normal processing, and the outcome gets recorded under the same key on the way out.

This split exists because the *uniqueness* check requires committed state. Metadata policy checks run in the existing handlers after that uniqueness check.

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
| Missing Numscript library reference | `processLedgerExecution`, after idempotency lookup | Client | **Yes** for fresh refusals; **no** new audit for a retained replay. |
| Numscript planning failure forwarded with a `VERIFY_PREPARATION_FAILURE` journal (an order the FSM can skip on its reference, when the skip is predicted or the request is keyed) | `processLedgerExecution`, after idempotency lookup and the reference check | Client | **Yes** for fresh definitive refusals and for a fresh batch that succeeds through the skip; **no** for a retained replay, a stale rejection, or a failure that cannot be committed (an unclassified compile error), which also leaves the key free. An unkeyed order not predicted to skip is refused at admission, without an audit entry. |
| FSM apply (validation, overflow, balance, etc.) | Proposal returned with `Failure` outcome | Client + Raft log | **Yes** — `AuditEntry` with `outcome = Failure`, bound by the hash chain. |

Which refusals may stay in the first row is decided by the
[terminal-verdict criterion](admission-terminal-verdicts.md); the
[audit](admission-terminal-verdicts-audit.md) classifies the current ones.

This distinction matters: anything that lands in the audit chain is replayable and verifiable by the checker. A new rejection at admission is invisible to history because its orders never reached the cluster. A retained FSM replay returns an earlier historical outcome without adding to history.
