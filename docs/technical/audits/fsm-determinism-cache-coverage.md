# FSM determinism, cache convergence, and coverage evidence contract

The [manifest](fsm-determinism-cache-coverage.json) defines a reusable audit of
the transition executed for every committed Ledger proposal. The operational
need is stronger than agreement on accounting arithmetic: replicas with
different process configuration and incidental cache histories must derive the
same apply result, audit evidence, in-memory state, and durable write set from
the same committed inputs. This domain owns both that oracle and the capability
boundaries that make it enforceable.

The manifest adds scope and evidence requirements to the native deep-audit
workflow. It does not change product behavior, add a runner, or authorize an
audit before this contract has been reviewed and merged.

In RC.7, STRICT account types reject the smallest unmatched address before
transaction account-metadata writes, including Numscript-produced metadata.
AUDIT mode accepts the same metadata. Compare FSM apply with checker replay
on RC.7 orders; no earlier RC proposal is replayed into this epoch.

The supported RC.6-to-RC.7 boundary is enforced by the operator: it rejects
an upgrade on retained WAL/data claims and requires a separate RC.7 cluster
with fresh volumes. A manually introduced older voter is unsupported; this
audit does not require an additional Raft admission gate for that case.

For `TransactionState.updated_at`, apply transaction metadata save, metadata
delete and revert through native and mirror paths. Each RC.7 order writes the
documented date, and the checker must re-derive it from the audit chain.

## Equivalence oracle

Evaluate one transition as a tuple:

```text
T(prior committed state, proposal bytes, raft index) =
  (apply result, audit bytes, FSM counters, cache delta, durable batch)
```

For equivalent prior committed state, `T` must be identical on every replica
and during replay. Incidental local state is deliberately not an input: wall
clock, timers, random sources, goroutine scheduling, environment, flags, binary
defaults, process identity, cache residency, Bloom readiness, loader timing, and
map insertion order may differ. A finding must identify how one such difference
reaches a branch, ordering decision, read result, mutation, or encoding in `T`.

Include the `UncommittedFailure` branch in this oracle. Preload unavailability,
coverage or plan faults, and rejected cluster-policy updates return without a
business verdict. Compare the error classification, absence of audit/items,
logs, frozen idempotency and business writes, and restoration of the prior HLC
on every replica. A later corrected proposal must reach the same next business
outcome. An empty audit delta is expected for the interrupted attempt; it is
not evidence that the Raft proposal was never applied.

Compare semantic durable batches when storage iteration or physical encoding is
documented as irrelevant. Otherwise compare exact bytes, especially for audit
preimages and ordered protobuf output. A log statement or metric may differ
only when it is explicitly node-local and cannot affect apply control flow or
authoritative output.

## Declaration-to-enforcement proof

For signing-key strict creation, RC.7 applies the strict rule unconditionally.
The signing key store is committed FSM state, while pending updates are folded
in proposal order. Compare duplicate failures across replicas,
revocation followed by registration, and the absence
of any key/parent/authority mutation on failure. This key-store lookup is a
dedicated `processing.Scope` operation, not a cache-keyed attribute read.

For reverse-order reverts, RC.7 reverses the original posting sequence and
each posting's direction. Compare apply and checker replay of the same RC.7
chained revert, including its keyed audit result. The capability framework
remains available for future transitions; no current business rule depends on
an active capability.

Every cache-keyed read needs a complete chain at the audited SHA:

1. The request/order/technical-update producer declares the canonical key and
   intent in its own `plan.Coverage`. Dynamic Numscript discovery enriches the
   matching aggregate and per-order declaration before `Build`.
2. An attribute resolver maps the declared sub-attribute code to the correct
   preload/cache lookup, and the execution plan carries a valid ID and intent.
3. The matching per-operation coverage bit is encoded after the final plan is
   known. Proposal-wide scope is used only by explicitly documented aggregate
   validation.
4. Apply constructs a fresh logical scope for that operation. Empty bits admit
   nothing; reuse of backing arrays must not retain prior authorization.
5. The handler reads through `processing.Scope`; `state.gatedScope` checks the
   correct attribute kind and canonical ID before an overlay, parent
   `KeyStore`, or `AttributeCache` can answer.

Build a matrix for all production dispatch variants and the complete attribute
registry. A declaration without a reachable read is harmless excess unless it
creates another concrete correctness failure. A missing declaration or gate is
not by itself a confirmed defect: demonstrate a reachable operation and the
incorrect rejection, mutation, or cross-node result. Conversely, one passing
test cannot prove registry exhaustiveness.

For `PreparationReadJournal`, compare the exact logical sequence across
replicas with different local histories, including repeated balance reads and
`latest` resolution. Selector observations and deferred planning are strict.
For a prepared VM, check that changed inputs can change postings and continue
on covered paths, an unexpected uncovered access retries before lookup, and a
matching journal call still hits the coverage gate when its key is missing.
For the branch-change and re-admission case, use
`TestPreparationReadJournalRetriesUncoveredOneofFallback` in
`internal/application/admission/preparation_reads_test.go`. It applies a debit
after admission and before the scripted proposal applies. With fallback
coverage the original proposal commits. Without fallback coverage it returns
`STALE_INPUTS_RESOLUTION` before audit or key retention. Re-admission with the
same key commits the fallback posting once and a later retry replays it.
The Antithesis transaction oracle does not verify this coverage boundary.

Verify that posting volumes use one coverage entry per distinct key. With
matching VM observations, an undeclared volume read reaches the coverage
gate. After a changed VM input, an uncovered volume causes a retry before
lookup. Repeat at least 8,192 postings over the same volume keys after one
metadata read and check that the journal holds just that read.

With an empty VM trace and valid incarnation coverage, an account-metadata
assignment can stage its new value without metadata-key coverage. A later
`meta()` must have coverage in its own order, including for a value staged
earlier in the batch. With journaled VM reads, check that a missing declared
metadata destination yields `COVERAGE_MISS` with matching inputs. If an input
changes and redirects a script-generated assignment outside its prepared
coverage, check that it requests re-admission.
Inject a transient read failure during VM simulation. The incomplete trace
must use the preparation-gap path. Check that the retained outcome and an
eligible reference skip take precedence.
Check that retries and reference
skips complete before any journal read. Check malformed journal entries and
that an early business verdict does not require the journal to be consumed.
An unresolved selector also carries a
journal. Verify that apply consumes it through the final absence before
auditing a refusal. In one batch, a skipped unresolved selector before a save
and a later reference after the save must each see the correct library state.

Idempotency coverage uses its documented dedicated channel rather than an
attribute slot. Non-cache committed state can have another scoped contract; do
not force it into this matrix, but verify that its access remains deterministic.

Incarnation validation derives the affected accounts from the staged write
set after each successful order, before the next order executes. An empty set of incarnation
declarations must still reject a proposal with account writes when those
writes require incarnation coverage. Compare this case with a fully covered
proposal and verify that rejection leaves no business effects or audit entry.

### Declarations derived from a read, not from the request

Step 1 is correct by construction only when the producer declares keys it can
name from the request. Some declarations instead come from an **observation** of
state: a revert's volume keys are knowable only from the stored target
transaction, and Numscript's from resolved balances and metadata. Those
observations can be wrong by apply time — admission reads the local store with no
read barrier, so a target committed but not yet applied there reads as absent and
the order declares no volume keys at all.

A fixture where the producer's read view already matches apply cannot expose
this. Exercise the divergence directly: make the dependency absent at admission
and present at apply. The chain to prove is that the producer binds its
observation into the proposal, the handler re-derives it from a key it is
*already* authorized to read, and the mismatch is rejected before the dependent
reads — not that the gate catches it afterwards. Reaching the gate for this cause
is itself the finding, because the gate's documented meaning is an admission bug.

Check that a revert's always-declared journaled target retries on a changed
value. For Numscript, exercise a changed VM input that redirects a posting
to a new destination, including when the VM never loads that balance.
A matching journal entry must reach the coverage gate in both successful and
deferred preparation. Use the same canonical key bytes for two attributes
and verify that their codes distinguish the journal entries. Change an
unrelated VM input and omit coverage for an
earlier predicted posting volume or metadata destination. Its output fingerprint
still identifies an admission omission, so apply reports `COVERAGE_MISS`.
Exercise repeated calls at constant coverage, exhaustion of the per-order and
per-batch recording budgets, and rejection of an oversized proposal before
Raft. Exercise a successful second admission, and deferred planning after
idempotency and reference checks. The RC.7 wire fixture must
pin the compact OrderTechnical tags independently of the serializers.

The comparison also sits behind, not in front of, the handler's existing checks
on the same dependency. A revert whose target is unknown, already reverted, or
backed by an inconsistent projection keeps returning those reasons; a stale
observation must not repaint a terminal verdict as a retryable mismatch.

Classification is part of the contract, and getting it wrong is a real defect in
both directions. A mismatch a re-admission could resolve must be retryable; one
it can never resolve — a target the same batch creates, so that rejecting the
batch un-creates it — must be permanent, or the client re-admits forever. And a
proposal whose observation *matches* must still reach the gate if it reads an
undeclared key: the observation check must not become a way to soften a genuine
under-declaration.

## Cache-horizon and preload proof

For a preload/cache hypothesis, establish the complete timeline:

1. the cache generation and canonical boundary observed by admission `Build`;
2. the actual keys and values resolved from Gen0, Gen1, Bloom-assisted storage,
   or the in-batch overlay;
3. guard acquisition, any generation-boundary rebuild, predicted-index stamp,
   proposal assignment, and loader release;
4. apply-time `MirrorPreload`, scope selection, reads, writes, tombstones, and
   rotation at the committed index;
5. `WriteSet.Merge`, cache mirror/Bloom updates, durable commit, and the next
   proposal's observable cache horizon.

Use at least two replicas with equivalent committed state but different
incidental cache placement when claiming divergence. Include absent, Gen0,
Gen1, tombstoned, and Bloom ready/not-ready states as applicable. A Bloom false
positive is a performance cost; a ready false negative that suppresses required
preload is a correctness mechanism. Loader retention is likewise a performance
optimization unless a concrete overwrite or missing-seed path defeats the
apply-time protections.

Snapshot, follower synchronization, and recovery may supply the differing
initial cache histories, but their own durability defects belong to adjacent
domains. This audit owns the defect when the next committed apply fails to
normalize or safely tolerate an otherwise valid local history.

### Bloom projection provenance and commit boundary

Volume and account-metadata Bloom identities stay canonical while cache IDs
include incarnation births. Canonical account blocks selected by successful proposal writes must commit
before the ready batch seal advances; salted cache IDs cannot reconstruct
canonical membership. Write after a rotation, restart before the next rotation,
evict both cache generations and admit a later credit/metadata read. Compare
the original totals and metadata, not just readiness or salted cache hits.
The added persistence work is bounded by proposal keys and their distinct
blocks, without scanning filter capacity or all attributes on a sealed restart.

Treat persisted Bloom blocks as a complete projection only when the projection
seal matches the durable applied index and the committed filter shape. A missing
or stale seal, including after an older binary writes during rollback, requires
a full attribute scan before Bloom becomes ready. Compare a cold persisted
attribute with nonempty stale blocks: a ready false negative would suppress its
preload even if hot keys continue to work. Include committed enable/disable
transitions, follower restore, and rollback followed by re-upgrade.

During preparation, one batch can cross several cache rotations. The first
rotation for a rebuild epoch stages a complete namespace replacement; later
rotations in that same batch stage only dirty blocks. A separate prepared batch
must stage its own complete replacement while the first batch is uncommitted.
Compare buffered batch growth across one and several rotations, then prepare a
second batch before committing the first. A rebuild during preparation requires
a new complete replacement for its epoch. The seal and replacement
acknowledgement must correspond to the final epoch and successful durable
commit; a failed commit or intervening rebuild cannot certify older blocks.

Use `TestCacheSnapshotter_LegacyBlocksCannotHideColdAttribute` for legacy and
rollback provenance and `TestPrepareEntries_BloomReplacementOncePerBatchAndEpoch`
for bounded batch growth and pipelined replacement. These are focused entry
points; compare the actual projection bytes and restore behavior when claiming
a broader cache convergence result.

## Post-commit lifecycle expectations

The volume sentinel must reduce successful effects in commit order. A ledger
deletion invalidates earlier and same-proposal updates because its cascade is
staged after projection writes. Account closure invalidates all earlier and
same-result cells for its address, including a NORMAL drain followed by type
addition and a metadata-only closure. Later re-funding remains checked under
its new lifetime. Capture closed accounts independently of the reused WriteSet
slice. Exercise `TestAccountClosureSentinelLifecycle` and corrupt a surviving
re-funded value to prove the exact-value sentinel still detects it.
Ephemeral purges invalidate individual keys;
unrelated ledgers and later surviving updates retain their exact expected
values. Captured deletion names must not alias the next proposal's reused
`WriteSet` slice, and rejected orders must not be treated as deletion effects.
The aggregate scan must reject any volume rows left by a successful deletion,
even when those rows balance or the deletion is the only order in its batch.

Use `TestDeleteLedgerSentinel*` in state and node as focused entry points:
require successful same-proposal, multi-entry and separate-batch deletion,
multiple deletions and unchanged surviving balances. Deliberately missing or
changed surviving rows and balanced leftover rows of a deleted ledger must
still fail. The node regression reopens real
WAL/Pebble stores and calls `Applier.RecoverAndReplay`, and separately drives
asynchronous follower catch-up. It establishes those paths, not an OS-process
restart or a new remote Antithesis campaign. A fixture rejected by policy or
coverage guards never establishes the sentinel failure.

Preparation mutates the in-memory FSM before durable commit; sentinel reads
occur after that commit, so a failed check leaves the writes durable and
propagates a fatal error. This domain owns the expectation reduction; durable
WAL layout and checkpoint reconstruction remain with the recovery domain.

### Lifecycle coverage is a closed set

Lifecycle cleanup is correct only when the proposal declares the complete set
of current-state keys that the FSM may inspect or delete. The declaration must
cover every affected current-state key while preserving immutable history.

Review the boundary between the producer and apply for each lifecycle path:
ordinary writes, metadata-only orders, state transitions, skipped orders,
idempotent replays, and mirror ingestion. A producer must expose the trigger
and expected cost of any state-dependent enumeration, and apply must not widen
the read horizon to compensate for an incomplete plan. A candidate set may
depend on persisted state, but its cardinality, cost shape, and validation
evidence must be explicit. Admission must release every lifecycle lock before
waiting for the proposal future and must never retain one through FSM
application.

The minimum evidence is a deterministic matrix that compares the declared
keys, proposal bytes, and durable deletion set for the same request with
unrelated persisted rows added. Add separate rows for type transitions and
for a delayed or cancelled proposal. If the candidate set or cost changes,
record the trigger and cardinality that explain it. A functional cleanup test
alone does not prove that the enumeration cost or lock lifetime is safe.

## Hot-path capability proof

Do not stop at names such as `WriteSession` or `Scope`. Inspect concrete fields,
embedded types, interfaces, closures, callbacks, iterators, error paths, and
technical-update dispatch reachable from apply. The transition may write a
Pebble batch, but it must not call `Get`, `NewIter`, or another node-local read
source to decide the committed result.

Likewise, direct access to a registry, raw `WriteSet`, derived parent,
`KeyStore`, cache iterator, or retained accessor is a potential coverage bypass.
Report it only after tracing a production-reachable call and showing an
undeclared value can influence `T`. Test-only helpers and recovery/admission
readers are not violations merely because they use the same lower-level types.

The write side is capability-restricted as well. Inventory every
`OpenWriteSession` call site and establish its lifecycle owner, batch boundary,
close/error paths, and repository allowlist status. Apply handlers may use the
existing scoped write path, but must not open or retain their own main-store
session. A new call site is in scope when it expands apply-reachable capability
without both a concrete lifecycle justification and the repository's static
enforcement; a separately owned recovery or synchronization writer is not an
apply violation merely because it uses the same DAL API.

## Accepted-order immutability and failure prefixes

Capture `processing.MarshalOrderBusinessIntent` before and after conversion,
coverage enrichment, planning, apply, skip/rollback, audit construction, and
response construction. Compare bytes and ownership of nested protobuf messages,
maps, slices, postings, metadata, and ledger configuration. Technical fields
explicitly excluded from the business-intent hash may change; business payload
may not. An alias is a finding only when a reachable mutation occurs before
audit capture or changes authoritative evidence or behavior.

For rejection, coverage miss, skip, panic/invariant, and merge failure, enumerate
the actual mutation sequence and persisted prefix. State which temporary
overlay changes are discarded and which audit/sequence/idempotency effects are
contractual. A silent `return nil` or `continue` is not automatically wrong;
prove that its branch is contractually impossible or that it leaves a divergent
or falsely successful result. Assertions must uniquely identify the intended
failure branch.

A completed `meta()` lookup can produce an audited VM refusal when the
value is absent or invalid for the declared type.

A forwarded order carries `PRELOAD_UNAVAILABLE` in its journal. The FSM first
checks for a retained idempotency outcome. If order processing reaches the
forwarded order and it is eligible for a transaction-reference skip, the
handler checks the ledger and reference before deciding the preparation gap.
An eligible reference conflict produces a skip log. If the order reaches the
gap, it returns an uncommitted refusal at that batch position and apply
discards the earlier staged writes. The skip matcher never converts
`PRELOAD_UNAVAILABLE` itself into a skip log. Order processing returns
`Describable`. Apply handles `UncommittedFailure` first and requires
`SerializableError` for an audited failure.

## Numscript VM execution state

A scripted order carries inline text or a versioned library reference, plus
business variables. Admission compiles to validate and predict effects, but
that program is local and is not committed. Each FSM replica resolves the text
under declared coverage, compiles it with its bundled Numscript library, binds
the order's variables, and executes the VM. Audit replay takes the same text
path. See [numscript-library.md](../architecture/subsystems/scripting/numscript-library.md).

The `RequestProcessor` owns a parsed-script cache and a verified warm
VM cache. Admission owns a separate `NumscriptCache`; it shares neither
programs nor VM instances with apply. Cache size is node-local. Cold compile,
verification, warm hits, LRU eviction, and a previous order's
variable values may change cost but not the transition. A warm VM must never
execute concurrently or retain a completed run's store, Scope, or proposal
plan. A run that fails or panics must leave the VM reusable for the next
order. A cache hit must match the exact local compilation and verify
that the current variables fit its layout.

**Committed inputs.** The resolved script text, business variables, `force`,
and balances and metadata available through the proposal's gated `Scope` fix
the outcome for one binary. A library reference must resolve only through its
declared preload coverage; it may not trigger a Pebble read during apply. The
XXH3-128 script hash is a cache key, not a collision-resistant commitment. Its
security premise is cluster-wide write scope (see
`authentication-authorization-boundaries`).

**Cross-version boundary.** Text-only orders remove dependence on a committed
bytecode version. They do not guarantee that two Numscript versions give the
same business result. Include Raft entries accepted before an upgrade but
applied afterward, WAL replay after a restart, and checker replay when
assessing a semantic change. A node-local flag or binary default must not
select a different apply interpretation for the same committed entry. The
pre-RC development contract reset state across such changes. From
`v3.0.0-rc.1` onward, preserving history across a semantic change requires an
explicit, tested upgrade boundary.

**Equivalence scenarios.** Compare the complete result — postings, metadata,
error reason, audit bytes, and writes — for the same committed order across:

1. a cold cache and a warm hit;
2. size-one caches with interleaved scripts forcing eviction;
3. one script with different per-order variable values;
4. a VM left dirty by missing funds or a recovered store panic;
5. inline and library-reference orders resolved from declared coverage;
6. apply and audit replay under the same library.

The focused entry points are `TestSafeExecFromText_ColdWarmSameOutcome`,
`TestProduce_TextScript*`, and the warm-instance `TestSafeExecCompiled_*` tests.
A finding needs a concrete pair of incidental histories with a different
component of the transition; a slower cold path alone is not a finding.

## Sentinel apply and replay evidence

`TestSentinelRaftApplyLifecycle` and `TestSentinelRaftAntithesisEmission` drive
the production applier through live commits, startup WAL replay after durable
reopen, and spool replay. Bootstrap runs with sentinels disabled; require
completed nonempty sentinel evidence from the reopened target path's first
business commit and independently verify its final durable horizon and volumes.
Setup-only success is insufficient. A valid balanced
entry beyond `HardState.Commit` must remain unapplied on startup.

`TestSentinelRaftPipelinedCommitBoundary` and
`TestSentinelRaftCommitAntithesisEmission` prepare a later batch before committing
the earlier one. The earlier sentinel must use its captured expectations and
pinned committed snapshot, not the live cache. Missing or wrong balanced pairs
must fail the exact-value check even though aggregate conservation would pass.
The committed bytes remain durable after the check fails; successful-completion
coverage and the published apply horizon must not advance through that failure.
These are real local-store lifecycle fixtures, not distributed election or
network-fault executions. Cross-replica account/audit comparison is an
additional workload oracle; it is not a digest of the entire in-memory cache.

## Reachability, evidence, and rejection

Each finding must provide:

1. exact proposal/order/technical-update entry and production dispatch path;
2. equivalent committed pre-state plus the local difference being varied;
3. the first branch, read, iteration, alias, or capability that observes it;
4. exact mutation order and the differing component of `T`;
5. existing guards and why they do not reject or normalize the state;
6. a deterministic reproduction or executable test plan and the test gap.

Reject or downgrade a hypothesis when the path is test-only, admission-only,
unreachable under protobuf/plan validation, normalized before any authoritative
effect, or requires different committed inputs. Missing tests, broad type
capabilities, stale comments, possible map iteration, or theoretically
different cache contents are investigation leads, not P0/P1/P2 evidence.
Conflicting or absent intended behavior becomes an audit question.

## Severity

Use the native P0–P3 scale with demonstrated impact:

| Priority | Domain application |
| --- | --- |
| P0 | Reachable replica or replay divergence that can corrupt or permanently fork authoritative ledger/audit state, or an equivalent catastrophic integrity failure. |
| P1 | High-impact deterministic failure of committed apply, broad cache/audit corruption, or loss of an essential enforcement boundary with a concrete reachable path. |
| P2 | Bounded operation rejection, partial-effect, or cache/coverage correctness failure with material business or recovery impact but no established cluster-wide corruption. |
| P3 | Minor correctness impact supported by evidence; style, optional hardening, and performance-only suggestions remain excluded. |

The audit domain is P0 because its worst credible failure is replica divergence;
individual findings still use demonstrated severity. Do not label every coverage
miss or cache bug P0. P0/P1/P2 require the native concrete-path evidence
standard, and every first-pass finding remains a hypothesis until challenged.

## Ownership and deduplication

One finding represents one root cause and required correction even when it has
several operation types or cache symptoms. Use stable IDs
`fsm-determinism-cache-coverage/<root-cause-name>` without line numbers,
severity, run identifiers, or changing symptom counts.

| Adjacent domain | Boundary |
| --- | --- |
| `accounting-invariants` | Owns conservation, amount ranges, balance/volume truth, transaction atomicity, and Numscript/direct-command semantic equivalence. This domain owns whether apply obtains and uses its inputs identically; deduplicate by root cause and correction. |
| `raft-membership-leadership` | Owns quorum, log commitment, membership, leadership, transport, and snapshot-install ordering. This domain assumes a committed proposal/index and owns pure transition equivalence and cache convergence. |
| `persistence-restore-replay` | Owns checkpoint, durable layout, export/import, and reconstruction correctness. This domain owns replay transition equivalence and the next apply's tolerance of valid reconstructed cache state. |
| `read-consistency-projections` | Owns served-index barriers, projection convergence, rebuild, and pagination. This domain ends at authoritative apply/cache state, though projection mismatches may be evidence of it. |
| `configuration-startup-contracts` | Owns configuration resolution, validation, persisted identity/schema, and wiring. This domain owns the strict prohibition on node-local configuration influencing committed apply. |
| `idempotency-retries-partial-failures` | Owns logical request identity and retry/unknown-outcome semantics. This domain owns deterministic application of the committed idempotency state and proposal. |
| `integrity-verifier-soundness` | Owns whether checker comparisons can detect corruption. Checker evidence does not replace this domain's apply equivalence proof. |
| `concurrency-lifecycle-shutdown` | Owns goroutine lifetime, cancellation, race, and shutdown behavior. This domain owns scheduling dependence only when it changes the committed transition. |
| `api-boundary-contracts` and `authentication-authorization-boundaries` | Own wire conversion, public errors, presence, protocol admission, authentication, and permission. This domain begins after committed proposal bytes are fixed. |
| `test-reachability-enforcement` | Owns whether tests/models are collected and enforced by CI. Test gaps here support runtime findings but are not separate coverage-only findings. |

Follow calls outside manifest paths only when necessary to prove the apply/cache
failure, loading the relevant authoritative contract. If the root cause and
required correction are entirely in a neighboring domain, record the boundary
or residual risk rather than duplicating its finding.

## Contract limits

- Admission may use node-local policy to reject before proposal. Different
  admission decisions across leaders are not apply divergence.
- Cache contents need not be byte-identical when the architecture declares a
  semantically irrelevant representation difference; every read result and
  subsequent deterministic transition must still agree.
- Apply-time writes to a `dal.WriteSession` are allowed. Apply-time reads from
  the main store are not.
- Coverage misses are deterministic internal `UncommittedFailure` rejections,
  not audited business outcomes or proof that replicas diverged. Investigate
  their producer and mutation ordering before assigning severity.
- The domain does not require compatibility with formats before
  `v3.0.0-rc.1`. Compare released binaries against the documented upgrade path;
  compare mixed binaries only when the target release supports a rolling upgrade.
- Dynamic scenarios are optional evidence strategies, not authorization to edit
  tracked code, operate user infrastructure, or launch the audit from inside an
  audit provider.

## Execution and publication

After this manifest has been reviewed and merged, the trusted outer workflow
may run:

```bash
bash scripts/ai-audit fsm-determinism-cache-coverage
bash scripts/ai-audit-challenge <audit-result.json>
```

Use the same clean exact `HEAD` for both passes. Raw and qualified artifacts
remain under ignored `build/ai-audit/`. Inspect the qualified report before
reporting confirmed findings. Jira publication is a separate explicitly
authorized action and is not part of this manifest PR.

## EN-2479 audit-key transition

Treat the 32-byte audit key as ordered Raft input. The leader's `crypto/rand`
call is outside apply; `TechnicalUpdate_AuditKey` carries bytes that each FSM
installs once. Prove two replicas receive identical bytes and hashes at the
same indexes, a second initialization cannot rotate the key, and orders cannot
commit before the key is durable. Cluster ID is node-local operational identity
and must not enter audit hashing. A retrying leader may generate a different
candidate; only the first committed value is authoritative. The adjacent
persistence audit owns checkpoint and cross-cluster restore parity.

## Atomic creation metadata (EN-2686)

CreateLedger stages initial metadata in the canonical ledger-metadata keyspace in the same proposal as ledger identity, boundaries and initial schema. Committed metadata limits apply before staging; creation metadata requires no additional preload read and cannot mutate the audited order.

New CreateLedger orders validate initial account-type segment constraints and
equal-specificity pattern conflicts in sorted name order before allocating a
ledger ID. The first error and failure audit entry must be replica-identical.
Audit replay uses the historical creation rule for previously successful
orders, including definitions newly rejected during apply. Successful new
creations must reconstruct the same log under that historical replay rule.

For normal and mirror creation, do rejection, proposal rollback and idempotent replay preserve initial metadata atomically without a second save, new metadata read dependency, duplicate allocation or order mutation?

Do new CreateLedger orders reject invalid or conflicting initial account types
without allocating a ledger ID, and does audit replay still reconstruct both
those historical successful definitions and newly valid creations?

See [the creation contract](../architecture/subsystems/api/atomic-ledger-creation.md) for the authorized semantics and regression evidence. Treat HTTP response/forwarding, actual FSM readback, keyed replay, second complete checkpoint after a meaningful mutation, and primary-projection tampering as separate evidence oracles; a helper-only test does not prove every boundary.

## Controlled drain apply boundary

`DrainMarker` and `DrainRelease` are Raft-ordered technical updates. For the
same prior state, proposal bytes and index, every voter must select the same
first marker decision, captured member set, cutoff and release outcome. A
duplicate marker cannot move the cutoff; a released epoch cannot be reused.
After an active cutoff, applying a later business order or non-drain technical
update must reject it deterministically, including when that proposal was
accepted before local admission closed. The local write gate and status fsync
are outside FSM determinism and belong to the runtime and persistence audits.

Compare identical marker, duplicate, post-cutoff order and release proposals
on equivalent FSMs with cold and recovered state. Verify decision bytes, applied
indexes and business/audit effects, then repeat across the supported rolling
upgrade boundary. The RC.7 drain preflight checks peer reachability and node
identity. The operator owns the fresh-volume RC.6-to-RC.7 boundary.

## Prepared-query target updates (EN-2601)

`UpdatePreparedQueryOrder.target` changes the stored target and filter in one
covered FSM mutation. The audit log carries both target values. RC.7 does not
replay pre-cutover orders. Compare log bytes and target and filter readback
after replay of the same RC.7 order on equivalent FSMs.

## Query checkpoint schedule time zones

`SetQueryCheckpointSchedule` apply parses the committed cron. A `TZ=` or
`CRON_TZ=` zone resolves through node-local tzdata and `ZONEINFO`, so admission
accepts only `UTC` followed by a space. The check ships with the RC.7
fresh-storage cutover, so every committed schedule passed it. Report any path
that commits a schedule with another zone, and any other apply
path whose validity depends on a library's implicit node-local lookup.

## Transaction account metadata address failures

Caller metadata and merged script metadata must use the same deterministic
address selection: the lexicographically smallest invalid address determines
the typed failure, with empty sorting first. Metadata shape/entity limits and
command budget retain precedence in apply. Account metadata writes are staged
only after all addresses pass; posting/transaction writes staged earlier roll
back on rejection. The failure audit and fresh-key idempotency outcome remain
intentional committed effects. Admission rejects malformed caller addresses
before proposal but cannot be the sole apply protection.

The evidence oracle compares independently decoded identical proposal bytes at
the same Raft index on equivalent machines: exact expected FailureDetails,
audit bytes/hash, frozen keyed replay and unchanged business projections and
account metadata. Retain the individual-error and metadata-limit regressions.
See TestValidateOrder_TransactionAccountMetadataAddresses,
TestProcessOrder_AccountMetadataAddressFailure and
TestAccountMetadataAddressFailureSameAuditOnReplicas.

The source RC binary selects errors through unordered traversal, so a normal
write-enabled mixed-binary rollout is unsafe. The
[upgrade procedure](../../ops/upgrades.md#account-metadata-address-validation)
requires maintenance committed and durably applied by every old voter before
the first replacement, held through sequential restarts and leadership transfer.
TestAccountMetadataMaintenanceBarrierSurvivesRecovery proves the FSM/recovery
gate, not a real mixed-binary deployment. Release validation must prove that
deployment separately. Historical audit failures and frozen outcomes retain
their stored details; already-diverged audit chains are not repaired by this fix.

## Technical-update submission boundary

Production submission through `plan.Builder.Run` rejects more than one technical
update and permits a technical update alongside orders only for MirrorSync.
Verify rejection before serialization/Raft submission, loader cleanup on both
preload paths, and unchanged standalone operational updates. Historical committed
compositions keep their interpreter; this admission guard must never become a
replay-time semantic change. Pair MirrorSync with real ingestion and a concurrent
ledger promotion: rejected ingestion must preserve the prior source head and
applied position through recovery; successful ingestion advances both.
See [the composition contract](../architecture/subsystems/fsm/technical-update-atomicity.md).

## Generated code and shared primitive closure

Include the implementations under `tools/protoc-gen-dethash`,
`tools/protoc-gen-reader` and `tools/protoc-gen-skippable`, their descriptor
inputs and the generated messages consumed by apply and audit hashing. A
successful build or agreement between two callers of the same generated helper
is insufficient evidence. Follow each candidate through a real production
consumer and identify the committed or audited observation it can change.

| Surface | Independent check | Required production witness |
| --- | --- | --- |
| Deterministic serialization | Equal nested map contents with different insertion orders; explicit sorted-key wire expectations and separate standard-runtime decode, including default/map-free controls | Business-intent bytes or audit hashes at the same committed index; do not assume different deterministic protobuf implementations promise identical byte ordering |
| Generated reader ownership | Mutate retained nested map, slice, byte and oneof aliases through the exposed interface, then compare the original payload and intent bytes | Accepted-order lifetime through audit capture; distinguish deliberately live views from an actual reachable mutation capability |
| Proposal stamping | Descriptor field number and kind, explicit fixed64 bytes, generated marshal and standard decode with an existing nonempty prefix | The real plan stamping path preserves other fields and the full supported index range |
| Skip-policy generation | Enumerate descriptor annotations independently and compare all generated action whitelists, including unannotated and unknown controls | Actual admission plus a permitted skip after a staged write, a forbidden reason, rollback, skip audit and later-order behavior |
| Key-value and bitset helpers | A map oracle distinguishing absent/defined-zero/replaced values; bit positions 0, 63, 64 and 65 with explicit expected word bytes | Attribute old-value capture, write-set rollback and reversion cache/snapshot consumers at an established observation boundary |

Use the existing `reader_immutability_test.go` files in commonpb, raftcmdpb and
auditpb and the predicted-index tests as evidence leads. Inspect generated
output as well as generator source. Any regeneration or descriptor mutation
needed for a diagnostic belongs in a temporary isolated fixture, with nested
module boundaries and pinned tooling preserved; a native audit never edits the
tracked checkout. Record unexecuted checks as plans and unavailable evidence as
residual risk.

For a generator change affecting an RC.7 or later released format, retain
nonempty intent and audit fixtures from the preceding supported RC with their
recorded bytes and hashes. Candidate-generated expectations cannot prove
historical compatibility. Verify old/new interpretation during supported
mixed-version apply after RC.7 and record unavailable release fixtures as
residual risk. RC.6-to-RC.7 is an explicit fresh-storage boundary.

These paths extend the existing determinism and immutable-order contract.
`api-boundary-contracts` owns published wire compatibility, projection fidelity
and request presentation; this domain owns consequences for apply, hashing and
rollback. The concurrency domain owns helper races and resource lifetimes.
Do not infer linearizable shard size or snapshot semantics while writers are
active: compare entries and counters at a controlled quiescent boundary, and
establish the real synchronization contract before reporting a defect.

## Generated reader ownership through oneofs

Reader capability checks include `tools/protoc-gen-reader`, generated facades,
and account-type consumers of cached ledger configuration. A reader must never
return protoc's mutable oneof group wrapper, even when nested within another
reader, map or list. Typed arm getters retain message-reader and defensive-copy
semantics; discriminators preserve selected zero/empty, nil-message and typed-nil
wrapper identity. `Mutate()` is the explicit deep-clone boundary. Borrowed views
remain live: this contract does not make mutation through a retained raw owner
safe or provide a snapshot. See [the reader contract](../contributing/protobuf.md#read-only-protobuf-views).

Use the generator's descriptor-to-executable fixtures and the commonpb/raftcmdpb
`reader_oneof_test.go` tests alongside existing immutability regressions. Exercise
actual Order and Proposal batch/policy variants; traverse nested postings,
metadata and configuration, mutate deep clones and compare original bytes.
Include byte-arm copy isolation and inactive/default/nil arm access. Preserve
the borrowed traversal allocation assertion and allocation benchmarks.
`accounttype/validate_reader_test.go` must retain raw/reader validation parity,
selected nil constraints, empty regex versus unset, and sorted error selection.
These facade changes must not alter wire encoding, persisted state, raw FSM
dispatch, coverage, or the existing proposal cutover boundary.

## Account lifetime and purge evidence

Use [the account lifecycle contract](../architecture/subsystems/attributes/account-lifecycle.md)
for the incarnation boundary. The canonical volume and metadata keys still
identify coverage and primary rows. The cache slot combines the attribute ID
and tag with the incarnation birth. Coverage-only declarations use the owner
at apply. Disk-loaded seeds carry the birth read from the same snapshot as the
value. Check that apply rejects incarnation and attribute seeds at or beyond
the next log sequence before mutating the cache. Withhold the purge commit
while a re-fund is prepared and verify that an old seed can fill its original
slot without becoming visible to the new birth. Concurrent NORMAL first
funding must succeed. A steady TRANSIENT account can store metadata under an
undated owner.

For terminal `EPHEMERAL` closure, compare the live volume-cell count across all
assets and colors after each successful order. Include metadata-only
writes, same-proposal birth and closure, partial drains, rejected/skipped
orders, and re-funding after closure. The cache and primary-store deletion must
be one deterministic transition; FSM apply may not scan Pebble to discover
metadata or volume keys. Add an EPHEMERAL type or remove a more-specific NORMAL
type to expose an EPHEMERAL fallback. Require existing incarnations to remain
unchanged until an account write touches them. Later funding, draining or
metadata writes use the chart visible at that order, including conversion to EPHEMERAL and
closure at zero live cells. A newly opened matching account must still close
at zero live cells. Account-type admission must not enumerate
stored incarnations or grow its plan with matching account cardinality.
Checker detection and checkpoint retention belong to their own audit domains.

The model oracle in `tests/oracle/` applies the chart visible at each successful order only to accounts
written by that order. Its state forks must preserve untouched
current state while later writes can convert and close older accounts. The
deterministic account-lifetime tests cover type-only preservation, ordered chart
selection and terminal metadata cleanup independently of a stochastic run.

## Order-boundary ephemeral lifetimes

Each successful order finalizes ephemeral lifetimes in the proposal overlay. A drain followed by funding creates a new birth even in one atomic batch; a temporary zero between postings of one transaction does not close it. Old cache slots remain unreachable, old primary ranges are deleted before final new-lifetime writes, and rejection discards all staged transitions.

Run TestEphemeralOrderLifecycleAtomicityAndAccounting and TestCheckerFSMEphemeralLifecycleIndependentOfBatchBoundaries. Compare batch sizes 100, 50 and 1; retain controls for remaining asset/color balances, skipped orders, repeated closure/rebirth, transient ownership and rejection after staging a new lifetime. Surviving re-funded values must still be checked by the post-commit sentinel.

## Mixed proposal finalization

Ordinary NORMAL and TRANSIENT addresses retain pre-existing proposal-boundary finalization, proposal-minimum birth sequences and proposal-wide volume annotation deduplication. Only addresses matching current or proposed EPHEMERAL patterns use per-order incarnation bookkeeping, including earlier NORMAL writes before a metadata-only conversion or removal of a NORMAL override. Actual candidate persistence follows each successful order chart; chart-only changes do not retroactively convert untouched accounts. Candidate transition journals preserve conservation and sentinel evidence across closure/rebirth; final stored values contain only the surviving incarnation. Apply, audit replay and independent folds retain declared coverage and the same boundary.

For script dependency discovery, admission predicts metadata invalidation only for current or proposed EPHEMERAL address patterns, including hidden fallbacks and future chart conversions. Ordinary mixed-batch addresses get no predictor incarnation or balance reads. Candidate live-cell state reuses balance overlays and tracks zero/nonzero flags; closure clears only indexed candidate metadata. Preserve skipped-order parity and all-asset/color closure without enumerating retained state or creating incarnations in admission. Exercise `TestEphemeralMetadataIgnoresNormalCellsInMixedChart`, `TestEphemeralMetadataWaitsForAllAssetsAndColors`, and the admission chart-conversion and skipped-addition controls.

Admission observes the ledger chart through the preload builder's immutable
ledger-cache reader with collision-tag validation and a Pebble fallback for
missing, tombstoned or nil entries. This speculative observation never grants
coverage or supplies a preload seed. Exercise hot-cache primary-read avoidance,
cache replacement between attempts, cold fallback, and unchanged in-batch
conversion/skip parity. Predictor edits must not mutate cached account types.

Processor account effects capture the first prior cell state and latest value before
successful order finalization. Exercise this production writer separately from
raw-accessor finalization controls: repeated writes must read prior state once
per distinct cell per order, temporary zero must not close an account, and
skipped overlays must publish no capture. Check capture errors before staging writes and preserve overlay discard. Compare admission metadata resolution with direct and Numscript apply
across refill, closure/rebirth, and metadata-only chart conversion after earlier
NORMAL writes. Vary retained-cell counts and repeated writes in writer cost
checks; neither classification nor prior-state reads should repeat per posting.

Proposal candidate discovery shares a conservative collector across FSM,
admission and decoded audit orders. Check attempted additions even when skipped,
removed/re-added names and ledger isolation. Selection does not advance the
order-visible chart; each caller retains that responsibility. The independent
incarnation verifier remains a separate oracle for actual lifetime decisions.

FSM and admission share pure live-cell arithmetic and the effective-type closure
predicate. Apply rejects an arithmetic inconsistency; admission accepts only its
existing speculative underflow clamp. Compare valid order boundaries with the
independent incarnation verifier, and retain separate arithmetic-limit tests.
Shared code must not replace the independent verifier's lifetime calculation.

Order completion belongs to the required `SignalSink.CompleteOrder` contract,
not an optional scope capability. Verify original covered scope propagation,
historical snapshot capture and successful overlay commit before completion,
and first-usage absorption before lifecycle finalization. Skips only absorb
signals; no-log and replay-reference outcomes bypass completion. Exercise
`TestProcessOrdersCompletionFailureAbortsBatch` to prove completion errors
abort before later orders and merge, alongside lifecycle and checker replay
controls for live/replay parity.

## Explicit account effects

Processors own order-local first/final volume snapshots and touched metadata
only for conservative EPHEMERAL candidates. Select from the covered initial
chart and immutable proposed additions, retaining hidden fallbacks and removed
patterns. Ordinary writes allocate no capture maps or snapshots. Candidate metadata
effects retain each key's latest deletion flag. First-usage dates come from audited logs,
not duplicated metadata effects. Completion consumes successful effects after historical snapshots
and first-usage absorption. Check direct postings, Numscript, reverts,
metadata-only and mirror source dates; skipped effects must be discarded with
staged writes. Finalization uses the covered scope and order-visible chart,
without optional writer capabilities or parent-write-set discovery. Raw-store
controls construct effects only in test adapters. Retain temporary-zero,
rollback, grouped/split usage, independent checker and second-checkpoint
restore evidence. Capture costs scale with distinct candidate order keys. Exercise 50 ordinary
Numscript orders in normal-only and mixed charts, requiring nil effect maps
and preserved scoped writes. Retain future conversion, hidden fallback removal,
skipped additions and type-name reuse controls. Ordinary
accounts retain proposal-boundary lifecycle semantics.
