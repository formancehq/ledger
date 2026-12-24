# Admission terminal verdicts

Admission runs before consensus and before the FSM's idempotency dedup gate. A
request that admission refuses never reaches that gate, so a refusal can deny
the replay of an outcome the cluster already froze under the request's
idempotency key. It also leaves no audit entry. This document defines when
admission may refuse a request on its own and when it must forward the request
to the FSM. The [audit](admission-terminal-verdicts-audit.md) classifies every
current admission-time refusal against it.

## The criterion

> Admission may return a terminal verdict for a request only if, for every
> cluster state in which the request's idempotency key is not already frozen,
> the FSM applying that request would reach the same verdict. A verdict that
> depends on committed state (balances, registries, policy, signing keys), on
> node-local configuration, or on a check the FSM performs only after a
> state-dependent branch (skip matching, dedup, deletion) does not qualify and
> must be forwarded. Verdicts that qualify are functions of the request bytes
> alone, reached on an FSM path no state-dependent branch can bypass.

The criterion protects two contracts:

1. **Replay.** Within the idempotency TTL, a retry with the same key and the
   same content returns the frozen outcome
   ([idempotency](idempotency.md#behavior-matrix)). A refusal at admission is
   evaluated before the FSM can look the key up.
2. **Audit.** A refusal that depends on committed state is a business decision
   and belongs in the audit chain
   ([replicated-policy refusals](validation.md#replicated-policy-refusals)).
   Admission reads that state without a read barrier, so its view can also be
   stale.

## Terms

**Terminal verdict.** An error admission returns before the proposal reaches
Raft that the client must not retry with the same content: any `ErrorKind` other
than `KindUnavailable`, plus the signing statuses `Unauthenticated` and
`PermissionDenied`. Retryable refusals (`MAINTENANCE_MODE`, `WRITES_BLOCKED_*`,
`NO_LEADER`, `INDEX_BUILDING`, a full propose queue, a stale proposal) delay a
retry without denying it, so the criterion does not govern them. Two cases do
not count as verdicts on the request: a storage read failure that surfaces as
`Internal`, and a context cancelled by the caller.

**Request bytes.** The verified `ApplyBatch` (requests and idempotency key) and
the tables compiled into the binary that interpret it: validators, the
skippable-reason whitelist, the supported index ids, the Numscript compiler.
Those tables can change between releases; see
[release changes](#release-changes-to-a-qualifying-check). A Numscript library entry is not request bytes: a reference names stored
state, and even an exact version, immutable once saved, can be missing on one
attempt and present on the next.

**Frozen key.** An idempotency key with a live entry in the FSM idempotency
registry (`BucketZoneIdempotency`), written by `applyProposal` for a committed success
or by `recordIdempotencyFailure` for an audited definitive failure. It stays
live until its `expires_at` or until a committed `IdempotencyEviction` removes
it. A key is frozen for exactly one content hash.

**State-dependent branch.** A branch the FSM takes or skips depending on
committed state, and through which it can commit an outcome for the batch
without evaluating a later check. The branches on the apply path are listed
[below](#fsm-order-of-checks): the dedup gate, the ledger-deletion and
ledger-existence checks, and skip matching. A check *bypassed* by such a branch
is one the FSM does not evaluate when the branch is taken.

**Forward.** Admission keeps the order in the proposal instead of refusing it,
with whatever technical marker the FSM needs, so the FSM applies it in log
order. The form depends on where preparation stopped:

- Plain forwarding: the order carries its declared coverage and the FSM reaches
  the verdict itself (metadata limits, a missing Numscript reference under
  [#2508](https://github.com/formancehq/ledger/pull/2508)).
- An unavailable preparation read returns retryable `PRELOAD_UNAVAILABLE`
  before submission. A later successful admission can replay a retained
  outcome under the same key.
- Re-plan forwarding: a `VERIFY_PREPARATION_FAILURE` preparation journal tells the FSM
  that admission's Numscript planning failed. The order carries the keys
  planning read and the journal of their observed values. Past its own state-dependent
  branch the FSM repeats compilation and runs the VM if compilation succeeds, without staging any effects. The same
  failure over the same values is the verdict, audited and frozen. Anything
  else is the retryable `STALE_INPUTS_RESOLUTION`, so a fresh request does not
  loop. Compilation and argument binding of a stored script are forwarded even
  without an idempotency key so the FSM can evaluate the ledger prerequisites
  first. Static inline validation still runs before submission.
- Limit forwarding: `READ_LIMIT_EXCEEDED` lets the FSM reach the scripted
  order's preparation only after earlier orders, ledger checks and reference
  checks. The per-order budget includes its prerequisite and handler reads,
  and the batch budget includes every order. An oversized keyed batch that
  cannot carry its plan or finish preparation instead carries
  `ExecutionBatch.plan_limit_exceeded` and only the key preload. The FSM checks
  for replay or key conflict before returning the batch limit. Both limits
  return uncommitted `EXECUTION_PLAN_TOO_LARGE` when reached.

## FSM order of checks

`Machine.applyProposal` (`internal/infra/state/machine.go`) evaluates a keyed
business proposal in this order:

1. Checkpoint-trigger position, then audit-key presence and audit-sequence
   exhaustion.
2. Drain fence: `MAINTENANCE_MODE`.
3. Stale proposal (`checkStaleProposal`): `STALE_PROPOSAL`, retryable.
4. Preload, cluster-policy controls, technical updates.
5. **Maintenance gate**: `MAINTENANCE_MODE`, retryable, before the dedup gate.
6. **HLC**: `AdvanceHLC` computes the effective date. The dedup gate's expiry
   check reads it.
7. **Dedup gate**: a live key with the same hash replays the frozen success or
   failure (`Replayed`, no audit entry). A live key with a different hash is an
   audited `IDEMPOTENCY_KEY_CONFLICT`. A missing, expired or evicted key falls
   through.
8. **Orders, in sequence** (`Processor.processOrders`,
   `internal/domain/processing/processor.go`). For each order:
   1. Decode the preparation journal and open the covered scope.
   2. Order processing. For a ledger-scoped apply, `processApply` checks ledger
      deletion (`LEDGER_DELETED`) and existence (`LEDGER_NOT_FOUND`), mirror
      mode and log-id exhaustion, then dispatches to the handler. See the
      [precedence of covered ledger checks over handler observations](../fsm/preload.md#ordered-preparation-reads).
      For `CreateTransaction` the handler checks the reference length, the
      reference conflict, the Numscript reference, and then compiles and
      executes the script, or re-plans it when the order carries
      a `VERIFY_PREPARATION_FAILURE` journal.
   3. **Skip matching**: if the handler returns an error whose reason is in the
      order's `skippable_reasons`, `matchOrderSkip` turns it into an
      `OrderSkippedLog`. The order's staged writes are dropped and the batch
      continues. Any other error fails the batch at this order.
9. A failure is audited and frozen under the key, unless it is an
    `UncommittedFailure`. On success, account-date bookkeeping follows, then the
    result is committed and frozen.

Skip matching reacts to the first error the handler raises. Any check the
handler runs after a skippable one is bypassed when the skip fires. For
`CreateTransaction` that covers Numscript resolution, compilation and execution,
which run after the reference-conflict prologue.

## Reading the criterion

**The dedup gate is the quantifier.** In a state where the key is frozen, the
FSM replays or reports a conflict, whatever the content. The criterion
quantifies over the other states only. A qualifying check therefore never
prevents a replay: no attempt carrying the refused bytes can pass admission,
reach the FSM and freeze an outcome. A keyed request whose key is frozen for
*different* content gets the qualifying refusal instead of
`IDEMPOTENCY_KEY_CONFLICT`. Both are terminal, and no retained outcome is lost.

**Unconditional evaluation.** That argument holds only if admission evaluates
the check on every attempt. A check that admission runs only in some cluster
states lets an attempt with the same bytes pass in a state where the check did
not run. That attempt can commit and freeze an outcome. A later retry, in a
state where the check runs, is then refused. The check is
[bypassed](#terms) at admission even if it never is in the FSM.

**Reason precedence.** The FSM reports the first failing check in the order
above. For a batch whose order *k* has a byte-level defect, the FSM could report
an earlier failure instead: `LEDGER_DELETED`, or an earlier order's
`INSUFFICIENT_FUNDS`. Admission reports the defect. The criterion counts this as
the same verdict when admission evaluates the check unconditionally. Neither
reason commits anything for those bytes, and no frozen outcome or audit entry
exists that could contradict the admission refusal. No such allowance applies
when the earlier branch can *commit*: skip matching commits the batch without
compiling the skipped order's script.

**Authentication sits at admission.** Signature and signing-key checks decide
who may write. Forwarding them would let unauthenticated callers append Raft
entries. Where such a check depends on committed signing state and can deny a
replay, it stays at admission and needs a retained-outcome lookup or an explicit
policy decision. It is not forwarded.

**Node-local verdicts cannot be forwarded.** The FSM must not read node-local
configuration ([invariant 2](../fsm/deterministic-fsm.md#34-node-local-configuration-and-rolling-upgrades)).
A terminal verdict that depends on it either becomes retryable, so that another
leader can serve the request, or needs a retained-outcome lookup.

## Worked examples

### Metadata limit: does not qualify (forwarded, #2472)

The original keyed batch carries a 900-byte metadata value and commits under a
1 KiB value ceiling. An operator then lowers the ceiling to 512 bytes and the
client retries after losing the response. A check at admission against the
policy it reads would refuse the retry with `METADATA_LIMIT_EXCEEDED`, and the
committed transaction would be reported as refused. The verdict depends on
committed policy, so it does not qualify.
[#2472](https://github.com/formancehq/ledger/pull/2472) removed the admission
check. The FSM's `validateMetadataAtApply` decides after the dedup gate: the
retry replays the frozen success, and a fresh request is refused and audited
([details](idempotency.md#replay-after-metadata-limits-tighten)).

### Missing Numscript reference: does not qualify (forwarded, #2508)

A keyed `CreateTransaction` references script `fees@1.0.0` and commits. The
ledger is then deleted, which purges its Numscript library. The client retries.
Before #2508, `resolveNumscriptReference` returned `NUMSCRIPT_NOT_FOUND` at
admission, before dedup, and the committed success was reported as not found. The
verdict depends on the library registry, so it does not qualify.
[#2508](https://github.com/formancehq/ledger/pull/2508) forwards the order with
the content key declared. The FSM replays a frozen key, refuses a fresh one with
`LEDGER_DELETED` (it precedes the reference read), or returns
`NUMSCRIPT_NOT_FOUND`.

### Unplannable library script: does not qualify (forwarded, #2508)

A keyed `CreateTransaction` references `fees@1.0.0`, which does not exist. With
#2508 the FSM refuses it with `NUMSCRIPT_NOT_FOUND` and freezes that outcome
under the key. `fees@1.0.0` is then saved with a script that declares a
variable the request does not pass. The client retries after losing the
response.

Admission now resolves the reference and planning fails on the missing
variable. The failure needs no balance or metadata read, and an exact version's
content never changes, so it looks like a function of the request. It is not:
the script comes from the library, and in the state where the version was
missing the FSM reached a different verdict. A refusal at admission would
return the planning error in place of the frozen `NUMSCRIPT_NOT_FOUND`.

Admission forwards the order with the re-plan marker, for an exact selector and
for `latest`. The retry reaches the dedup gate and replays. A fresh key is
re-planned by the FSM and refused with the failure admission observed, audited
and frozen ([details](idempotency.md#replay-after-a-referenced-script-is-removed)).
The same script sent inline qualifies: its text is in the request.

<a id="deterministic-failure-behind-a-state-read-does-not-qualify-forwarded-2508"></a>
### VM business failure after a completed read

A covered script that reads a missing `meta()` value proceeds as
`READY`. If an earlier order fails, its verdict takes precedence.
Otherwise the FSM can use a value that became present before apply and
execute successfully when the resulting accesses are covered. A definitive
VM refusal is audited and is retained for a keyed batch. Deferred
compilation uses `VERIFY_PREPARATION_FAILURE` and verifies recorded inputs strictly. See
[Numscript failures after a state read](idempotency.md#failures-reached-through-a-state-read).

### Unsupported Numscript features and static compile failures

Before proposing a library save, admission compiles parsed source without
binding request arguments. The FSM still decides syntax errors. Ledger's
compiler policy rejects unsupported asset scaling and `scoped()` in the
constructs the compiler lowers, even when the script declares the feature
flag. A fallback that the compiler omits from an uncapped `oneof` can still
mention a denied feature. That branch produces no executable instructions.
See the [library save contract](../scripting/numscript-library.md#syntax-validation).

Admission checks library saves and eligible inline scripts across the whole
batch before starting state-dependent Numscript preparation. A read-limit
failure on an earlier order therefore cannot hide a static refusal on a
later order, including on retries after the underlying metadata changes.
A denied feature, an exceeded compiler capacity limit, a static typing
error, or an invalid or missing required argument can reject an inline order
before proposal. With a key, this applies to orders without a
transaction-reference skip. Without a key, admission rejects the invalid
inline script regardless of its reference. The refusal creates
no audit entry or retained outcome, including on requests with a key. A
corrected request can reuse the key. This changes the order observed on
`main` when a missing metadata value previously let an earlier order reach
the FSM. A planning failure for a keyed library reference still goes
through the FSM so a retained outcome can replay before the script fails.

### Skip-predicted uncompilable script: does not qualify (forwarded)

Found by the Antithesis model test (run
`52668c672a0fe775af42c3603a851ab3-64-11`). A keyed `CreateTransaction` carries
`reference = "r1"`, `skippable_reasons = [TRANSACTION_REFERENCE_CONFLICT]` and
an inline script that does not compile. `r1` already exists in the ledger.

Before the fix:

1. Admission: `predictOrderSkip` sees `r1` in the reference registry and
   predicts a skip. `prepareOrderEffects` stops on that order before
   resolving or compiling the script. The batch is proposed.
2. FSM: the reference-conflict prologue fails, the reason is whitelisted, and
   the order is skipped. The batch commits as a success and the key freezes it.
3. The ledger is deleted, which purges the reference registry. The client
   retries the identical bytes.
4. Admission: `r1` is now absent, so no skip is predicted. Discovery compiles
   the script and `classifyResolutionFailure` terminates on the freezable
   `NUMSCRIPT_COMPILE_ERROR` (inline script, no mutable read). The client sees a
   compile error for a batch that committed.

The compile check is bytes-only, but admission evaluated it only when no skip
was predicted, which is a state-dependent decision. The FSM bypasses it through
skip matching. It does not qualify.

Admission stops execution preparation before the script if it predicts a
conflict the caller permits the FSM to skip. When planning is reached,
admission forwards planning failures for keyed orders with a verification
marker. An invalid unkeyed inline script is refused
before proposal even if admission predicts a skip. The retry in step 3 reaches the dedup
gate and replays. A fresh request whose reference is absent passes the
reference prologue, is re-planned by the FSM and is refused with the failure
admission observed
([details](idempotency.md#replay-after-a-skipped-scripted-transaction)).

### Uncompilable script with no skippable reasons: qualifies

The same inline script with an empty `skippable_reasons` list. `predictOrderSkip`
returns `false` without reading state and the script reads no balance or
metadata value, so admission compiles the script on every
attempt and refuses it with `NUMSCRIPT_COMPILE_ERROR`. On the FSM side, no
branch can commit the batch without compiling this order: skip matching is not
opted in, and the dedup gate is excluded by the quantifier. Ledger deletion,
ledger absence, a reference conflict and an earlier order's failure all refuse
the batch, which is reason precedence. `PRELOAD_UNAVAILABLE` commits nothing. No
attempt carrying these bytes can commit, so the verdict qualifies.

## What forwarding costs

A forwarded request costs what an accepted request costs: order conversion,
dependency discovery up to the failure, preload of the declared keys,
serialization, one Raft entry replicated to every voter and written to the WAL,
and one apply. When the key is not frozen, the FSM refuses the entry at apply.
Plain forwarding also writes a failure audit entry with the attempted orders and
freezes the failure under the key. An unavailable preparation read returns before proposal submission.

This is acceptable for three reasons:

1. The forwarded classes are uncommon: a policy tightened since the original, a
   deleted library or ledger, an opted-in skip whose prediction changed, a
   script that fails after reading state. The
   common byte-level defects stay at admission because they qualify.
2. Request transport caps bound the entry's size, and the work is the same as an
   accepted request's. No new history scan or lock spans consensus.
3. The alternative refuses committed operations. That breaks the idempotency
   contract, and for state-dependent refusals it drops the audit evidence the
   checker relies on.

## Release changes to a qualifying check

A qualifying verdict is a function of the request bytes *and* the binary's
compiled tables. A release that tightens an admission-only validator (one with
no FSM counterpart) changes that function. A keyed batch committed under the
previous release, and retried within the TTL against the new release, is
refused. During a rolling upgrade, a leader change between attempts has the same
effect. FSM-side checks avoid this: old and new voters must apply committed
entries identically ([RC upgrade policy](../../../../ops/upgrades.md#release-requirement-from-v300-rc1)).
A release that tightens an admission-only validator must either move the new
rule behind the dedup gate or document the client impact for retained keys.

## Placing a new check

1. If the outcome reads committed state (registries, balances, policy, signing
   state, ledger existence, a library script's content), forward it to the
   FSM. State that is immutable once written still counts when it can be
   absent.
2. If it reads node-local configuration, make it retryable or pair it with a
   retained-outcome lookup. Never move it into the FSM.
3. If it reads only the request bytes, check that admission evaluates it on
   every attempt. In particular, it must not run after a `predictOrderSkip`
   short-circuit or any other state-dependent `continue`. Then check that no FSM
   branch can commit the batch without it. If both hold, it may stay at
   admission.
4. For authentication, keep it at admission and document its replay behavior.
