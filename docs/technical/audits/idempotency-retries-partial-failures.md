# Idempotency, retries, timeouts, and partial failures

The companion manifest owns logical-operation identity, commit/response
ambiguity, partial effects, and recovery through the documented key-retention
window. Unkeyed attempts and expired keys remain outside the single-effect
guarantee. Error presentation at API boundaries is owned by
`api-boundary-contracts`; a transport code alone never establishes non-commit.

The service error boundary sends `grpc-retry-pushback-ms: -1` with a validated
`Unavailable` / `MAINTENANCE_MODE` rejection. That stops native gRPC retries;
it does not change the commit ambiguity of an earlier interrupted attempt.
Explicit application retry loops retain their policy. Preserve the actual
Antithesis factory's maintenance recovery regression below to prove that the
hint does not end retry-forever keyed recovery.

`UncommittedFailure` is a retryable technical interruption, not a frozen
failure. A keyed first attempt on this branch writes no audit entry or
idempotency result. An existing frozen outcome may still be replayed before
the branch is reached. Evidence must distinguish those cases and show that a
same-key retry after repair can establish one definitive outcome, while a
same-key retry of an earlier committed outcome does not execute it again.
Verify that the retained-key path returns before writing audit items.
`TestBuildAuditItemsRejectsReplayedLogReference` covers the invariant
failure if a replay reference reaches that boundary.

## Historical retries with missing posting amounts

An old keyed transaction may contain a committed posting without an amount;
its historical apply interpretation is zero. New admission requires amount
presence before the FSM's retained-key lookup. Retrying the identical omitted
payload under a retained key now returns `VALIDATION` before proposal, even
when the old outcome is frozen. It cannot recover that outcome by replaying the
same invalid request. Adding an explicit zero changes the business payload and
may conflict with the retained key; it must not silently replay the old result.
This is a client-facing compatibility limit, not a change to historical apply.

The evidence oracle must separate that historical case from a fresh invalid
request. A fresh missing-amount rejection creates no proposal, audit entry or
idempotency row, so a corrected explicit-zero request can reuse its key. Test
the historical case with an actual retained pre-change outcome through real
admission and inspect both the response and durable records; the fresh-case
regression alone cannot prove the historical retry behavior.

## Forwarded preload gaps inside a keyed batch

When a storage read error leaves preparation incomplete, admission can forward
the order with `PRELOAD_UNAVAILABLE` under a key or when it predicts a reference
skip. The FSM first checks for a retained outcome. With a fresh key, the batch
executes in sequence and the forwarded order
fails at its own position with the uncommitted `PRELOAD_UNAVAILABLE`. An order
that whitelists `TRANSACTION_REFERENCE_CONFLICT` is checked against its
transaction reference first and skipped when the reference exists. An earlier
order's definitive rejection (`INSUFFICIENT_FUNDS`, `VOLUME_OVERFLOW`, ...) is
therefore audited and frozen under the key and replays on retry. Admission's
overlay folds earlier effects without checking funds, so this ordering is what
keeps a retry-forever client from looping on a gap that masks a real verdict.
Evidence must show both directions: the earlier rejection wins and replays, and
a gap after successful orders discards their effects, leaves no audit or
idempotency row and lets a re-admitted retry under the same key execute.

Check the same replay precedence with a Numscript preparation journal.
Admission and apply share the reference resolver. Its loader failures remain
distinct from a journaled absence before the batch can retain
`NUMSCRIPT_NOT_FOUND`.
A journaled retry must replay a live result from an
unmarked proposal. A malformed journal presented under that key must be
irrelevant. Under a free key it must reject the order without audit or a
retained failure when processing reaches a mismatched read or would
otherwise audit a verdict with unhandled evidence. Exercise a committed
proposal carrying unrelated preparation evidence on a direct order that
would fail or skip. A clean retry with the same key must evaluate the
order and audit the new outcome.
A confirmed `REVERT_TARGET_CREATED_IN_BATCH` is a definitive failure
and must replay under the same key without writing a second audit entry.
For a reference conflict that appears after admission, the FSM can commit
the skip and its dependent order when the actual path is covered. An
uncovered fallback leaves the key free for a new preparation. In either
case the eventual skip and the dependent order replay as one outcome.

Static Numscript validation runs over the whole batch before state-dependent
script preparation. Test an earlier order that exceeds the read limit when
metadata is present and fails its first read after that metadata is deleted.
In both states, a later malformed inline script or a library source that
fails compilation must be refused before proposal, with no audit and a key
that a corrected request can reuse. A keyed inline order that can skip on
a transaction reference remains subject to the FSM's earlier verdicts.

## Prepared-query ID target changes (EN-2601)

New prepared-query updates carry their target explicitly. A retry of the same
request therefore hashes the same order even if the stored query was deleted
and recreated with another target. The FSM's ordinary key lookup returns the
frozen outcome without a second mutation. A changed target or filter conflicts
while the key remains live; an expired or evicted key is a fresh operation.
The prepared-query E2E regression changes the target, deletes and recreates the
query, retries the keyed update, and verifies the replacement query is intact.

## Peer closure followed by maintenance (EN-2212)

The Antithesis `NewGRPCConn` factory retries in interceptors after EN-1627; a
native gRPC retry fixture alone does not validate that configuration. A real
transaction can commit, lose its response during peer closure, then encounter
maintenance on its retry. The exact bare forwarded close status is an ambiguous
category alongside `DeadlineExceeded`. Its wire representation does not prove
physical origin; `grpcerr.Conn.Invoke` observes local shutdown after invocation,
so an identical peer-authored status racing that shutdown is indistinguishable.
Do not broaden this into all `Unavailable`, `Canceled`, `Unknown`, or statuses
carrying structured details.

A maintenance rejection is not a definitive outcome for that retry, and a
retry-forever client (`LEDGER_RETRY_FOREVER`, the model driver) does not treat
it as one. The gate sits at admission, ahead of the FSM's idempotency replay,
so it can refuse a write that already committed; reporting the refusal loses
the write. That client's retry rides the window out instead. That terminates
because a batch of nothing but `SetMaintenanceMode` is exempt from the gate, so
an enable whose own response was lost still reaches the success that schedules
its disable, and the business retry then replays the frozen outcome under the
same key. Every other client takes the refusal as definitive: the maintenance
driver awaits it before disabling maintenance itself.

`tests/antithesis/workload/internal/client_transport_test.go` exercises the
actual factory and real Ledger admission gate: commit, lost response,
maintenance rejection observed at the forwarding boundary, gate disable, then
the original key/payload surfacing the frozen success. It verifies the frozen
result, replay trailer, request and attempt counts, one transaction, and one
balance effect. It also asserts that the actual forwarded close error is
recognized by `IsAmbiguousCommit`, guarding producer/consumer drift. Preserve
the separate native retry control, default and forever modes, disabled-retry
manual recovery, caller cancellation, and terminal server-status controls.

## Atomic creation metadata (EN-2686)

Initial metadata shares the CreateLedger operation identity and proposal atomicity. A keyed replay returns the original creation result without an additional audit record, metadata save or ledger allocation.

After a keyed creation carrying metadata, does replay preserve the original metadata and audit sequence? Does an invalid metadata map leave neither a ledger nor metadata rows or a consumed ledger ID?

See [the creation contract](../architecture/subsystems/api/atomic-ledger-creation.md) for the authorized semantics and regression evidence. Treat HTTP response/forwarding, actual FSM readback, keyed replay, second complete checkpoint after a meaningful mutation, and primary-projection tampering as separate evidence oracles; a helper-only test does not prove every boundary.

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

## Metadata policy tightening and retained recovery

Public admission preserves authentication, shape and safe preload construction,
then submits ordinary business proposals. Existing FSM handlers evaluate mutable
metadata policy after idempotency lookup. A matching retained success or failure
replays without new audit or business effects. A fresh definitive refusal and a
live content conflict are audited; missing, expired or evicted keys are new
attempts under the policy at apply. A retained refusal must survive later policy
loosening. Earlier preparation and readiness failures retain their precedence;
there is no general admission-error replay bypass.

Prove the original success/failure replay triggers, each metadata dimension,
fresh keyed and unkeyed failure audit items, no durable business effects,
conflict preservation of the original outcome, expiry/eviction, cancellation,
log-read failures, and maintenance/drain/audit-capacity refusal. A failure can
follow speculative handler writes, but the discarded WriteSet must leave no
business projection or log. Runtime gates remain shared with
`runtime-health-admission-contracts`; deduplicate by root cause.

Queue policy tightening and an original prepared under the older policy. Apply
only the policy, submit the retry, then hold both applies separately. Neither
proposal acceptance nor the original's apply completes the retry; after ordered
durable apply it returns the original frozen outcome without another audit.
Also consider a retry submitted before the original: it is then the first
attempt and must evaluate policy at that apply index.

The ordinary proposal replicates request bytes and preloads declared keys. Fresh
policy failures persist attempted orders in audit, while replay adds no audit
rows. Cost scales with request bytes/keys and script dependencies, without a new
historical scan or consensus-spanning lifecycle lock. Preserve cost-shape tests
and local benchmark evidence; do not claim network/saturation measurements.
No persisted projection, format, FSM interpreter or restore reconstruction changes.
See [the admission contract](../architecture/subsystems/admission/idempotency.md#replay-after-metadata-limits-tighten).

## Numscript library removal and retained recovery

A transaction referencing a library script by `latest` or exact semver must
replay its retained outcome after the library changes, including a ledger
deletion that purges it. Admission forwards an unresolved reference with the
coverage of the FSM's selector resolution and no script planning; the FSM
decides `NUMSCRIPT_NOT_FOUND` after idempotency lookup. Prove replay for both
selectors after deletion, an audited fresh-key refusal with its apply-time
reason, and audited keyed and unkeyed `NUMSCRIPT_NOT_FOUND` on a live ledger
whose failure facts match the client error. Hold a save proposed before the
reference, apply it first, and prove the reference is a retryable stale
rejection with no audit entry, frozen key or coverage miss, and that its retry
commits. Save the missing version with content the request cannot plan and
prove that the key that froze `NUMSCRIPT_NOT_FOUND` replays it for both
selectors, and that a fresh key gets the planning failure from the FSM,
audited and frozen. The selector journal binds the final absence to the order.
A changed observation or malformed trace leaves the key free. RC.7 starts on fresh
storage. The journal is Raft metadata. Audit items keep the business order and
the audit entry records the definitive failure.
Refused orders have no business effects, so restore reconstruction is unchanged.
See [the admission contract](../architecture/subsystems/admission/idempotency.md#replay-after-a-referenced-script-is-removed).

## Skipped scripted transactions and retained recovery

A scripted create or Numscript execution that carries a reference and whitelists
`TRANSACTION_REFERENCE_CONFLICT` commits through a skip whatever its script is,
and must replay that outcome after the reference registry changes, including a
ledger deletion that purges it. Admission plans the script whether or not it
predicts the skip. A planning failure is forwarded with
a `REPLAN` preparation journal carrying the completed reads and their coverage
when the skip is predicted or when the request is keyed and admission would
otherwise refuse the failure. Unkeyed inline parse, compile, and argument-binding
failures stay at admission.

A completed storage lookup can yield a missing or invalid `meta()` value. The
covered order reaches apply as `READY` with or without a key. Prove
that a fresh attempt uses current inputs and audits a definitive VM refusal.
For a keyed refusal, repair the metadata and verify that the identical retry
returns the retained refusal without another audit entry. Inject a storage
read error separately to exercise the [preparation gap](#forwarded-preload-gaps-inside-a-keyed-batch).

Prove replay after deletion for a failure before
any read and one after a read. Prove that a fresh keyed request with the
reference absent is refused at apply with the failure facts admission gives an
order it cannot skip, audited and frozen when the failure is definitive. Hold a
create of the reference proposed before the scripted order, apply it first, and
prove the scripted order is skipped. Change an input the script read between
admission and apply and prove a retryable stale rejection with no audit entry,
frozen key or coverage miss, and that its retry reaches the definitive refusal.
Prove that a failure the FSM cannot commit, such as an unclassified compile
error, rejects the batch with the compile reason and freezes nothing. A live
scripted order that reaches preparation requires a journal. Prove that a
retained outcome and an eligible reference skip still take precedence over a
missing journal, and that reaching preparation without it leaves no audit
entry or idempotency result. Exercise the same precedence when admission
forwards `READ_LIMIT_EXCEEDED`. Use
`TestPreparationReadLimitStopsWithoutSkippableReference` to verify that an
empty reference stops later preparation despite the skip opt-in. Prove that a fresh request which reaches
the limit returns terminal `EXECUTION_PLAN_TOO_LARGE` without freezing the
key. Grow the serialized plan of a keyed retry while keeping its intent
unchanged. The reduced batch must replay a live key, preserve key-conflict
semantics, and refuse a fresh key without executing any order. The
marker relies on the stopped RC.6 to RC.7 restart. It is Raft-only execution
metadata: audit items keep the business order. See
[the admission contract](../architecture/subsystems/admission/idempotency.md#replay-after-a-skipped-scripted-transaction).

## Atomic HTTP Apply

Atomic HTTP Apply submits one ordered service batch across ledgers/configuration with one header identity. An unskipped business failure discards all staged business effects; allowed explicit skip reasons retain successful skipped-order semantics. Retained same-key outcomes replay and changed content conflicts. A post-commit readiness/signing/encoding/transport failure does not prove rollback or justify a fresh key.

Can the atomic HTTP adapter split a batch, accept conflicting identity sources, lose a retained outcome after response failure, or leak a successful first ledger mutation after a later unskipped rejection? Does checkpoint replay retain service readiness/provenance behavior?

Use routed real admission/FSM tests for nonempty cross-ledger success and later-order failure, inspect both ledgers and committed logs, then replay identical content and conflict changed content under one header key. Inject or observe response loss after commit and recover with the original key. Compare the unchanged legacy bulk modes separately; do not infer durable atomicity from a mocked service call.

See [the HTTP contract](../architecture/subsystems/api/http-api.md#atomic-http-apply).
API boundary owns conversion/output fidelity; authentication owns scopes and
caller capture; idempotency owns durable atomicity and retry identity; signed
response integrity owns the returned cryptographic proof. Deduplicate by the
mechanism that must change, not by the number of affected operations.

## Dedicated HTTP mutation keys (EN-3286)

Seven single-request HTTP mutations now forward the optional `Idempotency-Key`
header as the existing Apply batch identity: account-type add/remove, metadata
field-type set/remove, default enforcement-mode set, and prepared-query
update/delete. Check every handler and its OpenAPI operation for the header.
An absent key retains at-least-once retry behavior; an HTTP request rejected
before Apply must not consume a key. A prepared-query update with explicit
`filter: null` reaches Apply with its key, while the current HTTP contract
rejects an omitted filter before Apply.

The representative real-node control is
`tests/e2e/business/http_idempotency_en3286_test.go`. Add an account type with a
key, replay the same request, remove it with another key, then replay the old
add: the type must stay absent. Recreate it under a fresh key, replay the old
remove, and verify the replacement remains. Reusing the add key with a changed
pattern must return `IDEMPOTENCY_KEY_CONFLICT`, preserve the original frozen
outcome, and leave business state unchanged. Compare audit sequence or entries
around each identical replay: a second audit entry is a duplicate effect even
if the HTTP status matches. The current E2E control proves business-state
non-reapplication and conflict; the audit-entry comparison is an additional
oracle for future audits. A mocked Apply forwarding test cannot establish
durable replay. Investigate the other five routes for their own state effects
when a route-specific failure is suspected.

See [the HTTP identity contract](../architecture/subsystems/api/http-api.md#bulk-identity-and-response-contract).

## Admission terminal verdicts

Admission refusals run before the FSM dedup gate and leave no audit entry. The
[terminal-verdict criterion](../architecture/subsystems/admission/admission-terminal-verdicts.md)
says which refusals may stay at admission: those that are functions of the
request bytes, evaluated on every attempt, on an FSM path that no
state-dependent branch can bypass. A refusal that depends on committed state, on
node-local configuration, or on a skip prediction must be forwarded.
Authentication and node-local refusals stay at admission only with a documented
retained-outcome lookup or policy decision. The
[audit table](../architecture/subsystems/admission/admission-terminal-verdicts-audit.md)
is the baseline evidence. Keep its classes and fix directions current when a
pre-propose rejection is added, removed or reordered.

For unsupported inline scaling, compiler capacity limits, and missing or
invalid input variables, exercise keyed batches with a failing first order
and a second order whose script would bind a variable from metadata. Run each
with the metadata absent and present. Expect the validation refusal before
proposal in both cases, with no audit
entry. A corrected payload can use the same key. Exercise transaction-reference
skips and library scripts separately. For an unkeyed inline compile
failure, exercise an absent reference, a pending reference creation, and a
committed reference. Expect the same admission refusal and no proposal.

For a library save, submit valid syntax containing a denied feature under a
key and a version greater than the current `latest`. Check that admission
rejects it before proposal and leaves the audit and `latest` intact. Then save
corrected source with the same version and key and verify success. Keep the
separate test of an earlier syntax-invalid save and a later reference in the
same batch so the FSM still owns the syntax verdict.

Evidence for a non-qualifying row is a keyed commit, a change to the state that
decides the row, and a byte-identical retry through real admission and the FSM
that returns the frozen outcome. A helper-level test of `classifyResolutionFailure`
alone does not prove this: the skip-prediction class never reaches that function.
For a forwarded row, also show the fresh-key outcome: an audited FSM verdict or a
retryable refusal, never a loop on `PRELOAD_UNAVAILABLE` for a request that can
never succeed. Error presentation remains owned by `api-boundary-contracts`;
signing authority by `authentication-authorization-boundaries`; node-local gates
by `runtime-health-admission-contracts`. Deduplicate findings by root cause.

Formal proofs and bounded design models under `tests/formal/` (Gobra contracts
on `internal/infra/state/idempotency_rules.go` and the bounded TLA+ model in
`tests/formal/idempotency/Idempotency.tla`) provide supplementary rule and
interleaving checks; a passing model is not independent runtime proof of Go
production callers, wall-clock skew across leaders, persistence, or Raft.
