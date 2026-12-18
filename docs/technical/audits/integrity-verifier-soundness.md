# Integrity verifier evidence and ownership

The [native manifest](integrity-verifier-soundness.json) audits whether the
checker detects corruption within its promised scope and preserves the evidence
through its consumers. This is a reusable verifier contract: the question is
whether a corrupted projection can pass verification, not whether every possible
transaction or restore operation is correct. It introduces no runner, schema,
product guarantee or authorization to run an audit.

Business-intent hash evidence lives in `internal/domain/processing/hash*.go`
and `processor*.go`, already included in the manifest. There is no separate
`internal/domain/auditintent/` package. Follow these implementations and their
checker consumers when testing whether replay binds the accepted order.

## Evidence contract

For an audited metadata-only Numscript execution, the checker must re-execute
the script from the chain-bound order, expect an `AccountMetadataUpdated` log,
and compare the account metadata projection. The operation creates no
transaction or reference and must not advance the expected next transaction
ID. Audit replay ignores operational metadata size limits while retaining
semantic validation; otherwise a healthy committed operation can fail replay
against an empty or later policy. Pair a clean store with controlled metadata
tampering and inspect both callback findings and the terminal error.

The checker derives `TransactionState.updated_at` from the chain-bound order
for each effective transaction metadata save, metadata delete or revert with a
positive log sequence in the verified success range. It uses the audit entry
date for a native order and the `MirrorLogEntry` date for mirror ingest. RC.7
requires no capability marker. Skipped and no-op mutations preserve the previous
timestamp.

`TestCheckerFSMTransactionUpdatedAt` covers clean mutations, including a no-op
save. `TestCheckerFSMDetectsTamperedTransactionUpdatedAt` covers a changed stored
timestamp. `TestCheckerFSMTransactionUpdatedAtAfterAuditBreak` checks that the
checker reports the hash mismatch and suppresses timestamp comparisons that
depend on the broken chain. `TestBackup_TransactionUpdatedAtRestoreParity` checks
native timestamp parity after incremental restore.

For referenced, conflict-skippable `ExecuteNumscript` orders, a suppressed
replay leaves the order-derived caller account metadata uncertain: the
execution may have written it or skipped on a reference conflict. The checker
must retain the earliest uncertainty sequence for each key. A later legitimate
`METADATA_NOT_FOUND` skip on that key must not gain a speculative `INVALID_SKIP`
finding. The chain or range error that suppressed replay must remain visible.
This deferral applies only to presence inferred from affected keys; the audited
skip reason and target/key facts remain checkable, as do presence claims for
unaffected keys.

Probe two uncertain executions on the same key at sequences 10 and 30, with a
legitimate `METADATA_NOT_FOUND` skip at 20. Pair that case with an unaffected
key that has an audited presence witness and a forged `METADATA_NOT_FOUND` log
projection. Also alter the reason or target/key facts of the affected skip.
Inspect callback events and the terminal result: the incomplete-integrity
finding persists, the legitimate intervening skip has no `INVALID_SKIP`, and
the forged or mismatched projections still do. A helper-only timeline test is
useful branch evidence, but it does not prove the full `CheckStore` outcome.

For each candidate record the exact audited SHA, production entry point, primary
snapshot, persisted keyspace/field, corruption,
authoritative witness, verification pass and interval, comparison direction,
callback events, terminal error and caller-visible outcome. Establish why this
state is within the promised scope using [AGENTS.md](../../../AGENTS.md), the
[checker documentation](../architecture/subsystems/checker/) and
[Audit-Bound vs Technical State](../architecture/audit-vs-technical-state.md).
A missing capability whose intended semantics remain unclear is an audit
question, not a defect inferred from a preferred design.

A post-persistence corruption fixture need not be producible through admitted
commands: detecting such corruption is the verifier's purpose. Its initial
healthy state and the claimed consumer path must nevertheless be realistic.
Distinguish a corrupt projection with intact evidence from an attacker replacing
both truth and projection. The checker uses the committed 32-byte audit key, not the operational cluster
ID. A key retained alongside the protected store is not an independent external
anchor against replacing both the key and history. Do not invent detection
guarantees for coordinated history truncation or complete history replacement
without retained evidence.

The audit chain covers committed business outcomes, including definitive
failures. `UncommittedFailure` leaves no audit entry, item, log or frozen
idempotency outcome and restores the prior HLC. A checker cannot infer an
omitted technical attempt from an audit-sequence gap because no sequence was
allocated. For missing-row probes, first establish that the healthy production
path actually committed an audited outcome and retained an independent witness;
do not report an expected unaudited interruption as missing history.

For definitive failures, the audit entry stores one `FailureDetails` variant.
The selected arm derives the stable code and its annotation derives the public
reason. The checker verifies skipped and idempotency projections against those
chain-bound details and rejects missing or malformed variants; it does not
trust a separately stored reason or code.

P0/P1/P2 require the concrete failure path and impact prescribed by the native
[audit contract](../contributing/ai-audit.md). Each candidate remains a hypothesis
until the independent [challenge](../contributing/ai-audit-challenge.md) at the
same SHA tries to disprove it. Preserve stable finding identities and keep one
root cause across multiple affected passes or callers.

For RPC evidence, enable the experimental checker on the target node. A
disabled node must return `FailedPrecondition` before pinning the primary
snapshot or allocating replay storage. `TestCheckStoreDisabledBeforeExecution`
exercises this boundary with no store or stream. Direct `Checker.Check`
fixtures exercise the verifier independently of RPC availability.

## Production source map

| Boundary | Sources and required evidence |
| --- | --- |
| Pass selection and verdict | `internal/application/check/checker.go`: trace `Check`, every comparison and early exit. Inventory current calls, not a frozen count from the documentation table. `Check` returns execution errors and emits corruption through its callback; progress and a nil return are not alone a healthy verdict. |
| Source chain and bounds | `verifyAuditHashChain`, `newProposalBoundaryReader`, `internal/query/audit.go`, `log.go`, `audit_replay.go`, `internal/infra/state/audit_envelope.go`, `batch.go`, `machine.go`: identify entry/item/log/proposal key ranges and cardinalities, hash inputs and the verified source of replay inputs. Include first/last inclusivity and iterator terminal errors. The header binds the private committed logs and transient-volume effects by their deterministic effects digest. Prove that changing an embedded log without changing the original header is detected. Verify that the range and list position supply the sequence and the audit timestamp supplies the ledger log date. Recompute the effects digest after adding either coordinate to a stored log and verify that the checker still rejects the record. Compare reconstructed logs with independent replay. Delete a log range lookup row and verify that the checker reports the whole missing interval. Corrupt its pointer or endpoint, or forge an overlapping row, and require the checker to fail verification. Every signed entry binds its algorithm number in the signature sub-payload, including zero for Ed25519. Check that changing the selector changes the hash and that schema-4 boot refuses older persisted histories before replay. |
| Reconstruction | `checker.go`, `replay_store.go`, `internal/domain/replay/`, `internal/domain/processing/processor*.go`: establish order-to-log-to-projection provenance. Inspect producer code to establish semantics and correlated defects, without treating producer agreement as an independent oracle. |
| Projection coverage | Inventory volumes, metadata, transactions and post-commit volumes, reversions, exclusions, idempotency outcomes, indexes, mirror position, numscript content/latest pointers, ledger presence/schema/account types/boundaries/references, signing and query checkpoints from actual calls. For query checkpoints include live rows, the next-ID allocator and schedule; derive the allocator from all audited creations even after deletion, and fold schedule set/delete in order. Map each field to expected-source and stored-row scans, including deletion and unmatched rows. This discovery list must be refreshed on the audited SHA. |
| Storage boundary | `internal/storage/dal/`, `internal/infra/attributes/`: primary snapshot and cursor semantics. The checker does not read peer-store data for a verdict. Broad globs are counterevidence sources, not a general storage or index audit. |
| Result consumption | `internal/adapter/grpc/server_bucket.go` (`CheckStore`), `server_restore.go` (`CheckRestore`), `cmd/ledgerctl/store/check.go`, `bootstrap.go`: trace events, transport errors and final decisions. A staged store has no peer readstore; it cannot certify peer contents. Restore correctness itself belongs to the persistence domain. |
| Existing evidence | `internal/application/check/*_test.go`, `internal/domain/replay/*_test.go`, relevant `tests/e2e/business/` and `tests/e2e/cluster/`: record assertions actually reached, not test names or line coverage as proof. |

At the discovery base, `Check` continues other work after some chain-break
callbacks while signing and policy mark their folds incomplete. The prose that
a chain break stops all downstream work must not replace inspection of this
control flow. Likewise the documented pass table omits several implemented
comparators. These are interpretation cautions, not product findings created by
this manifest.

## Scope refinements

- Primary-store coverage is the floor of invariant #8. Classify each exemption
  with its actual informational role or wired discard/rebuild lifecycle.
  Rebuildable in principle, replicated, or byte-equal across nodes is not proof.
  Compare map-bearing projections logically; do not require byte identity.
- Persisted bloom blocks are rebuilt on backup/restore and bloom configuration
  changes, but loaded on normal restart. That lifecycle distinction preserves
  their documented restart integrity gap rather than granting a blanket cache
  exemption. Prepared queries, maintenance mode and the cluster-config hash
  algorithm are also known gaps, not approved exemptions.
- The checker reads only the pinned primary snapshot. Reverse-map rows,
  `IndexVersionState`, other peer index contents and `usagestore` counters are
  outside its verdict. Treat peer index integrity as the documented gap owned
  by `read-consistency-projections`, not as checker coverage. `NewKeptVolumes`
  is a usage-only log annotation outside primary comparison and audit hashing;
  persisted per-account usage counts are likewise peer state. Their arithmetic belongs to
  `accounting-invariants`. This exemption does not include `PurgedAccounts`
  or primary incarnation state, whose audit-derived verification remains required.
- Deletion and retention qualify comparisons. In particular, idempotency
  eviction is permitted and an audit record does not alone prove its outcome
  row must still exist. Establish the active retention contract before proposing
  a missing-row check; refresh EN-1827 work. Signing state has no TTL and must
  fold its complete supported history, including proposal-local cascade rules.
- Inspect empty/failure-only histories and maximal bounds, but do not reintroduce
  chapters, cold-store baselines, archival windows or pre-v3 compatibility that
  were removed. A partial fold can emit a mismatch/incomplete signal and stop;
  the contract does not demand every corruption be enumerated after failure.

## Numscript lifecycle evidence

Trace `numscript_projection.go` together with the selected-log hook in
`Checker.replayLogs` and the existing slot in `compareProjections`. The composed
owner must receive the log after audit-derived substitution, retaining the
existing fallback when no audited expectation is available; extraction does not
strengthen guarantees after a truncated chain. Keep greatest-version selection,
whole `NumscriptInfo` equality and both comparison directions for content and
latest pointers. Empty expectations still require scanning for surplus rows.

`checker_numscript_test.go` covers saves out of version order, altered and
missing/surplus content, missing/surplus latest pointers including empty history,
and deletion across several names/versions with another ledger retained. A
coordinated stored-log/content corruption must produce both the log-payload and
Numscript mismatch while the audited save order remains intact. The
healthy controls and deletion survivor probes inspect complete callbacks and
terminal success. These fixtures use the real request processor with the test
engine's persistence adapter; they do not independently prove the FSM's cleanup
implementation. Preserve the audit witness when injecting stored rows. The
owner is disposable checker memory: it adds no persisted projection, audit
format, snapshot or peer-store read, and leaves alignment rules unchanged.

## Ledger policy evidence

`internal/application/check/ledger_policy.go` verifies canonical `SubAttrLedger`
and global `SubGlobLedgerInfo` separately against ledger information exported
by `internal/infra/state/audit_replay.go`. The existing isolated FSM replay is
fed successful chain-verified audit proposals; stored logs and either stored
ledger projection are not its policy oracle. Record actual persisted keys as
well as embedded names. Agreement between the two stored copies is insufficient
when both are corrupted.

Include a canonical row at the bare attribute prefix (an empty canonical key):
the streaming iterator omits it, so the policy pass must read it separately
from the same primary snapshot. A full checker regression must start healthy,
inject a valid LedgerInfo there, and require exactly one canonical
UNAUDITED_LEDGER event with an empty ledger identity and no terminal error.

Coverage includes missing and surplus rows, name, schema, account types,
default enforcement mode, normal/mirror mode, complete source configuration
and exact deletion timestamp. Audited deletion retains tombstones and their
final policy in both keyspaces; promotion clears the source and sets normal
mode. Probe normal and mirror creation, promotion, deletion, rejected and skipped
orders before attributing a mismatch to corruption. Suppress this final-state
comparison after an incomplete audit chain or isolated replay rather than
comparing a prefix with the final store.

Pair each healthy fixture with independent canonical/global changes and a
coordinated two-copy change, keeping the audit witness intact. Assert all typed
events, keyspace identities and terminal errors. Mirror configuration may hold
credentials: diagnostics must name the affected field without exposing values.
Creation timestamps and numeric ledger IDs remain outside this policy pass;
read-time metadata and mirror progress are excluded enrichments. Its coverage
must not be described as verification of every LedgerInfo field. The pass
changes verification only, with no persisted format or apply-semantic change.

## Allocation-boundary and audit-item evidence

`compareBoundaries` must receive `nextTransactionId` and `nextLogId` solely from
the completed existing `AuditReplayer` store after successful chain-verified
history. Stored logs, live boundaries and a separate unchecked serialized-order
scan are not allocation oracles. An incomplete chain or replay suppresses final
boundary comparison rather than comparing prefix state with the final store.
A successful chain-verified entry with an undecodable or typeless order must
report `HASH_MISMATCH` before suppressing ledger-policy and boundary checks.
Probe empty, nonempty typeless and malformed serialized orders in a rehashed
zero-log item with valid physical membership; coordinated boundary corruption
must not leave the full check healthy.
Canonical execution supplies mirror fill-gap, duplicate/no-op, rejected-order,
deleted-ledger and checked sequence-exhaustion semantics; shared producer logic
still does not independently prove accounting correctness.

Inventory the independent entire-prefix `AuditItem` scan as well as the chain
walk. Every retained item, including a zero-log item, needs an exact 14-byte key,
a nonzero parent sequence, an existing parent whose key and payload sequences
agree, and agreement between the item's key index and payload `OrderIndex`.
Membership is structural evidence, never authorization to influence replay.
Surplus items under a real parent remain subject to hash verification. Physical
validation remains applicable even when the chain is incomplete. Inspect existing
`HASH_MISMATCH` aggregation, bounded diagnostic samples, cancellation and
iterator/read/decode errors; zero corruption callbacks plus a nil method return
are required for a healthy control.

Use a real FSM-produced mirror ledger with initial `nextTransactionId=1`, retain
its verified history, and compare independent boundary corruption to `100`, an
orphan item carrying skipped transaction ID `99`, and the coordinated pair.
Preserve `nextLogId` and `lastMirrorV2LogId` so the assertions identify the
intended branch. Require all typed callbacks and terminal status, not merely any
finding. Probe zero-log items, malformed and zero/maximal parent-sequence keys,
parent payload disagreement, item index disagreement, surplus items under an
existing parent, legitimate gap/no-op/rejected orders, deletion, exhaustion,
incomplete replay and cancellation.

The operational budget is one linear retained-item traversal, with one parent
lookup per distinct encountered sequence and only the previous parent cached,
plus `O(ledgers)` boundary export from the existing replay. Check deterministic
cost shape and representative benchmark evidence; an extreme sparse parent
sequence must not induce absent-sequence enumeration. No additional business
replay, persisted/wire/hash change or migration is authorized, and protocol
revision remains `40`. Bare-prefix boundary-row coverage and stream send-error
handling remain separate scope limitations rather than claimed protections.

## Ownership and deduplication

Choose the owner by the missing protection and required correction. Shared
files and one corrupted store do not justify duplicate issues.

| Owner | Boundary |
| --- | --- |
| `integrity-verifier-soundness` | Missing or unsound verifier pass/field/range, unchecked source dependency, incomplete/error signal lost within checker-specific consumption. A faulty producer can be counterevidence or a trigger, but the finding must establish an independently missing checker protection. |
| `accounting-invariants` | Business outcomes, conservation, posting/amount semantics and deterministic application. If producer and checker share a defect, this domain owns only a distinct detection gap with an independent witness; cross-reference the accounting root cause rather than cloning it. |
| `read-consistency-projections` | Query/index content correctness, GC and per-replica detect/drop/rebuild. Readstore integrity remains in this domain; the main-store checker does not validate peer data. |
| `persistence-restore-replay` | Durability, snapshots, backup checkpoint recovery and restore parity, including corruption introduced there. Here a restored store is only an input to the verifier; a restore loss already owned elsewhere remains there. |
| `idempotency-retries-partial-failures` | Outcome retention/reuse and retry semantics. This domain checks the applicable frozen-outcome verification, not a new TTL policy. |
| `api-boundary-contracts` | Generic RPC/CLI adaptation and transport error handling. Checker-specific loss of the distinction between mismatch, incomplete and healthy is examined here, but a shared adapter defect remains API-owned. |
| `authentication-authorization-boundaries`, `configuration-startup-contracts` | Access, redaction, secret handling, configuration precedence and persisted identity validation. Here signing/policy rows and hash inputs are verifier sources, not a new authorization or startup audit. |
| `concurrency-lifecycle-shutdown`, `process-boundary-recovery`, `raft-membership-leadership` | General cancellation/lifetime, process recovery and consensus safety. Snapshot ordering or cancellation matters here only for a concrete verification verdict; do not launch those broader campaigns. |
| `test-reachability-enforcement` | Test collection and CI enforcement. A verifier test's actual assertion is local evidence here, not a new repository-wide test audit. |

### Discovery snapshot and refresh

Discovery on 2026-09-11 used remote `release/v3.0` commit
`12f48ef84e7a82c2a9e96784dd069bd9bf320f36`. This is provenance, not the future audit
target. Before a later audit the trusted outer workflow refreshes PRs, tickets,
current manifests and available qualified results and supplies that context to
the provider. A provider remains a read-only leaf and never starts audit,
challenge or Jira orchestration itself.

- [PR #1912](https://github.com/formancehq/ledger/pull/1912), EN-1526, was open:
  audit-only histories, a log-value zero sequence bypass, deleted log tails,
  audit-derived log bounds and incomplete verification handling are existing
  work. Read its current diff and regression fixtures, not just its initial body,
  before treating a related hypothesis as novel. Earlier PRs #1666 and #1719
  are historical versions of the same work, not additional findings.
- [PR #1884](https://github.com/formancehq/ledger/pull/1884), EN-1945, was merged:
  chapters/cold storage were removed. Historical archival checker fixes such as
  #1854 and EN-1903/#1828 are not evidence of a current reachable archival path.
- EN-1514 / EN-1323 own the documented peer index-content integrity gap.
  EN-1458 reverse-map checking was retired; it is not a current checker
  protection. EN-1515 signing checking and EN-1550 mirror boundary checking
  remain protections; EN-1513 removed the duplicate durable mirror cursor.
  Do not convert these historical defects into new ones.
- Prepared-query, persisted-bloom restart, maintenance-mode and cluster-config
  hash-algorithm gaps are already described in Audit-Bound vs Technical State.
  Transaction log `inserted_at` / `updated_at` are compared through
  `auditComparableLog`; they are not current verification gaps. The remaining
  documented gaps are deduplication subjects even when the accessible
  documentation does not name a unique ticket;
  do not invent an issue ID or silently recategorize them as exemptions.
- [PR #1907](https://github.com/formancehq/ledger/pull/1907), EN-1827, was open
  for frozen idempotency expiry. Refresh its actual status and scope before
  auditing retained-outcome windows. EN-1860/#1926 sequence exhaustion checks
  were merged and are existing counterevidence for boundary hypotheses.

For each overlap record the existing ticket/PR/finding identity and whether the
candidate is the same root cause, a regression of its protection, or a distinct
mechanism. A regression needs current evidence; a new surface alone is not a
new defect. If external records are unavailable, say so and leave novelty
unresolved instead of asserting a fresh finding.

## Falsifiable diagnostics and proof limits

Start with a healthy fixture through production apply, retain its audit witness,
and specify a controlled corruption on an isolated copy. Observe the typed
finding (including identity/aggregation where relevant), method error and final
consumer outcome. Run a matched healthy control. A crash, fixture setup error or
unrelated mismatch is not proof of the intended detector. Pairwise projection
corruption needs an oracle independent of both values; producer/checker equality
through a shared helper alone does not supply one.

The manifest's suggested probes cover missing/extra/changed/malformed rows,
range boundaries, failed and mixed proposals, incomplete folds and error
propagation after a valid prefix. They are proposals for a separately authorized
audit, not executed evidence. Providers may run existing focused tests or
permitted temporary diagnostics under native read-only rules; tracked
reproducers and product fixes belong to a later engineering task. Use pinned
Nix tools and repository-managed shared caches, isolated stores and deterministic
synchronization. Do not mutate live stores or bypass gates. Record selected
tests, skips, infrastructure requirements and the precise assertion reached.

For this manifest-only PR, validate the JSON with the existing `scripts/ai-audit`
manifest predicate and check every scope glob and related-document path, without
invoking its provider. Run `bash scripts/agent-check` and
`AI_REVIEW_BASE_SHA=<exact-base-sha> bash scripts/agent-check-pr`. These validate
the artifact and candidate; they do not establish checker soundness. Report the
actual commands/results in the PR separately from these proposed probes. No
product audit or Jira publication is authorized by adding these files.

## EN-2479 audit-key oracle

The key is the chain's root of trust, not a projection derivable from that same
chain. `Check` must read key and entries from one pinned snapshot. With history,
missing or malformed bytes are terminal errors; a different valid 32-byte key
must produce a hash-mismatch finding. Recovery additionally recomputes genesis
before allowing new writes. A coordinated rewrite of key and full history is
outside the checker threat model without an independent anchor. Staged restore
and CLI consumers must preserve the terminal/error distinction and cannot use
the source or destination cluster ID as a fallback key.

## Atomic creation metadata (EN-2686)

Ledger metadata expectations fold successful chain-bound audited creation, save, key-delete and ledger-delete orders. Compare against canonical primary metadata on the pinned snapshot; suppress final-projection comparisons when the chain prefix is truncated.

Can missing, injected or altered creation metadata evade detection, or can later saves/deletes produce false mismatches? Does a truncated audit chain cause misleading metadata errors based on an incomplete prefix?

See [the creation contract](../architecture/subsystems/api/atomic-ledger-creation.md) for the authorized semantics and regression evidence. Treat HTTP response/forwarding, actual FSM readback, keyed replay, second complete checkpoint after a meaningful mutation, and primary-projection tampering as separate evidence oracles; a helper-only test does not prove every boundary.

## Malformed account metadata and transaction keys

`checker_malformed_keys_test.go` exercises full `Check` on stores created through
real FSM apply. Preserve legitimate rows and their audit/log witnesses, then add
a surplus account-metadata key without its account/key separator or a transaction
key with an incorrect separator, each holding a valid protobuf value. Inspect
all corruption callbacks and terminal status: require `METADATA_MISMATCH` or
`TRANSACTION_UPDATE_MISMATCH` with raw-key/decoding evidence and unset identity
fields, while terminal completion succeeds. Healthy controls must emit no
corruption events. Malformed keys must not silently disappear from comparison.

## Noncanonical index-registry keys (EN-3236)

Logical equality is insufficient where a key decoder accepts several physical
encodings. Ledger-name decoding stops at the first NUL of the fixed-width
padding, so nonzero bytes after it alias the canonical key, which canonical
point lookups then miss. `compareIndexes` requires a stored `SubAttrIndex` key
to equal the canonical encoding of its decoded `IndexKey` before the row can
satisfy an expected registration. `checker_index_alias_test.go` runs full
`Check` on a real FSM-produced registry, confirms the healthy control is clean,
moves the registration to a padding alias, confirms the canonical point lookup
misses, and requires both the noncanonical-key and the missing-registration
`INDEX_MISMATCH`. Other passes that decode ledger-name-keyed rows and match on
the logical key are candidates for the same probe.

## Noncanonical reversion-word keys

`ReadReversions` is shared by checker comparison, startup recovery and
incremental rebuild. It requires the exact physical word-key length and the
canonical encoding of the decoded ledger name and word index before accepting
a row. A key with nonzero ledger-name padding must be reported by the checker
as `REVERTED_MISMATCH`, must not satisfy an audit-derived revert, and must not
replace a canonical word in recovery. `checker_reversions_test.go` moves a
legitimate word to an alias while retaining the audit and logs, then checks
the full checker verdict. It also pairs canonical and alias words to verify
the recovery reader ignores the alias.

## Index registrations without Id (EN-3237)

A value field must not decide whether a row takes part in membership checks.
Skipping a stored `Index` without an `Id` before parsing its key lets an
unaudited Ledger-only row at a surplus ledger-scoped key leave `Check` clean.
Every production writer sets `Id`, so `compareIndexes` decides membership from
the physical key and lets the identity comparison report the missing `Id`. `checker_index_surplus_test.go` runs full `Check` on a real
FSM-produced registry: a surplus row with and without `Id` must each produce
exactly one "no matching CreateIndex" `INDEX_MISMATCH`, and an audited row
stripped of its `Id` must produce exactly one `Id`-drift `INDEX_MISMATCH`.
Peer reverse-map contents remain outside the checker verdict; this regression
tests only the primary-store index registry comparison.

## Ledger index controller identity

The surviving audited creation supplies the expected `controller_id`. Compare
it with the registry row and report a forged or missing owner as
`INDEX_MISMATCH`. `TestCompareIndexes_ControllerDrift` exercises the comparison
with a changed owner.

## Bucket audit index creation identity

`checker_bucket_index_test.go` runs the FSM through bucket audit index creation,
deletion and recreation, then modifies only the live registry timestamp. An
absent date, zero, an unrelated date and the previous incarnation must each
produce one `INDEX_MISMATCH`. The expected date is the timestamp of the most
recent surviving creation in chain-verified audit. A fallback to an ordinary
stored log cannot provide that timestamp evidence.

## Operational policy exemption

RC.7 applies cluster policy through native `SetClusterPolicy` proposals, which
emit no business audit entries or logs. The checker verifies the business
history produced after the [RC.7 fresh-storage cutover](../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
The operational policy row is exempt from business checker verification. Replay
accepted business effects independently of that row and its metadata and
checkpoint quotas. Verify semantic rules, signing, accounting, checkpoint
records, frozen idempotency outcomes and audit integrity.

`TestCheckClusterPolicyIsOperationalState` checks that business effects accepted
under looser limits still verify after the policy row changes or is removed.
`TestCheckClusterPolicyWithoutBusinessHistory` checks a policy-only store.
`TestProposalPayloadPolicyCheckpointRestore` applies a native policy change
between two complete checkpoints, restores the second checkpoint, and checks
the restored policy row and recovered FSM policy independently of the business
checker result.

## Account incarnation projection

`internal/infra/incarnationprojection/` is the primary-store checker oracle
for current account lifetimes. Trace its input from verified audit entries,
items and logs through account-type changes, volume transitions and
`purged_accounts`. It must derive birth sequence, persistence, dates, persisted
and live cell counts, closure and later re-funding without taking expected
values from the primary incarnation row under test. Compare expected and stored
rows in both directions. An account-type-only proposal must not convert an
older incarnation or emit a purge for it. Later account writes use the final
chart and can convert that incarnation to EPHEMERAL. Compare untouched current
state with terminal cleanup after a later drain or metadata-only write. A
forged purge signal for an untouched older account must fail.
The audit log's purge addresses are evidence to verify, not authority to assume
that the projection was deleted correctly.

Start with a healthy accepted fund, metadata write, partial drain, terminal
drain and re-fund. On isolated copies, alter one incarnation field, delete or
inject a row, and separately alter a purge signal while retaining the
independent audit witness needed for each claim. Inspect typed callback events
and terminal status, including a healthy closed-address control. A checker
failure to detect this primary mismatch belongs here; a producer that wrote
wrong current state or a checkpoint that lost it belongs to its owning FSM or
persistence domain.

The incarnation fold's cell-count work is bounded by the distinct cells touched
by a proposal. Capture the first before-state and final after-state, including
multiple postings to the same cell. Metadata-only writes preserve those counts
without reading retained volumes. The anti-scan regression
`TestAccountTouchDoesNotReadUntouchedVolumeCells` places malformed untouched
scratch rows at small and larger cardinalities: neither metadata writes nor a
new-color posting may decode them. These are disposable checker scratch rows,
not an exemption for malformed source projections. Pair that cost oracle with
`TestTouchedCellLiveDeltasPreserveAccountLifecycle` for NORMAL zero-cell
retention, partial and terminal drains, repeated postings, later re-funding and
metadata-only conversion to EPHEMERAL. Keep the existing full checker healthy
and tamper controls as evidence for end-to-end verdicts.


Apply the same retained-cell cost boundary to the independent log-replay fold.
`TestReplayAccountLivenessDoesNotScanRetainedCells` poisons an untouched zero
scratch row after the posting reduction; repeated metadata-only liveness checks
must inspect only the live-membership range. Preserve
`TestReplayLiveVolumeMembershipFollowsLifecycle` for repeated postings, retained
zero cells, drain, re-funding, move, per-cell deletion, account purge and ledger
deletion with another ledger as a control. Membership is disposable scratch,
refreshed from the independent replay volumes after each proposal's cell purges;
it must not trust stored incarnation counts or execution annotations.
