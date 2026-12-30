# Read consistency and projection certification: boundaries and evidence

The [native manifest](read-consistency-projections.json) defines the temporal
correctness audit for Ledger reads. Every response must correspond to a state
permitted by its requested consistency mode, fixed primary-store horizon, and
the readiness/version contract of each projection it consults. This domain owns
certification and publication of that state; it does not re-audit filter meaning
once the state is fixed.

## Temporal coordinates

Record every applicable coordinate before comparing reads or calling a result
stale. A response body without these coordinates is insufficient evidence.

| Coordinate | Meaning and production anchor |
|---|---|
| Mode and route | The mode is selected by gRPC `x-consistency` metadata (`internal/adapter/grpc/consistency.go`, where an unknown value is ignored) or the HTTP `X-Consistency` header (`internal/adapter/http/middleware_consistency.go`, where an unknown or repeated value returns `400`). Both store it through `internal/query/consistency.go`. Default reads pass through `internal/bootstrap/controller_routed.go` and `internal/infra/node/read_index.go`; stale reads omit the quorum barrier and are never forwarded. Record transport, entry point, node role, forwarding decision, and whether `ReadIndexAndWait` ran. |
| Raft barrier `R` | The commit index returned by `ReadIndex` and awaited by the FSM. It is an admission floor, not a projection cursor. |
| Main horizon `H` | `internal/query/aligned_snapshot.go` reads `LastAppliedIndex` from the `dal.ReadHandle` used for main-store leaves and enrichment. It must satisfy `H >= R` when `R` exists and remain fixed while projections catch up. |
| Native sequence | The main handle's log/audit sequence used for target-specific trimming and history leases. It differs from the Raft index because an entry may emit no native item. |
| Native history pin | Read the last log or audit sequence from its validated key in the pinned snapshot. Use a large final proposal to verify that taking the pin performs no audit record lookup. |
| Projection position | The readstore Raft certificate, audit-index progress, or usage progress read from the immutable peer-store snapshot supplying values. Record source cursor separately from Raft certification. |
| Served index state | Index identity, target/field, `CurrentVersion`, pending version, and readiness from the pinned read-store view. A registry version does not select the local query keyspace. |
| Checkpoint identity | Checkpoint id, declared boundary, main/read directories, frozen certificates, ready marker, and acquisition lifetime. Live and checkpoint stores are not interchangeable evidence. |

For a projection-backed default live query the expected chain is:

```text
ReadIndexAndWait -> R
open one reserved main handle -> H and native sequence
require H >= R
wait only for consulted projection certificates >= H
open projection snapshot and re-read certificate/version from it
trim projection-ahead membership to the main pin where required
execute and enrich from those pinned views
```

Stale mode removes only the first line. Point reads and main-store-only queries
owe no read-index wait. `query.AlignmentOwed` must match compilation's storage
choices. That correspondence is temporal evidence; predicate membership at a
fixed state belongs to query semantic equivalence.

## Projection publication contracts

The read index, audit index, and usage store are peer projections rebuilt from
committed primary history. Their cursor, durability, and public freshness
contracts differ, so a generic "eventually consistent" rule is not an oracle.

### Read index and versions

The index builder takes a bounded primary snapshot, folds the visible native
items, and publishes terminal writes and the Raft certificate in one Pebble
batch. Native progress remains separate for replay, history, and reclamation.
A certificate at `H` claims completeness through that applied horizon,
including entries which emitted no log item.

Index creation and retyping add a second state machine. Queries serve
`CurrentVersion` until the pending version is complete and its switch commits.
Certification alone does not promote a rewrite. Drops, field removal, and
ledger deletion must remove versioned keyspaces without invalidating readers
holding leases. Findings must locate the defect in row folding, certification,
activation, or reclamation.

An aligned read-index snapshot may legally be ahead of the main handle only
when target-specific gates project it back to the main pin:

- transaction and log membership use `query.MainHorizonKeep`;
- account metadata and has-asset membership resolve events at the pin;
- account-asset cells retain membership after draining; reclamation preserves
  their latest `ADD` while respecting admissible pins;
- schema and `IndexVersionState` come from their owning pinned views.

The read store may be ahead of the main store after a crash: both commit
without fsync and lose unsynced writes independently. Boot derives replay
obligations from the main registry only once the main log head reaches the
read-store cursor; an older main view would turn a ledger or index the read
store already saw deleted into an obligation no later log can resolve. See
`TestWorkerBootsAfterLeaderSyncRestoresMainStoreBehindReadStore` in
`internal/application/indexbuilder/resync_boot_test.go`.

### Fold journal publication evidence

The indexbuilder's private `foldJournal` and `foldSession` separate staged
history/undo from batch ownership. Follow [the canonical sequence](../architecture/subsystems/indexer/indexer.md#fold-journal-and-session-ownership):
projection rows, tracker/version/task state and progress commit together before
committed in-memory history is published. GC write epochs advance only after
that successful commit. Cursor/metric publication and notification remain after
session completion. `WriteBatch.Flush` is the existing `NoSync` commit, not a
new SST flush; promotion and query-checkpoint durability gates remain unchanged.

Retain full failed-fold/retry evidence alongside journal state tests. Inspect
prior persisted rows/cursors, committed history, optimistic configuration,
versions, tasks and deletion obligations after failure, then verify the exact
retry's nonempty rows and progress. Require unchanged dirty-zone epochs on
failed/cancelled commits, successful epochs on committed event writes and no
rollback from deferred close after success. Check that abort marks the
journal aborted before reverse undo, retains overlay reads through those
callbacks, then clears the active session and resets scratch for the next fold.
Local session lifetime belongs to `concurrency-lifecycle-shutdown`; false projection
certification or publication belongs here.

### Generated history classification and readiness

Include `tools/protoc-gen-ledger-log-category/**`, its descriptor inputs in
`misc/proto/common.proto` and generated classifier code as part of the
readiness proof. The classifier feeds `observeLedgerPayload` in
`internal/application/indexbuilder/ledger_history.go`; its verdict is not
merely descriptive. `CreatedLedger` stages `EMPTY`, the first `HISTORY`
payload stages `NON_EMPTY`, and `DeleteLedger` removes the incarnation's
tracker. `handleCreatedIndexLog` in `index_config.go` uses that state to select
direct current-version promotion for `EMPTY` or pending backfill for
`NON_EMPTY`. Missing/corrupt state and unclassified payloads fail the replay
invariant rather than establishing emptiness. Inspect batch overlay rollback,
commit and reopen behavior alongside the fold cursor, versions and rows.

Independently enumerate every `LedgerLogPayload` arm and justify its category
from the documented business-history contract. Compare this matrix with
explicit descriptor option presence/value and generated runtime categories;
agreement among annotations, generator and consumers alone cannot establish
correct classification. Explicit `false` means `CONTROL`; an omitted option
must fail generation. Temporary descriptor fixtures must distinguish the two.
Nil/empty payloads must remain unclassified at the builder boundary. See
[index readiness](../architecture/subsystems/indexer/indexes.md#durable-emptynon_empty-decision)
and [protobuf generation](../contributing/protobuf.md).

Proposed evidence folds CONTROL-only history, including `FilledGap`, and each
HISTORY kind, including `OrderSkipped`, with index creation before and after
the first HISTORY and across proposal boundaries. Observe exact independently
expected rows and served versions: `EMPTY` needs no business backfill, but
`log_date` still owes earlier CONTROL rows and its own creation log. Exercise
the speculative date-prefix cleanup when the first HISTORY precedes index
creation, batch failure, restart at the durable cursor, and delete/recreate.
Check tracker, speculative rows, pending/current versions and progress at each
committed boundary. Do not infer correct readiness from classifier parity or
advancing progress alone. These scenarios extend the audit contract; no audit
or dynamic fault campaign is launched by this maintenance change.

### Audit and usage projections

Audit indexes are optional bucket declarations. A fresh bucket has none.
Compare the registry at the pinned primary view with the field incarnation
and certificate in the peer snapshot. Require `INDEX_NOT_FOUND` for absent
declarations and `INDEX_BUILDING` for fields still building, including in
empty ranges and AND/OR branches. Build two fields over existing history,
interrupt one backfill, and check that the other keeps serving. Append audit
entries between bounded backfill batches and verify that the field certifies
its original target while the business cursor continues to advance. Exercise
drop and recreation across query checkpoint publication and second-backup restore.
Unfiltered and sequence-only reads stay on the primary audit. See
[audit indexes](../architecture/subsystems/indexer/audit-indexes.md).

Audit-index and usagebuilder paths enter scope when their values are served.
Establish their documented freshness promise before judging lag. Usage is
asynchronous, provides snapshots for coherent multi-counter reads, and rebuilds
online from audit history; it is not a strong read-index projection and does not
participate in query checkpoints. `DefaultController.WithStores` therefore
marks historical controllers so checkpoint responses omit live usage instead
of mixing timelines. Missing checker coverage is not itself a defect for an
explicitly rebuildable peer projection.

Progress must not lead visible folded state. Failure evidence distinguishes
batch visibility from durability/flush guarantees. Compare every projected
key/value with an independent fold of the exact source prefix; totals alone are
too weak.

## Query-checkpoint publication

A query checkpoint is a frozen main/read-store pair. The `.ready` marker is
published last; markerless final or temporary directories are not discoverable
state and must be rebuilt or removed. Opening re-validates that the frozen read
projection certifies the main horizon. A frozen mismatch is an error because it
cannot catch up.

Observe the same read-store snapshot for the business audit cursor, log
watermark, pending action, and projection rows. Force an error after staging
the first log in a multi-log entry, then retry. An audited refusal must move
the business audit cursor without moving the log watermark. Interrupt after
committing a whole entry ending in checkpoint creation. Boot must find the
pending action and retry without folding the entry again. While it is
pending, a missing marker must not cause an early terminal Apply result.

Test cancellation and a storage read error while obtaining audited logs.
The joint fold and pending checkpoint actions must remain eligible for retry.
A missing log or invalid committed payload must fail the joint projection.
For usage, remove one referenced log from a multi-log entry and verify that
the counters and cursor stay at the prior batch. Restore the log and retry
the whole pending batch.
For ledger deletion, also verify that a missing log or a log with the wrong
type or ledger leaves the existing counters and cursor intact. A retry with
the matching deletion log clears the counters and advances the cursor.
For audit item reads, inject an iterator error after one valid item. Verify
that neither the cursor nor the counters advance, then retry with a complete
scan. Indexes based on items and audit detail also require the ordered item
list to match the entry's declared order count.

Audit-search writes for serving fields share the business projection batch
and resume cursor. An error in that batch leaves both at their earlier
committed position. Use `TestAuditCheckpointCertificationPinsPrimaryFiles`
to request deletion after the builder opens the frozen primary store. The
files must stay available through certification and disappear after the lease
is released. Check that Raft-only progress past capture preserves
complete frozen field rows and certifies the copy at the checkpoint horizon
when the field incarnation and audit sequence match. Use an audit history
larger than the checkpoint's backfill batch. A frozen field that exceeds the
synchronous backfill budget leaves the checkpoint without `.ready` and releases the business
cursor. Verify that the temporary copy is removed, later business entries
fold and a fresh Apply reports a committed but unavailable checkpoint.
A keyed replay exposes the historical outcome, and historical reads still
require both certified snapshots.

In the parallel workload, verify that the exact committed response releases
the checkpoint identified in its error details and leaves other owners'
checkpoints alone. In the singleton model, verify that replay uses the same
request and idempotency key and that the recovered logs advance the model in
commit order. An unrelated precondition still follows the failure path.

A follower can inherit the creation log and registry row from a donor snapshot
without running local main capture. To prove a missed capture, observe the
live primary snapshot strictly past the creation's same-cluster Raft index
and check the marker after that observation. At equality the applier can
still be capturing. For a terminal readiness result, verify deletion with
fresh primary evidence after the marker checks. A deletion committed between
the initial registry check and marker cleanup supersedes the failure.

Deletion may block new acquisitions but must preserve both components until an
existing reader releases them. Evidence must name the filesystem phase, marker,
registry state, lease, and both horizons. Run
`TestQueryCheckpointDeletionCleanup` with the read index idle. Use
`TestProcessLogsRetriesFailedCheckpointDeletionAfterRestart` to verify that an
immediate filesystem error retains the pending deletion and that replay
removes the files before later entries fold. Compare two deletions in one
proposal with two entries sharing one Pebble commit. In the
pipelined case, prepare another deletion before committing the first batch and
require each commit to clean up exactly its own directories. A rejected
proposal must preserve both the registry and the directories. Durable
cross-cluster reconstruction of a checkpoint declaration belongs to
`persistence-restore-replay`; coherent publication of the materialized pair
belongs here.

## Direct, prepared, and neighboring domains

Direct/hardcoded and prepared reads are in scope only for their temporal
envelope. For equivalent store dependencies, trace the barrier context,
reserved handle, `H`, `AlignmentOwed`, aligned snapshot, version resolver,
horizon trim, and release order. A different set caused by binding, compilation,
sort defaults, aggregation, or iterators at an identical horizon/version is not
a read-consistency finding.

| Overlap | Owner and rejection boundary |
|---|---|
| Predicate acceptance, binding, boolean/range semantics, membership/order, and pagination at fixed state | `query-semantic-equivalence`. Reject here after identical horizon, projection snapshot/version, and readiness are proved and the correction changes query semantics. |
| Barrier propagation, stale/default labeling, fixed pin, waits/certificates, ahead trimming, readiness/version and checkpoint publication | `read-consistency-projections`. Semantic audits hand temporal evidence here without duplicating the finding. |
| Consistency-header parsing and wire/error representation | `api-boundary-contracts`, unless the decoded mode is correct and internal routing drops it. |
| Quorum, elections, membership, forwarding, and snapshot-install ordering | `raft-membership-leadership`. This domain consumes a valid `ReadIndex` and owns enforcement after that boundary. |
| Durable loss or incorrect reconstruction across restart/restore | `persistence-restore-replay`. Live/frozen mis-certification of intact state stays here. |
| Worker cancellation and shutdown joining | `concurrency-lifecycle-shutdown`, unless a reachable response falsely claims certified completeness. |
| Checker failure over primary projections | `integrity-verifier-soundness`; peer readiness and served-result consistency stay here. |
| Conservation and amount arithmetic | `accounting-invariants`; temporal omission/duplication of a correct row stays here. |

Cross-page writes are not generally defects because cursors do not retain a
snapshot across requests. Unsupported snapshot guarantees, performance/lag
alone, new query semantics, checker expansion, generic recovery, and test-driver
implementation are excluded. Ambiguous promises become questions, not findings.

## Proof and rejection criteria

Every finding supplies:

1. a reachable production entry point and consistency mode;
2. the exact event ordering or fault point, including node role;
3. `R`, `H`, native sequence, projection position, and version/checkpoint id;
4. expected and observed identities, values, or errors from a non-empty fixture
   with positive and negative witnesses;
5. the violated invariant and single correction owner;
6. repository evidence for the faulty gate or publication order;
7. a regression plan which fails when that mechanism is disabled;
8. the existing test gap and current-SHA reachability.

Reject or downgrade when requests do not share the required horizon/version,
the mode permits the lag, the projection is not consulted, a documented folded
account or cross-page exception applies, the transition is unreachable, or an
existing guard prevents the interleaving. Agreement between shared helpers,
green tests, advancing counters, or an empty fixture is not proof.

Use controller alignment/horizon, aligned-snapshot, indexbuilder
progress/retype/checkpoint, readstore lease/version/progress, usage integration,
e2e cross-store/checkpoint, and Antithesis projection tests as evidence leads.
Inspect their assertions and reachability, and record exact commands and fault
points. Label proposed checks as unexecuted.

## Deduplication and later execution

Refresh open PRs, qualified reports, and backlog state before a campaign. A
historical fix/test is a lead, not proof of current defect or novelty. Use stable
ids `read-consistency-projections/<root-cause-name>` and retain rejected/fixed
hypotheses for deduplication.

Validate the JSON with the launcher predicate and verify every glob/document.
The temporary contract-test pattern in `scripts/aiaudit/manifest_test.go` may be
copied for this id: valid input reaches the dirty-HEAD guard and malformed input
fails before provider invocation. Remove the temporary test afterward. Run
`bash scripts/agent-check` and
`AI_REVIEW_BASE_SHA=<exact-base-sha> bash scripts/agent-check-pr`.

Only a separately authorized task after merge may run
`bash scripts/ai-audit read-consistency-projections`, followed by an independent
challenge at the same clean SHA. Preparing this manifest does not launch the
audit, create findings, or publish Jira issues.

## Listed mirror-progress snapshot oracle (EN-2780)

Get and list return mirror progress at the same main-store snapshot as their
LedgerInfo and metadata, including frozen checkpoint reads. Listing adds three
point reads per mirror and no such reads for normal rows. Mutate source head or
status after opening a multi-row listing and compare later rows against the
opening snapshot, not fresh live state. Require cursor error propagation and
owned-handle cleanup. The presentation/uint64 encoding oracle belongs to
api-boundary-contracts; credential projection belongs to sensitive-data-exposure-boundaries.
See [LedgerInfo](../architecture/subsystems/api/ledger-info.md).

## Historical transaction address projection

For previously omitted mappings, seed non-empty READY indexes and drive supported
drop/recreate/backfill. Require all configured affected role buckets, retained
valid rows, failure without cursor advancement, successful retry and readiness
only after completion. Restart or duplicate CreateIndex alone is not repair.
Existing frozen query-checkpoint read stores remain unchanged by live repair;
query-semantic-equivalence owns exact-versus-prefix predicate selection once
index population and the query horizon are established. See the operational
repair procedure in `docs/ops/upgrades.md`.

The nonempty second checkpoint fixture in
`internal/infra/backup/historical_address_restore_test.go` also checks fresh
read-store reconstruction against independently expected historical role IDs.
Persistence-restore-replay owns the primary restore and retained-history evidence.

## Retained volume count evidence

Usage volume counts fold AuditSuccess.new_volume_counts exactly once per successful audit sequence, after order dispatch, with ledger deletion resetting the counters. Count new merged account/asset/color keys using Old.IsDefined at FSM commit; existing zero-balance cells do not count again. No public log tuple list or per-order deduplication supplies this projection. Preserve replay from an empty usage store and rollback-to-checkpoint cursor reset.

Pair initial creation with repeated writes to one cell, distinct colors, a drain and refund, and ledger deletion. Read the committed audit source and the rebuilt usage counter; mutate the audit count with its hash unchanged and require a hash mismatch. Checkpoint restore preserves the count source with the complete audit history.

## Account balance filters

Balance backfill must not receive newer live pending-version writes before older replay. Challenge replay resumption, a primary log ahead of the live-fold cursor, zero crossings, and a read pinned before a later drain. Check `internal/application/indexbuilder/balance_test.go` and `internal/application/ctrl/account_balance_filter_test.go`; distinguish pending-version readiness from projection certification.

The log-derived balance writer reconstructs previous values from post-commit
balances minus posting deltas aggregated per account/asset/color. Challenge
self transfers, offsetting postings, reverts, sign crossings, fresh orphan
`DEL(0)`, first and repeated zero touches, failed-batch retry and GC under pins.
No balance reverse-map lookup or update may be required. Value and existence
events must commit with fold progress; rollback to a lookup-based writer requires
the documented drop/recreate procedure. Use the readstore balance-event tests
alongside builder replay and checkpoint tests as evidence.

Advance the bucket live cursor before each backfill scheduler pass, including
foreign-ledger traffic. A successful replay reaching that boundary must promote
in the same pass, through the existing commit/flush gate; readiness must not
require idle traffic. `TestBalanceBackfillPromotesInReplaySchedulerPass` requires
promotion, durable replay-cursor removal and nonempty expected balance rows.
Moving the promotion check before replay must fail this oracle even though the
replay cursors catch up on every pass.

## Filtered ledger metadata snapshot

Filtered `ListLedgers` makes metadata part of selection rather than decorative
enrichment. `ledger_info_cursor.go` must evaluate it through the same owned
main-store handle as ledger rows and mirror progress, including checkpoint
reads. A metadata-read failure on this path is a terminal cursor error; it
cannot silently omit a candidate or return a successful incomplete result.
This primary-only scan adds no read-index dependency and retains the existing
default/stale/checkpoint routing. See
[ledger list filters](../architecture/subsystems/read-path/query-filter.md#8-ledger-list-filters).

Open a nonempty filtered listing, then mutate metadata and mirror progress
after snapshot acquisition. Later candidates must retain the opening values.
Repeat through a frozen checkpoint, and inject metadata-read failure after a
valid candidate to verify terminal error and owned-handle release. Record the
routing mode, main horizon and stores actually consulted. Predicate truth,
active-ledger membership and pagination at that fixed state belong to
query-semantic-equivalence; transport parsing and representation belong to
api-boundary-contracts. These are proposed audit checks, not executed probes.
