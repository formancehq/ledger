# Coordinated-upgrade capabilities (historical rollout design)

## RC.7 status

RC.7 starts with fresh stores and accepts no mixed-version cluster. All new
business orders use the current account-type, signing-key, revert-order, and
transaction-updated-at semantics. The automatic capability activation worker
and final business-proposal activation barrier have been removed. The generic
wire declarations, detached policy state, and membership evidence remain in
the implementation, but no RC.6 activation is a prerequisite for RC.7 writes.
RC.7 peers advertise no legacy capabilities. IDs 1 through 5 stay allocated.
Current policy proposals carry technical settings directly through the native
Raft control. RC.7 business proposals carry no capability declarations.
Membership and control paths read the committed CapabilityState row from
Pebble.
The design below records the RC.1–RC.6 rollout and is not an RC.7 upgrade
procedure. See [current control state](../storage/control-state.md) and
[the RC.7 epoch boundary](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception).

## Historical design

Ledger's capability metadata is the protocol foundation for changing FSM
semantics after every member supports the new rule. It is separate from the
client-facing gRPC protocol revision. Before activation commits, producers
submit unmarked orders with the previous semantics while old and new voters
coexist.
RC.4 to RC.5 still requires a coordinated stopped restart to install the
capability-aware baseline. Later capabilities require validated mixed-version
behavior before a follower-first rolling deployment.

Account incarnations are part of storage schema 5 and require no capability
activation. Proposals that modify accounts declare each affected incarnation,
including metadata supplied by an `ExecuteNumscript` caller. Apply rejects
incomplete coverage before commit, including a plan with zero incarnation
entries. The RC.7 fresh-storage cutover excludes RC.6 Raft entries from schema 5
stores. Incarnation coverage reuses the existing proposal and audit encodings.

RC.7 retains account current state when balances reach zero. Account types
define address patterns and segment constraints, without selecting a persistence
mode. Account-type-only proposals do not scan or rewrite existing accounts.
See the [account lifetime contract](../attributes/account-lifecycle.md).

## RC.7 bucket audit indexes

RC.7 adds `CreateBucketIndex` and `DropBucketIndex` system orders and their
corresponding audit log payloads. These orders update the replicated index
registry. Their effect is determined by the order and replicated registry state.
The peer audit projection builds independently on each replica.

Binaries through RC.6 cannot apply the new orders. The
[RC.7 fresh-volume cutover](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception)
starts a new cluster whose members all understand the orders. This release
boundary supplies the compatibility guarantee for the new variants without a
coordinated activation. Existing order variants retain their apply semantics.
The new variants and their effects are part of the persisted baseline from
RC.7 onward.

RC.7 also adds `controller_id` to committed `CreateIndex` orders and their audited
creation logs. An older voter would discard that field and persist a different
index row. RC.7 starts on fresh volumes after RC.6 voters stop. All voters
understand the field before the first owner-stamped order, so it needs no
capability ID. Apply copies the identity from the committed order into the
log and registry without reading local state.

## Local membership recovery

Capability evidence attached to an incarnation is part of the WAL peer route.
A forced removal first changes the live tracker, then synchronizes the
configuration, remaining routes, and retirement fence in one local WAL
record. A persistence error stops the node. Restart recovers membership and
its capability evidence from the durable WAL. See
[force-removal recovery](removed-member-registry.md#force-removal).

## Local checkpoint maintenance

RC.7 schedules Pebble WAL synchronization, Raft snapshot publication, and
Raft WAL compaction on each member. Follower synchronizations release their local transfer files
after the installation attempt.
This change preserves the Raft snapshot metadata, proposal encodings and
FSM apply results, so it requires no capability declaration or activation.
See [checkpoint creation and retention](../storage/storage.md#snapshot-creation).

## Account balance query index

The account balance filter adds an account builtin enum value and predicate
messages to `common.proto`. Existing field numbers, wire types and historical
filters retain their interpretation. `CreateIndex` admission accepts the new
builtin; committed creation uses the existing generic index-registry write and
`CreatedIndexLog` path. Balance arithmetic, proposal coverage and transaction
post-commit volume capture are unchanged.

Balance membership is a node-local, rebuildable read-store projection derived
from post-commit volumes already present in transaction logs. Direct list
conditions are interpreted outside apply. Prepared-query create and update
orders can also persist the new condition. Their existing FSM validator now
accepts that condition on accounts; an older binary cannot validate or replay
those new filters with equivalent results. This is not a mixed-version apply
compatibility claim.

RC.7 already excludes mixed-version voters and does not use capability
activation for business proposals. No capability ID is added. Deploy the new
binary to every replica using the supported RC.7 procedure before creating
balance indexes or storing balance-filtered prepared queries. Once a prepared
query containing a balance predicate commits, downgrade to a binary without
that predicate is unsupported, even after deleting the query: its audited
history still contains the condition. Existing state needs no reset or primary
migration when upgrading forward. Follow the [balance-index upgrade procedure](../../../../ops/upgrades.md#account-balance-filtering)
for projection rebuild and checkpoint limitations.

## Query-checkpoint admission

Query-checkpoint admission accepts the existing proposal independently of the
local audit projection. The order and its preloads are unchanged. Existing
voters apply the same batch, including the replicated checkpoint limit and
idempotency outcome, so this change needs no capability activation. A leader
on the previous binary can still reject the request before proposal while its
audit projection is disabled or rebuilding.

Query-checkpoint deletion dispatches local file cleanup for every registry
entry removed by a committed proposal. It uses the existing reader lease
gate. The change preserves the Raft payload, registry writes, audit bytes and
apply results, so it needs no capability activation. A voter on the previous
binary can still rely on its read index builder to clean up an earlier
checkpoint deleted in the same proposal.

## Prepared-query JSON admission

RC.7 refuses a prepared-query create or update before Raft if its filter cannot
round-trip through the target-aware public JSON codec. This is a request-only
admission check: accepted order bytes, persisted filters, and deterministic FSM
apply are unchanged, so no capability ID or activation is needed. The
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception)
excludes previously accepted invalid definitions and logs; this check does not
recover them. See the [saved-filter contract](../read-path/prepared-queries.md#validation).

## RC.7 backup cutover

RC.7 gives every backup Start the same destination-exclusion rule. Its
checkpoint lifecycle uses one job type and drops the former kind and segment
counter fields. The remaining fields are numbered consecutively in persisted
job rows and Raft completion orders. This is part of the
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
RC.7 starts a fresh Raft log after all source voters stop. Every voter applies
the same rule from the first Start, with no backup capability to activate.

## Wire contract

`common.CapabilityState` carries the replicated activation state separately
from revisioned `common.ClusterPolicy` configuration.
`raft.Proposal.required_capabilities` carries stable producer-owned capability
IDs. The fields are optional and therefore backward-readable by binaries that
predate this foundation. IDs are never reused; semantic dependencies must be
declared even when they do not add bytes to a proposal.

The producer reads committed activation state during order preparation and
derives candidate capabilities from the prepared orders alongside preload
needs. It writes the selected declaration into the command before serialization.
The shared runner preserves this marker when it rebuilds preloads; the proposal
factory serializes the command once before the proposal guard and carries the
same declaration to the admission gate.

## Admission and membership

During bootstrap and restored bootstrap, the initial WAL snapshot publishes
the local member's validated capability evidence with the peer directory and
ConfState. A restart or snapshot install can refresh the local endpoints in
memory and retain support evidence already committed for this incarnation.
Raft persists changes to the evidence with the commit that carries them.

These changes preserve the membership payload and Raft/FSM semantics, so they
require no new capability ID or coordinated activation. The FSM still validates
committed membership evidence against the policy at the entry's position.

The pure decision contract in `internal/infra/capabilities` evaluates every
current voter and learner. A member is represented by `(node_id, instance_id)`;
an identity refresh is a new incarnation and cannot silently inherit evidence
from the old one. Capability activation uses committed support evidence, not a
live health poll: a member that has already acknowledged the capability may be
temporarily unreachable when the activation is committed. Reachability still
blocks admission of capability-dependent writes until that member is reachable
again. Once a capability is active, every new membership announcement must
include that capability.

Restart and snapshot self-address refreshes cannot add support IDs: they retain
only the intersection of the persisted same-incarnation evidence and the local
binary's supported IDs. The activation worker first commits any missing leader
self evidence through RefreshMembership, including in a single-member cluster.
A background self refresh has a bounded caller deadline. Force removal can
proceed while a submitted refresh waits for quorum. The worker retries on a
later reconciliation tick if it still needs to advertise evidence.
A failed or merely proposed refresh cannot make an activation ready. Address
refresh still writes routing before publishing its cache; a failed write leaves
the old cache unchanged. Snapshot refresh intersects the newly installed rows,
not the pre-snapshot cache, before rehydration.

A proposal that declares a capability is admitted only when that capability is
active and every member advertises it. Proposals with no declared capability
remain unaffected. FSM apply never consults node-local capability flags.
Membership evidence is an authenticated cluster fact, not a proof of code
inspection: a node can only cause activation for IDs in the leader's local
registry, and malformed (zero, duplicate, or unsorted) declarations are
rejected. Operators must therefore treat a compromised binary as outside the
trust model of this barrier.

[Raft membership recovery](raft-consensus.md#recovering-committed-membership-after-restart)
does not require capability activation. Configuration entries and their FSM
application retain their existing wire encoding.

## Capabilities that change FSM semantics

Active state lives in a separate bounded aggregate. Activation commits directly
in one Raft entry and never consumes a configuration revision.
SetClusterPolicy carries only configuration. The FSM stores activation in its
independent CapabilityState row, so concurrent configuration cannot overwrite
activation. Repeated activation
is idempotent; deactivation is rejected. A historical inactive entry is eligible
for automatic activation once membership is ready. There is no durable intent
before activation commits.

The membership coordinator fences membership changes through apply, and the
serialized Node.Propose gate rechecks member evidence before index allocation.
Emergency `ForceRemoveNode` can pass a consensus-based membership change
waiting for commit or apply. It can preempt a capability activation while the
activation waits for its membership barrier. After the activation submits,
the force path waits for the activation to apply or for the proposal to fail.
See [force removal during membership changes](raft-consensus.md#force-removal-during-consensus-based-membership-changes).
The same gate pauses all audited order batches whenever all current members
support a locally implemented but inactive capability. The capability remains
inactive in the committed view until activation applies, and membership is
locked through apply, so this barrier covers the entire in-flight interval.
This includes operational orders such as maintenance-mode changes and query
checkpoints. Native configuration and capability controls bypass this barrier.
`UnifiedClusterConfig` has separate committed-policy and legacy-configuration
prerequisites and does not pause business orders while those are pending.
Admission retries only a
pre-submission activation-pending rejection, after releasing preparation guards.
A marked proposal blocked only by the proposing node's own evidence, for
capabilities its binary implements, is also rejected as activation-pending. A
restore discards cluster-local membership, so the restored leader has no
committed evidence until its activation reconciler commits it through
`RefreshSelfMembership`; marked writes wait for that commit instead of failing.
New membership announcements must support active IDs. Before activation is
submitted, an incompatible membership change may win serialization; the final
support check then refuses activation. After submission, membership waits for
durable apply and must respect the active ID. A new leader waits for its FSM
readiness barrier before admission: inherited activation is either applied or
absent, then current membership is reevaluated. Lost responses and restart never
cause a committed activation to be undone. No intermediate `requested` state is
needed; the unreleased draft field is removed without reassigning its number.

Backup affinity, SST inventory, and sealed credentials are part of the RC.7
backup protocol from the first Start on fresh cluster storage. They do not use
capability activation because RC.6 and RC.7 voters cannot coexist across the
approved storage break. A remote Start sets `remote_execution=true`, authorizing
only the named follower to prepare the checkpoint after durable local apply.
The credential key is node-local configuration, not an FSM input: apply stores
opaque ciphertext identically on every node, and the assigned executor decrypts
outside apply. `PublishIntent`, versioned `Complete`, and fenced `Fail` are
explicit persisted order variants; replay dispatches from those variants and
their fields, never from the current policy or node-local state. The new state
lives in `ZoneClusterTransient` and is removed by cross-cluster restore.
Terminal history clears the credential envelope. Rollback to a binary without
this protocol is unsupported after new orders commit.

`StrictAccountTypes` marks CreateTransaction and
ExecuteNumscript proposals when preparation observes committed activation. For
marked transactions and Numscript executions, the FSM checks the account type
of every merged account-metadata address after syntax and metadata-budget
validation and before metadata writes. Addresses are checked in lexical order so replicas select the
same failure. STRICT rejects unmatched addresses; AUDIT and matching addresses
keep their existing behavior. Unmarked transaction and Numscript proposals
retain the historical behavior. The audit
entry stores the declaration, and checker replay passes it to the processor;
changing the currently active policy never changes replay of an old proposal.
The marker is proposal-wide: each marked transaction or Numscript order uses
the account-metadata validation rule. A batch with either order declares `StrictAccountTypes`
once. Proposals prepared after activation is observed carry it even without
account metadata, because Numscript can produce metadata during
apply. The admission producer chooses the declaration from committed capability state
observed during order preparation. The shared plan runner serializes the command once before acquiring
the proposal guard. The proposal gate checks the selected declaration and
member evidence before reserving the Raft index. A proposal prepared before
activation may remain unmarked if activation commits before it is submitted;
its own marker still determines apply and audit replay semantics. If stale
preloads require a rebuilt execution plan, `Runner.Run` serializes the rebuilt
command with the same capability marker.

Preparation reads committed capability state once per audited batch and selects the
marker before one marshal. The read is outside the shared proposal lock; the
admission gate still reads current capability state for its final membership and
activation check. There is no second decode of the serialized proposal.

During RC.6, `RevertReversePostingOrder` selected the posting sequence from
a persisted proposal declaration. RC.7 starts a fresh storage epoch: every
new revert swaps directions and reverses the posting sequence, with no
capability-3 declaration. The client request and service protocol revision
are unchanged.

Earlier releases registered `UnifiedClusterConfig`. The historical rollout
required a policy control
carrying the flat technical fields in `ClusterPolicy` to declare it. Before
activation, old and new binaries apply legacy cluster-config updates in the
released way. Activation requires a committed legacy config and imports it
into the existing policy revision. A legacy update ordered afterward is inert;
the committed activation entry is its deterministic fence. Policy controls
then carry the technical fields and use a higher revision for changes. An old
binary cannot rejoin once the capability is active. This applies only to
operational config controls; historical business orders use their own
proposal marker for replay semantics.

`TransactionUpdatedAt` marks proposals that change an
existing transaction: a transaction-target SaveMetadata or DeleteMetadata, a
RevertTransaction, and the mirror SavedMetadata, DeletedMetadata and
RevertedTransaction entries. A marked order stamps
`TransactionState.updated_at` on the changed transaction with the proposal's
effective date, or with the source v2 log date for a mirror entry. As in v2,
only a change stamps: a save must add a key or change a value, and a mirror
delete must remove an existing key. A marked mirror metadata entry on a
transaction without a source date is rejected. Reads serve the stamp as the
transaction's `updatedAt` and fall back to the creation log value when it is
absent. Unmarked orders never stamp, so a change committed before activation
leaves `updatedAt` at the creation stamp; existing data is not backfilled.
The capability exists because binaries without it do not write the field: an
unmarked proposal applies identically on old and new voters. The checker
re-derives the stamp from the chain-bound order of each marked audit entry.

`StrictAccountTypes` and `TransactionUpdatedAt` are each selected from their
own committed activation: a proposal carrying both a transaction create and a
transaction update declares each one only when that one is active.

1. The replicated `CapabilityState` controls whether the cluster may accept the
   behavior.
2. The proposal declares the capability that selects the behavior during FSM
   apply and audit replay.

The serialized proposal carries `required_capabilities` at proposal scope.
`StrictAccountTypes` selects the account-metadata rule for applicable orders,
while RC.7 always reverses the posting sequence for reverts. A future change
whose orders need different versions of the same semantic rule must add a
persisted per-order marker or reject that mixed batch.
The conceptual marker for a homogeneous proposal is:

```text
old proposal:  required_capabilities = []
new proposal:  required_capabilities = [StrictAccountTypes]
```

The FSM must use the persisted declaration to select the behavior. It must not
infer the behavior from the current policy alone. An old order can be replayed
after the capability becomes active, and it must keep its old semantics.

If a producer cannot mark the new orders, the change must remain backward
compatible or add an explicit semantic version to the order. A capability by
itself is an admission barrier; it is not a historical replay version.

## Order markers that ride a stopped upgrade

A per-order marker can select a new apply rule without a capability when a
mandatory stopped upgrade already separates the binaries that read it from
those that ignore it. The marker is the persisted declaration: an entry without
it keeps its historical semantics on replay, and the stopped upgrade guarantees
that no voter that ignores the marker applies an entry that carries it.

A `REPLAN` preparation journal is such a marker. An RC.7 FSM repeats planning
and can return the reproduced failure. Only RC.7 leaders produce these journals
after the
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#rc7-operator-cutover-procedure).
A cluster not managed by the operator must stop every RC.6 member before
starting an RC.7 member.

The same cutover carries a change to an existing marker. An RC.7 FSM
checks the transaction reference of an order marked
the journal outcome `PRELOAD_UNAVAILABLE` that whitelists
`TRANSACTION_REFERENCE_CONFLICT`, and skips it when the reference exists; an
RC.6 FSM fails the batch with `PRELOAD_UNAVAILABLE` before that check. RC.7
replays no RC.6 entry, so audit replay meets only RC.7 outcomes, and it reaches
the same skip from the audited order alone.

The mirror-promotion catch-up check also starts in the RC.7 storage epoch.
The FSM rejects a promotion with `MIRROR_NOT_CAUGHT_UP` unless its replicated
source head is known, the ingestion cursor has reached that head, and no sync
error is recorded. RC.7 cannot replay RC.1–RC.6 storage or run mixed voters
with them, so no capability ID or historical apply rule is needed for this
check. The new failure reason and details describe the audited rejection;
they do not authorize a different outcome for an old committed order.

## Adding a protocol-breaking capability

### Signing-key strict creation

EN-2012 allocates `StrictSigningKeyCreate` to `RegisterSigningKey`. Like
`StrictAccountTypes`, production admission selects it only after
observing committed activation during order preparation, and stores it in
`Proposal.required_capabilities` before serialization. A batch containing both
transaction metadata and signing-key registration may carry both.
The processor applies strict creation to every registration in a proposal
carrying `StrictSigningKeyCreate`. An unmarked proposal retains historical upsert semantics even
when replayed after activation. The ordered write set tests committed key
presence and prior additions/removals in the batch before staging a new key.
Duplicate failure preserves the public key, parent, signing authority and
success projection; the audit and idempotency failure record the typed reason.
The signing-key row format and successful log format are unchanged.

### Workflow

Use this workflow when a change can make an order apply differently on two
binary versions.

1. Name the semantic contract. Describe the old behavior, the new behavior,
   and the orders that use each behavior.
2. Allocate a new capability ID as described in
   [Allocating an ID](#allocating-an-id).
3. Add the capability to the binary registry. During producer-side preparation,
   read committed capability state once and select the capability while collecting preload
   needs for orders that require it. Stamp the selected declaration on the
   proposal before serialization.
4. Ensure every order that needs the new behavior is covered by the persisted
   marker. The current marker is proposal-wide, so use it only when all marked
   orders in a batch share the same semantic contract. Do not infer behavior
   from current policy during FSM apply.
5. Keep the old behavior for orders that do not carry the capability. Add
   replay tests that apply both order forms with the new binary.
6. Add admission tests for an inactive capability, an active capability, and a
   member that does not advertise it.
7. Deploy the compatible binary to all current members. Let each restarted
   member refresh its membership evidence before activating the capability.
8. Activate the capability through replicated `CapabilityState`. The FSM
   rejects a new member or membership refresh that omits an active capability.
9. Keep the capability active after activation. Configuration proposals do
   not carry or write capability state; activation transitions only turn an
   inactive ID on.
10. Update this document in the same change. Record the capability's constant
    name, the semantic contract, the replay rule, and the rollout order; its
    value is pinned in `TestCapabilityIDsAreStable`.

Do not add a capability for a bug fix that restores the intended behavior when
the old behavior was invalid. Add one when valid historical orders need to keep
their old behavior while new orders use a different rule.

EN-3393 changes only fresh-member recovery. A member with an index-0 WAL
snapshot and no persisted `ClusterConfig` fetches a donor checkpoint before
replaying retained entries, so it restores the donor's persisted cache epoch
and rotation threshold. Established members keep their WAL replay path. This
does not change a committed proposal, Raft or snapshot format, or FSM apply
semantics; mixed-version voters still apply the same entries identically. No
capability ID or activation step is required. The new member may need one
checkpoint transfer even when the donor retains the complete log.

The removed-member bootstrap error and auto-promotion log now direct operators
to replace a removed identity with a new WAL and instance ID instead of naming
an unavailable recovery command. The exact-tuple rejection, gRPC status,
proposal payload, persisted state, and deterministic FSM apply are unchanged.
No capability ID or rolling-upgrade activation is required; mixed-version
nodes can report different human-readable guidance while enforcing the same
admission rule.

Rejecting a parsed query-checkpoint cron with no future occurrence happens in
admission. It does not change the proposal payload or deterministic FSM apply:
an order committed by an older leader still applies and replays identically.
The node-local scheduler also disarms an impossible schedule recovered from
storage without rewriting it. No capability ID is needed because no committed
order acquires new apply semantics. An older leader can still accept and run an
impossible schedule during a mixed-version upgrade; remove such schedules before
rolling, or upgrade every potential leader.

EN-2915 strengthens initial account-type validation in `CreateLedger`.
RC.4 accepted invalid constraints and conflicting patterns; those successful
creations remain committed business history. The operator-required RC.4-to-RC.5
stopped upgrade drains every member and waits for its durable FSM cursor to
pass the admission cutoff, so RC.4 business entries finish applying under RC.4
before RC.5 starts. A mixed-version rollout across this boundary is unsupported.

Live `CreateLedger` apply validates segment constraints and conflicting initial
patterns for both marked and unmarked proposals, matching the rule shipped in
RC.5. An RC.5 leader can still commit an unmarked proposal during a rolling
upgrade, so a new voter must apply that proposal identically. Historical audit
replay retains the earlier creation rule for unmarked entries. `StrictAccountTypes` is
required for the new transaction and Numscript metadata rule, not for `CreateLedger`.

Forwarded preload gaps also change apply at the same boundary without a
capability. RC.4 rejects a keyed batch carrying an order marked
the journal outcome `PRELOAD_UNAVAILABLE` with the uncommitted `PRELOAD_UNAVAILABLE`
before executing any order. RC.5 executes the batch in sequence and fails the
marked order at its own position, so an earlier definitive rejection is
audited and frozen. RC.4 audited no such batch, so audit replay meets only
RC.5 outcomes. The same stopped-upgrade drain applies every RC.4 entry under
RC.4 before RC.5 starts. The proposal payload and capability registry remain
unchanged.

Numscript resolution-input classification changes at the RC.6-to-RC.7 stopped
boundary without a capability ID. A metadata value can redirect resolution to
an undeclared balance before the historical aggregate hash can be compared;
RC.6 rejects that coverage miss as fatal. RC.7 uses
`OrderTechnical.preparation_read_journal` at tag 2 as its Raft marker.
Each completed call adds a 16-byte typed call fingerprint and a 16-byte
observation fingerprint, including repeated calls. Selectors and re-execution
of deferred preparation failures compare observations strictly. The `EXECUTION_READY` outcome
verifies the VM trace during execution and permits changed values while the
order's coverage still authorizes each access. Audit stores the business
intent independently of this marker.
The [preparation journal contract](../fsm/preload.md#ordered-preparation-reads)
defines the verdicts and byte limits. The RC.7 schema 5
cutover starts a fresh cluster after stopping every RC.6 voter. RC.7 removes
the aggregate hash and compacts the internal `OrderTechnical` field numbers
under that boundary. The release format also requires fresh volumes when coming from a development
build with the previous numbering. RC.6 volumes
and their WAL stay available for rollback with the RC.6 binaries. The service
protocol revision remains unchanged. No capability activation is needed at
this stopped boundary.

The Go apply path decodes each order's preparation journal into private
per-order state. This refactor preserves the journal bytes, coverage checks,
verdict precedence and audit replay. It requires no capability activation.

A change confined to read paths needs no capability either, even when it
touches a file the capability-contract gate watches. `common.proto` also
defines service response types that no order carries, and `internal/infra/plan`
also serves non-FSM reads. For example, the exact aggregate totals change
(EN-3332) retypes the `AggregatedVolume` response totals, which the mirror
stored-asset inventory also reads through `plan.Builder.AggregateVolumes`. No
order, proposal, or apply rule changes.

The `Node.Propose` enqueue deadline is also a local admission boundary. Starting
its 10 ms budget after the store-backed policy check prevents that check from
consuming the queue budget; caller cancellation is checked after the policy
check returns, while a full proposal queue still times out locally.
Neither path changes proposal bytes or how an accepted entry applies on old or
new voters. No capability or persisted-state migration is needed.

The gosec annotations in order processing, plan coverage, and node read-index
tracing preserve the existing conversions. The restore marker keeps the same
bytes and atomic rename, with owner-only permissions for newly created files.
These changes leave committed apply, replay, and capability declarations
unchanged; mixed-version voters use the same Raft and audit encodings.

The granular index-scope change adds `AuthScope` and `DynamicAuthResolver`
values in `common.proto` solely for public-service authorization policy
metadata. All index read RPCs now have fixed `ReadIndexes` policies; clients
with only `ReadLedger` or `ReadOps` must update their grants. Index mutations
require `WriteIndexes` before admission, without a `WriteLedger` fallback.
These enum values are not carried by proposals, Raft entries, snapshots,
backups, or audit records. CreateIndex and DropIndex still produce identical
orders and apply identically on every voter. Authorization runs before
proposal admission on the receiving server, so an older server may reject a
new index-only token during a rolling upgrade, but mixed voters execute any
accepted order identically. No capability ID or persisted migration is needed.

Signature algorithm fields added to `RegisterSigningKeyOrder` and its audit log
default to zero for Ed25519. All signing keys use one length-framed row and all
signed audit entries bind the algorithm number, including zero. This change
requires a stopped upgrade and a fresh schema-5 store; mixed-version voters
cannot apply signed entries identically. No signing-specific capability ID is
registered. Current admission rejects nonzero algorithms. A later algorithm
requires its own consensus-safe activation or stopped boundary before its
first key or signature commits.

Removing `FailureDetails()` from uncommitted failures changes only Go types in
order processing. Every committed entry applies identically on old and new
voters: the same order fails with the same reason, an uncommitted failure still
writes no audit entry or idempotency record, and an audited failure persists the
same details. No capability, persisted migration, wire revision, or
stopped-upgrade boundary is needed.

A Numscript compile capacity rejection is an uncommitted
`NUMSCRIPT_COMPILE_ERROR` whose public message is the Numscript library's
description of the exceeded bound. An older binary reports the same failure as
an unclassified, uncommitted `NUMSCRIPT_COMPILE_ERROR` with a generic message.
Neither writes an audit entry or freezes an idempotency outcome, so the two
differ only in the live response. A Numscript release that changes which
scripts fit the limits changes script semantics and follows the library-upgrade
rules in the deployment guide. No capability, persisted migration, wire
revision, or stopped-upgrade boundary is needed.

The per-cell has-asset index changes `common.proto` comments, the
query compiler, and the node-local read index: the account-by-asset key format,
its index builder, event resolvers and event GC. RC.7 read stores use per-cell events from creation on fresh data volumes;
earlier RC read-store files remain with their matching binary. Every voter applies committed
entries identically; account volume cells remain persisted at zero balance. No capability, migration of committed state, wire
revision, or stopped-upgrade boundary is needed.

The sink and mirror source shape checks are admission-only. They reject
incomplete sink configurations and a mirror source on a normal ledger before
proposing the order. A voter running the change still applies every
committed order under the same rules as an older voter, including historically
accepted shapes. No capability, persisted migration, wire revision, or
stopped-upgrade boundary is needed for these checks.

Posting amount presence is another admission-only shape check. A new server
rejects an explicit transaction posting without an amount before proposing it;
an explicit zero remains valid. Old and new voters apply an already committed
order with a missing amount identically as zero, including historical replay.
The proposal format, FSM behavior, and capability registry are unchanged, so
no capability ID or stopped-upgrade boundary is needed. During a rolling
upgrade, the leader's admission version determines whether a fresh request
without an amount is accepted.

The query checkpoint schedule time zone check needs no capability
ID or stopped-upgrade boundary. A new server rejects a cron whose `TZ=` or
`CRON_TZ=` prefix names any zone other than `UTC` before proposing it, and
apply is unchanged. The check ships with the
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7),
so no RC.6 voter or committed RC.6 entry coexists with it.

The Numscript library version description (EN-3381) adds an optional
`SaveNumscriptOrder.description` that the FSM stores in `NumscriptInfo` and
echoes in `SavedNumscriptLog`. An RC.4 voter would apply the same order without
it, so old and new voters must not coexist. That release ships behind the
mandatory stopped `rc.4` to `rc.5` upgrade, which stops every RC.4 voter first.
An order without a description, including every historical order, applies and
replays exactly as before. No capability ID is needed.

The [apply batch completion refactor](raft-consensus.md#apply-batch-completion)
only names and groups the committer's existing local effects. It preserves
the FSM call, acknowledgment and client-result order, and the persisted index
used for replay. Mixed-version voters still apply the same entries identically.
No capability ID, migration, wire revision, or stopped upgrade is needed.

Where the applier splits a committed slice into Pebble batches is node-local.
Isolating a cluster policy entry and waiting for the preceding commit before
preparing it changes neither the entry's bytes nor its effects, so replicas that
batch differently still converge on the same state. No capability ID, migration,
wire revision, or stopped upgrade is needed.

### Allocating an ID

Append the constant at the end of the `iota` block in
`internal/infra/capabilities/capabilities.go`, add it to `SupportedIDs()`, and
pin its value in `TestCapabilityIDsAreStable`. Never reorder or remove a
constant: the values are persisted in Raft entries, capability state, and audit
records.

The ID is final only once the pull request merges. If another capability
merges first, the rebase conflicts on the constant block: keep `main`'s
constants first, append yours, and renumber its pin. Documentation names a
capability by its constant, never by its number, so it stays valid when the
number changes.

## Rollout and recovery

For `RevertReversePostingOrder`, stop every RC.5 voter before starting any RC.6 voter.
The leader activates it only after every current member advertises support;
marked reverts wait for that activation. Follow the
[RC upgrade runbook](../../../../ops/upgrades.md#release-requirement-from-v300-rc1).
The schema 5 changes to account incarnations, signing, and backup require the [RC.7 backup cutover](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception).
Other incompatible features may require a stopped upgrade as listed in the
runbook. An old leader cannot be made safe by upgrading only the other nodes
when a stopped boundary is required. Restart, snapshot
install, restore, and downgrade code must preserve capability state. Membership
changes are not used as a rolling activation mechanism. `Node.Propose` evaluates the authoritative
capability state while holding the proposal and index-tracker guards, before reserving a
predicted index or queueing work; this prevents a rejected proposal from
leaving a hole for queued successors. Removing a member remains allowed;
adding, promoting, or refreshing one without all active capabilities is
rejected.

`Node.Propose` is the single final policy boundary for every producer,
including mirror, events, maintenance, and backup flows; the shared plan
runner does not duplicate this check. Callers must still stamp their proposal
before use. Membership `ConfChange` operations carry and validate their
capability evidence separately.

## Admission cost budget and evidence

The proposal gate has a deliberately bounded cost shape. For a proposal that
declares `r` capabilities and a current membership of `m` voters and learners,
the pure decision is `O(r + m*r)` and allocates only its normalized input and
blocker report. The membership snapshot is copied once per gate evaluation;
the gate must not perform network calls, wait for Raft, or hold a storage
transaction while evaluating the result. Policy decoding and the snapshot
copy remain serialized by the proposal admission boundary, so they are part
of the write-path budget rather than background work.

The deterministic behavior matrix is covered by
`internal/infra/capabilities/capabilities_test.go`: empty declarations,
inactive policy, active policy with converged voters and learners, missing
evidence, and unreachable members. The representative cost shape is measured
by:

```text
bash scripts/agent-validation-env --ephemeral nix develop --command go test ./internal/infra/capabilities -run '^$' -bench BenchmarkEvaluate -benchmem -count=5
```

The benchmark uses three and seven members with zero, one, and four required
capabilities. Any future capability registry or policy-provider change must
rerun it and include the result in the change review. A regression must be
explained against the `m*r` bound; if the bound no longer fits the admission
budget, move decoding/snapshot preparation outside the serialized section and
pass an immutable admission snapshot instead of widening the lock.

## Raft transport size bound

The EN-3444 Raft transport limit splits an oversized local `Ready` batch into
multiple gRPC `SendMessageRequest` envelopes. It preserves the order and bytes
of every Raft message, as well as the existing request and response schema.
Old and new voters therefore exchange the same individual messages during a
rolling upgrade, and committed entries retain the same FSM and replay
semantics. This transport-only size bound requires no capability ID.

## Restart refresh

The rc.4-to-rc.5 peer service port migration changes the endpoint stored in
membership, not the capability evidence carried by a member or the Raft
`ConfChange` schema. The membership format revision limits address normalization
to legacy rows; committed member capabilities and active `CapabilityState`
remain unchanged. This transport change therefore requires no new capability ID.

A normal restart does not run `JoinAsLearner`: the node restores its existing
WAL `ConfState` and keeps the same `(node_id, instance_id)` incarnation. After
the node and its Raft gRPC server are started, a node whose WAL carries
`CLUSTER_JOINED` sends an internal `RefreshMembership` request to a configured
peer. Followers forward that request to the current leader over the Raft gRPC
server. The node can therefore receive inbound Raft traffic before the refresh
commits; the refresh is an evidence update, not a pre-traffic barrier. During
the rc.2/rc.3 rolling upgrade, an older peer that returns `Unimplemented` is
treated as transient and the node keeps retrying in the background until a
compatible peer is available. The capability-dependent protocol cutover is
reserved for the coordinated rc.3/rc.4 restart, after every node runs the
barrier-aware binary.
The leader validates the identity and capability evidence against the active
policy, then proposes a
`ConfChangeUpdateNode` containing the current endpoints and capabilities.

Only the committed change is authoritative. The update is replicated through
Raft and persisted to every member's WAL. Activation requires committed support evidence. A fresh WAL instead
uses `JoinAsLearner` and `ConfChangeAddLearnerNode`.

The cluster-policy reconciler cannot write capability activations while
reconciling ordinary policy configuration; it does not arm capabilities from
membership advertisements. The separate activation worker automatically
commits activation once every member has committed support evidence after
the coordinated restart. A future feature must register a stable activation ID,
stamp its final persisted proposals, and provide deterministic replay semantics.
The generic pending-admission fence already covers all audited order batches;
features must not add a separate activation switch.

## RC.7 audit-derived sink progress

The RC.7 event delivery cursor records an audit sequence instead of a log
sequence. The emitter proposes the cumulative audit position after sink
acknowledgement; the FSM stores that supplied integer using the existing
technical update. The RC.7 FSM persists committed audit effects and the
per-log lookups together and removes the separate applied-proposal index.

The [RC.7 incompatible epoch](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception)
starts with fresh volumes and same-epoch voters. Earlier cursor values and
history layouts are outside this epoch. These changes require no capability
activation within RC.7.

## Posting write order

`applyPosting` validates the source before the destination and stages both
volume changes only after both checks pass. A self-transfer stages one value
with both counters updated. Failed proposals already discard the write set,
so this does not change committed results, error precedence, replay or wire
formats. No capability activation is required.

## Cluster command Ready scheduling

The [local Ready schedule](raft-consensus.md#processing-interval-precondition)
checks for pending work after each cluster command, which can dispatch an
isolated ReadIndex earlier. Peers exchange the same Raft messages and opaque
request contexts, and a read still requires the quorum
certificate and local applied-index barrier. Committed entries, their
encoding, and FSM apply semantics are identical across binaries with either
schedule. The scheduling change requires no capability declaration.

## Ledger list filtering

The additive `QueryTarget.LEDGERS` value and `QueryFilter.ledger_name` arm are
interpreted only by ledger-list read requests. Ledger metadata selection reads
the existing main-store snapshot; it creates no projection or index. Prepared
queries continue to accept only accounts, transactions, and logs, so these
new ledger predicates cannot enter a committed prepared-query order. Existing
order encodings, FSM validation/apply results, audit bytes and persisted state
are unchanged. No capability ID or activation is needed. Upgrade serving
members before clients use the new read filters; see
[ledger list filter rollout](../../../../ops/upgrades.md#ledger-list-filters).

## Applier shutdown join

The applier cancels and joins its running maintenance task
[before exiting](raft-consensus.md#node-shutdown). This only orders local
goroutine termination against store closure. Entries the task leaves unapplied
stay in the Raft WAL and apply on restart with the same results. Proposal and
audit encodings, FSM semantics, and persisted formats are unchanged, so no
capability declaration is required.
