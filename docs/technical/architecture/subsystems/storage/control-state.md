# Configuration and capability state

## Requirement and MVP boundary

Capability activation must not consume an operator's configuration revision or
wait on member readiness before ordinary configuration can change. Committed
activation must survive leader changes and restart without operator input. No
business proposal may pass under the old rule while a ready capability is
awaiting activation. Activation uses one Raft entry; there is no persistent
intent or intermediate state before that entry commits and applies.

The MVP has two bounded aggregates, in the existing Pebble database:

| Key in ZoneGlobal | Value | Owner |
| --- | --- | --- |
| `0x13` / `SubGlobClusterPolicy` | ClusterPolicy with no capability entries | SetClusterPolicy, operator revision |
| `0x18` / `SubGlobCapabilityState` | CapabilityState | CapabilityActivation, monotonic per-ID activations |

ClusterPolicy retains its name, revision, original storage key, and role as the
aggregate for flag-derived configuration. TTL, checkpoint capacity and metadata
limits remain together; only capabilities are extracted. ReadClusterPolicy
assembles the compatibility view in memory, not a third stored authority.
Capabilities share one bounded record;
there is no per-field revision, generic settings store, or additional database.
The FSM writes both rows in its existing atomic batch. Readers assemble them
from one snapshot, including final proposal admission and backup capture.

## Unified flag-derived configuration

Flat fields in `ClusterPolicy` now carry the cache rotation threshold, Bloom settings,
and hash algorithm under the same operator revision as the original policy
fields. Capability activation remains in the separate aggregate and does not
consume that revision. The old `PersistedClusterState` row remains as the
cache-epoch carrier and a derived copy of the technical settings; it is not a
second source of desired configuration after activation.

The new binary advertises the `UnifiedClusterConfig` capability. Until every voter and learner
advertises it, policy proposals omit the flat technical fields and the legacy technical update
retains its released apply semantics. The leader retries that update on its
periodic reconciliation tick. Activation waits for a committed legacy config,
then copies that exact applied value into the flat `ClusterPolicy` fields in the same
Raft apply batch without changing the policy revision. No node-local flag is
consulted during the copy. A legacy config proposal ordered after activation
is inert, including one admitted before the activation entry. New policy
proposals with `technical_config_present=true` carry the flat technical
fields, declare the capability, and can commit only after
activation. The active capability prevents an old member from joining.

A higher policy revision replaces all flag-derived settings together. The FSM
first stages the policy row, then applies any changed technical settings and
persists the derived cluster-state row in the same batch. Cache reset and Bloom
rebuild run before the batch commits; a write failure is fail-stop because those
in-memory effects cannot be rolled back. An equal revision with different
settings conflicts, and a lower revision is stale. The policy and derived
cluster-state rows survive checkpoints and restarts together. A new binary
reading released data before activation still uses the legacy row. Capability
activation requires no operator revision bump, but changing any technical
setting after activation does. Recovery checks that the derived technical row
equals the committed policy before replacing the running FSM state; a mismatch
stops recovery instead of selecting either copy silently.

## Write semantics

Configuration uses its own existing revision contract: lower is stale, equal
and identical is a no-op, equal and different conflicts, greater replaces the
configuration. Current SetClusterPolicy proposals reject embedded capability
fields. Their `configuration_only=true` marker distinguishes them from released
proposals without changing the meaning of historical WAL entries. The FSM handler
combines the candidate with the latest applied capability state, not the
producer's earlier read. Ordinary reconciliation never waits for support of a
new, inactive capability. Active capabilities still enforce membership safety.

CapabilityActivation addresses one ID and requires `active=true`. Activation is
idempotent and never clears an already active capability or changes the
configuration revision. Deactivation controls are rejected at admission and
deterministic apply. Historical entries with `active=false` remain inactive.
The draft-only `requested` field was never released and is removed without
reassigning its number. No released-state migration for that field is needed.

The production activation worker automatically discovers supported IDs ready
on all current voters and learners, then proposes activation directly. Empty
membership or an unready member cannot activate. The existing membership
coordinator waits for prior membership changes, then holds membership stable
through durable apply; final serialized proposal admission rechecks support
before index allocation. Configuration changes merge the latest applied
capabilities, so they cannot overwrite a concurrent activation. A lost response
is resolved by rereading committed state rather than undoing it.
Before discovery, the leader commits its own changed support through a membership
refresh. Local restart/snapshot routing writes cannot add capability evidence;
single-member clusters use the same committed refresh, without a remote RPC.

Final admission pauses business proposals once all members support any locally
implemented inactive capability. This gate remains true from discovery through
activation apply, including after drain release: the capability stays inactive
in the committed view, and the coordinator prevents membership evidence changes
while the activation is in flight. ForceRemoveNode shares that coordinator and
serializes its local peer removal with final proposal admission. Configuration
and activation controls bypass the business fence. FSM apply never reads
readiness or node-local configuration.

Leadership loss releases no durable intent because none exists. The new leader
must pass WaitLeaderReady before admission or consensus-based membership changes:
application of the current-term no-op includes any inherited committed activation. If activation
survived, active membership constraints apply. Otherwise the worker and business
gate reevaluate current evidence. An incompatible member ordered before a new
activation prevents it; one ordered after activation must support it. An
uncommitted attempt is not an irrevocable request and may be abandoned safely.
Emergency ForceRemoveNode checks raw Raft leadership and bypasses this readiness
wait to work without quorum. It only removes a member; it does not add support
evidence. Proposals admitted before that removal may still commit afterward.

Business admission holds an order batch rejected by this final barrier, then
reprepares it from committed policy after a bounded poll interval. It releases
the old preload/guard before waiting and retains no Raft index. Cancellation,
write health and leader readiness remain enforced. Action metrics count one
caller operation; preparation/proposal phase histograms record each attempt.
A submitted proposal's outcome is never retried by this path.

## Durability and migration

The current binary requires storage schema 4 for account incarnations,
algorithm-bound signing rows, and the signed audit hash preimage. On an existing store, boot checks the
persisted schema before changing configuration or recovering state. Versions
0–3 fail closed without a migration. A fresh store writes the schema-4 anchor
and initial control state in one batch, then synchronizes the WAL before
recovery. Signed history and key rows from earlier schemas are not readable or
replayed by this binary. See the [stopped signing boundary](../../../../ops/upgrades.md#signing-schema-4-boundary-next-rc).

### Historical schema-2-to-3 transition

Storage schema 3 was a mandatory stopped upgrade from schema 2. In that release, before recovery,
workers or listeners start, ValidateOrPersistConfig checks schema and identity,
then reads the committed legacy policy. One synchronous Pebble batch writes the
ClusterPolicy at its original key `0x13` without capabilities, writes the extracted
CapabilityState at `0x18`, and updates the schema anchor to 3.
WriteSession.Commit uses NoSync: after that atomic visibility change, startup
calls Store.SyncWAL and waits for its fsync before allowing recovery or serving.
No business history is scanned, rewritten or reconstructed. Values, revision,
inactive entries and active entries retain the same logical state at the same
applied index. An absent legacy policy becomes an explicitly empty pair.

Before batch commit the old rows and anchor remain authoritative; cancellation
leaves them unchanged. After commit only the split rows and schema-3 anchor
are visible, but durability is confirmed only after SyncWAL succeeds. A commit
or fsync failure aborts startup without rolling back visible state; reopen
resolves whether the complete old or complete new batch survived. Do not
attempt binary rollback after an uncertain migration outcome.
Restart is idempotent. A schema-3 store with a missing aggregate, invalid IDs,
or capabilities embedded in both records fails closed rather than deriving defaults from
flags. Identity overrides cannot bypass schema or committed policy checks.

During normal apply, WriteSet stages the control view and may advance private
FSM state before commit. The aggregate rows and applied progress share the
existing durable batch. Admission's committed view and membership gate are
published only after successful commit. A commit failure is fatal to serving;
there is no promise of in-memory rollback or permission to continue serving
the private prepared state.

Released orders and native SetClusterPolicy proposals without the new marker
retain their original replay semantics, including embedded capabilities. They
fold historical policy into the two rows without changing historical
business/audit bytes. New production writers emit SetClusterPolicy with
`configuration_only=true` and CapabilityActivation. The marker is a persisted
command discriminator, not an operator flag. No old writer may coexist with
them: an old decoder ignores the marker and cannot preserve detached capabilities.
Snapshot recovery assembles the same view as startup migration.

## Backups and rollback

Both aggregates survive in a complete Pebble checkpoint. New backup manifests
reference that checkpoint and contain no incremental exports or separate
control-state snapshot. Active state, configuration and its revision are
preserved when restoring a new checkpoint across clusters. Member support is
not exported as activation evidence: the target checks its own membership.
The source applied index is provenance, not the destination's Raft progress.

Released RC.4 incremental manifests may contain `clusterPolicy.data` as a
base64 protobuf string. Later RCs could write a versioned JSON envelope at
that field. The current manifest decoder recognizes both shapes to report an
unsupported artifact, but both restore entry points reject any separate
`clusterPolicy` field or export segment. This is the explicit RC backup artifact
exception in [the upgrade policy](../../../../ops/upgrades.md#release-requirement-from-v300-rc1),
not a migration. The target release must publish and verify a new complete
checkpoint before its object-store destination is a supported recovery point.
Publication uploads immutable objects before replacing the manifest; failure
retains the previously published backup, which may itself be unsupported by
the target restore path.

The schema upgrade closes binary rollback before capability activation: RC.4
cannot open schema 3. New Raft payloads independently close WAL rollback.
Restarting cannot roll back migration or committed capability activation.
Recover using the target binary and preserved volumes, or restore a separately
retained pre-upgrade backup with its matching binary, accepting loss of writes
after that backup. Never point an old binary at migrated volumes or new backups.

## Cost and integrity

Migration is O(number of capability entries) with one atomic batch and no
history scan. Each current read uses two aggregate lookups in one snapshot;
when capability state is absent, the schema anchor distinguishes a released
store from an incomplete migration. Each transition rewrites the bounded aggregate
pair; FSM apply adds no Pebble reads or cache coverage. Activation work is
bounded by capabilities and members and runs on the existing one-second tick.

This preserves the existing deployment trust boundary. Configuration quotas
are operational; capability state is deployment compatibility governance,
not accounting truth. It selects which marker admission writes into the
audited proposal. The marker, semantic validation and resulting business
effects remain audit-bound and checker-verified; the checker does not prove
the historical activation instant. Protect store and backup access
and manifest integrity. This explicit exception is not an exemption for ledger
schemas, permissions, enforcement modes or business values.

Proofs: TestControlStateSchemaTwoMigration,
TestControlStateIndependentRevisionsAndRecovery,
TestCapabilityActivationDirectCommitAndIndependentConfiguration,
TestCapabilityActivationDirectThroughRaftAfterDrain,
TestControlStateThroughRunAndRestart,
TestCapabilityActivationDirectIncrementalRestore, and
TestControlStateManifestRejectsLegacyDecoder.
