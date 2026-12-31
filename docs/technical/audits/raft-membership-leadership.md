# Raft membership and leadership evidence contract

The [manifest](raft-membership-leadership.json) defines a reusable audit of the
Ledger service-side consensus boundary. Its purpose is to establish whether the
current voter set is the only authority that can elect, certify reads, commit
normal changes, and transfer membership or leadership, and whether nodes expose
that authority only after the required local state has caught up. It adds no
product guarantee, runner, compatibility requirement, or authorization to run
the audit from this manifest change.

## Entry points and state model

For each hypothesis, identify the concrete entry point and carry these identities
through the complete transition:

- Raft node ID and persisted instance ID; every member must carry a valid 16-byte
  identity (bootstrap seed, joined member, removed incarnation, or fresh incarnation
  reusing an ordinal); identity-less phantom learners are no longer a reachable state;
- term, leader ID, entry index, committed index, locally applied/durable index,
  and the voter/learner `ConfState` that governs the operation;
- logical request identity, leader-local proposal/correlation identity, and Raft
  message identity. They are not interchangeable;
- discovered peer endpoint, outbound connection attempt, priority stream, and
  outstanding liveness probe identity and deadline;
- node status (`normal`, snapshotting, syncing/out-of-sync, stopped, or terminal)
  and the exact gate controlling proposal, ReadIndex, transfer, membership
  admission, and serving behavior; campaigning and voting depend on the Raft
  log alone and have no store gate;
- for snapshot catch-up, the snapshot term/index/ConfState, FSM snapshot horizon,
  spooled committed suffix, and main-store synchronization horizon.
- for controlled drain, the epoch, captured member IDs, marker index, cutoff
  index, local persisted index and release index on each member.

Supported entries include bootstrap and join, explicit learner add/promotion,
automatic promotion, normal removal, emergency force removal, leadership
election/transfer/loss, proposal and forwarding, ReadIndex, Raft stream
reconnection, retained-log catch-up, and snapshot send/install. A test helper or
admin-only RPC is evidence only if the production entry is reachable under its
documented preconditions.

The bootstrap scope includes `internal/bootstrap/module.go` for composition and
join/configuration helpers, `module_consensus.go` for node, membership,
transport, recovery and Raft service wiring, `module_api.go` for server policies
and service construction, `module_background.go` for leader-only reconciler
lifecycle registration, and `module_storage.go` for store/spool construction and
storage lifecycle wiring. Follow these paths as entry points to the same
consensus evidence chain, without extending this domain into generic storage or
worker-lifecycle audits.

## Proof and rejection standard

Every finding must establish all of the following from the audited SHA:

1. **Authority:** name the exact active voter configuration and term that should
   authorize the election, commit, ReadIndex, transfer, or ConfChange. For a
   force removal, state why normal quorum authorization is deliberately absent
   and list the operator-owned safety preconditions instead.
2. **Reachability:** trace the real caller, forwarding/admission checks, node
   status gates, Raft step/proposal path, transport path, and relevant callback
   or future. Show that the proposed interleaving survives existing term,
   pending-ConfChange, identity, synchronization, and cancellation guards.
3. **Ordering:** give a timeline using term and indexes. Distinguish proposal
   acceptance, quorum commit, ConfChange observation, local FSM preparation,
   durable apply, response delivery, and follower convergence. For snapshots or
   force removal, enumerate each durable write and the state left after failure.
4. **Violation:** identify the externally observable false success, conflicting
   committed history, stale authority, incorrect configuration, lost committed
   effect, unsafe rejoin, or sustained inability to recover after prerequisites
   return. A narrow timing window without a violated contract is not a finding.
5. **Falsification:** cite protections and tests that could disprove the claim,
   then provide a deterministic reproduction plan whose assertion uniquely
   identifies the alleged branch. Record attempt counts, exact indexes and
   final ConfState rather than relying on sleeps or role labels alone.

Reject a hypothesis when current quorum intersection or etcd/raft rules make the
state unreachable, a node-status/term/identity gate closes the path before an
external result, durable restart authority restores a valid configuration, or
the symptom is wholly caused by an adjacent domain and requires no consensus
correction. A missing test, comment, timeout, check, or transaction is not itself
a defect. An isolated former leader that still reports `leader` is not split
brain unless it can obtain a quorum-backed success or commit a conflicting
history. If authoritative intent is absent or conflicting, emit an audit
question rather than inventing a membership guarantee.

## Transition-specific evidence

### Capability evidence and policy activation

`internal/infra/capabilities/` owns capability decisions, bootstrap wiring lives
in `internal/bootstrap/module.go` and its named providers, and
`internal/application/admission/capability_activation_retry_test.go` covers
pre-submission retry ownership. RC.7 advertises no negotiable capability IDs.
The activation scenarios below describe the retained framework and its
requirements for future capabilities, not a way to activate retired RC rules.

Configuration and capability state use independent control payloads and rows.
The revision fences all flag-derived settings in ClusterPolicy. An activation
changes only CapabilityState. A field-10 policy control changes only
ClusterPolicy. Test an activation committed between configuration preparation
and apply: the resulting policy revision must not erase the activation.
RC.7 uses fresh volumes and does not replay earlier control formats.
Automatic discovery must check every voter and learner; final
serialized admission must recheck activation against current membership.
Activation uses one entry, without durable intermediate intent. Membership is
fenced through durable apply; active IDs then become membership requirements.
After leadership loss, admission and consensus-based membership changes wait
for the current-term no-op to apply before reevaluating current evidence.
Business proposals wait from readiness through activation, including
after drain release, but ordinary configuration controls continue. Retrying a
pre-submission activation barrier must release preparation guards, respect the
caller deadline, preserve one caller action count, and never replay a submitted
future. RC.7 starts with a fresh schema-5 store; active state survives
same-version replay, snapshot and checkpoint restore. Exercise an
uncommitted interrupted attempt, a committed activation with lost response,
reopen, and an incompatible membership change winning before final admission.
ForceRemoveNode is an emergency exception: it uses raw Raft leadership without
WaitLeaderReady. It shares the membership coordinator with activation and
serializes peer removal with final proposal admission. Previously admitted
proposals may commit after the removal. A consensus-based change waiting for quorum
or apply reserves ordinary membership without blocking the force path. Check
that an actual ConfChange in Ready keeps the reservation through local apply,
even if the caller cancels. An empty normal entry must let the operation retry
or exit on cancellation. Check that the original live caller succeeds after
quorum recovery and that leadership loss ends the old leader's ownership
without discarding a retained log entry. A capability activation or drain is preemptible only until it submits
its entry: its barrier and drain preflight waits must not block the force path,
and a submitted activation keeps its fence for ordinary changes until it
applies. Force removal may pass the submitted activation while preserving that
fence. A drain
releases the lock once its marker is queued; check that the queued or applied
marker still rejects every consensus-based membership change, and that a
force removal during the marker's consensus wait fails the old all-member
certificate instead of satisfying it. A force path
whose own request has ended must not preempt anything. An ordinary, automatic,
or inherited ConfChange in the journal can commit as soon as the removal
shrinks the voter set. Check that the force path refuses a target
that any unapplied entry would add or promote, scanning committed but
unapplied entries, every term, and entries not yet in the WAL. Check that it
never refuses forever: a pending refresh of a voter the quorum depends on must
not block recovery, and the documented order, including the operator's deferred
retry, must still restore a quorum. Check that the scan holds the Raft loop for a
bounded time per pass, and that a late refresh replayed at startup cannot wire a
removed node back after the boot-time reconcile.
Removal of an absent node must succeed only when no unapplied entry would add
it; check that neither path reports a node removed while its learner addition
is pending, and that the operator relies on that result only for servers that
verify it.
Trace the live tracker transition and the synchronized WAL membership record
that includes the reduced configuration, routes and exact-incarnation fence.
Inject failures before and after the sync and require terminal rejection of
commands and proposals in both cases. Restart and compare the old and fresh
identities at the reused ordinal. Install an older business checkpoint and
confirm it cannot restore either the peer or its admission eligibility.
Check that a preempted ConfChange committing later, against the reduced
configuration, still passes its idempotency and identity checks.
Self routing refreshes on restart or snapshot install must not add positive
support evidence. Require the leader's own ConfChange refresh before automatic
activation, including single-member recovery and transient refresh failures.

For bootstrap join, restart refresh, promotion, and membership changes, record
the member's `(node_id, instance_id)`, advertised capability IDs, committed
membership row, and the policy revision and active capabilities on every
replica. A restarted member must refresh its committed evidence using peers
recovered from membership even when no `--join` flag is present. Verify that
transient `Unavailable` and `DeadlineExceeded` responses preserve committed
evidence during retry, and that a successful refresh converges the
membership row. RC.7 business admission emits none of the retired
capability IDs.
In `tests/e2e/cluster/join_oidc_network_restart_test.go`, fail OIDC discovery
after the initial WAL ConfState snapshot, then restart the same member using
its existing WAL and Pebble directories. Require an HTTP liveness response
and a fresh high-priority Raft stream accepted by the leader from the
restarted member. Verify that the process stays alive without missing peer
routes during observation.
Before activating a capability, require support by the local binary and
committed evidence from every member; after activation, reject announcements
and proposals that lack the required evidence. A restored leader's missing self evidence
is activation-pending until its own refresh commits; another member's gap
remains unsupported. Exercise capability activation, a later configuration
revision, and membership `ConfChange` in adjacent FSM batches. Compare the
independent capability state, configuration policy, membership, `ConfState`,
and admission decision on every replica. This records the foundation for
future activations on the RC.7 storage epoch.

### Normal membership changes

Tear the combined WAL record that commits a removal and prove reopen retains
the previous commit, configuration and retirement history. With the full
record durable, stop before the live tracker sees the change and recover
the correct configuration, routes and exact-incarnation tombstone before
admission, regardless of FSM progress. Check rotation, compaction that purges
the original change, replacement by a snapshot with a committed suffix, and
failure when the retained suffix ends before the durable commit.

Recover the membership cursor from the WAL snapshot record.
Verify that a local WAL removal supersedes earlier membership at the same
index and that a newer committed record includes the forced removal. Tear
the local WAL record and verify that the previous voter set and HardState
survive. Check that ordinary membership publication waits for a covering snapshot and
that snapshot installation makes routes available before checkpoint download.
Verify that WAL recovery recreates the snapshot routes and excludes an uncommitted address refresh. Check that the forced snapshot send
fence survives a later ordinary membership commit and a restart.
Check that rotation carries the local record, that a covering snapshot
survives purging the original segment, and that generation replacement retains
local retirement fences even if the donor snapshot never saw them. The
replacement cancels a pending forced retirement only when the installed
configuration and committed suffix restore that exact incarnation. Verify
the resulting fence in memory, after restart, and in a forwarded snapshot.
A proposed snapshot ahead of durable commit
must preserve the local removal. A snapshot sent to peers must
cover its ConfState at its own index. For a node that needs checkpoint
synchronization, prove its serving RawNode redelivers the retained FSM suffix
without applying the same configuration twice, and that retained committed
routes are usable before downloading the checkpoint.

Prove which `ConfChangeV2` was admitted and which configuration commits it.
Inspect serialization against a pending ConfChange, learner/voter role checks,
`ConfChangeContext`, proposal correlation, membership-row mutation, observer
updates, the committed-index wait, and response/error mapping. Concurrent
operations against the same node must be distinguished by proposal identity and
expected change type; a late commit must not satisfy a replacement waiter.
Within one logical operation, retries must retain the same waiter. Delay the
check of the live tracker against the durable ConfState after consuming the
correlated waiter. Require the reservation to remain held for the original
committed index and require durable local FSM application before success.
Cancellation must release the caller without releasing the reservation,
resolving a different operation, or reporting premature success.

For removal, every member carries a mandatory 16-byte instance_id (enforced at every admission, persistence, and promotion boundary). The replicated tombstone guarantee applies to every removal; identity-less phantom learners are no longer a supported member state. Distinguish a removal with a normal committed ConfChange from a force removal, which bypasses Raft consensus and relies on operator preconditions instead of quorum safety.
Prove rejoin and promotion behavior through every production entry rather than
assuming that one admission check covers direct add, auto-promotion, discovery,
or leadership change.

For retained-log catch-up, feed a real follower RawNode committed remove(A),
add(B), remove(B) at one ordinal in a single Ready; also delay cleanup across
separate Readies and compare with durable apply between cycles. Every removal
must remain an independent node/index event with immutable identity. Verify all
removed identities stay protected until their own durable index and tuple
tombstone, fresh identities remain eligible, and exact duplicates reuse events
while same-index contradictory identities fail. Cancel foreground waits, delay
old cleanup across newer events or replacement pointers, and recover the same
history through WAL replay. Require both tombstones and final ConfState parity.
Missing tombstones/read failures must retain protection. Check the lookup cost
partition and benchmark growing per-ordinal history separately from unrelated
nodes; no set lock may span apply, store reads or proposal waits.

For forced-removal confirmation, prove the wakeup after the local WAL write
and release of emergency admission. Prove that a readiness wakeup waits for
the admission gate to open and cannot bypass quorum, term, and target-absence
checks. If a wakeup cannot make progress, require periodic reconciliation to
retry from the same durable pending record.

For maintenance snapshots, append and synchronize the WAL snapshot record
before publishing the snapshot in memory or allowing compaction. A failure
before the write can be retried if the WAL is intact. Model an append or sync
error after the record reaches disk. Require the previous snapshot to remain
in memory, subsequent mutations (including forced removal) to fail before
persistence, and the node to stop. After reopening, verify startup selects
the durable snapshot and a retried forced removal survives another restart.
Separately, compaction must remain behind the minimum of the durable FSM cursor
and the Raft apply-ack cursor, preserving the unapplied interval for election
scans until `MsgStorageApplyResp` advances that frontier.

### Leadership and quorum transitions

Use committed/applied indexes, not callback order or the locally reported Raft
role, as the oracle. On acquisition, prove the drain/barrier that precedes
leader-only admission, membership maintenance and ReadIndex ownership. On loss,
classify each pending operation by its actual boundary: rejected before Raft
acceptance, accepted but not known committed, committed but not durably applied
locally, durably applied with lost response, or completed.

For each voter-set change, establish the old, new, or joint quorum used by
election, commit, ReadIndex, and transfer. A partition experiment must record
which voters acknowledged the relevant term/index. Availability loss on a
minority side is expected CP behavior; success without the required majority is
the violation.

### Controlled drain membership fence

Trace drain-status preflight on every current member, the membership operation
lock, the Raft fence for already accepted changes, marker enqueue and apply,
and a concurrent add, promotion or normal removal. A failed drain-status RPC
or an unexpected node ID must stop preflight before enqueue. The
preflight checks reachability and node identity. After preflight, a loss and regain of leadership must reject the old-term marker
before Raft append, even if the new leader changed membership in between.
The same term fence applies to a release preflight. After
enqueue, a timed-out caller cannot lift the pending membership fence until
the marker applies or Raft definitively drops it. The first applied marker
fixes the captured set and cutoff; retries with its epoch cannot move them,
and an already released epoch cannot be reused.

Require the operator's `Drained` certificate to match current membership and
each captured member's locally persisted cutoff. Leader `Match` is insufficient
to prove follower Pebble durability. A lost or replaced member prevents the
all-member certificate; emergency force removal can change the set and must
not silently satisfy the old certificate. Repeat with leader transfer, member
restart, retained-log catch-up and snapshot catch-up. The operator audit owns
phase persistence and retry decisions, and the persistence audit owns local
drain-state reconstruction and the cross-cluster restore discard rule.

### Force removal

Force removal is not a quorum-safe alternative to normal removal. Verify its
documented preconditions and the exact sequence:

1. leader-local live `ApplyConfChange`;
2. synchronized local WAL membership record for the reduced `ConfState`, routes,
   and exact-incarnation retirement, with no HardState or new Raft index;
3. unwire the local peer;
4. once a quorum read completes, recheck the term and target absence under
   membership admission, then propose a confirming `ConfChangeRemoveNode`;
5. persist the confirming commit with the retirement fence on each replica.
   A later covering snapshot also carries the retirement history.

Verify that the pending confirmation survives restart, stale snapshot metadata
cannot reopen a confirmed retirement, and admission waits before reusing an
absent ID. A configured replacement must never be targeted by the
reconciler. Observe a survivor receiving the confirming entry with its
snapshot index unchanged, then verify its configuration and retirement fence
from the WAL after restart.

At each injectable failure, compare the live tracker, WAL configuration, routes,
retirement history, queued command results, terminal state and restart result.
A successful restart recovers either the complete previous state or the complete
new state. A persistence error after the irreversible transition stops the node.

### Transport, forwarding, and ReadIndex

Initial registration and replacement are distinct recovery triggers. Hold a
fresh learner's Raft listener closed through production join preflight with
optional TLS. Record the term, committed addition index, durable learner
membership and valid persisted instance identity. A failed first probe must
retain the committed endpoint and a live retry owner without downgrading a
network error to plaintext. After listener startup, require autonomous
replication, catch-up and automatic promotion without voter restart, another
registration or another membership refresh. Verify pending retries terminate
on removal and shutdown and cannot create a peer after shutdown. The lifecycle
regression is `internal/bootstrap/join_transport_recovery_test.go`; independent
pool and actual-stream delivery tests preserve the first-registration trigger
separately from existing endpoint-replacement and monitor-fencing coverage.

An interrupted cluster command on a stopped Raft run must surface as retryable
gRPC `Unavailable`, including a wrapped `raft.ErrStopped`. Verify the shared
unary/streaming conversion without classifying unrelated failures as transient;
those failures retain their sanitized error behavior.

Separate Raft message redelivery from logical request retry. etcd/raft may safely
receive duplicate or delayed protocol messages; that fact does not make an API
mutation idempotent. Trace stream authentication, peer/connection replacement,
term checks, unreachable reporting, proposal identity, forwarding metadata, and
the response path before claiming duplication or false acknowledgement.

For bounded transport batches, drive a lagging follower so one Ready yields
enough messages to cross the shared 64 MiB gRPC limit. Measure the serialized
protobuf size of each peer/priority request, and verify ordered delivery and
queue backpressure across flushes. Inject a failed send after an earlier flush
succeeds; record which requests were sent, which responses remain pending,
when the peer is reported unreachable, and what the connection retry drains.
Keep a healthy multi-flush Ready active beyond the liveness timeout and prove
that due probes run between flushes without a false watchdog disconnect.
Reconnect and require progress without a false acknowledgement or lost
message. Exercise one Raft message too large to fit in a request by itself;
it must be reported unreachable. The existing
`internal/infra/node/transport_batch_limit_test.go` regression checks the
serialized size and delivery order; the failure and reconnect oracles require
separate evidence.

For silent transport failure, record the old connection's last successful probe,
the next scheduled probe, its matching response or deadline, any blocked send,
the attempt cancellation, and the subsequent dial target. A one-way TCP
blackhole may leave the socket and gRPC stream open; the recovery claim requires
an observed replacement connection to the current endpoint and delivery of a
Raft message, not only a closed socket or a fired timer. Check that probing
still runs while priority queues stay nonempty and that a valid delayed pong
renews the deadline. Stale, duplicate, or mismatched pongs must not do so.
Only the high-priority stream carries these probes: its pong establishes that
stream's liveness, not independent progress on medium or low streams. The
regression in `internal/infra/node/transport_blackhole_test.go` exercises the
blackhole, redial, and message delivery path; its sustained-traffic and
delayed-pong cases guard against false recovery decisions. A full voter-quorum
recovery claim still needs a cluster-level partition and commit check.

For quorum-certified reads, this domain owns leader/quorum certification and the
wait until the returned index is locally applied. The read-projection audit owns
whether every projection and query surface correctly represents that certified
horizon. A forwarded fallback must not become an unbarriered local read merely
because leadership changed during resolution; explicit stale mode remains the
only expected bypass.

Use `TestOrchestrateReadIndexScheduling` to distinguish dispatch from
certification. An idle leader emits the quorum heartbeat immediately and an
idle follower emits the forwarded request immediately. A ReadIndex command
queued before the loop starts also dispatches through the middle select.

ReadIndex evidence must also track the complete request context across caller
process incarnations. Retain an outstanding leader-side read at `C`, reconstruct
the follower from retained storage with unchanged member identity, leader and
term, then commit a distinguishable write `D > C` through the other voters
while the restarted follower remains below `D`. Deliver the delayed heartbeat
confirmation and resulting old response: Raft may accept it in the unchanged
term, but production waiter resolution must reject it for the new invocation.
A fresh certificate must cover `D`, and serving must await local application of
that horizon. `internal/infra/node/read_index_restart_test.go` owns this
regression. Verify that legacy eight-byte and new UUID contexts are echoed
unchanged by the pinned Raft implementation; only upgraded callers gain the
restart protection, with no persisted-state or service-revision migration.

A committed `ConfChangeUpdateNode` publishes the route in the WAL before
`finishReady` updates the membership cache, Raft transport, and service pool.
A restart recovers the committed route from the WAL regardless of business FSM
progress. Prove that the next Raft dial uses the committed endpoint while the
existing peer identity, role, send loop, and queues remain intact.
A transient optional-TLS probe failure during endpoint refresh must preserve
the committed target address as the retry owner for the existing send loop and must
not strand the peer in a state where no active retry exists until the next leader restart.

### Snapshot installation and catch-up

Prove compatibility and order across Raft snapshot metadata/`ConfState`, WAL
installation, FSM replacement, spool replay, business-store synchronization,
status transition, and serving gates. Exercise interruption before and after
each durable boundary and preserve entries committed after the snapshot through
the retained log or spool. A receiver must reject transfer and fail or forward
quorum-dependent work until its applied and durable horizons meet the
documented requirement. It keeps voting and campaigning on its log: when the
voters holding the newest log are the resynchronizing ones, no other candidate
can win, so an out-of-sync voter may lead on its log while every
store-dependent path stays gated (admission, ReadIndex, event sinks and
mirrors, membership changes) until its checkpoint sync and spool replay
finish, and it must never fetch that checkpoint from itself. The regression is
`tests/e2e/cluster/out_of_sync_election_test.go`: the two newest-log voters
restart out of sync, elect among themselves, resynchronize from a peer, and
run a sink created inside the checkpoint. `TestSyncDonor`,
`TestAddLearnerWaitsForLeaderReady`, `TestCheckAndPromoteLearnersWaitsForLeaderReady`,
and `TestManagerLeadership` pin the donor rotation and the gates.

Permanent donor loss is an independent recovery trigger. In
`tests/e2e/cluster/checkpoint_donor_loss_test.go`, hold the recovering voter's
real `PrepareSnapshot`, keep another checkpointable voter alive, and stop the
original donor without restarting it. Prevent the healthy voter from initiating
an election so the syncing voter must win, verify its store-dependent reads
remain gated, then release preparation and require recovery plus a new
acknowledged write. Compare literal balances on both surviving stores, including
business data committed while synchronization was held. This proves survival of
that committed suffix, but does not distinguish whether the later donor
checkpoint contains it or spool replay supplies it; retain the existing
out-of-sync restart regression separately.

`internal/application/ctrl/snapshot_fetcher_donor_loss_test.go` isolates donor
loss during preparation and after partial file bytes reach the real staging
file. The RPC boundary is mocked, while the session, file verification and
filesystem machinery execute normally. Require exact RPC attempts and distinct
session identities, cleanup of the failed temporary file even when closing the
dead donor's session fails, and removal of completed files from the abandoned
session before the surviving donor starts. The winning session must produce
literal final bytes and progress counters without accumulating abandoned data.
These tests establish recovery after an explicit transport failure; they do not
establish a recovery latency bound or detect an indefinitely stalled stream.

After real snapshot catch-up, `tests/e2e/cluster/raft_test.go` restarts the
recovered voter again and verifies retained business state through a
linearizable read. Accept a healthy `Follower` or `Leader` with a known leader:
a restarted voter may win an election, so a follower-only role assertion is not
a valid recovery oracle.

This domain owns the consensus-side selection, transfer, installation order and
authority gates. General checkpoint/restore content correctness belongs to
`persistence-restore-replay`; filesystem containment belongs to
`filesystem-confinement-contracts`.

## Antithesis witness and convergence evidence

The workload's operational sentinels capture the complete acknowledged
transaction and compare it after restart, scaling, configuration changes,
quorum recovery and leadership transfer. These witnesses have private ledgers
excluded from generic mutation. An ambiguous write is not an acknowledged
witness; a transient read does not prove survival. Transfer coverage requires
a fresh acknowledged business write as well as the transfer response.

`eventually_cross_node_identity` requires every current member, including
learners, to reach an exact durable horizon before comparing complete account
listings and audit identity. Treat inaccessible current members as incomplete
recovery evidence, not as replicas that can be excluded. Compare presence as
well as contents; require successful stream completion and valid pagination.
Read attribution depends on direct per-node addresses matching advertised
membership, not a load-balanced service. The routed `GetClusterState` identity
check validates the status response; it does not independently authenticate the
endpoint of a stale read.
Publish divergence only after final per-node/global/membership fences qualify
the observation, retrying changed horizons. Keep qualification failures separate
from actual unequal data. A one-member observation cannot prove replica
agreement. This oracle does not compare uncommitted Raft suffixes or establish
that every snapshot-install path was exercised.

The local SDK sensitivity fixtures prove that these observations detect their
target failures. They do not substitute for a remote campaign report or a
quorum-backed distributed transition. See the
[harness evidence contract](../../../tests/antithesis/README.md#raft-and-sentinel-evidence).

## Ownership and deduplication

One finding represents one root cause and required correction, even when it
appears during several terms, membership operations, or transport failures. Use
stable IDs `raft-membership-leadership/<root-cause-name>` without line numbers,
run IDs, severity, or a changing symptom count. Compare by mechanism and fix,
not title alone.

| Adjacent domain | Boundary |
| --- | --- |
| `fsm-determinism-cache-coverage` | Owns pure deterministic application, preload/coverage gates, cache-generation convergence, forbidden hot-path storage reads, impossible-state handling, and accepted-order immutability. This domain retains the consensus ordering, leadership barrier, ConfChange effect, and snapshot-install gate that supply FSM inputs. |
| `concurrency-lifecycle-shutdown` | Owns goroutine/task ownership, cancellation, shutdown joins, channel/lock safety, and deep leadership-generation lifecycle inside events, mirror, and backup workers. This domain retains whether the immediate leadership transition publishes or fences consensus/routing/membership authority in the right order. |
| `read-consistency-projections` | Owns projection/query correctness after a fixed applied-index horizon. This domain owns the ReadIndex leader/quorum certificate and wait to that horizon. |
| `persistence-restore-replay` | Owns snapshot/checkpoint/backup content durability and replay equivalence. This domain owns Raft snapshot selection/transport/installation, ConfState compatibility, committed-suffix preservation, and non-serving gates during catch-up. |
| `idempotency-retries-partial-failures` | Owns public logical retry identity and duplicate business effects after ambiguous outcomes. This domain owns proposal/ConfChange correlation and whether leadership/forwarding/transport returns a truthful consensus outcome. |
| `authentication-authorization-boundaries` | Owns caller permission and credential policy. This domain owns peer identity binding and Raft transport/join trust only where it can change consensus authority. |
| `operator-reconciliation-durability` | Owns Kubernetes replica/PVC/control-plane ordering and membership postcondition orchestration. This domain owns the service-side membership algorithm and Raft result. |
| `process-boundary-recovery` | Owns real process death/re-exec and generic durable reopen. This domain owns reconstructed Raft term/log/ConfState authority when that restart proves a consensus transition. |
| `test-reachability-enforcement` | Owns whether tests and model scenarios are collected and enforced. A missing test here supports a concrete consensus finding but is not a standalone coverage finding. |

Follow calls outside manifest globs only when necessary to prove or falsify a
consensus path. If the required correction lies wholly in an adjacent domain,
record the inspected boundary or residual risk instead of issuing a duplicate.

## Severity and residual risk

Use the native P0-P3 scale. P0-P2 require a concrete reachable transition and
observable impact. A demonstrated ability for disjoint configurations to commit
conflicting histories, or a force-removal persistence error that continues
serving an unpersisted reduced quorum, can justify P0/P1 depending on supported
preconditions and impact. Bounded membership unavailability, a false committed
outcome, or a stale-authority window with a real consumer may justify P1/P2.
Timing sensitivity alone does not raise severity.

List every invariant and major entry class actually inspected. Record model,
race, e2e, partition, crash-injection, multi-process, or external-environment
boundaries not exercised as residual risk. Green tests do not prove an invariant,
and optional dynamic checks do not authorize tracked edits or external mutation
during the read-only audit.

## Execution boundary

Review and merge this manifest change before an audit campaign. A later trusted
outer workflow may run:

```bash
bash scripts/ai-audit raft-membership-leadership
bash scripts/ai-audit-challenge <audit-result.json>
```

Both passes require the same exact clean `HEAD`; the providers remain read-only.
Do not launch either command while reviewing this manifest PR. Jira preview or
publication is a separate explicitly authorized action.

## Received snapshot Ready suffix evidence

For a Ready containing both a snapshot and subsequent entries, skip the
ordinary append to the old WAL. Verify that installation prepares and syncs a
candidate WAL with the complete snapshot record, current HardState, and only the same
Ready suffix, and publishes that WAL before storage acknowledgement. The
suffix must remain visible through `LastIndex`, `Term`, and `Entries` and after
reopening the WAL. Identify the residual in-memory snapshot/cache and durable
WAL prefix at each preparation or directory-switch failure. The focused
regression is `process_ready_snapshot_test.go` under `internal/infra/node/`.
Ready persistence does not call `Append`; installation writes the suffix
only to the candidate WAL. Even a snapshot-only Ready builds and syncs a
candidate WAL. Replacement work depends on the snapshot and Ready suffix,
not on the retained log length.

## Sent snapshot liveness evidence

etcd/raft pauses every append to a peer whose Progress is in `StateSnapshot`.
It leaves that state only when the leader calls `ReportSnapshot` for the peer
or when an acknowledgement leaves `Match+1 >= firstIndex` on the leader.
Prove that every outbound `MsgSnap` is reported from the orchestrate goroutine
(`snapshotRecipients` in `sendReadyMessages`, then `finishReady`), and that a
lost snapshot or a late acknowledgement after leader compaction leads to
renewed probing or a fresh snapshot rather than a stalled peer. The focused
regression is `leader_snapshot_report_test.go` under `internal/infra/node/`;
the cluster-level triggers are the out-of-sync election and lost-follower
specs under `tests/e2e/cluster/`.

## Proposal payload cutover

The RC.7 proposal codec uses `batch` (9), `set_cluster_policy` (10),
and `capability_activation` (11). Verify same-version restart from a
non-empty RC.7 WAL and snapshot catch-up. Compare final state and exact
business audit bytes and hashes with uninterrupted application of the same
RC.7 entries. Native policy controls update operational state and emit
neither audit entries nor business logs. Preserve coverage, technical-only
HLC semantics, and checkpoint boundaries. Publish a second complete
checkpoint after a policy-only change and verify that restore recovers the
changed policy. Current policy and operational quotas remain outside
business checker scope.

For RC.6 to RC.7, exercise the Operator upgrade guard with a populated
source WAL and data PVCs. Verify that an in-place image update is rejected
before any source Pod or PVC is replaced. Then suspend RC.6, wait for
all source Pods to stop, and verify that a separate RC.7 cluster starts
and accepts writes on fresh WAL and data PVCs. The validation boundary is
the [Operator cutover procedure](../../ops/upgrades.md#rc7-operator-cutover-procedure).
Reopening an RC.1–RC.6 WAL under RC.7 or mixing voters across the epoch
boundary is outside the supported procedure.
See [proposal payloads](../architecture/subsystems/consensus/proposal-payloads.md).
