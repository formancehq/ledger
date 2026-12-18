# Removed-Member Registry

## Introduction

The removed-member registry prevents a removed process from silently rejoining
under the same `(nodeID, instanceID)` identity. Without this guard, a still-live
Pod could re-register and be auto-promoted before scale-down removed it. A fresh
replacement has a new instance ID and can join without clearing the old
identity's tombstone.

## Design Goals

- Every configured member — bootstrap seed, discovered voter, administratively added learner, or joining learner — has a durable `instanceID`. A member removed via `ConfChangeRemoveNode` (consensus or force) never rejoins under the same identity.
- A **new** pod at the same ordinal (e.g. after scale-down then scale-up) rejoins normally without operator intervention.
- The guarantee is authoritative on the leader side — it does not rely on the removed peer behaving correctly (which is precisely the trust we are revoking).
- The check is deterministic across leader changes (any elected leader enforces the same registry).
- No new coupling from the ledger to Kubernetes — the operator does not need to inform the leader of intent beyond the existing `remove-node` call.
- `instance_id` is **mandatory** on every membership-creation and discovery path: `JoinAsLearner`, administrative `AddLearner`, `PeerInfo`, the ConfChange registration payload, and the persisted peer row. This format change preceded `v3.0.0-rc.1`; later changes must provide a supported migration from the preceding release.

## Non-Goals

- Not a general access-control mechanism. The registry only tracks members removed via the normal removal paths; it is not a policy engine for who may join.
- Not a fix for the operator scale-down deadlock (companion issue, tracked separately). This document is scoped to the auto-promote loop.

## Core Mechanism

### Peer Identity

A member's identity is extended from `nodeID uint64` to the tuple `(nodeID, instanceID)`:

- **`nodeID`** — the operator uses `pod-ordinal + 1`; other deployments configure a nonzero uint64. This stays ergonomic for `ledgerctl`, logs, and dashboards.
- **`instanceID`** — a 16-byte random UUID **generated once at the very first boot** of a node and persisted alongside the WAL. It is stable across restarts of the same pod (same WAL, same PVC) and different across pods that have been reprovisioned (fresh WAL, fresh PVC).

The `instanceID` discriminates the removed-process versus replacement distinction:

| Scenario | Same `nodeID`? | Same `instanceID`? | Should rejoin? |
|---|---|---|---|
| Removed pod still alive, tries to reconnect | Yes | Yes | **No** |
| Fresh pod at reused ordinal after scale-up | Yes | No | **Yes** |
| Fresh pod after PVC reprovision (chaos, GitOps drift) | Yes | No | Yes (surfaces the WAL-loss to the operator via [EN-1436](https://formance-team.atlassian.net/browse/EN-1436)'s fail-fast path — orthogonal to this design) |

### The Registry

The FSM keeps a replicated `RemovedMembers` set under `ZoneClusterPersistent`.
Entries survive ordinary restarts and in-cluster snapshots, but are removed on
cross-cluster restore with the source membership. Entries are of shape:

```
RemovedMemberEntry {
    NodeID       uint64
    InstanceID   [16]byte
    RemovedAt    uint64    // wall-clock microseconds since epoch — audit trail only; force path only, consensus path leaves it 0
    Reason       string    // "consensus" | "force"
}
```

The set is keyed by `(NodeID, InstanceID)`. Reads are done at `JoinAsLearner` admission and at `checkAndPromoteLearners`; writes happen atomically with the `ConfChangeRemoveNode` that produces them (see below).

### Propagation Path

Two paths lead to a `RemovedMembers` entry, with different atomicity mechanisms.

#### Storage layout reminder

Ledger has two independent durable stores. This design must not conflate them:

- **WAL** (`internal/storage/wal/`) — Raft's write-ahead log. Persists log entries, snapshots, HardState, ConfState. Its transactions do not span into Pebble.
- **Pebble** (`internal/storage/dal/`) — the FSM state store. All `Registry.*` KeyStores live here, including `RemovedMembers`. So does the per-peer row that `membership.Register` / `membership.Unregister` maintains.

Cross-store atomicity is impossible. Today's `ForceRemoveNode` already reasons about a crash window between WAL and Pebble (see the block comment at `node.go:2229`, established by EN-1413). This design extends that reasoning to also cover the blacklist write.

`internal/infra/membership/` owns both the peer row and the `RemovedMembers` entry — they share the same per-peer lifecycle (the blacklist entry is effectively the tombstone of the peer row) and it is natural for a single package to manage both mutations in a single Pebble batch.

#### Consensus path (normal `RemoveNode`)

The `ConfChangeV2` carries an opaque `Context` field. We reuse the existing `membership.ConfChangeContext` JSON struct (the one AddLearner already uses to carry `RaftAddress` / `ServiceAddress`) and populate its `InstanceID` field for RemoveNode. Synchronous ConfChange operations also carry a leader-local `ProposalID` used only to correlate the committed entry with its exact waiter:

```go
// internal/infra/membership/confchange.go
type ConfChangeContext struct {
    RaftAddress    string
    ServiceAddress string
    InstanceID     []byte // 16 bytes on RemoveNode; also populated on Add/AddLearner
    ProposalID     string // UUID correlation only; ignored by deterministic FSM mutations
}
```

The leader reads the peer's `instanceID` from its Membership state before proposing (leader-only path, not FSM hot path — no preload constraint). A missing or malformed identity is an invariant failure and the proposal is rejected before Raft is mutated. The proposal is then replicated normally.

Every node applies the same log entry through the FSM apply path. The apply
batch deletes the persisted peer row and writes
`RemovedMembers[nodeID, instanceID]` to Pebble via `membership` inside a single
`dal.WriteSession`. Both persisted mutations belong to the same Pebble
transaction, so they are atomic. Cross-node convergence is guaranteed by [invariant #2](../../../../../CLAUDE.md#invariants) (FSM determinism): same input log entry on every node → same `RemovedMembers` on every node.

Raft commit observation and durable FSM application are separate stages. The
WAL synchronizes the membership change and the `HardState` that commits it.
Startup reconstructs `ConfState` from that durable log and its snapshot or force
checkpoint. Before
submitting a Ready to the asynchronous applier, `finishReady` applies each
configuration change to RawNode. For a removal it installs admission protection
before removing the cached peer. For a registration it publishes the new peer
to the cache and transport. It verifies the durable configuration at its
coverage index, resolves correlated futures, and submits the committed entries. The FSM deletes the persisted peer row and writes the identity's
tombstone in one Pebble batch; its durable applied index is published only after
commit. A crash before that batch leaves committed WAL entries to replay, even
if the in-memory peer or Raft configuration already changed. Startup replay and
membership rehydration recover the committed result. RawNode mutation is not
part of the Pebble transaction.

On the leader serving `RemoveNode`, `ProposalID` — together with the expected node ID and ConfChange type — selects the exact pending future, which then carries the committed Raft entry index. A canceled proposal that commits late cannot resolve a newer operation for the same node. Every removal waits on `Machine.WaitForApplied(index)` rather than polling Pebble against a fixed wall-clock deadline. If the caller stops waiting after commit but before durable apply, Ledger returns `UNAVAILABLE` with `ErrorInfo.reason=RAFT_NODE_REMOVAL_COMMITTED` and the `nodeId` / `committedIndex` metadata. Observing the committed ConfChange installs a node-local admission barrier for `(nodeID, instanceID)` before the caller's future can be resolved or discarded. A node-lifecycle-bound background waiter starts from that commit observation, waits for apply, verifies the same durable tombstone invariant as the foreground path, and only then clears that exact barrier; the replicated tombstone remains authoritative across restarts. Protection therefore does not depend on the RPC winning its cancellation race, while cancellation cannot leave a permanent node-local block after a valid tombstone apply.

#### Historical replay and pending removal events

A lagging follower must accept a committed remove/add/remove history for one
node number even when the add carries a fresh identity and all three entries
arrive in one Ready. Commit observation precedes submission of that entire
Ready, so waiting for the first removal to apply inside this loop would prevent
the batch from reaching the FSM.

Pending admission protection is indexed by `(nodeID, committedIndex)`, with an
immutable copy of the removed identity in each event. Exact duplicate
observations reuse the event; different identities at the same node/index are
an invariant failure. Different committed indexes coexist, including repeated
identity bytes. Admission checks every outstanding event for the requested
node and rejects matching identities; a fresh identity is not blocked by an
older incarnation's pending removal. Durable tuple tombstones continue to
enforce rejection after pending protection is cleared.

Foreground and background cleanup first wait for the event's durable applied
index, then verify its matching tuple tombstone. Missing tombstones or read
errors retain protection. Deletion requires both the committed index and the
original event pointer, so delayed cleanup cannot remove another event or a
replacement pointer. Caller cancellation leaves the lifecycle-bound background
waiter responsible for cleanup. A terminated node discards these local guards;
restart replays its committed WAL and rehydrates durable membership before
serving. No persisted representation, committed FSM effect, wire contract,
protocol revision, or upgrade migration changes with this bookkeeping.

The set lock protects only in-memory lookup/insertion/deletion and is released
before FSM waits, store reads, or proposal waits. Insertion and deletion have
expected O(1) cost; admission lookup is O(k), where k is the outstanding removal
history of that ordinal, and does not scan other nodes. Memory and existing
background waiters grow with total outstanding removals. The trigger is observed
committed removal, not ordinary reads or proposals; there is no proposal/WAL
amplification. Apply lag can retain an unbounded history until apply reaches
each event and its tombstone verification succeeds. The background waiter
verifies only once and exits on a missing tombstone or read error; later apply
progress alone does not retry verification or release that event. After a
verification failure, cleanup requires successful verification of the same
event by a foreground waiter that is still active, or a node restart. No
TTL/eviction is safe.
Operationally sustained lag or verification failure requires investigation;
large retained histories are a trigger to reassess cleanup scheduling and
resource limits without weakening identity protection. The deterministic
partition test and `BenchmarkPendingRemovalAdmission` cover one, 64, and 1,024
events per ordinal with zero or 4,096 unrelated pending ordinals. Representative
Darwin arm64 measurements were 27–30 ns, 338–345 ns, and 5.7–5.9 us respectively,
with no allocations per lookup; these are cost-shape evidence, not latency
limits for other hardware or concurrent workloads.

#### Force path (`ForceRemoveNode`)

Emergency admission changes the local Raft tracker before replicas can
agree on a new configuration. A separate reconciliation step replicates the
removal once the reduced configuration can confirm a quorum.

1. Validate the required member identity and write and sync a `ZoneClusterPersistent` force-removal intent with its `(nodeID, instanceID, removedAt)`, then call `rawNode.ApplyConfChange(cc)` — irreversible live tracker mutation; returns the new `ConfState`.
2. `wal.UpdateSnapshotConfState(cs)` writes the local membership checkpoint before the Pebble cleanup batch and preserves the membership index.
3. `membership.CompleteForceRemove(nodeID, instanceID, removedAt)` commits and synchronizes a Pebble batch atomic between:
   - Delete of the peer row.
   - Put of `RemovedMembers[nodeID, instanceID]`.
   - Put of the pending replication key for the same identity.
   - Delete of the force-removal intent.

The batch's `CommitSync` is the durability boundary for the peer deletion, tombstone, and intent deletion. A sync failure is terminal; startup repairs any remaining intent. There is no separate Pebble WAL barrier after the batch.

The `instanceID` is read and validated from the peer's Membership row before `rawNode.ApplyConfChange`, so an invalid identity cannot leave RawNode mutated without its tombstone. No explicit parameter needs to travel on the remove RPC. The membership read uses the in-memory cache populated at boot from Pebble and is outside the FSM hot path, so invariants #3/#6/#9 do not apply.

The file-scoped `forbidigo` exceptions for the membership peer-store lifecycle
are justified as *"cluster-topology lifecycle path: force-remove writes
ConfState (WAL) + peer tombstone (Pebble) outside the FSM hot path by necessity
— see docs/technical/architecture/subsystems/consensus/removed-member-registry.md"*.

`ApplyConfChange` replaces etcd/raft's active tracker and deletes the removed
member's `Progress`; etcd/raft exposes no rollback operation that restores that
tracker state. If `UpdateSnapshotConfState` fails, Ledger therefore marks the
node terminal before returning the persistence error, rejects subsequent Raft
commands and proposals, fails work queued while the persistence call was in
flight, and stops the orchestrate task. Once a force-removal command is admitted,
caller cancellation cannot release it before that definitive result is known.
If `Node.Run` stops before an admitted command executes, its waiter receives
`raft.ErrStopped` after all node tasks have stopped; a result already produced
by the command is preserved, with terminal persistence failure taking precedence.
`Node.Run` propagates the task failure to the bootstrap runner, which terminates
the process. The Pebble batch is not attempted. Applying an inverse add change
is deliberately not used: it would create new progress, not restore the removed
member's prior replication state.

`UpdateSnapshotConfState` writes the local Ledger membership checkpoint
atomically, then publishes the generation marker that identifies it and
updates the in-memory configuration. The standard snapshot and its WAL record
retain the configuration at the original snapshot index. Recovery uses the
previous configuration if the checkpoint was not replaced. Once the checkpoint
is durable, recovery uses the reduced configuration even if the following
marker write reported an error. Either persistence failure stops the running
node before it proceeds to the Pebble batch.

Background maintenance takes the configuration-change lock while reading
ConfState and publishing a WAL snapshot. Force removal holds that same lock
through its ConfState update and tombstone batch. This prevents a maintenance
tick that began earlier from publishing the old membership at a later snapshot
index after the force-removal WAL update. The snapshot race is covered by a
test that blocks publication and checks that a configuration change cannot
pass the blocked write. If another operation holds the lock, maintenance skips
that tick and retries later. It cannot wait for a force-removal operation that
itself needs the orchestrator while shutdown joins the maintenance task.

A failure of the following Pebble batch is also terminal: durable ConfState
may exclude the peer while its tombstone is absent. The force-removal intent is
written and synced before the live Raft mutation. On restart, if durable
ConfState excludes the marked node, startup atomically deletes its stale peer
row, writes a tombstone for the named identity, and deletes the intent in one
Pebble batch. The batch's `CommitSync` completes before serving admission.
If ConfState still includes it, startup deletes and syncs only the intent. A
failed repair or intent cleanup prevents startup. Other peer rows
absent from the snapshot ConfState are not tombstoned by this repair, because
they can represent a later committed add awaiting WAL snapshot catch-up.

#### Crash windows (force path only)

| Crash between... | Resulting state on reboot | Impact |
|---|---|---|
| in-memory `ApplyConfChange` and durable Ledger membership checkpoint | The previous snapshot or checkpoint still counts the peer. | Restart uses the previous checkpoint and clears the unsuccessful intent. A returned persistence error stops the node and fails queued work. |
| durable Ledger membership checkpoint and generation marker publication | The checkpoint contains the reduced ConfState at the existing snapshot term and index. A marker-write error still stops the node and skips peer cleanup. | Restart uses the new checkpoint and repairs the remaining intent. |
| durable ConfState and synchronized Pebble batch | ConfState says "removed"; the peer row may still be present, `RemovedMembers` may be empty, and the durable intent identifies the removed instance. | A batch write or sync failure stops the serving node. After an interrupted or failed commit, restart uses the intent to repair any missing peer deletion and tombstone before admission; failed repair prevents startup. |

The intent is a dedicated Pebble key, separate from the replaceable peer row.
Its write and WAL sync precede the live Raft mutation. Tombstone, peer deletion,
and intent deletion share one Pebble batch. The intent survives local restart
and in-cluster snapshots, and is discarded on cross-cluster restore with the
source cluster membership. If the saved ConfState still contains the member,
startup discards the intent and retains the peer. This decision precedes
[peer reconciliation and FSM replay](raft-consensus.md#recovering-committed-membership-after-restart).

#### Follower learning about a force-remove

The emergency RPC completes after the local ConfState and tombstone are
durable. A leader periodically checks for pending forced removals. When it
can obtain a quorum ReadIndex, it checks that the target ID is still absent
and proposes an ordinary `ConfChangeRemoveNode` with the removed instance ID.
The entry reaches survivors over the regular Raft transport. Applying it
clears the pending key for that exact identity together with the peer row
deletion and replicated tombstone. The logged tombstone uses the ordinary
`consensus` reason.

Before that application, admission rejects fresh joins at the target ID
with a retryable error. A logged registration at that ID supersedes any
pending removal. The reconciler also skips an ID that is present in the
current Raft configuration, including a replacement admitted by an older
leader. The pending key lives in cluster-local storage. It survives local
restart and in-cluster snapshots and is discarded on cross-cluster restore.

A surviving replica that has only the prior configuration can still win
leadership if the confirming removal has not committed. Followers can also
learn the updated ConfState and tombstones through a Raft snapshot. Operators
must still isolate the retired incarnation before force removal.

### Enforcement Points

Two paths must consult the registry:

1. **`JoinAsLearner` admission** (`internal/adapter/grpc/server_bootstrap.go`): the RPC carries the caller's `instanceID`. Before proposing `ConfChangeAddLearnerNode`, the leader checks `RemovedMembers[nodeID, instanceID]`. A match returns `codes.FailedPrecondition` and does not admit the removed identity. The server error tells the operator to stop the removed process and provision a replacement with a new WAL and instance ID.

2. **`checkAndPromoteLearners`** (`internal/infra/node/node.go`): before proposing `ConfChangeAddNode` for a caught-up learner, the promotion loop checks the same registry. Belt-and-suspenders — a learner should never be present in the ConfState if it was blacklisted at `JoinAsLearner`, but if for any reason it slipped in through an unforeseen path, promotion still refuses.

Both checks are leader-only, outside the FSM hot path, so they read straight from Pebble via `NewDirectReadHandle`, and only once the leader is ready: `retryConfChange` waits on `WaitLeaderReady` and auto-promotion skips its tick until then, because a leader elected while its store is behind its Raft log has not restored the registry yet, and a tombstone inside the checkpoint it still has to fetch is invisible to it. There is no in-memory cache for the registry: the read cost is a single point lookup per admission / promotion tick, and the registry is small (bounded by the number of scale-down events over the cluster's lifetime, in practice tens to hundreds of entries). Invariants #6 and #9 (preload + coverage gate on FSM cache reads) do not apply — the check runs before any proposal is emitted, not from inside a hot-path apply.

### Peer-Side Behavior

The peer stores its `instanceID` next to the WAL, in a small file `INSTANCE_ID` (16 raw bytes). Lifecycle:

- **First boot** (no WAL, no marker): `bootstrap/module.go` generates a random UUID and writes `INSTANCE_ID` **before** calling `JoinAsLearner`. The join RPC carries the freshly written value.
- **Subsequent boot** (WAL present, `INSTANCE_ID` present): value is read from disk and used for any RPC that identifies the peer (including `JoinAsLearner`, discovery and restart membership refresh).
- **Subsequent boot** (WAL present, `INSTANCE_ID` missing): impossible under normal operation and fatal. `EnsureInstanceID` detects `CLUSTER_JOINED`, the WAL creation marker, or an existing WAL/snapshot directory and refuses to generate a replacement identity. Rotating the identity while retaining local consensus state would split this peer's identity from the value already replicated in other members' rows; recovery requires restoring the original marker or reprovisioning the WAL/PVC as a genuinely fresh instance.

Persistence uses the same directory as the existing `CLUSTER_JOINED` marker (`cfg.RaftConfig.WalDir`), colocated because the two markers share the same lifetime property: they identify a specific `(pod, PVC)` incarnation. Reprovisioning the PVC drops both markers together, which is the correct behavior — a wiped PVC is a genuinely new instance.

Note on directionality: the authoritative `instanceID` is generated once on each peer. It reaches the leader through `JoinAsLearner` or the administrative `AddLearner` request, is persisted in the replicated Membership row, and is returned by `GetPeers` so a joining node can persist complete rows for bootstrap-seed voters. Discovery copies do not replace the peer's own `INSTANCE_ID`; they describe other configured members.

### Universal Identity Propagation

The bootstrap seed first constructs the initial ConfState in memory, then persists its own membership row with `cfg.InstanceID`, and finally writes the initial WAL snapshot. If row persistence fails, no initial snapshot is written; if the snapshot write fails, the persisted row remains. `ClusterBootstrapService.GetPeers` snapshots configured members together with their registered addresses and identities in one orchestrate command, preventing mixed incarnations or false missing-row failures during removal and re-registration. It returns that identity in every `PeerInfo`, and `discoverPeersFromCluster` carries it into `node.Peer`. `registerInitialPeers` therefore persists complete `(addresses, instanceID)` rows for all discovered voters before the joining node writes its initial WAL snapshot.

Administrative `ClusterService.AddLearner` likewise requires the target's 16-byte persisted identity. Caller intent is explicit in the application/node APIs: `AddLearner` is administrative registration, including idempotent retries, while `JoinAsLearner` means a fresh-WAL boot. Presence or absence of `instanceID` is never used as an intent sentinel.

The invariant is enforced at every boundary:

- `PeerStore.Put`, `Membership.Set`, `Membership.Register`, and `NewMembership` reject identities whose length is not 16 bytes.
- `PeerStore.LoadAll` fails startup on a malformed persisted row; the same typed validation failure is fatal after a checkpoint install rather than leaving the process running with an invalid restored membership. These checks validate rows that are present; they do not prove that every configured member has a row. Discovery and removal detect missing configured rows when used. A complete startup/checkpoint check needs an authoritative membership view tied to the recovered applied index: the mutable WAL snapshot ConfState can be ahead of or behind Pebble across replay and force removal, so comparing the two directly would reject valid recovery.
- `WriteConfChange` and `finishReady` reject AddNode (including promotion), AddLearner, UpdateNode, or RemoveNode entries without a valid identity; impossible committed shapes fail loudly on every replica.
- Administrative and bootstrap admission never pre-wire transport or service addresses. The existing voters can commit a learner addition without that learner. The committed-change observer updates the cache and attempts endpoint wiring before resolving the successful proposal; connection/probe failures remain logged and nonfatal, so success confirms committed membership rather than reachability. Rejected admission preserves the prior connections. A submitted proposal may still commit after RPC cancellation, in which case its committed routing takes effect.
- `Membership.Set` refreshes transport connections when an `UpdateNode` changes the Raft address by calling `wireAdd` without a preceding `wireRemove`. This preserves the existing send loop, its queued messages, and the committed replacement target so a transient optional-TLS probe failure can recover without stranding the peer. `DefaultTransport.AddPeer` updates the pooled connection address while the loop and its retry owner remain intact. A service-address-only change is handled through `Pool.AddPeer` and also retains the existing Raft connection.
- `RemoveNode`, `ForceRemoveNode`, discovery, and promotion validate before acting. Both manual and automatic promotions capture the existing learner identity and addresses from the leader's in-memory Membership cache (`PeerAddresses()`) on the orchestrate goroutine and include them in the committed AddNode payload. The committed addresses are therefore the leader's cached view, not the target node's self-reported endpoints. A learner that restarted with new advertised endpoints and the same instance identity cannot propagate them before auto-promotion: administrative `AddLearner` with an unchanged identity returns `AlreadyInCluster` when progress exists (Match > 0 after catch-up). The committed promotion payload therefore carries the pre-restart addresses from the leader's cache; post-promotion checkpoints served by the promoted node may advertise stale endpoints until the next restart or a future `AddLearner` with a new identity. This is a known limitation. AddNode, AddLearner, and UpdateNode require both addresses; absent or correlation-only AddNode payloads are rejected before either the FSM batch writes or RawNode membership mutates. The FSM validates only the committed payload and repeats the peer registration without reading a node-local cache or Pebble.
- **Checkpoints**: persisted in `ZoneClusterPersistent` and carried by in-cluster Pebble checkpoint transfer.
- **Cache preload**: the consensus-path FSM apply *writes* to `RemovedMembers` but does not read from it, so [invariant #6](../../../../../CLAUDE.md#invariants) does not require a `plan.Coverage` read declaration. The `JoinAsLearner` admission and `checkAndPromoteLearners` reads happen on the leader-only code path (before the FSM apply of any downstream proposal), so they are not subject to invariants #6 or #9 — they perform leader-local membership admission reads against the persisted registry.
- **Not covered by invariant #8**: `RemovedMembers` is a projection of Raft topology events, **not** of the hash-chained business audit. It cannot be reconstructed by replaying `AuditItem`s (ConfChanges never enter the audit chain). Its integrity relies on:
  - Consensus path: [invariant #2](../../../../../CLAUDE.md#invariants) (FSM determinism) — every node applies the same `ConfChangeRemoveNode`, produces the same entry.
  - Force path: leader-local Pebble batch (see [Crash windows](#crash-windows-force-path-only) for the bounded gap); followers converge via the next snapshot.

  A cross-node consistency check (dump `RemovedMembers` from each replica via an admin RPC and compare) is a possible future enhancement, out of scope here.

- **Peer identity on the leader side**: every `Membership` row (per-peer, persisted in Pebble via EN-1413) carries `instance_id`. Rows originate from self registration, peer discovery, administrative `AddLearner`, or `JoinAsLearner`, and are read later by both consensus `RemoveNode` (to pack into `ConfChangeContext`) and `ForceRemoveNode` (to build the `RemovedMembers` entry). Storing it there — rather than re-carrying it on every removal RPC — keeps `ledgerctl cluster remove-node <id>` a single-argument command.

### Proto Additions

`misc/proto/raft_cmd.proto` gains one new message:

```proto
message RemovedMemberEntry {
  uint64 node_id     = 1;
  bytes instance_id  = 2;
  uint64 removed_at  = 3;
  string reason      = 4;
}
```

`PeerAddress` (raft_cmd.proto), `JoinAsLearnerRequest` and `PeerInfo` (cluster_bootstrap.proto), and `AddLearnerRequest` (cluster.proto) carry a required `bytes instance_id` field. The proto layer is per `docs/technical/contributing/protobuf.md` — vtprotobuf regenerates, field numbers are sequential.

The consensus-path `ConfChangeV2.Context` payload is the pre-existing `membership.ConfChangeContext` JSON struct (see "Consensus path" above) — no new proto message for that. Reusing the AddLearner JSON keeps the on-the-wire ConfChange context format consistent across add / remove types.

## Flow Diagrams

### Consensus RemoveNode

```mermaid
sequenceDiagram
    participant Op as Operator
    participant L as Leader
    participant F as Follower (target)
    participant FSM as Leader FSM

    Op->>L: remove-node 3
    L->>L: Read Membership[3].instanceID
    L->>L: Pack ConfChangeContext{instanceID, reason="consensus"}
    L->>F: AppendEntry (ConfChangeRemoveNode, ctx)
    F-->>L: Ack (quorum)
    Note over L,F: Every node (leader + followers) now applies the same entry
    L->>FSM: Apply(ConfChangeRemoveNode + ctx)
    F->>FSM: Apply(ConfChangeRemoveNode + ctx)
    L->>L: ApplyConfChange to RawNode and persist ConfState
    FSM->>FSM: Delete peer + write RemovedMembers[3, instanceID]<br/>(single Pebble batch, via membership package)
    L->>Op: OK
```

### Rejoin Attempt from Blacklisted Peer

```mermaid
sequenceDiagram
    participant P as Removed pod (still alive)
    participant L as Leader

    Note over P: process restart or network hiccup<br/>triggers bootstrap re-join
    P->>L: JoinAsLearner{nodeID=3, instanceID=X}
    L->>L: Read RemovedMembers[3, X]
    alt entry exists
        L-->>P: FailedPrecondition: nodeID 3 (instance X) was removed
    else no entry
        L->>L: propose ConfChangeAddLearnerNode
        L-->>P: OK
    end
```

### Rejoin from Fresh Pod at Reused Ordinal

```mermaid
sequenceDiagram
    participant P as Fresh pod-2 (new PVC)
    participant L as Leader

    Note over P: first boot after scale-up<br/>generates fresh instanceID=Y
    P->>L: JoinAsLearner{nodeID=3, instanceID=Y}
    L->>L: Read RemovedMembers[3, Y]  →  miss
    L->>L: propose ConfChangeAddLearnerNode
    L-->>P: OK
```

## Recovery after removal

The registry blocks the exact removed `(nodeID, instanceID)` tuple. Ledger does
not support readmitting that identity. A node with its old WAL retains the
`CLUSTER_JOINED` marker and uses `RefreshMembership` on restart; that path
requires the node ID to remain in the committed Raft membership. Deleting a
tombstone alone would not make this restart a supported join.

To reuse a nonzero Kubernetes ordinal after removal, stop the removed process
and provision a new WAL/PVC. The replacement receives a new `instanceID` and
joins through normal learner registration while ordinal 0 remains the seed.
Confirm that the old node ID is absent from `cluster status` before starting
the replacement. Do not reuse the removed member's WAL or clear its tombstone
as a recovery step. A fresh ordinal 0 takes the operator's `--bootstrap` path;
if other members survive, replacing it requires an explicit join to a
surviving peer. The operator does not select that path automatically.

## Regression evidence

Current tests include:

- `internal/infra/membership/peer_store_removed_test.go` and
  `remove_node_blacklist_test.go`: durable tuple tombstones and peer removal.
- `internal/infra/node/learner_admission_test.go`: removed and active incarnation
  admission rules.
- `internal/infra/node/remove_node_post_commit_test.go`: durable-apply waits and
  missing-tombstone protection.
- `internal/infra/node/force_remove_durability_test.go` and
  `force_remove_intent_test.go`: failed cleanup repair after restart.

Force removal does not schedule a `MarkNodeRemoved` proposal; its intent and
synchronized local cleanup batch implement the force-path boundary above.

## Alternatives Considered

### Blacklist by `nodeID` Only

Rejected. Pod ordinals (and therefore `nodeID`s) are reused on scale-down/scale-up cycles, so a pure `nodeID` blacklist would permanently block a legitimately-fresh pod after a single scale-down. `instanceID` is the discriminator that makes reuse safe.

### TTL-Based Blacklist

Rejected. No sensible TTL exists: too short → the removed pod is still alive and rejoins (bug re-surfaces); too long → next scale-up is blocked. The value depends on kubelet timing, operator reconcile cadence, and StatefulSet shrink speed, none of which the ledger knows.

### Operator-Coordinated Explicit Unblacklist

An alternative where the operator, on scale-up, clears the tombstone before letting new pods boot. Rejected because:

- Adds a new coordination step on every scale-up.
- Clearing the tombstone before the removed process is fenced could admit that old identity again.
- The `instanceID` mechanism admits a fresh replacement without changing the removed member's tombstone.

### Change the Identity Model Entirely (etcd-style random `memberID`)

Rejected as too invasive. etcd derives `memberID` from a hash of `(cluster-name, peer URLs, timestamp)`, making IDs globally unique across time. This is the mathematically cleanest solution but would require rewriting `nodeID` derivation, `ledgerctl` commands, dashboards, log tooling, and the operator's ordinal-based reasoning. The `(nodeID, instanceID)` tuple achieves the same discrimination property at the identity check, without touching any of the ergonomic layers.

## Related

- [EN-1045](https://formance-team.atlassian.net/browse/EN-1045) — the ticket this design closes.
- [EN-1436 / PR #1478](https://github.com/formancehq/ledger/pull/1478) — orthogonal fail-fast path for `JoinAsLearner` when the leader's Progress carries a stale nodeID after WAL reprovisioning. This design and EN-1436 both extend `JoinAsLearner` admission; the two checks compose (blacklist check first, stale-Progress check second).
- [EN-1413](https://formance-team.atlassian.net/browse/EN-1413) — Pebble-persisted membership, whose ordering guarantees this design relies on (`ForceRemoveNode` persisting ConfState before peer delete).
- [`raft-consensus.md`](raft-consensus.md) — the surrounding consensus mechanics.
