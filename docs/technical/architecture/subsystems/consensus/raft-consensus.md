# Raft Consensus

## Introduction

Ledger v3 uses the Raft consensus protocol to ensure data consistency across the cluster. The system implements a **single Raft group** architecture where all operations (ledger management and transactions) go through the same consensus layer.

## Raft Overview

Raft is a distributed consensus algorithm designed to be easy to understand and implement. It ensures that all nodes in the cluster maintain a consistent copy of the data.

### Raft Node States

A Raft node can be in one of the following states:

- **Leader**: Handles all write requests and replicates data to followers
- **Follower**: Receives updates from the leader and votes in elections
- **Learner**: Receives updates from the leader but does not vote (non-voting replica)
- **Candidate**: Transient state during leader election
- **PreCandidate**: Transient state before becoming candidate (optional)

Nodes join the cluster as **learners** and are automatically promoted to **voters** (followers) once they catch up. See [Cluster Lifecycle](../../../../ops/cluster-operations.md) for the complete bootstrap/join/promotion flow.

On a fresh bootstrap, restore, or join, the node writes discovered peer
identities and capability evidence to Pebble, then synchronizes Pebble's WAL
before creating its initial Raft snapshot. The bootstrap voter has no AddLearner
entry to reconstruct its identity during replay. If a process crashes before
maintenance flushes Pebble, the synchronized initial rows still survive and
`RefreshMembership` can verify the bootstrap voter's identity after a leader
change. Existing Raft and peer-row formats do not change; rolling upgrades
must keep the old member rows intact. A replica that already lost the bootstrap
row before upgrading cannot infer its identity from the historical Raft log.

A joining member with no persisted cluster configuration fetches a donor
checkpoint before applying retained Raft entries, regardless of its WAL
snapshot index. This remains true if Raft promotes it to voter before
synchronization or if it restarts after rejecting a checkpoint that predates
the first committed configuration. The sole bootstrap voter has no donor and
establishes its initial state locally. A learner that already installed a
checkpoint with the committed configuration
can restart without another transfer. If the checkpoint predates the first
committed `ClusterConfig`, the member stays out of sync and retries. A usable
checkpoint supplies the persisted cache epoch; replaying the first
`ClusterConfig` against a node-local startup threshold
could otherwise produce a different epoch and reject later committed proposals.
Established members continue local WAL replay. This changes no persisted or
Raft format and needs no RC data migration. It adds a checkpoint transfer for
each new learner even when the donor retains the full log. A failed transfer
leaves the learner out of sync and is retried; it does not apply that log.
The FSM's historical first-`ClusterConfig` replay rule is unchanged for mixed
RC voters. Directly replaying an old cluster's complete log into an empty FSM
without the join protocol can still derive a different cache epoch; that is
not a supported way to add a member. Existing members continue to restore
their persisted epoch on restart.

Every configured member carries a mandatory 16-byte `instanceID`, including
the bootstrap seed and peers learned through discovery. Membership admission,
ConfChange apply, persisted-row loading, removal, and promotion all validate
this identity and fail loudly on an impossible identity-less member. Caller
intent remains explicit: administrative `AddLearner` and fresh-WAL
`JoinAsLearner` are separate paths even though both carry the same identity
payload. See [Removed-Member Registry](removed-member-registry.md).

Fresh bootstrap and join stage the discovered peer directory in one Pebble
batch and commit it synchronously before writing the initial WAL ConfState
snapshot. An early startup failure, including failed OIDC discovery, can
terminate the process without closing Pebble: a NoSync peer batch would then disappear while
the WAL snapshot survives, leaving the restarted node with voter IDs but no
outbound peer addresses. Other membership lifecycle writes that bypass Raft
apply (self refresh, explicit deletion, force-remove and its tombstone) also
commit synchronously. ConfChange writes in FSM apply continue to use NoSync;
their committed WAL entries can be replayed before membership is rehydrated.
This changes write durability, not the stored layout or wire protocol; no
upgrade migration is required.

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: Election Timeout
    Candidate --> Leader: Majority Votes
    Candidate --> Follower: Another Leader Elected
    Leader --> Follower: Higher Term Detected
```

## Single Raft Architecture

### Unified Command Processing

The single Raft group handles all commands through a unified FSM:

**Managed Commands**:
- `CreateLedgerCommand`: Create a new ledger
- `DeleteLedgerCommand`: Delete an existing ledger
- `CreateLogCommand`: Insert a log (transaction, metadata changes, reversions) into any ledger

**FSM**: `internal/infra/state/machine.go`

### State Management

The FSM maintains a unified state for all ledgers via the `Machine` struct (`internal/infra/state/machine.go`) and its `StateRegistry` (`internal/infra/state/registry.go`). The following is a conceptual representation of the state -- these are **not** actual proto definitions but describe the Go struct fields:

```
Machine state (conceptual):
  State *FSMState
    .NextSequenceID         uint64       // Global log sequence number
    .LastAppliedIndex       uint64       // Last Raft entry applied
    .LastAppliedTimestamp   uint64       // HLC timestamp of last applied entry
    // ... and the other recoverable scalars (NextAuditSequenceID,
    // NextLedgerID, LastAuditHash, LastClusterConfig, ...)

  Registry.Ledgers        KeyStore      // Per-ledger LedgerInfo
  Registry.Boundaries     KeyStore      // Per-ledger LedgerBoundaries (next log/tx IDs, counters)
  Registry.Volumes        KeyStore      // Per-ledger per-account per-asset VolumePair
  Registry.AccountMetadata KeyStore     // Per-ledger per-account metadata
  Registry.References     KeyStore      // Per-ledger transaction references
  Registry.Reversions     map[string]*Bitset  // Per-ledger reversion bitsets
  // ... and other attribute KeyStores (Transactions, SinkConfigs, etc.)
```

The recoverable scalars live on `FSMState` (`internal/infra/state/fsmstate.go`); sub-trackers (`Registry`, `KeyStore`, …) stay on `Machine` directly with their own lifecycles.

### Advantages of Single Raft

1. **Simplified Operations**: Only one Raft group to monitor and maintain
2. **Unified Snapshots**: Single snapshot contains all ledger states
3. **Atomic Multi-Ledger Operations**: Easier to implement cross-ledger features in the future
4. **Reduced Resource Usage**: No overhead from multiple Raft leaders and elections

## Technical Implementation

### Library Used

The system uses `go.etcd.io/raft/v3`, the standalone Raft implementation extracted from etcd.

### Main Components

#### Node Wrapper

`internal/infra/node/node.go` provides a wrapper around `raft.RawNode` that:

- Manages node lifecycle (orchestrate loop, transport, proposals)
- Processes incoming Raft messages
- Writes to the WAL and sends messages via transport
- Delegates FSM application to the **Applier**

`processReady` handles each Raft Ready in a fixed sequence: observe leadership
and resolve ReadIndex state, persist ordinary Readies through `WAL.Append` or
snapshot Readies through `WAL.ApplySnapshot`, send peer and local storage
responses, then collect committed configuration changes for the orchestrate
goroutine.
Leadership acquisition drains earlier apply work before opening its readiness
gate. Peer messages must not leave before the corresponding WAL persistence; the
orchestrate goroutine alone applies configuration changes to `rawNode`.

```go
type Node struct {
    rawNode          *raft.RawNode
    logger           logging.Logger
    fsm              *state.Machine
    wal              wal.WAL
    transport        Transport
    config           NodeConfig
    applier          *Applier   // owns FSM application and gating/spool lifecycle
    // ... and other fields (proposals, metrics, etc.)
}
```

#### Node shutdown

`Node.Stop(ctx)` first attempts a best-effort leadership transfer while peer
connections remain available. It then closes a persistent stop signal exactly
once, even when the caller context has expired during transfer or `Run` has not
reached its outer stop select. The context bounds transfer and waiting; it must
never abandon the shutdown request. Concurrent callers share this signal and
wait for the same `Run` completion.

`Run` owns task termination: it closes the task stop channels and joins the
orchestrator, ready processor, maintenance loop, and applier. During applier
exit, any pending commit is drained, the commit queue is closed, the committer
is joined, and the decoder is cancelled and joined. Once the ready processor
has exited and can no longer replace the readiness generation, `Run` cancels
and joins the final leader-ready waiter, including any synchronous observer
callback already executing. It then stops FSM background tasks and publishes
completion. The same readiness join precedes FSM cleanup on task failure.
A successful `Stop` waits for this whole sequence. This preserves the existing
pending-commit drain; it does not
promise to apply every queued entry before shutdown.

Bootstrap retains its own `Run` completion channel across startup and stop.
After `Stop(ctx)` returns, the node hook unconditionally joins `Run`, then
cancels the run context and returns the original wrapped Stop error, if any.
The run context stays live throughout pending task/commit drain, including
when the stop context expires. `Stop` after `Run` has exited returns immediately.
This preserves hook ownership before later hooks can close storage or transport;
a permanently stalled drain can retain the hook and dependencies indefinitely.

Fx's outer `App.Stop` can return its context error while the node hook is still
joining. Fx v1.24.0 checks the shared context before each subsequent stop hook,
so expiry skips remaining dependency hooks; those resources are not necessarily
closed after the join. The service runner may also exit after the outer stop
timeout. The hook-level guarantee applies once the node hook is entered: it
does not guarantee process survival, a bounded drain, or execution of a hook
skipped because the shared context already expired.

Failed startup has its own cleanup owner: Fx does not call `OnStop` for a hook
whose `OnStart` failed. The bootstrap node hook waits for readiness or `Run`
completion after startup cancellation. Readiness synchronizes initialization
of the node's completion state before calling `Stop`; this also covers
cancellation before the `Run` goroutine starts. If the node is still running,
the hook calls `Stop` with a context independent of the startup deadline and
joins `Run` before cancelling its run context and returning the startup error.
Cancellation observed together with readiness follows this cleanup path too.

This cleanup can outlast the startup deadline. Fx's outer `App.Start` may
already have returned its context error while the hook finishes cleanup;
that outer return is not proof of node termination. Rollback starts after the
hook returns, and Fx v1.24.0 reuses the startup context for rollback, so an
expired context skips dependency stop hooks. The guarantee here is that the
failed node hook joins `Run`, not that Fx necessarily closes the dependencies.
A stalled initialization or drain can therefore retain the hook and its
resources until it completes. Fatal `Run` errors retain their existing
process-failure behavior.

#### Termination during learner preflight

The join preflight precedes inbound Raft serving, membership startup and
`Node.Run`. Its outbound registration connections and cancellation subscription
belong to the preflight itself; Fx does not stop a hook whose start failed.
SIGTERM or interrupt latches process termination, retains the Fx shutdown
notification, and cancels only the dedicated registration child context. Keeping
the private application startup context live permits rollback of previously
started dependency hooks after intentional registration cancellation.

A positive `total-stop-timeout` arms an absolute signal-time deadline for startup
unwind and deferred logger finalization. At expiry the private application
context is canceled and outer waiting fails. As with an expired Fx stop context,
this is not proof of hook completion or resource closure. Zero leaves this
waiting unlimited. If startup succeeds, the retained notification invokes normal
Fx stopping with its existing separate stop budget; the signal deadline is not
one end-to-end budget for every lifecycle phase. Signal-time logger finalization
uses the remaining signal deadline and cannot turn expiry into success.

Successful intentional cancellation requires successful rollback and
finalization; fatal registration statuses, marker-write errors and cleanup
failures retain failure status even when a signal races them. A later signal does
not reclassify a completed peer cancellation:
the registration RPC captures its local cancellation cause in gRPC's completion
callback, before connection cleanup or caller-side result handling. Cancellation
does not reverse a remotely committed learner addition. A canceled response can
leave membership without `CLUSTER_JOINED`; restart still follows the existing
`AlreadyExists` versus stale-progress rules. See
[cluster operations](../../../../ops/cluster-operations.md#phase-3-learner-registration-preflight)
and [server termination](../../../../ops/cli.md#server-termination).

#### Leader readiness generations

Raft leadership, FSM leader readiness, and readiness to perform a particular
leader-only operation are different signals. A Raft `LeadershipChangeEvent(true)`
establishes protocol authority but is emitted before the new leader's FSM has
caught up. `LeaderReadyEvent` follows application of the current-term no-op and
means the local FSM and store include all preceding committed entries. It does
not certify external sinks, mirror sources, backup storage, or the disk and clock
write gate. Consumers must use the barrier required by the state they read.

| Capability | Minimum activation condition | Loss, cancellation, and stale-signal protection |
| --- | --- | --- |
| Admission and consensus-based membership changes | `WaitLeaderReady` before admission pre-reads or membership proposals; admission also requires a current-epoch disk/clock write-gate verdict before waiting. | The readiness generation wakes pending waiters with `ErrNotLeader` on loss. Admission's later Raft proposal remains subject to normal leadership checks. Emergency `ForceRemoveNode` checks raw Raft leadership and bypasses this readiness wait to work without quorum. |
| Event emitters and mirror workers | Bootstrap records a gain only on `LeaderReadyEvent`; their managers then reconcile persisted configuration on their own loops. Each sink/source must also initialize successfully before its worker runs. | Bootstrap records loss inline. Manager generations fence obsolete scans and startup; generation contexts cancel initialization, and manager shutdown prevents late worker creation. See [events and mirror](../events-mirror/). |
| Cluster configuration reconciliation | `LeaderReadyEvent` before reading persisted cluster state and proposing the desired technical update. | The proposal timeout derives from the readiness generation context; loss or shutdown cancels the blocking proposal wait. |
| Backup execution | Raw Raft leadership installs the orchestrator's leader context. The backup request still needs its Raft `Start` order and a live executor registration; `LeaderReadyEvent` is not its activation signal. | Loss cancels the leader context and in-flight upload context. The new leader's cleanup loop handles inherited jobs without a local executor. See [backup](../backup/). |
| Backup orphan cleanup | A periodic tick checks `IsLeader`, then compares FSM `RUNNING` jobs with the leader-local executor registry. There is no `WaitLeaderReady` gate on this loop. | Follower ticks do nothing. The tick's proposal is still checked by Raft; the loop stops with its lifecycle context. Do not infer FSM readiness from its `IsLeader` check. |
| Disk/clock write gate | Raw leadership starts a new evidence epoch; `LeaderReadyEvent` requests the first prompt poll. A write requires a verdict from fresh local evidence in the current epoch. | Every leadership transition invalidates the old verdict synchronously. A late poll from an older epoch cannot authorize writes in the new epoch. |

The HTTP probes report different, narrower conditions: `/readyz` means the
local Raft loop has started; `/health` means the local Raft state is connected;
`/clusterz` additionally requires an elected leader. None waits for
`LeaderReadyEvent` or reports that every leader-bound capability is usable.
Disk and clock evidence gates writes through admission, not `/clusterz`.
See [deployment health checks](../../../../ops/deployment.md#health-checks).

Leadership acquisition does not admit writes immediately. The node first
drains previously submitted apply work and waits until the FSM has applied the
new leader's current-term no-op entry. Applying that entry proves that every
preceding entry is committed and locally applied. `WaitLeaderReady` exposes
this generation-specific gate to admission and to consensus-based membership changes, and
`LeaderReadyEvent` lets bootstrap reconcile persisted cluster configuration and
start the event and mirror managers only after the same gate.

Each acquisition owns a cancellable readiness generation. After the FSM
wait succeeds, the waiter rechecks cancellation before emitting the event and
releasing admission. Leadership loss cancels the generation and joins its
waiter through `done` before publishing the loss event. Cancellation observed
by the recheck prevents the old generation from emitting `LeaderReadyEvent`
or releasing admission. Cancellation can also arrive after the recheck;
in that case, the join ensures readiness publication and its synchronous
observer callback finish before the loss transition is published. The join
provides this ordering; `cancelAndWait` does not acquire the publication lock.
The leadership-loss signal wakes requests already waiting on that generation
with `ErrNotLeader`. A later acquisition always installs a new independent
generation. Terminal node shutdown cancels and joins the final generation
after the task pool exits. Cancellation is idempotent so this also works after
a processed leadership loss. A callback already executing must return before
`Run` completes; generation cancellation does not interrupt arbitrary observer
code. `LeaderReadyEvent.Context` carries generation cancellation into blocking
observer work. The bootstrap cluster-config observer derives its 30-second
proposal timeout from that context, so shutdown or leadership loss interrupts
its Raft-acceptance/FSM-apply wait rather than waiting for the timeout. Store
reads and lock acquisition still precede that wait; cancellation is not a hard
bound on arbitrary observer code or storage operations.

A failed FSM wait completes the background waiter without marking the
generation ready, so admission remains blocked until its request context is
cancelled. Leadership loss separately wakes existing waiters with
`ErrNotLeader`; a later acquisition installs a fresh gate for new requests.

#### Applier

`internal/infra/node/applier.go` decouples WAL writes from FSM application by running as a dedicated goroutine. This provides two levels of pipelining:

1. **WAL ↔ FSM overlap**: WAL write of Ready N+1 overlaps with FSM application of Ready N, reducing each Raft cycle from `WAL_time + FSM_time` to `max(WAL_time, FSM_time)`.

2. **Prepare ↔ Commit pipeline**: Within the FSM, batch processing is split into `PrepareEntries()` (CPU-bound: unmarshal, execute business logic, merge WriteSet, build Pebble batch) and `CommitPreparedBatch()` (I/O-bound: `batch.Commit()` to Pebble). A dedicated committer goroutine (`runCommitter`) reads from a buffered(1) `commitCh` channel, so batch N's commit runs concurrently with batch N+1's prepare. The committer also owns the ordered completion of each batch.

Cache rotation and threshold changes interrupt this overlap. The applier isolates a legacy cluster-config update or a `SetClusterPolicy` control with `technical_config_present=true` when its threshold differs from the current cache threshold. It waits for the preceding Pebble commit before preparing that entry, because resetting both cache generations while the prior batch is still pending would expose stale Pebble values to admission preload.

```go
type Applier struct {
    fsm                     *state.Machine
    spool                   spool.Spool
    store                   *dal.Store
    wal                     wal.WAL
    futures                 *SyncMap[uint64, *futures.Future[state.ApplyResult]]
    taskExecutor            *worker.SingleTaskExecutor
    status                  *atomic.Int32       // statusNormal, statusSyncing, etc.
    ch                      chan applyWork       // buffered(1), read by Run goroutine
    commitCh                chan commitWork      // buffered(1), read by committer goroutine
    pending                 *pendingCommit       // at most one in-flight commit
    // ... config, metrics, etc.
}
```

The Applier provides three key methods:

- **`Submit(entries, confState, stop)`**: Asynchronously sends committed entries for FSM application (or spooling)
- **`Drain(stop)`**: Blocks until all previously submitted work is processed, including any in-flight commit (used before snapshot install, barriers, and leadership acquisition)
- **`Run(ctx, stop)`**: The goroutine loop that processes work items, orchestrates the prepare/commit pipeline, and handles gating termination

Drain points ensure the pending commit completes before barriers, checkpoints, status transitions, and shutdown. Replay paths (WAL replay, spool replay) use the synchronous `applyEntriesAndResolveCommands()` which does not pipeline, since they are off the hot path.

##### Apply batch completion

The normal pipeline distinguishes a prepared batch, an FSM commit result,
and completion of the batch's notifications. These are local transitions;
they add no state to the Raft log or Pebble schema.

| Transition | What the committer does |
|---|---|
| FSM commit succeeds | The FSM commits the Pebble batch, runs post-commit checks, and publishes the persisted index before returning success. The committer then tries to hand any `MsgStorageApplyResp` messages to the response sink. Raft advances its own applied cursor when the orchestrator steps those messages. |
| Handoff finishes or is interrupted by shutdown | Resolve futures owned by this batch with their individual apply results, even if shutdown prevented the handoff. A committed business rejection keeps its own error. |
| FSM commit returns an error | Skip the response handoff and resolve this batch's futures with that error. An error can also come from a check after the Pebble write, so the absence of an acknowledgment does not establish that nothing was written. On restart, recovery uses the persisted applied index to determine the suffix to replay. |
| Futures owned by this batch are resolved | Fail any remaining futures from older terms, then signal batch completion so waits at drain and checkpoint boundaries can finish. |

Checkpoint-triggering results that wait for a physical checkpoint stay
outside the committer's batch-owned futures. Spooling and synchronous replay
retain their own completion paths.

#### Storage

`internal/storage/wal/wal.go` implements the WAL storage required by etcd/raft:

- **HardState**: Cluster state (term, vote, commit index)
- **Entries**: Raft log entries
- **Snapshots**: System snapshots

#### Transport

`internal/infra/node/transport.go` manages communication between nodes:

- Send Raft messages
- Build each peer/priority stream request incrementally and flush it before
  its serialized protobuf size exceeds the shared 64 MiB gRPC limit. This
  preserves Raft message order and the existing priority queues while a
  lagging follower emits many append messages in one Ready. Each flushed
  request gives a due liveness probe a chance to run before the next flush,
  so a long Ready does not starve the connection watchdog. Each flushed
  request has its own pending response registrations; a failed send reports
  the peer unreachable and the connection retry path drains outstanding
  registrations. A single Raft message larger than the limit cannot be split
  here and is reported as unreachable. This changes transport framing only:
  Raft entries, snapshots, and the gRPC protocol remain unchanged. Raft
  `MaxSizePerMsg` and `MaxInflightMsgs` still control the upstream load but do
  not guarantee the serialized transport request size.
- Receive Raft messages
- Detect unreachable nodes
- Detect silently stalled outbound streams: one high-priority ping may be
  outstanding per connection attempt. A matching pong acknowledges that probe;
  a missing pong, a blocked send, or five seconds without a sent probe cancels
  the attempt independently of the send loop. Due probes are scheduled before
  queued Raft traffic so a healthy but busy peer is not disconnected merely
  because its send queues stay nonempty. A matching pong resets the no-probe
  deadline so a slow but valid response leaves time for the next probe. The
  loop then reports the peer unreachable, drains pending sends, and restarts
  its pooled connection after
  at most the existing one-second retry delay. Restart constructs a new
  `dns:///` client, allowing the current peer address to resolve again.
  Detection is approximately five seconds; full recovery additionally needs
  retry, DNS, any optional-TLS probe, and a Raft election. A high-priority
  pong cannot establish delivery on the medium and low priority streams.
- Refresh an existing peer's pooled connection after a committed address update
  while preserving that peer's send loop and queues; a transient optional-TLS
  probe failure retains the committed target for the loop's next retry
- Retain the committed endpoint and create a peer loop even when the first
  optional-TLS probe fails. Join preflight deliberately precedes the joining
  node's listener, so connection refusal during committed learner wiring is
  recoverable. The pool records the desired address before probing; a network
  error leaves a pending entry without selecting plaintext. The Raft loop
  reports unreachable, drains queued sends with their accounting, and retries
  through its existing one-second delay. Once the listener starts, replication
  and automatic promotion can resume without a new membership proposal.
  Removal cancels and joins the loop before deleting the pool entry; transport
  shutdown rejects new peer loops and joins existing owners before pool closure.

This recovery state is local routing state reconstructed from committed
membership; it changes no persisted format or service protocol. It reuses one
loop and the existing bounded priority queues per peer. Probe attempts retain
the existing timeout and retry pacing; no additional reconciliation worker is
created. Service-pool consumers retain a failed registration's target too, but
retry it through their existing registration paths rather than a Raft send loop.

The shared Raft and service connection pools also send gRPC keepalives every
ten seconds with a five-second response timeout. Raft, service, restore, and
test gateway servers accept that cadence in TLS and plaintext modes. This
detects a silent socket failure when the HTTP/2 connection is idle; other
HTTP/2 activity can defer that detection, so the application probe remains
the primary Raft stream check. These local liveness rules do not change the
service RPC contract or `pkg/grpcprotocol.Version`.

```mermaid
graph TB
    subgraph "Raft gRPC Server"
        GRPC[Raft gRPC Server<br/>Port 7777]
    end

    subgraph "Transport Layer"
        Transport[gRPC Transport]
    end

    subgraph "Raft Group"
        RaftNode[Single Raft Node<br/>All Ledgers]
    end

    GRPC --> Transport
    Transport --> RaftNode
```

#### Transport shutdown

The transport remains available through the node's leadership-transfer and
shutdown hook. Its own Fx stop hook runs afterwards. Once that hook enters,
cancellation must not abandon the dispatcher or peer cleanup (EN-1986): the
former cancellation-sensitive rendezvous could leave the hook waiting forever
for a worker that never received its stop request.

`DefaultTransport.Stop` rejects subsequent sends, cancels the peer connection
loops, then closes a persistent stop signal exactly once. Its context bounds
only the caller's wait for completion. The dispatcher finishes any publication
already in progress, observes the stop signal, snapshots the peers, joins each
peer loop and closes its priority queues, then closes the connection pool and
publishes completion before returning from `Start`. Peer joins use an
uncancelled context. Repeated stop callers share that same completion.

The bootstrap hook unconditionally joins `Start`, so hook completion proves peer
and pool cleanup even when `Stop` returned a context error. Fx's outer
`App.Stop` can still return on its deadline while the hook finishes cleanup;
that timeout does not establish that the worker has already exited. Transport
receive, unreachable, and pending-send channels remain open, guarded by the
stopped flag, as before. Shutdown does not promise delivery of queued Raft
messages after peer cancellation and does not change node drain ordering.

In optional TLS mode, each peer connection monitor is authorized by the exact
connection-pool entry it captured, not only by the reusable peer ID. A monitor
that observes a failure and then loses ownership to `AddPeer`, removal, or
another restart fails its entry-identity check under the pool lock and cannot
restart or delete the replacement connection.

`TestTransportShutdown` blocks the actual dispatcher during peer publication,
cancels after Fx hook entry, and checks both the context-bounded outer stop and
the later worker/hook join. It also delays peer completion to prove cleanup
ordering and covers normal, already-cancelled, and repeated stops. A persistent
signal alone would prevent the lost wakeup but still leave cleanup vulnerable;
keeping cleanup in the worker's exit path makes its existing join sufficient.

## Raft Configuration

### Configurable Parameters

The system exposes several configurable Raft parameters:

```go
type NodeConfig struct {
    ElectionTick         int           // Election timeout in ticks (default: 10)
    HeartbeatTick        int           // Heartbeat interval in ticks (default: 1)
    MaxSizePerMsg        uint64        // Maximum size per message in bytes (default: 1MB)
    MaxInflightMsgs      int           // Maximum number of in-flight messages (default: 256)
    TickInterval         time.Duration // Interval between ticks
    MaintenanceInterval  time.Duration // Periodic maintenance interval for snapshots, compaction, and checkpoints (default: 30s)
    CompactionMargin     uint64        // Minimum WAL entries retained after compaction for follower catch-up (default: 1000)
    ProposeQueueCapacity int           // Capacity of the propose queue
}
```

### Processing interval precondition

Every processing ticker construction and reset must receive a positive duration.
`NodeConfig.Validate` and `NewNode` share an interval guard: both durations must
be nonnegative, and a positive Raft tick below `10ns` requires a positive
processing override. Rejecting that combination prevents integer division by
ten from creating a zero timer; silently raising the Raft tick would also alter
election and heartbeat timing. Zero Raft tick retains `100ms`, and zero
processing interval derives one tenth of the effective Raft tick (`10ms` by
default). These are local scheduling settings, never committed apply inputs.

`orchestrate` resolves the effective processing interval once. It stops that
ticker while a Ready is in flight and resets it to the same effective value
when `finishReady` leaves no further Ready work. Explicit positive overrides
therefore survive every idle rearm. Message and local-storage response fast
paths still check `HasReady` immediately; polling is not a delay imposed on
every commit. Tests exercise both shorter and longer overrides through real
message-only Ready completion under `synctest`, alongside default cadence.
No WAL, FSM, audit or recovery write ordering changes.

### Timeout Calculation

Raft timeouts are calculated by multiplying ticks by `TickInterval`:

- **Election Timeout**: `ElectionTick * TickInterval` (default: 10 * 100ms = 1s)
- **Heartbeat Interval**: `HeartbeatTick * TickInterval` (default: 1 * 100ms = 100ms)

### Recommendations

For a stable cluster:
- `ElectionTick`: 10-20 (reasonable election timeout)
- `HeartbeatTick`: 1-2 (frequent heartbeat to quickly detect failures)
- `TickInterval`: 50-200ms (balance between responsiveness and CPU load)

## Leader Election

### Election Process

1. A follower detects it hasn't received a heartbeat from the leader for `ElectionTick` ticks
2. It transitions to `Candidate` state and increments its `term`
3. It sends `RequestVote` to all other nodes
4. If a majority votes for it, it becomes `Leader`
5. It immediately sends heartbeats to prevent other elections

### Election Scenarios

#### Normal Election

```mermaid
sequenceDiagram
    participant F1 as Follower 1
    participant F2 as Follower 2
    participant F3 as Follower 3
    
    Note over F1,F3: Leader crash
    F1->>F1: Election Timeout
    F1->>F2: RequestVote (term 2)
    F1->>F3: RequestVote (term 2)
    F2->>F1: VoteGranted
    F3->>F1: VoteGranted
    F1->>F1: Become Leader
    F1->>F2: AppendEntries (heartbeat)
    F1->>F3: AppendEntries (heartbeat)
```

#### Split Vote

If two nodes become candidates simultaneously, neither can obtain a majority. They wait for a new timeout and retry with a higher term.

## Data Replication

### Replication Process

1. Client sends a write request to the leader
2. Leader adds the entry to its local log
3. Leader sends `AppendEntries` to all followers
4. When a majority confirms, the leader commits the entry
5. Leader applies the entry to its FSM
6. Leader returns the response to the client

### Consistency Guarantees

- **Linearizability**: Committed mutations are seen in the same order by all
  nodes; default live reads routed through `RoutedController.readCtrl` use the
  quorum-backed `ReadIndex` barrier described below
- **Durability**: Once committed, an entry is guaranteed to be persisted
- **Consistency**: All nodes see the same data once synchronized

## Safety and Availability During Partitions

Under normal Raft consensus operations, Ledger v3 is **CP rather than AP** in
the CAP sense. During a network partition, only a partition containing a
majority of the configured voters can elect a leader, commit writes, or
complete the quorum barrier required by a default live read routed through
`RoutedController.readCtrl`. A minority partition does not accept a divergent
committed history; requests that require consensus wait or fail instead.
Availability is therefore preserved on the majority side and deliberately
sacrificed on every side that cannot form a quorum. Endpoint-specific reads
that bypass that controller path are exceptions described below.

The emergency [`remove-node --force`](../../../../ops/cluster-operations.md#force-removing-a-down-node)
path is deliberately outside that guarantee: it changes one node's membership
locally without consensus. Use it only when every removed member is permanently
unreachable and its old state cannot run or rejoin. If an isolated former
leader force-removes voters that remain live, the reduced local configuration
and the original majority can both commit, creating divergent histories.

The force path applies the local etcd/raft configuration before it can persist
the resulting ConfState. That live tracker transition has no safe rollback. If
ConfState persistence fails, the node fail-stops and rejects further commands
and proposals. Work queued while persistence is in flight is failed during
terminal publication. Restart reconstructs whichever membership reached the
latest durable snapshot: the old configuration before snapshot-file replacement,
or the new configuration if replacement completed before a later WAL-record
failure. It must never continue serving with the reduced, unpersisted quorum.

For normal consensus operations, the guarantee applies to committed state,
which is the boundary visible to a successful write response. A request that
times out while consensus is being lost has an unknown outcome from the
client's perspective. Retrying without duplication is safe only when the
original request carried an idempotency key, the retry uses the same key and
content, and the key has not passed its configured TTL (`0` means no
expiration). Without those preconditions, a retry is a new operation and may
duplicate the original; the client must determine the original outcome before
resubmitting. See [Idempotency Keys](../admission/idempotency.md).

`Node.Propose` checks the current policy under the serialized proposal gate
before reserving an index. It checks caller cancellation both before and after
that store-backed check. Only the subsequent wait for space in the Raft proposal
queue has a 10 ms limit. A slow policy read must not consume the queue's budget
or turn an otherwise admissible request into a local deadline error.

Normal membership changes have a stricter local completion boundary. Learner
addition (including identity/address refresh), learner promotion, and removal
first wait for the correlated `ConfChangeV2` to commit and for its `ConfState`
to be persisted in the WAL, then wait until that exact Raft index is durably
applied by the local FSM before returning success. This guarantees that a
successful response can immediately observe the corresponding local membership
row update or deletion in Pebble. The wait uses the FSM's applied-index
notification and the request context rather than a wall-clock polling timeout,
so it neither blocks the Raft orchestrator nor changes deterministic apply. If
the request context is cancelled after commit but before local durable apply,
the call returns an error even though the committed change may still apply;
only a nil response establishes the full local durability postcondition.

The internal retry timer detects configuration proposals that Raft may have
dropped while another change was pending; it is not a durability deadline.
One logical operation retains the same proposal ID and waiter across attempts.
Once `finishReady` consumes that waiter for a correlated committed entry, a
queued retry must skip admission and proposal on the orchestrator, even if WAL
ConfState persistence has not yet resolved the future. Otherwise an already
committed promotion or removal can be reported as an admission error, or a
retry can wait on a replacement future that no entry will resolve. The original
future completes only after the existing WAL update, followed by the unchanged
durable FSM barrier. Caller cancellation still bounds the wait; a distinct API
invocation retains its own identity and admission checks.

This adds a constant-time waiter lookup per retry and retains one waiter per
serialized membership operation, rather than allocating one per attempt. It
changes no Raft entry, persisted format, quorum, or apply behavior, so mixed
release-candidate versions continue to apply identical committed entries.

#### Recovering committed membership after restart

A normal commit that includes a configuration change writes the committed log
prefix, then writes one WAL HardState record containing both its commit index
and the derived ConfState with its membership index. The membership index
identifies the last logged configuration change in that state. Ledger derives
it with the Raft configuration changer before touching the live tracker. A
commit-only Ready is synced explicitly if etcd would otherwise skip the sync.
A torn HardState record leaves the preceding commit and configuration in force.
An intact record can be used after a crash even if the live tracker and peer
table never applied the change.

After durability, the orchestrator applies the logged change to RawNode and
publishes the live configuration for outgoing snapshots. Neither publication
nor the subsequent application to the peer table rewrites the snapshot file
or appends a second WAL snapshot record. Ledger carries the latest membership
record in subsequent HardState records, including across segment rotation.
Full snapshots still write a matching file and WAL record with configuration
metadata. A received snapshot starts a new WAL generation at its snapshot
index. Any configuration changes committed in that Ready's suffix are saved
with its replacement HardState. Private WAL metadata is stripped before
HardState reaches Raft and is absent from peer messages.

On open, Ledger selects its matching snapshot and overlays a HardState
configuration that covers at least the snapshot's membership index. This
also works when the snapshot file is missing and Ledger recovers its metadata
from the WAL snapshot record. Startup repairs any force-removal intent against
the recovered saved configuration before replaying any later committed entries
from a legacy WAL. Peer reconciliation and FSM replay run against the resulting
configuration. A previously included entry cannot resurrect a force-removed
voter, and an uncommitted suffix cannot change membership on restart.

A legacy snapshot has no membership index and can already include changes
ahead of its snapshot index. On first open, Ledger keeps that configuration
and records the current durable commit as its baseline. This preserves legacy
force removals. A mismatch that had already survived a crash on a legacy
binary cannot be reconstructed from this baseline alone.

#### Force removal preempts consensus-based membership changes

Consensus-based membership changes (`AddLearner`, `RemoveNode`,
`PromoteLearner`, and `RefreshMembership`, which the leader's capability
activation reconciler calls on its own every second) hold the membership
coordinator lock until their ConfChange commits and applies. Without a quorum,
that commit never happens. The reconciler's context has no deadline, so before
preemption it could hold the lock indefinitely, and the emergency
`ForceRemoveNode`, the documented way to restore a quorum, queued behind it.

`retryConfChange` therefore acquires the lock with
`Coordinator.LockPreemptible`, and `ForceRemoveNode` acquires it with
`Coordinator.LockPreempting`. The force path does the following, in order:

1. If the lock is free, it takes it.
2. If a consensus-based change holds the lock, it cancels that change's context
   with `membership.ErrConfChangePreempted`. It cancels every preemptible holder
   it finds, including one that acquired the lock after a previous attempt.
3. It retries every 10 ms until it holds the lock or its own context ends.

The preempted call returns an error that wraps both
`ErrConfChangePreempted` and `context.Canceled`, so gRPC callers receive
`Unavailable` and may retry. Cancelling the caller does not remove its
ConfChange from the leader's log. Force removal shrinks the voter set, so the
leader alone may become a quorum and commit that entry right away, without a
waiter. Retrying the call reuses the existing idempotency checks.

Capability activation and drain hold the lock while they wait on
preconditions, then submit their own entry. They acquire it with
`Coordinator.LockPreemptibleUntilSubmit`, and stay preemptible until they
submit:

- A capability activation is preemptible while `AcquireClusterPolicy` waits
  for the membership barrier, an empty entry that needs a quorum to commit. It
  becomes non-preemptible when `AcquireClusterPolicy` returns, just before the
  activation is proposed. The lock then stays held until the submitted
  activation applies (see [capabilities](capabilities.md)), so the force path
  still waits for that apply. Without a quorum, that wait can block until the
  leader stops or loses leadership.
- `BeginDrain` and `EndDrain` are preemptible during the membership barrier,
  the preflight that queries every member, and their leader-readiness and
  applied-index waits. They call `submit` right before proposing the drain
  marker or release marker, and release the lock once that marker is queued.
  The queued marker, then the active drain, already rejects consensus-based
  membership changes with the maintenance-mode error, so the lock is not
  needed while the marker waits for consensus. Without that release, a drain
  that submitted just before a quorum loss would block the force removal that
  restores the quorum. A force removal during that wait changes the member
  set captured by the marker, so the operator's all-member drain certificate
  no longer matches and fails closed. A preempted drain
  returns `Unavailable`.

A preempted activation or drain returns `ErrConfChangePreempted` wrapping
`context.Canceled` without proposing anything; a barrier entry it already
proposed is empty and harmless if it commits later. `submit` and the
preemption take the same mutex, so an operation is either preempted before it
proposes or keeps the lock. The short `TryLock` holders (maintenance snapshots
and learner auto-promotion) are not preempted.

The force path checks its own context under the holder mutex before every
preemption attempt, so a force removal whose request already ended never
cancels another operation.

Preemption is leader-local admission behavior. It changes no Raft entry,
persisted format, or apply path, so mixed versions still apply committed
entries identically.

#### Force removal refuses a node targeted by an unapplied ConfChange

A ConfChange left in the leader's log can commit after a force removal: a
preempted call, a cancelled RPC, a learner auto-promotion, or an entry
inherited from a previous term. When that entry adds or promotes the
force-removed node, applying it puts the node back into the Raft configuration
and recreates its peer row while the removal tombstone remains. A promotion of
a dead learner would then cost the quorum the removal just restored.

Apply cannot skip such an entry: the force-removal tombstone stays local to the
leader until a snapshot carries it, so followers would apply the same entry
differently. `ForceRemoveNode` therefore checks before it writes its intent.
On the orchestrate goroutine, while holding the membership lock, it scans:

1. the WAL from the Raft applied index, which follows FSM application, to its
   last index, covering committed but unapplied entries from any term;
2. the entries of the Ready that `processReady` is persisting.

A ConfChange that RawNode holds but no Ready has carried yet is not readable.
`proposeConfChange` and the stepping of a `MsgApp` carrying a ConfChange set
`confChangeAwaitingReady`, and handing out the next Ready clears it. While it is
set, `ForceRemoveNode` keeps the lock and retries every 10 ms.

The unapplied tail can be large when the leader's FSM lags, and the Ready
being persisted can be large under write load. One orchestrate pass checks at
most four batches, taken first from the WAL and then from that Ready. A WAL
batch is one read with a 4 MiB target: the WAL returns the entry that crosses
it. A Ready batch holds at most 16Ki entries and targets 4 MiB of payload; its
first entry is always included, so one larger entry forms a batch of its own.
Outside a ConfChange, checking an entry costs only a type check. The batch
count per pass is a hard limit; the byte targets are not. The pass records the next index to check and returns;
`ForceRemoveNode` resubmits the command and the next pass resumes there, so
the Raft loop keeps running between passes. The entries below that index stay
valid while the term is unchanged, because a leader only appends to its log;
the same index cursor therefore skips Ready entries the WAL already returned.
A term change restarts the scan. `BenchmarkForceRemoveConflictPass` spends
the whole budget on 1 KiB WAL entries or on small Ready entries; on an Intel
i7-6700 one pass took about 1 ms for either source. Larger entries or slower
storage take longer. Only the pass that reaches the end
of the log writes the intent, in the same orchestrate pass as its last check.
The `raft.force_remove.conflict_scan.duration` histogram records each pass.

If an `AddNode` or `AddLearnerNode` entry targets the node, the call fails
with `ErrForceRemovePendingConfChange`, which gRPC maps to
`FailedPrecondition`. The error names the change type and log index.

Two other change types targeting the node do not block the call:

- A late `RemoveNode`: Raft ignores removing an absent member, and its
  tombstone uses the same `(nodeID, instanceID)` key, so only the
  informational reason changes.
- A late `UpdateNode`: Raft leaves the configuration unchanged. FSM apply still
  writes the peer row, but `finishReady` keeps a node absent from the live
  configuration out of the cache and transport, and startup drops the row
  through `ReconcileAgainstConfState`. WAL replay can rewrite that row through
  FSM apply after this reconcile, and `Rehydrate` would then load it into the
  cache and transport. After replay, `DropRemovedPeersAbsentFrom` therefore
  deletes every Pebble row that is absent from the durable ConfState when its
  exact identity has a removal tombstone, or when its node has a tombstone for
  another identity and no replayed `AddNode` or `AddLearnerNode` registered
  it. The second case covers a refresh that changed the instance ID: an
  `AddLearner` retry with a new identity queues an `UpdateNode`, and the
  tombstone names the identity at removal time. Replay records the nodes its
  entries added. Startup recovers logged membership before it reconciles
  peer rows. The cleanup keeps every other row.
  This cleanup runs only when startup replays
  the WAL. A node that synchronizes from a leader checkpoint instead replays
  its spool afterwards, and a late refresh in that spool can still rewrite the
  row before the post-install rehydration. Raft never counts that peer; the
  node may dial its dead address until it restarts. A checkpoint
  taken before that restart carries the row to followers, which may dial the
  dead address until they restart; Raft never counts it. Refusing instead could block recovery forever:
  a voter refreshes its own row after a restart, and if it dies before the
  refresh commits while the quorum depends on it, no other removal lets the
  refresh commit.

The refusal does not block recovery. Only promotions and learner additions are
refused. A promotion targets a learner, which does not count toward the quorum.
Force-removing the other unreachable voters makes the leader a quorum. The
pending promotion then commits and applies, and the target can be
force-removed afterwards.

#### Removing an absent node verifies the absence

A node absent from the configuration may still have a learner addition in the
leader's log, waiting for a quorum. The operator removes ordinals from the
highest down and deletes a Pod once its removal succeeds, so reporting such a
node as removed would let the addition commit later, for example after the
crashed voters are force-removed, and leave a learner without a Pod.

`RemoveNode` and `ForceRemoveNode` therefore run the same log scan for an
absent target while holding the membership lock. They return
`ErrForceRemovePendingConfChange` (`FailedPrecondition`) when an unapplied
`AddNode` or `AddLearnerNode` targets it, and succeed without any mutation
otherwise.

The consensus path checks locally first, so a pending addition fails fast even
without a quorum. A clean check could still come from a partitioned former
leader whose peers have since added the node, so it then confirms its
leadership with a quorum `ReadIndex`, waits until the read index and every entry
committed at the first check are applied locally, and checks again. The wait
also makes a removal of its own that committed just before the check write its
tombstone first. The force path stays leader-local: it is the emergency path
for a lost quorum and already trusts raw Raft leadership. Neither path returns
`ErrNodeNotInCluster` any more; servers before `v3.0.0-rc.7` returned it as
`NotFound`.

The check covers additions already in the leader's log. It does not fence a
node that has not asked to join yet: a Pending Pod with a fresh WAL can still
start and commit `JoinAsLearner` after its absence is verified and before the
operator reduces the StatefulSet replicas. The status-based check of earlier
releases has the same window.

Only a published release tag older than `v3.0.0-rc.7` selects the status-based
check for pod-0. For every other image reference, including development
builds, opaque tags, digests and untagged images, the operator requires
`remove-node` to succeed for each removed ordinal. A refusal or an exec error
keeps the replicas and PVCs. See the [operator scale-down contract](../../../../../misc/operator/README.md#overview).

### Why a Partition Cannot Commit Two Histories

A voter grants at most one vote per term, a candidate needs a majority to
become leader, and a log entry needs majority replication to commit. Any two
majorities intersect in at least one voter. Raft's voting and log-matching rules
therefore prevent two conflicting entries at the same log position from both
becoming committed, even if nodes on different sides of a partition temporarily
disagree about who the leader is.

Ledger v3 enables Raft `PreVote` but does not enable `CheckQuorum`. Consequently,
an isolated former leader may continue to report its local role as leader until
it hears from a higher term. It still cannot commit or acknowledge new writes,
and a `ReadOnlySafe` `ReadIndex` cannot complete without quorum confirmation.
That temporary role disagreement is not a split brain at the committed-state
level. Explicit `stale` reads intentionally bypass the quorum barrier and may
return an older local view. They should not be used when quorum-confirmed
freshness is required during a partition. All non-stale reads require a
successful `ReadIndex`, including reads served on the node that currently
reports itself as leader.

### Quorum and Failure Tolerance

For `N` voters, quorum is `floor(N/2) + 1` and the cluster tolerates at most
`floor((N-1)/2)` unavailable voters while continuing to write:

| Voters | Quorum | Unavailable voters tolerated |
|--------|--------|------------------------------|
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

An odd voter count is recommended because adding a voter to move from an odd to
the next even number does not increase failure tolerance. A two-voter cluster
does not create split brain; it simply loses write availability as soon as
either voter is unavailable.

Learners replicate the log but do not vote and cannot become leader. Nodes join
as learners and, by default, are promoted automatically once caught up. A
topology with one voter and two permanent learners can be maintained only by
disabling automatic promotion; it has a fixed writer in practice, but no write
availability after that voter fails. The normal three-node steady state is one
leader plus two follower voters, any caught-up voter being eligible to replace
the leader after a failure.

### Implementation Evidence

- The independent protocol references are the
  [Raft paper](https://raft.github.io/raft.pdf), which defines election safety,
  leader completeness, and state-machine safety, and its
  [TLA+ specification](https://github.com/ongardie/raft.tla).
- Ledger v3 uses [`go.etcd.io/raft/v3`](https://github.com/etcd-io/raft/tree/v3.7.0),
  with its safety properties and deterministic state-machine contract described
  in the [library README](https://github.com/etcd-io/raft/blob/v3.7.0/README.md).
- The [routed controller](../../../../../internal/bootstrap/controller_routed.go)
  sends writes to the current leader. The
  [Raft node configuration](../../../../../internal/infra/node/node.go) enables
  `PreVote` and leaves `CheckQuorum` disabled.
- Default live reads routed through `RoutedController.readCtrl` use
  `ReadOnlySafe` `ReadIndex`, wait for the returned commit index to be applied
  locally, and only then read Pebble. See
  [Linearizable Reads via ReadIndex](#linearizable-reads-via-readindex).
- Cluster bootstrap, learner registration, automatic voter promotion, and the
  gates an out-of-sync node keeps on serving while it may still vote and lead
  are detailed in [Cluster Lifecycle](../../../../ops/cluster-operations.md).

## Snapshots

### Why Snapshots?

Raft logs grow indefinitely. Snapshots allow:
- Compacting old logs
- Reducing recovery time after a failure
- Limiting disk usage

### Snapshot Creation

Snapshots are created automatically by a periodic background maintenance timer (`--maintenance-interval`, default 30s). On each tick, if `lastPersistedIndex` has advanced since the last snapshot, a new snapshot is created. The snapshot file is written and fsynced before its matching snapshot record is appended to the consensus WAL; only after both durable writes succeed is the new snapshot published in memory and eligible for compaction. If the WAL-record write fails, the file remains an orphan and the previous snapshot authority remains active so a later tick can retry without compacting against an unrecorded snapshot. WAL compaction is bounded by the minimum of the durable FSM cursor and the Raft `Applied` cursor (minus `CompactionMargin`), so an apply response still queued in the orchestrator cannot expose an election scan to `ErrCompacted`; a later tick compacts once RawNode acknowledges the batch. Pebble checkpoint creation is an independent maintenance step and may already have completed on the earlier tick.

#### Missing directories

`<wal-dir>/snap` is created at startup, so a write that finds it gone means it was removed underneath a running node. Two outcomes:

- **Only `snap/` is gone**: it is recreated (an error log plus an Antithesis assertion), because the etcd WAL is intact and a follower still needs the snapshot to catch up.
- **`<wal-dir>` itself is gone**: the node stops. That directory holds the etcd WAL segments, `WAL_CREATION_COMPLETED` and `INSTANCE_ID`, so etcd is fsyncing unlinked inodes and every acknowledgement since the removal is unrecoverable — the next restart would find no creation marker, rebuild an empty WAL and rejoin as a new member.

The two are told apart by a handle on `<wal-dir>` opened at startup and held for the life of the node. Every snapshot read, write and directory creation resolves from that handle rather than from the pathname, so a `<wal-dir>` that has been unlinked — including one replaced by another directory at the same path — fails the operation instead of resolving to a tree etcd does not hold open. The classification is taken from the failing operation itself, not only from the check that precedes it, so a removal landing mid-write is terminal too.

The handle follows the directory across a rename, which a restart does not: it reads the configured `--wal-dir` and finds neither the WAL nor the identity markers there. Each save therefore confirms, once the snapshot file is durable, that the configured path still resolves to the directory the handle holds, and reports a `<wal-dir>` that was moved away — or replaced after being moved — as the same terminal condition. The confirmation follows the write because reporting success is what lets the caller publish the snapshot: a move landing partway through must not be published as persisted.

A snapshot whose file fails to save for any other reason is not published: the WAL keeps reporting the previous snapshot, so the next maintenance tick retries at the same or a newer index.

### Snapshot Contents

A snapshot contains:
- Complete FSM state at a given index (all ledgers and their states)
- Metadata necessary to restore the state

### Restoring from a Snapshot

When a node joins the cluster or recovers after a failure:
1. It loads the most recent snapshot
2. It restores the FSM state from the snapshot
3. It applies log entries after the snapshot index
4. For each ledger, it syncs missing logs from the leader via gRPC streaming

## Failure Management

### Failure Types

#### Leader Failure

1. Followers detect the absence of heartbeat
2. A new election is triggered
3. A new leader is elected
4. The cluster continues to function

#### Follower Failure

1. The leader continues to function with other followers
2. The missing follower is marked as unreachable
3. When the follower returns, it synchronizes automatically

### Desynchronized Follower Detection

The Raft leader maintains a **progress tracker** for each follower that tracks:
- `Match`: The highest log index known to be replicated on this follower
- `Next`: The next log index to send to this follower

#### Detection Mechanism

```
Leader Progress Tracker:
┌────────────────────────────────────────────────────────────────────┐
│ Follower 2:  Match=950   Next=951   State=Replicate               │
│ Follower 3:  Match=100   Next=101   State=Probe       ← Behind!   │
└────────────────────────────────────────────────────────────────────┘
```

1. **Normal operation**: When a follower successfully receives `AppendEntries`, it returns success and the leader advances `Match` and `Next`

2. **Follower behind**: When `AppendEntries` fails (term mismatch or log inconsistency), the leader decreases `Next` and retries with earlier entries. The follower enters `StateProbe`.

3. **Follower too far behind**: If the required entries have been compacted from the WAL (index < compactIndex), the leader **cannot** send the missing entries.

During a process lifetime, snapshot creation does not itself make older retained
entries unavailable. The WAL exposes compaction index `C` as the matching point
at `FirstIndex()-1`: `Term(C)` remains readable and entries after `C` remain
available even when the latest snapshot index is newer. A follower at `C` must
therefore be caught up with `MsgApp`; `MsgSnap` is reserved for followers older
than the running leader's retained boundary. This separation is the operational
purpose of `CompactionMargin` and prevents routine maintenance from forcing a
full business-log synchronization for a follower that is only a few entries
behind (EN-1925). On restart, the latest durable snapshot becomes the new
compacted boundary; the previous process's catch-up margin is not reconstructed.

#### Snapshot Transfer (MsgSnap)

When a follower is too far behind for log replay, the leader sends a **MsgSnap** (InstallSnapshot) message:

```mermaid
sequenceDiagram
    participant Leader
    participant Follower as Follower (behind)
    
    Leader->>Leader: Check: follower.Next < compactIndex?
    Note over Leader: Yes → WAL entries no longer available
    
    Leader->>Follower: MsgSnap (latest WAL snapshot metadata, no payload)
    Note over Leader: Progress[follower] → StateSnapshot (replication paused)
    Leader->>Leader: finishReady: ReportSnapshot(follower, SnapshotFinish)
    Note over Leader: Progress[follower] → StateProbe

    Follower->>Follower: Apply snapshot to WAL
    Follower->>Follower: Enqueue checkpoint synchronization (async, out-of-band gRPC)
    Follower->>Leader: MsgAppResp (index = snapshot index)
    Note over Leader: Progress[follower] → StateReplicate

    Leader->>Follower: MsgApp from Match+1, or a fresh MsgSnap if compacted
```

Progress is leader-side state; the follower never sends `MsgSnapStatus`.
etcd/raft keeps a peer in `StateSnapshot` (all appends paused) until the
leader calls `ReportSnapshot` or receives an acknowledgement that leaves
`Match+1 >= firstIndex`. The acknowledgement only certifies the Raft snapshot:
checkpoint restoration may still be running. Two ordinary events defeat the second exit: the
`MsgSnap` is lost (peer down, stream reset), or the leader's maintenance
compacts past the sent snapshot before the acknowledgement arrives. Either
way the peer would receive no entry until the next leader change. The leader
therefore collects every outbound `MsgSnap` destination in `sendReadyMessages`
and reports `SnapshotFinish` for each from `finishReady` (the orchestrate
goroutine owns `rawNode`). Because `MsgSnap` carries no payload, handing it to
the transport is the send. The peer moves to `StateProbe`, so heartbeat
responses and acknowledgements resume probing, and a peer still behind the
compacted boundary gets a fresh snapshot.

#### Progress States

The leader tracks each follower's state:

| State | Description |
|-------|-------------|
| `StateProbe` | Follower's `Match` is unknown, sending one entry at a time |
| `StateReplicate` | Normal operation, pipeline enabled |
| `StateSnapshot` | Snapshot sent; appends paused until the leader reports it or an acknowledgement leaves `Match+1 >= firstIndex` |

#### Receiving a snapshot Ready

`Node.processReady` keeps these durability and mutation boundaries:

1. Skip `WAL.Append` for a Ready containing a snapshot. Writing its HardState
   to the old WAL could advance commit beyond the old log before replacement.
2. Ask the Applier to drain pending commits, interrupt conflicting maintenance,
   and enter `statusInstallingSnapshot` before changing snapshot/FSM state.
3. `WAL.ApplySnapshot` saves the full snapshot file and prepares a new WAL with
   the snapshot, this Ready's HardState and any entries after the
   snapshot. It syncs the new WAL before replacing the active `etcd/` directory.
   Startup resolves an interrupted directory replacement before WAL replay.
4. After the replacement is durable and the new WAL is readable, `ApplySnapshot` replaces its in-memory
   snapshot and cached entry window with the same suffix. An error before the
   directory switch leaves the old in-memory state; an error during the switch
   stops the node for restart recovery. Neither path acknowledges the Ready.
5. `Synchronizer.InstallSnapshot` records the expected snapshot index and resets
   caches. It does not install business data from the Raft message. Enqueue
   checkpoint synchronization, then release the Ready's messages and local
   storage responses.

The replacement uses the existing WAL record format and active directory path.
Live `LastIndex`, `Term` and `Entries` expose the same suffix that a reopened
WAL recovers. The old WAL is retained until the replacement has been synced;
the new WAL carries the persisted term and vote rather than deriving them from
the snapshot's log term. Ready processing stops before acknowledgement on any
persistence failure.

The replacement changes no wire or WAL record fields and requires no migration
of released RC state. Old and new voters remain interoperable during a rolling
upgrade. The WAL suffix is cluster-local Raft state; cross-cluster
restore continues to rebuild its independent Raft domain from the restored
complete business checkpoint.

#### Snapshot Synchronization Flow

The checkpoint is fetched from a donor the follower picks on each attempt:
the leader first, then the other voters in turn, never itself. The leader
can be unreachable, or resynchronizing itself after winning an election while
out of sync; a donor in that state refuses and the follower tries the next
one. See [Donor Selection](../../data-flows.md#donor-selection).

The `SynchronizeWithLeader` method handles the complex task of bringing the store up to date:

1. **Ledger reconciliation**: Compare FSM ledgers with store ledgers
   - Delete ledgers that exist in store but not in FSM
   - Register new ledgers that exist in FSM but not in store
2. **Log synchronization**: For each ledger, stream missing logs from the leader
3. **Store update**: Apply logs to bring balances and metadata up to date

#### Why Two-Level Synchronization?

The snapshot contains only the **FSM state** (ledger metadata, next IDs). After receiving a snapshot, the follower must also sync **business logs** from the leader's Store:

1. **Snapshot** → FSM state (lightweight, ~KB)
2. **gRPC StreamLogs** → Transaction logs per ledger (can be large, ~GB)

This two-level approach avoids embedding large transaction data in Raft snapshots.

See [Follower Synchronization](../../data-flows.md#follower-synchronization) for the detailed synchronization flow

#### Network Partition

If the cluster is partitioned:
- Under normal consensus membership, the partition with the majority continues to function
- Under normal consensus membership, the minority partition cannot elect a leader
- When the partition is resolved, nodes synchronize

Emergency force-removal bypasses this model; see
[Safety and Availability During Partitions](#safety-and-availability-during-partitions).

### Recovery

Recovery after failure is automatic:
- Nodes reconnect automatically
- Synchronization happens via logs or snapshots
- No manual intervention is required

## Performance and Optimizations

### Batching

Commands can be batched to improve throughput:
- Multiple commands in a single `AppendEntries`
- Reduction in the number of network messages
- Overall throughput improvement

### Pipeline

The system can pipeline requests:
- Send multiple `AppendEntries` before receiving confirmations
- Limited by `MaxInflightMsgs`

### Why v3 has no `leader` read selector

The product requirement is one predictable default for every non-stale live
read: the serving node must confirm a quorum-backed horizon before it opens the
state snapshot, whether that node currently reports itself as leader or
follower. Routing to the perceived leader is only a location preference; it is
not a consistency proof. With `CheckQuorum` disabled, an isolated former leader
can temporarily keep its local leader role and serve old local state if that
route shortcuts `ReadIndex`.

Before `v3.0.0-rc.1`, EN-1946 removed the `x-consistency: leader` selector
instead of preserving that ambiguous contract. The default route always uses
`ReadIndexAndWait`; `stale` remains the sole explicit opt-out and says exactly
that it skips quorum confirmation.

Alternatives considered:

- Retain and document `leader`: rejected because a placement hint that can
  weaken freshness contradicts the common non-stale contract.
- Reinterpret `leader` to route and then perform `ReadIndex`: rejected because
  it duplicates the default guarantee while concentrating read load and keeping
  a selector with no distinct semantic value.
- Keep the shortcut unchanged: rejected because an isolated former leader can
  return stale data under a mode callers reasonably read as authoritative.

Validation is split at the contract boundaries:
`TestExtractConsistency_LeaderIsNotSupported` proves the old token cannot
select a weaker path, routed-controller tests prove local default reads obtain
and propagate the `ReadIndex` horizon, and
`TestRoutedController_FinishLeaderFallback` proves a failed follower barrier
cannot turn into an unbarriered local read if leadership moves during fallback.

### Linearizable Reads via ReadIndex

Default live reads routed through `RoutedController.readCtrl` use the etcd/raft
**ReadIndex** mechanism to establish a linearizable applied-state horizon on any
node that can reach a quorum. Reads served directly from the FSM-backed Pebble
state are linearizable at that horizon; independently asynchronous secondary
indexes need their own progress barrier:

1. The caller invokes `Node.ReadIndexAndWait(ctx)`.
2. `ReadIndex` sends a `ReadIndex` request through the Raft orchestrate loop. The leader confirms it is still the leader by exchanging heartbeats with a quorum of peers (the `ReadOnlySafe` mode, which is the default).
3. The leader responds with the current **commit index** via `rd.ReadStates`.
4. `WaitForApplied` blocks until the local FSM has applied entries up to that commit index (using a `sync.Cond` that broadcasts after each `lastPersistedIndex.Store()`).
5. The caller opens a local main-store snapshot, reads its durable applied
   index `H`, and verifies that `H` covers the returned commit index `R`.
6. If the query uses an asynchronous projection, it waits for that projection's
   independent Raft certificate to cover fixed `H`.
7. The certificate is re-read from the projection snapshot used by the query;
   the wait never follows the moving store head.

**Request identity across restarts**:

Each invocation uses a fresh random UUID as its opaque request context. The
pending-read map keys the complete context; an unknown, malformed, duplicate,
or earlier invocation's response cannot complete another waiter. A term check
alone is insufficient: an unchanged leader can retain an outstanding read at
index `C` across a follower restart, then return that certificate after a later
write at `D > C` completes. Reusing a process-local counter would let a new read
accept `C`. Request identities must therefore remain distinct across process
incarnations, even with the same persisted member identity, leader, and term.
Only the matching fresh certificate can release the waiter, after which the
existing local applied-index barrier still must complete.

The UUID is transient correlation state generated outside FSM apply. It adds
constant work per read and increases the context from eight to sixteen bytes;
lookup and retained state remain constant per pending request. No business
state, audit record, Raft entry encoding, snapshot, or backup format changes.

During a rolling upgrade, older etcd/raft peers echo the opaque context bytes
without decoding them, so they can certify upgraded callers. Upgraded callers
ignore delayed legacy contexts. Older callers remain susceptible to counter
reuse until their process is upgraded. The public API and frozen service
protocol revision are unchanged; no persisted-state migration is required.

**Benefits**:
- **Linearizable reads on leaders, followers, and caught-up learners** that can reach quorum
- **Read load distributed** across the cluster in the normal local path
- **No gRPC forwarding in the normal local path** (lower latency than routing to the leader)
- **No stale FSM-backed results in linearizable mode** for reads whose serving
  data and indexes are aligned with the applied-state horizon

**Consistency and routing exceptions**:
- `x-consistency: stale` bypasses `ReadIndex` and reads the local store directly;
  it may return an older view, but any projection it uses is still aligned to
  the fixed applied index of that local main-store snapshot.
- If a non-leader node is syncing or cannot complete its local barrier,
  `RoutedController` can transparently retry the read against the leader. The
  forwarded attempt can still fail when the leader is unavailable. If
  leadership moves local between the failed barrier and leader resolution, the
  router returns the barrier failure rather than serving the newly local
  controller without a successful `ReadIndex`.
- A `ListAuditEntries` filter that contains any field other than `seq` resolves
  through the independently asynchronous audit index. It waits for the audit
  projection's Raft certificate to cover the fixed main-store horizon and
  compiles the filter from that verified audit snapshot. Unfiltered listings
  and conjunctions made only of `seq` bounds scan the authoritative audit zone
  directly and do not wait for the projection. Checkpoint creation waits for
  both read and audit certificates before publishing readiness.
- `GetLedgerStats` has mixed provenance. `transactionCount` and `logCount` are
  FSM-backed, while `postingCount`, `revertCount`,
  `numscriptExecutionCount`, `referenceCount`, `ephemeralEvictedCount`,
  `transientUsedCount`, and `volumeCount` come from the per-replica asynchronous
  usagestore. `GetTemplateUsage` is entirely usagestore-backed. A completed
  ReadIndex does not advance either usage projection, so those values may lag;
  see the [usagebuilder pipeline](../usage/usagebuilder.md).
- `Apply` is a write rather than a read and is always routed to the node
  currently considered leader; successful completion still requires Raft
  consensus.

**Fallback during sync**:
- If the node is still syncing (restoring a snapshot or replaying spool), `ReadIndexAndWait` returns `ErrNodeSyncing`.
- The `RoutedController` catches this and transparently forwards the read to the leader via gRPC; if the leader cannot be reached, the request returns an error.

**Error handling**:
- On leadership loss, all pending ReadIndex requests are failed immediately.
- Context cancellation is respected throughout the ReadIndex+WaitForApplied pipeline.

**Key files**: `internal/infra/node/read_index.go`, `internal/infra/state/machine.go` (`WaitForApplied`), `internal/bootstrap/controller_routed.go`.

## Next Steps

To deepen your understanding:

1. [Cluster Lifecycle](../../../../ops/cluster-operations.md) - Bootstrap, join, synchronization, and learner promotion
2. [Ledgers](../../data-model.md) - How ledgers are managed
3. [Storage and Persistence](../storage/storage.md) - Raft storage implementation
4. [Data Flows](../../data-flows.md) - Detailed Raft operation flows
5. [gRPC Connections](../api/grpc-connections.md) - Transport layer, reconnection strategies, and rolling deployment optimizations
