# Data Flows

This document describes in detail the data flows for the main system operations.

## Ledger Creation

### Overview

Ledger creation is a distributed operation that goes through the single Raft group.

### Complete Flow

```mermaid
sequenceDiagram
    participant Client
    participant API as gRPC/HTTP Server
    participant Ctrl as Routed Controller
    participant Admission
    participant FSM as FSM

    Client->>API: Apply(CreateLedger)
    API->>Ctrl: Apply()

    alt Node is leader
        Ctrl->>Admission: Admit()
        Admission->>FSM: Propose via Raft
        FSM->>FSM: Validate Name is Unique
        FSM->>FSM: Create ledger attributes and boundaries
        FSM-->>Admission: LedgerInfo
    else Node is Follower
        Ctrl->>Ctrl: Forward via gRPC (to leader)
        Note over Ctrl: Same as leader path
    end

    Ctrl-->>API: ApplyResponse
    API-->>Client: Response
```

### Detailed Steps

1. **Request Reception**
   - The gRPC/HTTP server receives the Apply request
   - Validates the request
   - The routed controller checks if the node is the leader

2. **Leader Verification**
   - The routed controller checks if it is the leader
   - If not leader, identifies the leader and forwards the request via gRPC

3. **Command Proposal**
   - Admission prepares a proposal containing a `CreateLedgerOrder`
   - The command is proposed to the Raft group
   - The command is replicated to all followers

4. **FSM Application**
   - The FSM receives the committed command
   - Validates the ledger name is unique
   - Creates ledger attributes and boundaries with initial sequence numbers

5. **Persistence**
   - The FSM stages ledger attributes, boundaries, and initial metadata through its covered cache scope
   - The apply pipeline persists these projections together with the creation log and audit outcome

## Transaction Creation

### Overview

Transaction creation goes through the single Raft group.

### Complete Flow

```mermaid
sequenceDiagram
    participant Client
    participant API as gRPC/HTTP Server
    participant Ctrl as Routed Controller
    participant Admission
    participant FSM as FSM
    participant Store as Pebble Store

    Client->>API: Apply(CreateTransaction)
    API->>Ctrl: Apply()

    alt Node is leader
        Ctrl->>Admission: Admit()
        Note over Admission: Preload volumes from cache/store
        Admission->>FSM: Propose via Raft
        FSM->>FSM: Process transaction + Generate IDs
        FSM->>Store: Commit batch (log + attributes)
        Note over FSM,Store: Logs persisted during apply
        FSM-->>Admission: Log
    else Node is Follower
        Ctrl->>Ctrl: Forward via gRPC (to leader)
        Note over Ctrl: Same as leader path
    end

    Ctrl-->>API: ApplyResponse
    API-->>Client: Response
```

### Detailed Steps

1. **Admission**
   - Validates request structure and prepares declared coverage and preload
   - Builds a proposal containing the accepted transaction order
   - Submits the proposal to Raft

2. **Committed execution**
   - The FSM resolves idempotency before executing new business orders
   - Business handlers validate and execute postings or Numscript using covered
     cache access; they do not read balances directly from Pebble
   - Successful execution assigns log and transaction IDs and updates volumes
     and transaction state

3. **Persistence and response**
   - The apply pipeline persists the logs, primary projections, and audit outcome
   - The result returns through admission and the routed controller

See [the admission pipeline](subsystems/admission/pipeline.md) and
[the FSM contract](subsystems/fsm/) for the precise validation boundary.

## Raft Replication

### Overview

All writes are replicated via the Raft protocol to guarantee consistency.

### Replication Flow

```mermaid
sequenceDiagram
    participant Client
    participant Leader as Leader Node
    participant Follower1 as Follower Node 1
    participant Follower2 as Follower Node 2
    participant FSM as FSM

    Client->>Leader: Write Request
    Leader->>Leader: Append to Local Log (WAL)
    Leader->>Follower1: AppendEntries RPC (term, entries)
    Leader->>Follower2: AppendEntries RPC (term, entries)

    Follower1->>Follower1: Validate Term & Append to WAL
    Follower1-->>Leader: Success

    Follower2->>Follower2: Validate Term & Append to WAL
    Follower2-->>Leader: Success

    Leader->>Leader: Majority Confirmed (Commit)
    Leader->>FSM: Apply Entry
    FSM-->>Leader: Result
    Leader-->>Client: Response

    Note over Follower1,Follower2: Followers apply entry<br/>after commit notification
```

### Detailed Steps

1. **Command Reception**
   - The leader receives a write command
   - The command is serialized to protobuf
   - A Raft entry is created

2. **Append to Local Log**
   - The entry is added to the leader's local log
   - The entry is written to the WAL
   - The WAL is synchronized on disk

3. **Replication to Followers**
   - The leader sends `AppendEntries` to all followers
   - Each follower validates the term
   - Each follower appends the entry to its local log

4. **Commit**
   - When a majority confirms, the leader commits the entry
   - The entry is marked as committed
   - The commit index is updated

5. **Application**
   - Committed entries are applied to the FSM
   - The FSM processes the command and updates the state
   - The result is returned to the client

## Follower Synchronization

### Overview

When a follower joins the cluster or recovers after a failure, it may need a checkpoint from another member. Recovery combines:
1. **Checkpoint transfer** via SnapshotService gRPC when the local main store cannot recover from its retained state
2. **Committed-entry replay** from the WAL and Spool to advance the installed store

> **🔗 Raft Mechanics**: The synchronization is triggered when the Raft leader detects that a follower is too far behind (entries have been compacted from the WAL). The leader then sends a **MsgSnap** message containing the FSM snapshot. See [Desynchronized Follower Detection](subsystems/consensus/raft-consensus.md#desynchronized-follower-detection) for details on how Raft detects and handles this scenario.

### Node Synchronization State Machine

The **Applier** (owned by the Node) manages the synchronization process through four statuses and a separate gating reason. For the complete cluster lifecycle (bootstrap, join, synchronization, and learner promotion), see [Cluster Lifecycle](../../ops/cluster-operations.md).

| Status | Value | Description |
|--------|-------|-------------|
| `statusNormal` | 0 | Normal operation: committed entries applied directly to FSM (pipelined) |
| `statusGated` | 1 | Background work gates apply: entries spooled. `gatingReasonSyncing` identifies donor synchronization; `gatingReasonQueryCheckpoint` identifies query-checkpoint creation. |
| `statusOutOfSync` | 2 | Store behind the WAL snapshot, or fresh member without a durable cluster configuration: waiting for the next donor attempt |
| `statusInstallingSnapshot` | 3 | Leader snapshot being installed by processReadies: entries spooled, unspool skipped |

#### State Transitions

```mermaid
stateDiagram-v2
    [*] --> statusNormal: store ready
    [*] --> statusOutOfSync: donor checkpoint required
    statusNormal --> statusGated: create query checkpoint
    statusOutOfSync --> statusGated: fetch donor checkpoint
    statusGated --> statusNormal: task and spool replay complete
    statusGated --> statusOutOfSync: synchronization failed
    statusNormal --> statusInstallingSnapshot: install Raft snapshot
    statusInstallingSnapshot --> statusNormal: store covers snapshot
    statusInstallingSnapshot --> statusOutOfSync: donor checkpoint required
```

Periodic Raft snapshot maintenance synchronizes Pebble's WAL and runs without
this query-checkpoint creation gate.

#### Synchronization Trigger

An out-of-date store or a fresh member without durable cluster membership
starts out of sync. On an incoming `MsgSnap`, the node first installs the WAL
snapshot and restores FSM metadata, then determines whether the main store
needs a donor checkpoint. An out-of-sync node follows these steps:

1. `processReady` chooses a preferred donor and enqueues synchronization.
2. The applier drains its pending commit, stores `gatingReasonSyncing`, then
   enters `statusGated` and starts the background task.
3. The task tries complete donor sessions until it installs an acceptable
   Pebble checkpoint. A fresh member requires committed cluster membership.
4. Successful synchronization replays the spooled suffix before normal apply
   resumes. An unsuccessful synchronization returns to `statusOutOfSync`.

#### Donor Selection

The node rotates its preferred donor through the known leader and then the
other voters in ascending ID order, excluding itself. Node-level retry attempts
are at least `syncRetryInterval` (1s) apart; the counter resets after returning
to `statusNormal` or installing a new `MsgSnap`.

Within one background task, the applier tries that preferred donor followed by
other members from the WAL-owned membership snapshot, in deterministic order.
The fetcher probes readiness before requesting a checkpoint and can fall back
to another donor between sessions. It resets staging and progress before
changing donors. Local staging or restore errors stop recovery rather than
being hidden by donor fallback. See the
[session and donor-fallback contract](subsystems/storage/follower-sync.md#donor-fallback).

An elected leader may itself be out of sync and unable to serve a checkpoint.
A donor must have a checkpointable store covering the requester's minimum
applied index; committed entries are identical across replicas. Readiness
probes and `PrepareSnapshot` enforce that boundary.

#### Entry Processing During Sync

While synchronization is in progress (`status != statusNormal`), entry processing behaves differently. In [`Applier.Run`](../../../internal/infra/node/applier.go), normal work reaches `applyDecodedEntriesToFSM`, which feeds the pipelined apply path. In a non-normal state, the applier releases the unused decoded proposals, drains any pending commit, and calls `Spool.AppendCommittedEntries` with the raw entries. It checks each error before continuing and sends the local Raft apply responses after successful spooling.

In normal mode, the Applier uses a pipelined approach: `PrepareEntries()` (CPU-bound: process orders, build Pebble batch) runs immediately while the previous batch's `CommitPreparedBatch()` (I/O-bound) completes in a dedicated committer goroutine. At most one commit is in-flight at a time. Before switching to spool mode, the Applier drains any pending commit to ensure consistency.

The `processReadies` goroutine submits entries asynchronously via `node.applier.Submit()`, allowing WAL writes to overlap with FSM application across consecutive Ready cycles. This ensures that new Raft entries committed during synchronization are not lost -- they are buffered in the Spool.

#### Elections While Out of Sync

A node whose store is behind still holds a complete, durable Raft log, and
elections are decided on the log alone. `rawNode.Tick()` therefore keeps
firing during gated synchronization and in `statusOutOfSync` (`shouldTickRaft`): the node
times out, votes, campaigns, and may win. Withholding its ticks would be
unsafe for availability, not for consistency: when the voters holding the
newest log are the resynchronizing ones, no candidate with an older log can
win, and a cluster whose out-of-sync voters never campaign stays leaderless
with every node up. Only `statusInstallingSnapshot`, the short window in which
`processReadies` rewrites the WAL snapshot, pauses the clock.

What needs the store is gated on its own:

1. **Admission** waits for `leaderReady`, which completes only once the FSM has applied the new leader's no-op entry. An out-of-sync leader admits nothing until its checkpoint sync and spool replay are done.
2. **ReadIndex** refuses while the node is syncing or out of sync.
3. **MsgTimeoutNow rejection**: if a leader tries to transfer leadership to a node outside `statusNormal` via `TransferLeadership`, the `MsgTimeoutNow` message is silently dropped.
4. **Maintenance snapshots** wait for `LastPersistedIndex` to move, so an out-of-sync node never compacts entries it has not applied.
5. **Event sinks and mirrors** start on `LeaderReadyEvent`, behind the same gate as admission, so their managers read sink and mirror config from a current store. Leadership loss stops them at once.
6. **Membership changes** wait for `leaderReady` before proposing (`retryConfChange`), and automatic promotion skips its tick until then, so their membership and capability checks run after local leadership recovery. Force removal, the no-quorum recovery path, is not gated.

#### Sync Completion

When background synchronization succeeds, the maintenance task replays the
spool to its captured watermark, sends a successful `gatingResult`, and closes
`gatingTerminated`. The `Applier` goroutine receives that result and calls
`unspoolAndResume`. It replays the remaining spooled entries, sets
`statusNormal`, then prunes the applied spool entries. A final prune error
terminates the applier after the status change. A failed synchronization result
instead returns the node to `statusOutOfSync` without resuming normal apply.

#### Complete Timeline

```mermaid
sequenceDiagram
    participant Node as processReadies
    participant Applier as Applier goroutine
    participant WAL
    participant Spool
    participant FSM
    participant Store
    participant Donor as Donor (gRPC)

    Note over Applier: Store behind snapshot at startup
    Applier->>Applier: status = OutOfSync
    Note over Node: Ready picks a donor (leader first)
    Applier->>Applier: status = Syncing
    Applier->>Applier: Start background task

    par Background Sync
        Applier->>FSM: SynchronizeWithLeader()
        FSM->>Donor: Fetch Pebble checkpoint (SnapshotService gRPC)
        Donor-->>FSM: Checkpoint stream
        FSM->>Store: Restore checkpoint
        FSM-->>Applier: Sync complete
        Applier->>Spool: ReplayUntil(watermark)
        Spool-->>FSM: Apply spooled entries
        Applier->>Applier: send successful gatingResult, close channel
    and Normal Raft Operations (overlapped WAL + FSM)
        Note over Node: New entries committed
        Node->>WAL: Append entries
        Node->>Applier: Submit(entries)
        Applier->>Spool: AppendCommittedEntries()
        Note over Spool: Entries buffered
    end

    Applier->>Applier: Receive successful gatingResult
    Applier->>Applier: unspoolAndResume()
    Applier->>Spool: ReplayUntil()
    Applier->>Applier: status = Normal
    Applier->>Spool: Prune()
    Applier->>FSM: Apply directly
```

### The Spool

The **Spool** is a temporary buffer that stores committed Raft entries that haven't been applied to the FSM yet. It acts as a staging area between Raft consensus and FSM application.

#### Purpose

1. **Decoupling**: Separates the Raft commit path from the FSM apply path
2. **Disk buffering**: Retains committed entries while apply is gated; restart recovery uses the WAL and main store, not the previous spool
3. **Bounded replay**: Startup replays committed WAL entries beyond the main-store frontier. A running synchronization task replays its current Spool after checkpoint installation. Compacted history is supplied by a checkpoint.
4. **Efficient catch-up**: Followers can catch up from a known watermark position

#### How It Works

```
┌─────────────────────────────────────────────────────────────────────┐
│                          Raft Node                                   │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  processReadies goroutine:          Applier goroutine:              │
│                                                                      │
│  ┌──────────┐  Submit()  ┌──────────┐   apply    ┌──────────┐     │
│  │   WAL    │ ─────────► │ Applier  │ ─────────► │   FSM    │     │
│  └──────────┘            └──────────┘            └──────────┘     │
│                                │                                    │
│                          (if gating)                                │
│                                │                                    │
│                          ┌──────────┐                               │
│                          │  Spool   │                               │
│                          └──────────┘                               │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

1. **Append**: When Raft commits entries, they are appended to the Spool via `AppendCommittedEntries()`
2. **Watermark**: `End()` returns the current position (segment ID + offset) for replay bounds
3. **Replay**: `ReplayUntil()` replays entries from the cached read position to the watermark
4. **Prune**: Old segments are pruned when all entries have been applied

For detailed implementation, see [Spool Technical Documentation](subsystems/storage/spool.md).

### Recovery order

Startup first resets the previous process’s Spool. Recovery uses the local main
store when it is usable, then replays committed WAL entries beyond its applied
index. When a
checkpoint is needed, the node installs a donor's Pebble checkpoint and replays
the retained committed suffix. It does not repair business state by streaming
individual per-ledger logs. See [follower synchronization](subsystems/storage/follower-sync.md).

## Snapshot Creation

`--maintenance-interval` controls periodic Raft snapshot creation and WAL
compaction. The snapshot carries the index, term, and membership frontier.
The node synchronizes Pebble's WAL before publishing an advanced Raft
snapshot. For the ordering and the lifecycle of the separate Pebble images,
see [storage snapshot creation](subsystems/storage/storage.md#snapshot-creation).

## WAL Compaction

### Overview

WAL compaction is a critical mechanism that removes old log entries to prevent unbounded storage growth. It is tightly coupled with snapshots.

### How Compaction Works

```
Before Compaction:
┌─────────────────────────────────────────────────────────────────────┐
│ WAL: [Entry 1] [Entry 2] ... [Entry 1000] [Entry 1001] ... [Entry N]│
│                              ↑                                       │
│                     Snapshot at index 1000                          │
└─────────────────────────────────────────────────────────────────────┘

After Compaction:
┌─────────────────────────────────────────────────────────────────────┐
│ WAL: [Entry 1001] [Entry 1002] ... [Entry N]                        │
│      ↑                                                               │
│      First entry after snapshot                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### Compaction Trigger

Compaction is triggered automatically after a snapshot is created:

1. A snapshot is created at index `N`
2. The system keeps a **compaction margin** (configurable via `CompactionMargin`)
3. The safe frontier is `min(snapshot index, FSM.LastPersistedIndex,
   RawNode.Applied)`; `RawNode.Applied` advances only after the orchestrator
   steps the `MsgStorageApplyResp` for the FSM batch. Entries before
   `safe frontier - CompactionMargin` are deleted from the WAL
4. Old WAL segment files are removed

### Compaction Margin

The compaction margin (`CompactionMargin` in configuration) determines how many entries are kept before the snapshot index:

```
snapshotIndex = 1000
fsmPersisted = 1000
raftApplyAck = 920
compactionMargin = 100
safeFrontier = min(1000, 1000, 920) = 920
compactIndex = 920 - 100 = 820

→ Entries 1-820 are deleted
→ Entries 821-1000 are kept (margin plus the unapplied Raft interval)
→ Entries 1001+ are the new entries
```

**Why keep a margin?**
- Allows followers slightly behind to catch up without needing a full snapshot transfer
- Keeps entries available while the orchestrator has not yet acknowledged FSM application
- Provides a safety buffer in case of partial replication failures

### Implications for Recovery

Because old WAL entries are compacted:

1. **A node cannot recover from the beginning of time** - it must use snapshots
2. **Late-joining nodes** receive the latest snapshot + recent WAL entries
3. **Very late followers** (behind the compaction point) must receive a full snapshot from the leader

### Configuration

For an operator-managed `Cluster`, configure the Raft settings under `spec`:

```yaml
spec:
  raft:
    maintenanceInterval: "30s"  # Periodic maintenance interval (Raft WAL snapshots and compaction)
    compactionMargin: 1000      # Minimum WAL entries retained after compaction for follower catch-up
```

**Recommendations**:
- `maintenanceInterval` controls how often snapshots and compaction occur; shorter intervals reduce recovery time but increase I/O
- `compactionMargin` should be at least 1-2x the typical replication lag
- Larger margins use more disk but allow slower followers to catch up
- Smaller margins save disk but may force more snapshot transfers

## Request Forwarding

### Overview

**Write requests** (`Apply`) are always routed to the node currently
considered leader. Live reads normally use the ReadIndex mechanism (see below).
The unreleased v3 `x-consistency: leader` selector was removed by EN-1946;
callers choose between the default linearizable route and an explicit `stale`
local read.

### Forwarding Flow

```mermaid
sequenceDiagram
    participant Client
    participant Follower
    participant ConnectionPool
    participant Leader
    participant FSM

    Client->>Follower: Apply(write request)
    Follower->>Follower: Check IsLeader()
    Follower->>Follower: Find leader ID

    Follower->>ConnectionPool: Get Connection(leaderID)
    ConnectionPool-->>Follower: gRPC Connection

    Follower->>Leader: Forward Request (gRPC)
    Leader->>Leader: Process Request
    Leader->>FSM: Apply Command
    FSM-->>Leader: Result
    Leader-->>Follower: Response

    Follower-->>Client: Response
```

### Error Handling

If the leader is not available:

1. The follower detects `GetLeader() == 0`
2. An `ErrNoLeader` error is returned
3. The HTTP handler returns `503 Service Unavailable`
4. The header `Retry-After: 1` is added
5. Clients should retry according to their SDK and retry policy; reuse an idempotency key for writes whose outcome is unknown

## Linearizable Read (ReadIndex)

### Overview

Live reads routed through `RoutedController.readCtrl` in the default consistency
mode use the Raft **ReadIndex** mechanism. For FSM-backed data and secondary
indexes aligned to the applied-state horizon, this provides linearizable reads
on any quorum-connected node without forwarding data to the leader. Explicit
consistency modes and endpoint-specific paths are documented under
[consensus exceptions](subsystems/consensus/raft-consensus.md#linearizable-reads-via-readindex).

### ReadIndex Flow

```mermaid
sequenceDiagram
    participant Client
    participant AnyNode as Any Node (Leader or Follower)
    participant RaftLeader as Raft Leader
    participant Quorum as Quorum Peers
    participant FSM as Local FSM
    participant Store as Local Pebble Store

    Client->>AnyNode: Read Request (e.g. GetAccount)
    AnyNode->>AnyNode: ReadIndexAndWait(ctx)

    Note over AnyNode,RaftLeader: Step 1: ReadIndex
    AnyNode->>RaftLeader: ReadIndex(rctx)
    RaftLeader->>Quorum: Heartbeat (confirm leadership)
    Quorum-->>RaftLeader: Ack
    RaftLeader-->>AnyNode: ReadState{Index: commitIndex}

    Note over AnyNode,FSM: Step 2: WaitForApplied
    AnyNode->>FSM: WaitForApplied(commitIndex)
    FSM->>FSM: Wait until lastPersistedIndex >= commitIndex
    FSM-->>AnyNode: OK

    Note over AnyNode,Store: Step 3: Local Read
    AnyNode->>Store: Read from Pebble
    Store-->>AnyNode: Data
    AnyNode-->>Client: Response (linearizable)
```

### Key Properties

- **Linearizable for aligned state**: The read reflects all writes committed
  before the ReadIndex call when its serving data and indexes share the applied
  horizon
- **Distributed**: Any node can serve reads, not just the leader
- **Efficient normal path**: No data forwarding via gRPC, only a lightweight
  heartbeat round-trip
- **Context-aware**: Respects deadlines and cancellation throughout

## Bulk Operations

### Overview

HTTP bulk operations send multiple actions for the ledger in the URL path.
Use gRPC `Apply` or HTTP `POST /v3/_/apply` batches when an atomic operation
must span multiple ledgers.

> **📋 Related**: See [Global Log Architecture](subsystems/consensus/global-log.md) for details on how the global log enables cross-ledger atomic operations.

### Sequential Bulk Flow

```mermaid
sequenceDiagram
    participant Client
    participant BulkHandler
    participant RaftNode
    participant FSM

    Client->>BulkHandler: POST /v3/{ledger}/bulk
    BulkHandler->>BulkHandler: Parse Elements

    loop for each element
        BulkHandler->>RaftNode: Apply(action)
        RaftNode->>FSM: Raft Command (single action)
        FSM-->>RaftNode: Result
        RaftNode-->>BulkHandler: Log
    end

    BulkHandler-->>Client: Results
```

### Atomic Bulk Flow

When `atomic=true`, all operations for the path ledger are sent as one Raft
proposal. Explicit skippable reasons still follow the requested failure policy:

```mermaid
sequenceDiagram
    participant Client
    participant BulkHandler
    participant RaftNode
    participant FSM

    Client->>BulkHandler: POST /v3/{ledger}/bulk?atomic=true
    BulkHandler->>BulkHandler: Parse All Elements
    BulkHandler->>RaftNode: Apply(action1, action2, ..., actionN)
    Note over RaftNode,FSM: Single Raft Command with N actions
    RaftNode->>FSM: Raft Command (all actions)
    alt All complete under the skip policy
        FSM-->>RaftNode: N Logs (consecutive sequences)
        RaftNode-->>BulkHandler: Success
        BulkHandler-->>Client: All Results (success)
    else An unhandled business failure occurs
        FSM-->>RaftNode: Error
        RaftNode-->>BulkHandler: Error
        BulkHandler-->>Client: All Results (error)
    end
```

### Bulk Options

- **continueOnFailure**: Continue even if an operation fails (sequential mode only)
- **atomic**: Submit the path ledger’s actions as one batch; unhandled business failures roll back its business effects

## Next Steps

To deepen your understanding:

1. [Raft Consensus](subsystems/consensus/raft-consensus.md) - Details on Raft replication
2. [Storage and Persistence](subsystems/storage/storage.md) - How data is persisted
3. [API and Interfaces](subsystems/api/http-api.md) - API endpoint documentation
4. [Spool](subsystems/storage/spool.md) - Technical details of the Spool component
