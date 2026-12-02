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
        FSM->>FSM: Create LedgerState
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
   - The leader creates a `CreateLedgerCommand`
   - The command is proposed to the Raft group
   - The command is replicated to all followers

4. **FSM Application**
   - The FSM receives the committed command
   - Validates the ledger name is unique
   - Creates a new LedgerState with initial sequence numbers

5. **Persistence**
   - The ledger state is stored in the FSM's in-memory map
   - A snapshot can be created if necessary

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

1. **Ledger Verification**
   - The system checks the ledger exists in the FSM state
   - Retrieves the ledger's current state

2. **Transaction Validation**
   - Validates postings (valid accounts, positive amounts)
   - Checks balances (if necessary) from Store
   - Verifies the idempotency key
   - Executes script if present

3. **Command Proposal**
   - Creates a `CreateLogCommand` with the transaction data
   - Proposes to the Raft group
   - Replicates to all nodes in the group

4. **FSM Application**
   - The FSM generates the next log ID and transaction ID for this ledger
   - The log is written to the Store
   - Balances are updated

5. **Response Return**
   - The created transaction is returned to the client
   - Includes transaction ID, timestamp, etc.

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

When a follower joins the cluster or recovers after a failure, it must synchronize with the leader. This process involves two levels of synchronization:
1. **Raft log synchronization** via the Spool (committed but not yet applied entries)
2. **Business log synchronization** via gRPC streaming (per-ledger transaction logs)

> **🔗 Raft Mechanics**: The synchronization is triggered when the Raft leader detects that a follower is too far behind (entries have been compacted from the WAL). The leader then sends a **MsgSnap** message containing the FSM snapshot. See [Desynchronized Follower Detection](subsystems/consensus/raft-consensus.md#desynchronized-follower-detection) for details on how Raft detects and handles this scenario.

### Node Synchronization State Machine

The **Applier** (owned by the Node) manages the synchronization process through a four-state machine. For the complete cluster lifecycle (bootstrap, join, synchronization, and learner promotion), see [Cluster Lifecycle](../../ops/cluster-operations.md).

| Status | Value | Description |
|--------|-------|-------------|
| `statusNormal` | 0 | Normal operation: committed entries applied directly to FSM (pipelined) |
| `statusSyncing` | 1 | Pebble checkpoint fetch from leader in progress: entries spooled |
| `statusSnapshotting` | 2 | Local checkpoint creation in progress (QueryCheckpoint): entries spooled |
| `statusOutOfSync` | 3 | Store behind the WAL snapshot, or fresh member without a durable cluster configuration: waiting for the next donor attempt |
| `statusInstallingSnapshot` | 4 | Leader snapshot being installed by processReadies: entries spooled, unspool skipped |

#### State Transitions

```
                    ┌────────────────────────────────────────────┐
                    │                                            │
                    ▼                                            │
             ┌─────────────┐                                    │
  startup ──►│ statusNormal │◄──────────────────────┐           │
             └──────┬───────┘                       │           │
                    │                               │           │
    checkpoint      │                    replay      │           │
    required        │                    complete    │           │
    (QueryCheckpoint) │                               │           │
                    ▼                               │           │
           ┌─────────────────┐               ┌──────┴──────┐   │
           │statusSnapshotting│──── done ────►│ unspool &   │   │
           └─────────────────┘               │ resume      │   │
                                             └─────────────┘   │
                                                    ▲           │
  startup ──►┌──────────────┐  donor     ┌─────────────────┐   │
  (needs     │statusOutOfSync│──picked──►│  statusSyncing   │──┘
   donor)    └──────────────┘            └────────┬────────┘
                    ▲                             │
                    │   donor unavailable or       │
                    │   resynchronizing itself     │
                    └─────────────────────────────┘
```

#### Synchronization Trigger

When the node starts with an out-of-date store, a fresh member has no durable
cluster configuration, or a `MsgSnap` is received from the leader:

1. Snapshot is applied to WAL and FSM state is restored (fast, in-memory)
2. If the store is behind, or the fresh member lacks a durable cluster configuration, status transitions to `statusOutOfSync`
3. On the next Ready, `processReady` picks a donor (`Node.syncDonor`) and status transitions to `statusSyncing`
4. A background task fetches the Pebble checkpoint from the donor via gRPC
5. A fresh member rejects a checkpoint without a committed cluster configuration
   and retries another donor attempt. Once an acceptable checkpoint is installed,
   spooled entries are replayed and status returns to `statusNormal`.

#### Donor Selection

Attempts rotate through the known leader first, then the other voters in
ascending ID order, each peer once per round. The node is never its own
donor. Attempts are at least `syncRetryInterval` (1s) apart, and the attempt
counter resets once the applier is back in `statusNormal` or a new `MsgSnap`
is installed.

The leader is not always a usable donor. A node elected while out of sync
leads on its log while its store is behind (see
[Elections While Out of Sync](#elections-while-out-of-sync)); until it has
fetched a checkpoint itself it cannot serve one. A donor in that state refuses
`PrepareSnapshot` with `FailedPrecondition` (`Applier.WaitForCheckpointable`),
which the fetcher treats as final, so the requester falls back to
`statusOutOfSync` and moves on to the next voter instead of waiting out its
`PrepareSnapshot` budget. An unreachable donor produces the same fallback.
Any voter whose applied index covers the requester's WAL snapshot index is a
valid donor: applied entries are committed, and committed entries are
identical on every node.

#### Entry Processing During Sync

While synchronization is in progress (`status != statusNormal`), entry processing behaves differently. The Applier goroutine routes committed entries to either the FSM or the Spool:

```go
// In the Applier.Run() goroutine:
case work := <-a.ch:
    switch a.status.Load() {
    case statusNormal:
        // Normal: pipelined apply (PrepareEntries + async CommitPreparedBatch)
        a.applyEntriesPipelined(ctx, work.entries...)

    default: // statusSyncing, statusSnapshotting
        // Drain any pending commit, then spool entries for later
        a.waitPendingCommit(ctx)
        a.spool.AppendCommittedEntries(ctx, work.entries...)
    }
```

In normal mode, the Applier uses a pipelined approach: `PrepareEntries()` (CPU-bound: process orders, build Pebble batch) runs immediately while the previous batch's `CommitPreparedBatch()` (I/O-bound) completes in a dedicated committer goroutine. At most one commit is in-flight at a time. Before switching to spool mode, the Applier drains any pending commit to ensure consistency.

The `processReadies` goroutine submits entries asynchronously via `node.applier.Submit()`, allowing WAL writes to overlap with FSM application across consecutive Ready cycles. This ensures that new Raft entries committed during synchronization are not lost -- they are buffered in the Spool.

#### Elections While Out of Sync

A node whose store is behind still holds a complete, durable Raft log, and
elections are decided on the log alone. `rawNode.Tick()` therefore keeps
firing in `statusSyncing` and `statusOutOfSync` (`shouldTickRaft`): the node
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
6. **Membership changes** wait for `leaderReady` before proposing (`retryConfChange`), and automatic promotion skips its tick until then, so the removed-member registry and instance identities they check are read from a current store. Force removal, the no-quorum recovery path, is not gated.

#### Sync Completion

When the background sync completes:

1. The `gatingTerminated` channel is closed
2. The `Applier` goroutine detects this and calls `unspoolAndResume`:
   - Replays remaining spooled entries
   - Prunes applied spool entries
   - Sets status to `statusNormal`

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
        Applier->>Applier: close(gatingTerminated)
    and Normal Raft Operations (overlapped WAL + FSM)
        Note over Node: New entries committed
        Node->>WAL: Append entries
        Node->>Applier: Submit(entries)
        Applier->>Spool: AppendCommittedEntries()
        Note over Spool: Entries buffered
    end

    Applier->>Applier: Detect gatingTerminated closed
    Applier->>Applier: unspoolAndResume()
    Applier->>Spool: ReplayUntil() + Prune()
    Applier->>Applier: status = Normal
    Applier->>FSM: Apply directly
```

### The Spool

The **Spool** is a temporary buffer that stores committed Raft entries that haven't been applied to the FSM yet. It acts as a staging area between Raft consensus and FSM application.

#### Purpose

1. **Decoupling**: Separates the Raft commit path from the FSM apply path
2. **Durability**: Ensures committed entries survive crashes before FSM application
3. **Bounded replay**: On recovery, only entries in the Spool need to be replayed. Note that for long-running clusters, old WAL entries are compacted (deleted after snapshots), making full WAL replay impossible anyway.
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

### Synchronization Flow

```mermaid
sequenceDiagram
    participant Follower as Follower Node
    participant Spool as Spool
    participant Leader as Leader Node
    participant Storage as WAL Storage
    participant Store as Store
    participant FSM as FSM
    
    Follower->>Follower: Start/Recover
    Follower->>Storage: Load Snapshot
    Storage-->>Follower: Snapshot Data
    Follower->>FSM: Restore FSM State
    
    Note over Follower,Spool: Replay Spool entries (committed but not applied)
    Follower->>Spool: ReplayUntil(end, lastApplied)
    Spool-->>FSM: Apply pending entries
    
    loop For each ledger with missing logs
        Follower->>Leader: StreamLogs gRPC (ledger, from, to)
        Leader->>Store: GetAllLogs(ledger, from, to)
        Store-->>Leader: Stream Logs
        Leader-->>Follower: Stream Logs (gRPC stream)
        
        loop for each log
            Follower->>Store: AppendLogs() - Persist log and update balances
        end
    end
    
    Follower->>Follower: Catch Up Complete
    Note over Follower,Leader: Follower ready for replication
```

### Detailed Steps

1. **Snapshot Loading**
   - The follower loads the most recent snapshot
   - The FSM state is restored from the snapshot
   - The last applied log ID for each ledger is noted

2. **Spool Replay**
   - The Spool is replayed from the last known position
   - Only entries with `Index > lastApplied` are applied
   - The read cache advances, avoiding re-parsing on subsequent calls

3. **Log Streaming**
   - For each ledger with missing logs (based on LastAppliedLogId)
   - The follower requests logs from the leader via gRPC
   - The leader streams logs from its Store

4. **Log Application**
   - Each log is inserted into the follower's Store
   - Balances and metadata are updated
   - The state is progressively updated

5. **Catch-up Complete**
   - Once all logs are applied, the follower is up to date
   - The follower can now participate in replication
   - The follower votes during elections

## Snapshot Creation

### Overview

Snapshots are created periodically to compact logs and accelerate recovery.

### Creation Flow

```mermaid
sequenceDiagram
    participant Node as Node
    participant FSM as FSM
    participant SnapshotStore as WAL Storage
    
    Node->>Node: Periodic Maintenance Timer Fires
    Note over Node: Maintenance interval elapsed
    
    Node->>FSM: Create Snapshot
    FSM->>FSM: Serialize State (all ledgers)
    FSM-->>Node: Snapshot Data
    
    Node->>SnapshotStore: Save Snapshot
    SnapshotStore->>SnapshotStore: Write to Disk
    SnapshotStore-->>Node: Snapshot Saved
    
    Node->>SnapshotStore: Compact logs (remove old entries)
    SnapshotStore->>SnapshotStore: Remove entries before snapshot index
    SnapshotStore-->>Node: Compaction Complete
```

### Creation Conditions

1. **Periodic Maintenance Timer**
   - A background goroutine runs on a configurable interval (`--maintenance-interval`, default 30s)
   - On each tick, if `lastPersistedIndex` has advanced since the last snapshot, a new snapshot is created
   - The timer also evaluates WAL compaction against the acknowledged Raft
     apply frontier and creates the Pebble checkpoint independently

### Snapshot Contents

- **Metadata**: index, term, timestamp
- **FSM State**: Complete state for all ledgers
- **Index**: Index of the last included entry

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

```yaml
config:
  raft:
    maintenanceInterval: "30s"  # Periodic maintenance interval (snapshots, conditional compaction, checkpoints)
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
5. The client SDK retries automatically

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

Bulk operations allow sending multiple operations in a single request. Unlike v2, v3 supports **system-level atomic bulk operations** that can span multiple ledgers.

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

When `atomic=true`, all operations are sent as a single Raft command:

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
    alt All succeed
        FSM-->>RaftNode: N Logs (consecutive sequences)
        RaftNode-->>BulkHandler: Success
        BulkHandler-->>Client: All Results (success)
    else Any fails
        FSM-->>RaftNode: Error
        RaftNode-->>BulkHandler: Error
        BulkHandler-->>Client: All Results (error)
    end
```

### Bulk Options

- **continueOnFailure**: Continue even if an operation fails (sequential mode only)
- **atomic**: All operations or nothing - supported and enables cross-ledger atomicity

## Next Steps

To deepen your understanding:

1. [Raft Consensus](subsystems/consensus/raft-consensus.md) - Details on Raft replication
2. [Storage and Persistence](subsystems/storage/storage.md) - How data is persisted
3. [API and Interfaces](subsystems/api/http-api.md) - API endpoint documentation
4. [Spool](subsystems/storage/spool.md) - Technical details of the Spool component
