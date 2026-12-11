# gRPC Connection Mechanics

## Overview

The Ledger v3 uses gRPC for inter-node communication within the Raft cluster. This document describes the connection architecture and the measures implemented to ensure the fastest possible automatic reconnection during rolling deployments or network failures.

## Three gRPC Servers per Node

Each node runs three separate gRPC servers on different ports:

| Server | Port | Purpose | Services |
|--------|------|---------|----------|
| **Public service server** | 8888 by default (`--grpc-port`) | External client API | `BucketService`, `ClusterService`, `Health` |
| **Peer service server** | 8889 by default (`--grpc-peer-port`) | Inter-node request forwarding | `BucketService`, `ClusterService` |
| **Raft server** | 7777 by default (`--bind-addr`) | Internal Raft and cluster bootstrap | `RaftTransport`, `SnapshotService`, `ClusterBootstrapService` |

The peer service port is internal to the Ledger cluster. The operator does not
publish it through the public gRPC Ingress; deployments should restrict it to
Ledger pods with a `NetworkPolicy`. With TLS and a configured cluster secret,
peer requests authenticate on this listener; the public listener uses client
authentication and rejects the cluster secret as a client credential.

### Two Connection Pools

Each node maintains two named instances of `ConnectionPool`:

1. **Raft pool** (`name:"raft"`): Connects to peers' Raft addresses (port 7777 by default) for Raft messages.
2. **Service pool** (`name:"service"`): Connects to peers' advertised peer service addresses (`--grpc-peer-port`, 8889 by default) to forward requests to the leader.

Both pools use `internal/infra/transport/connection_pool.go`; their named
constructors are wired in `internal/infra/transport/module.go`.

### Peer Configuration

Peers are discovered dynamically using the bootstrap/join model:

```bash
# First node bootstraps a new cluster
./ledger run --node-id 1 --cluster-id prod-ledger --bootstrap

# Other nodes join the bootstrap node via the RaftServer port (inter-node)
./ledger run --node-id 2 --cluster-id prod-ledger --join node-1:7777
./ledger run --node-id 3 --cluster-id prod-ledger --join node-1:7777
```

When a node joins, it discovers all existing cluster members via `ClusterBootstrapService.GetPeers` on the RaftServer and registers itself as a learner through `JoinAsLearner`. Both RPCs are gated by cluster-id metadata (and the cluster-secret bearer on TLS connections when configured), not by the user-JWT pipeline. An `optional` listener temporarily accepts legacy plaintext peers without the secret. The leader auto-promotes caught-up learners to voters (configurable via `--learner-promotion-threshold`).

Both RPCs may land on a follower, which forwards them to the leader over the Raft transport's shared peer connection. The joiner retries `Unavailable` with backoff and treats every other status as final (`FailedPrecondition` with `STALE_RAFT_PROGRESS`, the removed-member rejection, `Unauthenticated`). A failure of the forwarding hop itself — the shared connection being restarted mid-call, or the leader not answering in time — is reported to the joiner as `Unavailable`, so it retries; the leader never produces `Canceled` or `DeadlineExceeded` itself, as it maps its own context errors to `Unavailable`. Any status the leader returns is passed through unchanged. `AlreadyExists` from the leader is treated as success: it means a previous attempt's ConfChange committed before its reply reached the joiner, and the leader only answers it while it has replicated nothing to that node yet.

`PermissionDenied` — the RaftServer's cluster-id check — is a configuration error and fatal in both discovery and registration, like `Unauthenticated`; each surfaces a typed error naming the `--cluster-id` or `--cluster-secret` to fix. Neither the discovery loop nor the registration preflight has a deadline of its own: fx applies its start timeout only to `App.Run`, and the server starts through `App.Start` with the command context, so both retry transient failures with backoff until they succeed or the process is terminated.

The Raft transport handles internal inter-node communication for consensus:

```mermaid
graph TB
    subgraph "Node A"
        Transport[Transport Layer]
        ConnPool[Raft Connection Pool<br/>Port 7777]
        PeerConn[Peer Connection]
        
        subgraph "Priority Streams"
            HighStream[High Priority Stream<br/>Heartbeats]
            MedStream[Medium Priority Stream<br/>Votes/Responses]
            LowStream[Low Priority Stream<br/>Data]
        end
    end
    
    subgraph "Node B"
        GRPCServer[Raft gRPC Server<br/>Port 7777]
        RaftService[RaftTransportService]
        
        subgraph "Recv Queues"
            HighQ[High Queue]
            MedQ[Medium Queue]
            LowQ[Low Queue]
        end
        Merger[Priority Merger]
    end
    
    Transport --> ConnPool
    ConnPool --> PeerConn
    PeerConn --> HighStream
    PeerConn --> MedStream
    PeerConn --> LowStream
    
    HighStream -.-> RaftService
    MedStream -.-> RaftService
    LowStream -.-> RaftService
    
    RaftService --> HighQ
    RaftService --> MedQ
    RaftService --> LowQ
    
    HighQ --> Merger
    MedQ --> Merger
    LowQ --> Merger
    
    RaftService --> GRPCServer
```

## Key Components

### Raft Connection Pool

**File**: `internal/infra/transport/connection_pool.go`

The Raft pool connects to peers' advertised Raft addresses for consensus
messages. `NewRaftConnectionPool` configures the Raft authorization metadata
contract. Connections are created lazily when needed.

### Service Connection Pool

**Files**: `internal/infra/transport/connection_pool.go`,
`internal/infra/transport/module.go`

The service pool connects to the peer service address advertised in membership,
including its configured peer port. When a follower receives a request that
must run on the leader, it uses this pool to forward the call to the leader's
`BucketService` or `ClusterService`. It does not dial the public service port.

### Transport Layer

**File**: `internal/infra/node/transport.go`

The transport layer wraps the Raft connection pool and manages Raft-specific message routing:

- **Priority Queues**: Messages are prioritized (heartbeats, votes, and append entries have different priorities)
- **Per-Peer Connections**: Each peer has 3 dedicated bidirectional streams (one per priority)
- **Unreachable Detection**: Reports unreachable peers to the Raft node
- **Message Batching**: Messages are sent in batches for improved throughput

## Message Priority System

### Overview

The transport layer implements a **3-level priority system** to ensure critical Raft messages (like heartbeats) are processed quickly, even under high load. This prevents election timeouts and maintains cluster stability.

```mermaid
graph TB
    subgraph "Outgoing Messages"
        Send[Send Messages]
        Classify[Classify by Priority]
        HighQ[High Priority Queue<br/>Heartbeats]
        MedQ[Medium Priority Queue<br/>Votes, Responses]
        LowQ[Low Priority Queue<br/>Data/AppendEntries]
    end
    
    subgraph "gRPC Streams"
        HighS[High Priority Stream]
        MedS[Medium Priority Stream]
        LowS[Low Priority Stream]
    end
    
    subgraph "Peer Node"
        Recv[Receive & Classify]
        HighR[High Priority Recv Queue]
        MedR[Medium Priority Recv Queue]
        LowR[Low Priority Recv Queue]
        Merge[Priority Merger]
        Out[Recv Channel]
    end
    
    Send --> Classify
    Classify --> HighQ
    Classify --> MedQ
    Classify --> LowQ
    
    HighQ --> HighS
    MedQ --> MedS
    LowQ --> LowS
    
    HighS --> Recv
    MedS --> Recv
    LowS --> Recv
    
    Recv --> HighR
    Recv --> MedR
    Recv --> LowR
    
    HighR --> Merge
    MedR --> Merge
    LowR --> Merge
    Merge --> Out
```

### Priority Classification

Messages are classified based on their Raft message type:

| Priority | Level | Message Types | Purpose |
|----------|-------|---------------|---------|
| **High** | 0 | `MsgHeartbeat`, `MsgHeartbeatResp` | Leader liveness, prevent elections |
| **Medium** | 1 | `MsgVote`, `MsgVoteResp`, `MsgPreVote`, `MsgPreVoteResp`, `MsgAppResp` | Elections, replication acknowledgments |
| **Low** | 2 | All others (`MsgApp`, `MsgSnap`, etc.) | Data replication |

### gRPC Implementation

#### Three Streams Per Peer

Each peer connection maintains **3 separate gRPC bidirectional streams**, one for each priority level:

```go
// In handleConnection()
highStream, _ := client.StreamMessages(highCtx)   // priority=high in metadata
mediumStream, _ := client.StreamMessages(medCtx)  // priority=medium in metadata  
lowStream, _ := client.StreamMessages(lowCtx)     // priority=low in metadata
```

The priority is transmitted via gRPC metadata:

```go
ctx := metadata.AppendToOutgoingContext(ctx, 
    "nodeID", strconv.FormatUint(nodeID, 10),
    "priority", "high",  // or "medium", "low"
)
```

#### Why Separate Streams?

Using separate streams per priority prevents **head-of-line blocking**:

- Without separation: A large `MsgApp` (data message) could block heartbeats
- With separation: Heartbeats flow independently on their dedicated stream
- Result: Leader liveness is preserved even under high replication load

#### Message Batching

Messages are sent in batches using the `RaftRequestBatch` protobuf message:

```protobuf
message RaftRequestBatch {
  repeated RaftRequestMessage messages = 1;
}
```

This reduces network overhead by combining multiple messages into a single gRPC call.

### Internal Queue Structure

#### Sending Side (Per Peer)

Each peer connection has 3 queues for outgoing message batches:

```go
type peerConnection struct {
    highPriorityCh   Queue[[]raftpb.Message]  // Heartbeats
    mediumPriorityCh Queue[[]raftpb.Message]  // Votes, responses
    lowPriorityCh    Queue[[]raftpb.Message]  // Data messages
}
```

#### Receiving Side (Transport)

The transport has 3 queues for incoming message batches, plus a merged output queue:

```go
type DefaultTransport struct {
    // Incoming batches by priority
    highPriorityRecvCh   Queue[[]raftpb.Message]
    mediumPriorityRecvCh Queue[[]raftpb.Message]
    lowPriorityRecvCh    Queue[[]raftpb.Message]
    
    // Merged output for Recv()
    recvOut Queue[raftpb.Message]
}
```

### Priority Merger

The `mergeRecvQueues()` goroutine merges the 3 priority queues into a single output channel, respecting priority order:

```go
func (t *DefaultTransport) mergeRecvQueues() {
    for {
        // Try high priority first
        select {
        case msgs := <-t.highPriorityRecvCh.Recv():
            sendBatch(msgs)
        default:
            // Then try high or medium
            select {
            case msgs := <-t.highPriorityRecvCh.Recv():
                sendBatch(msgs)
            case msgs := <-t.mediumPriorityRecvCh.Recv():
                sendBatch(msgs)
            default:
                // Finally, try any priority (blocking)
                select {
                case msgs := <-t.highPriorityRecvCh.Recv():
                    sendBatch(msgs)
                case msgs := <-t.mediumPriorityRecvCh.Recv():
                    sendBatch(msgs)
                case msgs := <-t.lowPriorityRecvCh.Recv():
                    sendBatch(msgs)
                }
            }
        }
    }
}
```

**Algorithm**: 
1. Non-blocking check for high priority messages
2. If none, non-blocking check for high or medium
3. If none, blocking wait for any priority

This ensures high-priority messages are always processed first when available.

### Server-Side Message Classification

When the server receives a batch of messages, it groups them by priority before enqueueing:

```go
// In StreamMessages()
for _, raftMsg := range m.Raft.Messages {
    msg := unmarshal(raftMsg)
    
    switch msg.Type {
    case raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
        highPriorityMsgs = append(highPriorityMsgs, msg)
    case raftpb.MsgAppResp, raftpb.MsgVote, ...:
        mediumPriorityMsgs = append(mediumPriorityMsgs, msg)
    default:
        lowPriorityMsgs = append(lowPriorityMsgs, msg)
    }
}

t.pushToRecvQueue(0, highPriorityMsgs)   // high
t.pushToRecvQueue(1, mediumPriorityMsgs) // medium
t.pushToRecvQueue(2, lowPriorityMsgs)    // low
```

### Benefits of Priority System

| Benefit | Description |
|---------|-------------|
| **Cluster Stability** | Heartbeats are never delayed by large data transfers |
| **Fast Elections** | Vote messages have priority over data replication |
| **Improved Throughput** | Batching reduces per-message overhead |
| **Head-of-Line Prevention** | Separate streams prevent blocking |
| **Backpressure Handling** | Per-priority queues allow independent flow control |

## Reconnection Strategy

### Aggressive Backoff Configuration

The connection pool uses an aggressive backoff strategy optimized for fast reconnection:

```go
grpc.WithConnectParams(grpc.ConnectParams{
    Backoff: backoff.Config{
        BaseDelay:  100 * time.Millisecond,  // Start with 100ms delay
        Multiplier: 1.6,                      // Exponential multiplier
        Jitter:     0.2,                      // 20% jitter to avoid thundering herd
        MaxDelay:   time.Second,              // Never wait more than 1 second
    },
    MinConnectTimeout: time.Second,
})
```

**Critical Design Decision**: `MaxDelay` is set to 1 second, which is **less than the Raft election timeout** (default: 1 second with 10 election ticks × 100ms). This ensures that:
- Reconnection attempts happen frequently enough to restore connectivity before a new election
- The cluster remains stable during brief network interruptions

### DNS-Based Service Discovery

Connections use DNS resolution for service discovery:

```go
grpc.NewClient("dns:///"+address, ...)
```

Benefits:
- **Automatic endpoint updates**: When a pod is replaced during rollout, DNS updates propagate to all clients
- **Load balancing friendly**: Works with Kubernetes headless services

## Bidirectional Streaming

### Why Bidirectional Streaming?

Instead of unary RPC calls for each message, the transport uses bidirectional streaming (`StreamMessages`). Each peer connection maintains **3 parallel streams** (one per priority level):

```mermaid
sequenceDiagram
    participant Node1 as Node 1
    participant Node2 as Node 2
    
    Note over Node1,Node2: Open 3 priority streams
    Node1->>Node2: Open High Stream (priority=high)
    Node1->>Node2: Open Medium Stream (priority=medium)
    Node1->>Node2: Open Low Stream (priority=low)
    
    Note over Node1,Node2: Streams remain open
    
    par High Priority (Heartbeats)
        loop Heartbeat Exchange
            Node1->>Node2: Heartbeat batch
            Node2->>Node1: Response batch
        end
    and Medium Priority (Votes)
        loop Vote Exchange
            Node1->>Node2: Vote batch
            Node2->>Node1: Response batch
        end
    and Low Priority (Data)
        loop Data Replication
            Node1->>Node2: AppendEntries batch
            Node2->>Node1: Response batch
        end
    end
    
    Note over Node1: Connection lost
    Node1->>Node2: Automatic Reconnect (all 3 streams)
```

Benefits:
- **Reduced latency**: No connection setup overhead per message
- **Persistent connection**: Maintains open channels for immediate message delivery
- **Bi-directional acknowledgment**: Each Raft message batch gets an explicit response
- **Priority isolation**: Heartbeats never blocked by large data transfers
- **Message batching**: Multiple messages combined in single gRPC call

### Connection State Machine

Each peer connection (`peerConnection`) runs a state loop:

```mermaid
stateDiagram-v2
    [*] --> Connecting
    Connecting --> Connected: Stream established
    Connecting --> WaitingToRetry: Connection failed
    WaitingToRetry --> Connecting: After 1s delay
    Connected --> Sending: Message in queue
    Sending --> Connected: Message sent
    Connected --> Ping: Ping interval elapsed
    Ping --> Connected: Pong received
    Connected --> Connecting: Stream broken (EOF)
```

## Rollout-Specific Optimizations

### Fast Reconnection During Pod Replacement

When a pod is terminated during a Kubernetes rollout:

1. **Connection Breaks or Stalls**: The existing stream fails, or its application probe/send watchdog cancels a silently stalled attempt after approximately five seconds
2. **Unreachable Notification**: The Raft node is notified the peer is unreachable
3. **Retry Wait**: The connection loop drains queued messages and waits up to one second; an inbound reconnection hint may shorten that wait
4. **DNS Update**: gRPC re-resolves DNS to get the new pod IP
5. **Reconnection**: New stream established to the replacement pod
6. **Peer Signals Reconnection**: Server emits a best-effort `reconnected` hint; the outbound peer loop consumes it while waiting to retry after a failure

The watchdog is independent of the sending loop. It permits one outstanding
high-priority ping and accepts only its matching pong. It also detects a send
that has not returned and sustained traffic that prevents any probe from being
sent. Due probes run before queued traffic, so a healthy busy connection can
continue renewing its liveness. A matching pong renews the deadline for
scheduling the next probe. A successful `Send` only establishes local
gRPC buffering, not peer delivery. The high-priority probe cannot verify the
medium or low streams.
The shared client pool additionally uses gRPC keepalive to detect idle TCP
blackholes; recovery time includes the watchdog or keepalive detection,
reconnect delay, DNS resolution, optional TLS probing, and election.

```mermaid
sequenceDiagram
    participant Node1 as Node 1
    participant OldPod as Node 2 (old pod)
    participant K8s as Kubernetes
    participant NewPod as Node 2 (new pod)
    
    Node1->>OldPod: Stream active
    K8s->>OldPod: Terminate pod
    OldPod--xNode1: Connection broken
    Note over Node1: Report peer unreachable
    Node1->>Node1: Drain pending messages
    Node1->>Node1: Wait 1s (during rollout, new pod starts)
    K8s->>NewPod: Start new pod
    NewPod->>NewPod: gRPC server ready
    Node1->>NewPod: Open new stream
    NewPod->>Node1: Stream established
    Note over Node1: Peer connection restored
```

### Reconnection Signaling

When a peer opens an inbound stream, the server-side transport emits a
best-effort, non-blocking hint:

```go
// Server-side: hint that the peer connected
select {
case peer.reconnected <- struct{}{}:
default:
}
```

The outbound loop reads the hint only during its post-failure retry wait. It
does not interrupt an apparently active stream; the watchdog detects that
case. An inbound stream alone does not prove its reverse stream is stale.

### Message Draining During Disconnection

While disconnected, the connection loop drains pending messages:

```go
drainLoop:
for {
    select {
    case <-conn.closeCh:
        close(ch)
        return
    case <-conn.sendCh.Recv():
        // Message dropped, report peer unreachable
        conn.unreachableCh.Push(conn.peerID)
    case <-conn.reconnected:
        // Server signaled reconnection, break immediately
    case <-time.After(time.Until(waitingDelayBeforeReconnect)):
        break drainLoop
    }
}
```

This prevents message queue buildup and allows the Raft layer to handle the unreachable peer appropriately (e.g., by sending a snapshot when the peer returns).

## Health Monitoring

### Ping/Pong Mechanism

Each connection includes periodic health checks:

- **Ping interval**: Every 1 second
- **Latency tracking**: Round-trip time is recorded as a histogram metric
- **Sequence validation**: Ensures ping responses match expected sequence IDs

```go
type ping struct {
    at    time.Time
    seqId uint64
}
```

Metrics exposed:
- `raft.transport.ping.duration` (seconds): Histogram of ping round-trip times

### Pending Response Tracking

The transport tracks pending Raft message responses:

- `raft.transport.sending.pending_response.count`: Counter of messages awaiting acknowledgment

This helps detect connection issues where messages are sent but responses are not received.

## Configuration Recommendations

### For Fast Rollouts

| Parameter | Value | Reason |
|-----------|-------|--------|
| `MaxDelay` (backoff) | ≤ 1 second | Must be less than election timeout |
| `MinConnectTimeout` | 1 second | Balance between fast failure detection and network delays |
| `BaseDelay` (backoff) | 100ms | Start with short delay for quick recovery |
| `Jitter` | 0.2 (20%) | Prevent thundering herd on mass reconnection |

### For Stable Clusters

- Keep election timeout at 10 ticks (1 second with 100ms tick interval)
- Ensure heartbeat interval (1 tick = 100ms) is much shorter than election timeout
- Configure Kubernetes readiness probes to avoid routing traffic to unhealthy pods

## Observability

### Metrics

The transport exposes several metrics for monitoring:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `raft.transport.recv.load` | Histogram | `priority`, `priority_name` | Reception queue depth observations per priority |
| `raft.transport.recv.overflows` | Counter | `priority`, `priority_name` | Reception queue overflow count per priority |
| `raft.transport.peer.sending.load` | Histogram | `peer`, `priority`, `priority_name` | Per-peer send queue depth observations |
| `raft.transport.peer.sending.overflows` | Counter | `peer`, `priority`, `priority_name` | Per-peer send queue overflow count |
| `raft.transport.ping.duration` | Histogram | `peer` | Ping round-trip time in seconds |
| `raft.transport.sending.pending_response.count` | UpDownCounter | `peer` | Messages awaiting response |
| `raft.transport.unreachable.load` | Histogram | - | Unreachable-report queue depth observations |

**Priority Labels**:
- `priority=0, priority_name=high`: Heartbeat messages
- `priority=1, priority_name=medium`: Vote and response messages
- `priority=2, priority_name=low`: Data/append messages

### Logging

Key log messages for debugging connection issues:

| Message | Meaning |
|---------|---------|
| `Peer %x connected!` | Peer established a new stream |
| `Created stream to peer` | Outgoing stream established |
| `Failed to create stream to peer` | Connection attempt failed |
| `Peer connection broken, reconnect` | Stream EOF detected |
| `Send channel full, dropping message` | Queue overflow (indicates sustained connection issues) |

## TLS Support

All three gRPC servers and both connection pools support TLS. With
`--tls-cert-file` and `--tls-key-file`, the listeners enable TLS. Required mode
rejects plaintext; optional mode also accepts plaintext during migration. The
Raft and service pools follow the configured TLS policy for inter-node calls.

If `--tls-ca-cert-file` is provided, the server enables optional client certificate verification (`tls.VerifyClientCertIfGiven`) by default. Set `--tls-require-client-cert` to switch the posture to `tls.RequireAndVerifyClientCert` — peers without a CA-signed certificate are rejected at the TLS layer before any application code runs.

Certificate files are watched with fsnotify and re-read with a 60 s polling fallback. The watcher also watches each file's directory but reloads only on events for a configured file, its resolved symlink target, or the directory's Kubernetes `..data` entry, so writes to other files in that directory never trigger a reload. Events within 100 ms are coalesced into one reload. A reload publishes nothing until the certificate, key and CA files all load, so a failure keeps the previous certificate, key and CA trust pool in use. A failure is logged once until its error changes, with one info line on recovery. What reloads live without a node restart:

- **Server leaf cert/key** (every inbound handshake reads from the reloader).
- **Server's `ClientCAs` trust pool** (`GetConfigForClient` is invoked per inbound handshake).
- **Outbound client leaf cert/key** (`GetClientCertificate` is invoked per outbound handshake).

What still requires a node restart:

- **Outbound `RootCAs`** — gRPC's `credentials.NewTLS` clones the `*tls.Config` once at credential creation, so the trust pool used to verify the *server* on outbound dials is frozen for the lifetime of those credentials. For cert-manager deployments this is rarely a constraint, since the rotating piece is the leaf cert; CA bundle rotations are orchestrated separately.

On the client side (`ledgerctl`), the `--tls-ca-cert` flag specifies a custom CA for server verification. Without any TLS flags, the client uses the system CA pool. Use `--insecure` to disable TLS entirely.

## Future Improvements

Potential enhancements under consideration:

1. **Configurable timeouts**: Expose backoff parameters as command-line flags
2. **Connection compression**: Enable gzip compression for large messages (currently commented out)
3. **Graceful shutdown**: Implement proper GOAWAY handling for planned pod terminations

## Related Documentation

- [Architecture](../../overview.md) - Overall system architecture
- [Raft Consensus](../consensus/raft-consensus.md) - Raft protocol details
- [Deployment](../../../../ops/deployment.md) - Kubernetes deployment configuration
- [Metrics](../../../../ops/monitoring.md) - Observability and monitoring
