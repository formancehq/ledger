# Event System Specification

The sink streams committed audit entries, including their logs, in audit
sequence order. Only the Raft leader publishes. The FSM commits audit history
before any external publication. Configure JSON or Protobuf on the sink;
analytical sinks store JSON.

## Event Types

`eventTypes` selects whole proposals. When a list is configured, any committed
log with a corresponding type selects the audit envelope, including its other
logs and audit items. When the list is empty, the sink receives all committed
audit entries, including refusals, successes without logs and applied cluster
policies. A refusal or a cluster policy has no log type and therefore does not
match an explicit allow-list. The existing
selector values describe transaction, ledger, metadata and skipped-order log
variants.

## Event Structure

The RC.7 envelope has `app: "ledger"`, `version: "1"`, `audit` and `logs`.
The audit header contains `sequence`, `timestamp`, the outcome, caller
attribution, idempotency and [public per-order summaries](../api/historical-secret-projection.md). Logs remain in their committed
order with their own log sequences. An envelope with no committed logs uses
`logs: []` in JSON. Protobuf consumers decode `events.AuditEvent` with its `AuditEntryView` payload.

The sink uses the same sensitive projection as the audit API, including its
handling of credentials in serialized orders and signed payloads. The
projection masks the outbound copy and retains the original audit chain in
storage. See [sensitive projection](../api/sensitive-projection.md).

## Architecture

### Components: Manager and Emitters

The event system consists of two main components in `internal/application/events/`:

- **Manager**: Manages the lifecycle of **one Emitter per named sink** based on the Raft-replicated per-sink configurations. It reconciles state on leadership changes and config updates, and fans out log notifications to all active emitters.
- **Emitter**: Tails primary audit entries from PebbleDB, projects each entry and its logs, publishes them to its associated sink, and advances its per-sink cursor via Raft. On publish failure, it reports the error via Raft so it is visible cluster-wide.

```
┌───────────────────────────────────────────────────────────────────────┐
│                          Raft Node (Leader)                            │
├───────────────────────────────────────────────────────────────────────┤
│                                                                        │
│  AddEventsSink ───► Raft ──► FSM ──► SinkConfig in PebbleDB             │
│                                  │                                     │
│                          config change signal                          │
│                                  ▼                                     │
│                         ┌────────────────┐                             │
│                         │    Manager     │ ◄── leadership change        │
│                         └───────┬────────┘                             │
│                                 │ reconcile()                          │
│                                 │ (one emitter per named sink)         │
│                                 ▼                                      │
│  FSM applies entry ──► logs committed to PebbleDB                      │
│                              │                                         │
│                              │  log notify (fan-out to all emitters)   │
│                     ┌────────┴────────┐                                │
│                     ▼                 ▼                                 │
│              ┌────────────────────┐  ┌────────────────────┐              │
│              │ Emitter "a"        │  │ Emitter "b"        │  ...        │
│              │ cursor: [06][06]   │  │ cursor: [06][06]   │              │
│              │ status: [06][08]   │  │ status: [06][08]   │              │
│              └──────────┬─────────┘  └──────────┬─────────┘              │
│                     ▼                 ▼                                 │
│              ┌────────────┐    ┌────────────┐                          │
│              │ NATS "a"   │    │ Kafka "b"  │                          │
│              └────────────┘    └────────────┘                          │
│                                                                        │
└───────────────────────────────────────────────────────────────────────┘
```

Each emitter tracks its own cursor and error status independently. A failing sink does not block other sinks from making progress.

### Per-Sink Cursor Persistence

Each sink has its own cursor (last processed audit sequence) stored in PebbleDB under a dedicated key prefix and **replicated via Raft**. The emitter advances it after all selected envelopes in the scanned interval are acknowledged. A scan containing only filtered audit entries can advance the cursor without publishing. After publishing a batch, it proposes a lightweight Raft command (a `Proposal` with `EventsSinkUpdate`) to advance the cursor and optionally clear any previous error. The FSM writes the cursor to the PebbleDB batch alongside normal state, ensuring all nodes share the same per-sink cursor positions. A nonzero cursor alone does not prove that the sink has published an event.

This ensures:

- **Crash recovery**: On restart, each emitter resumes from its own last persisted cursor.
- **Leader change**: A new leader reads the Raft-replicated per-sink cursors and only emits events beyond them.
- **Independent progress**: A slow or failing sink does not block other sinks from advancing.
- **At-least-once**: Since the cursor is advanced after sink acknowledgment, a crash between publish and cursor commit can redeliver the acknowledged envelopes. Repeated failures or unknown cursor-update outcomes can cause repeated delivery.

Physical cursor and status keys start with the bucket envelope. RC.7 uses bucket ID zero for `default`.

- Per-sink cursor: `[0x09][bucketID BE8][0x06][0x06][sink_name]` (`BucketZoneSettings` + `SubBucketSinkCursor`) → `uint64` (big-endian encoded sequence)
- Per-sink error status: `[0x09][bucketID BE8][0x06][0x08][sink_name]` (`BucketZoneSettings` + `SubBucketSinkStatus`) → `SinkStatus` protobuf

### Sink Error Status

Operators need startup failures visible without access to leader logs: a sink
that cannot connect can otherwise appear healthy indefinitely at cursor zero.
The status is operational consensus state; its Raft update does not affect
business orders or the deterministic FSM apply path.

When a sink fails to be constructed or its emitter cannot complete startup, the leader's Manager reports a `sink startup: ` error via Raft with its occurrence time. It compares the current replicated message before proposing so unchanged retries do not add another log entry. Before deciding whether to report or clear a startup error, the Manager waits for an empty technical update to apply; this orders the status read after previously accepted updates whose callers stopped waiting. A delivery error remains authoritative until successful publication; a new startup failure is logged but does not replace it. After a successful start, the Manager clears only an observed startup error and holds the emitter until the clear applies. Publish failures are reported by the emitter through the same `EventsSinkUpdate` technical update. The FSM stores the `SinkStatus` in the bucket. A successful publish clears the error.

Startup status proposals have a bounded wait and are canceled when the captured
leadership generation ends. The Manager holds a newly started emitter before
delivery until any prior startup error has been cleared.

The `GetEventsSinks` gRPC endpoint returns all sink configs and exactly one status per configured sink, allowing operators to monitor sink health cluster-wide. Removing a sink deletes only its config: its per-name cursor and error status keys remain in `BucketZoneSettings`, and the read view omits them while no sink of that name is configured. A sink added again under the same name resumes from the retained cursor and reports the retained error status until a successful publication clears it; a successful start also clears a retained startup error. A configured sink with cursor zero and no error is pending delivery; an error takes precedence over that pending state. A nonzero cursor with no error indicates audit scan progress without a recorded failure. A filtered-only scan can advance the cursor without a `Publish` call.

```protobuf
message SinkStatus {
  string sink_name = 1;
  fixed64 cursor = 2;        // Last processed audit sequence
  SinkError error = 3;       // Most recent error (nil = healthy)
}

message SinkError {
  string message = 1;
  Timestamp occurred_at = 2;
}
```

The `Sink` adaptor owns the confidentiality of its errors. Constructors,
`Publish`, and `Close` must remove configured credentials from diagnostics before
returning them, including credentials echoed by an underlying client library.
The emitter persists the resulting message unchanged. `SinkError.message` is
therefore public diagnostic text, not a sensitive field to mask wholesale.
Errors should retain the operation, destination and actionable cause so operators
can distinguish authentication, transport and remote-service failures.

The shared adaptor helper masks userinfo and query values when a configured URL or the transport’s actual URL
is echoed, and removes configured passwords/tokens and recognized credential
query options when echoed separately (including URL-escaped forms). Redirects and quoted malformed-URL errors are
covered at the same boundary. Ordinary
query options are not blindly replaced throughout the diagnostic, since values
such as `1` would corrupt status codes and useful explanations. This is not an
arbitrary remote-text classifier: an adaptor that receives another credential
form must sanitize it at that source. Error unwrapping is retained for internal
classification; callers publish `Error()`, not an unwrapped raw cause.

### Notification Mechanism

To minimize latency, the FSM notifies the `EventEmitter` via a Go channel after applying entries. The emitter:

1. Receives notification that committed audit history has advanced
2. Scans audit entries after the sink cursor and loads their committed logs
3. Selects complete proposals and builds the corresponding audit envelopes
4. Publishes selected envelopes to the sink
5. Advances the cursor to the last scanned audit sequence after successful publication or a filtered-only scan

If no notification arrives (e.g., after restart), the emitter polls at a configurable interval as fallback.

### Leader-Only Emission

The event system is gated by both the node's leader status and the presence of sink configs:

- **On leader readiness**: The Raft observer records `Manager.OnLeadershipChange(true)` synchronously on `LeaderReadyEvent`, once the FSM has applied the new leader's no-op entry. A leader elected while its store is behind its Raft log reaches that point only after fetching a checkpoint and replaying its spool, so the sink configs the Manager reads are current. The Manager's lifecycle-owned loop reconciles the latest recorded generation and starts one Emitter per configured sink.
- **On losing leadership**: The Raft observer records `Manager.OnLeadershipChange(false)` synchronously. The same loop tears down all Emitters and Sinks; reconciliation from a superseded generation is discarded.
- **On config change (while leader)**: The FSM signals the Manager via a `Signal` notification. The Manager reconciles by diffing the desired sink configs against the currently running emitters — only sinks that were added, removed, or changed are affected; unchanged sinks keep running.
- **Followers**: Never emit events, regardless of config.

This is managed via the existing `SoftState` leader detection in the Raft node, with the `Manager` acting as the orchestrator.

### Emitter Delivery Flow

The emitter opens a primary snapshot and scans a bounded batch of complete
audit records after its durable cursor. It verifies the sequence and effects,
selects whole propositions, and loads their audit items before serialization.
It releases the snapshot before network publication. When the sink acknowledges
the batch, the emitter proposes one Raft update for the last scanned audit
sequence and clears the delivery error. Filtered entries advance only with the
successful batch, or in a filtered-only batch. A failed scan or publish retains
the preceding acknowledged position. A partial external delivery can cause
redelivery of the entire attempted batch. A destination must accept the full encoded size of an audit envelope.
An oversized entry leaves the cursor before it and blocks later delivery on
that sink until its destination can accept the envelope.

### Sink initialization and cancellation

Sink construction belongs to the captured leadership generation. Before calling
a factory, the Manager obtains that generation's context and passes it through
the optional sink registry. ClickHouse and Databricks forward it to their
existing Ping and table-creation operations. Leadership loss cancels the old
context synchronously; `Stop` publishes its terminal generation and cancels the
context before joining the reconciliation worker. Construction stays on that
worker, so joining also waits for construction and its cleanup to finish.

A failed constructor owns cleanup of resources it acquired. If construction
returns after its generation has ended, the Manager discards the error without
reporting startup status or scheduling a retry; a successful obsolete result is
closed before an emitter starts. Later generation checks still fence emitter
installation and startup status. Initialization cancellation is separate from
the emitter runtime and does not shorten successful delivery/cursor drain.
Cancellation does not roll back external table creation that already completed.

This is cooperative cancellation, not a universal shutdown deadline. Kafka and
NATS keep their existing context-free constructors. The pinned ClickHouse native
driver uses timeout-based dialing/handshake and native Ping socket reads that
may not observe cancellation promptly (default dial/read timeouts are 30/300
seconds). Databricks polling uses detached status/cancel requests, and operation
and session cleanup can use background contexts; those driver-owned calls can
delay return even after the generation context is canceled. Constructor cleanup
ownership therefore does not prove cleanup responsiveness. Native transport and
driver cancellation improvements require separate work; no detached constructor
goroutine or early-returning Stop bypasses the existing synchronous join.

## Sink Interface

The sink is the pluggable transport layer for event delivery:

```go
// Sink publishes events to an external system.
// Implementations must be safe for concurrent use.
type Sink interface {
    // Publish sends events to the external system.
    // Returns an error if any event could not be delivered.
    // Events are provided in sequence order.
    Publish(ctx context.Context, events []*eventspb.AuditEvent) error

    // Close releases resources held by the sink.
    Close() error
}
```

### Batching

The emitter batches events for efficiency:

- **Max batch size**: Configurable (default: 64 audit entries)
- **Max batch delay**: Configurable (default: 10ms)
- **Flush triggers**: Batch size reached or the current audit scan ends; `BatchDelay` controls fallback polling between scans

A batch that selects envelopes advances the cursor after the sink acknowledges all of them.

### Sink Implementations

| Sink | Config Value | Description |
|---|---|---|
| **NATS JetStream** | `nats` | Publishes to NATS JetStream for durable consumption. Requires `url` and `topic`. |
| **ClickHouse** | `clickhouse` | Inserts events into a ClickHouse table for analytics. Requires `dsn`. Optional `table` (default: `ledger_audit_events`). Stores exact audit-envelope JSON as text. `ReplacingMergeTree` groups rows by audit sequence; deduplication is eventual, so exact queries use `FINAL` or `GROUP BY`. |
| **Kafka** | `kafka` | Publishes to Apache Kafka topics. Requires `brokers` and `topic`. Optional TLS and SASL authentication (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512). `Publish` waits for every message in the batch to be acknowledged before the cursor advances. The producer uses `acks=all`, so the partition leader acknowledges a record only once every replica currently in the in-sync replica set (ISR) has it, and the idempotent producer with one in-flight request per broker so internal retries neither duplicate nor reorder records within a partition. Messages use the constant key `ledger`. Brokers must run Kafka 2.1 or later: the producer pins protocol version 2.1, and the sink is tested against Kafka 3.6; where broker ACLs are enforced, clusters before Kafka 2.8 also require the `IdempotentWrite` cluster permission for the sink principal. The producer settings alone do not make an acknowledged record survive a leader failover: `min.insync.replicas` is the minimum ISR size the broker requires to accept an `acks=all` write, not the number of acknowledgements, and with its default of 1 the ISR can shrink to the leader alone, which then acknowledges records no other replica holds. For acknowledged records to survive the loss of a broker, give the topic a replication factor of at least 3, set `min.insync.replicas` to at least 2 (writes then fail rather than succeed on a single replica), and keep `unclean.leader.election.enable=false` (the default) so an out-of-sync replica cannot become leader. |
| **HTTP Webhooks** | `http` | Sends individual HTTP POST requests per event. Requires `endpoint` URL. Optional `secret` for HMAC-SHA256 request signing (`X-Webhook-Signature` header). |
| **Databricks** | `databricks` | Inserts events into a Databricks SQL Warehouse table via Unity Catalog. Requires `server_hostname`, `http_path`, `catalog`, `schema`, `table`, and exactly one auth method (`token` for a Personal Access Token, or `oauth_m2m` with `client_id`/`client_secret` for OAuth M2M / service principal). |

New sink types can be added by implementing the `Sink` interface and adding a variant to `SinkConfig.oneof type`.

### Kafka message size

Ledger sends one Kafka record per selected audit entry, including every log
in that entry. Set `kafka.maxMessageBytes` on the sink configuration or
`--kafka-max-message-bytes` in ledgerctl. The unit is bytes. Omit the setting
or use `0` for Sarama's 1 MiB default (1,048,576 bytes). An explicit value
must be below Sarama's 100 MiB request limit. Ledger reports an invalid size
as a sink startup error.

Size the producer for the largest complete envelope after JSON or Protobuf
encoding. Allow room for the key, headers, and record overhead. Set the topic's
`max.message.bytes` above the producer limit to allow for Kafka record-batch
overhead. The broker's `message.max.bytes` supplies the default for topics
without an override. Check any managed-service cap and the broker's
`socket.request.max.bytes`, which applies to the whole request.

For example, set a 4 MiB producer limit and a 5 MiB limit on an existing topic.

```bash
kafka-configs.sh --bootstrap-server kafka:9092 --alter \
  --entity-type topics --entity-name ledger-events \
  --add-config max.message.bytes=5242880

ledgerctl events add-sink --name streaming --kafka-brokers kafka:9092 \
  --kafka-topic ledger-events --kafka-max-message-bytes 4194304
```

Review replica fetch settings (`replica.fetch.max.bytes`,
`replica.fetch.response.max.bytes`) and consumer fetch settings
(`max.partition.fetch.bytes`, `fetch.max.bytes`) for the larger batches.
These are fetch sizing controls. Kafka can exceed them for the first
record batch to allow progress. Verify delivery and consumption with a
representative large audit event.
See the Apache Kafka [topic](https://kafka.apache.org/37/configuration/topic-level-configs/),
[broker](https://kafka.apache.org/37/configuration/broker-configs/), and
[consumer](https://kafka.apache.org/37/configuration/consumer-configs/) settings.

When either side rejects a record, the sink keeps its previous cursor and
retries. Later entries remain pending until publication succeeds.
To change the producer limit on an existing sink, remove its configuration and
add it again with the same name and destination, preserving the other settings
and controller ownership if applicable. Ledger retains the cursor by sink name,
so delivery resumes after the last persisted audit sequence for that sink.

### HTTP acknowledgement and redirects

The HTTP sink acknowledges an event only after an event-bearing POST receives
2xx. This is a transport acknowledgement; it does not prove that the receiver
completed downstream business processing.

The sink never follows redirects. Any 3xx response, including the
method-preserving 307 and 308, is a delivery failure: configure the final URL as
the endpoint. Only the configured endpoint can acknowledge an event, so a login
page or another host cannot advance the sink cursor. The event body, its
`X-Webhook-Signature`, and the endpoint URL (through `Referer`) never reach a
redirect target, and a redirect cannot downgrade HTTPS to HTTP. The publication
error names the redirect status and the `Location` scheme, host, and path; it
omits the `Location` userinfo, query, and fragment.

If any event in a batch fails, publication stops and the batch cursor remains
unchanged. The emitter reports the error and retries the batch from that cursor,
including any preceding events already acknowledged. Receivers must deduplicate
redelivery. Restart resumes from the persisted cursor; successful publication
of the whole batch advances that cursor and clears the prior error.

### Topic/Subject Mapping

NATS uses `{topic}.audit`. Kafka uses the configured topic, a stable producer
key `ledger`, and the `event_version` header. HTTP publishes to its configured
URL. The analytical sinks insert one row per envelope with an exact
`audit_sequence`, the audited date, and the complete JSON in `data`. Store a
bucket's stream in its own table. ClickHouse deduplicates by audit sequence using
`ReplacingMergeTree`; use `FINAL` when a query requires immediate deduplication.

### NATS audit routing

Publish audit envelopes to `{topic}.audit`. A proposal can include multiple
ledgers. Configure stream filters and publish permissions for that audit subject.

## Configuration

### Raft-Replicated Configuration via gRPC

The event system is configured at runtime via gRPC RPCs that go through Raft consensus, providing:

- **Runtime configurability**: Change settings without restarting the service
- **Cluster-wide consistency**: Config is replicated to all nodes via Raft
- **Granular add/remove**: Add or remove individual sinks without affecting others
- **Implicit enable/disable**: Having at least one sink = events enabled; zero sinks = events disabled

#### SinkConfig Message

```protobuf
message SinkConfig {
  string name = 1;                       // Stable identifier for per-sink cursor/status keys
  oneof type {
    NatsSinkConfig nats = 2;             // NATS JetStream sink
    ClickHouseSinkConfig clickhouse = 3; // ClickHouse analytics sink
    KafkaSinkConfig kafka = 4;           // Apache Kafka sink
    HttpSinkConfig http = 5;             // HTTP webhook sink
    DatabricksSinkConfig databricks = 6; // Databricks SQL Warehouse sink
  }
  string format = 7;                     // "json" or "protobuf" (default: "json")
  int32 batch_size = 8;                  // Max audit entries per scan (default: 64)
  int64 batch_delay_ms = 9;              // Max delay before flush in ms (default: 10)
  repeated EventType event_types = 10;   // Empty = all events (default)
  string controller_id = 11;             // Opaque EventSink CR UID; empty for manual sinks
}

message NatsSinkConfig {
  string url = 1;                // NATS server URL
  string topic = 2;              // Topic/subject for events
}

message ClickHouseSinkConfig {
  string dsn = 1;                // e.g. "clickhouse://user:pass@host:9000/db"
  string table = 2;              // Table name (default: "ledger_audit_events")
}

message KafkaSinkConfig {
  repeated string brokers = 1;   // e.g. ["localhost:9092"]
  string topic = 2;              // Kafka topic name
  bool tls = 3;                  // Enable TLS
  string sasl_mechanism = 4;     // SASL mechanism: "", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"
  string sasl_username = 5;
  string sasl_password = 6;
  uint32 max_message_bytes = 7; // Producer record limit in bytes (0 uses 1 MiB)
}

message HttpSinkConfig {
  string endpoint = 1;           // Target URL (e.g. "https://example.com/webhooks/ledger")
  string secret = 2;             // Optional HMAC-SHA256 secret for X-Webhook-Signature header
}

message DatabricksSinkConfig {
  string server_hostname = 1;    // e.g. "adb-123456.azuredatabricks.net"
  string http_path = 2;          // SQL Warehouse HTTP path (e.g. "/sql/1.0/warehouses/abc123")
  string catalog = 4;            // Unity Catalog name (e.g. "main")
  string schema = 5;             // Schema name (e.g. "default")
  string table = 6;              // Table name (default: "ledger_audit_events")
  int32 port = 7;                // Port number (default: 443)
  oneof auth {                   // Exactly one auth method must be set
    string token = 7;                  // Personal Access Token (PAT)
    DatabricksOAuthM2M oauth_m2m = 8;  // OAuth M2M / service principal
  }
}

message DatabricksOAuthM2M {
  string client_id = 1;
  string client_secret = 2;
}
```

Each `SinkConfig` carries its own `format`, `batch_size`, `batch_delay_ms`, and `event_types` — there is no global events config. `controller_id` stores the opaque identity of the EventSink CR that created the sink; manually added sinks leave it empty. The Manager creates **one Emitter per named sink**, each with its own cursor (`[0x09][bucketID BE8][0x06][0x06][name]`) and status (`[0x09][bucketID BE8][0x06][0x08][name]`). Sinks progress independently — a failing sink does not block others. New sink types can be added as additional variants in the `SinkConfig.oneof type`.

#### Adding and Removing Sinks

Use `AddEventsSink` and `RemoveEventsSink` via the `Apply` RPC:

```bash
# Add a NATS sink with default settings
ledgerctl events add-sink --name primary --nats-url nats://localhost:4222 --nats-topic ledger.events

# Associate a sink with its EventSink CR
ledgerctl events add-sink --name controlled --nats-url nats://localhost:4222 --nats-topic ledger.events --controller-id <event-sink-cr-uid>

# Add a NATS sink with custom batch settings and protobuf format
ledgerctl events add-sink --name primary --nats-url nats://localhost:4222 --nats-topic ledger.events \
  --format protobuf --batch-size 128 --batch-delay-ms 50

# Add a ClickHouse sink for analytics
ledgerctl events add-sink --name analytics --clickhouse-dsn clickhouse://user:pass@localhost:9000/db

# Add a ClickHouse sink with custom table name
ledgerctl events add-sink --name analytics --clickhouse-dsn clickhouse://user:pass@localhost:9000/db --clickhouse-table my_events

# Add a Kafka sink
ledgerctl events add-sink --name streaming --kafka-brokers localhost:9092 --kafka-topic ledger-events

# Add a Kafka sink with SASL authentication
ledgerctl events add-sink --name streaming --kafka-brokers broker1:9092,broker2:9092 --kafka-topic ledger-events \
  --kafka-tls --kafka-sasl-mechanism SCRAM-SHA-256 --kafka-sasl-username user --kafka-sasl-password pass

# Add an HTTP webhook sink
ledgerctl events add-sink --name webhook --http-endpoint https://example.com/webhooks/ledger

# Add an HTTP webhook sink with HMAC signature verification
ledgerctl events add-sink --name webhook --http-endpoint https://example.com/webhooks/ledger --http-secret my-secret

# Remove a sink (events implicitly disabled when all sinks removed)
ledgerctl events remove-sink --name streaming

# Remove only the sink owned by this EventSink CR (atomic Raft guard)
ledgerctl events remove-sink --name controlled --controller-id <event-sink-cr-uid>
```

#### Reading Sink Configuration

Use `ledgerctl events list` to read all sink configurations and per-sink statuses:

```bash
ledgerctl events list
```

The response includes a list of `SinkConfig` entries (including `controller_id`) and a list of `SinkStatus` entries, one per configured sink, showing its cursor position and any active error. Statuses retained for removed sink names are not listed. `add-sink` rejects an existing name. A guarded `remove-sink` compares the requested identity with the current config during FSM apply; a mismatch rejects the removal and leaves the sink intact. Without an identity the command retains unconditional removal semantics.

#### Kubernetes Operator Configuration

The Ledger Operator maintains each NATS sink through a namespaced `EventSink`
resource that references a `Cluster` in the same namespace. The resource name
is the runtime sink name, and `spec.clusterRef` is immutable. The controller
waits for the StatefulSet rollout, compares the desired configuration with
`ledgerctl events list --json`, and uses the Raft-replicated add/remove API.
Creating or editing an `EventSink` does not change the pod-template hash or
restart Ledger. This first CRD surface covers NATS only. NATS URLs containing
userinfo are rejected because CR specs are not secret storage.

The Raft-replicated `SinkConfig.controller_id` stores the EventSink UID. A
matching name or configuration without that UID never grants ownership. The
controller uses a conditional remove that checks the UID during FSM apply, so
an ambiguous response can be retried from a fresh list without deleting an
external sink. A finalizer retains the EventSink during deletion until its
runtime sink is removed or the parent runtime has disappeared. A foreign
same-name sink is reported as a `Synced=False` conflict and left untouched.

An owned configuration change removes the old sink and recreates it on the
next pass. Ledger retains the per-name cursor, so committed events remain
eligible for at-least-once delivery after recreation. `Synced=True` means the
Raft configuration matches the EventSink; `status.cursor`, `status.error`, and
the `Delivering` condition expose the delivery state observed by the operator.
When Ledger lists an owned configuration without a corresponding sink status,
`Delivering=Unknown` until a status is observed; an empty error alone does not
establish delivery health.

NATS JetStream provisioning remains external to Ledger. A stream must already
capture `<topic>.audit`, and any Kubernetes NetworkPolicy must permit
egress from Ledger pods to the NATS service. Additional sink types can extend
the CRD without changing the runtime ownership model.

#### Config Persistence

Each sink config is stored in PebbleDB under key `[0x09][bucketID BE8][0x01][0x08][canonical_key]` (`BucketZoneAttributes` + `SubAttrSinkConfig`) and replicated via Raft. Sink configs follow the same **admission preload** pattern as other attributes (volumes, ledgers, etc.): they are cached in the dual-generation `AttributeCache` and preloaded from PebbleDB on demand by the admission layer when not guaranteed in cache. This avoids PebbleDB reads on the FSM hot path. On cache generation rotation, evicted sink configs are re-preloaded when next needed.

The `Manager` component watches for config changes via a channel from the FSM and reconciles the emitters/sinks accordingly.

### Data Flow

```
Client → gRPC Apply(AddEventsSinkRequest) → Admission → Raft consensus
  → FSM Apply → WriteSet.Merge() → PebbleDB ([0x09][bucketID BE8][0x01][0x08][canonical_key])
  → config change signal → Manager.reconcile()
  → Start/Stop Emitter + Sink

Client → gRPC Apply(RemoveEventsSinkRequest) → Admission → Raft consensus
  → FSM Apply → WriteSet.Merge() → PebbleDB (delete [0x09][bucketID BE8][0x01][0x08][canonical_key])
  → config change signal → Manager.reconcile()
  → Tear down Emitter + Sink
```

## At-Least-Once Guarantee

The emitter persists the per-sink audit cursor through Raft after the remote sink
acknowledges the envelopes. A crash or leadership change between external
delivery and cursor commit can redeliver the batch. Consumers should deduplicate
on the stream identity and `audit.sequence`. On leadership takeover, the new
emitter resumes from the stored audit sequence.

## Integration Points

### Write Path (No Changes)

The write path (API → Controller → Admission → Raft → FSM → PebbleDB) is **not modified**. Events are derived asynchronously from committed logs.

### FSM Notification Hook

The FSM notifies the event system via a `signal.Notifications` struct (from `internal/pkg/signal/`) shared between the FSM and the Manager. Both the events and mirror Managers receive their own `*signal.Notifications` instance, disambiguated via fx named tags (`name:"events"` / `name:"mirror"`). Notifications use a coalescing `Signal` type (buffered channel of size 1) — multiple rapid notifications are collapsed into a single wake-up, and the send is always non-blocking:

```go
// After committing a batch with new logs:
fsm.notifier.NotifyLogsCommitted(lastSeq)
if eventsConfigChanged {
    fsm.notifier.NotifyConfigChanged()
}
```

The FSM emits to a single `Notifier` interface; the bootstrap layer wires a `signal.FanOut` that dispatches to four independent `*signal.Notifications` instances: `events`, `mirror`, `index`, and `usage`. The `signal.Notifications` struct is created independently (no dependency on Node or Manager) to break the fx circular dependency between the Node (which contains the FSM) and the Manager (which needs the Node as a Proposer).

### fx Integration

The event system is wired into the application via `bootstrap.Module()`:

```go
// internal/bootstrap/module.go
fx.Provide(
    fx.Annotate(signal.NewNotifications, fx.ResultTags(`name:"events"`)),
    fx.Annotate(events.NewManager, fx.ParamTags(``, ``, ``, `name:"events"`)),
)
fx.Invoke(func(lc fx.Lifecycle, manager *events.Manager) {
    // Start/Stop the Manager background goroutine
})
```

Named fx tags (`name:"events"` / `name:"mirror"` / `name:"index"` / `name:"usage"`) disambiguate the four `*signal.Notifications` instances without requiring wrapper types. The Manager only activates emitters when the node becomes leader AND at least one sink is configured.

## Package Structure

```
internal/application/events/
  manager.go                            # Manager: one emitter per named sink, lifecycle, smart reconcile
  emitter.go                            # Emitter: scans audit entries, publishes envelopes, advances per-sink cursor
  sink.go                               # Sink interface definition
  sink_nats.go                          # NATS JetStream sink
  sink_clickhouse.go                    # ClickHouse analytics sink
  sink_kafka.go                         # Apache Kafka sink
  sink_http.go                          # HTTP webhook sink
  sink_databricks.go                    # Databricks SQL Warehouse sink
  sink_data_common.go                   # Shared data sink utilities (ClickHouse/Databricks)
  registry.go                           # Sink registry (maps config type to constructor)
  event.go                              # Event type, conversion from Log, serialization
  manager_test.go                       # Manager lifecycle and config change tests
  emitter_test.go                       # Emitter lifecycle tests
  emitter_integration_test.go           # Emitter integration tests with PebbleDB
  audit_delivery_test.go                # Whole-proposal selection and audit-envelope tests
  sink_nats_integration_test.go         # NATS sink integration tests
  sink_clickhouse_integration_test.go   # ClickHouse sink integration tests
  sink_kafka_integration_test.go        # Kafka sink integration tests
  sink_http_integration_test.go         # HTTP sink integration tests

misc/proto/events.proto                 # Event protobuf definition
internal/proto/eventspb/                # Generated protobuf code
```

## Observability

### Status and logging

`GetEventsSinks` returns each configured sink's replicated cursor and error.
Compare each cursor with the latest audit sequence to assess scan lag. A
filtered-only scan can advance the cursor without publishing an envelope.
The current emitter does not register the formerly documented
`ledger.events.*` counters or histograms.

Emitter startup/shutdown and publish failures are logged. Successful batch
publication is logged at trace level with the count and last sequence.

## Sequence Diagram: Normal Flow

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant Admission
    participant Raft
    participant FSM
    participant PebbleDB
    participant Emitter as EventEmitter
    participant Sink as Sink (NATS/Kafka/HTTP/ClickHouse/Databricks)

    Client->>API: CreateTransaction
    API->>Admission: Admit()
    Admission->>Raft: Propose
    Raft->>FSM: Apply entry
    FSM->>PebbleDB: Commit batch (audit seq=42)
    FSM->>Emitter: notify (channel)
    FSM-->>Admission: Future resolves (log)
    Admission-->>API: Log
    API-->>Client: Response

    Note over Emitter: Async, non-blocking
    Emitter->>PebbleDB: Read audit entries after cursor (seq=41)
    PebbleDB-->>Emitter: [Log seq=42]
    Emitter->>Emitter: Project audit entry and its logs
    Emitter->>Sink: Publish([AuditEvent seq=42])
    Sink-->>Emitter: ACK
    Emitter->>Raft: Propose EventsSinkUpdate(cursor=42, clear_error)
    Raft->>FSM: Apply → PebbleDB [0x09][bucketID BE8][0x06][0x06][sink_name] = 42
```

## Sequence Diagram: Crash Recovery

```mermaid
sequenceDiagram
    participant PebbleDB
    participant Emitter as EventEmitter
    participant Sink as Sink (NATS/Kafka/HTTP/ClickHouse/Databricks)

    Note over Emitter: Node restarts, becomes leader
    Emitter->>PebbleDB: Read cursor
    PebbleDB-->>Emitter: cursor = seq=40

    Emitter->>PebbleDB: Read audit entries after seq=40
    PebbleDB-->>Emitter: [Log seq=41, seq=42, seq=43]

    Note over Emitter: Re-emit (at-least-once)
    Emitter->>Sink: Publish([AuditEvent seq=41, 42, 43])
    Sink-->>Emitter: ACK
    Emitter->>Raft: Propose EventsSinkUpdate(cursor=43, clear_error)
    Raft->>FSM: Apply → PebbleDB [0x09][bucketID BE8][0x06][0x06][sink_name] = 43

    Note over Emitter: Switch to live tailing mode
```

## Future Considerations

- **Exactly-once semantics**: Could be achieved with transactional sinks (e.g., Kafka transactions) combined with the sequence-based deduplication.
- **Ledger-level filtering**: Per-sink event-type filtering already exists; ledger selection would need a separate contract.
- **Event replay API**: A gRPC endpoint to replay events from a given sequence (useful for bootstrapping new consumers).
- **Backpressure**: If the sink is slow, the emitter should apply backpressure (bounded buffer) rather than consuming unbounded memory.

### HTTP Webhook Details

A request contains one audit envelope. In addition to its content type, the
request carries `X-Event-Version` and `X-Audit-Sequence`. A configured HMAC
signs the exact outgoing request body in `X-Webhook-Signature`.

### Analytical sink details

The default destination table is `ledger_audit_events`. ClickHouse stores the
envelope in a String column and Databricks stores it in a STRING column. This
retains the exact JSON representation, including posting amounts beyond UInt64.
Databricks binds the audit sequence as decimal text and casts it to
`DECIMAL(20,0)` to cover the full unsigned sequence range.

## Sink connection URL admission

New NATS configurations require a scheme on every comma-separated server:
`nats://`, `tls://`, `ws://` or `wss://`. New ClickHouse configurations require
`clickhouse://`, `http://` or `https://`; multi-host authorities and HTTP proxy
query options retain their driver interpretation. Invalid syntax fails before
Raft, regardless of connector build tags. Existing persisted configurations are
not revalidated by workers or replay. See the
[connector admission contract](../admission/validation.md#connector-url-admission).
