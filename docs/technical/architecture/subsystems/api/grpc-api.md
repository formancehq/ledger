# gRPC API

Index authorization uses `ledger:ReadIndexes` for GetIndex,
GetIndexEntryStatus, ListIndexes, and GetIndexStatus, and
`ledger:WriteIndexes` for CreateIndex and DropIndex inside Apply.
`ReadLedger`, `ReadOps`, and `WriteLedger` do not authorize these index RPCs.
The four read RPCs use fixed `ReadIndexes` policies, independent of the
request's ledger filter. These choices do not change service method names or
messages.

## Overview

The gRPC API provides a programmatic interface for interacting with the ledger cluster. It is used for:

1. **Client applications**: Direct programmatic access to ledger operations
2. **Inter-node communication**: Request forwarding from followers to the leader
3. **CLI tools**: The `ledgerctl` command-line tool uses gRPC

`AnalyzeTransactions` streams progress while the controller scans a single
snapshot. If a progress event cannot be sent, the server cancels the scan's
context, lets the controller close its cursors and read handle, and returns the
send error. No result event is sent after that failure. This changes only the
failure path; successful events and the protobuf contract are unchanged.

Read RPCs that previously checked `ledger == ""` now call the generated
`ValidateInput` method on their request at the same point. An empty ledger
still returns `ErrLedgerNameRequired` for those RPCs. Generated validation also
rejects an empty ledger for `GetNumscript`, `ListNumscripts`,
`ListNumscriptVersions`, and `GetTemplateUsage`, and an empty script name for
`GetNumscript`, `ListNumscriptVersions`, and `GetTemplateUsage`. These inputs
previously reached the read controller and could return not-found or an empty
result. See the
[Numscript read contract](../scripting/numscript-library.md#concepts).
`GetAccount` also rejects an empty address. These input checks do not run
during Raft apply or replay.
Metadata-schema status and prepared-query list reads now reject an empty
ledger. Prepared-query execution also rejects an empty ledger or query name.
These requests previously reached the read controller and could return
not-found; valid requests are unchanged.

`GetIndex` and `GetIndexEntryStatus` require an index ID. Their empty ledger
continues to address bucket-scoped indexes.

The cluster drain RPCs use generated validation for both an empty epoch and the
128-byte maximum, retaining the existing `InvalidArgument` status and message.
Leadership transfer uses generated validation
for a zero transferee ID; zero in cluster-state requests remains meaningful.

New explicit postings with an empty source, destination or asset, or with an
invalid address or asset shape, are rejected during admission with the existing
validation reason. They no longer create an audited FSM refusal. Postings
produced by Numscript continue through FSM validation and retain an audited
failure when invalid. Previously committed orders retain their replay behavior.

### Restore-mode service lifetime

`RestoreService.StartDownloadBackup` deliberately detaches the transfer from
the initiating RPC so multi-hour downloads survive intermediary timeouts. The
job remains a child of the restore-mode application's lifetime. On Fx shutdown,
restore admission closes and the job context is canceled after any configured
grace period and before the HTTP health server and then gRPC stop. The service
then joins every admitted RPC and the
download job before closing its retained staging Pebble store. No join waits
while holding the service mutex used by job completion.

Each completed job cancels its own child context before signaling completion,
so retries do not retain completed jobs under the service lifetime context.
The production runner calls Fx `Stop` with no deadline, so its configured
`StopTimeout` does not bound this join. Synchronous client initialization and
filesystem cleanup must return before shutdown can finish. A custom embedder
that supplies a deadline to Fx `Stop` can receive a deadline error while a hook
is still running, and remaining hooks may be skipped. Forced process exit can
therefore leave staging files or an uncleanly closed staging store.

Explicit `CancelDownload` is narrower: it cancels the selected job, performs a
bounded wait for that job to drain, and leaves the restore-mode application
running so another download can be attempted.

## Cluster node identities

Configured Raft node IDs are nonzero unsigned 64-bit integers. Cluster state
must preserve their full value in node lists, leader/local identities and
per-node address, version and replication progress attribution. In particular,
IDs `1` and `4294967297` name different members despite sharing their low
32 bits. Targeted state requests and manual leadership transfer use the same
full-width identities. Store metrics requests (`GetPrimaryMetricsRequest.node_id`
and `GetSecondaryMetricsRequest.node_id`) also preserve the full target ID;
zero selects the local store. Unknown nonzero targets return the existing
node-not-reachable error without falling back to a colliding member.
Zero in `GetClusterStateRequest.node_id` still routes
to the leader, while zero is invalid for leadership transfer.

The six cluster identity fields use `uint64` at their original field numbers:
`GetClusterStateRequest.node_id`, `NodeInfo.id`, `ClusterState.leader`,
`ClusterState.local_node`, `TransferLeadershipRequest.transferee` and
`TransferLeadershipResponse.new_leader`. No parallel compatibility fields are
maintained. Both store-metrics target fields use `uint64` at field number 1.
See [protocol compatibility](protocol-compatibility.md#cluster-node-id-width)
for old-reader limits and rolling upgrades. These service projections and
control requests do not change persisted membership, Raft entries, audit
records, snapshots or backups.

## Connection

### Default Port

The public gRPC service server listens on port `8888` by default (configurable via
`--grpc-port`). The authenticated peer service server listens on port `8889` by
default (configurable via `--grpc-peer-port`).

> **Note**: There are three separate gRPC servers:
> - **Service server** (port 8888): External client-facing API (BucketService, ClusterService, Health)
> - **Peer service server** (port 8889): Follower-to-leader service forwarding; validates the cluster secret on TLS connections when configured
> - **Raft server** (port 7777): Internal inter-node communication (RaftTransport, SnapshotService)

The peer service server is an intra-cluster trust boundary, not a second public
API. It is reachable through the internal/headless service only; it is not
published by the public gRPC Ingress. Deployments should also use a
`NetworkPolicy` to allow the peer port only between Ledger pods. When a
`cluster-secret` is configured, callers over TLS on that network path must
present it; the secret is reserved for this internal listener. During an
`optional` TLS rollout, legacy plaintext peers are admitted without it but
are not trusted forwarding hops. When authentication is
disabled and no cluster secret is configured, the peer listener performs no
application-level credential check, so network isolation is the only boundary.

Persisted membership records advertise the peer service address, including its
peer port. After WAL replay or snapshot installation, Ledger runs the one-shot
rc.4 → rc.5 migration for records that still contain the public service port,
records the store-level membership format revision in Pebble, and then uses the
peer port for all subsequent writes. rc.4 and rc.5 are not mixed during this
migration.

### Connection Example

```go
import (
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"
    "github.com/formancehq/ledger/v3/internal/proto/servicepb"
    "github.com/formancehq/ledger/v3/pkg/grpcprotocol"
)

conn, err := grpc.NewClient(
    "localhost:8888",
    grpcprotocol.ClientOption(),
    grpc.WithTransportCredentials(insecure.NewCredentials()),
)
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

client := servicepb.NewBucketServiceClient(conn)
```

Every business RPC must declare the client's compiled service protocol revision.
`grpcprotocol.ClientOption()` supplies it on each unary and streaming call;
omitting it causes `FailedPrecondition` on servers enforcing EN-1851. Other
clients must send the revision they implement as `ledger-protocol-version`
metadata. See [service protocol compatibility](protocol-compatibility.md) for
diagnostic exemptions, revision maintenance, and adoption scope.

## Service Definition

`Discovery` returns the replica's committed `ClusterPolicy` as an optional
field. It is absent until a policy has been committed. Consumers of metadata
ceilings should use those effective values, refresh after a policy revision
change, and handle a limit rejection if the policy changes before a write.

The main service is `BucketService`:

> **Note:** The listing below is a partial excerpt. The actual `BucketService` in `misc/proto/bucket.proto` defines 30+ RPCs including prepared queries, numscript library, signing keys, index management, analysis, and more. See `bucket.proto` for the full definition.

```protobuf
service BucketService {
  // Read operations
  rpc ListLedgers(ListLedgersRequest) returns (stream LedgerInfo);
  rpc GetLedger(GetLedgerRequest) returns (LedgerInfo);
  rpc GetAccount(GetAccountRequest) returns (Account);
  rpc GetTransaction(GetTransactionRequest) returns (GetTransactionResponse);
  rpc ListTransactions(ListTransactionsRequest) returns (stream Transaction);

  // Write operations (unified Apply method)
  rpc Apply(ApplyRequest) returns (ApplyResponse);

  // Diagnostics
  rpc GetPrimaryMetrics(GetPrimaryMetricsRequest) returns (GetPrimaryMetricsResponse);
  rpc GetSecondaryMetrics(GetSecondaryMetricsRequest) returns (GetSecondaryMetricsResponse);
  rpc CheckStore(CheckStoreRequest) returns (stream CheckStoreEvent);

  // Audit
  rpc ListAuditEntries(ListAuditEntriesRequest) returns (stream AuditEntry);

  // ... and 20+ more RPCs (see bucket.proto for the full list)
}
```

`ClusterService.GetDataVolumeBreakdown` is a separate, authenticated node-local
scan of allocated blocks under the data directory. It deduplicates hard links
and reports incomplete scans explicitly. Its `data_volume` sample is the same
filesystem-level measurement exposed by `GetDiskUsage`, so callers must not
expect exact equality with the scanned file total. See the
[CLI contract](../../../../ops/cli.md#cluster-data-volume-breakdown).

`ClusterService.GetDiskUsage` is a node-local diagnostic RPC: it is not
forwarded to the leader. Its WAL and data `VolumeUsage` messages contain the
last known bytes plus collection state:

- `valid` reports whether the latest `Statfs` attempt succeeded;
- `sample_age_ms` is computed on the serving node and is the machine-readable
  freshness signal, avoiding cross-node clock arithmetic;
- `observed_at_us` is the last successful sample time for diagnostics;
- `error` is diagnostic text and must never be parsed for control decisions.

When `valid` is false, `used_bytes`, `total_bytes`, and `observed_at_us` may be
the last successful values. Health and operator control loops reject invalid or
older-than-one-minute samples.

## Read Operations

### Analyze Numscript source

`BucketService.AnalyzeNumscript` takes source text and the required language
version `v1`. It returns sorted external inputs and typed diagnostics in the
response. It needs query-read authorization and never accesses a ledger or
changes state. See the [scripting contract](../scripting/numscript-library.md#read-only-source-analysis)
for feature and diagnostic behavior.

### Ledger configuration confidentiality

GetLedger and ListLedgers return detached credential-safe views, including
checkpoint reads. Mirror workers and stored configuration retain original
credentials. See [LedgerInfo read contract](ledger-info.md).

### ListLedgers

Streams all ledgers in the cluster.

```go
stream, err := client.ListLedgers(ctx, &servicepb.ListLedgersRequest{})
if err != nil {
    return err
}

for {
    ledger, err := stream.Recv()
    if err == io.EOF {
        break
    }
    if err != nil {
        return err
    }
    fmt.Printf("Ledger: %s (ID: %d)\n", ledger.Name, ledger.Id)
}
```

### GetLedger

Retrieves a ledger by name.

```go
ledger, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{
    Ledger: "my-ledger",
})
if err != nil {
    return err
}
fmt.Printf("Ledger: %s, Created: %v\n", ledger.Name, ledger.CreatedAt)
```

### GetAccount

Retrieves an account with its volumes.
An empty `address` is rejected as invalid input before reading the store.

```go
account, err := client.GetAccount(ctx, &servicepb.GetAccountRequest{
    Ledger:  "my-ledger",
    Address: "users:alice",
})
if err != nil {
    return err
}

fmt.Printf("Account: %s\n", account.GetAddress())
for _, entry := range account.GetVolumes() {
    volumes := entry.GetVolumes()
    fmt.Printf("  %s: input=%s, output=%s, balance=%s\n",
        entry.GetAsset(), volumes.GetInput().DecimalString(),
        volumes.GetOutput().DecimalString(), volumes.GetBalance().DecimalString())
}
```

The protobuf fields are typed arbitrary-precision integers (`BigUint` and
`SignedBigInt`). The helper calls above render their canonical decimal values;
the HTTP projection emits the same values as JSON strings.

### GetTransaction

Retrieves a transaction by ID.
An ID of 0 remains valid input: mirror ingestion preserves the source
transaction ID, which can be zero. A missing transaction, including ID 0 when
none is stored, returns not-found. The protobuf wire format and service
protocol revision are unchanged.

```go
resp, err := client.GetTransaction(ctx, &servicepb.GetTransactionRequest{
    Ledger:        "my-ledger",
    TransactionId: 1,
})
if err != nil {
    return err
}

tx := resp.Transaction
fmt.Printf("Transaction %d: %d postings\n", tx.Id, len(tx.Postings))
for _, p := range tx.Postings {
    fmt.Printf("  %s -> %s: %s %s\n", p.Source, p.Destination, p.Amount, p.Asset)
}
```

## Write Operations

All write operations go through the unified `Apply` method, which accepts a batch of requests.
To execute a Numscript independently of transaction creation, send a
`LedgerApplyRequest` with `LedgerAction.execute_numscript`. Its payload accepts
an inline script or a saved script selector, with an optional transaction reference.
The reference requires postings. A metadata-only result returns
`METADATA_ONLY_REFERENCE` if the reference passes length and uniqueness checks first.
For an `Apply` batch, `execute_numscript` permits
`skippable_reasons: [ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT]`. A replay
of a previously created referenced transaction then returns an `OrderSkipped`
log and can atomically commit later batch orders, including a consumer cursor.
The Apply result contains a `CreatedTransaction` log when the script produces
postings, or an `AccountMetadataUpdated` log when it only updates account
metadata. `LedgerAction.create_transaction` still accepts Numscript, but the
script must produce postings.

### Request Structure

> ⚠️ **Breaking wire-contract change.** `ApplyRequest` is now a signed-or-unsigned
> wrapper over an `ApplyBatch` (the atomic unit). Idempotency and signing are
> **per batch**, not per request: `Request.idempotency_key` and the per-`Order`
> signature are gone, replaced by `ApplyBatch.idempotency_key` and a single
> `SignedApplyBatch` over the whole batch. Clients **must** be regenerated
> against the new proto; mixed client/server versions and rolling wire-format
> upgrades are not supported for this change (single-version cluster contract,
> same posture as `common.proto`).

```protobuf
// The Apply RPC input: one atomic batch, signed or unsigned at the batch level.
message ApplyRequest {
  oneof variant {
    ApplyBatch unsigned = 1;
    signature.SignedApplyBatch signed = 2;   // payload = serialized ApplyBatch
  }
  // forwarded_caller_snapshot + skip_response sit OUTSIDE the signed payload:
  common.CallerSnapshot forwarded_caller_snapshot = 3;  // follower-forwarded, honored only cluster-internal
  bool skip_response = 4;  // strip log payloads from response (only sequence returned)
}

// ApplyBatch is the atomic unit — ordered requests applied all-or-nothing,
// identified for idempotency by one key, and signed as a whole (its composition
// and ordering are authenticated). See docs/ops/signing.md.
message ApplyBatch {
  repeated Request requests = 1;
  string idempotency_key = 2;  // optional; one identity for the whole batch
}

message Request {
  reserved 1;
  reserved "idempotency_key";  // moved to ApplyBatch (idempotency is per batch)
  oneof type {
    LedgerApplyRequest apply = 2;        // Ledger operations
    CreateLedgerRequest create_ledger = 3;
    DeleteLedgerRequest delete_ledger = 4;
  }
  reserved 5;
  reserved "signature";  // signing is per batch (SignedApplyBatch), not per request
}

message LedgerApplyRequest {
  string ledger = 1;
  oneof data {
    CreateTransactionPayload create_transaction = 2;
    SaveMetadataCommand add_metadata = 3;
    RevertTransactionPayload revert_transaction = 4;
    DeleteMetadataCommand delete_metadata = 5;
  }
}
```

### Create Ledger

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        IdempotencyKey: "create-ledger-123",
        Type: &servicepb.Request_CreateLedger{
            CreateLedger: &servicepb.CreateLedgerRequest{
                Name: "my-ledger",
                Metadata: &commonpb.MetadataSet{
                    Metadata: []*commonpb.Metadata{
                        {Key: "environment", Value: &commonpb.MetadataValue{Value: "production"}},
                    },
                },
            },
        },
    }),
})
```

### Delete Ledger

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        Type: &servicepb.Request_DeleteLedger{
            DeleteLedger: &servicepb.DeleteLedgerRequest{
                Name: "my-ledger",
            },
        },
    }),
})
```

### Create Transaction

#### With Postings

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        IdempotencyKey: "tx-123",
        Type: &servicepb.Request_Apply{
            Apply: &servicepb.LedgerApplyRequest{
                Ledger: "my-ledger",
                Data: &servicepb.LedgerApplyRequest_CreateTransaction{
                    CreateTransaction: &servicepb.CreateTransactionPayload{
                        Postings: []*commonpb.Posting{{
                            Source:      "world",
                            Destination: "users:alice",
                            Amount:      bigIntToProto(big.NewInt(1000)),
                            Asset:       "USD/2",
                        }},
                        Reference: "payment-123",
                        Metadata: &commonpb.MetadataSet{
                            Metadata: []*commonpb.Metadata{
                                {Key: "description", Value: &commonpb.MetadataValue{Value: "Initial deposit"}},
                            },
                        },
                    },
                },
            },
        },
    }),
})
```

#### With Numscript

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        Type: &servicepb.Request_Apply{
            Apply: &servicepb.LedgerApplyRequest{
                Ledger: "my-ledger",
                Data: &servicepb.LedgerApplyRequest_CreateTransaction{
                    CreateTransaction: &servicepb.CreateTransactionPayload{
                        Script: &commonpb.Script{
                            Plain: `
                                send [USD/2 100] (
                                    source = @users:alice
                                    destination = @users:bob
                                )
                            `,
                        },
                    },
                },
            },
        },
    }),
})
```

### Revert Transaction

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        IdempotencyKey: "revert-tx-1",
        Type: &servicepb.Request_Apply{
            Apply: &servicepb.LedgerApplyRequest{
                Ledger: "my-ledger",
                Data: &servicepb.LedgerApplyRequest_RevertTransaction{
                    RevertTransaction: &servicepb.RevertTransactionPayload{
                        TransactionId:   1,
                        Force:           false, // Set true to ignore insufficient balance
                        AtEffectiveDate: false, // Set true to use original timestamp
                    },
                },
            },
        },
    }),
})
```

### Save Metadata

#### Account Metadata

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        Type: &servicepb.Request_Apply{
            Apply: &servicepb.LedgerApplyRequest{
                Ledger: "my-ledger",
                Data: &servicepb.LedgerApplyRequest_AddMetadata{
                    AddMetadata: &commonpb.SaveMetadataCommand{
                        Target: &commonpb.Target{
                            Target: &commonpb.Target_Account{
                                Account: &commonpb.TargetAccount{Addr: "users:alice"},
                            },
                        },
                        Metadata: &commonpb.MetadataSet{
                            Metadata: []*commonpb.Metadata{
                                {Key: "kyc_status", Value: &commonpb.MetadataValue{Value: "verified"}},
                            },
                        },
                    },
                },
            },
        },
    }),
})
```

#### Transaction Metadata

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        Type: &servicepb.Request_Apply{
            Apply: &servicepb.LedgerApplyRequest{
                Ledger: "my-ledger",
                Data: &servicepb.LedgerApplyRequest_AddMetadata{
                    AddMetadata: &commonpb.SaveMetadataCommand{
                        Target: &commonpb.Target{
                            Target: &commonpb.Target_TransactionId{
                                TransactionId: 1,
                            },
                        },
                        Metadata: &commonpb.MetadataSet{
                            Metadata: []*commonpb.Metadata{
                                {Key: "reconciled", Value: &commonpb.MetadataValue{Value: "true"}},
                            },
                        },
                    },
                },
            },
        },
    }),
})
```

### Delete Metadata

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        Type: &servicepb.Request_Apply{
            Apply: &servicepb.LedgerApplyRequest{
                Ledger: "my-ledger",
                Data: &servicepb.LedgerApplyRequest_DeleteMetadata{
                    DeleteMetadata: &commonpb.DeleteMetadataCommand{
                        Target: &commonpb.Target{
                            Target: &commonpb.Target_Account{
                                Account: &commonpb.TargetAccount{Addr: "users:alice"},
                            },
                        },
                        Key: "kyc_status",
                    },
                },
            },
        },
    }),
})
```

## Batch Operations

The `Apply` method accepts multiple requests, enabling batch operations:

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(
        // Request 1: Create ledger
        &servicepb.Request{
            Type: &servicepb.Request_CreateLedger{
                CreateLedger: &servicepb.CreateLedgerRequest{Name: "ledger-a"},
            },
        },
        // Request 2: Create transaction in another ledger
        &servicepb.Request{
            IdempotencyKey: "tx-batch-1",
            Type: &servicepb.Request_Apply{
                Apply: &servicepb.LedgerApplyRequest{
                    Ledger: "ledger-b",
                    Data: &servicepb.LedgerApplyRequest_CreateTransaction{
                        CreateTransaction: &servicepb.CreateTransactionPayload{
                            Postings: []*commonpb.Posting{{
                                Source:      "world",
                                Destination: "bank",
                                Amount:      bigIntToProto(big.NewInt(1000)),
                                Asset:       "USD/2",
                            }},
                        },
                    },
                },
            },
        },
    ),
})

// Each request produces one log entry
for i, log := range resp.Logs {
    fmt.Printf("Request %d: Log sequence %d\n", i, log.Sequence)
}
```

### Skip Response

For high-throughput ingestion scenarios where the client does not need the full response payload, set `skip_response: true`. The server returns one log per request containing only the `sequence` number, skipping response signing and payload serialization:

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes:    servicepb.UnsignedEnvelopes(requests...),
    SkipResponse: true,
})

// Logs contain only the sequence number; all other fields are empty
for _, log := range resp.Logs {
    fmt.Printf("Committed: sequence %d\n", log.Sequence)
}
```

## Response Structure

### ApplyResponse

```protobuf
message ApplyResponse {
  repeated Log logs = 1;  // One log per request
}

message Log {
  fixed64 sequence = 1;     // Global log sequence number
  LogPayload payload = 2;   // Log content (varies by operation type)
  Idempotency idempotency = 3;
}
```

### Log Payload Types

| Operation | Payload Type | Content |
|-----------|--------------|---------|
| Create ledger | `CreatedLedgerLog` | `LedgerInfo` |
| Delete ledger | `DeletedLedgerLog` | `LedgerInfo` (with `deleted_at`) |
| Create transaction | `ApplyLedgerLog` → `CreatedTransaction` | `Transaction` + account metadata |
| Revert transaction | `ApplyLedgerLog` → `RevertedTransaction` | Reverted ID + revert transaction |
| Save metadata | `ApplyLedgerLog` → `SavedMetadata` | Target + metadata |
| Delete metadata | `ApplyLedgerLog` → `DeletedMetadata` | Target + key |

## Idempotency

Include an `idempotency_key` in any request for safe retries:

```go
resp, err := client.Apply(ctx, &servicepb.ApplyRequest{
    Envelopes: servicepb.UnsignedEnvelopes(&servicepb.Request{
        IdempotencyKey: "unique-request-id-123",
        Type: &servicepb.Request_Apply{...},
    }),
})
```

**Behavior:**
- **New key**: Request is processed normally
- **Same key + same content**: Returns reference to original log
- **Same key + different content**: Returns `idempotency key conflict` error

See [Idempotency](../admission/idempotency.md) for detailed documentation.

## Error Handling

### BusinessError Wrapper

Processing errors (insufficient funds, ledger not found, etc.) are wrapped in a `BusinessError` struct in the FSM layer. The gRPC interceptor converts `BusinessError` instances to proper gRPC status codes with structured `google.rpc.ErrorInfo` details. This allows clients to programmatically identify error types without parsing error messages.

Unknown errors, `KindInternal` errors, and recovered panics are logged with a generated `correlation_id`. When the RPC span is recording, the same log also carries `trace_id` and `span_id`, and the span records the correlation ID and error. This applies to both unary and streaming interceptors. Unknown errors and panics return sanitized messages containing the correlation ID; recognized `KindInternal` errors retain their status and reason. `INDEX_INCONSISTENT` and `COVERAGE_MISS` use generic public messages (`index is inconsistent` and `preload coverage miss`) and empty `ErrorInfo.metadata`. Other local domain errors render their public message and metadata from explicit stable facts. Diagnostic `Error()` text does not enter the audit chain or public response, with one exception: a Numscript compile capacity rejection uses the Numscript library's message, which names the exceeded bound, and empty metadata. That rejection is never committed.

Failures reading the staged restore configuration retain `Internal` but return
a generic message with a correlation ID. The handler records the underlying cause
before constructing the status, so the interceptor's existing-status passthrough cannot expose a raw storage error. Validation and
other intentionally authored gRPC statuses keep their existing behavior.

Each business error response includes:
- A **gRPC status code** (e.g., `NOT_FOUND`, `ALREADY_EXISTS`, `FAILED_PRECONDITION`)
- A **human-readable message** rendered from the stable failure code and facts
- An **`ErrorInfo` detail** with:
  - `reason`: Machine-readable constant (e.g., `LEDGER_ALREADY_EXISTS`)
  - `domain`: Always `"ledger"`
  - `metadata`: Explicit stable fact keys and values; no diagnostic prose

### gRPC Status Codes

Forwarded decoded errors are re-emitted from `grpcerr.OriginalStatus` before
generic status conversion, so outer routing context cannot replace the public
message. All status details are preserved, including details beyond `ErrorInfo`.
Streaming cursors also preserve these decoded statuses before interpreting raw
`Canceled` as EOF or a retryable transport failure. An unknown Ledger reason
carried by `Canceled` remains an error with its original details.

A handler that ends with `Canceled` after its incoming deadline has passed is
reported as `DeadlineExceeded`, keeping its message and details. grpc-go
cancels the handler context from its own deadline timer, which can fire before
the context's deadline timer, so a call forwarded with that context fails with
`Canceled` although nobody cancelled it. `Canceled` before the deadline, or on
a call without one, is unchanged. grpc-go's client applies the same rule to a
`RST_STREAM` cancellation. This applies to every unary and streaming
service-plane RPC through the error-conversion interceptors.

Unary leader forwarding also distinguishes a local peer-connection teardown
from caller cancellation (EN-2212). `grpcerr.Conn.Invoke` maps grpc-go's exact
bare `ErrClientConnClosing` to `Unavailable` only when the actual local
`ClientConn` is shut down and the caller context is still live. It preserves
the transport message. Caller cancellation, unrelated `Canceled`, a server
status on a live connection, and statuses carrying details retain their
existing handling; `Unknown` is not made retryable. Forwarding does not retry.

This requires `NewConn` to wrap a connection that exposes its own `GetState()`;
the leader-forwarding call site passes a raw `*grpc.ClientConn`. A decorator
must forward the state of the connection used for `Invoke`. Implementations
without `GetState()` retain error reconstruction but not this normalization. Shutdown
is observed after the invocation returns; it is not atomic with status delivery
and does not prove the status's origin. An identical bare peer-authored
`Canceled` received just before local closure is also mapped to `Unavailable`.
Snapshotting state immediately after the call cannot eliminate that window.
`TestConn_ServerStatusBeforeLocalShutdown` deterministically receives the peer
status before closing the real connection, pinning this residual limit and
preservation of unrelated, `Unknown`, and structured statuses during closure.

This is an interrupted outcome, not a definitive business rejection:
`Unavailable` can arrive **after a write has committed** when its response is
lost. A client retry must retain the original idempotency key and payload.
Without a key, replaying the request may execute it again.
`pkg/actions/grpc_test.go` count attempts against a server that always returns
`Unavailable`. `actions.GRPCRetryPolicy` allows five total attempts, grpc-go's
default cap, with four exponential backoffs totaling 3.75s before jitter. This
covers the default 1–2s leader-election window without extending every failed
call to the former declared 50 attempts. The Antithesis per-node connections
use their retry interceptors without a second native retry policy.

Maintenance rejections retain `Unavailable`, the Ledger `MAINTENANCE_MODE`
reason, and their original public message and details. The unary and streaming
error interceptors attach `grpc-retry-pushback-ms: -1` so native gRPC retries stop
when this rejection arrives. The serving node derives the hint from the
validated reason/code pair, including decoded leader errors; it does not rely
on forwarding the leader's trailers. Bare `Unavailable`, foreign details, and
invalid reason/code pairs do not receive the hint. Ordinary transient failures
retain the five-attempt policy. The transport regressions in
`internal/adapter/grpc/maintenance_retry_test.go` exercise the actual error
interceptors with that policy and preserve the complete status across both
unary and streaming calls.

Existing clients can decode the same status and details without a protocol
revision change. Native retry suppression takes effect when the client-facing
server is upgraded; an older forwarding node may still retry during rollout.
No client configuration or persisted-state migration is required. Explicit
application retry loops can continue across maintenance, as the Antithesis
retry-forever client does below. The hint does not prove that an earlier attempt
failed to commit; keyed recovery still requires the same key and payload.

The regressions in
`tests/antithesis/workload/internal/client_transport_test.go` commit against a
real Ledger node and close the peer connection before response delivery. They
retain the native gRPC retry control and separately exercise the actual
`NewGRPCConn` interceptor configuration, returning the original outcome with
a single transaction and balance effect. In retry-forever mode, a later attempt
that hits the real maintenance gate is retried rather than reported: the gate precedes the FSM's
idempotency replay, so refusing a committed write there says nothing about the
commit. Once maintenance is disabled the same key and payload surface the
original result. This transport result alone does not prove a failed second
revert.
The fixture also passes the actual forwarded close error to
`IsAmbiguousCommit`, guarding the cross-package wire contract against drift.

| Code | Condition |
|------|-----------|
| `OK` | Request succeeded |
| `NOT_FOUND` | Ledger, account, or transaction not found |
| `ALREADY_EXISTS` | Ledger already exists, idempotency key conflict, reference conflict |
| `INVALID_ARGUMENT` | Invalid request parameters, Numscript parse error, validation error |
| `FAILED_PRECONDITION` | Insufficient balance, transaction already reverted, balance not found |
| `UNAVAILABLE` | No leader, local Raft stopped, a required capability unavailable during upgrade, or a request deadline expiring while admission waits for activation (client should retry) |
| `INTERNAL` | Unrecognized business error |

### Error Reason Constants

A cluster command interrupted by local Raft shutdown returns `UNAVAILABLE`,
including when the stopped sentinel is wrapped by the caller. Unary and streaming
RPCs share this mapping so clients can retry against a live node during a restart.
Unclassified failures still return a sanitized `UNKNOWN` with a correlation ID.
This status correction preserves protocol revision 40 and changes no protobuf
fields, committed state, audit records, snapshots, or backups. During a rolling
upgrade, older nodes can still return `UNKNOWN` for this shutdown condition.

A revert prepared while a cluster member lacks `RevertReversePostingOrder` returns
`UNAVAILABLE` with `ErrorInfo.reason` set to `CAPABILITY_UNAVAILABLE` before
Raft submission. Once all members advertise it, admission waits for
activation; its request deadline may expire during that wait. Retry the same
request and idempotency key after activation commits. This changes status
behavior without changing protobuf fields or protocol revision 40.

All business errors carry an `ErrorInfo` detail with a machine-readable reason. The reason constants are defined in `internal/domain/processing/errors.go` and shared between server and client.

When activation is pending, admission re-prepares the request until it commits.
If the request deadline expires first, the server converts the context deadline
to gRPC `UNAVAILABLE` without the `CAPABILITY_UNAVAILABLE` reason. A client or
intermediary may instead observe `DEADLINE_EXCEEDED` when its own deadline
expires before that server status arrives; either result calls for a retry with
the original idempotency key after activation.

The caller-attribution guard is not a business error: it is an internal
trust-boundary violation. It has no `ErrorReason`, `ErrorInfo`, or public
diagnostic text. Admission rejects it before proposing, and the FSM rejects a
malformed committed entry before audit or business-state mutation; gRPC returns
only `INTERNAL` with the generic `internal error` message.

| Error | gRPC Code | Reason | Metadata |
|-------|-----------|--------|----------|
| Ledger already exists | `ALREADY_EXISTS` | `LEDGER_ALREADY_EXISTS` | `name` |
| Ledger not found | `NOT_FOUND` | `LEDGER_NOT_FOUND` | `name` |
| Idempotency key conflict | `ALREADY_EXISTS` | `IDEMPOTENCY_KEY_CONFLICT` | `key` |
| Transaction reference conflict | `ALREADY_EXISTS` | `TRANSACTION_REFERENCE_CONFLICT` | `ledgerId`, `reference` |
| Transaction not found | `NOT_FOUND` | `TRANSACTION_NOT_FOUND` | `transactionId` |
| Transaction already reverted | `FAILED_PRECONDITION` | `TRANSACTION_ALREADY_REVERTED` | `transactionId` |
| Insufficient funds | `FAILED_PRECONDITION` | `INSUFFICIENT_FUNDS` | `account`, `asset`, `amount`, `balance` |
| Balance not found | `FAILED_PRECONDITION` | `BALANCE_NOT_FOUND` | `account`, `asset` |
| Balance not preloaded | `UNAVAILABLE` | `BALANCE_NOT_PRELOADED` | `account`, `asset`, `color` (public context; no audited facts) |
| Numscript parse error | `INVALID_ARGUMENT` | `NUMSCRIPT_PARSE_ERROR` | *(none; use the rendered status message)* |
| Numscript compile error | `INVALID_ARGUMENT` | `NUMSCRIPT_COMPILE_ERROR` | Variant-specific structured facts, when available; no diagnostic `details` field |
| Numscript execution error | `FAILED_PRECONDITION` | `NUMSCRIPT_EXECUTION_ERROR` | Variant-specific structured facts, when available; no diagnostic `detail` field |
| Validation error | `INVALID_ARGUMENT` | `VALIDATION` | *(none)* |

### Error Handling Example (with ErrorInfo)

```go
import (
    "google.golang.org/genproto/googleapis/rpc/errdetails"
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
)

resp, err := client.Apply(ctx, req)
if err != nil {
    st, ok := status.FromError(err)
    if !ok {
        return fmt.Errorf("unknown error: %w", err)
    }

    // Extract structured error details
    for _, detail := range st.Details() {
        if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == "ledger" {
            switch info.Reason {
            case "INSUFFICIENT_FUNDS":
                fmt.Printf("Account %s has insufficient %s: needed %s, available %s\n",
                    info.Metadata["account"], info.Metadata["asset"],
                    info.Metadata["amount"], info.Metadata["balance"])
            case "LEDGER_NOT_FOUND":
                fmt.Printf("Ledger %s does not exist\n", info.Metadata["name"])
            case "LEDGER_ALREADY_EXISTS":
                fmt.Printf("Ledger %s already exists\n", info.Metadata["name"])
            case "TRANSACTION_ALREADY_REVERTED":
                fmt.Printf("Transaction %s is already reverted\n", info.Metadata["transactionId"])
            case "NUMSCRIPT_PARSE_ERROR":
                fmt.Printf("Script error: %s\n", st.Message())
            default:
                fmt.Printf("Business error [%s]: %s\n", info.Reason, st.Message())
            }
            return
        }
    }

    // Fallback: handle by status code only
    switch st.Code() {
    case codes.Unavailable:
        // No leader — retry (handled automatically by gRPC retry policy)
        return fmt.Errorf("no leader available: %s", st.Message())
    default:
        return fmt.Errorf("gRPC error %s: %s", st.Code(), st.Message())
    }
}
```

### Architecture

The error flow is:

```
Processor (returns typed error)
  → Machine.applyProposal (wraps in BusinessError)
    → Future / Admission / Controller
      → gRPC interceptor (converts BusinessError → Status + ErrorInfo)
        → Client (extracts ErrorInfo, reconstructs typed error)
```

**Server side** (`internal/adapter/grpc/errors.go`):
- `businessErrorToGRPCStatus()` uses `errors.As` to safely match error types through the chain
- Attaches `errdetails.ErrorInfo` with reason, domain, and metadata

**Client side** (`cmd/ledgerctl/errors.go`):
- `businessErrorFromGRPC()` extracts `ErrorInfo` from gRPC status details
- Reconstructs the original typed error from reason + metadata

## Store Check

Verify store integrity (hash chain and derived data consistency):

```go
stream, err := client.CheckStore(ctx, &servicepb.CheckStoreRequest{})
if err != nil {
    return err
}

for {
    event, err := stream.Recv()
    if err == io.EOF {
        break
    }
    if err != nil {
        return err
    }
    if e := event.GetError(); e != nil {
        fmt.Printf("Error: %s - %s\n", e.ErrorType, e.Message)
    }
    if p := event.GetProgress(); p != nil {
        fmt.Printf("Progress: %d/%d\n", p.LogsChecked, p.TotalLogs)
    }
}
```

## Audit Entries

Public audit and system-log reads project connection credentials out of
historical records. The projection also covers serialized orders and signed
batch payloads. A redacted payload is not the original audit hash or signature
preimage; signature bytes are omitted when its payload changes. The stored
audit and log records remain intact. See [historical secret projection](historical-secret-projection.md).

List audit trail entries (success and failure):

```go
stream, err := client.ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
	Options: &commonpb.ListOptions{
		PageSize: 100,
		Filter: auditFilter, // Bare audit fields, e.g. ledger/outcome/idempotency_key.
	},
})
if err != nil {
    return err
}

for {
    entry, err := stream.Recv()
    if err == io.EOF {
        break
    }
    if err != nil {
        return err
    }
    fmt.Printf("Audit #%d: proposal=%d\n", entry.Sequence, entry.ProposalId)
}
```

Live requests first linearize through Raft and capture one fixed main-store
snapshot horizon. A filter containing any field other than `seq` then waits for
the audit projection to certify that horizon before compiling candidates from
its aligned snapshot; the matching `AuditEntry` values are loaded from the same
main-store snapshot. Unfiltered requests and `seq`-only conjunctions scan the
audit zone directly and do not wait for the audit projection. Checkpoint reads
use the projection snapshots frozen with the checkpoint.

`AUDIT_FIELD_IDEMPOTENCY_KEY` accepts string equality and string-prefix
conditions. It resolves through the audit secondary index and can return
multiple entries for one key when the key was reused after its deduplication
TTL expired. This is an additive request capability: existing request and
response interpretations remain unchanged, so service protocol revision 10 is
retained.

## Store Metrics

Retrieve Pebble storage metrics (useful for monitoring):

```go
metrics, err := client.GetPrimaryMetrics(ctx, &servicepb.GetPrimaryMetricsRequest{})
if err != nil {
    return err
}

if metrics.Available {
    m := metrics.Metrics
    fmt.Printf("Block Cache: hits=%d misses=%d\n", 
        m.BlockCache.Hits, m.BlockCache.Misses)
    fmt.Printf("MemTable: size=%d count=%d\n",
        m.MemTable.Size, m.MemTable.Count)
    fmt.Printf("Disk Usage: %d bytes\n", m.DiskSpaceUsage)
}
```

## CLI Usage

The `ledgerctl` CLI tool uses gRPC internally:

```bash
# List ledgers
ledgerctl ledgers list --addr localhost:8888

# Create a ledger
ledgerctl ledgers create my-ledger --addr localhost:8888

# Get an account
ledgerctl accounts get --ledger my-ledger --addr users:alice --addr localhost:8888

# Get a transaction
ledgerctl transactions get --ledger my-ledger --id 1 --addr localhost:8888

# Create a transaction
ledgerctl transactions create --ledger my-ledger \
  --posting "world,users:alice,100,USD/2" \
  --addr localhost:8888
```

## Request Forwarding

When a gRPC request reaches a follower node, it is automatically forwarded to the leader via the **ServiceConnectionPool** (connecting to the leader's peer service port, `8889` by default and configurable via `--grpc-peer-port`):

```
┌────────────┐   gRPC:8888   ┌────────────┐  Forward:8889  ┌────────────┐
│   Client   │───────────────▶  Follower  │────────────────▶   Leader   │
└────────────┘               └────────────┘                └────────────┘
       ▲                            │                            │
       │                            │                            │
       └────────────────────────────┴────────────────────────────┘
                           Response returned
```

This is transparent to the client - the client can connect to any node. The `RoutedController` handles leader detection and request forwarding.

## Proto Files

The proto definitions are located in `misc/proto/`:

| File | Description |
|------|-------------|
| `bucket.proto` | Main gRPC service definition (BucketService) |
| `common.proto` | Shared data types (Transaction, Account, Log, etc.) |
| `raft_transport.proto` | Raft inter-node communication |
| `raftcmd.proto` | Internal Raft command types |
| `snapshot.proto` | Snapshot transfer service |
| `cluster.proto` | Cluster state types |

### Regenerating Code

After modifying proto files:

```bash
just generate-proto
```

## Next Steps

- [HTTP API](http-api.md) - REST API documentation
- [Idempotency](../admission/idempotency.md) - Safe request retries
- [Architecture](../../overview.md) - System overview
- [Data Flows](../../data-flows.md) - Request processing flow
