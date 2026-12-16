# Global Log vs Ledger Log

This document explains the two-level log architecture in Ledger v3 and how it differs from v2, enabling system-level atomic operations.

## Overview

Ledger v3 introduces a **two-level log architecture**:

1. **Global Log (System Log)**: A single, ordered log across the entire system with a global `sequence` number
2. **Ledger Log (Per-Ledger Log)**: A log specific to each ledger with a ledger-scoped `id` number

This architecture is a fundamental departure from v2 and enables powerful features like **system-level atomic bulk operations**.

## Log Structure

### Global Log (System Log)

The global log orders successful operation logs. The following schema excerpts
show the relationship; use [common.proto](../../../../../misc/proto/common.proto)
for complete messages. Definitive business failures belong to the separate
[audit chain](../checker/audit-chain.md).

```protobuf
message Log {
  fixed64 sequence = 1;                   // Global sequence number (system-wide)
  LogPayload payload = 2;                 // Payload containing the log data
  signature.SignedLog response_signature = 3; // Public verification envelope
}

message LogPayload {
  oneof type {
    CreatedLedgerLog create_ledger = 1;    // Ledger creation
    DeletedLedgerLog delete_ledger = 2;    // Ledger deletion
    ApplyLedgerLog apply = 3;                   // Ledger-level log entry
  }
}
```

The `sequence` is a **monotonically increasing counter** that spans the entire system, regardless of which ledger the operation affects.

### Ledger Log (Per-Ledger Log)

Each ledger maintains its own log with entries specific to that ledger:

```protobuf
message LedgerLog {
  LedgerLogPayload data = 1;                    // Log payload (transaction, metadata, etc.)
  Timestamp date = 2;                     // Log date
  fixed64 id = 3;                         // Per-ledger log ID
}

message LedgerLogPayload {
  oneof payload {
    CreatedTransaction created_transaction = 1;
    RevertedTransaction reverted_transaction = 2;
    SavedMetadata saved_metadata = 3;
    DeletedMetadata deleted_metadata = 4;
  }
}
```

The `id` is scoped to the ledger and represents the chronological order of operations within that specific ledger.

### Relationship

The `ApplyLedgerLog` message links the two levels:

```protobuf
message ApplyLedgerLog {
  string ledger_name = 1;                  // Target ledger name
  LedgerLog log = 2;                       // Ledger-level log entry
}
```

## Visual Representation

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          GLOBAL LOG (System-wide)                           │
├─────────────────────────────────────────────────────────────────────────────┤
│ seq=1  │ CreateLedger(ledger_a)                                             │
│ seq=2  │ Apply(ledger_a, id=1, CreateTransaction)                           │
│ seq=3  │ CreateLedger(ledger_b)                                             │
│ seq=4  │ Apply(ledger_a, id=2, CreateTransaction)                           │
│ seq=5  │ Apply(ledger_b, id=1, CreateTransaction)     ← Different global seq     │
│ seq=6  │ Apply(ledger_a, id=3, SaveMetadata)              different ledgers │
│ seq=7  │ Apply(ledger_b, id=2, CreateTransaction)                           │
│ seq=8  │ DeleteLedger(ledger_a)                                             │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────┐    ┌─────────────────────────────────┐
│     LEDGER A LOG (id scope)     │    │     LEDGER B LOG (id scope)     │
├─────────────────────────────────┤    ├─────────────────────────────────┤
│ id=1 │ CreateTransaction (seq=2)│    │ id=1 │ CreateTransaction (seq=5)│
│ id=2 │ CreateTransaction (seq=4)│    │ id=2 │ CreateTransaction (seq=7)│
│ id=3 │ SaveMetadata (seq=6)     │    │                                 │
└─────────────────────────────────┘    └─────────────────────────────────┘
```

## Comparison with v2

### v2 Architecture: Per-Ledger Logs Only

In Ledger v2, each ledger had its own independent log stored in PostgreSQL:

```
┌─────────────────────────────────┐    ┌─────────────────────────────────┐
│     LEDGER A LOG (PostgreSQL)   │    │     LEDGER B LOG (PostgreSQL)   │
├─────────────────────────────────┤    ├─────────────────────────────────┤
│ id=1 │ CreateTransaction        │    │ id=1 │ CreateTransaction        │
│ id=2 │ CreateTransaction        │    │ id=2 │ SaveMetadata             │
│ id=3 │ SaveMetadata             │    │ id=3 │ CreateTransaction        │
└─────────────────────────────────┘    └─────────────────────────────────┘
         Independent                            Independent
         No global ordering                     No global ordering
```

**v2 Limitations**:

| Aspect | v2 | v3 |
|--------|----|----|
| **Log scope** | Per-ledger only | Global + Per-ledger |
| **Global ordering** | None | Yes (sequence number) |
| **Cross-ledger atomicity (API)** | Not exposed | gRPC `Apply` or HTTP `/_/apply` batches |
| **System-wide consistency** | Per-ledger only | System-wide |
| **Bulk operations** | Per-ledger only | HTTP `/bulk` per-ledger; `/_/apply` and gRPC can span ledgers |
| **Replay/Recovery** | Per-ledger | Unified system replay |

> **Note**: PostgreSQL supports cross-schema atomic transactions, but the v2 API only exposed bulk operations at the ledger level. The bulk endpoint (`POST /{ledger}/_bulk`) could only operate on a single ledger per request.

### v3 Architecture: Single Raft Group with Global Log

In v3, a **single Raft group** manages all operations:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           SINGLE RAFT GROUP                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌────────────────┐                                                         │
│  │  Raft Leader   │  ← All writes go through a single consensus             │
│  └────────────────┘                                                         │
│           │                                                                  │
│           ▼                                                                  │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                         GLOBAL LOG                                    │   │
│  │  [seq=1: CreateLedger A] [seq=2: Tx A] [seq=3: CreateLedger B] ...  │   │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

## System-Level Atomic Bulk Operations

The global log architecture enables a powerful feature: **atomic bulk operations across multiple ledgers**.

### How It Works

A single Raft proposal can contain multiple orders targeting different
ledgers. Admission constructs the proposal and its declared preload coverage;
the FSM executes its accepted orders deterministically. Batch identity belongs
to the proposal and its persisted `AppliedProposal`/audit records, rather than
an idempotency field on each `Log`.

The complete internal schemas are in
[raft_cmd.proto](../../../../../misc/proto/raft_cmd.proto) and
[proposal.proto](../../../../../misc/proto/proposal.proto). Technical updates use
`Proposal.technical_updates` and do not produce ordinary ledger logs.

### Atomic Execution

Because all orders in a proposal are applied atomically in the FSM:

1. **All-or-nothing**: Either all orders complete under their requested skip policy, or the batch business effects roll back
2. **Single Raft entry**: The entire proposal is a single Raft log entry
3. **Single sequence range**: All resulting logs get consecutive global sequences
4. **Consistent state**: The system state is always consistent

### Client use

Send a cross-ledger atomic batch through gRPC `Apply` or HTTP
`POST /v3/_/apply`; each request can target its own ledger. HTTP `POST /{ledger}/bulk?atomic=true` instead applies all
elements to the ledger named in the path. Sequential HTTP bulk mode submits
separate writes and does not provide batch atomicity. See
[HTTP bulk semantics](../api/http-api.md) and [the gRPC API](../api/grpc-api.md)
for the request contract.

Cross-ledger atomicity means the two ledgers' changes commit together. It does
not itself establish an accounting relationship between otherwise isolated
ledgers; callers must supply the intended balanced postings in each ledger.

### Consistency Guarantees

The global log provides:

| Guarantee | Description |
|-----------|-------------|
| **Atomicity** | Atomic-mode business effects commit or roll back together under the requested skip policy |
| **Ordering** | Operations have a deterministic global order |
| **Durability** | Once committed via Raft, operations are persisted |
| **Consistency** | System state is always consistent across all ledgers |

## Benefits Summary

### For Operations

1. **Unified Recovery**: Single point of recovery for the entire system
2. **Consistent Snapshots**: Snapshots capture the entire system state
3. **Simpler Replication**: One Raft group to manage instead of N+1

### For Applications

1. **Cross-Ledger Atomicity**: Atomic operations spanning multiple ledgers
2. **Global Ordering**: Deterministic ordering of all system events
3. **System-Wide Consistency**: All ledgers are always in a consistent state

### For Bulk Operations

| Mode | v2 Behavior | v3 Behavior |
|------|-------------|-------------|
| **Sequential** | Per-ledger, no global order | Global sequence order |
| **Atomic** | Per-ledger only | HTTP `/bulk` per-ledger; cross-ledger via gRPC `Apply` or HTTP `/_/apply` |
| **Cross-ledger** | Not supported | gRPC `Apply` or HTTP `/_/apply` batches |

## Implementation Details

`Machine.applyProposal` in `internal/infra/state/machine.go` owns proposal
execution and rollback. `WriteSet.IncrementNextSequenceID` in
`internal/infra/state/write_set.go` allocates global log sequences with explicit
exhaustion checking. Both operate at apply time, so replicas derive the same
order from the same committed proposal.

Orders may explicitly whitelist skippable business failures. Such an order
produces an `OrderSkippedLog`, while an unhandled business failure rolls back
the batch's business effects. Therefore all-or-nothing success must be understood
in terms of the batch's requested failure policy. See
[the FSM contract](../fsm/) for rollback and skip semantics.

## Next Steps

- [Architecture](../../overview.md) - Overall system architecture
- [Data Flows](../../data-flows.md) - Detailed data flow diagrams
- [Raft Consensus](raft-consensus.md) - How Raft ensures consistency
- [v2 Problems Solved](../../../../sales/v2-vs-v3.md) - Other improvements over v2
