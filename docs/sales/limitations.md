# System Limits and Capacity Planning

Identifier widths are encoding limits, not supported deployment sizes. Disk,
memory, admission limits, indexing, and workload shape usually constrain a
cluster long before identifiers run out. Start with the
[deployment profiles](../ops/deployment-profiles.md),
[disk-space guide](../ops/disk-space.md), and
[memory guide](../ops/memory.md).

## Identifier allocation

| Resource | Counter width | Allocation behavior |
|----------|---------------|---------------------|
| Numeric ledger ID | 32 bits | Starts at 1; the allocator rejects `2^32 - 1` rather than allowing wraparound |
| Transaction ID within a ledger | 64 bits | Starts at 1; the next-value allocator rejects `2^64 - 1` |
| Log ID within a ledger | 64 bits | Starts at 1; the next-value allocator rejects `2^64 - 1` |
| Global log sequence | 64 bits | Orders emitted logs across ledgers; next-value allocation rejects `2^64 - 1` |

Deleting a ledger does not recycle its numeric ID. Do not plan to reclaim ID
space by deleting old ledgers. Mirror ingestion can preserve source identifiers
and gaps; do not assume every ledger has a contiguous sequence of transaction
IDs.

The global log sequence orders emitted logs, not every request received by the
server. Audit entries have a separate sequence: a rejected request and an
emitted business log are different concepts. See the
[global log architecture](../technical/architecture/subsystems/consensus/global-log.md)
and [audit versus technical state](../technical/architecture/audit-vs-technical-state.md).

## Source of the limits

The checked allocators in [`internal/domain/sequence.go`](../../internal/domain/sequence.go)
prevent wraparound and identifier reuse. Ledger creation initializes the
per-ledger boundaries in
[`processor_ledger.go`](../../internal/domain/processing/processor_ledger.go).
The live global counters are fields of
[`FSMState`](../../internal/infra/state/fsmstate.go);
per-ledger boundaries are defined in
[`raft_cmd.proto`](../../misc/proto/raft_cmd.proto), and public IDs in
[`common.proto`](../../misc/proto/common.proto).

## Planning a deployment

Measure transaction size, account and asset cardinality, metadata, read-query
load, retention of permanent history, and backup requirements using your own
workload. Adding voters changes replication and quorum costs; it does not
partition one cluster into independent write shards. Independent clusters have
separate ordering domains and do not provide cross-cluster atomic transactions.
