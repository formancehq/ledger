# Storage Drivers

This document describes the storage driver for the Store in the Ledger v3.

## Overview

The Store is responsible for persisting:
- **System logs** - Immutable record of all system-wide operations (by global sequence)
- **Ledger info** - Ledger configuration (by ledger name)
- **Idempotency entries** - Track processed requests to prevent duplicates (direct prefix)
- **Transaction updates** - Per-ledger transaction state (init, revert, metadata changes)
- **Attributes** - Generation-cached key-value pairs for volumes, metadata, reversions, etc.
- **Audit entries** - Audit trail for committed business outcomes; retryable technical interruptions have no entry
- **Last applied index/timestamp** - Raft index and HLC timestamp for crash recovery

The storage backend is **Pebble**, a high-performance LSM-tree based storage engine from CockroachDB.

---

## Pebble

### Description

Uses CockroachDB's Pebble key-value store, a high-performance LSM-tree based storage engine. Designed for high-throughput workloads with excellent write performance.

### Library

```
github.com/cockroachdb/pebble/v2
```

### Characteristics

| Property | Value |
|----------|-------|
| **CGO Required** | No |
| **Pure Go** | Yes |
| **Performance** | Excellent for writes |
| **Cross-compilation** | Easy |
| **Docker compatibility** | Works with scratch images |

### Pebble Settings

Optimized for ledger workloads with high write throughput:

```go
MemTableSize:                256 << 20  // 256MB memtable (absorb more writes before flush)
MemTableStopWritesThreshold: 6          // Reduce write stalls
L0CompactionThreshold:       4          // Low threshold: Pebble auto-compacts aggressively
L0StopWritesThreshold:       16         // ~4x ratio above compaction threshold
LBaseMaxBytes:               2 << 30    // 2GB base level
CacheSize:                   1024 << 20 // 1GB block cache
TargetFileSize:              256 << 20  // 256MB per SST file
BytesPerSync:                1 << 20    // 1MB sync interval
WALBytesPerSync:             1 << 20    // 1MB WAL sync interval
MaxConcurrentCompactions:    2          // Parallel compactions (balance CPU/IO)
```

### Key Schema

The first byte identifies the main-store scope. Cluster keys use
`[zone][sub-prefix][key fields]`. Bucket keys use
`[0x09][bucketID BE8][bucket zone][sub-prefix][key fields]`. RC.7 starts on
fresh volumes with schema 5 and writes to bucket ID zero.

#### Top-level zones

| Zone | Byte | Description |
|------|------|-------------|
| Cluster Retained | `0x06` | Cluster policy, configuration, HLC and the ledger ID allocator |
| Cluster Transient | `0x07` | Backup jobs, publication and drain state |
| Cluster Persistent | `0x08` | Applied index, persisted boot configuration and Bloom blocks |
| Bucket | `0x09` | Bucket ID followed by a bucket-local key |

#### Zones inside a bucket

| Zone | Byte | Description |
|------|------|-------------|
| Attributes | `0x01` | Volumes, metadata, transactions and related projections |
| Cache | `0x02` | Generation-based cache mirror |
| Per-Ledger | `0x03` | Reversions, prepared-query state and mirror progress |
| History | `0x04` | Logs, audit entries and audit items |
| Idempotency | `0x05` | Deduplication keys and the expiry index |
| Settings | `0x06` | Ledger records, signing and audit keys, maintenance, sink progress, and query checkpoints |

The zone number `0x06` has independent meanings at the two scopes. The
bucket version always appears inside the bucket envelope. Use
`DefaultBucketKey` or `PutDefaultBucketZonePrefix` for bucket keys and the
declared top-level zone for cluster keys. Proto scans take an encoded prefix
and derive its exclusive upper bound. See the [key declarations](../../../../../internal/storage/dal/keyspace.go).
The bucket-local layouts below start immediately after the nine-byte envelope.

#### Attributes zone (`0x01`)

Key format: `[0x01][SubAttr][canonicalKey]`

Each attribute type has a single entry per canonical key (last-write-wins).

| Sub-prefix | Attribute | Canonical Key Format |
|------------|-----------|---------------------|
| `0x01` | Volumes | `[ledgerName 64B][account]\x00[color]\x00[asset_base][precision]` |
| `0x02` | Account Metadata | `[ledgerName 64B][account]\x01[key]` |
| `0x03` | Transaction State | `[ledgerName 64B]\x02[txID 8B]` |
| `0x04` | Ledger Info | `[ledger name]` |
| `0x05` | Boundaries | `[ledger name]` |
| `0x06` | References | `[ledgerName 64B][reference]` |
| `0x07` | Ledger Metadata | `[ledgerName 64B]\x01[key]` |
| `0x08` | Sink Configs | `[name]` |
| `0x09` | Numscript Versions | `[ledgerName 64B][name]` |
| `0x0A` | Numscript Contents | `[ledgerName 64B][name]\x00[version]` |
| `0x0B` | Prepared Queries | `[ledgerName 64B][name]` |
| `0x0C` | Index registry | See `domain.IndexKey` |
| `0x0D` | Account incarnations | `[ledgerName 64B][account]` |

> **Note:** All ledger-scoped attribute keys are prefixed by the fixed-width **64-byte, zero-padded ledger name** (`LedgerScopedPrefix`), which gives uniform prefix-scan semantics (e.g. scanning by `(ledgerName, account)` returns every color of a volume). `LedgerKey` (Ledger Info and Boundaries) uses the bare ledger-name string, because those entries are looked up by name. For volumes the color is placed **between** account and asset (`[account]\x00[color]\x00[asset_base]`) so a `(ledgerName, account)` prefix scan still returns all colors of an account.

See [System Attributes](../attributes/attributes.md) and [Attribute Key Hashing](../attributes/key-hashing.md) for the caching model and U128 hash key system.

#### Cache zone (`0x02`)

Key format: `[0x02][genByte][SubAttr][16-byte U128]`

Mirrors attribute values in a lean format (`[8-byte tag][1-byte flag][proto bytes]`) for fast restart without scanning the full attributes zone. The flag byte at offset 8 is `0x00` for a live entry and `0x01` for a tombstone (no trailing bytes — tombstones are uniform 9-byte rows). The gen byte alternates between 0 and 1 on generation rotation.

The explicit flag byte is required because some attribute protos legitimately marshal to zero bytes (presence-only markers, all-default scalars, unset oneofs). Using `len(value) == 0` as the tombstone signal would silently resurrect such live entries as tombstones on restore.

Special keys:
- `[0x02][0xFF]` — global cache snapshot metadata (`CacheSnapshotMeta`)
- `[0x02][genByte][0x00]` — per-generation metadata (`CacheGenerationMeta`)

#### Per-Ledger zone (`0x03`)

Key format: `[0x03][SubPL][ledgerName padded 64B][...]`

| Sub-prefix | Data |
|------------|------|
| `0x01` | Reversion bitset words |
| `0x02` | Reserved prepared-query state |
| `0x03` | Mirror source head |
| `0x04` | Mirror status |

#### History zone (`0x04`)

Key format: `[0x04][SubHistory][sequence (8 bytes BE)]`

| Sub-prefix | Data |
|------------|------|
| `0x01` | Logs (protobuf `Log`). The key supplies the global log sequence. |
| `0x02` | Audit entries (protobuf `AuditEntry`) |
| `0x03` | Audit items (protobuf `AuditItem`). The key appends a four-byte big-endian order index to the audit sequence. |

History zone data is permanent: it is never purged.

#### Idempotency zone (`0x05`)

| Sub-prefix | Key Format | Data |
|------------|-----------|------|
| `0x01` | `[0x05][0x01][key_hash 16B]` | `IdempotencyKeyValue` protobuf |
| `0x02` | `[0x05][0x02][expires_at (8B BE)][key_hash 16B]` | Time index for TTL eviction |

#### Cluster-retained zone (`0x06`)

Cluster-retained keys start directly with `[0x06][sub-prefix]`. They store the
cluster policy, configuration, HLC and ledger ID allocator. The Raft applied
index lives in the cluster-persistent zone (`0x08`).

#### Bucket settings zone (`0x06`)

Bucket settings keys start with `[0x09][bucketID BE8][0x06][sub-prefix]`.
The audit key uses `SubBucketAuditKey` (`0x15`), so its physical key is
`[0x09][bucketID BE8][0x06][0x15]`. The bucket also holds its [signing keys
and configuration](../admission/signing.md#storage), sink progress and query
checkpoint settings. See [keyspace.go](../../../../../internal/storage/dal/keyspace.go)
for the scope of each sub-prefix.

### Balance Storage Model

Volumes use **last-write-wins** semantics with a single entry per canonical key:

```
Key:   [0x09][bucketID BE8][0x01][0x01][ledgerName 64B][account]\x00[color]\x00[asset_base][precision]
Value: VolumePair protobuf (Input + Output as Uint256)
```

Each write overwrites the previous value. The in-memory cache tracks two generations for eviction; see [Attribute Key Hashing](../attributes/key-hashing.md).

### Use Cases

- **High-throughput workloads** with many transactions
- **Write-heavy applications** where write performance is critical
- **Large ledgers** that benefit from LSM-tree compaction
- **Production environments** requiring pure Go builds

### Directory Structure

```
<data-dir>/
├── live/                    # Active database directory
│   ├── 000001.sst
│   ├── 000002.sst
│   ├── MANIFEST-000001
│   ├── OPTIONS-000001
│   └── ...
├── checkpoints/
│   └── 0/                   # Finalized backup-restore seed, when present
├── incoming-checkpoint/     # Current follower transfer, removed after install
├── tmp/                     # Temporary donor and backup checkpoints
└── ...                      # Read/usage stores and query-checkpoint artifacts
```

### Startup and Checkpoint System

With incremental cache persistence (cache zone written in each Pebble batch), the `live/` directory is always up-to-date after each commit. On startup:

1. **Normal restart**: If `live/` exists, open it directly — no checkpoint restoration needed. Pebble's own WAL ensures crash safety.
2. **Finalized backup restore**: If `live/` is absent, a validated restore marker permits seeding it from `checkpoints/0`.
3. **Fresh start**: Without an existing store or restore seed, create a new Pebble database.
4. **Follower sync**: The donor creates a temporary checkpoint on demand. The receiver installs it through `incoming-checkpoint/` and releases the transfer files afterward. Periodic Raft snapshots do not create Pebble checkpoints.
5. **Efficiency**: Checkpoints hard-link immutable table files on the same filesystem. Retaining those links can keep old tables on disk until the checkpoint is removed.

### L0 Compaction Management

The `L0CompactionThreshold` is set low (default 4) so that Pebble auto-compacts aggressively to begin compaction early; sustained load can still outpace compaction. This eliminates the need for manual startup or periodic compaction.

The key space is divided into zones with different compaction characteristics:

- **History zone** (`0x04`) — logs, audit. Immutable, sequential, write-once data; Pebble's automatic compaction is all it needs.
- **Attributes zone** (`0x01`) — volumes, metadata, etc. Last-write-wins entries are naturally compacted by Pebble.
- **Cache zone** (`0x02`) — `DeleteRange` tombstones from generation-rotation pruning are pushed down the LSM by Pebble's automatic compaction.
- **Global zone** (`0x06`) — tiny singleton keys, Pebble handles natively.

**Pebble automatic compaction** runs when L0 reaches the threshold (default 4). This handles steady-state write workloads but cannot guarantee bounded L0 under overload. A synchronous full-keyspace compaction can be triggered on demand (`Store.CompactAll`, exposed via the `Compact` RPC).

Source files: `internal/storage/dal/compact.go`.

### Metrics

Pebble exposes detailed metrics accessible via the API through OpenTelemetry:

- Compaction metrics (count, duration, bytes)
- Flush metrics
- Write stall metrics
- Level statistics
- Cache hit rates

---

## Configuration

Pebble can be configured using command-line flags. These examples start a new
single-node cluster; use fresh data and WAL directories and use `--bootstrap`
only on its first start. See [deployment](../../../../ops/deployment.md#starting-a-single-node-bootstrap)
for the startup procedure.

```bash
ledger-server run \
  --node-id=1 \
  --cluster-id=local-dev \
  --data-dir=./data/node-1 \
  --wal-dir=./wal/node-1 \
  --bootstrap \
  --pebble-memtable-size=256Mi \
  --pebble-memtable-stop-writes-threshold=6 \
  --pebble-l0-compaction-threshold=4 \
  --pebble-l0-stop-writes-threshold=16 \
  --pebble-lbase-max-bytes=2Gi \
  --pebble-cache-size=1Gi \
  --pebble-target-file-size=256Mi \
  --pebble-bytes-per-sync=1Mi \
  --pebble-wal-bytes-per-sync=1Mi \
  --pebble-max-concurrent-compactions=2 \
  --pebble-wal-min-sync-interval=0
```

The main Pebble store always keeps its WAL enabled. Background maintenance
synchronizes that WAL before advancing the Raft snapshot beyond the persisted
FSM index. Membership configuration, peer routes, and retired identities are
durable in the separate Raft WAL. See [membership recovery](../consensus/raft-consensus.md#recovering-committed-membership-after-restart).

Or via environment variables:

```bash
PEBBLE_MEMTABLE_SIZE=268435456 ledger-server run \
  --node-id=1 \
  --cluster-id=local-dev \
  --data-dir=./data/node-1 \
  --wal-dir=./wal/node-1 \
  --bootstrap
```

---

## Creating a Ledger

Ledgers are created without specifying storage - Pebble is the only storage backend:

### HTTP API

```bash
curl -X POST http://localhost:9000/v3/my-ledger \
  -H "Content-Type: application/json" \
  -d '{
    "metadata": {
      "description": "My ledger"
    }
  }'
```

---

## Implementation Details

### Store and Batch

`dal.Store` owns database lifecycle, read-handle creation, checkpoints, and
store maintenance. `dal.WriteSession` provides capability-restricted writes;
query helpers live in `internal/query`, while FSM persistence helpers such as
`AppendLogs` live in `internal/infra/state/batch.go`. This separation keeps
arbitrary Pebble reads out of the FSM hot path. The current APIs are defined
at those sources; they are not methods such as `GetTransactionByID` or
`GetSequenceForIdempotencyKey` on the Store.

### Write session ownership

`WriteSession` owns its Pebble batch until `Commit` or `Cancel` finalizes it.
`Commit` first applies the batch with `NoSync` (without waiting for an fsync),
then marks the session committed, calls `Close` exactly once, and clears the
batch reference. Pebble may defer pool reuse while its WAL pipeline retains a
reference. Code must never inspect the batch after `Close` returns. If `Close`
reports an error, the batch reference is still cleared before reporting an
invariant violation and panicking. The data is already applied, so this cannot
be reported as an ordinary commit failure.

If the underlying commit fails, the session retains the batch so the caller can
`Cancel` it; this does not imply rollback.

`Cancel` closes an unfinished batch and clears the reference even on a close
error. Further cancellations are no-ops after either terminal state. Mutators
and repeated commits return a terminal-state error without touching the released
batch. Tests assert the cleared session reference and committed data without
reading Pebble's pooled object. Removing only `Close` still leaves those tests
green; the allocation benchmark is comparative evidence, not an automated
regression guard for pool release.

### SST prehash for backups

After the store prepares a backup, its Pebble event listener tracks new SSTs
from table creation through successful flush, compaction, or ingestion. A single
background worker computes SHA-256 after Pebble finishes writing each table.
The listener only queues work; it does not read files while Pebble invokes a
callback. Scheduling pauses while a backup hashes its checkpoint. Pending and
queued tasks are bounded together so compaction cannot accumulate unlimited
hash work. Deletion or checkpoint restore invalidates pending and completed
entries. Store shutdown discards queued tasks and waits for the current hash
to finish before closing Pebble.

The backup may reuse a digest only when its checkpoint SST has the same physical
file identity as the worker's source SST. A copy, missed event, restarted
process, or unfinished hash falls back to hashing the checkpoint directly.
This volatile index is an optimization, separate from the Raft inventory of
successfully published backup SSTs. The worker starts only on a node that has
prepared a backup, avoiding extra reads on nodes that never execute one.

### Source Files

| Component | Source File |
|-----------|-------------|
| Store | `internal/storage/dal/store.go` |
| Batch | `internal/storage/dal/batch.go` |
| Config | `internal/storage/dal/config.go` |
| Compaction | `internal/storage/dal/compact.go` |
| Metrics | `internal/storage/dal/metrics.go` |
| SST prehash | `internal/storage/dal/sst_prehasher.go` |
| Storage zones and sub-prefixes | `internal/storage/dal/keyspace.go` |
| Key builder | `internal/storage/dal/key_builder.go` |

---

## See Also

- [Storage and Persistence](storage.md) - Overview of storage architecture
- [Architecture](../../overview.md) - System architecture overview
- [API Reference](../api/http-api.md) - API documentation
