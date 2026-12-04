# Storage Drivers

This document describes the storage driver for the Store in the Ledger v3.

## Overview

The Store is responsible for persisting:
- **System logs** - Immutable record of all system-wide operations (by global sequence)
- **Ledger info** - Ledger metadata (by numeric ledger ID)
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
github.com/cockroachdb/pebble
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

Every Pebble key starts with a **zone byte** that groups data by access pattern, followed by a **sub-prefix** and type-specific fields. Zone bytes are defined in `internal/storage/dal/store.go`.

#### Zone layout

| Zone | Byte | Description |
|------|------|-------------|
| Attributes | `0x01` | Hot-path attribute data (volumes, metadata, boundaries, etc.) |
| Cache | `0x02` | Generation-based cache for fast restart (0xFF zone) |
| Per-Ledger | `0x03` | Per-ledger state (reversions, pending cleanups, mirror source head and status) |
| History | `0x04` | Permanent history (logs, audit entries) |
| Idempotency | `0x05` | Deduplication keys with TTL |
| Global | `0x06` | Singleton system state (applied index, ledger info, signing, config) |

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

Key format: `[0x03][SubPL][ledgerID BE 4B][...]`

| Sub-prefix | Data |
|------------|------|
| `0x01` | Reversion bitset words |
| `0x02` | Prepared queries (per-ledger) |
| `0x03` | Mirror source head |
| `0x04` | Mirror status |
| `0x05` | Split ledger policy fields (schema 4) |
| `0x06` | Split transaction metadata fields (schema 4) |

Split ledger policies keep the canonical and global `LedgerInfo` keys. Each
copy has a separate field keyspace keyed by projection, length-prefixed
ledger name, field kind and name. An owner manifest carries a protobuf
shell and the number of fields of each kind. It preserves empty schema
presence and unknown protobuf fields. A reader can walk individual rules
without assembling the maps, or reconstruct the original `LedgerInfo` for
an API caller. Replacing a split value updates the manifest and replaces its
field keyspace in the same write session as the rest of the proposal. A
successful creation writes its fields without first deleting an empty range.
Cache
generation rows still carry the full protobuf. Schema 4 stores use the
fragmented layout.

Split transactions keep the owner at `SubAttrTransaction`. A versioned
manifest stores the transaction header and metadata field count. Each
`SubPLTransactionMetadata` key appends a field name to the canonical
transaction key (64-byte padded ledger name, transaction separator, and
8-byte big-endian ID). The owner and fields commit together. The checker
compares field rows individually and rejects orphan fields. The cache
generation stores the full logical protobuf; neither the protobuf schema
nor the service protocol changes.


#### History zone (`0x04`)

Key format: `[0x04][SubHistory][sequence (8 bytes BE)]`

| Sub-prefix | Data |
|------------|------|
| `0x01` | Transaction logs (protobuf `Log`) |
| `0x02` | Audit entries (protobuf `AuditEntry`) |
| `0x03` | Audit items (protobuf `AuditItem`) |
| `0x04` | Applied proposals (protobuf `AppliedProposal`) |
| `0x05` | Ordered signing log fragments (schema 4) |

The split signing log codec keeps the original sequence key and stores
descendant fields in ordered rows of at most 16 KiB. Readers recognize the
split manifest only with the published storage layout. Point lookups and
log cursors reconstruct the original `Log` protobuf; replica range digests
hash those logical bytes with the existing digest version. The posting
backfill uses the manifest's shell because signing revocations have no
posting effects. The checker reads the fragments in order without
reconstructing the descendant list. The FSM writes large revocation logs in
this format only when recovery selects the published layout.

Startup runs the local converter with exclusive access to a validated store.
It first synchronizes the
target schema and the resume marker. Each converted owner, its fragments, and
the updated resume position commit in the same batch. If staging fails, the
last synchronized position remains available for retry. Once all logs and both
policy projections are converted, one synchronized batch records the published
layout and clears the progress marker. Both records are in the Global zone.
The layout travels with the checkpoint; the cluster-local boot validation
anchor does not. Readers and restore reject a checkpoint with progress still
present. The converter
reads an entire legacy value and batches one replacement at a time; it does
not have the same memory bound as a checker reading fragments.

History zone data is permanent: it is never purged.

#### Idempotency zone (`0x05`)

| Sub-prefix | Key Format | Data |
|------------|-----------|------|
| `0x01` | `[0x05][0x01][key_string]` | `IdempotencyKeyValue` protobuf |
| `0x02` | `[0x05][0x02][timestamp (8B BE)][key_string]` | Time index for TTL eviction |

#### Global zone (`0x06`)

Singleton keys for system-wide state:

| Sub-prefix | Data |
|------------|------|
| `0x01` | Last applied Raft index (`uint64 BE`) |
| `0x02` | Last applied HLC timestamp (`uint64 BE`) |
| `0x03` | Ledger info entries (keyed by ledger name string) |
| `0x04` | Signing keys (Ed25519 public keys) |
| `0x05` | Signing config (require signatures flag) |
| `0x06`-`0x08` | Sink cursors, events config, sink status |
| `0x09` | Maintenance mode flag |
| `0x0A` | Persisted config (node-id, cluster-id validation) |
| `0x0B`-`0x0D` | Query checkpoints, next checkpoint ID, checkpoint schedule |
| `0x0E` | Cluster config (rotation threshold, bloom config) |
| `0x0F` | Bloom filter persisted blocks |
| `0x13` | Next ledger ID counter (`uint32`) |
| `0x1A` | Fragmented storage conversion phase and resume key (present only during conversion) |
| `0x1B` | Published primary storage layout (one byte; absent for the legacy layout) |

### Balance Storage Model

Volumes use **last-write-wins** semantics with a single entry per canonical key:

```
Key:   [0x01][0x01][ledgerName 64B][account]\x00[color]\x00[asset_base][precision]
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
data/runtime/
├── live/                    # Active database directory
│   ├── 000001.sst
│   ├── 000002.sst
│   ├── MANIFEST-000001
│   ├── OPTIONS-000001
│   └── ...
├── checkpoints/             # Checkpoint directories for snapshots
│   ├── 0/                   # Initial checkpoint
│   └── N/                   # Subsequent checkpoints
└── CURRENT_CHECKPOINT       # File containing current checkpoint ID
```

### Startup and Checkpoint System

With incremental cache persistence (cache zone written in each Pebble batch), the `live/` directory is always up-to-date after each commit. On startup:

1. **Normal restart**: If `live/` exists, open it directly — no checkpoint restoration needed. Pebble's own WAL ensures crash safety.
2. **Fresh start**: If `live/` does not exist, create a new Pebble database.
3. **Follower sync**: Checkpoints are created on Raft snapshot and used by followers joining the cluster via `SynchronizeWithLeader`.
4. **Efficiency**: Checkpoints use hard links, so they don't duplicate data.

### L0 Compaction Management

The `L0CompactionThreshold` is set low (default 4) so that Pebble auto-compacts aggressively and L0 never accumulates excessively. This eliminates the need for manual startup or periodic compaction.

The key space is divided into zones with different compaction characteristics:

- **History zone** (`0x04`) — logs, audit. Immutable, sequential, write-once data; Pebble's automatic compaction is all it needs.
- **Attributes zone** (`0x01`) — volumes, metadata, etc. Last-write-wins entries are naturally compacted by Pebble.
- **Cache zone** (`0x02`) — `DeleteRange` tombstones from generation-rotation pruning are pushed down the LSM by Pebble's automatic compaction.
- **Global zone** (`0x06`) — tiny singleton keys, Pebble handles natively.

**Pebble automatic compaction** runs when L0 reaches the threshold (default 4). This handles steady-state write workloads and keeps L0 clean at all times. A synchronous full-keyspace compaction can be triggered on demand (`Store.CompactAll`, exposed via the `Compact` RPC).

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

Pebble can be configured using command-line flags:

```bash
./ledger serve \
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
  --pebble-wal-min-sync-interval=0 \
  --pebble-disable-wal=false
```

Or via environment variables:

```bash
PEBBLE_MEMTABLE_SIZE=268435456 ./ledger serve
```

---

## Creating a Ledger

Ledgers are created without specifying storage - Pebble is the only storage backend:

### HTTP API

```bash
curl -X POST http://localhost:9000/my-ledger \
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

The `Store` (`internal/storage/dal/store.go`) manages the Pebble database lifecycle, checkpoints, and read operations. It provides:

- **Log operations**: `GetLogBySequence`, `ListTransactionIDs`
- **Idempotency**: `GetSequenceForIdempotencyKey`
- **Ledger queries**: `GetLedgerInfo`, `ListLedgers`
- **Transaction queries**: `GetTransactionByID` (reconstructs from updates)
- **Audit**: `ListAuditEntries`
- **Snapshots**: `CreateSnapshot`, `CreateBackup`

`NewStore` owns one reference to its Pebble block cache. By default it creates a
cache sized by `Config.CacheSize`. `WithBlockCache` instead takes a separate
reference to a caller-provided cache; the caller still owns its own reference.
Each open database holds its own reference. The store retains its reopen
configuration and cache across checkpoint restore, including a failed reopen
that leaves it without an open database. Before it closes the live database,
the store records its validated layout. The rename from staging to live commits
the restore; the store then records the newly published layout before reopening
Pebble. A retry uses that layout when no database is open, so it cannot replace
a fragmented checkpoint with a legacy one. Constructor failures release the store's reference. Under the lifecycle lock, `Close` marks
the store permanently closed, closes any active database, then releases the
store's cache reference once.
`RestoreCheckpoint` on a terminally closed store returns `ErrStoreClosed`
without touching the directories.

The `Batch` (`internal/storage/dal/batch.go`) provides atomic write operations:

- `SetAppliedIndex` / `SetLastAppliedTimestamp` — Raft progress tracking
- `AppendLogs` — System logs with idempotency index
- `SaveLedger` — Ledger info persistence
- `StoreTransactionUpdate` — Transaction state changes
- `AppendAuditEntries` — Audit trail entries
- `Set` / `DeleteRange` — Low-level operations used by the attribute system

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

### Source Files

| Component | Source File |
|-----------|-------------|
| Store | `internal/storage/dal/store.go` |
| Batch | `internal/storage/dal/batch.go` |
| Config | `internal/storage/dal/config.go` |
| Smart Compactor | `internal/storage/dal/smart_compactor.go` |
| Metrics | `internal/storage/dal/metrics.go` |
| Types (keys) | `internal/storage/dal/types.go` |
| Key builder | `internal/storage/dal/key_builder.go` |

---

## See Also

- [Storage and Persistence](storage.md) - Overview of storage architecture
- [Architecture](../../overview.md) - System architecture overview
- [API Reference](../api/http-api.md) - API documentation
