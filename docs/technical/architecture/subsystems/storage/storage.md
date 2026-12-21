# Storage and Persistence

## Overview

The Ledger v3 system uses multiple storage layers to ensure data durability and recovery:

1. **WAL (Write-Ahead Log)**: Raft log for consensus
2. **Snapshots**: Periodic restoration points
3. **Store**: Logs + runtime state (balances, account metadata, idempotency)

All ledgers share a **single storage layer**, with data organized by ledger name prefixes.

For detailed information on the Pebble storage backend, see [Storage Drivers](storage-drivers.md).

## Storage Architecture

Raft storage and application storage have separate ownership. The Raft WAL
stores entries and HardState; Raft snapshot files contain consensus metadata.
The main Pebble store holds business state and cache mirrors. Complete Pebble
checkpoints provide the business-data transfer for follower synchronization.
The read and usage stores are separately maintained projections.

## WAL (Write-Ahead Log)

### Startup recovery diagnostics

Startup logs distinguish the etcd WAL snapshot scan and `ReadAll` (which loads
entries into memory), spool reset, the comparison of the live store with
the WAL snapshot, main-store cache restoration, query-checkpoint recovery,
the read of committed WAL entries, and their application to the FSM. The query
checkpoint scan reports how many registered checkpoints were already ready,
unavailable on this replica, or rebuilt after an interrupted materialization.
The WAL replay reports each bounded batch's index range before application and
its duration and applied index afterward. If startup stops mid-batch, the last
"Applying startup WAL batch" record identifies the range in progress. Entry
payloads and customer data are never logged.

The WAL snapshot scan makes up to three attempts if a WAL segment disappears
while it is opening the listed files. It logs each retry and fails startup
if the scan still fails. Other scan errors fail startup immediately.

The main Pebble store, read index, and usage store label background compaction
and flush events with their store name. Ordinary compactions and flushes are
debug-only when debug logging is enabled; the start and successful completion
or cancellation of compactions with at least 1 GiB of input, operations taking
at least ten seconds, and Pebble disk-slow events are visible at info level.
Pebble background errors are logged once through the background-error callback.
Event logging uses a bounded, nonblocking handoff because some callbacks run
under Pebble's DB mutex and disk-slow callbacks run on its health goroutine.
If the log sink remains blocked and the handoff fills, additional event log
records are dropped. Once the queue drains, an error log reports the number
of dropped records. The main store's metrics listener runs independently.
The main store retains its existing Pebble metrics listener. These events may
run concurrently with `pebble.Open`: a compaction reported at the end of Open
does not by itself explain Open's elapsed time.

Size fields in startup, Pebble, and snapshot transfer logs retain their exact
numeric byte values for queries. Companion `*Human` fields render those values
in binary units (KiB, MiB, GiB) for quick inspection.

### Concept

The WAL is the main log used by Raft to guarantee entry durability.
[ADR 0006](../../../adr/0006-import-etcd-wal.md) explains why Ledger imports
etcd’s WAL package. The package provides:

- **Durability**: Entry/term/vote updates synchronize as required by `raft.MustSync`; commit-only HardState advances can remain unsynced
- **Performance**: Sequential writes optimized
- **Recovery**: Automatic replay at startup

### WAL Structure

```
data/
├── raft/
│   ├── etcd/                                         # etcd WAL directory
│   │   ├── 0000000000000000-0000000000000000.wal
│   │   ├── 0000000000000001-0000000000000001.wal
│   │   └── ...
│   ├── snap/                                         # Raft snapshot files
│   └── WAL_CREATION_COMPLETED                        # WAL creation marker
└── runtime/ (Pebble)
```

**Note**: The HardState is persisted inside the etcd WAL itself, not in a separate file.

> **⚡ Performance Recommendation**: The WAL directory (`data/raft/`) should be placed on a fast disk (SSD/NVMe) for optimal performance. WAL writes are synchronous and on the critical path of every write operation. Using a slow disk (HDD) will significantly impact write latency and throughput. In production environments, consider using a dedicated fast disk for the WAL directory separate from the data directory.

### WAL Operations

#### Write

When a new entry is proposed:

1. The entry is added to memory cache (`entries`)
2. The entry is written in the WAL
3. The WAL is synchronized on disk (fsync)
4. The entry is available for replication

#### Read

At startup, the WAL is replayed to rebuild the memory cache:

1. The latest durable Raft snapshot metadata is loaded
2. WAL entries after that snapshot are replayed
3. The in-memory Raft entry cache is rebuilt; the FSM separately recovers from Pebble

The latest durable snapshot is also the compacted-prefix boundary after a
restart. A compaction margin retained by the previous process is not
reconstructed; the margin is a running leader's catch-up optimization, matching
the etcd storage model.

### Received snapshots with an entry suffix

A Raft Ready may carry a snapshot and subsequent entries together. The node
does not append the Ready entries or HardState to the old WAL. When Raft
accepts the received snapshot, `ApplySnapshot` writes its full snapshot
file, then prepares a new WAL containing a snapshot record, the Ready
HardState (term, vote and commit), and only the same Ready entries after the
snapshot index. It syncs that WAL before retiring the old one. The in-memory
log is replaced only after the new WAL is active and `ReadAll` confirms it is
readable. This read does not compare the recovered HardState or entry suffix
with the Ready. The node then updates the FSM snapshot frontier, schedules checkpoint
synchronization as needed, and releases peer and storage acknowledgements.

The active path remains `raft/etcd/`, readable by older RC binaries. The
replacement is prepared at `raft/etcd.next/`. After the new WAL is durable,
the node stops the old WAL purger and closes the old WAL while `etcd/` still
names it. This stops the old file pipeline before the path is reused. The
node then renames `etcd/` to `etcd.previous/`, syncs the parent directory,
renames `etcd.next/` to `etcd/`, and syncs again. Startup resolves either
interrupted rename before opening the WAL. Only after replay
of the selected WAL succeeds are inactive directories deleted. No existing
WAL is migrated on upgrade; replacement happens only on an accepted received
snapshot. Ordinary Ready persistence does not create a new WAL.

| Interruption point | Restart source |
| --- | --- |
| Before the first rename | Existing `etcd/`; an orphan snapshot file or `etcd.next/` is ignored |
| Between renames | Complete `etcd.next/` is promoted to `etcd/`; `etcd.previous/` remains as fallback |
| After the second rename | New `etcd/`; the previous directory is removed after successful replay |

If an error occurs before the first rename, the in-memory WAL state remains
unchanged and Ready processing stops. The old WAL may already be closed.
An error during or after either rename is terminal for the running node.
Restart completes recovery from the durable directories. A node stopped
between renames must restart on a version with this recovery logic. Tests
verify the suffix, term, vote, commit, ConfState, and each interrupted
directory state. Snapshot receipt and sender
delivery feedback are separate lifecycle boundaries; see the
[consensus snapshot contract](../consensus/raft-consensus.md#receiving-a-snapshot-ready).

### WAL Management

The WAL grows indefinitely until a snapshot is created. After a snapshot:

- Entries before the snapshot index can be compacted
- The WAL is segmented to facilitate management
- Old segments can be deleted

### WAL Consistency Guarantees

The WAL implementation ensures that the storage is always in a consistent state, even in the presence of crashes. This is achieved through two key mechanisms:

#### 1. WAL Creation Completion Marker

When a new WAL is created, the system uses a marker file (`WAL_CREATION_COMPLETED`) to track whether the WAL was successfully initialized:

**Initialization Flow**:

1. Check if `WAL_CREATION_COMPLETED` marker exists
2. **If marker exists**: Open the existing WAL normally
3. **If marker does not exist**:
   - Inspect any existing WAL directory; delete it only if it is a verified
     empty bootstrap remnant. Fail closed if it contains consensus state or
     cannot be read.
   - Create a new WAL using `wal.Create()`; it is durable when the call
     returns
   - Create the marker file
   - Sync and close the marker file
   - Use the created WAL directly: it holds no state to replay. It is never
     closed and reopened, because a child forked concurrently by `os/exec`
     shares the segment flock until it execs, and the reopen would fail with
     `fileutil.ErrLocked`

This mechanism ensures that an incomplete, state-free first creation can be
retried without deleting a WAL that contains votes or entries.

#### 2. Atomic Snapshot File Writes

Snapshot files use the repository's `Snapshotter` in
`internal/storage/wal/snapshotter.go`. It writes a temporary file, syncs its
contents, closes it, renames it into the snapshot directory, and synchronizes
the directory before reporting success. Snapshot publication also requires its
matching WAL record; see [the snapshot persistence contract](../consensus/raft-consensus.md#snapshot-creation).
Do not treat a rename alone as a power-loss durability guarantee.

## HardState

### Concept

The HardState contains the critical state of the Raft cluster:

- **Term**: Current term of the cluster
- **Vote**: Node ID for which this node voted
- **Commit**: Index of the last committed entry

### Persistence

The HardState is persisted inside the etcd WAL itself using `wal.Save()`. This ensures that:

- HardState updates are atomic with log entry writes
- The state is recovered automatically during WAL replay at startup
- No separate file synchronization is required

### Update

The HardState is updated when:
- A new election occurs (term and vote change)
- An entry is committed (commit changes)

The WAL's `Append()` method checks if synchronization is needed using `raft.MustSync()` and persists both the HardState and entries atomically.

## Snapshots

### Concept

Raft snapshots contain consensus metadata at an applied frontier. Separate
Pebble checkpoints contain the primary business state and cache mirror needed
for full store restoration.

### Snapshot Creation

Snapshots are created automatically by a periodic background maintenance timer (`--maintenance-interval`, default 30s). On each tick, if `lastPersistedIndex` has advanced since the last snapshot, a new snapshot is created. The maintenance cycle also compacts the WAL and creates Pebble checkpoints.

### Snapshot Contents

A complete Pebble checkpoint captures the persisted FSM state and cache mirror:
- Dual-generation attribute cache (gen0 + gen1) with all:
  - Input/output volumes per account/asset
  - Account and ledger metadata
  - Ledger info entries
  - Ledger boundaries (next log ID, next transaction ID, and per-ledger counters)
  - Transaction references and transaction state
- Per-ledger reversion bitsets (persisted separately in Pebble zone `0x03`, reconstructed on restore)
- Global and cluster-persistent state: timestamp/configuration in `0x06`,
  applied index and cluster identity in `0x08`; sequence counters are recovered
  from their owning persisted records/history

### Snapshot Mechanism

The FSM cache is persisted via `CacheSnapshotter` to Pebble zone `0x02` (`ZoneCache`). There is no aggregate snapshot message -- no `MemorySnapshot`, and no per-generation envelope either. The cache is written **one Pebble row per cache entry**, so a batch persists only the keys it touched instead of re-serializing a whole generation.

Each row is keyed by generation and cache type:

```
[ZoneCache][gen][cacheType][U128]  ->  [8-byte tag LE][1-byte flag][value bytes]
```

The nine-byte header contains the tag and flag for every row. Flags `0x00`
and `0x01` encode ordinary live entries and header-only tombstones. Flags
`0x08` and `0x09` encode account volume and metadata entries whose payload
after the header is a `VolumePairValue` or `AccountMetadataValue` protobuf.
Both messages carry an optional `birth_sequence` and the attribute payload.
A live entry carries the payload field, including an empty inner message when
the value has default fields. An account tombstone omits the payload field
and retains its birth when bound. The optional field distinguishes birth zero
from an unbound value.

Apply mutates the selected in-memory cache slot before staging its matching
Pebble row in the write batch. Business writes and tombstones affect Gen0.
For account attributes, that row encodes the birth carried in the Gen0 value
that the write set just installed.
Seed mirroring stages exactly the Gen0 and Gen1 slots it filled. The batch
commits the primary changes, cache rows and applied index together. A failed
preparation or commit is fatal to the applier. The in-memory cache may be
ahead of the durable index and recovery rebuilds it from the committed rows.

Recovery rejects account volume or metadata rows with earlier flags and
rejects malformed headers and tombstones carrying an attribute payload. Follower sync
reports this error during cache recovery after checkpoint installation, before
the follower proceeds to spool replay. The cache format check leaves the
persisted rows intact. See the [RC.7 upgrade procedure](../../../../ops/upgrades.md#account-cache-format-in-rc7).

Reversions are **not** part of the cache snapshot. They are stored per-word in Pebble zone `0x03` (`ZonePerLedger` + `SubPLReversions`) and reconstructed from Pebble via `ReadReversions` on startup or snapshot restore.

### Restoration from Snapshot

At startup the applier resets the old Spool, checks the local main store,
restores its cache and replays committed WAL entries when usable. If a received
Raft snapshot or fresh join requires business state, it installs a donor's
complete checkpoint and replays the running synchronization's Spool suffix.
There is no per-ledger log streaming stage. See
[follower synchronization](follower-sync.md).

## Spool: Command Buffer During Synchronization

When a node is synchronizing from a snapshot (e.g., after joining the cluster or recovering from a failure), it enters a "syncing" mode. During this mode:

- **Committed entries are not applied directly to the FSM**: Instead, they are written to a spool file
- **Spool purpose**: Buffers commands that arrive during synchronization, preventing them from being lost
- **After synchronization**: Commands from the spool are replayed sequentially to catch up

**File**: `internal/storage/spool/spool.go`

**Spool Operations**:

The current pointer-based interface, including `PruneStats` and startup
`Reset`, is documented in [Spool](spool.md#interface) and defined in
`internal/storage/spool/spool.go`.

**Spool File Format**:
- Each record contains a magic number (`0x53504F4C` = "SPOL")
- Record header: magic (4 bytes) + payload length (4 bytes) + CRC32 (4 bytes) + reserved (4 bytes)
- Record payload: Binary-encoded Command (protobuf)

**Spool Location**: `{dataDir}/spool`

### Synchronization Manager

The Node-owned `Applier` controls apply gating and Spool replay.
`state.Synchronizer` owns checkpoint replacement and FSM recovery coordination.
`InstallSnapshot` updates the expected Raft frontier; `IsStoreUpToDate` decides
whether local recovery is sufficient; `SynchronizeWithLeader` installs a donor
checkpoint. The full state machine and donor selection live in
[data flows](../../data-flows.md#follower-synchronization).

## Store

### Concept

The Store is responsible for persistent storage of transaction logs and derived attributes (volumes, metadata, idempotency keys, etc.). **All ledgers share the same Store instance**, with primary attribute data keyed by canonical ledger-name-prefixed bytes.
U128 identifiers address the in-memory cache and its persisted mirror.

For detailed information on available storage backends and their configuration, see [Storage Drivers](storage-drivers.md).

### What the Store Persists

All Pebble keys start with a zone byte that groups data by access pattern:

| Zone | Byte | Purpose | Lifecycle |
|------|------|---------|-----------|
| **Attributes** | `0x01` | Volumes, metadata, boundaries, tx state, references, sink configs, numscript | Hot storage |
| **Cache** | `0x02` | Generation-based cache mirror for fast restart | Rotated per generation |
| **Per-Ledger** | `0x03` | Reversions, prepared queries, mirror state | Per-ledger lifecycle |
| **History** | `0x04` | Logs + audit entries/items + applied proposals | Permanent |
| **Idempotency** | `0x05` | Deduplication keys + time index | TTL-based eviction |
| **Global** | `0x06` | Timestamp, ledger info, signing, policy/configuration, audit key | Owning state lifecycle |
| **Cluster Transient** | `0x07` | Backup jobs/publication and drain state | Cleared on cross-cluster restore |
| **Cluster Persistent** | `0x08` | Applied index, identity, peers and Bloom blocks | Retained within a cluster; reset during cross-cluster preparation |

See [Storage Drivers](storage-drivers.md) for the complete key schema.

### Decision record — permanent history

History is permanent: every log, audit entry/item, and applied proposal stays
in the main store for the life of the bucket. An earlier design segmented
history into **chapters** that could be closed, sealed, archived to S3 cold
storage, and purged from Pebble.

- **Need.** Chapters existed to bound main-store growth. In practice the
  archiver/sealer/restore/checker interplay was the largest source of
  correctness findings (e.g. EN-1940: archived chapters vanished from the
  read index on restart) while no deployment needed the retention boundary
  yet.
- **Decision.** Remove the subsystem entirely rather than gate it off: wire
  arms, storage zones, runtime workers, operator configuration, and every
  archive-conditional checker branch. The checker replays the full history
  from genesis with no escape hatches; deleted-ledger cleanup happens in the
  same apply that records the deletion.
- **Trade-off accepted.** Main-store size grows monotonically with history.
  Pebble compaction still reclaims overwritten and deleted keys, and live
  query checkpoints are capped (EN-1501), but there is no retention
  mechanism.
- **Operational consequences.** Disk sizing must assume permanent history;
  the storage schema bump (3 → 4) makes pre-removal stores refuse to boot.
- **Revisit criteria.** Reintroduce a retention mechanism when a deployment's
  main store approaches its disk budget on realistic volume, or when a
  compliance requirement demands provable off-store archival. Any successor
  must keep the checker free of partial-history escape hatches — that
  permissiveness is what made chapters expensive.

### Attribute Loading Coordination

**File**: `internal/infra/preload/loader.go`

The `AttributeLoader` coordinates concurrent attribute loading to prevent duplicate store reads:

- **Purpose**: Prevents redundant store reads when multiple concurrent requests need the same attribute
- **Mechanism**: Uses per-key channels to coordinate loading - first goroutine loads, others wait
- **Caching**: Loaded values are cached with their boundary until the command is applied
- **Cleanup**: Values are removed from the loader after the FSM cache is updated

Typed loaders cover volume pairs, metadata, transaction state, ledger state,
references, and the other registered cache attributes. Input and output are one
`VolumePair`, not separate loaders. Idempotency uses a separate reload channel;
see [preload](../fsm/preload.md).

> **Note:** Reversions do not use an `AttributeLoader` — they are stored as an in-memory bitset that is always authoritative. No preloading from Pebble is needed.

For detailed documentation on the `AttributeLoader` design, see [Deterministic FSM - Concurrent Load Coordination](../fsm/deterministic-fsm.md#76-concurrent-load-coordination-attributeloader).

## Directory Structure

`--data-dir` and `--wal-dir` select separate roots; do not infer their absolute
locations from the schematic below. The operator normally mounts them on
separate volumes.

```text
<data-dir>/
  live/                  # Active main Pebble database
  checkpoints/           # Main-store checkpoint directories
  spool/                 # Committed-entry spool segments
<wal-dir>/
  etcd/                  # etcd WAL segments, including HardState
  snap/                  # Raft snapshot files
  INSTANCE_ID            # Node process/storage incarnation identity
  WAL_CREATION_COMPLETED # Completed WAL initialization
```

Read/usage stores and query-checkpoint artifacts have their own directories;
see their subsystem guides. Data and WAL roots are both needed for an ordinary
node restart; a cross-cluster backup restore establishes a new Raft domain.

## Durability and Guarantees

### Write Durability

1. **WAL**: Synchronized on disk before commit
2. **Store**: Durable writes with Pebble
3. **Snapshots**: Created periodically for recovery

### Recovery after Failure

The system can recover completely from:

1. **Snapshot + WAL**: Rapid restoration from the last snapshot
2. **Complete WAL**: If no snapshot, complete replay of the WAL
3. **Store**: Reconstruction of balances from the logs

### ACID Guarantees

- **Atomicity**: Complete transactions or nothing
- **Consistency**: Consistent state guaranteed by Raft
- **Isolation**: Ordered deterministic FSM execution with proposal-local overlays
- **Durability**: Writes synchronized on disk

## Performance and Optimizations

### Memory Cache

- **Raft Entries**: Cache in memory for fast access
- **FSM State**: All ledger states kept in memory
- **Balances**: FSM reads covered cached values; API reads use a pinned local store view under their consistency mode

### Compaction

#### WAL Compaction

The WAL is compacted after snapshots to prevent unbounded growth:

1. When a snapshot is created at index `N`, maintenance requests compaction at
   `C = min(FSM.LastPersistedIndex, RawNode.Applied) - CompactionMargin`.
   The FSM can publish a durable batch before the orchestrator steps its
   `MsgStorageApplyResp`; the Raft cursor is therefore the safety frontier for
   compaction. A target older than the current retained-log boundary is a
   no-op; compaction never moves the boundary backwards.
2. When the boundary advances to `C`, entry `C` is retained as a dummy matching
   point: `Term(C)` remains available, `FirstIndex()` becomes `C + 1`, and
   entries `[C + 1, N]` remain available through `Entries`. A follower whose
   last matching entry is `C` can therefore catch up through `MsgApp` without
   receiving a full snapshot.
3. During the current process lifetime, snapshot publication and log compaction
   are independent boundaries. A snapshot may describe the newest durable FSM
   state while compaction waits for RawNode's acknowledgement; a later
   maintenance tick advances compaction after that acknowledgement.
   Advancing `Snapshot().Metadata.Index` must not make retained entries or their
   terms unavailable. This `raft.Storage` contract prevents a maintenance tick
   from turning a small follower lag into a full store synchronization (EN-1925).
4. Old WAL segment files are removed from disk after the in-memory boundary has
   advanced. Segment reclamation remains best-effort and does not change the
   logical availability boundary.

On restart, `wal.Open` replays from the latest durable full snapshot. That
snapshot becomes the new compacted-prefix boundary, so the previous process's
margin is deliberately discarded. No separate compaction marker or storage
format is persisted for this optimization.

For detailed explanation, see [WAL Compaction in Data Flows](../../data-flows.md#wal-compaction).

#### Spool Compaction

The Spool (committed entry buffer) prunes old segments:

- Segments where `MaxIndex <= lastApplied` are deleted
- The trailer metadata allows fast segment skipping during replay

See [Spool Technical Documentation](spool.md#pruning) for details.

#### Store Compaction (Pebble)

Pebble performs automatic LSM-tree compaction:

- **L0 → L1 compaction**: Triggered when L0 files exceed threshold
- **Background compaction**: Runs concurrently with writes
- **Write stalls**: May occur if compaction falls behind (see [Metrics](../../../../ops/monitoring.md#write-stall-metrics))

### Indexing

- **Idempotency keys**: Index for fast verifications
- **Sequences**: Primary index for ordering
- **Log IDs**: Index for fast lookups

## Next Steps

To deepen your understanding:

1. [Storage Drivers](storage-drivers.md) - Detailed documentation on the Pebble storage driver
2. [Consensus Raft](../consensus/raft-consensus.md) - How Raft uses storage
3. [Buckets and Ledgers](../../data-model.md) - Data organization
4. [Deployment](../../../../ops/deployment.md) - Storage configuration in production
