# Backup and restore

## Current contract

A backup is one complete Pebble checkpoint, published to S3 or Azure Blob Storage
under a destination namespace (`bucket-id`). Each successful backup replaces the
current manifest. A destination has one current restore point; Kubernetes
`BackupRun` retention does not retain object-store history.

Schema-4 restore finalization requires a schema-4 persisted configuration in
the staged checkpoint. It rejects older checkpoints before preparing or
publishing them; older signed proofs cannot be replayed under the new audit
hash format.

The leader proposes a `BackupOrder.Start` through Raft before it starts work.
The FSM reserves a destination slot keyed by `CanonicalDestinationKey`; another
backup of the same destination is rejected. The leader cancels its executor on
leadership loss. A successor reconciles any publication intent before releasing
the destination slot; jobs without an intent can be failed immediately.
The FSM records lifecycle orders without blocking on object upload.

### Destination identity at admission

The leader's singleton backup orchestrator reserves the physical destination
before proposing Start and retains that reservation until the attempt returns,
including its terminal proposal. The admission identity lower-cases URL schemes
and host names for S3 and Azure, as well as Azure account names. URL paths,
user information and IPv6 interface zone identifiers retain their case.
Existing AWS/default-endpoint, region and reserved `base_path` equivalences
still apply. DNS aliases and IP-versus-hostname equivalence are not resolved.

Admission also compares this identity against every active FSM job, including
jobs restored from older binaries and legacy incremental jobs. It rejects a
matching destination with `ErrBackupInProgress` before any object-store access.
The short mutex protects only the check and local reservation; it is not held
while waiting for Raft, uploading, publishing or pruning. Unrelated destinations
remain independent. A rejected or failed attempt releases its own local
reservation. A cancelled caller does not cancel the wait for Start's FSM result:
the leader keeps the local reservation until that result is known, then uses
the leader-scoped context to stop waiting if leadership is lost. If Start
committed but a terminal proposal did not, the durable
RUNNING job still blocks retries until cleanup commits Fail.
The destination mutex is separate from the leadership-context mutex, so the
synchronous leadership-loss callback can cancel uploads during a scan. The FSM
registry lock is held only while copying immutable active destination pointers;
normalization and hashing run after that lock is released. Every miss in the
local reservation map copies O(active jobs) destination pointers; the identity
scan then hashes at most one destination per active job and stops at the first
match. A full miss costs O(active jobs × destination size), with no storage or
proposal work. `TestActiveDestinationScanCostShape` counts identity evaluations
for 0, 10 and 100 jobs and early matches; `BenchmarkActiveDestinationIdentity`
measures the same cardinalities with representative endpoints.

The persisted `CanonicalDestinationKey`, destination payloads and job/history
rows remain unchanged. Capability 3 selects physical-destination exclusion for
new backup `Start` proposals. An unmarked historical `Start` keeps the released
FSM rule during replay. A marked `Start` compares its normalized physical
identity with every active job, including unmarked jobs, before storing a job
under the released key. Complete and Fail retain their existing behavior.
No persisted job migration or checkpoint, snapshot, audit or business format
change is required.
Protocol revision remains 40. Both published backup RPCs use this admission path.

During rolling deployment an upgraded leader still uses local destination
admission before capability 3 activates. It waits for its current leadership
generation to catch up before scanning inherited jobs. New `Start` proposals
remain unmarked until the committed cluster policy activates capability 3 after
every member advertises support; proposals prepared after activation carry the
marker. A proposal prepared before activation retains its unmarked semantics
even if submission or apply occurs afterward. An old
leader retains the original vulnerability, so pause scheduled/manual backups
while one can accept them, drain current jobs, and resume after leadership is
upgraded. After activation, rollback requires a binary supporting every active
capability ID, including capability 3 and its FSM apply rule. A binary without
that support cannot safely replay marked entries or boot against the active
policy. This change cannot repair objects already deleted by competing writers.

`RunBackup` requires the committed audit key. It calls `Store.Flush` before
`Store.CreateTemporaryCheckpoint`, which calls
`pebble.DB.Checkpoint(..., pebble.WithFlushedWAL())`. The backup flush materializes
committed writes in SSTs before capture. Concurrent writes may still be carried
by Pebble WAL files in the checkpoint. The backup walks **every** file in the
completed checkpoint directory; neither SST-only selection nor filename-only
comparison is valid. Pebble's `MANIFEST-NNNNNN` can grow without changing its
name. Every file is stored under a content-addressed key. The executor reuses a SHA-256 only for a same-named,
same-size `.sst` from its own current store incarnation. If that object is
missing on S3, the executor rehashes the local file before uploading. Mutable
files, including Pebble MANIFEST and WAL files, are hashed on every backup.
Unchanged bytes are reused and
published objects are never overwritten.

After a node prepares its first backup, it also prehashes newly completed SSTs
in a single background worker. Pebble's table creation event occurs before the
writer finishes, so flush, compaction, and ingestion completion events enqueue
the finished tables instead. Scheduling pauses during a backup so the backup's
own flush does not start a duplicate hash. Event callbacks never read SST
bytes. Pending and queued tasks are bounded together; a missed event, hash
error, process restart, or checkpoint that copied instead of hard-linked an SST
falls back to hashing during backup. A prehash is
accepted only when the checkpoint SST has the same physical file identity as
the SST read by the worker. Pebble deletion events and checkpoint restore
invalidate entries. This index is node-local, volatile, and does not change the
Raft-published inventory or the backup manifest format. A newly prehashed SST
can be uploaded under its content-addressed key without the missing-object
rehash required for a previously published inventory entry. Disabling the
optimization or rolling back the binary therefore only increases backup time.

The operational requirement is to keep frequent backups practical as the LSM
grows without weakening content-addressed restore integrity. In a 30-minute
Acme run on 2026-12-02 with five-minute backups, each ordinary pass hashed
roughly 2–2.6 GB and spent 20–41 seconds in the hash phase, although most SST
hashes were already reused from Raft. Prehash shifts the read of newly produced
SSTs out of the backup's critical path; it does not eliminate that disk read.
Its extra work is limited to one SHA-256 pass per newly completed SST on an
executor after its first backup, by one worker with at most 64 pending or queued files.
Closing the store discards queued hashes and waits for any in-flight hash to
finish before closing Pebble. Nodes that never execute a backup do no prehash IO. The `sstPrehashHits`,
`sstPrehashBytes`, `bytesHashed`, and `hashMs` logs make the actual benefit and
disk cost observable on a deployed cluster. No post-change Acme timing is yet
claimed by this design contract.

The `Backup preparation phases completed` log records elapsed milliseconds for
preflight, flush, checkpoint creation, initial hashing, rehash of missing cached
objects, manifest read, object listing, diff, upload, and checkpoint read,
together with hashed and uploaded byte counts.
These phase timings end before manifest publication and Raft completion.
`bytesHashed` excludes SSTs whose hash was reused or precomputed;
`sstHashesReused` counts Raft inventory hits; `sstPrehashHits` and
`sstPrehashBytes` count background prehash hits and their checkpoint bytes.
Each completed background hash logs its SST name, byte count, and duration so
the shifted disk work can be measured independently of backup wall time.

The checkpoint includes the applied Raft index and last log/audit sequences.
A transaction confirmed before capture is in the checkpoint, whether in an SST
or its Pebble WAL. A concurrent transaction may fall on either side of the
capture point. The Raft WAL is not uploaded.

## Publication and failure ordering

For filesystem destinations, `internal/infra/backup/manager.go` enforces this order:

1. Finish the local Pebble checkpoint and enumerate/hash its files.
2. Read the previous manifest and list destination objects.
3. Upload every object the new manifest needs but storage lacks.
4. Publish the new manifest.
5. Prune checkpoint objects no longer referenced.

No deletion precedes step 4. If upload or manifest publication fails, the
previous manifest still points to its intact objects. An upload can leave an
unreferenced object, which a later post-publication prune removes. Pruning is
best effort; failures leave harmless garbage and are retried on a later run.
The prune owns only the current chain's key shapes, so a nested `bucket-id`
listing does not authorize deleting another chain's objects. Distinct chains
should nevertheless use disjoint namespaces.

For S3 and Azure, the worker uploads immutable objects and returns
the prepared manifest. Before committing the publication intent, the leader
checks each referenced object once by exact key with an S3 HEAD request (or
Azure blob properties request), without listing historical objects. It also
rejects a checkpoint that regresses the prior applied/log/audit positions.
The post-intent manifest write does not repeat those checks; it performs an
ETag conditional `PutObject` (`If-Match`, or `If-None-Match` for a new chain).
There is no S3 garbage collection in this first version: failover and delayed
workers can leave orphaned objects, and deleting by a stale leader's inventory
could remove a newer backup's files. Monitor storage growth and use an explicit
retention design before enabling pruning. A current-format manifest without
an executor hint selects the leader for the next backup. Restore ignores the hint.
The prepared manifest is written as a content-addressed object before its
bounded reference enters Raft. Published manifests carry `formatVersion: 1`.
Older manifests, including those with incremental exports or a policy sidecar,
are rejected. Restore ignores the optional publication fence.

### Rollout and rollback

The first successful backup of each destination establishes its Raft
publication record, and the
first backup on each node establishes that node's SST inventory. Older backup
manifests and persisted incremental Raft orders are unsupported. Deploy this
storage break only with the approved RC.7 fresh-storage cutover; rolling back
to an older binary after new orders commit is unsupported.
Backup affinity, inventories, and sealed credentials are available from the
first RC.7 Start; no backup-specific capability activation is required. The
fresh-storage cutover prevents old voters from applying these orders.

A checkpoint file is verified on download against its manifest size and the
SHA-256 embedded in its content-addressed key. This detects corrupted objects;
it does not authenticate a coordinated rewrite of the manifest and objects.
Backup access also exposes the audit key in the full checkpoint and requires
appropriate object-store access controls.

## Restore

The online restore service downloads the manifest and checkpoint files into a
fresh staging directory, validates file paths through a root-scoped filesystem
capability, and checks size and hash. A manifest without checkpoint files or
with an unsupported format version or unknown legacy fields is rejected before staging
can be finalized. Neither gRPC finalization nor offline `store bootstrap` runs
Checker. Both paths require a readable source persisted config before
preparation; offline bootstrap also opens the downloaded Pebble checkpoint and
reads preview metadata. Neither check verifies business or audit integrity.
An operator can run
`ledgerctl store check` after normal startup and before opening client traffic.
The `ValidateRestore` RPC and its messages have been removed. A failed offline download can leave partial
staging files; the next attempt resets that directory. Neither path activates
failed staging.

Cross-cluster preparation preserves business and audit state, including the
once-committed audit key, but removes source-cluster identity, peers, backup
jobs, cache and Bloom blocks. It preserves the checkpoint's applied index as the
new genesis boundary (or 1 for a genesis checkpoint). Query-checkpoint rows
are marked as restored because their physical read-index directories are not
part of this backup. The `RESTORED` marker instructs the new node to recover
FSM counters from Pebble and create a new Raft WAL snapshot at that boundary.
Both finalization paths place the checkpoint, sync the marker contents, rename
the marker into place, and sync the data directory before reporting success.
After a failure before the rename they try to remove the unpublished
checkpoint. After a directory sync failure they return an error and retain the
marker and its checkpoint. On restart, normal startup refuses an unmarked seed
checkpoint before opening it. It also checks the schema in existing markers
and refuses to persist a new configuration if a previous boot copied the
seed checkpoint to the live directory but left neither a marker nor a
persisted configuration.
Joiners therefore receive checkpoint sync instead of replaying source-domain
entries onto an empty store. The per-replica read store is rebuilt locally.

### Global key lifetimes

Cross-cluster preparation classifies the checkpoint's Pebble zones as follows:

| Pebble keys | Restore behavior | Reason |
|---|---|---|
| `ZoneGlobal` / ledger info, next ledger ID, signing key/config, audit key, cluster policy, maintenance mode, event sink state, query checkpoint rows/allocator/schedule | Retained; query checkpoint rows are marked as restored | Business, governance and delivery state follows the complete checkpoint. Physical query checkpoint directories are not part of the backup. |
| `ZoneGlobal` / `SubGlobClusterConfig`, last applied HLC timestamp and idempotency eviction cutoff | Retained | The hash algorithm, cache epoch, clock floor and eviction scan horizon must survive. |
| `ZoneClusterPersistent` / applied index | Replaced with the restored genesis boundary | Source Raft indexes do not identify destination log entries. |
| `ZoneClusterPersistent` / node and cluster identity, peers, removed-member registry and Bloom blocks | Deleted; destination identity and Bloom blocks are rebuilt | These values belong to the source cluster. |
| `ZoneClusterTransient` / backup jobs, publication records and node SST inventories | Deleted | Source job coordination and physical SST identities do not transfer to the destination. |
| `ZoneCache` | Deleted | The destination re-seeds its own cache from preserved state. |

The old export and replay implementation has been removed. Previously emitted
backup artifacts without `formatVersion: 1` are unsupported. The Raft FSM does
not apply previously committed incremental job orders.

## Published compatibility surfaces

`ClusterService.IncrementalBackup` remains a published RPC during the RC. The
server routes it to the full-checkpoint executor and returns zero export
counts. `ledgerctl store incremental-backup` is a hidden alias for
`store backup`. The operator CRDs expose only checkpoint runs and one
`spec.schedule` cron expression. The old incremental Raft order is removed.
Its former field number is intentionally not reserved: RC.7 rejects retained
RC.6 state and starts on fresh volumes. The supported RC.7 cutover therefore
does not present old Raft entries to this schema.

## Tests and limits

- `internal/infra/backup/crash_safety_test.go` pins manifest publication after
  uploads and before deletion, content-addressed object immutability, and
  failure retry behavior.
- `internal/application/backup/publication_recovery_test.go` covers intent
  ordering, completion after S3 publication, and fencing a delayed writer.
- `internal/application/backup/inventory_test.go` and
  `internal/storage/dal/store_incarnation_test.go` cover node-specific hash
  identity and invalidation after checkpoint restore.
- `internal/storage/dal/store_operations_test.go` proves a pre-capture
  committed write survives after checkpoint WAL files are removed in an idle
  fixture, showing that the backup flush materializes it into SSTs.
- `tests/e2e/business/backup_s3_test.go` and `backup_azure_test.go` cover
  repeated checkpoint publication against object stores.
- `tests/e2e/cluster/restore*_test.go` cover cross-cluster recovery of business
  data, audit and operational projections from later checkpoints.
- Operator E2E takes a second checkpoint after additional writes; Antithesis
  captures a quiesced committed state in each restore cycle. Both destroy the
  source and verify restored state.

The selected executor performs hashing and uploading; compaction can replace SSTs and
increase transfer volume. Backup is physical disaster recovery, not a logical
point-in-time query feature. Historical restore points require separate
`bucket-id` namespaces or external versioning/archive orchestration.
