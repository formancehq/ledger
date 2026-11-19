# Backup and restore

## Current contract

A backup includes a complete primary Pebble checkpoint and can carry a separate
physical read-index checkpoint. It is published to S3 or Azure Blob Storage
under a destination namespace (`bucket-id`). Each successful backup replaces the
current manifest. A destination has one current restore point; Kubernetes
`BackupRun` retention does not retain object-store history.

The leader proposes a `BackupOrder.Start` through Raft before it starts work.
The FSM reserves a destination slot keyed by `CanonicalDestinationKey`; another
backup of the same destination is rejected. The leader cancels its executor on
leadership loss, and the next leader fails orphaned jobs to release their slots.
The FSM records lifecycle orders without blocking on object upload.

`RunBackup` requires the committed audit key. It calls `Store.Flush` before
`Store.CreateTemporaryCheckpoint`, which calls
`pebble.DB.Checkpoint(..., pebble.WithFlushedWAL())`. The backup flush materializes
committed writes in SSTs before capture. Concurrent writes may still be carried
by Pebble WAL files in the checkpoint. The backup walks **every** file in the
completed checkpoint directory; neither SST-only selection nor filename-only
comparison is valid. Pebble's `MANIFEST-NNNNNN` can grow without changing its
name. Every file is hashed and stored under a content-addressed key, so
unchanged bytes are reused and published objects are never overwritten.

The checkpoint includes the applied Raft index and last log/audit sequences.
A transaction confirmed before capture is in the checkpoint, whether in an SST
or its Pebble WAL. A concurrent transaction may fall on either side of the
capture point. The Raft WAL is not uploaded.

## Publication and failure ordering

`internal/infra/backup/manager.go` enforces this order:

1. Capture the leader’s read index when available, then finish the primary checkpoint.
   Enumerate and hash both file inventories.
2. Read the previous manifest and list destination objects.
3. Upload every object the new manifest needs but storage lacks.
4. Publish the new manifest.
5. Prune checkpoint objects outside the union of both new inventories and obsolete
   export objects.

No deletion precedes step 4. If upload or manifest publication fails, the
previous manifest still points to its intact objects. An upload can leave an
unreferenced object, which a later post-publication prune removes. Pruning is
best effort; failures leave harmless garbage and are retried on a later run.
The prune owns only the current chain's key shapes, so a nested `bucket-id`
listing does not authorize deleting another chain's objects. Distinct chains
should nevertheless use disjoint namespaces.

A checkpoint file is verified on download against its manifest size and the
SHA-256 embedded in its content-addressed key. This detects corrupted objects;
it does not authenticate a coordinated rewrite of the manifest and objects.
Backup access also exposes the audit key in the full checkpoint and requires
appropriate object-store access controls.

## Restore

The online restore service downloads the manifest and checkpoint files into a
fresh staging directory, validates file paths through a root-scoped filesystem
capability, and checks size and hash. A manifest without checkpoint files or
with legacy incremental exports or a policy sidecar is rejected before staging
can be finalized. `restore validate` runs Checker and is required by the gRPC
finalization path. Offline `ledgerctl store bootstrap --validate` runs the same
Checker, but its flag is optional. A failed offline download can leave partial
staging files; the next attempt resets that directory. Neither path activates
failed staging.

Cross-cluster preparation preserves business and audit state, including the
once-committed audit key, but removes source-cluster identity, peers, backup
jobs, cache and Bloom blocks. It preserves the checkpoint's applied index as the
new genesis boundary (or 1 for a genesis checkpoint). Query-checkpoint rows
are marked as restored because their physical read-index directories are not
part of this backup. The `RESTORED` marker instructs the new node to recover
FSM counters from Pebble and create a new Raft WAL snapshot at that boundary.
Joiners therefore receive checkpoint sync instead of replaying source-domain
entries onto an empty store. Joining replicas build their own read stores.

### Read-index recovery

The leader flushes and checkpoints the WAL-less read store before flushing and
checkpointing the primary. The normal and audit indexers may lag the primary.
Taking the read-store checkpoint first ensures it describes a prefix of source
history. Each new backup captures a new pair. Pebble pins SSTs with hard links
on the read-index volume. The backup releases them after the attempt. After a
crash, opening the read store reclaims abandoned links under the Pebble lock.
A terminal normal-indexer failure aborts capture before manifest publication.

The optional v1 `readIndex` inventory includes file names, sizes and
content-addressed keys. Its `inventorySHA256` binds it to the primary inventory.
A backup with a v1 seed must fit 100,000 files per inventory and 32 MiB for
the entire manifest. Restore checks the binding before downloading index files and checks each file
against its size and object hash. These checks detect a mismatched inventory
or corrupted transfer. They do not authenticate the manifest or verify source
index rows against the audit chain.

Both restore paths stage the read index separately and verify its native log,
audit and applied-proposal cursors against records in the primary checkpoint.
The last folded proposal must fit under the folded log cursor. Restore clears
both source Raft certificates in one batch and flushes before committing the
generation. The first boot installs the generation named in `RESTORED` before
opening either database. Indexers fold the remaining history and certify
progress for the destination cluster before serving dependent reads.

Backups without the extension and backups with an unknown read-index format use
a fresh read store. Damage to a supported seed fails restore. Older checkpoint
readers ignore the extension. An older writer can drop it when replacing the
manifest. This adds no primary-store format, Raft entry or service wire change.
The separate usage store and physical query-checkpoint directories are excluded.

The restored seed stays staged until startup moves it to the configured read
store. Startup syncs the configured path before moving the staged seed. On a
separate volume it syncs each copied file before publishing
the directory, and retries reuse completed files of the same generation. Once
the installed generation is durable, startup renames the owned staging tree
into an owned cleanup container and syncs both parents before deleting the
tree. If deletion stops partway through, the active staging name is free and
the next retry can remove the remaining tree using the container's separate
ownership tag. An unrelated installed read store or unowned staging/cleanup
directory is left untouched.

### Global key lifetimes (EN-1415)

Cross-cluster preparation classifies the checkpoint's Pebble zones as follows:

| Pebble keys | Restore behavior | Reason |
|---|---|---|
| `ZoneGlobal` / ledger info, next ledger ID, signing key/config, audit key, cluster policy, maintenance mode, event sink state, query checkpoint rows/allocator/schedule | Retained; query checkpoint rows are marked as restored | Business, governance and delivery state follows the complete checkpoint. Physical query checkpoint directories are not part of the backup. |
| `ZoneGlobal` / `SubGlobClusterConfig`, last applied HLC timestamp and idempotency eviction cutoff | Retained | The hash algorithm, cache epoch, clock floor and eviction scan horizon must survive. |
| `ZoneClusterPersistent` / applied index | Replaced with the restored genesis boundary | Source Raft indexes do not identify destination log entries. |
| `ZoneClusterPersistent` / node and cluster identity, peers, removed-member registry and Bloom blocks | Deleted; destination identity and Bloom blocks are rebuilt | These values belong to the source cluster. |
| `ZoneClusterTransient` / backup jobs | Deleted | Source job coordination does not transfer to the destination. |
| `ZoneCache` | Deleted | The destination re-seeds its own cache from preserved state. |

The old export and replay implementation has been removed. Previously emitted
incremental backup artifacts are intentionally unsupported; see the recovery
steps in `docs/ops/backup-restore.md`. If source volumes disappear before a
new checkpoint is published, the target restore path cannot recover an old
artifact's post-checkpoint delta. The Raft FSM still applies previously
committed incremental job orders during a rolling RC upgrade.

## Published compatibility surfaces

`ClusterService.IncrementalBackup` remains a published RPC during the RC. The
new server routes it to the normal full-checkpoint executor and returns zero
legacy export counts. `ledgerctl store incremental-backup` is a hidden alias
for `store backup`. The operator CRDs expose only checkpoint runs and one
`spec.schedule` cron expression. Existing `IncrementalBackupOrder` Raft
numbers and FSM application remain so old and new voters interpret committed
entries identically during a rolling upgrade; new leaders never propose them.
The old exporter and replay tests were removed with their implementation.

## Tests and limits

- `internal/infra/backup/crash_safety_test.go` pins manifest publication after
  uploads and before deletion, content-addressed object immutability, and
  failure retry behavior.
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

The leader performs all hashing and uploading; compaction can replace SSTs and
increase transfer volume. Backup is physical disaster recovery, not a logical
point-in-time query feature. Historical restore points require separate
`bucket-id` namespaces or external versioning/archive orchestration.
