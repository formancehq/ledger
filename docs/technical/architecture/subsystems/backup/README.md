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
leadership loss, and the next leader fails orphaned jobs to release their slots.
The FSM records lifecycle orders without blocking on object upload.

Once the `BackupNodeAffinity` Raft capability activates automatically, an S3 manifest records the executor node
as an optional hint. The next leader prefers that node if it is a follower and
the S3 request uses explicit credentials or the nodes' ambient AWS credential chain. The follower
observes the applied `BackupOrder.Start`, waits for a generation-specific S3
assignment marker, then prepares the checkpoint and writes its result to S3.
Before checkpoint creation, the follower waits for the Start index to be
durably committed locally; observing the active job alone is insufficient
because the FSM exposes it while its Pebble batch is still pending. The leader
rejects a remote checkpoint below that index before publishing its manifest.
This readiness wait is limited to 30 seconds. Heartbeats begin only after it
succeeds; on timeout the follower reports failure and the leader falls back
to a local backup. If the failure report cannot be written, the unrenewed
45-second lease expires instead.
The leader alone validates that result and conditionally publishes the manifest
using the previous ETag. It then proposes `BackupOrder.Complete`. A follower
never publishes the manifest or deletes objects. If the selected node cannot
start, loses its heartbeat, or fails, the leader proposes Fail and starts a new
local job. Azure remains leader-local. Explicit S3 credentials are carried in
the Start order and the active job so the assigned follower can use them; V1
stores them **in plaintext in Raft logs and active transient state**. Terminal
history clears them, but Raft retention and snapshots can retain them. Limit
access to Raft storage and backups accordingly.

The leader's remote lease is identified by the existing
`(job_id, started_at_applied_index, executor_node_id)` tuple. The heartbeat
renews a 45-second in-memory liveness observation, with a five-second writer
cadence. It is not permission to publish; the conditional manifest write is
the object-store fence. Leadership changes clear the observation. A new leader
fails an inherited job and the client may retry. An old leader's late upload
cannot overwrite a newer manifest. The assignment marker prevents an old
leader that has become a follower from restarting its former local job.

`RunBackup` requires the committed audit key. It calls `Store.Flush` before
`Store.CreateTemporaryCheckpoint`, which calls
`pebble.DB.Checkpoint(..., pebble.WithFlushedWAL())`. The backup flush materializes
committed writes in SSTs before capture. Concurrent writes may still be carried
by Pebble WAL files in the checkpoint. The backup walks **every** file in the
completed checkpoint directory; neither SST-only selection nor filename-only
comparison is valid. Pebble's `MANIFEST-NNNNNN` can grow without changing its
name. Every file is hashed and stored under a content-addressed key, so
unchanged bytes are reused and published objects are never overwritten.
The `Backup preparation phases completed` log records elapsed milliseconds for
preflight, flush, checkpoint creation, hashing, manifest read, object listing,
diff, upload, and checkpoint read, together with hashed and uploaded byte counts.
These phase timings end before manifest publication and Raft completion.

The checkpoint includes the applied Raft index and last log/audit sequences.
A transaction confirmed before capture is in the checkpoint, whether in an SST
or its Pebble WAL. A concurrent transaction may fall on either side of the
capture point. The Raft WAL is not uploaded.

## Publication and failure ordering

Before the capability activates, `internal/infra/backup/manager.go` enforces this order:

1. Finish the local Pebble checkpoint and enumerate/hash its files.
2. Read the previous manifest and list destination objects.
3. Upload every object the new manifest needs but storage lacks.
4. Publish the new manifest.
5. Prune checkpoint objects and obsolete export objects no longer referenced.

No deletion precedes step 4. If upload or manifest publication fails, the
previous manifest still points to its intact objects. An upload can leave an
unreferenced object, which a later post-publication prune removes. Pruning is
best effort; failures leave harmless garbage and are retried on a later run.
The prune owns only the current chain's key shapes, so a nested `bucket-id`
listing does not authorize deleting another chain's objects. Distinct chains
should nevertheless use disjoint namespaces.

After capability activation for S3, the worker uploads immutable objects and returns
the prepared manifest. The leader checks the referenced object keys, rejects a
checkpoint that regresses the prior applied/log/audit positions, then performs
an ETag conditional `PutObject` (`If-Match`, or `If-None-Match` for a new chain).
There is no S3 garbage collection in this first version: failover and delayed
workers can leave orphaned objects, and deleting by a stale leader's inventory
could remove a newer backup's files. Monitor storage growth and use an explicit
retention design before enabling pruning. Existing manifests without
`executorNodeId` are accepted and cause one leader-local backup to establish
the hint. Restore ignores the hint.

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
