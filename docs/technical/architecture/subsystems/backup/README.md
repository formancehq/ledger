# Backup and restore

Contracts in this subsystem:

- [Checkpoint restore parity](incremental-restore-contract.md): read before
  changing persisted state, audited orders, or deletion cascades that a
  cross-cluster restore must preserve.
- [Operator backup scheduling](operator-scheduling.md): read before changing
  the Kubernetes `Backup` and `BackupRun` controllers.

Starting with the incompatible RC.7 epoch, backup manifests carry
`formatVersion: 2`. Restore and a new backup attempt both refuse an existing
manifest without this version before replacing its manifest or pruning remote
objects. Operators must use a separate destination for the new epoch; old
objects remain available to their matching older binary.

## Current contract

A backup includes a complete primary Pebble checkpoint and can carry a separate
physical read-index checkpoint. It is published to S3 or Azure Blob Storage
under a destination namespace (`bucket-id`). Each successful backup replaces the
current manifest. A destination has one current restore point; Kubernetes
`BackupRun` retention does not retain object-store history.

Schema-5 restore finalization requires a schema-5 persisted configuration in
the staged checkpoint. It rejects older checkpoints before preparing or
publishing them; older signed proofs cannot be replayed under the new audit
hash format.

The leader proposes a `BackupOrder.Start` through Raft before it starts work.
The FSM checks physical destination identity before reserving a destination slot.
An equivalent active backup is rejected. The leader cancels its executor on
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
jobs inherited from a previous leader or recovered on restart. It rejects a
matching destination with `ErrBackupInProgress` before any object-store access.
The short mutex protects only the check and local reservation; it is not held
while waiting for Raft, uploading, publishing or pruning. Unrelated destinations
remain independent. The synchronous backup RPC returns on caller cancellation.
An already submitted Start is tracked for up to 30 seconds or until leadership
is lost. If Start is rejected, the leader releases the local reservation. If
Start applies after caller cancellation, the synchronous attempt records a
failure before uploading. If the Start wait times out, the outcome can still
be unknown. The reservation stays in place until the leadership generation
ends. A newly ready leader scans inherited jobs before accepting a new Start.
If Start committed but a terminal proposal did not, the durable RUNNING job
still blocks retries until cleanup commits Fail.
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

Every backup Start checks the same normalized destination identity in the
FSM, scanning active jobs in memory under the registry write lock. A conflict
returns `ErrBackupInProgress` before any job record or registry entry is
changed. A successful Start stages the job row in the apply batch under
`CanonicalDestinationKey` and then inserts the job in the active registry.
The existing apply commit makes the row durable. Complete and Fail address the
job by ID. Active and history rows use the job's `CanonicalDestinationKey`.
Publication and node inventory lookup use `PhysicalDestinationKey`, so
equivalent endpoint spellings share one persisted reference and manifest
version. Complete and fenced Fail stage that record in the apply batch before
updating the in-memory publication map and moving the job to history.
The batch commits these changes together. An apply failure before commit
leaves the previous durable publication and job state available to recovery.
Publication records coordinate backups within the source cluster and are
discarded during cross-cluster restore.

This apply rule starts with the
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
RC.7 starts a fresh Raft log and cannot replay RC.1–RC.6 logs. `Backup` and `StartBackup` use this admission path and keep protocol revision 40.

A manifest records the executor node as an optional hint. The next leader prefers
that node if it is a follower and the request uses explicit credentials or the
nodes' ambient provider credential chain. The follower observes the applied
`BackupOrder.Start` with `remote_execution=true`, waits for durable local
application of that Start index, then prepares the checkpoint and writes its
result to object storage. An absent or false mode is leader-local, so a former
leader cannot restart its own job when it becomes a follower. Observing the
active job alone is insufficient because the FSM exposes it while its Pebble
batch is still pending. The leader rejects a remote checkpoint below that index
before publishing its manifest.
This readiness wait is limited to 30 seconds. Heartbeats begin only after it
succeeds; on timeout the follower reports failure and the leader records a
failed job. If the failure report cannot be written, the unrenewed
45-second lease expires instead.
The follower retries object-store client initialization up to three times,
one second apart. If all attempts fail, it sends no heartbeat or result;
the leader's 45-second lease expires and the leader fails the job.
The leader alone validates that result and conditionally publishes the manifest
using the previous ETag. Before committing the publication intent, it checks
every referenced object key with at most 16 concurrent existence requests; a
missing object or failed check prevents publication. It then proposes
`BackupOrder.Complete`. After the follower reports its result, the coordinator
checks the result token and prepared-manifest reference, takes over the remote
lease, then downloads and verifies the manifest while it owns the liveness
marker. A slow manifest download cannot expire the follower lease. The
coordinator retries transient manifest GET and body-read failures for up to
45 seconds after the first failed read, while invalid references, hash mismatches, and
malformed manifests fail immediately. It remains live until publication and
terminal apply finish. A stale
orphan `Fail` submitted after `PublishIntent` is a proposal rejection, not an
FSM failure. Transient result or heartbeat read errors, including errors while
streaming the result body, are retried while the
45-second lease is live; malformed and wrong-generation results fail
immediately. A follower never publishes the manifest or deletes
objects. If the selected node cannot start, loses its heartbeat, or fails, the
leader proposes Fail and returns the
error. An unreachable member remains the preferred executor, so its next
attempt also fails visibly. Once Raft removes that member, the leader selects
itself for the next backup; successful publication then records the leader as
the new preferred executor. Azure uses the same path. Explicit S3 or Azure credentials
are sealed with AES-256-GCM before Start is proposed. Raft, active transient
state and checkpoint backups carry only ciphertext. Every node needs the same
32-byte key through `--backup-credentials-key` (64 hex characters) or
`BACKUP_CREDENTIALS_KEY`; the key is never committed to Raft. A missing key
fails a backup that needs to carry credentials. A wrong key on the selected
follower prevents it from opening storage and the coordinator fails the job
after its lease expires. The operator creates a dedicated Kubernetes Secret
and injects it in every pod regardless of TLS mode. Preserve that Secret when
replacing the operator: losing it prevents recovery of in-flight jobs.
Key rotation is not supported in this version; replacing the key while a
sealed job is active makes that job unreadable.
The published RC has no credential field in its Raft Start.

`ClusterService.StartBackup` performs admission and waits only until the Start
order is applied. Its response uses that applied index as a stable backup ID.
The coordinator then runs under the leader lifecycle context, independent of
the initiating RPC. A leadership loss cancels that execution; the successor
reconciles the active job by the existing lease and publication protocol.
If the connection drops while Start is being committed, the client can lose
the response even though the backup proceeds. The Start index is not known to
that client in this case; the terminal job later appears in retained history.
`ClusterService.GetBackupStatus` routes to the leader. A Raft read
barrier confirms quorum and waits for local apply before reading the active job
or retained terminal history by Start index. A leadership or sync transition
that prevents the barrier returns `Unavailable` so clients can retry. It exposes `running`,
`publishing`, `complete`, or `failed`, with counters on completion. It does not
expose partial upload counters or a percentage. A pruned terminal record is no
longer addressable by this API. `ledgerctl store backup` is asynchronous by
default; `--sync` polls this status API, and a CLI timeout or disconnect does
not cancel an already started job. The operator uses `--sync` so its Kubernetes
Job completes only when the backup reaches a terminal state.
During terminal Raft apply, the active job leaves the FSM map before its
history write commits. A redacted, in-memory running projection remains
visible to status readers until the Pebble commit succeeds; the committed
history then supplies the terminal result. This avoids a transient `NotFound`
without reporting an uncommitted success or failure.

`BackupOrder.Start` and its active
`BackupJob` carry a `BackupCredentials` oneof. Starts use its sealed arm.
The FSM clones the sealed envelope when it stores the
active job and clears it from terminal history. This adds fields to internal
Raft messages without changing existing field numbers or the public gRPC
backup request. The manifest now carries a required format version.

Raft holds a bounded
reference to the last published manifest and its ETag per destination, plus
the last manifest reference per executor node. The referenced object is stored
under a content-addressed key in the destination before its reference is
committed. Each read checks the key, exact size, and SHA-256; a missing or
corrupt object fails the backup rather than trusting an unverified inventory.
Ordinary backups fetch this object to select the previous checkpoint and to
reuse the executor's SST hashes. The destination retains one publication reference. Its SST inventory is used only
for the same destination; another destination may need different credentials,
so its executor falls back to local prehashes or hashing the checkpoint.
A node's inventory is usable only when its local
`STORE_INCARNATION` sidecar matches the incarnation recorded with the backup.
The sidecar survives process restarts and rotates before a checkpoint replaces
`live/`. Node IDs and Pebble SST numbers alone do not identify bytes:
`000010.sst` on two nodes can contain unrelated data. The inventory records a
physical file namespace, not a cross-node content index.

Both local and follower executors write the prepared manifest to a
content-addressed object and a small job-specific result containing its
reference. The coordinator commits `PublishIntent` with this key, exact size,
SHA-256, expected ETag and store incarnation before its conditional manifest
write. The prepared object is retained because both a pending intent and the
last published Raft record can refer to it; this version has no object pruning.
Prepared manifests have a 1 GiB decode limit; the result rendezvous object
remains below its 64 MiB limit because it carries only the reference and
upload counters. The successor verifies the prepared bytes before deciding
whether to complete or fence a pending publication. If the object is missing
or corrupt, it leaves the destination occupied for a later recovery attempt.
After publication it reads back the manifest and ETag, then commits `Complete`,
updating the destination record and executor inventory in the same FSM batch as
job termination. A crash after publication but before `Complete` leaves the
intent active. The successor compares storage with that intent and commits
`Complete` if it matches. If storage still holds the old manifest, the successor
conditionally writes a `publicationFence` field to change its ETag before
committing a fenced `Fail` with only the new manifest version. The next backup
reloads the fenced manifest from object storage; the Raft order remains bounded
even when the manifest contains many SSTs. The old writer's conditional `PutObject` then
fails. A failed S3 read or fence leaves the slot occupied for a later cleanup
retry. On a chain with no prior restore point the fence is a manifest without
checkpoint files, which restore rejects until the next successful backup
replaces it. Local object-store jobs also keep sealed explicit credentials in
their active Raft job so a successor can reconcile after leader failure;
terminal history removes them.

Terminal jobs are retained under `SubTransientBackupJobHistory`, ordered by
completed Raft index and destination key. The committed `ClusterPolicy` limit
prunes the oldest keys in the same apply batch as completion or failure, and a
policy decrease prunes them at policy apply. Recovery rebuilds the ordered key
index before apply resumes; the hot path never scans Pebble. The
`ClusterService.ListBackupHistory` read returns bounded records from a local
replica, newest first. It exposes counters and failure messages, but no
credentials or publication manifests. Cross-cluster restore clears the history.
`limit=0` returns every entry actually retained, including entries written
before the current retention policy was applied.

The leader's remote lease is identified by the existing
`(job_id, started_at_applied_index, executor_node_id)` tuple. The heartbeat
renews a 45-second in-memory liveness observation, with a five-second writer
cadence. It is not permission to publish; the conditional manifest write is
the object-store fence. Leadership changes clear the observation. A new leader
reconciles an inherited publication intent or fails a job without one; the
client may retry after the slot is free. An old leader's late upload cannot
overwrite a fenced or newer manifest. The Start mode prevents an old leader
that has become a follower from restarting its former local job.

`RunBackup` requires the committed audit key. It calls `Store.Flush` before
`Store.CreateTemporaryCheckpoint`, which calls
`pebble.DB.Checkpoint(..., pebble.WithFlushedWAL())`. The backup flush materializes
committed writes in SSTs before capture. Concurrent writes may still be carried
by Pebble WAL files in the checkpoint. The backup walks **every** file in the
completed checkpoint directory; neither SST-only selection nor filename-only
comparison is valid. Pebble's `MANIFEST-NNNNNN` can grow without changing its
name. Every file is stored under a content-addressed key. The executor hashes
every read-index file on each capture. It uses the Raft inventory and background
prehashes only for primary SSTs. The executor reuses a Raft SHA-256 only for a same-named,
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

1. Capture the executor’s read index first, then finish the primary checkpoint.
   Enumerate and hash both file inventories.
2. Read the previous manifest and list destination objects.
3. Upload every object the new manifest needs but storage lacks.
4. Publish the new manifest.
5. Prune checkpoint objects outside the union of both inventories. Old export objects are left
   untouched; RC.7 never writes or manages them.

No deletion precedes step 4. If upload or manifest publication fails, the
previous manifest still points to its intact objects. An upload can leave an
unreferenced object, which a later post-publication prune removes. Pruning is
best effort; failures leave harmless garbage and are retried on a later run.
The prune owns only the current chain's key shapes, so a nested `bucket-id`
listing does not authorize deleting another chain's objects. Distinct chains
should nevertheless use disjoint namespaces.

For S3 and Azure, the worker uploads immutable objects and returns
the prepared manifest. Before committing the publication intent, the leader
checks each referenced object from both inventories once by exact key with an S3 HEAD request (or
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
bounded reference enters Raft. Published manifests carry `formatVersion: 2`.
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
entries onto an empty store. Joining replicas build their own read stores.

### Read-index recovery

The selected executor (leader or follower) flushes and checkpoints its
WAL-less read store before flushing and
checkpointing the primary. The shared projection worker may lag the primary.
Taking the read-store checkpoint first ensures it describes a prefix of source
history. Each paired backup captures a fresh index. Pebble pins SSTs with hard links
on the read-index volume. The backup releases them after the attempt. After a
crash, opening the read store reclaims abandoned links under the Pebble lock.
For conditional publication, both executors tolerate a failed projector or
an error confined to local index capture, validation, file preparation or
the combined manifest limit. The executor releases the optional checkpoint,
logs the omission and prepares the primary alone under the same job ID.
If paired preparation already captured the primary, the retry captures it
again. Uploaded objects remain content-addressed. A primary read or cleanup
failure, cancellation or object storage failure cannot authorize this retry.

The executor records its choice through the presence or absence of
`checkpoint.readIndex` in the prepared manifest. It writes one prepared
result before the leader validates objects and proposes the publication
intent. Neither the leader nor recovery may drop a referenced index after
that choice. Explicit paired manager calls remain strict.

The optional v1 `readIndex` inventory includes file names, sizes and
content-addressed keys. Its `inventorySHA256` binds it to the primary inventory.
A backup with a v1 seed must fit 100,000 files per inventory and 32 MiB for
the entire manifest. Restore checks the binding before downloading index files and checks each file
against its size and object hash. These checks detect a mismatched inventory
or corrupted transfer. They do not authenticate the manifest or verify source
index rows against the audit chain.

The gRPC service and offline bootstrap use the same downloader for each
selected inventory, with separate staging roots. It confines names to the
root, verifies sizes and hashes, syncs and closes each file before counting
it, then syncs directories from the leaves up to the root.

Capture and restore check the shared audit cursor and log watermark against
the paired primary. Starting at the cursor, they walk back over entries that
produced no logs. The last log of the first log-producing entry they reach
must equal the watermark. A prefix without logs requires a zero watermark.
Restore clears both aggregate Raft certificates and the certificate of each
audit field in one batch, preserves native cursors and flushes before committing the
generation. The first boot installs the generation named in `RESTORED` before
opening either database. The worker folds the remaining history and certifies
progress for the destination cluster before serving dependent reads.

A missing extension or an explicitly unsupported nonzero version selects a
fresh read store. An extension without a version or with version zero fails
validation. Damage to a supported seed fails restore by default. See the
[RC.7 decoder compatibility limits](../../../../ops/upgrades.md#signing-schema-4-boundary-next-rc). The explicit rebuild option skips decoding the index inventory and stages an
empty generation. Primary validation and the Raft genesis boundary are unchanged.
The separate usage store and physical query-checkpoint directories are excluded.

The restored seed stays staged until startup moves it to the configured read
store. Startup creates missing index directories from the top down. Each
directory carries a `.restore-parent-pending` tag until its parent has been
synced. After interruption, startup retries that sync before creating another
component. Existing untagged ancestors require no sync. On Windows, file
flushes use writable handles and directory handles are validated without a
directory flush, so directory-entry durability across power loss is weaker. On a
separate volume it syncs each copied file before publishing
the directory, and retries reuse completed files of the same generation. Once
the installed generation is durable, startup renames the owned staging tree
into an owned cleanup container and syncs both parents before deleting the
tree. If deletion stops partway through, the active staging name is free and
the next retry can remove the remaining tree using the container's separate
ownership tag. An unrelated installed read store or unowned staging/cleanup
directory is left untouched.

When a restore installs an index, startup opens it with Pebble before opening
the primary. An index open failure leaves the installed files in place and
creates neither `live/` nor `live.staging`. Normal boots open the primary first.

Before Raft bootstrap, the [offline recovery command](../../../../ops/backup-restore.md#recover-without-the-read-index)
checks the stopped WAL, pending primary and marker boundary. It first writes
and syncs a primary-only marker. Only then can it retire the old staging tree,
stage an empty read store and atomically publish its new generation in
`RESTORED`. A failure between publications leaves a valid primary-only marker
that startup can use to stage a fresh generation. A directory sync error after
either rename leaves the renamed marker in place with uncertain durability.
The operation never rewrites the primary or cleans the external index volume.

### Global key lifetimes

Cross-cluster preparation classifies the checkpoint's Pebble zones as follows:

| Pebble keys | Restore behavior | Reason |
|---|---|---|
| `BucketZoneSettings` / ledger info, signing key/config, audit key, maintenance mode, event sink state, query checkpoint rows/allocator/schedule and idempotency eviction cutoff | Retained; query checkpoint rows are marked as restored | Business, governance and delivery state follows the complete checkpoint. Physical query checkpoint directories are not part of the backup. |
| `ZoneClusterRetained` / cluster configuration and policy, last applied HLC timestamp and next ledger ID | Retained | The source configuration, policy, clock floor and allocation state are part of the restored business context. |
| `ZoneClusterPersistent` / applied index | Replaced with the restored genesis boundary | Source Raft indexes do not identify destination log entries. |
| `ZoneClusterPersistent` / node and cluster identity and Bloom blocks | Deleted; destination identity and Bloom blocks are rebuilt | These values belong to the source cluster. |
| Raft WAL configuration, routes and removed-member history | A fresh destination WAL starts with its own membership | Backups contain business checkpoints and omit the source WAL. |
| `ZoneClusterTransient` / backup jobs, publication records and node SST inventories | Deleted | Source job coordination and physical SST identities do not transfer to the destination. |
| `BucketZoneCache` | Deleted | The destination re-seeds its own cache from preserved state. |

The old export and replay implementation has been removed. Previously emitted
incremental backup artifacts are intentionally unsupported and their remote
objects remain untouched; see the recovery steps in
`docs/ops/backup-restore.md`. Earlier RC data requires the matching older
binary and volumes; RC.7 cannot recover an old artifact's post-checkpoint
delta. RC.7 requires fresh Raft state and does not replay incremental job
orders committed by earlier RCs.

## Backup API

`Backup` waits for completion. `StartBackup` returns the committed Start
and clients can poll `GetBackupStatus`. Both publish the same checkpoint
format. RC.7 removes `IncrementalBackup` and the CLI alias. Backup jobs and
their history have one representation. RC.7 numbers the job and completion
fields consecutively after dropping the kind and segment counters. The new
layout applies to fresh RC.7 state. The public history entry also reaches its
first release in RC.7. The operator uses one `spec.schedule` cron expression for checkpoint runs.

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
