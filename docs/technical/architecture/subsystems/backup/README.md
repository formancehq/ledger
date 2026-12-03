# Backup and restore

## Current contract

A backup is one complete Pebble checkpoint, published to S3 or Azure Blob Storage
under a destination namespace (`bucket-id`). Each successful backup replaces the
current manifest. A destination has one current restore point; Kubernetes
`BackupRun` retention does not retain object-store history.

The leader proposes a `BackupOrder.Start` through Raft before it starts work.
The FSM reserves a destination slot keyed by `CanonicalDestinationKey`; another
backup of the same destination is rejected. The leader cancels its executor on
leadership loss, and the next leader fails orphaned jobs to release their slots.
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
name. Every file is hashed and stored under a content-addressed key, so
unchanged bytes are reused and published objects are never overwritten.

The checkpoint includes the applied Raft index and last log/audit sequences.
A transaction confirmed before capture is in the checkpoint, whether in an SST
or its Pebble WAL. A concurrent transaction may fall on either side of the
capture point. The Raft WAL is not uploaded.

## Publication and failure ordering

`internal/infra/backup/manager.go` enforces this order:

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
entries onto an empty store. The per-replica read store is rebuilt locally.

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

- `internal/application/backup/destination_test.go` drives the real orchestrator,
  FSM job transitions and checkpoint publisher/pruner against a shared,
  byte-preserving mock object store. Barriers cover scheme/host aliases for S3
  and Azure, the pre-Start window, and inherited full/incremental jobs. Rejected
  writers perform no storage calls; published checkpoint bytes remain verified.
  These tests do not simulate cloud transport or Raft elections.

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
