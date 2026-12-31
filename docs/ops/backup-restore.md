# Backup and Restore

## Overview

Each backup publishes a complete, content-deduplicated Pebble checkpoint to S3
or Azure Blob Storage. The selected executor tries to checkpoint its read index first,
then flushes primary Pebble memtables, creates
a checkpoint with `WithFlushedWAL`, uploads missing content-addressed objects,
and publishes one manifest. S3 and Azure prefer the node that produced the previous checkpoint.
The cluster-wide Raft inventory then
reuses SHA-256 digests for unchanged primary SSTs from that
node's current storage incarnation. After its first backup, that node also
computes hashes of newly completed SSTs in the background. A missing or
untrusted prehash falls back to hashing during backup; mutable files are always
hashed. S3 and Azure publication is conditional and does not prune
unreferenced objects.
A checkpoint includes any required
Pebble WAL files; the Raft WAL is not a backup artifact.

A transaction confirmed before the backup's capture point is present in the
checkpoint, whether in an SST or its Pebble WAL. Transactions concurrent with
capture may be included or left for the next backup. Restore uses the latest
checkpoint directly. The manifest must carry `formatVersion: 2`; previous
backup formats are rejected before staging is activated. Start a new backup
chain in a new destination namespace after the RC.7 storage break. Old
object-store artifacts cannot be restored or reused by this binary. See [the upgrade policy](./upgrades.md#release-requirement-from-v300-rc1).

Clients can call `StartBackup` and poll `GetBackupStatus`, or call `Backup`
to wait synchronously. `ledgerctl store backup --sync` waits by polling status.

For topology and region-loss behavior, see
[Availability and Disaster Recovery](./availability-and-recovery.md).

### Exclusive backup destinations

Ledger rejects a second backup to an active destination even if the endpoint
differs only in scheme or host case. Paths and IPv6 zone names remain
case-sensitive. `Backup` and `StartBackup` return the existing busy-destination error.
Retry after the running job completes or cleanup fails an orphan.

In RC.7 the FSM enforces this rule for every backup Start. Deploy it through
the [RC.7 fresh-storage cutover](./upgrades.md#one-time-compatibility-break-in-rc7).
See [destination admission](../technical/architecture/subsystems/backup/README.md#destination-identity-at-admission).

### Storage Backends

Backups and restores support two storage backends, selected with `--driver`:

- **`s3`** (default) — Amazon S3 or any S3-compatible store (MinIO). Built with the `s3` build tag.
- **`azure`** — Azure Blob Storage. Built with the `azure` build tag. Authenticates with an account key (`--azure-account-key`) or, when omitted, `DefaultAzureCredential` (managed identity, environment, etc.). Use `--azure-endpoint` to target a non-default Blob service URL — note that **Azurite requires the account name in the path** (e.g. `http://127.0.0.1:10000/devstoreaccount1`); a bare `http://127.0.0.1:10000` will yield 400/404 responses.

All backup/restore commands accept the same provider flags; only the `--driver` value and the matching `--s3-*` / `--azure-*` flags differ.

### Scheduling with the Kubernetes Operator

When `Cluster.spec.disabled` is requested, scheduled BackupRuns and new manual
runs wait until the original cluster is Running again. A run already marked
Running is allowed to finish; the Cluster operator will not stop Ledger Pods
while such a run is active. Existing backup objects and completion cursors are
retained across suspension.

The Backup controller removes Cluster admission reservations for terminal or
deleted runs before pruning retained history. It matches run UIDs and updates
the Cluster status with resource-version conflict protection, so a run pruned
at zero history retention cannot leave a reservation behind.

The operator schedules Pebble checkpoints using the optional cron expression
`spec.schedule`. A Backup without a schedule is a template for manual runs.
Configure a scheduled Backup as follows:

```yaml
apiVersion: ledger.formance.com/v1alpha1
kind: Backup
metadata:
  name: production
spec:
  clusterRef: customer-ledger
  destination:
    driver: s3
    bucketId: customer-production
    s3:
      bucket: customer-ledger-backups
      region: eu-west-1
  schedule: "0 * * * *"
  successfulRunsHistoryLimit: 3
  failedRunsHistoryLimit: 1
```

#### CRD migration for checkpoint-only scheduling

This operator CRD change intentionally breaks the earlier RC Backup and
BackupRun resource shapes. Before installing the new CRDs, replace
`spec.schedule.full` or `spec.schedule.incremental` with the single string
`spec.schedule`. Remove `BackupRun.spec.type` and the optional
`ledger.formance.com/backup-type` label. The new status fields are
`Backup.status.lastBackup`, `lastRunCompletionTime`, and `nextBackupTime`,
and `BackupRun.status.result`; the old per-type status fields and conditions
are removed. The operator records a single `BackupHealthy` condition.
`kubectl ledger backup trigger` no longer accepts `--type`; every run creates
a checkpoint.

The old objects have no supported in-place conversion. Stop the existing
operator first, then confirm no backup Job is active. Delete any existing
BackupRun and Backup resources, install the new CRDs, and recreate Backups
from the updated manifests while the operator remains stopped. Start the new
operator only after those steps. This removes Kubernetes run history and
schedule cursors; the first scheduled checkpoint runs immediately. Ledger data
and the current object-store checkpoint are separate from these Kubernetes
resources.

#### Object-store credentials for operator backups

EN-2060 requires reusable S3 credentials to stay out of ordinary `Backup`,
`BackupRun`, Job and Pod resources. For static authentication, provision an
Opaque Secret in the same namespace as the Backup and reference its keys:

```yaml
spec:
  destination:
    driver: s3
    s3:
      bucket: customer-ledger-backups
      region: eu-west-1
    s3AccessKeyIdFrom:
      name: backup-s3-credentials
      key: access-key-id
    s3SecretAccessKeyFrom:
      name: backup-s3-credentials
      key: secret-access-key
```

The operator copies only the references into non-optional `secretKeyRef`
environment entries named `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY`. It
never reads the credential values. The kubelet resolves them when starting the
Job container; `ledgerctl` binds these existing environment inputs to the backup
storage flags and sends them in the backup RPC. The S3
values are absent from shell text and process arguments. Use the normal TLS
configuration to protect the RPC transport.

The leader seals explicit S3 or Azure credentials before proposing the Raft
Start order so an assigned follower, or a successor reconciling a publication,
can use them. Raft log entries and active backup state contain ciphertext.
Terminal job history omits the envelope.

If a referenced Secret or key is missing, Kubernetes cannot start the container;
credential delivery does not silently fall back to ambient authentication. The
operator may report the run as Running while the Pod awaits its required inputs;
this is not proof of a successful backup. Updating a Secret affects newly
started containers; it does not update an already running container's environment.

Omit both references to retain the default AWS credential chain on the **Ledger
server**, which performs the upload (including its IAM/IRSA configuration).
The Job's ServiceAccount is still inherited from the Cluster, but ambient AWS
credentials in the Job are not forwarded by the backup RPC. Before the first RC, this CRD
replaces the former literal `s3AccessKeyId` and `s3SecretAccessKey` fields; update
Backup manifests to use the references when upgrading the operator and CRDs.

For Azure, set `driver: azure`, `azure.accountName`, and `azure.container` in
the Backup destination. The Backup CRD rejects `driver: azure` without the
`azure` block before a BackupRun or Job can be scheduled. An optional
`azure.endpoint` selects a non-default Blob service URL. `azureAccountKeyFrom`
names a Secret key; the Job receives it as
`LEDGERCTL_AZURE_ACCOUNT_KEY` without placing its value in the resource or
command arguments. Without that reference, the Ledger server and selected
follower must have working `DefaultAzureCredential` configuration.

Each `BackupRun` uses one deterministic Job name and a controller owner reference
bound to the run UID. To keep a run attached to its actual outcome (EN-2001), the
controller first checks for a Running sibling, then persists this run as Running
before attempting Job creation. If that status write fails, it does not submit
Create. Running therefore includes provisioning and reserves the execution slot
while a creation outcome is unknown.
Cluster admission uses a status resource-version fence with suspension. If a
concurrent Cluster update wins, admission rereads the Cluster and retries only
while suspension remains inactive; it never creates a Job from a stale
admission decision.

A timeout or connection failure after Create may mean the API server committed
the Job but its response was lost. The run remains nonterminal and Running, so
siblings continue waiting. Reconciliation retries the same name and accepts an
existing Job only when its controller owner UID matches the run. `AlreadyExists`
(including while the read cache catches up) is retryable; it never causes creation
under another name. A foreign or unowned Job is left untouched and reported as a
retryable ownership error in `BackupRun.status.message`. The run remains Running
and keeps siblings waiting; an operator must resolve the conflicting Job's
ownership or remove that Job before provisioning can resume. The controller never
adopts or deletes a foreign Job automatically. Retryable provisioning errors are
persisted in the message without rewriting unchanged diagnostics. If that status
write fails, the run stays nonterminal and reconciliation retries. The message is
cleared when the owned Job is observed still running or its result is captured.
Definitive local construction errors and API
`Invalid`/`BadRequest` creation rejections mark the run Failed; other provisioning
errors retry. Transient reads of the parent Backup or Cluster also retry rather
than ending the run during recovery. Once the owned Job completes, its outcome
and valid result payload are persisted on the run, including after a controller
restart. Pod listing, temporarily absent Pods, and fallback log opening or reading
errors leave the run Running with a diagnostic and return an error for controller
backoff. The same owned Job is reused, siblings remain blocked, and history pruning
cannot remove the nonterminal run. Unchanged diagnostics do not cause status writes.
Acquired malformed summaries and failed Jobs still mark the run Failed. A missing
result that never becomes available requires operator intervention; no new timeout
or automatic backup resubmission is introduced. Runs already marked Failed by an
older operator remain terminal.

To trigger a run directly, apply a `BackupRun` in the Backup's namespace with
`metadata.name` and `spec.backupRef`. No labels
or owner references are required. `spec.backupRef` is immutable from creation,
including Pending and completed runs; create a new run for a different parent.
For an upgrade to the checkpoint-only CRDs, follow the
[resource replacement procedure](#crd-migration-for-checkpoint-only-scheduling)
above. The historical parent-admission upgrade procedure does not apply to
these old resources because this migration deletes them.
The referenced Backup accounts for the run's
result and completion cursor, applies its history limits, and includes it in
sibling exclusion even if the association label is missing or incorrect.
The operator watches unowned manual runs for parent updates without adopting
them. Existing terminal manual runs also become visible to parent accounting
and may be pruned by the configured history limits on reconciliation.

The run history limits retain Kubernetes `BackupRun` resources only. They do
not retain historical backup artifacts or restore points in object storage.
Setting either limit to zero removes all terminal runs of that outcome without
resetting the cron schedule, including after an operator restart. The first run
is immediate; subsequent runs follow the cron expression after the latest
completed run, whether it succeeded or failed. A failed run does
not trigger an immediate retry outside the schedule.

Completion cursors and successful-result summaries persist in `Backup.status`
before history is deleted. Pending or Running runs block another scheduled
checkpoint run. See the
[scheduling contract](../technical/architecture/subsystems/backup/operator-scheduling.md)
for failure ordering and status field semantics.

### Long-Term Retention

`ClusterService.ListBackupHistory` returns recent terminal jobs, newest first,
with success or failure, executor node, applied indexes, file and SST counts,
and total and newly uploaded bytes. It omits credentials and manifest contents.
Use `ledgerctl backup list` for the table or `ledgerctl backup list --json`
for the complete recorded entries. `--limit N` restricts the result.
Request `limit=0` for all retained entries; a larger limit is capped at the
committed retention limit. Byte totals cover checkpoint files, not object-store
metadata or older unreferenced objects.
`ClusterService.GetBackupStatus` also returns active jobs by their Raft Start
index. Active jobs report `running` or `publishing`; terminal jobs report
`complete` or `failed`, with their final counters and error. The RPC does not
report a percentage or intermediate byte count. Terminal status remains
available only while the job is retained in history.
`--backup-history-limit` defaults to 100 entries across all destinations. The
leader copies this desired value into `ClusterPolicy`; raise
`--cluster-policy-revision` when changing the limit. With the Kubernetes
Operator, set `Cluster.spec.backupHistoryLimit` and increase
`Cluster.spec.clusterPolicyRevision` in the same update.
Every node prunes the
oldest entries at the same Raft apply position. A policy from an earlier
release with no limit uses 100. This history is cluster-local technical state
and is cleared by cross-cluster restore. It is separate from Kubernetes
`BackupRun` history and from object-store restore points.

Credential-bearing S3 and Azure backups require the same
`--backup-credentials-key` (or `BACKUP_CREDENTIALS_KEY`) on all nodes. The
operator creates and injects a stable per-cluster Secret. Keep a secure copy of
that Secret before replacing the cluster: restoring a Raft checkpoint with an
active encrypted backup job requires the original key to finish or reconcile
that job. The key is not stored in the backup artifact. A backup with explicit
credentials fails if the key is absent.

One destination namespace (backend plus `bucket-id`) has one current restorable
checkpoint. Each successful run replaces its manifest. S3 may retain
unreferenced objects from prior or failed backups; monitor storage growth and
apply an explicit retention policy only after accounting for active manifests.
Azure also retains unreferenced objects.
Kubernetes `BackupRun` history limits retain only
execution records, not object-store restore points. For historical points, use
separate `bucket-id` namespaces or an archive/versioning procedure that retains
a complete manifest and every referenced object. The scheduled Backup has a
fixed `bucketId`, so rotating immutable restore points requires external
orchestration.

For operator-managed clusters without an explicit `clusterID`, the committed
random ID is the default `bucketId`. Record the source namespace for disaster
recovery and pass it explicitly when restoring into a different cluster.

## Backup

### CLI Command

```bash
# Backup to S3
ledgerctl store backup --driver s3 --s3-bucket my-bucket --s3-region us-east-1

# Backup to MinIO
ledgerctl store backup --driver s3 --s3-bucket my-bucket --s3-endpoint http://minio:9000

# Backup to Azure Blob Storage
ledgerctl store backup --driver azure --azure-account-name myaccount --azure-account-key <key> --azure-container backups

# Inspect the ID returned by a previous backup command
ledgerctl backup status <backup-id>

# Wait for completion from the CLI
ledgerctl store backup --driver s3 --s3-bucket my-bucket --sync
```

| Flag | Default | Description |
|------|---------|-------------|
| `--driver` | `s3` | Storage driver: `s3` or `azure` |
| `--bucket-id` | cluster-id | Namespace prefix for backup files |
| `--s3-bucket` | | S3 bucket name (required when `driver=s3`) |
| `--s3-region` | | AWS region for S3 bucket |
| `--s3-endpoint` | | Custom S3 endpoint (for MinIO) |
| `--s3-access-key-id` | | Static AWS access key ID (default: use default credential chain) |
| `--s3-secret-access-key` | | Static AWS secret access key (default: use default credential chain) |
| `--azure-account-name` | | Azure storage account name (required when `driver=azure`) |
| `--azure-account-key` | | Azure storage account key (omit to use `DefaultAzureCredential`) |
| `--azure-container` | | Azure Blob Storage container name (required when `driver=azure`) |
| `--sync` | `false` | Poll the job status until completion |
| `--timeout` | `100s` | Time allowed for Start or synchronous polling; the server job continues after a client timeout |
| `--azure-endpoint` | | Custom Azure endpoint (for Azurite) |

### How It Works

By default, `store backup` calls `ClusterService.StartBackup` and returns the
backup ID after the Start order commits. A successful command exit means the
job started; use `ledgerctl backup status <backup-id>` to check its outcome.
With `--sync`, the CLI polls `ClusterService.GetBackupStatus` until the job
completes or fails. The `--timeout` flag limits the CLI call and polling; a
timeout does not cancel the server job. A follower forwards these RPCs to the
leader.

#### Step 1: Direct Pebble Checkpoint

The selected executor attempts to flush and checkpoint its read index, then flushes primary memtables and creates a **temporary Pebble checkpoint** — a point-in-time filesystem snapshot using hardlinks. Because boundaries (nextTransactionId, nextLogId per ledger) are written to Pebble on every committed entry, the checkpoint is immediately consistent without gating writes. Backup does not block writes.

#### Step 2: Identify checkpoint objects

The coordinator reads the last published manifest reference and ETag from Raft,
then loads and verifies the referenced
object. For an existing destination without a Raft record, it reads the current
manifest from object storage. The executor lists every checkpoint file and
hashes every read-index file and every mutable primary file. A matching
node-local primary SST filename and size can reuse
its Raft-recorded hash only when the store incarnation matches. It lists destination
objects; a cached hash whose object is missing is recomputed before upload.

SSTs are immutable, but files such as Pebble MANIFEST can grow under the same name. Name and size alone are not valid content identities.

#### Step 3: Upload and Manifest

Scheduled and manual S3 and Azure backups can succeed without a read index.
If the projection has failed or the executor cannot prepare its local index,
the executor logs `readIndexOmitted=true` with the checkpoint name and cause.
It prepares the primary alone in the same job. The published manifest then
has no `checkpoint.readIndex`. Restore rebuilds the index from primary history,
which can delay indexed reads. Check the executor logs and repair the projection
if you rely on fast restores. No schedule or client change is required.

Primary failures and shared storage errors still fail preparation. The executor
uploads missing objects from the inventories selected for this run. A paired backup
allows up to 100,000 files per store and 32 MiB for the combined manifest.
The offline restore flag `--max-manifest-bytes` does not raise publication limits.
S3 and Azure executors,
whether local or on a follower, write a
content-addressed prepared manifest and a small job-specific result with its
key, size, and SHA-256 to object storage. The leader commits a Raft publication
intent, conditionally replaces the manifest, reads back its ETag, and commits
completion. On failover, the new leader completes a matching publication or
fences the previous writer before releasing the job. A temporary object-store
error during this reconciliation leaves the destination busy and is retried by
cleanup.

**File**: `internal/infra/backup/manager.go` — `RunBackup()`

#### Cleanup

The executor releases both temporary checkpoints after object upload, before
writing the prepared manifest and result reference. Publication uses the
uploaded objects.

### Backup Preparation on Restore

Backup preparation is performed on the **restore side** (during `FinalizeRestore` or `store bootstrap`), not during backup. It resets cluster-local and checkpoint-era zones and leaves the attribute zone **byte-for-byte intact** — there is no attribute compaction, because each canonical key holds exactly one Pebble entry (no per-index history to fold):

1. **Preserve lastAppliedIndex as the genesis boundary**: The checkpoint's applied index is kept (a genesis checkpoint at index 0 gets the fallback boundary 1; MaxUint64 is refused). The restored bootstrap plants its WAL snapshot at this index, so the new log starts just above it and any fresh peer is routed through the snapshot → checkpoint-sync path (plain log replay from index 1 would land on an empty store and miss the restored state). The boundary labels the new log's start, not the source cluster's identity.
2. **Mark query-checkpoint metadata as restored**: Physical query-checkpoint directories are not part of the restored Pebble store. Surviving rows are marked `restored_from_backup`. The read-index builder uses this provenance to skip physical capture and keep source-cluster Raft indexes out of destination-cluster certificates.
3. **Wipe the cluster-transient zone**: In-flight-only tracking (e.g. running backup jobs) has no meaning on the restored cluster.
4. **Wipe the cluster-persistent zone**: One range delete removes source node/cluster identity, applied progress and stale Bloom blocks. The destination re-seeds its identity and rebuilds Bloom from attributes. Raft membership and removal history live in the source WAL, which is not included in the backup; the destination creates fresh WAL membership. The restored genesis boundary is written back to the persistent zone after the delete in the same batch.
5. **Clear the cache zone**: Source-cluster cache rows are not valid in the destination cluster; the restored node boots with a cold cache and re-seeds from the preserved attribute zone on first touch.

**File**: `internal/infra/attributes/prepare.go` — `PrepareForBackup()`

The audit key is a 32-byte random secret committed by Raft before the first
audit entry. Full backup is refused until it exists. A full checkpoint contains
the key; later checkpoints keep the same key and do
not change the key. Restoring A into B therefore keeps A's audit key while B
uses its own cluster ID for membership and its default backup namespace. A
later backup from B carries the same audit key under B's backup namespace.
Anyone who can read a plaintext backup can read the key and, with write access
to history, forge a new chain. Protect backup artifacts accordingly; checker
validation does not authenticate a coordinated rewrite of key and history.

### What the Backup Contains

The backup is a complete Pebble database that contains:

| Scope | Contents |
|-------|----------|
| Bucket attributes | Volumes, metadata, references, ledger projections, boundaries, and other cached attributes |
| Bucket cache | Generation cache rows and rotation metadata; cleared during restore preparation |
| Bucket per-ledger state | Reversion bitsets, prepared-query state, and mirror progress |
| Bucket history | Business logs, audit entries, and audit items |
| Bucket idempotency | Retained outcomes and their expiry index |
| Bucket settings | Ledger records, signing and audit keys, signing configuration, sink cursors/status, maintenance mode, and query checkpoints |
| Cluster retained | Last applied timestamp, ledger ID allocator, replicated cluster configuration and policy, and capability state |
| Cluster transient | Backup jobs, publication references, and drain state; cleared during cross-cluster restore |
| Cluster persistent | Source applied index, node/cluster identity, and Bloom state; cleared during cross-cluster restore except for the rewritten genesis boundary |

Bucket keys include the nine-byte bucket envelope. See the canonical
[main-store key map](../technical/architecture/subsystems/storage/storage-drivers.md#key-schema)
for physical prefixes; the Raft WAL and its membership history are separate.

This pre-RC change altered the physical Pebble layout. An older development store is rejected
at startup through its old boot anchor; take a new backup with the matching
binary before recovery. See the [key-by-key restore classification](../technical/architecture/subsystems/backup/README.md#global-key-lifetimes).


### Sequence Diagram

```mermaid
sequenceDiagram
    participant Client as ledgerctl
    participant Follower as Follower Node
    participant Leader as Raft Leader
    participant Raft
    participant Executor as Selected Executor
    participant Pebble
    participant Storage as Object Storage

    Client->>Follower: StartBackup RPC
    Follower->>Leader: Forward to leader

    Leader->>Raft: Read destination record and choose executor
    Leader->>Raft: Start backup job
    Leader-->>Client: Backup ID (Start applied index)
    Raft-->>Executor: Applied Start order
    Executor->>Raft: Read own primary SST inventory reference
    Executor->>Pebble: Checkpoint the read index, then the primary
    Executor->>Storage: List and upload missing checkpoint objects
    Executor->>Pebble: Remove temporary checkpoints
    Executor->>Storage: Write prepared manifest and result reference
    Executor-->>Leader: Result available
    Leader->>Raft: Commit publication intent
    Leader->>Storage: Conditionally replace manifest
    Leader->>Storage: Read back manifest and ETag
    Leader->>Raft: Complete job and update inventory

    Client->>Leader: GetBackupStatus RPC (optional polling)
    Leader-->>Client: Active phase or terminal result
```

---

## Restore

### Prerequisites

- A **fresh data directory** (no existing checkpoints in `checkpoints/`). Restore mode refuses to start on an existing database.
- The server must be started with the `--restore` flag. This flag is mutually exclusive with `--bootstrap` and `--join`.

### Starting the Server in Restore Mode

```bash
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./data --restore --grpc-port 8888
```

In restore mode, only a minimal subset of the application runs:

| Started | Not Started |
|---------|-------------|
| gRPC server (RestoreService + health) | WAL, Raft Node, Transport |
| HTTP server (`/health` only) | Spool, Cache, Attributes, KeyStore |
| | Admission, Controller, HealthChecker |
| | ClusterService, SnapshotService |
| | Event sinks, Signing |

**File**: `internal/bootstrap/module_restore.go` — `RestoreModule()`

### Step 1: Download

```bash
# From S3
ledgerctl restore download --s3-bucket my-bucket --s3-region us-east-1

# From Azure Blob Storage
ledgerctl restore download --driver azure --azure-account-name myaccount --azure-account-key <key> --azure-container backups
```

| Flag | Required | Description |
|------|----------|-------------|
| `--driver` | No | Storage driver: `s3` or `azure` (default: `s3`) |
| `--s3-bucket` | s3 only | S3 bucket containing the backup (required when `driver=s3`) |
| `--s3-region` | No | AWS region for S3 bucket |
| `--s3-endpoint` | No | Custom S3 endpoint (for MinIO) |
| `--s3-access-key-id` | No | Static AWS access key ID (default: use default credential chain) |
| `--s3-secret-access-key` | No | Static AWS secret access key (default: use default credential chain) |
| `--azure-account-name` | azure only | Azure storage account name (required when `driver=azure`) |
| `--azure-account-key` | No | Azure storage account key (omit to use `DefaultAzureCredential`) |
| `--azure-container` | azure only | Azure Blob Storage container name (required when `driver=azure`) |
| `--azure-endpoint` | No | Custom Azure endpoint (for Azurite) |
| `--bucket-id` | No | Namespace prefix for backup files (default: cluster-id) |
| `--rebuild-read-index` | No | Skip the index inventory and rebuild from primary history on first boot (default off) |
| `--poll-interval` | No | Interval between progress polls (default: 3s) |
| `--rpc-timeout` | No | Per-RPC timeout for Start, status poll, and Cancel (default: 30s) |

The client calls `RestoreService.StartDownloadBackup`, which returns a job ID
immediately and runs the actual transfer on a goroutine detached from the
calling RPC. The client then polls `RestoreService.GetDownloadStatus` on
`--poll-interval` until the job reaches a terminal state (SUCCEEDED, FAILED,
or CANCELED). Pressing `Ctrl+C` attempts `RestoreService.CancelDownload` using a fresh,
bounded RPC context. The server cancels the job and waits up to five seconds
for it to drain; cleanup may finish later. A failed cancel RPC, a polling
transport error, or abrupt CLI termination can leave the detached job running.
Do not treat CLI exit or a cancel acknowledgement as proof that staging cleanup
has completed; verify the job state before retrying.

The server-side job:

1. Validates state (no concurrent download, no previous download already staged).
2. Reads the manifest from the configured backend and checks the checkpoint format.
3. Resets `{dataDir}/restore-staging/` and downloads the checkpoint files in
   parallel through an `errgroup` worker pool. The pool size is set by the server flag
   `--restore-download-parallelism` (default 16, clamped to `[1, 64]`).
   Before fetching files, the server checks that each filename is local to staging
   and that the normalized names are distinct. The server creates directories
   and new files through a filesystem root opened on staging.
   Every checkpoint file must match the size recorded in the manifest and the
   sha256 embedded in its object key. A mismatch fails the job
   (`DOWNLOAD_STATE_FAILED`) with an error that names the file, and the
   staging directory is wiped.
4. Opens the primary checkpoint in staging and prepares its matching read-index
   checkpoint in a separate directory. It verifies the index cursors against the
   primary and clears the source cluster’s read certificates.
5. On success, marks the staging as ready.

If the job fails or is cancelled, the staging directory is wiped so the
operator can retry with a fresh state without restarting the server.

The transfer is detached from the initiating RPC, not from the restore-mode
application. After any configured shutdown grace period, restore shutdown
rejects new restore RPCs and cancels any active download, stops the HTTP health
server and then gRPC, joins admitted RPCs and the download job, and finally
closes the retained staging Pebble store. Explicit
`CancelDownload` keeps its client-facing behavior: it cancels only the selected
job, waits for a bounded drain, and leaves the restore-mode application running
so the operator can retry.

The join includes failed/canceled-job staging cleanup. Storage-client
initialization and local filesystem operations do not accept the download
context, so their stop hook may still be waiting when the service runner
enforces `--total-stop-timeout`. That budget includes `--grace-period` and all
Fx stop hooks. Deadline expiry returns a shutdown error and an unsuccessful
command exit without guaranteeing that every hook completed. Process exit can
therefore interrupt cleanup and leave staging files or an uncleanly closed
staging store. Cleanup runs after the Fx lifecycle. After a
termination signal it uses the remaining signal-time deadline, distinct from
the normal Fx stop budget; expiry or finalization failure exits unsuccessfully.
See [server termination](cli.md#server-termination) for startup-unwind and zero
timeout behavior. Staging-store close errors are logged under the existing close
policy and are not returned by the restore stop hook.

### Step 2: Preview

```bash
ledgerctl restore preview
```

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

Calls `RestoreService.PreviewRestore` (unary). Returns a summary of the staged data:

- Last applied index and timestamp
- Last log sequence
- Number of ledgers and their names

### Step 3: Finalize

```bash
# With confirmation prompt
ledgerctl restore finalize

# Skip confirmation
ledgerctl restore finalize --yes
```

| Flag | Required | Description |
|------|----------|-------------|
| `--yes`, `-y` | No | Skip confirmation prompt |
| `--timeout` | No | Request timeout (default: 10s) |

Calls `RestoreService.FinalizeRestore` (unary). This commits the staged backup as live data.

`FinalizeRestore` does not run Checker. A completed download verifies checkpoint
format, confined paths, file sizes, and SHA-256, and finalization requires the
source persisted config to be present at storage schema 5. A staged checkpoint
from an earlier schema is rejected before preparation or publication; its
staging bytes remain available for diagnosis. These checks do not prove audit-chain or
business consistency. The `ValidateRestore` RPC, its messages, and the CLI
command have been removed under the RC.6 wire exception. An older restore-mode
server can still require validation; complete its restore or replace it before
using this flow. The RC.5-to-RC.6 upgrade requires a full stop. RC.6 to RC.7 requires a new cluster with empty storage; see the
[storage break](upgrades.md#signing-schema-5-boundary-next-rc).
Protocol revision 40 remains unchanged by the RPC removal.

Finalization performs these steps:

1. Prepares the staged store ([Backup Preparation on Restore](#backup-preparation-on-restore): applied index preserved as the genesis boundary, source identity/Bloom/cache reset).
2. Reads back `lastAppliedIndex` and `lastAppliedTimestamp` from the prepared store.
3. Closes the staging Pebble handle, creates `{dataDir}/checkpoints/`, and removes any existing `checkpoints/0` path.
4. Hard-links staging into a temporary checkpoint directory, then renames it to `{dataDir}/checkpoints/0`.
5. Writes the **RESTORED marker** JSON file to `{dataDir}/RESTORED`. The marker is the commit point and is written only after checkpoint placement.
6. Removes primary staging. The read-index generation stays staged until first
   startup installs it. A primary staging cleanup failure is logged after success.

One finalization owns the staged generation from preparation through publication and cleanup. A concurrent call fails with `FailedPrecondition` without changing the owner's staging or checkpoint. A repeated call after success also fails because the staging handle is gone; it does not return success again. Shutdown waits for an admitted finalizer before closing restore resources.

If preparation fails, the staging handle remains open and the marker is absent; the staged bytes may already have changed if Pebble committed before reporting an error. Finalization can be retried in the same restore-mode process: the source persisted-config presence check is retained for this staging handle even if preparation removed that config before a flush failure. If publication fails after the handle closes, staging files remain but cannot be finalized again in the same server process.

If marker publication fails before its rename, finalization attempts to remove the newly placed checkpoint. If that rollback fails, remove the leftover checkpoint manually before retrying with a fresh target and a new download. If the marker rename succeeds but synchronizing its parent directory fails, finalization returns an error and retains the marker, checkpoint and read-index seed. Their crash durability is uncertain: preserve them and inspect the target before recovery. Do not delete the checkpoint described by a present marker or assume that a failed RPC left the target uncommitted.

On next startup, the server validates the `RESTORED` marker and seeds the new live store from `checkpoints/0`. After the live store and its Raft snapshot are durable, it removes the seed and synchronizes its parent directory before removing the marker. If this cleanup is interrupted, the next startup retries it, including when the Raft snapshot already exists.

After finalize, the server stays running but refuses new uploads. Restart without `--restore` to use the restored data.

### Data Flow

```
Client                       Restore Server                    Disk / Object Store
  |                               |                               |
  |--- StartDownloadBackup ------>|                               |
  |    (provider params)          |--- spawn job goroutine        |
  |<-- {jobId} -------------------|                               |
  |                               |--- parallel Download (N) ---->|
  |--- GetDownloadStatus -------->|    {dataDir}/restore-staging/ |
  |<-- {state, files, bytes} ----|                               |
  |    (poll every 3s)            |                               |
  |--- GetDownloadStatus -------->|                               |
  |<-- {SUCCEEDED} ---------------|                               |
  |                               |                               |
  |--- PreviewRestore ----------->|                               |
  |<-- summary -------------------|--- OpenReadOnly(staging) ---->|
  |                               |                               |
  |--- FinalizeRestore ---------->|                               |
  |                               |--- HardLink staging --------->|
  |                               |    -> checkpoints/0           |
  |                               |--- Write RESTORED marker ---->|
  |                               |--- Remove staging ----------->|
  |<-- response ------------------|                               |

   On Ctrl+C while polling:
  |--- CancelDownload ----------->|                               |
  |                               |--- cancel job ctx             |
  |                               |--- wait up to 5s for drain    |
  |<-- ack -----------------------|                               |
  |                               |--- cleanup may finish later   |
```

---

## Offline Bootstrap

An alternative to the 3-step gRPC restore flow. The `store bootstrap` command builds a ready-to-use data directory by downloading backup files directly from S3 or Azure Blob Storage — no server required.

### CLI Command

```bash
ledgerctl store bootstrap --driver s3 --s3-bucket my-bucket --s3-region us-east-1 --data-dir ./fresh-data [--yes]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--driver` | `s3` | Storage driver: `s3` or `azure` |
| `--s3-bucket` | | S3 bucket containing the backup (required when `driver=s3`) |
| `--s3-region` | | AWS region for S3 bucket |
| `--s3-endpoint` | | Custom S3 endpoint (for MinIO) |
| `--s3-access-key-id` | | Static AWS access key ID (default: use default credential chain) |
| `--s3-secret-access-key` | | Static AWS secret access key (default: use default credential chain) |
| `--azure-account-name` | | Azure storage account name (required when `driver=azure`) |
| `--azure-account-key` | | Azure storage account key (omit to use `DefaultAzureCredential`) |
| `--azure-container` | | Azure Blob Storage container name (required when `driver=azure`) |
| `--azure-endpoint` | | Custom Azure endpoint (for Azurite) |
| `--bucket-id` | `default` | Source namespace prefix for backup files; set it explicitly when the backup used another cluster ID |
| `--data-dir` | | Target data directory (required, must be fresh) |
| `--rebuild-read-index` | `false` | Ignore the index inventory and rebuild from primary history on startup |
| `--max-manifest-bytes` | | Manifest byte limit (default 32 MiB). Increase only for a trusted oversized backup. |
| `-y, --yes` | `false` | Skip confirmation prompt |

### How It Works

1. **Fresh directory guard**: Rejects a `RESTORED` marker, live database or incompatible checkpoint layout. A lone unmarked `checkpoints/0` from interrupted finalization is reclaimed before downloading.
2. **Download**: Reads the versioned manifest from the configured backend, creates or opens the selected data directory, then inspects `restore-staging/` with rooted `Lstat`. An existing symlink (even to a target inside the data directory) or non-directory is rejected. Any old real staging directory is removed through the data-directory root before a fresh directory is created and opened. Downloads checkpoint files sequentially through a filesystem root opened on staging. Each manifest filename is converted from slash-separated form and must be lexically local before parent creation, object lookup or file creation for that entry. Rooted parent and file creation reject symlink escapes. Each checkpoint file is verified against its manifest size and the sha256 in its object key; a mismatch aborts bootstrap and names the file. An unversioned manifest or a manifest without checkpoint files is rejected before staging.
3. **Preview**: Opens the staging as a read-only Pebble database, requires a readable source persisted config, reads metadata (last applied index, timestamp, ledger list), and displays a summary table. This structural check does not verify audit or business integrity.
4. **Confirm**: Unless `--yes` is set, prompts for user confirmation.
5. **Prepare**: Stages and verifies the read-index checkpoint, then clears source cluster identity, backup jobs and cache; drops persisted Bloom blocks; and writes the checkpoint's applied index back as the destination genesis boundary (the restored genesis' WAL-snapshot index). Retained cluster governance state and bucket attributes remain intact. The destination initializes fresh membership in its own WAL on normal startup.
6. **Finalize**: After closing the prepared store and rereading its metadata, hard-links staging into a temporary checkpoint directory and renames it to `{data-dir}/checkpoints/0`. Only then writes the atomic `RESTORED` commit marker. A marker failure before rename attempts to remove the placed checkpoint; remove it manually if rollback fails. A directory-sync failure after marker rename returns an error and retains the marker, checkpoint and read-index seed, with uncertain crash durability. Preserve all three and inspect the target before recovery.
7. **Cleanup**: Removes the staging directory. A cleanup error is reported as a warning after the restore has committed.

Use the target directory exclusively while this offline command runs. Every
attempt discards prior staging before downloading checkpoint files, including
after an incomplete attempt. This prevents stale files from a prior attempt
from mixing with the current checkpoint. Reset failure aborts before publication;
old staging may be partly removed or absent. A download failure can leave
partially downloaded staging. EOF at confirmation leaves
a fully downloaded but unprepared checkpoint. A preparation failure may leave
partially prepared staging. None of these states is activated; the next
invocation resets staging again. An explicit negative
confirmation instead attempts to remove staging. The existing freshness and
`RESTORED` marker guards still apply: retries do not repair an already finalized
restore.

The download roots close before preview, confirmation
and finalization. Download rejection is per entry: earlier files and partial
bytes can remain after an error, with no immediate cleanup. A failed download
reaches none of the later steps. Size/hash verification detects object corruption;
it does not authenticate manifest filenames or replace destination confinement.

Bootstrap does not run Checker. After normal startup, an operator can run
`ledgerctl store check` before opening client traffic; see
[post-restore checking](#post-restore-checking).

### When to Use

- **Scripted disaster recovery**: No need to start a server in `--restore` mode.
- **CI/CD pipelines**: Single command, non-interactive with `--yes`.

For the gRPC-based flow with S3 download, see the [Restore](#restore) section above.

### Example

```bash
# ── On a fresh machine ──

# 1. Bootstrap from S3 backup
ledgerctl store bootstrap --driver s3 --s3-bucket my-bucket --s3-region us-east-1 --data-dir ./fresh-data --yes

# Or from Azure Blob Storage
ledgerctl store bootstrap --driver azure --azure-account-name myaccount --azure-account-key <key> --azure-container backups --data-dir ./fresh-data --yes

# 2. Start the server normally
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./fresh-data --bootstrap --wal-dir ./fresh-wal --grpc-port 9999
```

**File**: `cmd/ledgerctl/store/bootstrap.go`

---

### Read availability after restore

The first restored node starts indexing from the read index's saved cursors.
It folds the history between those cursors and the primary checkpoint, then
certifies destination-cluster progress. If the extension is absent or declares an
unsupported nonzero version, the node rebuilds from the beginning of primary
history. A present extension must specify a nonzero version.
A file hash mismatch in a supported index format stops restore. A matching
hash cannot detect a logically incorrect row already present at capture.

Start the first node with a fresh `--read-index-dir` (default
`<data-dir>/read-indexes`). The effective `readindex` child must be disjoint
from the primary, staging, Raft WAL and Pebble WAL failover directories,
including symlink targets. Existing ancestors need traversal permission. The
server needs permission to create entries and sync the directories it changes.
On Unix, restore creates missing path components with owner-only access.
Pre-create them with the desired permissions if a group needs traversal.

Even with a separate index volume, reserve space on the primary data volume
for **both** the primary checkpoint and the full staged index, plus Pebble
preparation overhead. Reserve another full index on the destination volume.
The two copies coexist until startup publishes the new index and removes
staging. An interrupted copy can retain partial files on the destination.

Windows builds flush file contents but cannot sync directory entries through
read-only directory handles. After a power loss, directory renames and marker
publication lack the directory durability guarantee available on Unix. Use
a system with directory fsync when that guarantee is required.

The first boot may need time to copy and sync the seed before opening storage.
Use a startup probe
that allows for the expected copy time. An unrelated existing read store is
refused. Replicas that join through Raft build their own read indexes. The usage
database and historical query-checkpoint directories are excluded.

Measure backup duration, bytes transferred, and time to the first successful
indexed read on representative hardware. A lagging read index increases replay
after restore. Capturing and transferring the read index adds backup I/O.

### Recover without the read index

If a supported index is damaged or an index object is missing, the default
download fails. Retry `ledgerctl restore download` or `ledgerctl store bootstrap`
with `--rebuild-read-index`. Use a matching restore server for gRPC. This option
skips the index inventory entirely. It does not relax manifest size, primary
file verification, source schema or Raft boundary checks. It does not modify
the backup. The destination folds all primary history from the beginning,
which can delay indexed reads substantially.

If installing or opening the restored index fails **after** finalization, reuse
the finalized primary instead of downloading it again. Only use this procedure
before the node bootstraps Raft.

1. Stop the server and keep its original data and WAL directories together.
2. Run `ledgerctl store rebuild-read-index --data-dir ./data --wal-dir ./wal`
   with those directories. The command requires a matching `RESTORED` marker
   and checkpoint, no live primary and no initialized Raft state.
3. Restart with the same data and WAL directories and a fresh writable
   `--read-index-dir`. The command leaves the previous index volume untouched.

If the command fails, keep the primary, WAL and marker intact. Resolve the
reported problem before retrying. Do not remove Raft state to force a rebuild.

## Post-Restore Bootstrap

After finalize (either via `restore finalize` or `store bootstrap`), restart the server in normal mode:

```bash
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./data --bootstrap --wal-dir ./wal --grpc-port 8888
```

Before opening either database, startup validates the configured read-index
location and installs the generation from `RESTORED`. A schema-5 marker can omit
the generation. In that case startup stages an empty index for a cold rebuild.
Startup rejects markers without the required storage schema. The node then
handles the marker in
`NewNode()`:

1. WAL is empty (first start) AND `RESTORED` marker exists:
   - Calls `Recovery.RecoverState()` to recover in-memory FSM counters from Pebble:
     - `nextLedgerID` from the persisted next-ID allocator
     - `nextSequenceID` from the last log sequence
     - `lastAuditHash` and `nextAuditSequenceID` from the last audit entry
   - Creates a WAL snapshot at `marker.LastAppliedIndex` with `ConfState{Voters: [nodeID]}` (single-node bootstrap); a marker carrying 0 is refused — the snapshot must sit above the log start so joiners are forced through checkpoint sync
   - Removes the restore seed and then the RESTORED marker
   - Continues with normal Raft startup

2. WAL is empty AND no marker: falls through to normal bootstrap/join logic.

This ensures the Raft index is properly aligned with the restored data.

### Post-Restore Checking

If the recovery procedure requires a business integrity check, keep client
traffic blocked and [temporarily enable the experimental store checker](correctness.md#enable-the-experimental-store-checker)
on the restored node. After normal startup, run the check through the
operator-accessible gRPC port.

```bash
set -o pipefail
ledgerctl --server localhost:9999 store check --timeout 30m --json |
  jq -e '.valid == true and .errorCount == 0'
```

Require both a successful command and `valid: true` before opening client
traffic. The plain command exits non-zero on integrity findings. With JSON or
YAML output, integrity findings set `valid: false` even when the command exits
successfully.
The checker verifies its documented audit-bound projections, not every
technical dataset. Large checks can exhaust memory or exceed the timeout;
allocate resources accordingly. A failed or interrupted check does not undo a
completed restore. Keep traffic blocked and investigate before opening it.

### RESTORED Marker

The `RESTORED` file is a JSON file written to the data directory during `FinalizeRestore`:

```json
{
  "lastAppliedIndex": 8500,
  "lastAppliedTimestamp": 1700000000000000,
  "storageSchemaVersion": 5,
  "readIndexGeneration": "10f5c74a-bf6f-4e3f-be15-21b87366a999"
}
```

- `lastAppliedIndex`: The Raft index the restored genesis occupies in the new log — the checkpoint's applied index preserved by backup preparation (1 for a genesis checkpoint, never 0). The restored bootstrap creates its WAL snapshot at this index. It labels the restored checkpoint in the destination log.
- `lastAppliedTimestamp`: The HLC timestamp (microseconds) of the last applied entry.
- `storageSchemaVersion`: The source storage schema verified before preparation. RC.7 requires schema 5.
- `readIndexGeneration`: The prepared read-index generation, including an empty
  seed for a cold rebuild. Earlier schema-5 markers can omit this field.

**File**: `internal/infra/node/restored_marker.go`

---

## Safety Guarantees

| Guarantee | Mechanism |
|-----------|-----------|
| **Consistent snapshot** | Backup checkpoint is created as a direct Pebble checkpoint. Boundaries are always up-to-date in Pebble (written on every commit), so the checkpoint is consistent without Raft consensus or FSM gating. |
| **Content deduplication** | Every checkpoint file is hashed; identical content is reused. Filesystem backup prunes unreferenced checkpoint objects after publication; S3 and Azure keep them pending a retention design. |
| **Self-contained on restore** | During restore finalize, the applied index is preserved as the genesis boundary and the cluster-persistent identity and Bloom state are reset; the bucket attribute zone is preserved byte-for-byte. The new log's index space starts at the boundary; nothing depends on the original cluster's later Raft indices. |
| **Checkpoint transfer integrity** | Manifest paths are confined to staging; each downloaded file must match its declared size and content-addressed SHA-256. These checks do not authenticate a coordinated rewrite of manifest and objects or verify business state. |
| **Fresh directory required** | Restore mode refuses to start if existing checkpoints are found in `checkpoints/`, preventing accidental overwrites. |
| **Atomic finalize** | Checkpoint placement uses `HardLink()` (temp directory + atomic `os.Rename`) for crash safety. |
| **Idempotent marker** | Normal startup consumes the seed and marker after establishing the durable Raft boundary. Interrupted cleanup resumes at the next boot. |
| **No data loss** | The original cluster is unaffected by the restore operation. Backup is a read-only operation on the source cluster. |

---

## Complete Example

```bash
# ── On the running cluster ──

# 1. Create a backup to S3 and wait for its publication
ledgerctl store backup --driver s3 --s3-bucket my-bucket --s3-region us-east-1 --sync

# ── On a fresh server ──

# 2a. OPTION A: Offline bootstrap (no server needed, downloads from S3)
ledgerctl store bootstrap --s3-bucket my-bucket --s3-region us-east-1 --data-dir ./fresh-data --yes
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./fresh-data --bootstrap --wal-dir ./fresh-wal --grpc-port 9999

# 2b. OPTION B: Online restore (3-step gRPC flow, downloads from S3)
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./fresh-data --restore --grpc-port 9999
ledgerctl --server localhost:9999 restore download --s3-bucket my-bucket --s3-region us-east-1
ledgerctl --server localhost:9999 restore finalize --yes
# Stop restore server, then restart normally:
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./fresh-data --bootstrap --wal-dir ./fresh-wal --grpc-port 9999
```

---

## Files

| File | Description |
|------|-------------|
| **Backup** | |
| `cmd/ledgerctl/store/backup.go` | `store backup` CLI command |
| `internal/adapter/grpc/server_cluster.go` | `ClusterService.Backup` gRPC implementation |
| `internal/infra/backup/manager.go` | `RunBackup()` — diff, upload, manifest |
| `internal/infra/backup/s3.go` | S3 storage driver |
| `internal/infra/backup/storage.go` | Storage interface and driver factory |
| `internal/infra/attributes/prepare.go` | `PrepareForBackup()` — source cluster-local zone and cache reset during restore |
| **Restore (gRPC)** | |
| `misc/proto/restore.proto` | RestoreService proto definition |
| `internal/proto/restorepb/` | Generated proto code |
| `internal/adapter/grpc/server_restore.go` | RestoreService gRPC implementation |
| `internal/bootstrap/module_restore.go` | Minimal fx module for restore mode |
| `internal/pkg/tarutil/extract.go` | Shared tar extraction utility |
| `internal/storage/dal/store_readonly.go` | Read-only Pebble store opener |
| **Offline Bootstrap** | |
| `cmd/ledgerctl/store/bootstrap.go` | `store bootstrap` CLI command (offline) |
| **Post-Restore Bootstrap** | |
| `internal/infra/node/restored_marker.go` | RESTORED marker read/write/remove |
| `internal/infra/state/recovery.go` | `Recovery.RecoverState()` — FSM state recovery from Pebble |
| **Integrity Checker** | |
| `internal/application/check/checker.go` | Hash chain, volumes, metadata verification |
