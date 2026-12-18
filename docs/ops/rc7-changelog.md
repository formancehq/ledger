# Ledger v3.0.0-rc.7 changelog

## Account incarnations and storage schema 4

- RC.7 requires a fresh cluster. Previous RC data directories and backups
  cannot initialize or restore RC.7. Existing client requests to the fresh
  cluster see only data written there after cutover. See the [operator cutover
  procedure and rollback boundary](upgrades.md#rc7-operator-cutover-procedure).
- Account responses expose insertion and update dates from the current account
  incarnation. This change adds response fields. Existing gRPC clients can
  still call the account RPCs and decode their responses.
- The service gRPC protocol revision stays at 40 for this change.
- Ephemeral accounts close when their balances reach zero across all assets
  and colors. Their current volumes, metadata, incarnation, and indexed account
  membership are removed together; transaction and audit history remain.
  Funding the same address later opens a fresh incarnation. Adding a matching
  EPHEMERAL type or removing a more-specific type does not scan or immediately
  convert older accounts. Later writes use the final account-type chart and
  can convert an existing NORMAL incarnation to EPHEMERAL, closing it at zero
  live cells. Newly opened incarnations use the same final chart.
- `GetAccount` now returns 404 for an EPHEMERAL address without a current
  incarnation, including after purge. Normal zero-balance accounts retain
  their prior point-read behavior. This is a breaking response-status change;
  the RC.7 service protocol revision remains 40.

## Backup and restore compatibility

- RC.7 backup writes checkpoint manifests with `formatVersion: 2`. Restore
  rejects earlier manifests and manifests with legacy exports or policy sidecars.
- RC.7 removes the legacy incremental Raft backup order and cannot replay
  histories containing it. The [RC.7 backup cutover](upgrades.md#rc7-incompatible-epoch-exception)
  starts on fresh data and Raft WAL volumes. RC.6 business data, audit history,
  and cluster state stay on the retained source volumes. RC.7 uses consecutive
  field numbers for internal backup jobs and Raft completion orders. Use fresh
  volumes when replacing an earlier RC.7 development build with this layout.
- Fresh RC.7 volumes use storage schema 4. Startup refuses schema 2 and 3
  volumes, including an RC.6 Pod restarted with an unchanged mutable image tag.
- The operator requires a fresh PVC-backed Cluster when no StatefulSet or
  matching Pod can establish the image of a hostPath workload.
- The operator rejects unverifiable image tags such as `latest` when an
  RC.1–RC.6 StatefulSet or orphaned PVC could otherwise be opened by an RC.7
  binary. For hostPath storage without workload objects, use fresh directories.
- RC.7 removes the `ClusterService.IncrementalBackup` RPC and its request
  and response types. Older clients receive `Unimplemented`. Switch to
  `Backup`, or use `StartBackup` and poll `GetBackupStatus`. In scripts,
  replace `ledgerctl store incremental-backup` and its `ibk` alias with
  `ledgerctl store backup --sync` to wait for completion.
- Backup status and history omit `kind` and `segmentsUploaded`. Clients built
  against the earlier RC.7 development schema must regenerate their bindings.
  Each backup publishes
  a complete checkpoint and reuses content-addressed objects already present.
- `ledgerctl store backup` now acknowledges a committed Start and exits with
  the backup ID. Use `ledgerctl backup status <id>` to inspect the job or
  `ledgerctl store backup --sync` to wait for completion. Automation that
  previously treated command success as a completed backup must add `--sync`
  or poll status. The operator's BackupRun Jobs use `--sync`.
- The gRPC protocol revision stays at 40.

## Store check RPC availability

- `BucketService.CheckStore` returns `FailedPrecondition` by default. Enable
  the [experimental store checker](correctness.md#enable-the-experimental-store-checker)
  on the target node before running `ledgerctl store check` or calling the
  RPC directly. For an Operator-managed Cluster, set
  `spec.experimental.storeCheck: true`. The `OPS_READ` policy and gRPC protocol
  revision 40 remain in effect.

## Application Bloom filter opt-in

- The Operator applies sizing from `spec.bloom` when `spec.experimental.bloom`
  is `true`. Increase `spec.clusterPolicyRevision` when changing the opt-in or
  sizing on an existing Cluster. See the [Bloom sizing procedure](deployment-profiles.md#enable-application-bloom-filters-only-with-a-cardinality-plan).

## Cluster API

- `GetClusterState` now reports the leader's own `Nodes[].serviceAddress` as
  its peer service address (`--grpc-peer-port`), like every other row.
  Earlier RCs reported the public gRPC port for the leader's own row only.
  Clients that read this field to reach the public API must derive the
  public address from their own configuration.

## Protobuf schema

- RC.7 removes the unused script content hash and the idempotency hash version
  marker. Regenerated bindings omit `Script.content_hash`. Older protobuf
  bindings decode a missing content hash as empty. The RC.7 client cutover
  requirements still apply.
- RC.7 removes reservation metadata from its production protobuf descriptors
  and compacts `IdempotencyKeyValue` and `ErrorReason`. Idempotency tags for
  creation time, failure, log count, and expiration are now 3–6. Start with
  fresh volumes when switching from a build with the previous layout, and
  restore only from backups written with the new layout.
- `ErrorReason` values 61–71 move down by one, and values 73–75 move down by
  two. The names stay the same. Older bindings can interpret affected binary
  enum values as different reasons. Regenerate gRPC bindings for RC.7 and
  update any client code that uses numeric reason values.

## Apply readiness

- Query checkpoint creation now admits requests while a replica's audit
  projection is unavailable. A fresh Apply whose batch commits but whose
  checkpoint cannot be served reports `CHECKPOINT_COMMITTED_NOT_READY`.
  [Query checkpoint readiness and keyed replay](../technical/architecture/subsystems/read-path/query-checkpoints.md#readiness-and-error-contract)
  describe the response behavior.
