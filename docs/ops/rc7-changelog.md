# Ledger v3.0.0-rc.7 changelog

## Account incarnations and storage schema 4

- RC.7 requires a fresh cluster. Previous RC data directories and backups
  cannot initialize or restore RC.7. Existing client requests to the fresh
  cluster see only data written there after cutover. See the [operator cutover
  procedure and rollback boundary](upgrades.md#rc7-backup-cutover).
- Account responses expose insertion and update dates from the current account
  incarnation. This change adds response fields. Existing gRPC clients can
  still call the account RPCs and decode their responses.
- The service gRPC protocol revision stays at 40 for this change.
- Ephemeral accounts close when their balances reach zero across all assets
  and colors. Their current volumes, metadata, incarnation, and indexed account
  membership are removed together; transaction and audit history remain.
  Funding the same address later opens a fresh incarnation. Adding a matching
  EPHEMERAL type or removing a more-specific type closes existing zero-balance
  accounts that become EPHEMERAL. A type change that exceeds the configured
  execution-plan entry limit is rejected atomically.
- `GetAccount` now returns 404 for an EPHEMERAL address without a current
  incarnation, including after purge. Normal zero-balance accounts retain
  their prior point-read behavior. This is a breaking response-status change;
  the RC.7 service protocol revision remains 40.

## Backup and restore compatibility

- RC.7 backup writes checkpoint manifests with `formatVersion: 1`. Restore
  rejects earlier unversioned checkpoint manifests and manifests with legacy
  exports or policy sidecars.
- RC.7 removes the legacy incremental Raft backup order and cannot replay
  histories containing it. The [RC.7 backup cutover](upgrades.md#rc7-backup-cutover)
  starts on fresh data and Raft WAL volumes. RC.6 business data, audit history,
  and cluster state stay on the retained source volumes.
- Fresh RC.7 volumes use storage schema 4. Startup refuses schema 2 and 3
  volumes, including an RC.6 Pod restarted with an unchanged mutable image tag.
- The operator requires a fresh PVC-backed Cluster when no StatefulSet or
  matching Pod can establish the image of a hostPath workload.
- The operator rejects unverifiable image tags such as `latest` when an
  RC.1–RC.6 StatefulSet or orphaned PVC could otherwise be opened by an RC.7
  binary. For hostPath storage without workload objects, use fresh directories.
- Existing clients can still call `IncrementalBackup` and decode its response.
  It creates a complete checkpoint and can reuse immutable SSTs already present
  at the destination. Backup affinity and sealed credentials are available
  immediately on fresh RC.7 cluster state; no backup capability activates.
- `ledgerctl store backup` now acknowledges a committed Start and exits with
  the backup ID. Use `ledgerctl backup status <id>` to inspect the job or
  `ledgerctl store backup --sync` to wait for completion. Automation that
  previously treated command success as a completed backup must add `--sync`
  or poll status. The operator's BackupRun Jobs use `--sync`.
- The gRPC protocol revision stays at 40.
