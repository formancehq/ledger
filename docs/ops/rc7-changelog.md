# Ledger v3.0.0-rc.7 changelog

## Backup and restore compatibility

- RC.7 backup writes checkpoint manifests with `formatVersion: 1`. Restore
  rejects earlier unversioned checkpoint manifests and manifests with legacy
  exports or policy sidecars.
- RC.7 removes the legacy incremental Raft backup order and cannot replay
  histories containing it. The [RC.7 backup cutover](upgrades.md#rc7-backup-cutover)
  starts on fresh data and Raft WAL volumes. RC.6 business data, audit history,
  and cluster state stay on the retained source volumes.
- The operator requires a fresh PVC-backed Cluster when no StatefulSet or
  matching Pod can establish the image of a hostPath workload.
- Existing clients can still call `IncrementalBackup` and decode its response.
  It creates a complete checkpoint and can reuse immutable SSTs already present
  at the destination. Backup affinity and sealed credentials are available
  immediately on fresh RC.7 cluster state; no backup capability activates.
- The gRPC protocol revision stays at 40.
