# Ledger v3.0.0-rc.7 changelog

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

## Request validation

Generated protobuf validation tightens the HTTP and gRPC request contracts.

- Some gRPC reads with missing inputs now fail with a validation error. Clients
  that sent an empty ledger, script name, query name, account address, or index
  ID to probe for a resource may receive an error instead of not-found or an
  empty result. A zero leadership transferee ID returns `InvalidArgument`.
  The affected methods are listed in the [gRPC API guide](../technical/architecture/subsystems/api/grpc-api.md).
- New writes with malformed explicit postings, invalid connector URL forms,
  or other invalid order fields can fail at admission, before consensus.
  Clients still receive a validation error. When admission replaces an FSM
  refusal, there is no audit entry for the rejected request. See the
  [admission validation rules](../technical/architecture/subsystems/admission/validation.md)
  for the affected inputs and error codes.

Existing clients can still call the same RPCs and decode their responses.
The gRPC protocol revision remains 40. These checks apply to new requests.
The validation runs on new input before Raft and does not change replay.
