# Checkpoint Restore Parity

## Invariant

A backup captures a flushed Pebble checkpoint. Every committed effect visible at
the capture point and intended to survive cross-cluster restore must be present
in that checkpoint. A later backup captures a new complete checkpoint; restore
does not replay history between two checkpoints.

For an ephemeral account whose last live volume drains after the first
checkpoint, the second checkpoint contains the deletion of its current volume,
metadata, and incarnation rows. Historical transactions remain. Restore takes
those rows directly from the second checkpoint; Checker independently verifies
the purge from audited postings, and a later funding write opens a new
incarnation with a later birth sequence.

```text
live(at capture) == restore(checkpoint(at capture))
```

Compare logical business state, not byte-for-byte Pebble files. Cross-cluster
restore intentionally removes cluster-local identity and caches and re-seeds the
destination genesis. The audit chain, business projections, log, audit items,
and last applied HLC are captured together in one Pebble
checkpoint. Regression tests must validate the restored business state with the checker;
production gRPC finalization does not run it automatically.

A confirmed write before the backup capture point is included. Writes concurrent
with checkpoint creation may fall on either side of the capture point and appear
no later than the next successful backup. The backup path flushes memtables before
calling Pebble `Checkpoint(...WithFlushedWAL())`, and uploads every checkpoint
file, including a Pebble WAL file if present. Raft WAL files are outside the
backup.

## Publication and restore

The backup enumerates and hashes every checkpoint file, uploads objects absent
from the content-addressed destination, then publishes one `formatVersion: 2`
manifest with the new checkpoint and sequence metadata. Object-store
publication uses a Raft intent and a conditional manifest write; it does not
prune unreferenced objects. Filesystem backup prunes checkpoint objects after
publication. The manifest write is the publication boundary: an incomplete
upload must leave the prior manifest restorable.

Both gRPC restore and offline bootstrap require version-2 checkpoint manifests.
They reject earlier manifests, including those with export segments or a
separate cluster-policy override. RC.7 also refuses earlier WAL and data
volumes. Operators must retain the matching older binary and its volumes to
read an old artifact; RC.7 cannot reconstruct its post-checkpoint delta.

`PrepareForBackup` discards source cluster-local state after the download and
before activation. The audit secret remains with the chain. Source Raft applied
indexes in business records remain provenance, not destination Raft certificates.
The destination genesis and index builders must use the restored checkpoint
boundary as specified in their own subsystem contracts. The complete primary
checkpoint includes each audit record and the log range lookup row that
addresses it when the proposal produces logs. Per-sink delivery cursors cover audit sequences and survive with
their replicated sink configuration. They commit atomically in the source primary
store. After restoring a second checkpoint, resolve its post-mutation logs
through the restored range reference, including sequences before the key
at its upper bound. Compare them with the embedded payloads.

## Required regression evidence

For any persisted, audited, or deletion-cascade change with restore impact:

1. Create a checkpoint, perform a meaningful committed mutation, then create a
   second checkpoint at the same destination.
2. Restore **the second checkpoint** through the production restore service or
   offline bootstrap. Do not take a third checkpoint that could mask a missing
   second capture.
3. Compare exact business values and relevant future admission behavior with
   the source, not only row counts or successful checker completion.
4. Run `CheckStore` on the restored store.
5. Where object reuse matters, compare manifest object keys for unchanged
   checkpoint files. Do not require a no-write backup to upload zero files:
   starting the backup itself persists backup-job state.

Test both S3 and Azure publication where provider behavior matters. Operator
E2E must exercise a second checkpoint and verify a post-first-checkpoint
sentinel after restore. Each Antithesis restore cycle captures a quiesced
committed state in a complete checkpoint and verifies it after restore.

## Code and test map

| Concern | Location |
|---|---|
| Backup memtable flush and checkpoint creation | `internal/infra/backup/manager.go`, `internal/storage/dal/store.go` |
| Object upload and manifest publication | `internal/infra/backup/manager.go`, `manifest.go` |
| gRPC restore download | `internal/adapter/grpc/server_restore_download.go` |
| Offline bootstrap | `cmd/ledgerctl/store/bootstrap.go` |
| Live persisted mutations | `internal/domain/processing/`, `internal/infra/state/` |
| Integrity oracle | `internal/application/check/` |
| Cross-lifecycle restore tests | `tests/e2e/cluster/restore*_test.go` |
| Model-driven restore cycles | `tests/antithesis/run_model_test.sh --restore` |

Also read [Audit-Bound vs Technical State](../../audit-vs-technical-state.md)
before deciding whether a value is authoritative, checker-verified, or
deliberately excluded from cross-cluster restore.

## Operational cluster policy

Native policy is stored in Pebble and captured in the same flushed checkpoint as
the rest of the primary store. A policy update after one backup requires a second
checkpoint before it can be restored. The old manifest-level `clusterPolicy`
override is rejected by current restore paths; no separate policy-only backup
publication exists. The manifest and object-store access controls protect this
operational state; it is not authenticated by the business audit chain.
