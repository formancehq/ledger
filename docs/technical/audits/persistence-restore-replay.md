# Persistence, checkpoint restore, and replay evidence contract

The destination-alias regression in
`internal/application/backup/destination_test.go` pauses a real checkpoint
runner after manifest publication and races a second endpoint spelling against
it. Verify the referenced objects and their hashes, not just successful jobs.
Destination reservation and inherited-job exclusion belong to
`concurrency-lifecycle-shutdown`. From the RC.7 fresh-storage cutover, every
Start also checks active destinations during FSM apply. The test
`TestApplyEntries_BackupRejectsEquivalentDestinations` verifies that the FSM
rejects a case-equivalent Start and accepts an independent destination.
Active and history rows retain their job keys. Publication records use the
physical destination identity. Run `TestRunBackup_EndpointAliasesSharePublicationVersion`
to verify that successive checkpoints using spellings A, B and A advance the
ETag, retain restorable bytes and recover one current publication record for
both spellings. A fenced failure updates that same record.

This is the companion to
[`persistence-restore-replay.json`](./persistence-restore-replay.json).
The audit covers primary-store durability, backup publication, cross-cluster
checkpoint restore, and committed-history replay. It does not turn an audit run
into permission to modify code, tickets, or GitHub state.

Use the second complete checkpoint after a meaningful mutation to confirm
that audit records retain their new volume counts and the authenticated
effects digest and that each log retains its own row. Read every log of a
multi-log proposal by its global sequence key and compare its date and
payload with the source. Verify the effects digest on the destination. Run the checker
before admitting new work into the restored history.
Verify that controller-stamped index creations before and after the first
checkpoint retain their controller IDs in both the registry and audited
creation orders after restoring the second checkpoint.

For recovery, give the final log an explicit sequence below its key. Verify
that recovery rejects the row before swapping the FSM state or deriving a
next sequence that would reuse the committed key.

### Local checkpoint lifecycle

Raft maintenance advances the Raft snapshot without creating a numbered
Pebble checkpoint. Reopen healthy local state from `live/` and the retained
WALs. Follower installation
publishes and synchronizes the replacement `live/` before discarding the
rollback copy. It releases its temporary transfer directory when the attempt
returns. Install two successive donor images and verify each transfer is
released, no numbered checkpoint is allocated, and the live store exposes
each image. On fetch failure, verify transfer cleanup without installation.

After a finalized backup restore, verify startup durably initializes the Raft
snapshot before deleting `checkpoints/0` and consumes `RESTORED` last. Restart
with the snapshot already published and with the seed respectively present and
absent. Both restarts must clear the marker and preserve the restored live data.

## Main-store ownership

The bucket envelope bounds one physical key range. Verify that a range deletion
in an isolated fixture leaves another bucket and the cluster's configuration,
applied index and backup state intact. This is a key-layout check. Prove
checkpoint restore parity separately through the production restore path.

## Evidence boundary

A successful backup captures a flushed Pebble checkpoint. The manifest points to
content-addressed objects for **all** files of that checkpoint, including Pebble
WAL files if present. The manifest is published after required uploads and
before stale-object pruning. A failed upload or manifest write must leave the
previous published backup restorable. A failed prune may leave harmless orphans.

For restore parity, take a first checkpoint, commit a distinctive transaction
or other persisted mutation, then take a second checkpoint. Restore the second
checkpoint through a production entry point, compare exact business values,
audit and boundary metadata, and run `CheckStore`. A third checkpoint before
restore invalidates this evidence. A no-op repeated backup need not upload zero
files because backup admission itself changes persisted job state; object reuse
should be assessed through stable content hashes and manifest references.

`AccountMetadataUpdated` is a committed business effect even when its Numscript
execution creates no transaction. After a first checkpoint, apply a metadata-only
script and take a second checkpoint. Restore that checkpoint and compare account
metadata and transaction sets directly: the metadata must change without an
invented transaction, reference, or next-ID advance. Run `CheckStore` and a
subsequent admitted scripted operation. `TestBackup_NumscriptRestoreParity`
exercises this composition.

RC.7 backup manifests require `formatVersion: 2`. Both gRPC restore and
offline bootstrap reject older manifests, including those with exports or a
separate cluster-policy override. A new backup also refuses to overwrite an
older destination manifest. Staging reset, path containment, file
size/hash validation, source persisted-config presence, and failure residue
remain part of the restore contract. Neither entry point runs Checker before
activation. Operators may run `CheckStore` after normal startup and before
opening client traffic by explicitly enabling the checker on the restored
node. Audit parity evidence uses a successful, finding-free `CheckStore` run
as an independent oracle after activation. RC.7 starts with fresh Raft
and data volumes and does not apply earlier RC incremental backup orders or
recover their post-checkpoint deltas. Earlier artifacts require the matching
older binary and volumes. Old export objects remain untouched by RC.7 backup
pruning.
The audit must still prove current checkpoint restore parity and that both
entry points fail closed on the unsupported manifest.

In the RC.7 epoch, the checkpoint must carry the
revisioned flat technical fields in `ClusterPolicy` and the derived `PersistedClusterState` row
together. Recovery checks equality before swapping FSM state. Restore a second
checkpoint taken after a policy revision that changes technical settings, then
compare the policy, derived row, cache threshold and Bloom shape on the target.
Also commit a capability activation before a later policy revision, take a
second checkpoint, and compare the restored independent CapabilityState row
with the source. A policy update must neither erase nor recreate activations.

## State classification

Business and audit state that survives cross-cluster restore must reside in the
checkpoint at its capture point. Cluster-local identity and caches may be
discarded by `PrepareForBackup` and re-seeded at the destination. The audit
secret remains with the chain. Source Raft applied indexes in persisted records
are provenance, not certificates in the new cluster. The checker independently
verifies primary-store projections, subject to documented exemptions.

A change to an audited order, persistence path, projection, or deletion cascade
must show which persisted values it writes and how a second checkpoint carries
them. Compare source and restored values after non-empty post-first-checkpoint
work, including later update/delete/recreate paths as relevant. Check future
admission or query behavior when a wrong restored value could remain latent.

### Signing-key format and recovery

Every signing key uses the `SubBucketSigningKey` row, which frames the algorithm,
complete public key and parent key ID. The audit must compare all three fields,
including the full key bytes. Current admission accepts only Ed25519; a test
may apply a synthetic nonzero-algorithm order through the FSM to exercise the
future persisted format without making that algorithm available to clients.

For restore evidence, register a framed key and take a first checkpoint.
Commit a revocation and replacement with distinct key bytes, then publish a
second checkpoint to the same destination. Restore the second checkpoint through
a production entry point. Compare the source and restored key IDs, algorithms,
complete public-key bytes, and parent IDs. Run `CheckStore` separately on the
restored store to corroborate the audit history; it is not a restore activation
gate. Replay the committed registration and revocation orders and compare the
resulting key state and audit evidence with uninterrupted execution. Test that
unsupported algorithms remain unavailable for new admission.

Committed-history replay binds the algorithm number in every signed audit
entry's sub-payload, including zero for Ed25519. Compare source and restored
audit evidence under that single schema-5 preimage. An older persisted store
must be rejected at boot without rewriting its key rows or audit history, and
restore finalization must reject its checkpoint before preparation or publication.
Normal startup must also reject a finalized restore with a missing
`RESTORED` marker or a marker without a matching storage schema. The source
configuration was already removed from the checkpoint. Startup must check the
marker before adopting the seed checkpoint and must refuse to stamp a live copy
of that checkpoint unless it has the marker or an existing valid configuration.

Recovery and listing read one signing-key prefix. A malformed row is reported
and skipped; the checker reports it as an integrity error. This behavior does
not make altered storage a supported recovery input.

## Optional physical read index

Fail the selected projector after a first backup and a primary mutation.
For both local and remote execution, restore the second published primary,
verify the mutation and check that its manifest omits the index before intent.
Fail primary reads and object uploads separately and require failure.

For both restore entry points, compare seeded and primary-only restores of the
same checkpoint. Take it after a meaningful mutation following the first backup.
Exercise both leader and follower capture with same-named, same-size SSTs
that have different contents across stores. Use an index that lags the paired
primary and verify both its starting cursor
and exact indexed results after catch-up. Swap the index inventory for one
from an unrelated primary. Distinguish an absent extension and a future
version from an invalid unversioned extension. Remove a referenced read-index object before
publication and check that a failed upload or manifest write
leaves both prior inventories restorable. Interrupt cleanup after detaching the
staging tree and verify that startup can retry without touching a foreign index.
After publication, remove an object unique to the later index. Verify default
failure, then request a rebuild against the unchanged manifest and verify the
mutation, CheckStore and a complete fold. Interrupt installation on a separate
volume or fail the installed index open before live creation. Recover offline from the same finalized primary before Raft starts.
See [read-index recovery](../architecture/subsystems/backup/README.md#read-index-recovery).

## Dynamic checks and ownership

The manifest lists required adversarial questions and dynamic checks. Prefer
fault injection at upload, manifest write, prune, download, validation, and
activation boundaries. Inspect the published manifest and residual staging state
after each failure. Mutate isolated manifests and files, never a live store.

This domain owns failures in durable persistence, checkpoint publication, and
checkpoint restore. The checker domain owns whether its verification algorithm
correctly detects an inconsistent row. General idempotency and transport retry
semantics belong to their own domains; a retry that corrupts a backup or restore
belongs here.
