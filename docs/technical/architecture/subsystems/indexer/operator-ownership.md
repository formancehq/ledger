# Operator index ownership

For a managed `Ledger.spec.indexes`, the operator must recover indexes it
created after a controller restart, lost CLI response, or failed Kubernetes
status write. Existing external indexes must not be adopted. An absent spec
remains unmanaged; an explicitly empty spec removes attributable indexes.

## Durable identity

Every operator `CreateIndex` request carries the Ledger CR UID in
`controller_id`, including index orders in the initial ledger-create batch.
The committed order and `CreatedIndexLog` carry the same value. The index
registry stores it, and the checker verifies the row against the audited log.
An empty value means no operator owner. The field is an attribution marker,
not an authentication credential. It adds one request-sized string to the
order, log and registry row without an apply-time read.

The operator lists current registry rows with linearizable consistency and
selects only rows bearing its current CR UID. It reconstructs
`status.appliedIndexes` from those rows on every pass; status is never
ownership evidence. A recreated CR has a different UID and cannot adopt the
old CR's indexes. Ownerless and differently owned rows are never adopted or
dropped. If an old CLI cannot filter by `--controller-id`, reconciliation
reports pending and makes no index mutation until the pod is upgraded. Registry
read or decode errors likewise stop reconciliation before mutation.

RC.7 starts on fresh volumes and does not migrate RC.1–RC.6 index rows. No
legacy audit attribution is needed on this release line. Audit secondary
indexes are independently configurable bucket resources; operator ownership
recovery does not require any of them to exist or finish building. An
unexpected ownerless row stays outside the operator-owned set. If its ID is
declared in the spec, `IndexesSynced=False/OwnershipUnavailable` reports the
conflict; the operator makes no index mutation in that pass. It must not drop
that row based on stale Kubernetes status.

## Mutation and interruption

1. List current indexes and the rows with this CR UID. Reconstruct the owned
   set in memory.
2. Reconcile metadata declarations and create missing indexes in separate
   batches. Each creation carries the UID and a fresh idempotency key beginning
   with `ledger-operator/index/<UID>/`. Strict-create conflicts do not adopt
   an existing row.
3. Before dropping an undesired owned index, repeat the current and
   owner-filtered registry reads. A replacement visible at that point is not
   dropped. Persist the resulting status observation after the commands.

A successful command can outlive a failed status write. The next pass reads
Ledger again rather than trusting that status. The final verification and drop
are separate operations: a manual replacement between them can still be
deleted. Operator-created indexes must be managed through the Kubernetes spec;
this residual race is accepted by that operating contract. Closing it would
require an atomic service-side drop precondition.

Complete checkpoints retain the index registry, controller identities and
audited creation logs. A second checkpoint after creation or deletion captures
those changes for restore. A restored row remains attributable only to the
same CR UID. The RC.7 fresh-volume cutover discards older ownerless rows.
