# Operator index attribution from audit

## Contract and decision


For a managed `Ledger.spec.indexes`, the operator must recover indexes it created
after a controller restart or a failed Kubernetes status write. Existing external
indexes must not be adopted. An absent spec remains unmanaged; an explicitly
empty spec removes attributable indexes.

The supported operating contract is that operator-created indexes are managed
through the Kubernetes spec. Manually deleting or replacing those indexes is
outside that contract. The accepted operator contract permits the residual race where an
external replacement occurs after attribution is checked but before an
unconditional drop commits. This implementation does not claim to prevent that
race. It avoids adopting external indexes and detects replacements already
visible when attribution is checked.

Fresh `CreateIndex` calls are strict: an existing index rejects before
any registry write or creation log. This lets an audited successful creation
prove an actual creation. Attribution uses existing audit and index fields;
there is no persisted owner, creation-owner argument, or conditional drop field.

## Evidence and recovery

Each operator creation uses its own batch and a fresh idempotency key beginning
with `ledger-operator/index/<Ledger CR UID>/`. The suffix identifies a single
attempt. A recreated CR gets a different UID; names and spec generations are
not ownership identities. The marker is cooperative attribution, not an
authentication credential.

`ledgerctl indexes list --creation-key-prefix` selects current registry rows
whose creation is supported by a matching audit entry. Evidence must describe
one successful creation order for the same ledger and canonical index ID,
with a fresh nonzero log sequence inside the successful log range. The audit
timestamp must equal the index's existing `createdAt`. Failed requests, replay
outcomes without a fresh creation, unrelated orders and multi-order batches
cannot establish attribution.

Indexes included in the original ledger-create proposal use a different key:
`operator-ledger-create:<Ledger CR UID>:<generation>`. The operator passes
both key prefixes to `ledgerctl indexes list`. For each current index, the CLI
uses its creation timestamp to query the audit timestamp index. It accepts a
successful initial batch only when its first order creates the named ledger,
all remaining orders create distinct supported indexes for that ledger, and
its items and log sequences cover the complete successful batch in order.
Each attributed current index must retain the batch timestamp as its creation
date. Failed or replayed batches, unrelated indexes, and known replacements
cannot establish ownership. An incomplete matching batch fails the lookup;
the operator retries without authorizing a drop.

The CLI returns one attributable index set for both singleton and initial
batches. The operator reconstructs status from this set, including after a
lost status write or restart. Before dropping an index, it repeats the current
index and attribution reads to detect a replacement visible during the first
lookup. These reads request linearizable consistency. The final verification
and drop are separate operations; an external replacement in that interval
can still be dropped under the documented operator-managed-index contract.

An older Ledger pod may reject `--initial-creation-key-prefix` during an
Operator-first upgrade. The operator retries the existing singleton lookup,
keeps initial attribution pending, and requeues until the CLI is upgraded.
Other attribution errors stop reconciliation before mutation. Audit history
is permanent primary state under the checkpoint restore contract and must be
accessible to recover ownership. The lookup cost is proportional to current
indexes and their creation proposals, rather than total audit history or
later attempts under the same prefix.

## Mutation order and interruption

1. List current indexes for desired-set reconciliation, then derive attribution
   from current registry rows and audited creation evidence. Reconstruct the
   in-memory `status.appliedIndexes` observation from that evidence.
2. Reconcile metadata declarations and create missing indexes in separate
   identified batches. Ledger commits the index and audit evidence before the
   CLI call completes. Drop attributable undesired indexes unconditionally.
3. Persist the resulting observation in Kubernetes status at the end of the
   controller pass. A successful command may therefore outlive a failed status
   update or a lost command response.

After interruption, the next pass reconstructs attribution from Ledger instead
of relying on the stale status. Strict-create conflicts are surfaced and the
next pass relists; they never establish ownership. Fresh attempt keys avoid
reusing an old successful outcome after deliberate deletion. Ordinary batch
idempotency and its TTL are unchanged.

The final verification/drop interval is not atomic. Under the accepted contract,
the operator can delete an external replacement made in that interval. A future
stronger contract would require an atomic service precondition; rereading the
audit alone cannot close the interval.

## Restore and verification

Complete checkpoints retain audit entries, audit items, index registry rows
and creation dates. A later checkpoint also captures changes committed since
the previous one. No new persistence format or restore projection is
introduced. Restored evidence is usable by the same CR
UID; a different UID does not adopt it.

Regression coverage includes real CLI/service creation followed by a one-shot
status failure, fresh-controller recovery and spec withdrawal; lost responses;
external existing/concurrent creations; known replacements; new CR UIDs; audit
pagination and invalid evidence. Restore coverage captures changes in a later
complete checkpoint and verifies that audit identity and creation dates still match.
