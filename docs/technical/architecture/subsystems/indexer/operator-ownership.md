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
`operator-ledger-create:<Ledger CR UID>:<generation>`. The operator also queries
`audit list --filter 'timestamp == <createdAt-microseconds>' --all --max-entries 64 --max-bytes 4194304 --checkpoint-id 0 --cursor '' --consistency linearizable --expand --expand-idempotency-prefix 'operator-ledger-create:<UID>:' --decode-orders --json`
once per distinct current index creation timestamp that includes an index
without singleton attribution. Timestamps whose current indexes all have
singleton attribution need no initial-batch lookup. The explicit checkpoint,
cursor, and consistency flags select a live linearizable read regardless of
inherited CLI settings. The audit command returns generic decoded orders; the
operator checks the UID key prefix and applies the ownership rule. Effective
timestamps advance between proposals, so an exact timestamp lookup is bounded
by the matching proposal rather than the number of later creation attempts.
Only headers with the matching UID prefix are expanded; unrelated batches at
the same timestamp cannot consume the expanded-entry budget. The count and
byte limits still fail closed if the timestamp lookup returns an unexpectedly
large result. Each date is decoded and reduced to verified index identities
before the next date is fetched. It accepts
only a successful, fresh batch whose first order creates the named ledger and
whose remaining orders create supported indexes for that same ledger. The
orders and log sequences must cover the whole successful batch in order. Each
current index must retain the batch timestamp as its creation date. A UID-prefixed
successful initial multi-order batch at a current index's creation timestamp
is treated as an error when its expanded item list is incomplete;
reconciliation retries instead of reporting the index as synchronized.
Singleton entries are excluded from this initial-batch rule. Audit iterator
errors are propagated to the lookup. The UID prevents a recreated CR from
claiming a previous CR's indexes; date matching
excludes known replacements. Before a drop, the operator rereads the registry
and attribution to detect replacements made during the audit lookup. Both
registry reads used to authorize a drop explicitly request linearizable
consistency. When one timestamp lookup exceeds either cap, the
operator keeps attribution for that date pending while retaining independently
verified ownership from other dates. It creates missing desired indexes and
may drop independently attributed indexes; it requeues with attribution pending.
An ambiguous timestamp lookup that matches multiple audit entries fails the
reconciliation; it is distinct from an expansion byte-limit result.
Additional attempts under
the UID prefix do not change the result of an earlier timestamp lookup.
Other failures during the initial audit lookup, apart from the old-CLI
compatibility case, stop reconciliation before any mutation. A failure during
the final attribution lookup prevents drops, but schema changes and index
creations already made in that reconciliation remain in place. Initial
ownership is reconstructed even when Kubernetes status was lost and the spec
is explicitly empty. An absent spec remains unmanaged.

During an Operator-first upgrade, an older Ledger pod may reject `--all` or
`--decode-orders`. The operator then continues singleton index attribution and
defers initial-batch attribution until the Ledger pod is upgraded. It keeps
`IndexesSynced=False` and requeues after the usual delay even when singleton
indexes need no changes. The compatibility case may still drop independently
attributed singleton indexes. An audit cap error also permits deletion of
independently attributed singleton indexes. Other initial audit errors stop
reconciliation before mutation; final attribution errors stop drops after any
earlier schema changes or index creations.

The FSM's effective timestamp advances strictly between proposals. The dedicated
creation batch matters because multiple orders in one proposal share a date.
A later deletion and recreation changes the observed date; schema retyping
preserves it. Date equality is used with verified singleton creation evidence,
not as a universal identity for arbitrary orders inside a batch.

The CLI filters audit entries by each current index's exact creation timestamp
using the secondary audit index, then checks the key prefix and fetches item
details for matching candidates. A failed
read does not authorize a deletion or return partial attribution as success.
Recovery requires accessible audit history. Audit history is permanent primary
state under the checkpoint restore contract; this command does not invent
evidence if history cannot be read. Lookup cost is proportional to the
current index set and matching creation proposals, not the total audit history
or the number of later attempts under the same prefix.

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
