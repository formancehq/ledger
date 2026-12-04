# Operator index reconciliation

When `Ledger.spec.indexes` is present, it declares the complete set of indexes
that the CRD can represent. Reconciliation lists the registry, creates missing
declarations, and drops every supported index absent from the desired set.
This includes indexes originally created with the ledger, created manually, or
created by a previous Ledger CR with the same service-side ledger name. An
explicitly empty spec drops all supported indexes. A nil spec is unmanaged:
the operator does not list or mutate indexes.

The supported set comprises the transaction builtins exposed by the CRD, the
account asset builtin, and account/transaction metadata indexes. Ledger-target
metadata, log builtins, the transaction ID builtin, and unknown index kinds
cannot be expressed in `spec.indexes`; the parser excludes them from mutation.
The operator still declares metadata field types before creating metadata
indexes. A registry entry with the desired identity already present requires
no create, regardless of its creator.

`status.appliedIndexes` is an observation of the supported registry entries
seen by the last reconciliation, adjusted for successful create/drop commands.
It is not deletion authority. A lost command response or status write can make
it stale; the next reconciliation lists the registry again. Creation commands
retain unique idempotency keys so retries cannot replay a prior creation after
an intentional deletion. A strict create conflict is surfaced and retried on
the next pass.

The registry list and subsequent commands are not atomic. A concurrent manual
change can race reconciliation; users managing indexes through the Kubernetes
spec should avoid manual writes to the same ledger. A failed registry list or
malformed list response prevents mutation in that pass. Partial successful
commands can outlive a later failure and are reconciled on the next pass.

This changes operator behavior without changing Ledger's persisted format or
service protocol. During an Operator-first upgrade, the new controller only
uses the existing `indexes list --json` command, which is available in the
preceding Ledger image.
