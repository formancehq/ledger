# Ledgers, transactions, and history

Ledger v3 manages all ledgers in one Raft group. Each node has a shared main
Pebble store; read-side projections are maintained separately. Start with the
[architecture overview](overview.md) for the subsystem boundaries.

## Ledgers

A ledger is a logically isolated accounting book containing accounts,
transactions, metadata, and its own log and transaction ID sequences. API
requests identify it by name. The FSM assigns a numeric `uint32` ID exposed in ledger information. Primary attribute keys still use the
fixed-width ledger name; see `internal/domain/keys.go`.

[`LedgerInfo`](../../../misc/proto/common.proto) describes the ledger's name,
creation and deletion dates, metadata schema, mode, account types, enforcement
policy, and numeric ID. Its metadata and mirror progress are populated at read
time from their owning state. Do not treat the API representation as the
physical storage layout.

Ledger creation is an audited write. A follower forwards writes to the leader;
admission prepares the proposal, and the FSM applies the committed orders.
Initial metadata and policy are installed as part of creation. See
[atomic ledger creation](subsystems/api/atomic-ledger-creation.md) and the
[admission pipeline](subsystems/admission/pipeline.md).

A numeric ID's width is not a supported capacity promise. Size deployments for
available memory, storage, and the workload rather than the theoretical
`uint32` range.

## Transactions

A transaction records postings, metadata, dates, an optional reference, and a
ledger-scoped transaction ID. Requests can supply postings or execute
Numscript to produce them. A posting identifies a source account, destination
account, asset, color, and non-negative `Uint256` amount. The empty color is
the uncolored bucket. See [color of money](data-model/color-of-money.md) and
[the uint256 representation](primitives/uint256-wire-format.md).

The current [`Transaction` and `Posting` schemas](../../../misc/proto/common.proto)
are the wire reference. A transaction also carries reversion links and
immutable post-commit volumes captured at its creation sequence. Reverting a
transaction creates a compensating transaction; it does not erase the original
history.

Transaction state is maintained separately from the creation log.
`TransactionState` contains current metadata, reversion information, postings,
and dates needed by later operations. Entity reads combine the historical
transaction with this current state. Metadata changes do not rewrite the
original log.

## Logs and audit entries

These identifiers have different scopes:

| Identifier | Scope and purpose |
|---|---|
| Global log `sequence` | Orders successful operation logs across the cluster. |
| Ledger log `id` | Orders ledger-level logs within one ledger. |
| Transaction `id` | Identifies a transaction within one ledger. |
| Audit `sequence` | Orders audited business outcomes, including definitive failures. |

See [global and ledger logs](subsystems/consensus/global-log.md) for their
relationship. An atomic batch may span ledgers; it must not be confused with
several independent writes.

The audit chain is the authoritative business history. Each proposal with a
committed business outcome produces an `AuditEntry`; retryable technical
interruptions return before audit capture. Matching idempotency retries return
the retained outcome without producing another business execution.

An audit entry contains its sequence, timestamp, proposal ID, an outcome (success,
failure, or an applied cluster policy with no orders),
order count, targeted ledgers, caller and batch identity, and integrity-chain
fields. Per-order `AuditItem` records are stored separately. `GetAuditEntry`
populates these items; `ListAuditEntries` returns headers without items. Use
[the audit schema](../../../misc/proto/audit.proto) for exact field definitions,
and [the audit-chain contract](subsystems/checker/audit-chain.md) for verification.

## Persistence and reads

The main store persists logs, audit records, and primary projections, including
volumes, account metadata, ledger metadata, transaction state, and ledger
boundaries. The attribute registry is defined in
[`internal/infra/attributes/module.go`](../../../internal/infra/attributes/module.go).
Storage zones and sub-prefixes are defined in
[`internal/storage/dal/store.go`](../../../internal/storage/dal/store.go).
See [storage](subsystems/storage/storage.md) rather than inferring a physical
key layout from an API message.

The FSM uses covered cache access, not arbitrary Pebble reads. Admission and
preload prepare the state that committed execution is allowed to read. See
[the FSM contract](subsystems/fsm/) and
[audit-bound versus technical state](audit-vs-technical-state.md).

Read requests execute against a local view, but freshness depends on the
request's consistency mode. Default consistent reads use the Raft read barrier;
explicit stale reads can lag the leader. A local Pebble read alone does not
prove that the node has applied the latest committed entry. Query indexes are
asynchronous projections with their own alignment requirements. See
[read snapshot consistency](subsystems/read-path/read-snapshot-consistency.md)
and [the query pipeline](subsystems/read-path/query-pipeline.md).

## Metadata

Account metadata has per-account, per-key attribute rows. Ledger metadata has
separate per-ledger, per-key rows. Transaction metadata is held in the current
`TransactionState`, in addition to the initial values captured in the creation
log. All three support later save and delete operations.

Metadata uses typed scalar `MetadataValue` messages. Schema declarations
control index and query interpretation; they do not rewrite the stored business
value. See [typed metadata](subsystems/read-path/typed-metadata.md).

## Idempotency

Idempotency keys are system-wide, including across ledgers. Reusing a live key
with the same accepted content returns the retained success or definitive
failure; different content conflicts. Retention is governed by replicated
policy, with expiry frozen on each stored outcome. After expiry, reuse is a new
attempt. Clients must choose keys and retry windows accordingly.

Outcomes use a dedicated storage zone and admission preload/bridge mechanism,
rather than the shared attribute cache. See
[the idempotency contract](subsystems/admission/idempotency.md) for hashing,
expiry, eviction, and historical replay behavior.

## Next steps

- [Data flows](data-flows.md): request routing, recovery, and background work.
- [HTTP API](subsystems/api/http-api.md): transport behavior and API reference.
- [Backup and restore](subsystems/backup/): checkpoint and recovery guarantees.
