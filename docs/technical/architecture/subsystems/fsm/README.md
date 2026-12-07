# FSM

The deterministic state machine (`internal/infra/state`, `internal/infra/plan`, `internal/infra/preload`) that every node runs in lock-step with Raft commit. The apply path is CPU-bound and read-only against Pebble — its only inputs are the in-memory attribute cache, the preloaded `plan.Coverage` state, and the command itself.

New Numscript orders carry chained distinct-input digests in their technical
payload. Apply compares a digest after each new-key batch and checks repeated
values before the resolver's next dependent query. A changed
value is retryable while a matching prefix followed by an undeclared read stays
fatal. Historical orders retain their aggregate-hash
path. See
[coverage-gate.md](coverage-gate.md).

The audit hash key is generated outside apply and committed once as a
technical update before any audited order. Apply installs those committed
bytes and never reads node-local cluster identity to derive the hash. Recovery
loads the key from the primary store and checks it against the genesis hash
before swapping FSM state; an audit history without a matching key is an
invariant failure.

`SignedAuditAlgorithm` selects the algorithm-bound audit preimage for a signed
request with a nonzero selector. Unmarked proposals retain the released
signature preimage during mixed-version apply and historical replay. The
selection uses the committed proposal declaration, not node-local policy.

Revert posting order is selected by the persisted proposal capability declaration.
New `RevertReversePostingOrder` proposals apply compensating postings from last to first, so
funds from a chain's destination reach an intermediate account before it is
debited. Historical proposals without `RevertReversePostingOrder` retain their original order on WAL
and audit replay. The processor reads the declaration, never from node-local
configuration or the current capability policy.

Numscript-generated transaction metadata is validated in ascending key order at
apply. If several entries are invalid, the first selected error becomes the
authoritative audit failure (including its reason, code, and facts), so selection
must not depend on Go map iteration. A failed order discards its posting and
metadata writes while preserving the failure audit entry.

`StrictAccountTypes` adds STRICT account-type validation for transaction account
metadata. The committed proposal marker selects this rule; older proposals
retain their original behavior during replay. Validation visits accounts in
ascending address order before staging metadata writes.

`TransactionUpdatedAt` stamps `TransactionState.updated_at` with the scope date (the
source v2 log date for mirror ingests) when a marked order changes a
transaction's metadata (a save that adds a key or changes a value, a delete
that removes a key) or reverts it. Unmarked orders leave the field unchanged. See [capabilities](../consensus/capabilities.md).

Transaction account metadata addresses are checked after the merged metadata
shape, entity limits and command budget, before staging account metadata writes.
When multiple addresses are invalid, the lexicographically smallest invalid
address determines the typed failure; the empty address sorts first. Admission
checks caller addresses too, but apply retains this check for committed input
and script output. The historical address-only scan takes linear time and
constant auxiliary space. `StrictAccountTypes` sorts the request's metadata addresses
before checking address syntax and account types, taking O(n log n) time and
O(n) auxiliary space for n addresses.
Posting and transaction mutations staged earlier are discarded on rejection;
the failure audit entry and a keyed definitive failure still commit.

New ledger creation validates initial account-type segment constraints and
rejects equal-specificity pattern conflicts before allocating a ledger ID.
The mandatory RC.4-to-RC.5 stopped upgrade applies older committed business
entries under RC.4. Audit replay retains the historical creation rule so
previously successful orders remain reproducible.

Changing this selection from unordered traversal requires the
[maintenance-gated rolling upgrade](../../../../ops/upgrades.md#account-metadata-address-validation)
when upgrading affected releases. Existing stored audit failures are preserved.

## Documents

Signing-key registration uses the committed key store plus the proposal's
ordered pending signing-key updates. A strict, capability-marked registration
rejects an existing ID before staging any mutation or emitting a success log;
historical unmarked registrations retain their replay semantics.

| Document | Description |
|----------|-------------|
| [deterministic-fsm.md](deterministic-fsm.md) | Deterministic FSM with generation-based caching, the applier's pre-eviction commit barrier, preloading, authoritative sequence-exhaustion rules, and deletion-aware post-commit accounting sentinels. |
| [technical-update-atomicity.md](technical-update-atomicity.md) | Submission composition limits and MirrorSync/order atomicity without changing committed-entry replay. |
| [cache-layers.md](cache-layers.md) | FSM-side read/write layering and ledger configuration reader/clone ownership (including typed oneof views): gatedScope → WriteSet → DerivedKeyStore → KeyStore → AttributeCache. |
| [preload.md](preload.md) | Preload contract: `plan.Coverage` declaration, `MirrorPreload`, `PredictedIndex` stale-detection, and the producer-owns-its-declaration rule. |
| [coverage-gate.md](coverage-gate.md) | The per-order coverage bits the FSM uses to gate every cache read against admission's declared `plan.Coverage`. |
| [skippable-orders.md](skippable-orders.md) | Continue-on-failure batches: the commit-or-discard `orderOverlayScope` / `skipSafeScope` rollback mechanism, the per-action skippable whitelist, and checker verification. |

## Related

- [Internal Antithesis assertions](../../../contributing/antithesis-assertions.md) — contract reports, commit milestones, local verification and campaign applicability.
- [Consensus](../consensus/) — Raft commit pipeline that feeds the FSM.
- [Attributes](../attributes/) — the cache the FSM reads through.
- [Admission](../admission/) — declares the `plan.Coverage` the FSM consumes.
