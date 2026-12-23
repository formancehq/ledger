# Audit Hash Chain

## Overview

The checker claims coverage only for projections with an implemented checker pass. Prepared queries and persisted bloom blocks are not re-derived today; a clean checker run must not be interpreted as validating those projections.

The audit hash chain is the **only cryptographically-bound dataset** in the system. Every other persisted dataset — volumes, metadata, transaction state, idempotency outcomes, the index registry, the read-side inverted index — is a *projection* of orders that already live in the audit chain, so every projection is derivable from the chain by replaying those orders. Per invariant #8 the checker must verify every such projection **it persists in the primary FSM store** on every `Check()` run (peer secondary stores are out of that scope), and it does so today for volumes, metadata, transactions, exclusion projections, reversion bitsets, idempotency outcomes, and the index **registry**. The mirror ingestion position (`LedgerBoundaries.last_mirror_v2_log_id`) is verified by `compareMirrorV2LogID` (EN-1550) — its stored value must equal the audit-derived max. The former **advanced-cursor path** (a separately persisted cursor advanced beyond the source head fetching no source logs and reporting FOLLOWING, silently under-ingesting v2→v3) is **closed**: EN-1513 removed that second durable position entirely, so the only durable ingestion position is the checker-verified boundary. The readstore inverted-index *contents* are a peer secondary store, out of main-store checker scope as a rule (in the main store only the registry presence/identity is checked); their integrity is a current open gap until per-replica detect/drop/rebuild is wired (`EN-1514` / `EN-1323`). Reverse-map (`0x03`) row presence and values are peer-store data and are not checked by `Check()`. Field removal uses a bounded `DeleteRange`, while automated corruption detection and repair remain open index-builder work. A few main-store projections remain derivable but **not yet** re-derived by a checker pass — notably prepared queries and persisted bloom blocks reloaded on restart. Those are tracked integrity gaps rather than checker-verified state; see [Audit-Bound vs Technical State](../../audit-vs-technical-state.md) for the current coverage map.

The chain serves two purposes:

1. **Tamper-evidence**: any post-commit mutation of an audit entry (or of an `AuditItem` belonging to it) breaks the chain at that point. The break is detectable by recomputing the hashes forward. Recomputing a forged suffix requires access to the audit secret; ordinary storage corruption does not have it.
2. **A canonical derivation source**: because the orders that produced every projection are bound by the chain, every projection becomes verifiable by replaying those orders.

Hash primitive: BLAKE3, **keyed** with a value derived from a cryptographically random 32-byte audit secret. Fresh clusters have independent secrets. A restored cluster retains the source secret with its audit history, even when it has a different operational `ClusterID`.

## What is hash-bound

The hash of an `AuditEntry` covers two payloads, concatenated in a fixed order before being fed to `HashGenerator.Compute(prevHash, ...)`:

### Header payload

Built by `state.BuildHashedHeaderPayload(entry)` (`internal/infra/state/audit_envelope.go:100-147`). Canonical encoding (big-endian, zero-padded, length-prefixed where variable):

| Field | Encoding |
|-------|----------|
| `Sequence` | `uint64` BE |
| `Timestamp` | `uint64` BE |
| `ProposalId` | `uint64` BE |
| `OrderCount` | `uint32` BE |
| `HashVersion` | `uint32` BE |
| `Ledgers` | length-prefixed, sorted ledger names |
| `Outcome` | tag (`0` success, `1` failure, `2` cluster policy) and length-prefixed payload |
| `CallerSnapshot` | length-prefixed bytes |
| `IdempotencyKey` | length-prefixed bytes |
| `IdempotencyExpiresAt` | `uint64` BE |
| `Signature` | length-prefixed signing envelope, including its algorithm number |
| `RequiredCapabilities` | when nonempty: count and capability IDs as `uint32` BE |

Every field is hashed — none is "informational and excluded". `IdempotencyExpiresAt` is the server-derived retention deadline computed once from the committed policy TTL at apply time (HLC microseconds; `0` = never expires). It is stamped on every keyed proposal — including ones that freeze no outcome (an `IDEMPOTENCY_KEY_CONFLICT`, or a non-freezable failure), where it is the deadline the freeze *would* have taken; the checker derives no expectation from those entries (`IdempotencyValueFromAudit` returns `ok=false`), so the stamped value is inert for them. Binding it into the chain lets restore and the checker read the expiry back from the audit entry without consulting any node-local TTL configuration.

### Successful outcome sub-payload

The success payload begins with `min_log_sequence` and `max_log_sequence`,
each encoded as a big-endian `uint64`. Each `new_volume_counts` entry follows
in ledger-name order: the ledger name as a big-endian `uint32` byte length
followed by its UTF-8 bytes, then the new retained-cell count as a big-endian
`uint64`. The outer outcome payload is length-prefixed. Counts distinguish
account/asset/color cells and are computed once from merged volume updates;
existing cells and deleted ledgers contribute nothing. Empty counts append
no bytes. Chain verification therefore detects changed ledger names or counts.

### Cluster-policy outcome sub-payload

The cluster-policy payload is `AuditClusterPolicy.serialized_policy` verbatim:
the `ClusterPolicy` bytes the FSM marshalled at apply time. The checker hashes
the stored bytes and decodes them only to fold the policy in force.

### `CallerSnapshot` sub-payload

The `CallerSnapshot` bytes begin with a one-byte principal tag:

| Tag | Principal | Following bytes |
|-----|--------|---------|
| `0x00` | unset | no following bytes; invalid application state |
| `0x01` | authenticated | subject, credential-source tag and value, superuser flag, sorted effective scopes |
| `0x02` | anonymous | sorted effective anonymous scopes |
| `0x03` | system | length-prefixed component name |
| `0x04` | auth disabled | no following bytes |

Within an authenticated principal, credential source `0x00` means absent, `0x01` means OIDC issuer, and `0x02` means Ed25519 key ID. Both principal and source tags switch on oneof wrapper types, so empty inner values remain distinct from absent variants. The independent golden encoder covers every principal kind and both credential sources.

Hash validity alone does not make attribution valid. During chain verification,
the checker also applies the deterministic attribution validator: the principal
must be present, authenticated identities need a stable non-empty credential
source, scopes must be sorted and unique, and system components must be in the
compiled allowlist. A semantically invalid snapshot is reported as a hash-chain
mismatch even when an attacker recomputed a matching hash. An operator may run
`ledgerctl store check` after normal startup and before opening client traffic.
`FinalizeRestore` does not run the checker; a complete download alone does not
verify caller attribution or audit-chain integrity.

### Per-item payloads

Each `AuditItem` (one per order in the proposal) is encoded by `state.BuildPerItemPayload(item)` (`audit_envelope.go:246-254`):

| Field | Encoding |
|-------|----------|
| `OrderIndex` | `uint32` BE |
| `LogSequence` | `uint64` BE |
| `SerializedOrder` | length-prefixed (the order's canonical vtprotobuf bytes) |

An applied cluster policy produces no audit items; its policy bytes are bound
by the [cluster-policy outcome sub-payload](#cluster-policy-outcome-sub-payload).
The checker compares the stored policy row with the last audited policy.
Isolated replay does not re-apply operational quotas; actual business effects
remain verified.

Items are concatenated in `OrderIndex` order before being fed into the hash. A single byte changed in any order, or any reordering, invalidates the hash.

### Chain link

`HashGenerator.Compute(prevHash, slices...)` (`internal/domain/processing/hash.go:54-77`) feeds `header || items || prevHash` into the BLAKE3 keyed hash. The resulting `hash` is stored on the `AuditEntry`; the *next* entry then consumes this as `prevHash`. Genesis (the first entry, `Sequence = 1`) hashes `header || items` — no external seed is required because the cluster-specific BLAKE3 key already domain-separates two distinct clusters.

## `AuditEntry` proto and persistence

The complete wire schema is [audit.proto](../../../../../misc/proto/audit.proto).
`AuditEntry` includes the sequence, timestamp, proposal ID, outcome, order count,
item projection, targeted ledgers, hash/version, caller snapshot, idempotency,
signature, and required capabilities. Use the schema for field numbers and wire
types; the canonical hash encoding above is distinct from protobuf encoding.

Persistence layout:

- The record lives under zone `History`, sub `Audit`. The `AuditEntry`
  value holds the header and the committed-effects
  digest in a single message. This RC.7 storage layout preserves the canonical
  hash encoding. Public audit reads return an `AuditEntryView`. The stored entry’s
  `items` field is nil. Items live under `History` / `AuditItem` keys by
  `(audit_sequence, order_index)`, and their per-item payloads enter the chain
  separately.
- Reads that need item bodies join through the per-item keys; the checker uses `BuildPerItemPayload` to recompute the same byte sequence the writer used.

## When the hash is computed

Inside FSM apply, **before** the Pebble batch commit:

```mermaid
sequenceDiagram
    participant FSM as machine.applyProposal
    participant HG as HashGenerator
    participant Batch as Pebble batch

    FSM->>FSM: Process orders, build AuditEntry sans hash
    FSM->>FSM: BuildHashedHeaderPayload + BuildPerItemPayload(s)
    FSM->>HG: Compute(LastAuditHash, slices...)
    HG-->>FSM: new hash
    FSM->>FSM: entry.Hash ← new hash
    FSM->>FSM: State.LastAuditHash ← new hash (prepared private state)
    FSM->>Batch: persistAuditEntry(entry), items
    Batch->>Batch: Commit() — atomic with all other writes
```

Reference: `internal/infra/state/machine.go:1370-1384`. The hash is bound to the entry *before* any byte hits the disk, and the same batch commits the entry plus every projection write produced by the proposal — so a crash mid-commit either rolls back the whole proposal or persists the entry already chained.

## What's in the chain — orders and logs

**Exactly one `AuditEntry` per committed business outcome or applied cluster-policy revision.** A cluster-policy entry has no orders, items, ledgers or logs; the rest of this paragraph covers business outcomes. Its outcome is either `Success` (with the resulting log range) or a definitive `Failure` (with typed details that determine its reason, code, and facts). **Both outcomes write `order_count` `AuditItem` rows** — one per order in the proposal, each carrying that order's `SerializedOrder`. The difference is `LogSequence`: a success binds each item to the log its order produced, while a failure produced no log at all and every one of its items therefore carries `LogSequence = 0` (`writeAuditEntry(failureEntry, nil, …)` in `internal/infra/state/machine.go` reaches `buildAuditItems(serializedOrders, nil)` in `internal/infra/state/audit.go`). The items enter the hash identically in both cases: `writeAuditEntry` appends `BuildPerItemPayload` for every item before computing the hash, whatever the outcome.

An `UncommittedFailure` is a technical interruption before a business verdict: preload unavailability, a coverage or execution-plan fault, and an invalid, stale or conflicting cluster-policy update take this path. The FSM discards staged writes and restores the prior HLC; it writes no `AuditEntry`, `AuditItem`, log, or frozen idempotency result. A corrected request or repaired environment may be retried. Absence from the audit chain therefore does not prove that no Raft proposal was attempted; the chain attests committed business outcomes, not every technical attempt. A keyed retry can still replay an earlier frozen outcome before reaching this path.

Each fresh successful order produces a `Log`. The FSM stores one value under
`History/Log` per global sequence. The key supplies the sequence, and the
value keeps the effective date for ledger-scoped logs. Point reads fetch the
exact key. Paged ledger reads resolve the selected log IDs to global
sequences and read those keys.

The private audit preimage binds the SHA-256 digest of the deterministic
`AuditEffectsPreimage` encoding. During apply, the FSM hashes the bytes of each log
row in sequence order with its protobuf field framing. The audit entry stores the digest. The audit header supplies the
inclusive range. The logs, audit record, and audit items commit in the same
Pebble batch. A failed batch leaves none of those staged writes durable, and
Raft replay applies the entry again.

The indexer and sinks walk audit entries by audit sequence and validate the
complete log range against the digest before processing each entry. The checker
authenticates the header through the chain, compares the digest with the stored
log rows, and checks for missing rows against
the authenticated range. It also compares business logs with independent replay.
`AuditItem.SerializedOrder` continues to bind the order's canonical bytes
independently of its committed effects.

`TypedFailureOf` reads each error's required `FailureDetails()` projection.
The error owns its reason and typed details; the selected oneof arm must declare
that same reason and determines the code and explicit fact keys. Field-specific size rules are enforced at their producers,
before a command enters Raft when the value comes from the request.
Diagnostic `Error()` text never feeds this tuple; a producer must choose each
fact deliberately instead of relying on a list of excluded metadata keys.
`ValidateFailureFacts` rejects unknown codes, fact keys and malformed values
before persistence. Each persisted failure carries one `FailureDetails` arm
for its concrete code; the checker rejects a missing arm, invalid derived reason, or
unknown protobuf fields. `buildAuditFailurePayload` hashes the reason derived from the arm,
selected arm number, and facts in sorted key order, followed by the raw unknown
field bytes of the parent and selected detail message. It does not hash `Error()`
text or Numscript diagnostics.
`RenderFailureFacts` creates presentation text when a caller reads or replays
the failure. Audit and idempotency store the same tuple so the checker can
compare the two outcomes without depending on wording.
The broad `reason` is a protobuf enum derived from the selected arm's singular
`failure_reason` annotation; the finer `code` is the arm's name. Neither is
stored separately in the failure. A new code requires a new
arm and a service protocol revision.

The log surface has **two levels**:

### Top-level `LogPayload`

Covers everything a Raft proposal can produce, system-wide and ledger-management. Notably:

| Variant family | Examples |
|----------------|----------|
| Ledger lifecycle | `create_ledger`, `delete_ledger`, `promote_ledger` |
| Ledger apply | `apply` — wraps a `LedgerLogPayload` (see below) |
| Signing | `register_signing_key`, `revoke_signing_key`, `set_signing_config` |
| Event sinks | `added_events_sink`, `removed_events_sink` |
| Maintenance | `set_maintenance_mode` |
| Prepared queries | `created_prepared_query`, `updated_prepared_query`, `deleted_prepared_query` |
| Numscript library | `saved_numscript` (the library is append-only) |
| Query checkpoints | `created_query_checkpoint`, `deleted_query_checkpoint`, `set_query_checkpoint_schedule`, `delete_query_checkpoint_schedule` |
| Ledger metadata | `saved_ledger_metadata`, `deleted_ledger_metadata` |

Every one of these is hashed via the corresponding `AuditItem.SerializedOrder`.

### Inner `LedgerLogPayload`

Only valid inside an `apply` (`ApplyLedgerLog`) wrapper. These are the *ledger-internal* mutations:

| Variant | Triggering order |
|---------|------------------|
| `created_transaction` | `CreateTransaction` |
| `reverted_transaction` | `RevertTransaction` |
| `saved_metadata` | `SaveMetadata` |
| `deleted_metadata` | `DeleteMetadata` |
| `set_metadata_field_type` | `SetMetadataFieldType` |
| `removed_metadata_field_type` | `RemovedMetadataFieldType` |
| `fill_gap` | (system) `FillGap` |
| `create_index` | `CreateIndex` |
| `drop_index` | `DropIndex` |
| `added_account_type` | `AddedAccountType` |
| `removed_account_type` | `RemovedAccountType` |
| `updated_default_enforcement_mode` | `UpdateDefaultEnforcementMode` |
| `order_skipped` | A whitelisted business rejection accepted by the caller |
| `account_metadata_updated` | A successful metadata-only Numscript execution |

The two layers exist because ledger-internal mutations have a fundamentally different identity model (they target a specific ledger's state) than top-level operations (which target the cluster or a ledger's metadata). The hash chain doesn't care — every `AuditItem` carries the order's full serialized form regardless of where in the hierarchy its log variant lives.

## Hash primitive

Default: **BLAKE3 keyed** (`internal/domain/processing/hash_blake3.go`). The leader generates a 32-byte secret before the first audit entry and commits it in a one-time Raft technical update. Every node derives the algorithm key from those committed bytes:

```
key = blake3.Sum256([]byte("audit-hash:blake3:v1:") || auditSecret)
```

The secret lives at `BucketZoneSettings/SubBucketAuditKey`, outside the public `ClusterConfig`. Admission waits for it before proposing any audited order. Recovery rejects a malformed or missing key and recomputes the genesis hash before installing FSM state, so a different valid key cannot be used to append. The checker reads the key and entire history from the same pinned snapshot. A later initialization proposal never rotates the first committed key. Rotation requires a separate explicit, verifiable design.

A `HashVersion` field on every entry selects the configured algorithm; it does not rotate the audit secret. `HASH_ALGORITHM_XXH3` provides corruption detection only, not cryptographic authentication, even when seeded from this secret.

## Companion streams and their gaps

The FSM writes up to four datasets per proposal, all in `BucketZoneHistory`, but they diverge sharply between the possible proposal outcomes. Code that scans the audit range and iterates a companion stream in parallel MUST anchor on `SubHistoryAudit` and tolerate misses on the sibling — assuming lockstep cardinality is a recurring source of bugs (see EN-1424 for a case study).

| Sub-zone | Key | Success (N orders) | Definitive failure | Applied cluster policy | Idempotent replay | `UncommittedFailure` |
|----------|-----|--------------------|--------------------|------------------------|-------------------|----------------------|
| `SubHistoryAudit = 0x02` — `AuditEntry` | `[seq BE 8]` | 1 | 1 | 1 | **0** | **0** |
| `SubHistoryAuditItem = 0x03` — `AuditItem` | `[seq BE 8][order_idx BE 4]` | N | N, each with `LogSequence = 0` | **0** | **0** | **0** |
| `SubHistoryLog = 0x01` — `Log` | `[log_seq BE 8]` | 0..M (=`MaxLog-MinLog+1`) | 0 | 0 | 0 | 0 |

**Idempotent replay writes no new `AuditEntry`:** when the proposal carries a previously-recorded idempotency key with a matching hash, `applyProposal` short-circuits (its `if replayed { … return }` branch, `internal/infra/state/machine.go`) and returns the recorded outcome verbatim — no new pipeline run, logs or audit entry. `audit_sequence` does **not** advance for that proposal. The first-time apply of that key is already recorded under the "Success" or "Definitive failure" column.

The order-less paths other than an applied cluster policy also bypass audit: a technical-only proposal drains its overlay through `Merge` and returns before the audit-entry path (`if len(proposal.GetOrders()) == 0`, `internal/infra/state/machine.go`); a TU-phase plan-invariant rejection returns before the orders phase; and a proposal with neither orders nor technical updates is skipped in the apply loop before `applyProposal` is called. An order-bearing proposal may also return `UncommittedFailure` before audit, with its staged effects discarded and prior HLC restored. Every persisted business `AuditEntry` therefore has `OrderCount >= 1`, but not every order-bearing proposal has an entry. A cluster-policy entry has `OrderCount = 0`.

[Metadata policy refusals](../admission/idempotency.md#replay-after-metadata-limits-tighten)
use the ordinary FSM failure path after idempotency lookup. A fresh refusal
records the attempted orders and definitive failure, with no committed business
writes. A retained same-content success or failure replays without another
audit entry. No persisted format or checker rule changes. A
[missing Numscript library reference](../admission/idempotency.md#replay-after-a-referenced-script-is-removed)
follows the same path.

An FSM-side same-key-different-hash conflict, by contrast, is **not** a replay — it's a fresh rejection, so it takes the Failure column (1 audit entry, N items each with `LogSequence = 0`, no log).

Two independent monotone counters, bridged per successful non-replayed proposal:

- **`audit_sequence`** advances by 1 for each audited success, definitive failure or applied cluster policy (`AppendAuditEntry` in `internal/infra/state/fsmstate.go`). Replay, the other order-less paths and `UncommittedFailure` do not advance it. The allocated values themselves are **dense** (no gaps in the numbering), although multiple unaudited proposals can occur between consecutive entries.
- **`log_sequence`** advances only when a log is produced. The mapping `audit_seq → [MinLog, MaxLog]` is sparse: failures contribute zero logs; a success in which every order took a no-log outcome in `ProcessOrders`, such as an idempotent mirror replay, contributes `[0, 0]`. (The in-batch idempotent *reference* that used to produce this shape no longer exists: per-batch idempotency moved out of `ProcessOrders` into the FSM apply path, which short-circuits replays before the processor runs, so `ReferenceSequence` items are no longer produced — `internal/domain/processing/processor.go`.)

Gaps live on the **companion streams**, not on `audit_sequence` itself:

- `SubHistoryAuditItem[seq][…]` is dense across successes and failures alike — a failed audit_seq still carries one item per order. The only audit_seq with zero items is an applied cluster policy (`OrderCount = 0`); every other order-less proposal writes no `AuditEntry`.
- A `Log` reader has no visibility into failures at all.

### Implication for downstream code

**The log and audit counts advance independently.** A definitive business failure adds an audit entry and contributes no logs. An uncommitted failure advances neither sequence. A successful entry can contain several logs or none.

For each audited outcome, the `AuditItem` count equals its order count regardless of success or failure. Every business `AuditEntry` has at least one order; a cluster-policy entry has none, so an audit range holding only policy entries has no items. The writer (`writeAuditEntry` in `internal/infra/state/machine.go`) builds one item per serialized order. Missing items are a **corruption signal**: the per-item payloads are part of the hash pre-image and `OrderCount` is bound into the hashed header, so the chain reports `HASH_MISMATCH`. `LogSequence` does not identify the outcome: an item reads `0` on a failure, but also on a success whose order neither created a log nor resolved to a positive in-batch reference sequence. Only `AuditEntry.outcome` distinguishes the two.

## Tampering model — what the chain detects

| Attack | Detected because |
|--------|-----------------|
| Mutate a hashed field on entry *N* | Recomputed `hash[N]` ≠ stored `hash[N]` → `CHECK_STORE_ERROR_TYPE_HASH_MISMATCH` at `N`. |
| Delete an *interior* entry *N* | Entry *N+1*'s chain link was computed over `hash[N]`; recomputing it against `hash[N-1]` diverges → `CHECK_STORE_ERROR_TYPE_HASH_MISMATCH` at *N+1*. A deleted **tail** is a different case — see the limitation below. |
| Swap entries *N* and *M* | At least one of them has a `prev_hash` link that no longer matches → mismatch at the earliest violating slot. |
| Rewrite `hash[N]` to match a forged payload | `hash[N+1]` was computed against the original `hash[N]`. Recomputing forward from the forged value produces `computed[N+1] ≠ stored[N+1]`. The attacker must rewrite every entry from *N* to the head, but cannot regenerate hashes without the per-cluster BLAKE3 key. |
| Smuggle items into `entry.items` on disk | The on-disk row has `items = nil` by design (`writeAuditEntry` in `internal/infra/state/machine.go`); the checker flags it through the `len(entry.GetItems()) > 0` check at the top of the `verifyAuditHashChain` loop. |

### Limitation — coordinated tail truncation is not detectable

Deleting the top *M* audit entries **and** the top *N* `Log` rows together leaves a store the chain verifies as clean. It is a valid *prefix*: every surviving entry still links to its surviving predecessor, and no entry claims a log that is gone.

Nothing recovers the lost head, because both counters are re-derived from the store's own last surviving row at boot. `LoadFSMStateFromStore` reads `NextSequenceID` from `query.ReadLastSequence` and `NextAuditSequenceID` plus `LastAuditHash` from `query.ReadLastAuditEntry` (both in `internal/infra/state/fsmstate.go`). There is no independently persisted head, no external anchor, and no bijection between the two streams that a shortened pair would violate — a truncated store is indistinguishable from a younger cluster that simply never got that far.

What the checker does instead is **declare what it could not authenticate**. `logBoundsVerifier` (see [checker.md → Stored log bounds](checker.md#stored-log-bounds)) catches the *uncoordinated* case: logs truncated while the audit chain survives, which is the shape a restore bug takes. Where the chain itself is cut short it reports `LOG_VERIFICATION_INCOMPLETE` rather than a bound it cannot derive. The absence of findings is therefore a statement about the range that was verified, not a promise that no entry was ever removed from the head.

The threat model matters here. The audit secret is stored beside the history and included in plaintext checkpoints. An attacker with read access to a plaintext backup or the data directory learns it; an attacker who can also rewrite history can then re-chain a forged history end to end. Backup access control and external integrity protection remain necessary. The bound pass is an **ops-correctness detector**, aimed at a restore or migration that silently drops tail logs, not a defence against a local adversary.

The chain does *not* defend against an attacker who can read the audit secret and rewrite the store. The secret is replicated to every Raft node and is carried by backup artifacts; limiting access to those artifacts is part of the trust boundary.

## Genesis

The first entry carries `Sequence = 1` and is computed with `lastHash = nil`. `NewFSMState` starts `NextAuditSequenceID` at 1 (`internal/infra/state/fsmstate.go`) and `AppendAuditEntry` hands out the value before the bump, so no entry ever carries sequence 0. The one-time Raft initialization is the genesis ceremony for the audit secret; no audit entry may precede it.

## Verification

The chain is verified by `checker.verifyAuditHashChain` (`internal/application/check/checker.go`):

1. Iterate `AuditEntry` rows in sequence order.
2. For each entry, rebuild the header payload + every per-item payload (joining `AuditItem` rows by `(sequence, order_index)`).
3. `HashGenerator.Compute(lastHash, ...)` with the version pinned by `entry.hash_version`.
4. Compare to the stored `entry.hash`. Mismatch → emit `CHECK_STORE_ERROR_TYPE_HASH_MISMATCH` and **stop** (the chain is broken from this point; downstream verifications would be meaningless).
5. Match → advance `lastHash`, continue.

The walk runs on every `Check()`, whatever the log count. A history made only of rejected proposals has audit entries and items but no `Log` rows at all, and until EN-1526 `Check()` returned early on `lastSequence == 0` — above the verifier's only call site — leaving such a chain unverified. The log stream no longer gates the walk.

The walk also collects an `expectedIdempotency` map (which idempotency keys were committed under which outcome) that `compareIdempotencyOutcomes` consumes downstream.

## Derivability rule

The chain's existence is what allows every other dataset in Pebble to be a *projection*:

> If a dataset is derivable from the audit chain by replay, the checker re-derives it and compares. If a dataset is *not* derivable, it **must** be hash-bound.

See `internal/application/check/checker.go:37-68` and `194-227` for the in-code formulation. The corollary is the rule in [`AGENTS.md` invariant #8](../../../../../AGENTS.md): adding a new persisted dataset without a matching `compare*` / `collect*` pass in the checker is the violation. Hash-binding is the escape hatch reserved for data that cannot be derived — and the audit chain is the only thing currently in that category.
# Proposal capability declarations

`AuditEntry.required_capabilities` preserves the committed proposal's semantic
requirements after Raft WAL compaction. The list is copied from the proposal
for both successful and failed audited outcomes. A nonempty list is appended
to the canonical header hash preimage as a big-endian count followed by
big-endian capability IDs in proposal order. An absent list adds no bytes,
preserving every historical entry's hash. Checker and replay read the stored
entry; the list does not participate in request identity or idempotency.
The current supported IDs are defined by
[`capabilities.SupportedIDs`](../../../../../internal/infra/capabilities/capabilities.go).
Activation is independent from support and requires committed membership evidence;
see [capabilities](../consensus/capabilities.md). A new semantic feature must retain
identical apply output throughout its supported rollout.
