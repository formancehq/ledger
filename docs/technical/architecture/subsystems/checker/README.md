# Checker

The audit-chain checker reads the once-committed random audit key and history
from the same primary-store snapshot. It fails on a missing or malformed key
with history and reports a hash mismatch for a different valid key. The key
travels with restored history independently of the destination cluster ID;
see [audit-chain.md](audit-chain.md) for the trust boundary.

The checker (`internal/application/check`) is the integrity verification subsystem. It does **not** sit on the request path — it is invoked on demand via gRPC (`BucketService.CheckStore`) and produces a stream of `CheckStoreEvent`s describing any divergence between the persisted projections and what the audit chain says they should hold.

The checker reads reconstructed audit logs from a disposable sequential file
and compares transactions, volumes and account metadata with ordered
iterators. Its projection replay file stores the rows and ordered audit
evidence on disk with a fixed page cache. See [replay memory and temporary storage](checker.md#replay-memory-and-temporary-storage)
for the lifetime of those stores, the isolated cache, and the server settings
that tune replay resource use. The checker owns the scratch-store resource
settings, read-through policy and replay lifecycle in
`internal/application/check/auditreplay`. It reuses the canonical order
processor with an isolated write set. The checker owns the proposal scope
and scratch indexes; it does not construct a Raft machine. Oversized audit
item groups stream from the pinned snapshot after hash verification; the
checker still executes each proposal as a single unit.

Account metadata and transaction comparison report malformed canonical keys as
typed mismatch events, including surplus rows with valid protobuf values; see
[the verification passes](checker.md#the-verification-passes).
Ledger metadata and Numscript checks require physical attribute keys to match
their canonical encoding; decoded aliases cannot satisfy an audited projection.

For rejected proposals, it derives the reason and stable failure code from the
persisted `FailureDetails` oneof and verifies that it contains only the facts
defined by that variant. See [audit-chain.md](audit-chain.md) for the hash binding.

Two pages cover what the checker depends on and what it does.

## Documents

| Document | Description |
|----------|-------------|
| [audit-chain.md](audit-chain.md) | The BLAKE3-keyed audit hash chain — the only cryptographically-bound dataset in the system. Structure, lifecycle, tampering model. |
| [checker.md](checker.md) | The verification passes: how each persisted projection is re-derived from the audit chain and compared against what's stored. Error taxonomy. |

## Why a dedicated subsystem

The audit chain and the checker are tightly coupled by an explicit invariant: **every persisted business projection is either hash-bound (the audit log itself) or derivable from the hash-bound data and verified on every `Check()` run; other primary-store state requires an explicit documented exemption** ([AGENTS.md invariant #8](../../../../../AGENTS.md)). Invariant #8 covers the **primary FSM store** that `Check()` opens and walks. Peer secondary stores (the `readstore` inverted index and `usagestore` counters) are outside the main-store checker scope. Readstore index contents and reverse-map rows remain a current open integrity gap until per-replica detect/drop/rebuild is wired (`EN-1514` / `EN-1323`). A primary-store dataset may have an explicit operational exemption or qualify through a wired rebuild path. Business and signing projections retain their verification obligations.

For new persisted state, first classify whether it is business truth, governance
truth, operational consensus state, or a rebuildable projection using
[Audit-Bound vs Technical State](../../audit-vs-technical-state.md). Per invariant
#8, every non-audit dataset persisted in the main Pebble store needs checker
coverage or an explicit operational exemption. Other exclusions cover data
genuinely discarded and rebuilt by a lifecycle path or held in a separate
rebuildable side-store. "Genuinely discarded and rebuilt" is narrow:
bloom filters qualify on the backup/restore path
(`internal/infra/attributes/prepare.go` deletes the persisted blocks so restore
rebuilds them from a full attribute scan) and on a bloom-config change applied
through cluster config (`applyClusterConfigUpdate` in
`internal/infra/state/machine_technical_updates.go` purges the `SubGlobBloom`
blocks, calls `BloomFilters.Rebuild`, and signals `StartAsyncBloomPopulate`). On the normal restart / follower-sync
path bloom blocks are instead *restored from the persisted Pebble blocks*
(`CacheSnapshotter.RestoreFromStore` / `restoreBloomFilters`; the full scan runs
only on first boot when no blocks exist), so those blocks are a durably trusted
projection between backups and are **not** covered by the rebuild control. Raft
replication is not a substitute either: it only guarantees every replica applies
the same logical proposal (it does not even guarantee byte-identical serialization
for map-bearing projections — see
[Audit-Bound vs Technical State](../../audit-vs-technical-state.md)), so a value
corrupted or tampered before it is proposed takes effect on every node and no
cross-node comparison can detect it. Two items formerly listed here are reclassified. The **mirror ingestion
position** (`LedgerBoundaries.last_mirror_v2_log_id`) is now verified by
`compareMirrorV2LogID` (EN-1550), and the **advanced-cursor path** (a second,
unverified cursor advanced beyond the source head fetching no source logs and
reporting FOLLOWING, silently under-ingesting v2→v3) is **closed**: EN-1513
removed that duplicate durable position, leaving the checker-verified boundary
as the only ingestion position. Boundary reconstruction also uses the FSM's
checked sequence transition: a transaction, ledger-log, or global-log value
that would require `MaxUint64 + 1` makes the check fail explicitly instead of
wrapping the expected boundary to zero (EN-1860). The
**readstore inverted-index contents** are a peer secondary store, out of
main-store checker scope as a rule — but that is not a claim they are
integrity-safe: their contents are a current open integrity gap until per-replica
detect/drop/rebuild is wired (`EN-1514` / `EN-1323`, not yet wired). Reverse-map (`0x03`) row presence and values are likewise outside the main-store checker scope; see [Audit-Bound vs Technical State](../../audit-vs-technical-state.md).
Persisted projections that are genuinely not yet covered — prepared
queries (`SubAttrPreparedQuery`, read by `ExecutePreparedQuery` to drive
user-visible results and with no `compare*` pass), persisted bloom blocks on
the restart path, and maintenance mode (`SubGlobMaintenanceMode`, read into
shared state on recovery by `recovery.go` and consulted before a write is
accepted, with no `compare*` pass) — are tracked integrity gaps, not approved
exemptions. The two signing projections (`SubGlobSigningKey`,
`SubGlobSigningConfig`) were on that list until EN-1515 and are now verified by
`signingVerifier` (`internal/application/check/signing.go`) against the
chain-bound signing orders; maintenance mode has the identical shape and gap but
is deliberately deferred.

The ledger policy pass verifies canonical `SubAttrLedger` and global
`SubGlobLedgerInfo` independently against the existing isolated audit replay of
successful verified audit proposals. It covers presence, embedded name, schema,
account types, default enforcement, normal/mirror mode, complete mirror source
and deletion timestamp, including retained tombstones. A partial chain or
replay suppresses this final-state comparison. Undecodable or typeless orders
in successful verified entries emit `HASH_MISMATCH` so suppression cannot
make an incomplete check appear healthy. Creation timestamp and numeric
ledger ID remain outside that pass; read-time metadata and mirror progress
are excluded enrichments. See [checker.md](checker.md) for errors and scope.

When replay is suppressed, a referenced, conflict-skippable `ExecuteNumscript`
order's caller account metadata may have been written or skipped. The skip
checker treats those keys as uncertain for the remainder of that check; it still
checks the audited skip reason and
context, but does not infer `INVALID_SKIP` from the uncertain presence state.

The allocation-boundary pass derives `nextTransactionId` and `nextLogId` from
that same completed, verified FSM replay. A separate full-prefix scan validates
every retained audit item's physical identity and parent membership, including
items with no log. Parent presence alone never authorizes an item as an
expectation source. See [the boundary and membership contract](checker.md#allocation-boundaries-and-audit-item-membership).

The [Numscript projection owner](checker.md#numscript-projection-ownership)
keeps library expectation initialization, save/deletion transitions and comparison
together while preserving the existing checker phases and diagnostics.

The query-checkpoint pass compares live rows, the next checkpoint ID and the
cron schedule with audited checkpoint and schedule logs. Deleted checkpoints
leave the allocation high-water mark unchanged, so their IDs cannot be reused.

## Related

- [Consensus → global-log.md](../consensus/global-log.md) — what produces the audit entries the chain links.
- [Consensus → log-integrity.md](../consensus/log-integrity.md) — continuous cross-replica observation of persisted global log results; it complements the audit-based checker.
- [Indexer → indexes.md](../indexer/indexes.md) — the index registry is a projection the checker verifies via `compareIndexes`.
- [Attributes](../attributes/) — volumes / metadata / reversion / idempotency projections the checker also verifies.

Historical policy orders retain their original audit bytes and replay behavior.
Native policy controls emit no business logs or audit entries. The current
cluster policy is explicitly exempt from business projection verification;
replay checks actual business effects without resource quotas. See the
[policy boundary](checker.md#operational-policy-boundary) and the
[proposal migration contract](../consensus/proposal-payloads.md).
