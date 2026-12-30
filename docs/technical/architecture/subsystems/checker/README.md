# Checker

The audit-chain checker reads the once-committed random audit key and history
from the same primary-store snapshot. It fails on a missing or malformed key
with history and reports a hash mismatch for a different valid key. The key
travels with restored history independently of the destination cluster ID;
see [audit-chain.md](audit-chain.md) for the trust boundary.

The checker is not run after backup creation, during restore finalization, or
by offline bootstrap. After normal startup, an operator may run
`ledgerctl store check` with the
[experimental checker enabled on the target node](../../../../ops/correctness.md#enable-the-experimental-store-checker)
before opening client traffic. A completed download
checks checkpoint format, path confinement, file size, and SHA-256; it does not
prove audit or business consistency. Large checks may exhaust available
memory. A failed post-restore check does not undo the restore.

The checker (`internal/application/check`) is the integrity verification subsystem. It does **not** sit on the request path — it is invoked on demand via gRPC (`BucketService.CheckStore`) and produces a stream of `CheckStoreEvent`s describing any divergence between the persisted projections and what the audit chain says they should hold.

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
through cluster config (`applyClusterConfig` in
`internal/infra/state/machine_technical_updates.go` purges the `SubGlobBloom`
blocks, calls `BloomFilters.Rebuild`, and signals `StartAsyncBloomPopulate`). On the normal restart / follower-sync
path bloom blocks are instead *restored from the persisted Pebble blocks*
(`CacheSnapshotter.RestoreFromStore` / `restoreBloomFilters`; a full scan runs when compatible blocks or a completeness seal are missing,
when the seal is stale, or when the configuration requires rebuilding), so those blocks are a durably trusted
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
The [coverage matrix](#coverage-matrix) is the single list of verified,
missing and excluded prefixes. A `gap` entry is not an approved exemption.

The ledger policy pass verifies canonical `SubAttrLedger` and global
`SubBucketLedgerInfo` independently against the existing isolated FSM replay of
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

## Coverage matrix

`TestCheckerCoverageMatrix` renders this table from its registry in
`internal/application/check/checker_bucket_index_test.go`. It fails on an
unclassified prefix, a pass not reachable from `Check()`, or a stale table.
Update the registry and this table together.

<!-- checker-coverage:begin -->
| Prefix | Status | Pass or justification |
| --- | --- | --- |
| `SubAttrVolume` | verified | `c.compareVolumes` |
| `SubAttrMetadata` | verified | `c.compareMetadata` |
| `SubAttrTransaction` | verified | `c.compareTransactions` |
| `SubAttrLedger` | verified | `folds.ledgerPolicy.compare`: policy fields only; creation timestamp and ledger ID are not covered |
| `SubAttrBoundary` | verified | `c.compareBoundaries`: requires a complete audit replay |
| `SubAttrReference` | verified | `c.compareReferences` |
| `SubAttrLedgerMetadata` | verified | `folds.ledgerMetadata.compare` |
| `SubAttrSinkConfig` | gap | no checker pass |
| `SubAttrNumscriptVersion` | verified | `state.numscripts.compare` |
| `SubAttrNumscriptContent` | verified | `state.numscripts.compare` |
| `SubAttrPreparedQuery` | gap | drives query results; no checker pass |
| `SubAttrIndex` | verified | `c.compareIndexes`: registry presence and identity, not readstore contents |
| `SubAttrAccountIncarnation` | verified | `incarnationprojection.Verify`: requires a complete audit replay |
| `SubCacheGenMeta` | gap | persisted cache metadata; no checker pass |
| `SubCacheMeta` | gap | persisted cache metadata; no checker pass |
| `SubPLReversions` | verified | `c.compareReversions` |
| `SubPLPreparedQuery` | excluded | reserved range, only cleared on ledger deletion |
| `SubPLMirrorSourceHead` | gap | accepted gap in the operator-driven mirror promotion workflow |
| `SubPLMirrorStatus` | gap | accepted gap in the operator-driven mirror promotion workflow |
| `SubHistoryLog` | verified | `c.replayLogs` |
| `SubHistoryAudit` | verified | `c.verifyAuditHashChain` |
| `SubHistoryAuditItem` | verified | `c.verifyAuditItems` |
| `SubIdempKeys` | verified | `c.compareIdempotencyOutcomes`: present outcomes only; eviction is not audited |
| `SubIdempTimeIdx` | gap | eviction time index; no checker pass |
| `SubBucketLedgerInfo` | verified | `folds.ledgerPolicy.compare`: policy fields only; creation timestamp and ledger ID are not covered |
| `SubBucketSigningKey` | verified | `signing.compare` |
| `SubBucketSigningConfig` | verified | `signing.compare` |
| `SubBucketSinkCursor` | excluded | operational state of external event delivery |
| `SubBucketSinkStatus` | excluded | operational state of external event delivery |
| `SubBucketMaintenanceMode` | gap | gates write acceptance; no checker pass |
| `SubBucketQueryCheckpoint` | verified | `c.compareQueryCheckpoints` |
| `SubBucketNextQueryCheckpointID` | verified | `c.compareQueryCheckpointControls`: requires a complete audit replay |
| `SubBucketQueryCheckpointSchedule` | verified | `c.compareQueryCheckpointControls`: requires a complete audit replay |
| `SubBucketLastIdempotencyEvictionCutoff` | gap | preload skip hint; no checker pass |
| `SubBucketAuditKey` | excluded | root of trust of the audit chain |
| `SubGlobLastAppliedTimestamp` | gap | no checker pass |
| `SubGlobEventsConfig` | excluded | legacy sink configuration kept for store diagnostics |
| `SubGlobClusterConfig` | gap | selects the future audit hash algorithm; no checker pass |
| `SubGlobNextLedgerID` | gap | no checker pass |
| `SubGlobClusterPolicy` | excluded | operational quotas and TTL |
| `SubGlobCapabilityState` | excluded | trusted deployment compatibility state |
| `SubGlobLastAppliedIndex` | gap | no checker pass |
| `SubGlobPersistedConfig` | gap | no checker pass |
| `SubGlobBloom` | gap | blocks are trusted on the restart path; no checker pass |
| `SubGlobBloomProjectionSeal` | gap | no checker pass |
| `SubTransientBackupJob` | excluded | operational backup job state |
| `SubTransientBackupJobHistory` | excluded | operational backup job state |
| `SubTransientDrainState` | gap | shutdown barrier; no checker pass |
| `SubTransientBackupPublishedDestination` | excluded | operational backup publication metadata |
<!-- checker-coverage:end -->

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
