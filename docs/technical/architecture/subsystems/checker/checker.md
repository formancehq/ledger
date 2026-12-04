# Checker

## Overview

The checker (`internal/application/check`) verifies that the data persisted in Pebble matches what the [audit hash chain](audit-chain.md) says it should hold. It is invoked **on demand** through the `BucketService.CheckStore` gRPC streaming RPC — there is no built-in cron — and emits a stream of `CheckStoreEvent`s, one per finding, plus periodic `progress` events.

Its job is to verify audit-bound business truth and the persisted projections derived from it. Operational consensus state such as native cluster policy is outside the business audit and checker; its durability and restore behavior have separate contracts. A business projection the checker does not verify is an integrity gap unless it is rebuilt or explicitly exempted by its lifecycle contract.

`Checker.Check` runs four ordered phases: `pinCheckSnapshot` pins the primary-store snapshot and reads the log head from the primary Log key; `verifyCheckAudit` verifies the audit chain and builds the business oracle even when there are no logs; `replayLogs` scans logs once, emits replay findings and progress, and derives expected state; `compareProjections` checks stored rows against that state. The replay store and primary snapshot stay open through the projection phase. This ordering is part of the streamed event contract: audit findings precede replay progress, and projection findings follow it.

## Replay memory and temporary storage

After each verified proposal commits to the ordered scratch file, the
audit replayer appends its reconstructed logs to a sequential file. The
file needs no table metadata or in-memory index; the stream retains a fixed
I/O buffer and a reusable buffer for a single log. A write or flush error
aborts the check and both scratch stores are discarded. When the audit walk
ends, the replayer releases its FSM and transfers the file to the log
cursor. During `replayLogs`, the checker advances that cursor alongside the
stored log keys and retains at most one expected log for comparison. Missing
live rows do not shift the comparison to another sequence. Only the verified
prefix can replace stored logs; after the prefix, the existing stored-log
fallback and incomplete-verification findings still apply. The checker
deletes the log file after the scan. The ledger policy and boundary passes
then stream the final rows from the
scratch store. The checker closes the result and removes the audit store on
exit.

The projection replay stores one cumulative pair per volume key. Each
delta updates the pair using unsigned 256-bit addition and writes it back
in place when the size is unchanged. Post-commit verification reads the
pair after the current log's deltas and before any proposal-boundary purge.
A read of an absent volume does not create a row. A scratch read or write
failure aborts the affected pass.

Post-commit verification keeps at most 256 stored tuple entries and
256 touched tuple entries in its inline index. For a larger transaction,
it indexes the first stored row for each tuple and the touched set on disk.
The checker still reports duplicate, missing, invalid and surplus rows.
It deletes the scratch index after each transaction, including on failure.
This bounds the auxiliary index; the enclosing log is still decoded as one
protobuf row.

Volume, account metadata, transaction and reference comparisons merge the live
and replay iterators in physical key order. Both stores sort by the same key
bytes after their fixed prefixes. The checker compares the two current rows,
including rows present on only one side, then advances the appropriate iterator.
A decodable alias cannot stand in for the expected key. This removes the
whole-projection maps from each pass. Findings within these passes now follow
key order and can be emitted before a later iterator failure; the failure
itself is still reported.

The checker owns the ordered audit replay file, write journal, page cache,
and read-through policy in `internal/application/check/auditreplay`. That
package also owns cache rotation, log spooling, and the coverage policy for
verified audit orders. It calls `state.IsolatedOrderExecutor` to run the
canonical processor and commit one proposal through a private `WriteSet`.
The executor starts with empty state and does not construct a Raft `Machine`.
Live apply continues to use its per-order coverage scopes and Pebble batches.
The replay journal stages each proposal's mutations in their original order.
The journal retains at most the configured batch budget in memory and
spills larger batches to a temporary file. Applying a staged batch reads
one mutation at a time. Temporary mutations are invisible during staging.
If applying a batch fails after a write, the file may contain partial
state. The checker invalidates and discards it instead of retrying.
Neither scratch file is reopened for recovery.

Replay publishes cache changes and records written keys while merging the
proposal, applies the staged batch, then considers a rotation. If the
merge or commit fails, verification stops and discards the scratch store
instead of retrying against the partially updated cache. Replay rotates the
cache in memory and reloads evicted values from canonical scratch rows.
It does not write cache generation rows. Replay's blocked Bloom filters
start empty and record written keys across cache rotations. A cached
tombstone shadows the disk row; a false positive can cause an extra file
read. Volume writes reload an evicted previous value before partitioning.
Scratch read errors propagate rather than being treated as missing keys.

When the canonical replay finishes, it drops its journal buffers and
write-phase page cache. The immutable result warms a separate page cache of
at most 1 MiB for policy, boundary, and signing comparisons.

The [server flags](../../../../ops/cli.md#checker-audit-replay-flags)
set the scratch page cache and batch memory budgets, the proposal count
between rotations, and the per-attribute Bloom sizes. Their names and
accepted values are unchanged. The `memtable-size` flag now controls how
much of the write journal stays in memory before it spills.

`verifyAuditHashChain` streams `AuditItem` rows through a single iterator.
The hash consumes each row's canonical header and order bytes separately.
It retains decoded items under a 4 MiB accounting budget before
authentication. If a group exceeds that budget, it drops the buffered items,
finishes hashing, and reads the group again only if the hash matches. The
checker still loads one physical row at a time and replays one authenticated
proposal at a time. Unknown hash version numbers use the same BLAKE3 hasher
instead of allocating a cache entry for each number.
The checker writes skip and saved-metadata evidence to a temporary on-disk
hash table keyed by physical log sequence. Replay reads only the evidence for
the current log. Reference claims, reference owners, first reverts and the
audit's transaction counters also use that table. It compares full keys on a
hash match and grows by streaming slots from the old directory to a new one.
Both directory files coexist on disk during growth. The projection replay
uses an ordered scratch file for the rows it joins against the primary store.
The file holds the tree links and row payloads. In memory, the checker keeps
a fixed 4 MiB page cache, bounded cursor paths and buffers for current keys
and values. A read-only scan advances in key order without searching from
the root for each row. After a local write, a cursor resumes strictly after
its last key. This lets the signing cascade remove the current child and
continue the scan even if another row reuses the deleted node.
Timeline lookups seek to a transition strictly before the log being verified.
Reconciliation removes a speculative write when the canonical replay shows the
order skipped. The account-type fold removes the superseded tail when a later
append has an earlier log sequence. The mirror high-water comparison joins the
stored ledger boundaries with audited maxima in key order. The index reuses
deleted tree nodes; replaced payloads with different lengths and deleted
payloads remain on disk until the checker removes the file. File I/O can
also populate the operating system's reclaimable page cache. The checker omits
the metadata and reference timelines when no audited order opts into the
corresponding skip reason. For idempotency,
it opens a temporary file only when the snapshot has frozen rows. The
checker writes their (key hash, creation time) pairs in physical order to
40-byte slots. It searches those slots for each verified audit outcome, then
appends the payload and updates its slot. Only the 257 hash-prefix positions
and fixed I/O buffers stay in memory, alongside the current outcome. Expired
outcomes absent from the snapshot take no space in the file. The comparison
streams the file in snapshot order and removes it when the audit phase ends.

The log replay stores transaction existence and reversion as sparse words in
the replay store and caches one word per set. The reversion comparison joins
the persisted and replayed words by ledger and index; it does not allocate
memory for gaps in transaction IDs. Stored and audit-derived exclusion tuples
also go to the replay store. Each tuple has at most one row per source, and
the comparison reads the two sources in key order. The volume pass looks up
audit-derived exclusions to detect a surviving row after a replay purge.

`BucketService.CheckStore` allows at most one active check per node and rejects
concurrent calls with `ResourceExhausted`. The checker opens the projection
replay store before the audit walk and keeps it through comparison. Budget
temporary disk for both replay stores and, during the audit walk, the
idempotency index. A check reads a consistent primary store snapshot and
does not write to the primary store.

The checker creates these files in the server's temporary directory
(`TMPDIR` on Linux, or `/tmp` when unset). Use a disk-backed filesystem
with room for both stores and any temporary file growth. Putting this
directory on tmpfs charges the growing scratch files to memory.
On a disk-backed filesystem the kernel can still cache scratch pages
and charge them to the container; process RSS does not measure that cache.

The checker still has workload-dependent memory costs:

- Both signing registries and the canonical replay's signing cascade queue
  are on disk. The checker writes each discovered descendant at its traversal
  position and commits the link from the log sequence together with the
  scratch log. It applies the accepted signing changes in batches of at most
  256 mutations and compares every descendant in order. The primary log
  still contains every descendant ID and can grow even at a fixed input size.
  For a large revoke log with one payload variant, the checker walks those
  IDs directly in the encoded value. It does not allocate a decoded list.
  Other protobuf encodings use the general decoder.
  The checker uses the split format starting at storage
  schema 4. It reads ordered fragments of at most 16 KiB, checks that their
  owner is a split log, and rejects missing or surplus fragments.
- On the legacy layout, the ledger policy check decodes each `LedgerInfo` row
  in full. Adding account
  types one at a time grows the map in that row even at a fixed proposal size.
  Pebble's iterator returns an entire stored value, including for lazy values.
  Decoding protobuf fields incrementally after that fetch still requires the
  whole physical value in memory. With schema 4, the checker compares field
  rows directly against replay without reconstructing the maps.
- The two replay files do not add Pebble table metadata. Reading the
  primary snapshot can fill the node's shared Pebble block cache up to its
  configured capacity. Pebble also keeps metadata for the live primary
  store and creates one iterator per overlapping L0 sublevel for a
  primary scan. These costs depend on the layout and compaction state of
  the primary store. The Go runtime can retain idle heap pages after GC.
  Measure these effects separately from the replay's live Go heap.
- The checker uses one consistent primary snapshot. Its main audit, log,
  and projection scans renew their Pebble iterators after at most 16,384
  visited positions. The next iterator resumes after the previous row at
  the same snapshot sequence. Closing the old iterator releases its
  reference to the files it held before compaction. For split signing logs,
  the checker closes the outer log iterator before it streams the cascade.
  The fragment scan renews its iterator on the same row limit, and the log
  scan resumes after the owning log. Exhausted cursors also release their
  read state, even if a later probe may seek back into the same snapshot.
  The snapshot still
  protects any versions needed to serve that sequence, and the position
  limit does not impose a time limit on a stalled scan.
- On the legacy layout, the transaction comparison reads the complete primary
  transaction value, whose metadata can grow across many small proposals.
  Schema 4 stores one row per field. The checker compares those rows in order
  with one primary field cursor shared across transaction owners, and checks
  that every field row belongs to a split transaction owner.
  Postings remain in the primary transaction header.

To evaluate memory changes, measure peak live Go heap, process or container
peak, temporary disk peak and time to the end of the stream. Keep the replay
settings and maximum input proposal size fixed while varying history and
projection size. Include a large value derived from many small proposals as
well as many small rows. Measure client latency and committed throughput
separately under the same offered load.

## Replay projections on disk

`numscriptProjection` writes content and latest pointers to the projection
replay store. Saves may arrive out of version order: the latest pointer moves
only when the new version is greater. The ledger deletion replay removes both
keyspaces with a range tombstone. The index registry uses the same store for
creation, removal and ledger deletion, and compares membership, ledger name
and index ID. It does not derive index builder progress or secondary index
contents.

Ledger liveness and deletion evidence use a separate scratch keyspace; the
last ledger is cached for sequential reads. Query checkpoint records and
ledger metadata are also folded into scratch rows. The checker joins each
projection with its stored counterpart in physical key order. It retains
only the current rows, so an alias cannot satisfy a canonical row, and an
iterator error cannot be mistaken for an absent row.

The log replay stores account types individually. During ephemeral purge it
scans a ledger's definitions in name order and compiles one definition at a
time. It retains only the best match and preserves the existing specificity,
pattern length and name ordering rules. A ledger deletion removes all its
definitions; an account-type read failure aborts purge simulation.

The canonical audit replay also validates postings and classifies transient
volumes one account type at a time. It does not retain a compiled list for
the whole ledger. Equal-rank matches still break ties on the type's map key,
and strict enforcement reports the first unmatched address in proposal order.
It stores one scratch row per account type instead of embedding the rules in
the replayed `LedgerInfo`. Earlier accepted orders in the same proposal
overlay the committed rule rows. The replay commits those changes with the
logs, and skipped or rejected orders cannot update the rules. The policy
verifier checks each primary copy against these scratch rows. The replay
stores metadata schema declarations separately by ledger, target and field.
Index creation reads the effective field, including changes earlier in the
same proposal. With the fragmented schema, the verifier reads each copy's
shell and compares one field at a time. It checks row counts and rejects
orphaned fields. It still reads each primary `LedgerInfo` in full under the
legacy schema, which remains the current startup format.

The purge buffer keeps at most 256 postings and 64 KiB of encoded posting
and ledger data in memory before switching to scratch rows. It retains
ledger, account and posting first-touch order. Volume decisions still run
at the same proposal boundary, after the post-commit snapshot check. The
scratch buffer is cleared after the flush. A long range without an audit
boundary no longer keeps all of its postings in memory.

The isolated executor reads signing identity and sorted committed child edges
from its own scratch store. Staged proposal changes overlay those edges
in proposal order. The checker holds explicit updates
and references to disk queues during processing. It commits the log mapping
with the normal scratch writes, then applies the signing journal in bounded
batches. It exposes the result only after all batches and queue cleanup
succeed. If a batch fails after commit starts, the checker invalidates and
discards the disposable replay rather than exposing partial results.
Live Raft apply keeps its in-memory
signing key store.

The isolated executor reads committed query checkpoint presence from its own
scratch store. Staged saves and deletes take precedence during a proposal.
A read error aborts the proposal before it writes replay rows. Live Raft
apply still uses the in-memory checkpoint index; the checker does not alter
the persisted checkpoint layout or the replicated policy.

## Surface

`misc/proto/bucket.proto`:

```proto
rpc CheckStore(CheckStoreRequest) returns (stream CheckStoreEvent);

message CheckStoreEvent {
  oneof type {
    CheckStoreError    error    = 1;
    CheckStoreProgress progress = 2;
  }
}
```

The request is empty. The checker verifies the cluster state in the phases
above and streams findings as it detects them. A hash mismatch truncates the
verified audit prefix; see the ordering rule below for how later phases use
that prefix. The checker reports read failures; the ordered projection
comparisons report iterator failures as findings and stop comparing that
projection.

Entry point: `NewChecker(...).Check(ctx, callback)` (`Check()` in `internal/application/check/checker.go`). The checker takes a single Pebble read handle (`store.NewReadHandle()`) on the **main store**, so every pass observes a consistent point-in-time snapshot of it.

## The verification passes

Each pass takes a persisted projection, re-derives the expected value by replaying the audit chain, and emits a `CHECK_STORE_ERROR_TYPE_*` event on divergence.

| # | Pass | What it verifies | Re-derivation source | Error type on divergence |
|---|------|------------------|----------------------|--------------------------|
| 1 | `verifyAuditHashChain` | The audit chain itself (every entry's hash equals the recomputed hash from header + items + prev_hash) | `HashGenerator.Compute` (see [audit-chain.md](audit-chain.md)) | `HASH_MISMATCH`, `SEQUENCE_GAP` |
| 2 | `compareVolumes` | Per-`(ledger, account, asset, color)` volume rows in the attribute store (each color bucket is its own row) | `ReplayLedgerLog` + `ApplyPostings` over the audit-chain-bound orders | `VOLUME_MISMATCH` |
| 3 | `verifySavedMetadataAgainstAuditedOrder` + `compareMetadata` | `SavedMetadata` log payloads, then account/transaction metadata attribute rows | Exact payload from hash-bound `SaveMetadata` / mirror orders, then replay of the verified log stream | `METADATA_MISMATCH` |
| 4 | `compareTransactions` | Per-transaction state (postings, timestamp, metadata, reverted flag, fabricated/system) | Replay of `CreatedTransaction` / `RevertedTransaction` / metadata orders | `TRANSACTION_UPDATE_MISMATCH` |
| 5 | `checkReversionInvariants` | Log-stream consistency: each transaction is reverted at most once, and reverts target transactions that exist | Replay-derived revert flags | `REVERTED_MISMATCH` |
| 6 | `compareExclusionProjections` | `AppliedProposal.TransientVolumes` and `LedgerLog.PurgedVolumes` agree with what `SimulateEphemeralPurge` would have produced | Replay + `SimulateEphemeralPurge` | `EXCLUSION_RECORD_MISMATCH` |
| 7 | `compareIdempotencyOutcomes` | Frozen idempotency outcomes in `SubIdempKeys` match the outcome of the chain-bound `AuditSuccess` / `AuditFailure` that wrote them | Scratch outcome index built during `verifyAuditHashChain` | `IDEMPOTENCY_MISMATCH` |
| 8 | `compareIndexes` | `SubAttrIndex` registry matches the set derived from `CreateIndex` / `DropIndex` / `RemovedMetadataFieldType` / `DeleteLedger` logs (presence + identity only) | Replay of the index-affecting log types | `INDEX_MISMATCH` |
| 9 | `compareMirrorV2LogID` | Stored `LedgerBoundaries.last_mirror_v2_log_id` **equals** the max audited `MirrorIngest.v2_log_id` per ledger (full equality) | Audit chain (`recordMirrorIngestMutations`) | `MIRROR_V2LOGID_MISMATCH` (any divergence) |
| 10 | `reversionProjection.compare` | Stored reversion bitsets (`ZonePerLedger`/`SubPLReversions`, the rows the already-reverted gate reads) equal the audit-derived reverted set, both ways; stored rows for non-live ledgers and malformed or noncanonical physical keys are flagged | Replayed `RevertedTransaction` logs | `REVERTED_MISMATCH` |
| 11 | `compareNumscripts` | `SubAttrNumscriptContent` immutable version entries and `SubAttrNumscriptVersion` latest pointers (the greatest stored semver) match the saved versions | Replay of `SavedNumscript` / `DeleteLedger` logs | `NUMSCRIPT_MISMATCH` |
| 12 | `signingVerifier.compare` | The `SubGlobSigningKey` rows (public-key bytes + `parent_key_id`) and the `SubGlobSigningConfig` require-signatures flag, compared in both directions | Fold of the chain-bound `RegisterSigningKey` / `RevokeSigningKey` / `SetSigningConfig` orders over the audit range | `SIGNING_KEY_MISMATCH`, `SIGNING_CONFIG_MISMATCH`, `SIGNING_VERIFICATION_INCOMPLETE` |
| 13 | log key/value sequence agreement | Each `Log` row's `sequence` field equals the sequence encoded in its Pebble key. Log rows are not hash-bound, and `query.ReadLastSequence` reads the value's field, so a single edited field used to resize the whole run; the checker no longer reads it at all (see [Stored log bounds](#stored-log-bounds)). The row is reported **and still replayed** under its key sequence: the field is not an input to replay, so the divergence is one finding rather than the head of a cascade | The Pebble key, which every projection is keyed on | `LOG_SEQUENCE_MISMATCH` |
| 14 | `logBoundsVerifier.compare` | The stored `Log` KEY sequences agree with the range the audit chain accounts for, in **both** directions and **independently**: a deleted log **tail**, which the interior gap scan of pass 1 cannot see, and rows above everything the audit produced. Bounds the audited interval from **above only** — its lower end is pinned in the log loop, which reports a row at reserved key sequence 0 (a position `NextSequenceID` never allocates, and one no other pass can see) | Union of the chain-verified `AuditSuccess` `[min_log_sequence, max_log_sequence]` ranges, each validated against its own entry's chain-verified `AuditItem` sequences | `SEQUENCE_GAP` (tail), `LOG_UNAUDITED`, `LOG_VERIFICATION_INCOMPLETE` |
| 15 | `ledgerPolicyVerifier.compare` | Canonical `SubAttrLedger` and global `SubGlobLedgerInfo` rows, each keyed independently: presence, name, schema, account types, default enforcement, mode, mirror source and deletion timestamp | Ledger policies exported from the isolated audit replay of successful chain-verified audit proposals | `MISSING_LEDGER`, `UNAUDITED_LEDGER`, `SCHEMA_MISMATCH`, `ACCOUNT_TYPE_MISMATCH`, `DEFAULT_ENFORCEMENT_MODE_MISMATCH`, `LEDGER_INFO_MISMATCH` |
| 16 | `compareBoundaries` | Stored `LedgerBoundaries.next_transaction_id` and `next_log_id`, including missing and surplus rows | Final boundaries exported from the existing isolated audit replay of successful chain-verified audit proposals; comparison requires a complete replay | `BOUNDARY_MISMATCH` |
| 17 | Audit-item physical identity and membership | Every retained item has an exact canonical key, nonzero parent sequence, an existing parent with matching sequence identity, and matching item order index, including zero-log items | Independent scan of the entire `AuditItem` prefix on the pinned primary snapshot; parent membership is structural evidence only | `HASH_MISMATCH` |

The query-checkpoint projection comparison also checks
`SubGlobNextQueryCheckpointID` and `SubGlobQueryCheckpointSchedule` against the
audited log fold. The allocator starts at 1 and advances past every created ID,
including checkpoints later deleted. The schedule starts empty; set replaces it
and delete clears it. Both comparisons use the same pinned primary snapshot and
emit `QUERY_CHECKPOINT_MISMATCH` before a clean check can be reported. They do
not rewrite IDs or schedules; the existing audit rebuild retains their fold.

Notes:

- **Account metadata and transaction projection keys must decode.** A surplus row with a valid protobuf value but a malformed canonical key emits `METADATA_MISMATCH` or `TRANSACTION_UPDATE_MISMATCH`, respectively. The event includes the raw key and decoding error; identity fields remain unset because partial decoding is not authoritative. Each malformed key counts as an error, and checking continues over the remaining rows.

- **`compareIndexes` covers presence + identity** (`IndexID` match), **not `IndexVersionState`** — that state is by design local and may legitimately differ across nodes mid-rewrite (see [indexer / indexes.md](../indexer/indexes.md)).
- **`compareIndexes` requires canonical registry keys.** A stored key must equal the canonical encoding of the `IndexKey` it decodes to. Decoding stops at the first NUL of the fixed-width ledger-name padding, so a key with nonzero bytes after it decodes to a valid logical key while canonical point lookups miss the row. Such a row emits `INDEX_MISMATCH` with the raw key and never satisfies an expected entry, so the audit-derived registration is also reported missing. The check runs before the bucket-scoped skip because it needs no audit oracle.
- **`reversionProjection.compare` requires canonical reversion-word keys.** The shared `query.ScanReversionWords` decoder accepts only the exact word-key length and the canonical encoding of the decoded ledger name and word index. A padded ledger-name alias is reported as a malformed `REVERTED_MISMATCH` and cannot satisfy an audit-derived revert. The checker also rejects indexes outside the transaction ID range. Recovery uses the same canonical decoder and skips aliases before populating its bitset, so an alias cannot overwrite a canonical word; incremental rebuild rejects malformed checkpoint rows.
- **`compareIndexes` decides membership from the physical key alone.** Every production writer sets `Index.Id`, so a stored value without one is malformed identity. At a surplus ledger-scoped key it is reported as having no matching `CreateIndex`; at an audited key it is reported as `Id` drift. Only the bucket-scoped key exemption skips a decodable row.
- **`compareIndexes` has no unmatched-row tolerance.** An unmatched stored registry entry is a mismatch against the replayed registry.
- **`numscriptProjection.compare`** re-derives both numscript projections from the audit chain. The library is immutable and append-only: a `SavedNumscript` writes an immutable content entry and advances the per-name latest pointer to the greatest stored semver (versions may be saved out of order). It catches altered/missing/extra content and a latest pointer that is not the greatest saved semver. A stored row the replay never produced is flagged as surplus.
- **Physical key identity:** ledger metadata and both Numscript projections compare each decoded key's re-encoding with its stored bytes before using it as evidence for an expected row. In particular, a nonzero byte after the first NUL in the fixed-width ledger-name padding cannot stand in for the canonical row. The checker reports both the alias and the missing canonical row in physical key order. This adds one linear comparison per scanned row and does not change the persisted key format or normal readers.
- **`compareIdempotencyOutcomes`** consumes a side-effect of `verifyAuditHashChain` (the scratch outcome index). The two are coupled by design — re-deriving the idempotency outcome means re-walking the chain anyway. `signingVerifier` is coupled the same way: its live-range fold rides inside the chain walk, which already classifies entries as successful or failed, rather than iterating the audit range a second time.
- **`compareMirrorV2LogID` is a full equality check.** The FSM enforces a contiguous applied prefix (`processMirrorIngest` rejects any `v2LogId` gap with `ErrMirrorV2LogIDGap`), so at rest the stored EN-1550 high-water mark must be exactly `max(audited v2_log_id)`. Any divergence is flagged: `stored > max` claims a source log the audit never recorded; `stored < max` means the projection lost applied ground. A never-mirrored ledger has stored `0` and max `0` → equal → clean. There is no legacy/no-backfill leniency — pre-field clusters are unsupported. The comparison is driven from the **union** of stored boundary rows and audited-mirror ledgers, so a mirror ledger whose `Boundary` row is absent while it still has audited ingests (audited max > 0, no row) is treated as stored `0` and flagged — not silently skipped. The absent-row branch is suppressed only for a ledger audited as **deleted** (a `DeleteLedger` log replayed in the verified range, `deletedInReplay`): the DeleteLedger apply legitimately removes the boundary row, so its missing row is expected. Present-row equality still applies to every ledger.
- **Order matters**: `verifyAuditHashChain` runs first among the chain-derived
  passes. A hash break emits `HASH_MISMATCH` and stops the audit walk at the
  verified prefix. Log replay continues: it uses the reconstructed log for
  each sequence with a verified expectation and falls back to the stored log
  otherwise. Passes that need a complete audit or replay report incomplete
  verification or skip their final-state comparison, according to their
  coverage contracts.

### Signing keys and signing config

Two projections sit under the Global zone (`0x06`) and are verified together by `signingVerifier` (`internal/application/check/signing.go`):

- **`SubGlobSigningKey`** (sub `0x04`) — one row per registered key, keyed `[0x06][0x04][keyID]` and valued `[publicKey 32B][parentKeyID variable]`. A root key stores a bare 32-byte value; anything shorter than 32 bytes cannot be decoded at all.
- **`SubGlobSigningConfig`** (sub `0x05`) — a fixed 2-byte key holding a single `0x01` / `0x00` byte, the cluster-wide require-signatures flag. An absent row decodes as `false`.

They matter because `state.Recovery` (`internal/infra/state/recovery.go`) loads them straight into the runtime key store and the `requireSignatures` gate, and admission consults both to accept or reject every write. A row edited on disk therefore changes **who may write** — and before EN-1515 `CheckStore` reported such a store healthy.

**The expectation comes from chain-bound orders and nothing else.** The fold decodes `AuditItem.SerializedOrder` — the business-intent bytes whose entry hash `verifyAuditHashChain` has already verified — and dispatches the `RegisterSigningKey`, `RevokeSigningKey` and `SetSigningConfig` variants of `SystemScopedOrder`. `LogPayload` rows are never consulted (signing orders produce no ledger log), and only orders carried by **successful** entries are folded: a rejected order left no trace in the projection, so folding it would manufacture a divergence. Historical unmarked registrations are upserts, matching legacy FSM replay. Capability-marked registrations reject an existing ID with `SIGNING_KEY_ALREADY_EXISTS`; the rejected order has no projection effect and is not folded. Revoking an ID before registering it again permits reuse. Folding successful orders in sequence models both historical upserts and strict creation.

The expectation is **never** seeded from the live projection: a projection seed would verify old, never-touched keys against a copy of themselves. The audit chain is the only source.

**Row absence is the only representation of revocation**, so the comparison runs both ways. A stored key with no audited registration is a finding (injected, or an audited revocation the store lost); an audited key missing from the store is equally a finding (a revocation the audit never recorded). Public keys are compared with `bytes.Equal`, parents by string equality, and each diverging field emits its own event so a row tampered twice does not lose half its evidence. An undecodable row is reported in its own right; it also reads as absent below, which is two symptoms of one corruption rather than a duplicate.

**Cascade descendants are re-derived, never read back.** A `RevokeSigningKey` with `cascade` set removes the target plus every key reachable from it through the *expected* parent edges, using a scratch queue. The log's own `cascaded_key_ids` is deliberately ignored: re-deriving the cascade is the entire point of the pass, and trusting the recorded list would let a tampered projection justify itself. Traversal *order* is irrelevant — the comparison is over the final key *set* — so the walk deliberately does not reproduce the FSM's ordering (`WriteSet.GetSigningKeyChildren` returns sorted committed children followed by the proposal's pending ones in slice order, an implementation detail the checker must not couple to).

The set of *edges*, however, is load-bearing, and this is the one place the cascade must follow the FSM closely. `GetSigningKeyChildren` resolves every key to the parent its **latest** registration named: it folds the proposal's `pendingSigningKeyUpdates` over the committed key store **in slice order**, the last entry for a key ID winning. That is the same sequence `WriteSet.Merge` replays into Pebble and the runtime key store. Current cross-cluster restore copies that persisted state from a complete checkpoint.

The independent signing fold keeps one scratch row per expected key and one edge per current parent and child. An upsert removes the old edge. The fold applies orders in the same sequence as the FSM, so these edges already represent the effective state. Two consequences inside one proposal, both from "the last registration decides":

- a key revoked earlier in the proposal and then **re-registered** under the revoke target **is** cascaded — the registration supersedes the removal, so the key is back in the subtree when the walk runs;
- a key **reassigned** by a historical unmarked registration, or revoked and registered under a new parent in a strict proposal, is cascaded according to where its new parent sits. The old edge is gone, but the walk is transitive, so a new parent that is itself inside the revoked subtree still carries the cascade to it; only a parent the walk never reaches takes the key out of range.

A proposal boundary changes neither answer: the same ordered operations yield the same surviving key set whether they are submitted as one signed batch or several.

This replaced an order-blind model (EN-2011) in which `GetSigningKeyChildren` unioned the committed children with every pending addition whose parent matched — superseded ones included — and filtered both through a `pendingRemovals` set built over the whole slice with no ordering awareness. `revoke(X)` + `register(X under P)` + `cascade-revoke(P)` in one proposal then left `X` in the store with a working replacement key, while the same three operations in separate proposals removed it. The checker mirrored that asymmetry with three per-proposal maps — `proposalParents`, `proposalEdges` and `proposalRevoked`, seeded by `beginProposal` — and all of them went with the defect. Do **not** reintroduce a position-blind read of the pending slice on either side: the write path has always been ordered, and a read that is not is what the two disagreed about.

The fold removes a child's incoming edge when it queues the child. No other parent can name that child, so this prevents a revisit without keeping a visited set in memory. This matters because historical registrations can create parent cycles. Revoking a missing parent still walks any children that name it.

Signing state has no TTL — a registered key stays authoritative forever — so the fold covers the whole audit history, which is permanent in the primary store. It must **not** be optimised by caching the folded state into a persisted projection: that would reintroduce exactly the circularity that ruled out projection seeding, verifying the signing rows against a value derived from the signing rows.

The checker joins stored and expected rows in physical key order. It writes any findings to scratch keyed by class and key ID, then emits them in that order. This preserves deterministic ordering without accumulating findings in memory:

| Error type | Emitted for |
|------------|-------------|
| `SIGNING_KEY_MISMATCH` | An injected, missing, re-parented or byte-altered key row, or a row too short to decode |
| `SIGNING_CONFIG_MISMATCH` | The stored require-signatures flag differs from the value the audited `SetSigningConfig` orders derive |
| `SIGNING_VERIFICATION_INCOMPLETE` | The audit fold was cut short by a hash chain break, so signing orders past the break are unread |

`SIGNING_VERIFICATION_INCOMPLETE` marks a **partial result, not a failed check**, and its absence is what makes a silent pass meaningful.

**Incomplete coverage suppresses the key and config comparisons.** A truncated fold leaves the expectation a *prefix* of the real history, which is unsound in both directions: a revoke in the unread part leaves its key expected (read as missing from the store), and a register in it leaves its row unexpected (read as injected). Both are false positives against a healthy store, so the run reports only that it could not verify. Suppressing detection for that run is the honest outcome; claiming a mismatch that cannot be substantiated is worse than admitting the gap. The malformed-row class stays outside the suppression: a row too short to decode is a fact about that row and needs no audit oracle.

**A hash chain break truncates the fold.** `verifyAuditHashChain` emits `HASH_MISMATCH` and returns early at each of its three non-error exits — an entry carrying embedded items in its persisted value, a header that cannot be re-hashed, a computed hash that differs from the stored one — so `Check()` can still surface the other projections. The signing fold runs inside that same loop, so it stops at the break. Each exit therefore calls `signing.markLiveTruncated()`. The contrast with the other outputs of that walk is the point: `expectedSkippable` and the chain-bound maps are consulted *per log sequence*, so an absent entry simply yields no expectation, whereas the signing comparison is over whole key **sets** in both directions — a prefix reports every registration past the break as injected and every revocation past it as a lost row, piling false positives on top of the one event that describes the store's actual problem. A new early exit added to that walk must mark the fold truncated.

**The fold is bounded by the entry's fresh-log window.** Items are folded only when `success.MinLogSequence <= AuditItem.LogSequence <= success.MaxLogSequence` — the same discriminant `collectExpectedSkippable` uses, and sound because those two fields are computed only over freshly-created logs, never over reference sequences. On stores upgraded from before state commit `f9ee1e829`, a per-order idempotency replay persisted the *referenced* log sequence into `AuditItem.LogSequence`, so a successful entry can carry an item pointing back at a log an earlier entry already folded. Re-applying it replays that order out of sequence: register(K) at log 5, revoke(K) at log 10, then a reference back to log 5 puts K back into the expected set and reports a false `SIGNING_KEY_MISMATCH` against a healthy store. The individual orders are idempotent — register upserts, revoke deletes — but the *ordering* is not, so idempotence is not an argument for dropping the window. Duplicate-sequence items inside the window need no dedup, unlike the `nextTxID` fold: they carry the same order, and upsert, delete and assign all converge when applied twice.

Public-key **bytes never appear in an event message**. The key ID plus the name of the diverging field identifies the problem completely, and the material is sensitive-adjacent.

**The pass runs whatever the log count.** There is no early return for a store that holds no logs: EN-1526 removed the `lastSequence == 0` branch that used to short-circuit `Check()` before the replay, and every pass now runs on the single normal path. Signing is not per-ledger, so skipping it over a log-less store would be wrong anyway: the projections are cluster-global and such a store can still hold `SubGlobSigningKey` rows. Because every successful signing order writes a log — `processOrder` assigns each returned payload a global sequence — a store with no logs *proves* the audit registered no key, so the expectation is legitimately empty and every stored row is unaudited by construction. Reporting clean there would leave an injected key on a freshly bootstrapped cluster undetected, which is precisely the tamper class this pass exists to catch. The same reasoning carries the query-checkpoint comparisons.

### Stored log bounds

The log stream is the one dataset that is neither hash-bound nor re-derivable: a `Log` row's content is a projection of the orders in its audit entry, but the *set of positions* the stream occupies is stated nowhere except in the audit success ranges. `logBoundsVerifier` (`internal/application/check/log_bounds.go`) closes that gap by comparing the highest stored log KEY sequence to the highest sequence those ranges account for.

**The interior gap scan cannot see a deleted tail.** Pass 1's scan fires when a sequence is missing *between* two surviving rows, so it needs a surviving row above the hole — and, since the row closing a hole is what makes the claim "these positions held rows" evidence rather than guesswork, a surviving row *inside the audited range*. A row above the bound closes nothing: the run beneath it is the audited tail, which this pass owns. That split is also what keeps the scan honest about positions the FSM never allocated, and it emits **one event per contiguous run** rather than one per position, so a single row forged at a high key cannot make the run enumerate the range beneath it. Drop the top *N* rows instead and there is none. Nothing else notices either: a cross-cluster restore that loses the tail rebuilds every projection from the surviving prefix, so volumes, transaction states, boundaries and the reversion bitsets all agree with the logs that are left, and the whole run reports nothing. That is the failure mode this pass exists to catch, and it is a correctness bug in a restore path far more than a tampering scenario.

**The premise: the audited log ranges are one contiguous interval from 1.** Over a chain-verified range, the union of `[success.min_log_sequence, success.max_log_sequence]` across the successes with `max > 0` is contiguous and starts at sequence 1, so its upper end is the expected highest stored key. The producer side is what makes this hold:

- Log sequences have exactly **two** producing call sites, both in `RequestProcessor.ProcessOrders` (`internal/domain/processing/processor.go` — the skip-log path and the normal-log path). Both allocate through `Scope.IncrementNextSequenceID`, a plain `+1`, and both fold the allocated id into `OrdersResult.Min/MaxLogSequence` in the same statement block, so no allocation escapes the range it is reported in.
- A **no-log outcome** — today an idempotent mirror replay, or a historical `SetClusterPolicy` order re-proposal at the applied revision — returns *before* allocating, so it consumes no id. A proposal whose orders all take it succeeds and writes a success entry declaring `[0, 0]`. This is **not** the proposal-level idempotency-key replay of the bullet below, which never reaches the audit path at all.
- A **failed proposal** never reaches `WriteSet.Merge`, which is the only place `FSMState.NextSequenceID` is advanced (`internal/infra/state/write_set.go`); `WriteSet.Reset` re-seeds the counter from FSM state per proposal, so the ticked ids are discarded and the next proposal reuses them. The failure entry it writes carries no success range at all.
- An **idempotent proposal replay** returns the recorded outcome without running the pipeline: no new log, no audit entry (`internal/infra/state/machine.go`).
- The **per-order overlay** used by skippable orders never allocates a log sequence — `ProcessOrders` allocates on the parent scope — so a dropped overlay leaks no id.

A hole or an inversion in those ranges is therefore unreachable by contract. Per invariant #7 it is not swallowed: the pass emits one `LOG_VERIFICATION_INCOMPLETE` whose message starts with `invariant:` and names the offending entry, then suppresses every bound derived from the premise that just failed. `Check()` still returns without error — reporting and continuing is the checker's contract.

**Incomplete coverage suppresses the comparison**, on the same grounds as the signing pass. A bound derived from a *prefix* of the history is unsound in both directions: every surviving log above the break reads as unaudited, and on a store whose tail really is missing the gap the partial bound reports is arbitrary. So a chain break (each of `verifyAuditHashChain`'s three non-error exits calls `folds.markLiveTruncated()`, which marks the signing and log-bound verifiers together — they share one suppression contract, so a break must suppress all of them or none) or a failed contiguity or item-coverage premise reports coverage and compares nothing. Exactly one such event is emitted, never one per sequence — the event flood is what sank the first attempt at this pass.

**The stored side is read off the Pebble KEY, never `query.ReadLastSequence`.** That function reads the value's `sequence` field, which is not hash-bound and whose divergence from the key is itself a finding (`LOG_SEQUENCE_MISMATCH`, pass 14) — a bound taken from it could be moved by the same edit it is meant to catch. `Check()` reads the head once, off the key of the last `Log` row, and that **one** value sizes the progress total and feeds this comparison; the value's field is no longer read anywhere in the run. Row positions are recorded *before* the row's value is examined, so a row reported as `LOG_SEQUENCE_MISMATCH` counts as a position the store occupies, and is replayed under that position like any other row.

**The log iterator's upper bound is the successor of the `[ZoneHistory][SubHistoryLog]` prefix**, not an eight-byte `0xFF` run. Pebble's `UpperBound` is exclusive, so the `0xFF` form — the former `dal.MaxUint64Bytes` — is byte-identical to the key of the row at `math.MaxUint64` and excludes exactly that row: a row planted at the top of the key space would be invisible to the one pass built to see planted rows, the mirror of the reserved sequence 0 hole below. The rule now lives in the key layer as `dal.PrefixUpperBound` / `dal.ZonePrefixUpperBound`, and every sequence-keyed scan in the store uses it — see [the range-bound contract](../storage/range-bounds.md).

**The two divergences are independent findings, not two branches of one choice.** A store can have lost its audited tail *and* hold a planted row above the bound at the same time. An earlier shape of this pass switched on a single stored head, and the planted row selected the unaudited branch: the `SEQUENCE_GAP` naming the real missing tail disappeared, so one forged row hid the exact restore failure the pass exists to catch. The tail is therefore measured from the highest row still *inside* the bound, which no row above it can move, and both events are emitted when both hold.

Each divergence is reported as **one aggregated event**, not one per sequence: a truncated or injected tail can be millions of rows. The two counts are derived differently, and the asymmetry is load-bearing — on the missing side the count is the width of the interval, because the chain proves the FSM allocated every position in it; on the unaudited side there is no such proof, so the count is the rows actually observed. Reporting the width there would over-count a sparse injection and claim its empty positions hold unaudited rows.

**The declared range is checked against the items that produced it.** `AuditSuccess.{min,max}_log_sequence` and `AuditItem.log_sequence` are two hash-bound statements about the same apply; the hash proves each was persisted as supplied, not that they describe the same thing. Trusting the header alone made a chain-valid success declaring `1..4` with no items at all an oracle for four `Log` rows no order ever produced, and the whole run reported nothing. `observeSuccess` therefore requires the **distinct** item sequences falling inside `[min, max]` to be exactly `{min, …, max}`. Stated over distinct in-range values so it does not fire on the three legitimate shapes that are not one-item-per-position: an item at `log_sequence` 0 (the no-log outcome inside an otherwise log-producing proposal — which is also why `order_count` is not compared to the item count), an item below `min` (a legacy pre-`f9ee1e829` back-reference, filtered on the same window the signing fold uses), and two items sharing one in-range sequence. The range itself is never walked: a forged entry can declare `1..MaxUint64`, so the check iterates the items, whose cost is bounded by rows that exist.

**`logBoundsVerifier.compare` bounds the interval from above only; its lower end is pinned in the log loop.** The interval the premise describes is `[1, expectedMax]`, and the comparison checks the stored head against `expectedMax` alone — a `Log` row at sequence 0 moves neither side of it. On a store whose real head is *N* the head stays at *N*; on a store where the forged row is the only one, stored and expected heads both read 0, indistinguishable from an empty store. The interior gap scan of pass 1 cannot see it either: that scan is seeded at `expectedSeq` 1 and never looks beneath it, and the row's own `sequence` field can agree with its key, so pass 14 stays silent too. Sequence 0 is nonetheless a position no proposal can allocate — `NewFSMState` seeds `NextSequenceID: 1` (`internal/infra/state/fsmstate.go`), recovery only ever raises it, and `observeSuccess` pins the first audited range's minimum at 1 — so the row is unaudited by construction. The log loop therefore reports a row at key sequence 0 as `LOG_UNAUDITED`, read off the key and emitted *unconditionally* — independently of the audit fold, which has already run by then: a row at 0 is unaudited whether or not the chain verified. The row is still replayed, on the same grounds as a divergent `sequence` field (pass 14).

| Error type | Emitted for |
|------------|-------------|
| `SEQUENCE_GAP` | The highest stored row *inside* the audited bound is below that bound — a deleted tail. `log_sequence` is the first missing sequence; the message names the whole missing range and its row count. Pass 1 emits the same type for an interior hole, one event per contiguous run, naming a single sequence when the run is one long |
| `LOG_UNAUDITED` | A `Log` row at a position no audited proposal produced. Two shapes: one or more rows sit *above* the audited bound (one aggregated event naming the range searched and counting the rows actually found in it), or a row sits at reserved sequence 0 (one event carrying `log_sequence` 0, since keys are unique and that reserved position holds at most one row — its message names `log sequence 0`, not a range) |
| `LOG_VERIFICATION_INCOMPLETE` | The bound could not be derived: a hash chain break, an inverted or discontinuous success range, or a success range its own chain-verified items do not account for |

A success entry with `max_log_sequence == 0` carries no freshly created log (an all-idempotent replay, or a proposal whose orders produced none). It neither advances the bound nor interrupts the interval. A history of nothing but rejected proposals has no success range at all: expected and stored bounds are both 0, which is clean.

The comparison runs after `compareMirrorV2LogID`, once the log loop has established the stored head.

The chain cannot detect every truncation on its own — a *coordinated* deletion of both the top logs and the top audit entries leaves a store whose chain verifies as a valid prefix. See the [coordinated-truncation limitation](audit-chain.md#limitation--coordinated-tail-truncation-is-not-detectable) for why, and for what this pass does and does not claim.

## Replay machinery

If a chain break or invalid success range suppresses replay, order-derived
account metadata from a referenced, conflict-skippable `ExecuteNumscript` cannot
establish whether the execution ran or was skipped. For affected keys,
`METADATA_NOT_FOUND` skip checks still validate the audited reason and target/key
context, but defer the presence
verdict for the rest of that check. The original integrity finding remains;
the checker does not add a speculative `INVALID_SKIP`.

Three building blocks under `internal/domain/replay/`:

| Function | Purpose |
|----------|---------|
| `ReplayLedgerLog` | Forward iteration over `LedgerLog` rows for a single ledger; dispatches each payload to a `Writer` interface that the caller implements per-pass (volumes, metadata, transactions, etc.). |
| `SimulateEphemeralPurge` | Re-runs the ephemeral-purge calculation the FSM applied at proposal time: which volumes that were touched by transient accounts must be purged from the live state and accumulated as exclusions. Used by `compareExclusionProjections`. |
| `partitionVolumes` | Helper used during replay to split per-transaction volume contributions between "persistent" (kept) and "transient" (purged) — mirroring exactly the apply-time split. |

The projection replay stores current volume pairs and transaction metadata
fields as individual rows. The chain-verified FSM pass uses a separate
ordered file with a disposable write journal. Both files remain open
through comparison and are removed when the run finishes or fails.
The live primary store keeps its normal WAL and recovery guarantees.

The canonical replay retains transaction headers and the original postings
for revert processing. It stores metadata presence as one scratch row per
field, keyed by ledger, transaction ID, and creation log sequence. Mirroring
can replace one transaction ID; the new creation sequence cannot see fields
from the older version. The presence index is needed to reproduce metadata
deletion outcomes. Values still come from the accepted orders and their logs.
The replay updates the index from accepted logs after any per-order rollback.
Later orders in the same proposal see those changes; a failed proposal does
not commit them.

The independent projection replay stores one transaction base row and one
value row per metadata field. An overwrite replaces the field value and a
delete removes its row.
The base keeps small posting lists inline.
When a list exceeds 64 postings or 64 KiB of posting data, the replay
writes one row per posting, keyed by ordinal. Comparison uses separate
cursors for metadata fields and postings; it does not assemble the
expected metadata map or a spilled posting list. Posting order and
duplicates still affect the verdict. On schema 4 the checker streams primary metadata fields alongside the
expected metadata fields. It compares field values and checks the owner
count and the absence of orphan fields. The legacy layout still requires
decoding the full transaction value.

## Allocation boundaries and audit-item membership

A clean check must not let two corrupt values validate one another. An orphan
`AuditItem` carrying a mirror fill-gap order can otherwise raise an expected
transaction allocation boundary to agree with a corrupt stored boundary, even
though the item never passed chain verification. Boundary expectations therefore
come exclusively from the final audit replay store already used to reconstruct
expected logs and ledger policies. `compareBoundaries` compares `nextTransactionId`
and `nextLogId` against that result, including missing and surplus rows. It does
not seed expectations from stored logs, live boundaries, or independently scanned
serialized orders.

Successful, chain-verified proposals execute through the canonical FSM processor;
that execution accounts for mirror fill gaps, duplicate/no-op orders, rejection,
ledger deletion and checked sequence exhaustion. Export reads canonical boundary
attributes from the isolated replay store and decodes ledger keys into a
name-keyed map. An incomplete audit chain or isolated replay suppresses the final
boundary comparison, as it does the final ledger-policy comparison: a verified
prefix is not the expected final store. The previously reported corruption or
execution failure remains evidence that the check is unhealthy.

Independently, the checker scans the **entire retained AuditItem prefix** on the
pinned primary snapshot, rather than only items reached from an audit entry or a
log. This includes zero-log items. A valid physical key is exactly 14 bytes:
the two-byte history/item prefix, an eight-byte parent sequence and a four-byte
order index. The parent sequence must be nonzero. The parent must exist at that
sequence and its payload sequence must agree with its key; the item's payload
`OrderIndex` must agree with the index encoded in its own key. Malformed keys,
orphans and identity disagreements emit the existing `HASH_MISMATCH` type.
Repeated structural findings are aggregated with bounded diagnostic samples.
Cancellation and iterator/read/decode errors remain execution failures.

This structural pass does not prove hash membership or authorize replay. An item
under a real parent is still subject to the entry's existing hash and outcome
verification, so surplus items under that parent cannot become expected state
merely by passing the parent-existence check. The independent scan also runs
when the audit chain is incomplete; its physical checks do not depend on a
complete business oracle.

The on-demand check performs one linear traversal of retained items, with one
parent lookup per distinct encountered sequence and only the preceding parent
cached. Boundary export is linear in replayed ledger-boundary rows and retains
an `O(ledgers)` map. It adds no second business replay or absent-sequence
enumeration and no work to admission or FSM apply. Regression evidence pairs a
healthy FSM-produced mirror store with boundary-only, orphan-only and coordinated
corruption; it inspects all typed callbacks and terminal status. Edge probes
cover physical identity, zero-log items, legitimate no-ops and gaps, deletion,
exhaustion and incomplete replay.

This correction is read-only. Existing persisted state, audit hashes and wire
formats remain valid; no migration is required and protocol revision remains
`40`. Previously silent retained-state corruption becomes observable through
existing events. Canonical replay shares producer logic and is not independent
proof against common accounting defects. Bare-prefix boundary-row coverage and
stream send-error handling remain separate scope limitations. The existing
`last_mirror_v2_log_id` comparison remains separate, as do peer-store usage
counters outside the main-store checker scope.

## Pass-by-pass derivation flow

```mermaid
flowchart TB
    A[NewReadHandle: point-in-time snapshot] --> B[verifyAuditHashChain]
    B -->|on hash break| Z((stop))
    B -->|on success: fill scratch outcome index| C[compareIdempotencyOutcomes]
    B --> D[compareVolumes]
    B --> E[compareMetadata]
    B --> F[compareTransactions]
    B --> G[checkReversionInvariants]
    B --> I[compareExclusionProjections]
    B --> J[compareIndexes]
    B --> L[compareMirrorV2LogID]
    B --> M[compareReversions]
    B --> N[compareNumscripts]
    B -->|"on success: fold signing orders"| P["signingVerifier.compare"]
    B -->|"complete isolated replay"| Q["ledgerPolicyVerifier.compare"]
    D & E & F & G & I & J & L & M & N --> K[stream errors as they happen]
    C --> K
    P --> K
    Q --> K
    B -->|"complete isolated replay"| R["compareBoundaries"]
    R --> K
```

`ledgerPolicyVerifier` compares both persisted ledger projections independently
against ledger rows in the same isolated audit replay store that yields the
expected logs. It replaces the production calls to
the global-only ledger presence, schema, account-type and default-enforcement
comparators. Neither stored ledger projection nor stored log payloads seed the
expectation. Successful verified proposals run through the canonical processor,
so skipped orders and rejected proposals do not manufacture ledger changes,
and proposal-local ordering follows the live FSM.

The pass uses each row's actual persisted key as its identity, then checks its
embedded name. It detects missing and surplus rows in each keyspace and compares
metadata schema, account types, default enforcement mode, ledger mode, complete
mirror source configuration and deletion timestamp. An audited deletion retains
a tombstone in both keyspaces with its final policy; those rows remain subject
to comparison. Promotion changes mode to normal and clears the mirror source.
Comparing the two stored copies only with one another would miss coordinated
corruption, so each is checked against the replay expectation.

The canonical streaming iterator excludes the empty canonical key. A separate
point read on the same pinned snapshot includes that row in the comparison,
so a row stored at the bare ledger attribute prefix is reported as unaudited.

Existing field-specific error types remain in use. `LEDGER_INFO_MISMATCH`
identifies name, deletion-state, mode, mirror-source and global-key-encoding
mismatches. Events identify the keyspace, ledger and field without printing
mirror configuration, which may contain credentials. Invalid stored values or
iterator failures return an execution error. The pass is suppressed when the
verified chain or isolated replay is incomplete; the already reported audit or
replay failure remains the evidence of an unhealthy check. A successful
chain-verified entry containing an undecodable or typeless order emits
`HASH_MISMATCH` with the entry and item identity before suppressing final
ledger-policy and allocation-boundary comparisons, including when the item
produced no log. A valid hash alone does not establish replayable business intent.

This policy pass deliberately excludes creation timestamps and numeric ledger
IDs, whose projection verification remains a separate coverage gap. Read-time
metadata and mirror-sync progress are also excluded: they are enrichments, not
persisted ledger policy. The change adds verification only; it does not rewrite
stored rows or alter committed-entry application.
Projection comparisons consume expectations accumulated during the verified audit and log replay phases, including the isolated ledger-policy replay. They compare stored rows on the pinned primary snapshot. No peer-store snapshot is opened.

## Error event shape

`misc/proto/bucket.proto:699-753`:

```proto
message CheckStoreError {
  CheckStoreErrorType error_type = 1;
  string  message = 2;
  fixed64 log_sequence = 3;
  string  ledger = 4;
  string  account = 5;
  string  asset = 6;
  fixed64 transaction_id = 7;
}

enum CheckStoreErrorType {
  HASH_MISMATCH               = 1;
  SEQUENCE_GAP                = 2;
  VOLUME_MISMATCH             = 3;
  METADATA_MISMATCH           = 4;
  UNKNOWN_LEDGER              = 5;
  TRANSACTION_UPDATE_MISMATCH = 6;
  REVERTED_MISMATCH           = 7;
  EXCLUSION_RECORD_MISMATCH   = 8;
  IDEMPOTENCY_MISMATCH        = 9;
  INDEX_MISMATCH              = 10;
  INVALID_SKIP                = 11;
  MIRROR_V2LOGID_MISMATCH     = 12;
  SCHEMA_MISMATCH             = 13;
  ACCOUNT_TYPE_MISMATCH       = 14;
  MISSING_LEDGER              = 15;
  UNAUDITED_LEDGER            = 16;
  REFERENCE_MISMATCH          = 17;
  BOUNDARY_MISMATCH           = 18;
  NUMSCRIPT_MISMATCH          = 19;
  REVERSE_MAP_ORPHAN          = 20;
  SIGNING_KEY_MISMATCH        = 21;
  SIGNING_CONFIG_MISMATCH     = 22;
  SIGNING_VERIFICATION_INCOMPLETE = 23;
  CLUSTER_POLICY_MISMATCH     = 24;
  CLUSTER_POLICY_VERIFICATION_INCOMPLETE = 25;
  QUERY_CHECKPOINT_MISMATCH   = 26;
  DEFAULT_ENFORCEMENT_MODE_MISMATCH = 27;
  LOG_SEQUENCE_MISMATCH       = 28;
  LOG_VERIFICATION_INCOMPLETE = 29;
  LOG_UNAUDITED               = 30;
  LOG_PAYLOAD_MISMATCH        = 31;
  LEDGER_INFO_MISMATCH        = 32;
}
```

(Names are shown without the `CHECK_STORE_ERROR_TYPE_` prefix the proto carries.)

Adding a new persisted projection requires adding a new pass *and* a new error type — both are part of the same invariant.

## What is **not** verified

A short list, because it matters for the threat model:

- **LedgerInfo creation timestamp and numeric ID**: the ledger policy pass
  excludes these fields; comparison of the covered policy fields does not
  certify the entire LedgerInfo value.
- **Transaction `inserted_at` / `updated_at` in ledger-log payloads**: the
  transaction pass verifies `TransactionState`, which deliberately does not
  contain these read-model fields. For mirror ingests the source date is
  hash-bound in `MirrorLogEntry`, but no checker pass currently re-derives the
  two persisted `Transaction` fields from that order and compares them with the
  ledger log. This is an existing primary-store projection gap; EN-1854 changes
  the authoritative source value without claiming to close that checker gap.
- **`IndexVersionState`** (per-replica): legitimately diverges during a rewrite — see [indexer / indexes.md](../indexer/indexes.md).
- **Bloom filters**: a probabilistic cache; the checker verifies the underlying attribute store, not the persisted Bloom blocks. Recovery scans that store when blocks are missing, unsealed, carry a seal stale against the durable applied index, or are incompatible with the committed Bloom configuration. Only compatible blocks with a current seal are restored directly. The remaining checker gap for trusted blocks is described in [audit vs. technical state](../../audit-vs-technical-state.md).
- **Read store index *contents* (inverted index for queries)**: rebuildable from scratch by the [indexer](../indexer/), so a divergence is recoverable without an audit — but the *source* attributes the indexer projects from are checked. Whether any index row holds the right *value* is unverified, tracked under `EN-1514` / `EN-1323`.
- **Snapshot files and the spool**: transient transport artefacts, not persisted projections.

## Performance

The checker verifies the audit chain, replays the log stream, and scans the
persisted projections. Canonical and projection replay use separate
ordered files. Transaction, volume and account metadata comparison reads each side in
key order, so it does not load all projection rows into memory at once. Cost also
depends on the number of projection rows and on storage contention with live
traffic. See [replay memory and temporary storage](#replay-memory-and-temporary-storage).

## Adding a new projection

The contract every new persisted projection must satisfy:

1. The orders that produce the projection must already be hash-bound by the audit chain (in practice, this means landing them as Raft proposals that get the standard `AuditEntry`).
2. A pass — typically `compare<X>` — must be added to `Checker.Check` that re-derives the projection from those orders and emits the matching `CHECK_STORE_ERROR_TYPE_*` event on mismatch.
3. A new `CheckStoreErrorType` enum value is reserved for the new pass (extending the proto rather than reusing an existing type).

Skipping any of these makes the projection an unmonitored tampering vector. The rule is enforced by code review and by the [AGENTS.md / invariant #8](../../../../../AGENTS.md) constraint: a projection without a checker pass is the violation.

The contract is scoped to the **primary FSM store**. The checker does not open the peer readstore or usagestore. Detection and repair of per-replica readstore corruption belong to the index builder (`EN-1514` / `EN-1323`).

## Ledger metadata creation and lifecycle

`ledgerMetadataVerifier` folds successful chain-verified CreateLedger,
SaveLedgerMetadata, DeleteLedgerMetadata and DeleteLedger orders, then compares
the canonical ledger metadata keyspace on the pinned primary snapshot. It
reports missing, injected and changed values as METADATA_MISMATCH. A chain break
already reports corrupt evidence; the incomplete fold is not compared against
the final store. Creation log payloads are also checked by exact audit replay.

## Operational policy boundary

The current cluster policy is not a business projection. The checker neither
compares `SubGlobClusterPolicy` nor uses it for metadata ceilings or checkpoint
capacity during isolated business replay. Historical policy orders still replay
to preserve released log positions. Actual metadata, accounting, semantic
constraints, checkpoint records and frozen idempotency outcomes remain verified.
See [the explicit exemption](../../audit-vs-technical-state.md#operational-cluster-policy).
