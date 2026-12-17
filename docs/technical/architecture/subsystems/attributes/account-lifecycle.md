# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion, update and first-usage dates, a birth
sequence, the number of persisted volume cells, and the number of cells with
nonzero balance. A birth sequence comes from the opening order's log sequence and remains
unique when a checkpoint is restored into another cluster.

For `EPHEMERAL`, each successful order closes the incarnation when its live
cell count reaches zero across **all** assets and colors. Closure removes the
incarnation, every current volume cell, and all current account metadata in the
same proposal-local overlay. Later orders in the batch see the closure. A
funding order opens a fresh incarnation identified by its own log sequence,
with fresh volume counters and no metadata from the closed lifetime. A
temporary zero between postings of one transaction does not close it.
Splitting the same transaction sequence across batches preserves these lifetime
transitions; proposal dates can differ. This includes metadata-only ephemeral
accounts. The entire batch remains atomic: a later rejection discards all
staged closures and births. A `NORMAL` account retains its current state at zero balance. `TRANSIENT` keeps
its established write semantics. Transaction and audit history are retained.
`GetAccount` returns 404 for an EPHEMERAL address without a current
incarnation; a normal zero-balance address keeps its prior point-read behavior.
The apply log records the closed addresses so the rebuildable read index can
remove current account membership and metadata keys while retaining historical
transaction relationships. The closing order carries the purge signal; a later funding order must not
inherit it. Volume creation and purge annotations describe each order's
transition rather than attributing the proposal's final partition to every
order that touched a cell.

Admission declares each dependent volume or metadata key and its account
incarnation. Coverage-only declarations use the incarnation visible at apply.
When a dependent value needs to be loaded from disk, admission reads it and
its owner from the same Pebble snapshot. The seed includes the source birth.
Apply rejects an incarnation or attribute seed whose birth is at or beyond
the next log sequence. Older seeds can fill their original cache slot until
rotation. Reads resolve the current incarnation and use its birth, so those
old slots stay unreachable after closure or re-funding. Cache keys combine
the birth and the address-based attribute ID and tag, including for birth
zero. Primary keys, coverage IDs, and Bloom hashes stay address based.
A TRANSIENT account can have a
dated incarnation from an earlier persistence mode. A steady TRANSIENT
account that stores metadata gets an owner for seed provenance without
exposing account dates. Apply uses declared cache keys and performs no Pebble
reads to discover purge candidates.

An account-type-only proposal does not scan or reclassify existing accounts.
Adding an EPHEMERAL type or removing a more-specific type leaves older
incarnations and their current state untouched in that proposal.

Later account writes use the chart visible at that order. A
matching existing NORMAL incarnation then becomes EPHEMERAL, and closes in
that order if its live cell count is zero. This also applies to a
metadata-only write on an older zero-balance account. A newly opened
incarnation uses the same chart. A chart change later in the batch does not
retroactively reclassify an earlier write. Coverage from an earlier order
does not imply that the order created or changed an account. TRANSIENT
persistence still requires new cells to balance to zero at the end of the
atomic batch. A cell entering TRANSIENT with a held nonzero balance retains
its existing draining exemption. A later chart-only or metadata-only order
does not retroactively change the persistence of an earlier volume write.

Account-type admission does not enumerate existing incarnations or attach a
scan horizon or candidate list. Its coverage and proposal size do not grow
with the number of matching stored accounts. Apply classifies only accounts
touched by the successful order, using their declared incarnation coverage.

Canonical audit replay and the primary-store checker derive the same
persistence and purge state from verified audit history. Complete checkpoints
retain the same current-state result, including untouched older accounts and
accounts converted or closed by later writes. Funding a previously closed EPHEMERAL address opens a
fresh lifetime.

## Atomic storage flush and cost

Order finalization updates only the proposal overlay and records logical posting
updates separately from the final stored rows. Shared caches remain unchanged
until the proposal passes its business and transient-volume checks. Merge then
publishes the final cache state, stages account range tombstones before final
volume and metadata writes, and commits them together. This order removes every
old incarnation's primary rows without deleting a later incarnation's writes.
A pre-merge rejection leaves prior account state intact. A failure during Merge
can leave shared caches mutated; the applier fails fatally and discards the
uncommitted storage batch. A post-commit verification failure leaves the writes
durable and also fails fatally; there is no post-commit rollback.

Ordinary NORMAL accounts retain batch finalization, including in mixed batches.
Their first successful touch preserves the birth sequence; final volume counts,
minimum effective dates and conservation deltas are reduced once from the final
write set. Newly created cells are annotated on their first successful order.
Only addresses matching a current or proposed non-NORMAL pattern use per-order
volume/lifetime bookkeeping. TRANSIENT keeps its existing per-order behavior.
The proposal's immutable account-type additions are inspected before execution,
so an address that can become EPHEMERAL takes that path from its first touch,
including earlier NORMAL writes. Existing non-NORMAL patterns are considered
even under a more-specific NORMAL override, because removing that override can
expose the fallback. Actual persistence still follows the chart at each order;
a chart-only change does not convert an untouched account. This routing requires
no additional preload coverage or persisted lifecycle state.

The work is bounded by the request: each order reduces its distinct touched
cells and sorts its touched accounts/keys for deterministic processing. Live-cell
counts avoid scanning retained assets or colors. Closure visits only volume and
metadata keys staged for that lifetime, then uses account-exact range tombstones
for old persisted rows. Repeated closures of the same address stage only one
pair of range tombstones per proposal. Finalization reuses per-order scratch
buffers and cached account classifications until an account-type change.
Logical conservation reduces each transition into running totals; sentinel
posting checks retain arbitrary-precision gross deltas per distinct volume key
and the first monotonicity violation, rather than every intermediate value.
These checks still report failures at Merge, after overlay drain, with the same
fatal failure semantics. No new Raft fields or storage-key formats are introduced.

For batches containing scripts, admission mirrors live-cell transitions and
metadata invalidation before resolving subsequent dependencies. It reads only
incarnation rows and touched volume cells, memoizes each successfully read base
balance for that admission attempt, caches charts, and keeps no lifecycle
locks across proposal submission. A ledger whose chart stays non-ephemeral
throughout the batch skips lifecycle incarnation and balance reads. Batches that
edit a ledger's chart conservatively track it from the first order, including
normal writes preceding conversion to ephemeral. Posting-only batches skip this additional
admission work. Audit replay, the independent incarnation verifier, and the
log-replay checker apply the same order boundaries; checkpoint restore retains
the final committed lifetime.

`TestOrderLifecycleCostDoesNotGrowWithRetainedCells` gives finalization coverage
for one touched cell and incarnation counts representing 0 or 10,000 retained
zero cells, without declaring or loading those retained cells. `BenchmarkEphemeralOrderFinalization` compares the same retained-cell counts
using the pinned development toolchain. This isolates
lifecycle staging; it excludes posting execution and storage commit.
