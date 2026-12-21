# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion, update and first-usage dates, a birth
sequence, the number of persisted volume cells, and the number of cells with
nonzero balance. An EPHEMERAL birth sequence comes from its opening order's log sequence.
Ordinary NORMAL and TRANSIENT owners keep their existing proposal-minimum
sequence. Both remain stable across checkpoint restore.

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
A non-persisted transient cell with a nonzero proposal-local balance delays
EPHEMERAL closure and keeps metadata visible to later orders. A later volume
write can balance or persist it; otherwise transient validation rejects the
whole batch. Persisted incarnation counters continue to exclude that cell.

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

Ordinary NORMAL and TRANSIENT addresses use the existing final-write-set path,
including in mixed proposals. They get no per-order owner updates or incarnation
tracking. Only addresses matching current or proposed EPHEMERAL patterns enter
the ephemeral overlay. Looking ahead at immutable proposed patterns lets earlier
NORMAL writes to a conversion candidate be counted under their own coverage;
a later metadata-only conversion does not reread undeclared volume keys. An
existing EPHEMERAL fallback is considered even when a NORMAL override currently
shadows it. Actual persistence still follows the chart at each candidate write.
FSM apply, admission and checker proposal discovery share the conservative
proposed-pattern collector in `domain/accounttype`. It retains attempted
additions even if skipped and all patterns from removed/re-added names. Each
caller still owns its order-visible chart and successful-order advancement.
FSM apply and admission share the pure order-boundary calculation: starting
live-cell count plus net zero/nonzero transitions, with closure only for an
effective EPHEMERAL type at zero. Apply rejects arithmetic inconsistencies.
Admission retains its speculative underflow clamp because observations can race;
other arithmetic errors fail prediction. The independent incarnation verifier
keeps its own lifetime rule rather than sharing this calculation.

Processors describe account changes with an explicit order-local `AccountEffects`
collection restricted to conservative EPHEMERAL candidates. Before dispatch,
the processor selects patterns from the already covered ledger reader and
immutable proposed additions. Initial patterns, including hidden fallbacks, stay
selected across chart removals and overrides for the rest of the proposal.
Ordinary account writes reach the same scoped accessors without effect maps,
prior/final snapshots, or extra capture reads. Shared helpers retain each
candidate volume cell's actual first prior row and final value, plus touched account metadata keys and whether their latest
mutation deletes them. Direct postings, Numscript, reverts, metadata-only orders
and mirror orders use the same helpers. Posting capture reuses the existing covered read;
repeated writes retain the first prior row and replace only the final value.
Generic attribute `Put` stays read-free. Metadata attached to a transaction
uses its transaction timestamp. Standalone metadata uses the apply date, or
the source log date for mirror ingestion. Account insertion/update dates remain
apply dates and first usage continues to follow the audited business date.

`ProcessOrders` passes successful effects through the required
`SignalSink.CompleteOrder(scope, order, log, effects)` contract after the order
has captured its historical transaction snapshot and committed any skip overlay.
Completion absorbs log-derived signals, including first usage, before reducing
those effects under the original covered scope and effective account chart.
Skipped logs receive no effects; replay references and no-log outcomes do not
invoke completion. The next order starts a fresh collection. A completion error
aborts before merge. Live apply and audit replay share this path, without an
optional writer or finalizer capability. Raw-store fixtures construct effects
with test-only adapters; production finalization never discovers mutations by
walking accessor slots or rereading the parent write set.

The collection costs O(V + M) memory for distinct candidate volume and metadata
keys in one order and is discarded after completion. Prior/final volume snapshots
detach mutable values. Capturing final snapshots adds O(P) allocations across P
candidate posting-side writes. Ordinary posting-side writes allocate no snapshots.
Retained memory is bounded by the distinct keys in the current order. No additional preload keys,
Pebble reads, WAL fields or proposal fields are introduced. Only candidate
accounts enter the proposal-wide lifetime/accounting journal. Volume keys are
grouped per account for finalization and sorted within each group; no account
scans another account's touched volumes. Temporary zero within one order does
not close its lifetime. Skipped effects are discarded alongside staged writes.

Each candidate order reduces only its touched cells. Live-cell counts avoid
scanning retained assets/colors. Closure clears locally staged volume/metadata
keys for that address and stages account-exact range tombstones for old primary
rows. Repeated closures need only one range cleanup before surviving writes.
Only candidate transitions are journaled for the existing merge conservation
checks, so closed lifetimes remain represented in accounting. The separate
persisted-transition journal is collected only when sentinel checks are enabled.
Journal memory is bounded by candidate volume writes in the proposal; unrelated
ordinary accounts retain only their existing final write set. Usage annotation
dedup remains proposal-wide, with closed-account entries reset before refund.
Closure cleanup in the usage builder scans proposal-local dedup sets, bounded by
annotated request keys, without reading storage or scanning retained accounts.
No new Raft fields or storage-key formats are introduced.

For batches containing scripts, admission predicts metadata invalidation before
resolving subsequent dependencies. Only addresses matching current or proposed
EPHEMERAL patterns get liveness state, incarnation reads, and touched-cell
balance reads for this prediction, including in mixed batches. Hidden EPHEMERAL
fallbacks and future additions retain earlier balance transitions needed for a
later metadata-only conversion. Skipped chart edits do not change the active
chart. A candidate's zero/nonzero cell flags reuse the existing balance overlay;
admission does not create incarnations or duplicate their persisted fields.
Pending metadata writes are grouped by account so closure drops that account's
map directly, without an auxiliary candidate-key index or unrelated scans. State is bounded
by candidate accounts and touched keys in the request, independent of retained
assets/colors. Successfully read base balances and charts are memoized for that
admission attempt. NORMAL-only charts need no pattern compilation; mixed charts
reuse an ephemeral-only candidate list until the chart changes. Chart observation
uses the preload builder's current immutable ledger-cache entry, checking its
collision tag. A missing, tombstoned or nil cache entry falls back to Pebble.
Hot scripted batches perform no primary ledger read or ledger decode for this
observation. Each admission attempt gets a fresh chart view; successful in-batch
chart edits remain local to the predictor. These speculative observations do
not seed preload, grant coverage, or bypass apply-time chart selection. The
cache can already contain a prepared write before Pebble commit; a failed
merge or commit is fatal, and ordinary concurrent changes retain admission
retry semantics. No cache lock or lifecycle lock crosses proposal submission. Posting-only
batches skip this additional admission work. Audit replay, the independent
incarnation verifier, and the log-replay checker apply the same order boundaries;
checkpoint restore retains the final committed lifetime. Admission and apply
must agree on these metadata visibility boundaries even without concurrent
writes: retries can repair a stale observation, but cannot repair different
closure rules. Parity regressions cover temporary zero within one order,
closure and recreation across orders, and earlier NORMAL volume writes followed
by metadata-only EPHEMERAL conversion.

`TestOrderLifecycleCostDoesNotGrowWithRetainedCells` gives finalization coverage
for one touched cell and incarnation counts representing 0 or 10,000 retained
zero cells, without declaring or loading those retained cells. `BenchmarkEphemeralOrderFinalization` compares the same retained-cell counts
using the pinned development toolchain. This isolates
lifecycle staging; it excludes posting execution and storage commit.

`TestProcessOrdersNormalAccountsSkipLifecycleCapture` exercises a 50-order
Numscript batch with an ordinary chart and a mixed chart, verifies absent
lifecycle maps, and checks that metadata writes still reach the scope.
`BenchmarkNormalAccountPostingEffects` includes 50 hot-account posting
executions per iteration and compares unconditional capture with selective
capture. It isolates posting/capture work; it does not measure Numscript,
admission, cache publication, or durable commit.
