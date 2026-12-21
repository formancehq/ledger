# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion, update and first-usage dates, a birth
sequence, the number of persisted volume cells, and the number of cells with
nonzero balance. A birth sequence comes from the proposal's log sequence and remains
unique when a checkpoint is restored into another cluster.

For `EPHEMERAL`, a successful account-writing order closes the incarnation when its live
cell count reaches zero across **all** assets and colors. Closure removes the
incarnation, every current volume cell, and all current account metadata in the
same Pebble write batch. This includes metadata-only ephemeral accounts. A
`NORMAL` account retains its current state at zero balance. `TRANSIENT` keeps
its established write semantics. Transaction and audit history are retained.
`GetAccount` returns 404 for an EPHEMERAL address without a current
incarnation; a normal zero-balance address keeps its prior point-read behavior.
The closing order's apply log records the closed addresses so the rebuildable read index can
remove current account membership and metadata keys while retaining historical
transaction relationships. Usage folding applies each order's per-cell
annotations before its closure signal, then removes the account's remaining
persisted-cell baseline. This needs no enumeration of residual assets or colors;
see [usage counters](../usage/counters.md#complete-account-closure).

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

An EPHEMERAL account write uses the chart visible to that order. Closure is
visible to the next order in the same proposal, so a drain followed by a
re-fund opens a fresh birth with fresh volumes and no old metadata, just as
separate proposals do. All postings and metadata assignments in one order
finish before closure: an intermediate zero balance within a transaction does
not end its lifetime. A second live asset or color also keeps it open.
The birth is the opening order's log sequence. NORMAL and TRANSIENT accounts
keep their existing proposal-final persistence and validation paths. An address
that was EPHEMERAL earlier in this proposal keeps its staged lifetime state
through a later persistence-mode change. Pending writes still undergo final-chart
classification; a chart-only proposal never scans or reclassifies stored accounts.

Per-order changes stay in the proposal overlay. A later rejection discards them.
The processing lifecycle component decides births, live-cell counts, closures
and closing-log annotations after each successful account-writing order. Its
two-operation state interface reads covered touched state and stages the
resulting effects; `WriteSet` owns cache identities and final publication.
After successful validation, Merge first stages surviving-lifetime zero cells
back into the overlay and merges its values into the parent cache. This creates
any new cell's slot before purge can tombstone it. Closed lifetimes need no
child-slot tombstone: their owner is absent or has a different birth. Merge then
stages account range tombstones for order-level closures, flushes surviving
volume and metadata rows, and mirrors the cell-purge cache tombstones. Proposal-final conversion closures retain
their existing range deletion after attribute writes. All durable changes commit
atomically. A Merge failure remains fatal because parent-cache mutation may
already have begun; it does not make an uncommitted Pebble batch durable.

Only account writes in a ledger with an EPHEMERAL type enter this lifecycle
path; subsequent writes to an address already handled there retain its state
until proposal completion. The ordinary path allocates no lifecycle tracking
for NORMAL or TRANSIENT accounts. Additional work groups distinct touched cells
once per order and sorts its ephemeral addresses, with memory bounded by the
proposal's ephemeral writes. Closure visits only tracked keys, never stored
account cardinality. A chart change followed by conversion can inspect pending
proposal keys to include that account's earlier writes; it never scans Pebble.
No preload keys, wire fields or storage formats are added. Per-order annotations
record real transitions instead of deduplicating ephemeral lifetimes across the
proposal. Performance measurements are left to the maintainer.

Account-type admission does not enumerate existing incarnations or attach a
scan horizon or candidate list. Its coverage and proposal size do not grow
with the number of matching stored accounts. Apply classifies only covered account writes, settling EPHEMERAL lifetimes
per order and remaining pending writes at the proposal boundary.

Canonical audit replay and the primary-store checker derive the same
persistence and purge state from verified audit history. Complete checkpoints
retain the same current-state result, including untouched older accounts and
accounts converted or closed by later writes. Funding a previously closed EPHEMERAL address opens a
fresh lifetime.
