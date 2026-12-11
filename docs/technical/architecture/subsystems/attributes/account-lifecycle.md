# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion and update dates, a birth sequence,
the number of persisted volume cells, and the number of cells with nonzero
balance. A birth sequence comes from the proposal's log sequence and remains
unique when a checkpoint is restored into another cluster.

For `EPHEMERAL`, a successful proposal closes the incarnation when its live
cell count reaches zero across **all** assets and colors. Closure removes the
incarnation, every current volume cell, and all current account metadata in the
same Pebble write batch. This includes metadata-only ephemeral accounts. A
`NORMAL` account retains its current state at zero balance. `TRANSIENT` keeps
its established write semantics. Transaction and audit history are retained.
`GetAccount` returns 404 for an EPHEMERAL address without a current
incarnation; a normal zero-balance address keeps its prior point-read behavior.
The apply log records the closed addresses so the rebuildable read index can
remove current account membership and metadata keys while retaining historical
transaction relationships.

Admission declares each dependent volume or metadata key and its account
incarnation. Coverage-only declarations use the incarnation visible at apply.
When a dependent value needs to be loaded from disk, admission reads it and
its owner from the same Pebble snapshot and attaches that birth to the seed.
Apply discards seeds from older lifetimes. Canonical primary keys, coverage
IDs, and Bloom hashes stay address based. A TRANSIENT account can have a
dated incarnation from an earlier persistence mode. A steady TRANSIENT
account that stores metadata gets an owner for seed provenance without
exposing account dates. Apply uses declared cache keys and performs no Pebble
reads to discover purge candidates.

An account-type change does not convert an existing `NORMAL` incarnation to
`EPHEMERAL`. Adding an EPHEMERAL type or removing a more-specific type leaves
those incarnations and their current state intact. Later writes
also retain their NORMAL persistence when the chart matches EPHEMERAL.
An existing NORMAL account therefore keeps its zero-balance volume cells and
metadata. Other persistence transitions, including `TRANSIENT` to `EPHEMERAL`,
retain their established behavior.

A newly opened incarnation takes its persistence from the final
chart of its successful proposal. Writes staged before a chart change in the
same proposal still use that final chart when they open an account. Coverage
from an earlier order does not imply that the order created an account.

Account-type admission does not enumerate existing incarnations or attach a
scan horizon or candidate list. Its coverage and proposal size do not grow
with the number of matching stored accounts. Apply classifies only accounts
in the proposal's final write set, using their declared incarnation coverage.

Canonical audit replay and the primary-store checker derive the same
persistence and purge state from verified audit history. Complete checkpoints
retain the same current-state result, including older NORMAL accounts under a
new EPHEMERAL chart. Funding a previously closed EPHEMERAL address opens a
fresh lifetime.
