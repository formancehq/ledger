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

An account-type change closes existing zero-balance accounts that become
`EPHEMERAL` in the same successful proposal. This includes removing a
more-specific type and exposing an existing EPHEMERAL fallback. Funded
accounts retain their volumes and adopt the new persistence. Admission
enumerates the affected incarnations from one primary snapshot and binds that
scan to the immediately preceding applied Raft index. If any entry applies
between the scan and the proposal, the proposal is rejected for retry. A change
that exceeds the configured execution-plan entry limit is rejected atomically.
The scan runs during admission without holding the proposal lock. For a
removal, the predecessor chart identifies addresses that matched the removed
type as their winning type and have an EPHEMERAL fallback. Apply uses the
final chart after all staged changes to decide which accounts to reclassify.
If that chart has no EPHEMERAL types, the removal needs no predecessor check.
Leading literal pattern segments bound the Pebble iterator. A pattern
beginning with a variable scans all incarnations in that ledger. Its time is proportional to
that range. The plan limit bounds retained scan memory, and cancellation
stops the iterator. Account writes staged in the same proposal use the
final chart when determining their lifetime. Coverage from earlier orders
does not imply that they created an account.

Canonical audit replay re-derives type-change candidates from its isolated
replay store. The primary-store checker derives expected incarnation and
purge state from verified audit history. Complete checkpoints and incremental
restore must retain the same current-state result. A later funding opens a fresh
lifetime.
