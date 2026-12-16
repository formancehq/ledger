# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion and update dates, a birth sequence,
the number of persisted volume cells, and the number of cells with nonzero
balance. A birth sequence comes from the proposal's log sequence and remains
unique when a checkpoint is restored into another cluster.

For `EPHEMERAL`, a successful proposal closes the incarnation when its live
cell count reaches zero across **all** assets and colors. Closure removes the
incarnation, every current volume cell, and all current account metadata in the
same Pebble write batch. Saving metadata is rejected with
`EPHEMERAL_ACCOUNT_UNFUNDED` if the account has no nonzero balance at the end
of the atomic proposal. This prevents acknowledging metadata that closure
would immediately discard. Fund the account in the same transaction or atomic
batch, or save metadata while it remains open. This applies to standalone
saves, transaction account metadata, and Numscript account metadata. A rejected
proposal publishes no business mutations; its definitive failure is audited
and retained for keyed retries. Previously stored metadata is still removed
when a later proposal settles the account without saving new metadata. A
`NORMAL` account retains its current state at zero balance. `TRANSIENT` keeps
its established write semantics. Transaction and audit history are retained.
`GetAccount` returns 404 for an EPHEMERAL address without a current
incarnation; a normal zero-balance address keeps its prior point-read behavior.
The apply log records the closed addresses so the rebuildable read index can
remove current account membership and metadata keys while retaining historical
transaction relationships. For usage counters, its final fresh apply log also
records the remaining persisted-cell count removed by the account range purge,
excluding individually annotated purged cells. This scalar uses the already
covered incarnation count and requires no enumeration of residual assets or
colors; see [usage counters](../usage/counters.md#complete-account-closure).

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

Later account writes use the final chart of their successful proposal. A
matching existing NORMAL incarnation then becomes EPHEMERAL, and closes in
that proposal if its live cell count is zero. This also applies to a
metadata deletion on an older zero-balance account. A metadata save on
that account instead rejects the proposal unless it also funds the account. A newly opened
incarnation uses the same final chart. Writes staged before a chart change in
the same proposal still use that final chart. Coverage from an earlier order
does not imply that the order created or changed an account. TRANSIENT
persistence keeps its established write behavior.

Account-type admission does not enumerate existing incarnations or attach a
scan horizon or candidate list. Its coverage and proposal size do not grow
with the number of matching stored accounts. Apply classifies only accounts
in the proposal's final write set, using their declared incarnation coverage.

Canonical audit replay and the primary-store checker derive the same
persistence and purge state from verified audit history. Complete checkpoints
retain the same current-state result, including untouched older accounts and
accounts converted or closed by later writes. Funding a previously closed EPHEMERAL address opens a
fresh lifetime.

The metadata guard runs before `Merge`, using declared incarnation counts and
base/final values for staged volume cells. It performs no Pebble reads and
adds no admission coverage, persisted projection, or storage scan. For M
metadata accounts and V touched cells belonging to ephemeral metadata accounts,
its auxiliary space is O(M + V) and sorting costs O(M log M + V log V); it
also visits the proposal's staged metadata and volume keys once. Proposals
without account metadata saves return immediately. Error selection is ordered
by ledger and account, and coverage/storage faults precede business rejection.
The error maps to HTTP 400 and gRPC `FailedPrecondition`, with `ledger` and
`account` facts. The change is part of the RC.7 fresh-storage cutover; protobuf
reason and detail additions preserve existing field identities and protocol
revision 40.
