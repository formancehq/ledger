# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion and update dates, a birth sequence,
the number of persisted volume cells, and the number of cells with nonzero
balance. A birth sequence comes from the opening operation's log sequence and remains
unique when a checkpoint is restored into another cluster.

For `EPHEMERAL`, a successful operation closes the incarnation when its live
cell count reaches zero across **all** assets and colors. Closure removes the
incarnation, every current volume cell, and all current account metadata in the
same Pebble write batch. Saving metadata is rejected with
`EPHEMERAL_ACCOUNT_UNFUNDED` if the account has no nonzero balance at the end
of that operation. This prevents acknowledging metadata that closure
would immediately discard. Fund the account in the same transaction or an earlier operation, or save
metadata while it remains open. Later funding in the same atomic batch cannot
rescue an unfunded metadata operation. This applies to standalone
saves, transaction account metadata, and Numscript account metadata. A rejected
proposal publishes no business mutations; its definitive failure is audited
and retained for keyed retries. Previously stored metadata is still removed
when a later operation settles the account without saving new metadata. A
`NORMAL` account retains its current state at zero balance. `TRANSIENT` keeps
its established write semantics. Transaction and audit history are retained.
`GetAccount` returns 404 for an EPHEMERAL address without a current
incarnation; a normal zero-balance address keeps its prior point-read behavior.
The apply log records the closed addresses so the rebuildable read index can
remove current account membership and metadata keys while retaining historical
transaction relationships. For usage counters, the closing operation's log carries the closed address.
The usage builder folds that operation's cell transitions, then removes the
remaining persisted-cell count from its own per-account projection, without
reading current primary state or enumerating residual assets/colors; see
[usage counters](../usage/counters.md#complete-account-closure).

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

Later account writes use the chart visible to that operation, including changes
made by preceding operations. A matching existing NORMAL incarnation becomes
EPHEMERAL and closes if its live cell count is zero. This also applies to a
metadata deletion on an older zero-balance account. A metadata save instead
rejects unless that operation leaves the account funded. A later account-type
change cannot retroactively reclassify earlier operations. Type-only operations
still leave existing accounts untouched. TRANSIENT persistence keeps its
established write behavior.

Each operation validates its metadata and finalizes account lifecycle in the
proposal's private staging state before the next operation executes. A complete
drain hides that lifetime's volumes and metadata from later operations;
re-funding starts a distinct lifetime, even within the same proposal. Metadata
saved by an earlier valid operation is removed by a later terminal drain,
without making the earlier operation invalid. No business mutations publish to
the parent cache or Pebble until the whole atomic proposal succeeds. A failure
still rejects the entire atomic proposal; splitting it changes the rollback
scope but not an operation's validity against the same preceding state.

Account-type admission does not enumerate existing incarnations or attach a
scan horizon or candidate list. Its coverage and proposal size do not grow
with the number of matching stored accounts. Apply classifies only accounts
in the operation's write set, using their declared incarnation coverage.

Canonical audit replay and the primary-store checker derive the same
persistence and purge state from verified audit history. Complete checkpoints
retain the same current-state result, including untouched older accounts and
accounts converted or closed by later writes. Funding a previously closed EPHEMERAL address opens a
fresh lifetime.

Metadata validation runs at the operation boundary before cache publication,
using declared incarnation counts and the operation's staged volume transitions.
It performs no Pebble reads or account-wide storage scan. Untouched assets and
colors remain represented by the incarnation's live-cell count. Metadata saves
from standalone requests, transactions and Numscript use the same rule.
The error maps to HTTP 400 and gRPC `FailedPrecondition`, with `ledger` and
`account` facts. The change is part of the RC.7 fresh-storage cutover; protobuf
reason and detail additions preserve existing field identities and protocol
revision 40.

The operation journal records only keys mutated by that operation. Account-local
staged-key indexes bound closure cleanup by keys touched during that lifetime;
there is no repeated scan of all preceding operations' staged writes. Across a
proposal, auxiliary memory is proportional to the total touched keys and
recorded volume transitions; key ordering costs the sum of per-operation sorts.
Account-type resolution uses the chart visible to each operation. No new locks,
preload keys, persisted projection, or proposal wire fields are introduced.

`TestOperationJournalWorkIsIndependentOfEarlierWrites` and
`BenchmarkOperationJournalWithEarlierWrites` vary earlier staged writes from
1 to 10,000 while changing one key, checking that the operation journal remains
bounded by the current operation rather than accumulated batch size.
