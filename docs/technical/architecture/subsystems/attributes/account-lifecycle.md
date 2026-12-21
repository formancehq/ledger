# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion, update and first-usage dates, a birth
sequence, the number of persisted volume cells, and the number of cells with
nonzero balance. A birth sequence comes from the proposal's log sequence and remains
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
transaction relationships. For usage counters, its final fresh apply log also
records the remaining persisted-cell count removed by the account range purge,
excluding individually annotated purged cells. This scalar uses the already
covered incarnation count and requires no enumeration of residual assets or
colors; see [usage counters](../usage/counters.md#complete-account-closure).

Admission declares each dependent volume or metadata key and its account
incarnation. Primary keys, coverage IDs, cache keys, and Bloom hashes use the
same address-based identity. Cache values and tombstones carry the owner's
`BirthSequence`, including birth zero. This lets recovery replay canonical
hashes into Bloom and bounds new cache state to one slot per key in each Raft
cache generation, even when the account closes and reopens within that span.

An admission hit requires a matching owner birth within the predicted cache
horizon. Admission reads disk-loaded children and their owner from the same
Pebble snapshot and shares a load only with a caller that observed that birth.
Coverage-only declarations use the owner visible at apply. The covered FSM
read looks up the canonical key first. It resolves the owner only when a live
candidate is present. A nonmatching Gen0 birth can fall through to a matching
Gen1 row. A matching Gen0 tombstone shadows Gen1.

Apply rejects an incarnation or attribute seed whose birth is at or beyond
the next log sequence. Older seeds can fill empty canonical slots. The
covered owner read makes those values invisible after closure or re-funding,
and the current birth can replace them. Seeds preserve newer births and
same-birth writes and tombstones in both cache generations. A matching Gen1
value supplies the bytes when a seed needs to fill Gen0. At merge, a write
inspects the canonical slot before resolving the birth for the new value.
Only a live predecessor of that birth counts as an existing volume cell.

The cache lookup adds no coverage keys, Pebble reads or Raft bytes. Volumes
and account metadata use `VolumePairValue` and `AccountMetadataValue` in
memory and in persisted cache rows. The write set encodes one account
envelope per mirrored row. The messages carry their protobuf payload
and an optional birth sequence. The payload is absent on tombstones. An
unbound absence marker leaves the birth absent, while a value from birth zero
sets it explicitly. The generic cache and write overlay select entries using
operations supplied by their callers. Admission and the account cache adapter
provide the birth match, and business handlers receive the inner protobuf
payload. Recovery requires the
[canonical account cache format](../../../../ops/upgrades.md#account-cache-format-in-rc7).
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
metadata-only write on an older zero-balance account. A newly opened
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
