# Account current-state lifetime

An account incarnation is the current-state lifetime of one ledger address. Its
primary row stores persistence, insertion, update and first-usage dates, a birth
sequence, the number of persisted volume cells, and the number of cells with
nonzero balance. A birth sequence is the log sequence of the successful order
that opened the incarnation. It remains unique after checkpoint restore.

After each successful order, an EPHEMERAL account closes when its live cell
count reaches zero across **all** assets and colors. This includes metadata-only
ephemeral accounts. The next order sees the closure and can open a fresh
incarnation with zero cumulative volumes and no old metadata. A zero-balance
cell retains its cumulative values between orders while its account stays
open. NORMAL accounts retain current state at zero balance. TRANSIENT accounts
retain their proposal-wide balance validation.

The closing order's log records the closed addresses. The proposal overlay
drops that lifetime's current volumes and metadata before the next order.
Skipped and unsuccessful orders cannot trigger a transition. A rejected
proposal drops the whole overlay. On success, the FSM stages account range
deletions before writing surviving volume and metadata rows, so a later
incarnation's writes survive the same atomic Pebble commit. Transaction and
audit history are retained. The read index and [usage counters](../usage/counters.md#complete-account-closure)
consume closures in log order. `GetAccount` returns 404 for an EPHEMERAL address
without a current incarnation.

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
Numscript preparation projects prior order closures from the same touched
accounts and their covered volume bases so a later read observes the reset.

The cache lookup adds no coverage keys, Pebble reads or Raft bytes. Volumes
and account metadata use `VolumePairValue` and `AccountMetadataValue` in
memory and in persisted cache rows. The write set encodes one account
envelope per mirrored row. The messages carry their protobuf payload
and an optional birth sequence. The payload is absent on tombstones. An
unbound absence marker leaves the birth absent, while a value from birth zero
sets it explicitly. The generic cache and write overlay select entries using
operations supplied by their callers. Admission validates a hit against the
owner birth. Order processors compare the covered owner against the candidates
and unwrap the inner protobuf payload. Recovery requires the
[canonical account cache format](../../../../ops/upgrades.md#account-cache-format-in-rc7).
A TRANSIENT account can have a
dated incarnation from an earlier persistence mode. A steady TRANSIENT
account that stores metadata gets an owner for seed provenance without
exposing account dates. Apply uses declared cache keys and performs no Pebble
reads to discover purge candidates.

A chart change reclassifies the accounts written by earlier successful orders
in the same proposal. The chart order can close one of those accounts if it
becomes EPHEMERAL with zero live cells. It does not enumerate persisted
accounts or reclassify accounts untouched in that proposal. A subsequent
account write uses the chart visible at that order. This includes the case
where an older NORMAL zero-balance account receives a metadata-only write
under an EPHEMERAL type. Chart orders reuse the account state already covered
by prior writes.

Canonical audit replay and the primary-store checker derive the same
per-order lifecycle from verified audit history. Complete checkpoints retain
the surviving incarnation and its current state.
