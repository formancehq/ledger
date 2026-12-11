# Read-store event keys

The metadata value index (`0x01`), entity-existence index (`0x02`), and
account-by-asset index (`0x0C`) are
append-only event logs. A mutation never deletes a row: it appends an event
stamped with the raft sequence that produced it, and a reader resolves the
membership that held at its own pinned sequence.

This is what lets a filtered read answer from exactly one committed state.
Everything else in the read path can be aligned by ordering (open the main
handle first, wait for the fold to reach it — see
[read-snapshot-consistency.md](read-snapshot-consistency.md)), but a metadata
value can be *revoked*, and no ordering recovers a row the fold has already
deleted. Only history does.

## Key layout

```
[prefix][ledger 64B][ns][metadataKey\x00][version 4B][encodedValue][entity]\x00[raftSeq 8B BE][op 1B]
```

`op` is `ADD` (`0x01`) or `DEL` (`0x00`). The exists index uses the same shape
with the null flag in place of the encoded value. The account-by-asset key is
`[0x0C][ledger 64B][assetBase\x00][precision 1B][account\x00][color\x00][seq BE8][op]`:
its group is one volume cell, `account\x00color`. A posting appends `ADD` when
its cell is still held once the proposal commits and `DEL` when the proposal
evicted it (`LedgerLog.purged_volumes` or `ephemeral_volumes`); TRANSIENT cells
with no persisted row (never persisted, or already drained and purged) append
nothing. A cell persisted before its account type became TRANSIENT is kept
until drained, then purged, like an EPHEMERAL cell. An account matches `has asset` while any of its cells for the
asset resolves to `ADD`, so the account readers
(`NewAccountAssetResolveIterator` and its reverse twin) emit each account once
and skip its other cells. Colors, like accounts, contain no NUL.

### Account-by-asset format marker

`[0xFE][0x0A]` holds the account-by-asset format. Earlier releases wrote
per-account touch rows without color or eviction, which cannot answer
membership and cannot be converted. `readstore.New` therefore upgrades a store
without the marker before returning it, so no read can observe a live store in
the earlier format. This holds for every writable open, including the offline
`ledgerctl store` tools. One batch deletes the whole `0x0C` zone, returns every live
account-asset index to an initial build at a fresh version, deletes its
backfill cursor, and writes the marker; a store without any index only gets the
marker. The index builder's boot then schedules the backfill, and queries
report the index as building until it completes. `OpenReadOnly` never upgrades:
the query compiler refuses `has asset` on a read index without the marker, so a
frozen query checkpoint taken before the upgrade answers it with
`INDEX_NOT_FOUND`. Index readiness is checked first, so a checkpoint whose
account-asset index was still building at capture, before the upgrade or during
the rebuild, answers `INDEX_BUILDING` and never leaves that state.

Two details are load-bearing:

- **The `\x00` terminator after the entity.** Entities are variable-length, so
  without it the sequence bytes of entity `a` would sort into the events of
  entity `ab`. Entity ids cannot contain NUL (account addresses are
  `[a-zA-Z0-9:_-]+`; transaction ids are their fixed 8-byte encoding).
- **`DEL` sorts before `ADD`.** A same-sequence pair resolves to `ADD`, which
  is what makes a rewrite racing a live dual-write at one sequence harmless.

## Resolution

Events of one `(value, entity)` group are key-adjacent and sequence-ascending,
so a reader resolves in a single forward pass: within a group, the last event
at or below the pin decides — `ADD` means the entity matches, `DEL` or nothing
means it does not. Groups never consult each other, so iteration stays one
ordered scan (`iterator_event_resolve.go`).

The forward and reverse readers and the GC share one key decoder for these
three event zones. Traversal, seek bounds, and exhaustion proofs remain
direction-specific. A malformed event makes the current GC slice fail without
committing its queued deletes; the builder retries that zone and reports the
error until the corrupt row is repaired.

Account-by-asset (`0x0C`) appends one event per touch of a cell, so its
readers avoid a linear walk through a cell's history. Forward resolution reads
the first event of a cell and steps once; when the cell has more events it
seeks to the latest one at or below the pin. Reverse resolution reads the last
event of a cell and seeks to the latest one at or below the pin only when that
last event is above it. In both directions a held cell emits its account and
seeks past the account's remaining cells; an evicted or not-yet-visible cell
moves to the adjacent cell. Each cell costs at most one step and two seeks,
independent of the number of touches. This is an iterator-operation bound, not
a constant disk-I/O guarantee: Pebble seeks still depend on its table layout.
The generic metadata and exists readers fold all events in each group.

A transition away from a value therefore writes into *two* ranges: an `ADD` in
the new value's range and a `DEL` in the old value's own range. Without the
second write, "does E match V at P?" could not be answered from V's range
alone.

```
seq 10:  set  k=red  on E   →  [red][E][10][ADD]
seq 25:  set  k=blue on E   →  [blue][E][25][ADD] + [red][E][25][DEL]
seq 40:  unset k     on E   →  [blue][E][40][DEL]

pin 15 → red        pin 30 → blue (red's own range says DEL@25)        pin 45 → neither
```

## Reclamation

History is not kept forever. `GCEventZone` walks a zone incrementally under
the builder's tick budget and applies one rule per group: every event below
the watermark is droppable **except** the latest, and that one survives only
if it is an `ADD` (a `DEL` decides the same verdict as absence, so the whole
dead group goes). Verdicts at every admissible pin are unchanged by a pass —
that is a test, not a claim.

In `0x0C` and its account-first mirror `0x0E`, a group is one cell, so an
evicted cell is reclaimed whole and both zones shrink to cells still held.

The budget applies inside a group. Each slice compares adjacent events below
the watermark and commits deletion of superseded predecessors. If a slice
shortens a group, the next slice starts at that group's prefix and reads its
surviving anchor again. This also catches a historical event written behind
the cursor between slices. A group with no deletions after at least two rows
can be skipped: any remaining rows are at or above the watermark. A malformed
row aborts the slice before its pending batch is committed; it does not become
evidence for deleting neighboring rows. A one-row requested budget is raised
to two rows, the minimum needed to compare adjacent events.

The watermark is the part that needs care. A pin is read from a main-store
handle *before* it can be registered, so it can be arbitrarily older than the
fold cursor, and a pass that swept at the cursor would reclaim beneath a pin
about to be used. `LeaseRegistry` closes that under one lock
(`read_lease.go`):

- `BeginGC(cursor)` lowers the proposed watermark to the minimum live pin and
  publishes the result as a monotone **reclaim floor**;
- `Acquire(seq)` refuses any pin below that floor, and the reader re-reads its
  handle — which only moves the pin forward — instead of resolving a group
  whose history is already gone.

A reader racing a pass therefore either registers first (and is covered by the
watermark the pass sweeps with) or arrives after (and is refused). Publishing
the floor after the walk would reopen exactly that gap.

### Edge-triggered cycles

The indexbuilder keeps an in-memory cycle state independently for `0x01`,
`0x02`, `0x0C`, and `0x0E`. An inactive zone starts a full traversal only when it has never
completed one, its effective lease-bounded watermark advanced, or its local
committed write epoch advanced. A traversal remains budgeted to 4,096 keys per
wake and captures one stable `(watermark, write epoch)` tuple at its start.
Changes observed while that traversal is active schedule another full pass;
they never widen the watermark of a prefix that was already scanned. This is
what makes a historical event written behind the resume key visible to the
follow-up pass.

`WriteBatch` marks a zone only after an event-key put succeeds. The builder
captures those marks before `Flush`, commits, and only then increments the
affected zone epochs. A failed or cancelled commit advances no epoch. Normal
live-fold and rewrite events are generally stamped at or above the current
watermark, so an epoch-triggered full pass is deliberately conservative; it
principally protects historical and late writers such as index backfills
without coupling GC correctness to producer-specific sequence assumptions.

Cycle state and epochs are not persisted because the read store is a
rebuildable per-replica projection. After restart, the first positive watermark
therefore performs a conservative full traversal. Watermark zero keeps the
existing fast path and performs no scan. A failed slice retains its exact
resume key and captured tuple for retry, while the other zones continue and
may complete independently. Iterator failures abort before the current group is
settled or the pending delete batch is committed, so a partial traversal can
never be recorded as completed coverage.

## Version activation

A schema rewrite builds a new version's keyspace and stamps **every** event it
writes with the single FSM sequence it read from. A reader pinned below that
sequence would find no event at or below its pin for any entity, and resolve a
fully populated index as empty — indistinguishable from "nothing matches".

`IndexVersionState.ActivationSequence` records the sequence a promoted version
became resolvable at, and `PinnedVersionResolver` reports such a version as not
yet live for pins below it, so the query surfaces `ErrIndexBuilding` instead of
an empty page. A version built by an initial backfill carries no activation
sequence: its events hold the sequences of the logs they were folded from, so
every pin resolves them correctly.

## What still uses plain keys

Other add-only limbs — timestamp, inserted_at, address→tx (all roles),
reference, reverted_at — keep their plain rows. Membership there is never
revoked, so fold-ahead can only *add* rows, and the per-row keep against the
pinned main handle (`MainHorizonKeep`) restores exactness without a format
change. The reverse map (`0x03`) also keeps prompt deletion: it is builder
bookkeeping, never query-facing, and the index builder maintains it
as-is.
