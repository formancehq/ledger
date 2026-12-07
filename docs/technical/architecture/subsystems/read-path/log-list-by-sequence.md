# Listing logs by sequence

`BucketService.ListLogs` and `GET /v3/_/logs` read one finite page of native
`common.Log` records ordered by `Log.sequence`. The cursor is an exclusive
global sequence in either direction. A first page without a filter includes
system logs and logs from every ledger. `QueryFilter.ledger` matches an Apply
log's ledger name; system logs fail that leaf, so `NOT ledger == x` can include
them. `logId` means the Apply log's ledger-local ID across all ledgers, not the
cursor key. `date` means the Apply log's ledger-local date. Boolean AND, OR,
and NOT operate on the complete native-log universe. The published gRPC
`ListLogsRequest.ledger` field remains as a deprecated alias, intersected with
the explicit filter outside its depth budget. A contradictory filter is empty.

Each page pins one main-store snapshot; pages do not share a snapshot. An
unfiltered request scans the native log keyspace from its sequence
cursor. A filter may use the log property postings when the peer read store
is marked as built from sequence zero, its property-posting cursor covers the main
snapshot's native sequence, and its Raft certificate covers that snapshot's
applied index. The aligned index snapshot and main handle remain open for the
cursor's lifetime. Candidate sequences ahead of the main pin are ignored;
log payloads and the final predicate are always read from the pinned main
store. If the projection is absent or behind, the request scans the native
keyspace instead of serving partial indexed results. A routed default live
read first obtains a local ReadIndex barrier (or routes to the leader); stale
reads skip it. A query checkpoint uses its frozen stores and the same marker
gate. Historical log projection redacts sensitive fields before delivery.

The fallback scan's memory is bounded by the requested page and one decoded
log, but visits are not bounded by page size. On an Apple M5 Pro, an absent ledger predicate over
1,000 native logs took 51.7 µs per two-item page request; 10,000 logs took
551.4 µs (`BenchmarkReadLogsBySequenceSparse`, 20 iterations, Nix development
environment). The 10.7× ratio for 10× history is the expected linear cost.
Do not treat every filter as bounded-work: a date range materializes matching
sequences, as value ranges elsewhere in the compiler do, and a NOT-only tree
uses the native scan. The existing peer
indexes cannot supply a globally sequence-sorted page: `llog` keys are
`[ledger:64][localID:8]` (73 bytes including prefix), and `lldt` keys are
`[ledger:64][date:8][localID:8]` (81 bytes). Neither contains system logs.
`lldt` is optional and may be in backfill. Materializing their results and
sorting them globally also has unbounded memory and work for broad ranges.

## Sequence-valued property projection and work bounds

The list query's entity key is the native log sequence, never a ledger-local
log ID. The peer read-store projection stores sequence-valued postings for
ledger name, local log ID, and date.
A log with a local ID shared by another ledger contributes two distinct
sequence positions to the ID posting. A system log belongs to the native-log
universe but has no ledger, local ID, or date posting. Boolean operations work
on sorted sequence sets for positive indexed leaves. The current collector
materializes and sorts even exact-value candidate sets. AND chooses the
smallest available candidate set and checks the full predicate against each
native log; OR unions candidate sets when every branch is indexable. A NOT-only
tree, or an OR with a non-indexable branch, scans native logs. A global date
range is not monotone in sequence across ledgers, so its candidates must be
sorted, as in other value-range compilers. The response page is bounded, but
a broad indexed predicate can use memory and work proportional to its
candidates. No O(page) claim is made.

The existing `llog` and `lldt` keyspaces serve ledger-local compiled queries.
Removing the ledger from either key would collide on local IDs and would not
make date-ordered keys sequence-ordered. They can be removed only after those
readers are migrated to the sequence projection. Their old on-disk encoding
does not need to be retained if the peer read store is rebuilt safely during
upgrade; no committed native log, audit record, snapshot, or backup may be
discarded for that purpose.

The projection is derived peer state, never FSM or audit truth. The indexer
writes ledger, local-ID, and date postings in the same read-store batch as its
normal cursor and a distinct property-posting cursor. At boot, only a read store
whose recovered cursor is zero gets the durable property-index marker. After it
replays native logs from zero, the property-posting cursor and Raft certificate
prove coverage. Running an older indexer against a read store already used by
this version, then upgrading it again, is not a supported procedure. A pre-existing RC read
store with a nonzero cursor has no marker and keeps serving the native scan;
this release does not migrate or erase it. A future migration must replay
released RC native logs without deleting or rewriting them, persist its own
progress through restart, and switch the marker only after full coverage.
Cross-cluster restore can rebuild this peer projection from restored native
logs, but a non-empty delta restore test remains required for that migration.

## Client and rolling-upgrade impact

The method and published fields keep their wire numbers and types, and service
protocol revision stays 40. `ListLogsRequest.ledger = 1` is still accepted but
is optional and deprecated; `options = 2` is unchanged. Existing local-ID
cursor tokens have the same syntactic envelope as new global cursors and
cannot be distinguished reliably. Clients must discard old tokens at cutover.
The old HTTP `GET /v3/{ledgerName}/logs` route is removed; clients use
`GET /v3/_/logs?filter=ledger == ...` and restart pagination. The HTTP detail
route remains `GET /v3/_/logs/{sequence}`.

Bucket-wide listing requires `ledger:ReadLogs`. The default virtual `ledger:read`
mapping includes it. Custom mappings and granular tokens must add it; a
legacy `ReadLedger` grant alone no longer authorizes listing. During a rolling
upgrade, old nodes still use ledger-local semantics and `ReadLedger` while new
nodes use global semantics and `ReadLogs`. Clients that need uninterrupted
access require both grants until all servers are upgraded, and must start new
global pagination only after the rollout. This changes response semantics and
authorization without changing committed, Raft, snapshot, backup, or audit
formats. A future operation-type filter needs its own validated condition arm
and indexed/scan implementation; no such filter is promised now.
