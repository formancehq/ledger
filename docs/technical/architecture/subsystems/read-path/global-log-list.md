# Global log listing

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

The current implementation opens one main-store read handle per page, seeks
the native log keyspace by sequence, scans in the requested direction, and
evaluates the filter against decoded logs. The result is a fixed main-store
snapshot for that page; pages do not share a snapshot. A routed default live
read first obtains a local ReadIndex barrier (or routes to the leader) before
opening that handle. A stale read skips the barrier. A query checkpoint uses
its frozen main store. No read-index alignment or lease is required because
neither payload nor predicate consults the peer read store. Historical log
projection redacts sensitive fields before delivery.

Memory is bounded by the requested page and one decoded log, but visits are
not bounded by page size. On an Apple M5 Pro, an absent ledger predicate over
1,000 native logs took 51.7 µs per two-item page request; 10,000 logs took
551.4 µs (`BenchmarkReadGlobalLogsSparse`, 20 iterations, Nix development
environment). The 10.7× ratio for 10× history is the expected linear cost.
Do not treat this path as an indexed, bounded-work filter. The existing peer
indexes cannot supply a globally sequence-sorted page: `llog` keys are
`[ledger:64][localID:8]` (73 bytes including prefix), and `lldt` keys are
`[ledger:64][date:8][localID:8]` (81 bytes). Neither contains system logs.
`lldt` is optional and may be in backfill. Materializing their results and
sorting them globally also has unbounded memory and work for broad ranges.

## Derived projection required before bounded-work claims

A future peer read-store projection can partition global sequences into fixed
size blocks and store a presence bitmap for each ledger and each log ID, plus
date min/max and exact date postings within each block. Boolean operations
combine postings within a block and enumerate set bits in sequence order;
NOT complements against that block's native-log universe bitmap, including
system logs. A date range can skip blocks with no overlapping date and check
exact postings in the rest. The block size bounds working memory. An adversarial
date distribution may still require visiting many blocks; no strict O(page)
visit guarantee should be stated until the cost shape is measured and proven.

The projection is derived peer state, never FSM or audit truth. A migration
must build it from released RC native logs without deleting or rewriting
those logs. The indexer would commit block postings and a progress cursor in
one read-store batch, resume from that cursor after restart, and fold new logs
while historical backfill runs. Reads must use the current main-store scan
until a projection readiness certificate covers their fixed main snapshot;
they must not return a partial indexed page. Query checkpoints need the same
certificate before their ready marker is published. Cross-cluster restore may
rebuild this peer projection from restored native logs; a non-empty delta
restore test must prove that outcome. This plan has not been implemented here.

## Client and rolling-upgrade impact

The method and published fields keep their wire numbers and types, and service
protocol revision stays 40. `ListLogsRequest.ledger = 1` is still accepted but
is optional and deprecated; `options = 2` is unchanged. Existing local-ID
cursor tokens have the same syntactic envelope as new global cursors and
cannot be distinguished reliably. Clients must discard old tokens at cutover.
The old HTTP `GET /v3/{ledgerName}/logs` route is removed; clients use
`GET /v3/_/logs?filter=ledger == ...` and restart pagination. The HTTP detail
route remains `GET /v3/_/logs/{sequence}`.

Global listing requires `ledger:ReadLogs`. The default virtual `ledger:read`
mapping includes it. Custom mappings and granular tokens must add it; a
legacy `ReadLedger` grant alone no longer authorizes listing. During a rolling
upgrade, old nodes still use ledger-local semantics and `ReadLedger` while new
nodes use global semantics and `ReadLogs`. Clients that need uninterrupted
access require both grants until all servers are upgraded, and must start new
global pagination only after the rollout. This changes response semantics and
authorization without changing committed, Raft, snapshot, backup, or audit
formats. A future operation-type filter needs its own validated condition arm
and indexed/scan implementation; no such filter is promised now.
