# Ledger changelog

## v3.0.0-rc.7

### Audit indexes

New buckets start without secondary audit indexes. HTTP and gRPC audit
filters that require a missing index now fail with `INDEX_NOT_FOUND`. For a
registered index that is building locally, the server returns `INDEX_BUILDING`.
The request messages and gRPC protocol revision `40` are unchanged. Existing
clients can read primary audit entries by sequence and list the audit without
filters. To restore filtered reads on the new cluster, provision the fields
with the bucket index API and wait for local backfill.

The `IndexID` message adds an audit field variant. The system log adds the
bucket index create and drop payloads. Code that performs exhaustive dispatch
on index identifiers or system logs should handle the new variants.

See the [audit index contract](technical/architecture/subsystems/indexer/audit-indexes.md)
and the [fresh-volume cutover](ops/upgrades.md#one-time-compatibility-break-in-rc7).
