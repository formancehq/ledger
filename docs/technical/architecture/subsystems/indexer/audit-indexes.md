# Audit secondary indexes

Audit secondary indexes are optional bucket resources in the shared index
registry. A fresh bucket has no audit secondary indexes. Create or drop one
field through the same index commands and `ledger:WriteIndexes` permission
used for ledger indexes. Each operation commits through Raft and is recorded
in the primary audit. Sequence is part of the primary audit ordering.

```bash
ledgerctl indexes create --type audit:timestamp
ledgerctl indexes list --bucket
ledgerctl indexes drop --type audit:timestamp
```

The canonical IDs are `audit:outcome`, `audit:ledger`, `audit:caller_subject`,
`audit:order_type`, `audit:timestamp`, `audit:proposal_id`, `audit:log_seq`, and
`audit:idempotency_key`. HTTP uses `POST /v3/_/indexes` and
`DELETE /v3/_/indexes/{canonicalId}`. gRPC uses the existing `Apply`
`CreateIndex` and `DropIndex` requests with an empty ledger. Read definitions
and local progress with the existing bucket list and status endpoints.

## Local build status

The bucket index status endpoints and aggregated index status report
`IndexEntry.audit_status` (`auditStatus` in HTTP JSON). It contains the local
incarnation's creation timestamp, indexed audit sequence and certified Raft
applied index. An absent local creation timestamp means no state has been
written for the field. A different timestamp identifies a previous incarnation.
The field has completed its first build when the timestamp matches the
registry and the certified applied index is nonzero. A specific filtered read
still requires a certificate covering its pinned horizon.

The business-index cursor and version fields are zero for an audit index.
The CLI reads `auditStatus` for the bucket's text table. Its structured list
still returns the registry definitions consumed by the Operator.

## Query availability

List audit entries without a filter or with sequence bounds to read the
primary audit. Fields beyond sequence require their own registered index.
The server validates the filter grammar before it checks index availability.
References in any AND or OR branch require the corresponding index, even if
that branch simplifies to an empty range.

| State | gRPC | HTTP |
| --- | --- | --- |
| Required index is absent from the pinned registry | `FailedPrecondition`, `INDEX_NOT_FOUND` | 400 |
| Required index is building on this replica | `Unavailable`, `INDEX_BUILDING` | 503 |

A filtered query resolves the registry at its pinned main-store horizon and
checks each required field's creation identity and certificate in the same peer
snapshot that supplies its candidates. The query trims candidates to the
pinned audit head before reading primary entries. Already-serving fields have
independent progress and can catch up while a different field backfills.

## Backfill and recovery

The primary registry records the desired index and its creation timestamp.
The peer store tracks the timestamp, audit cursor and certified Raft horizon
for each field. Changing the incarnation clears that field's rows and resets
its progress in the same batch. The shared business and audit worker commits live rows for serving fields with
the corresponding business rows. A new field backfills in bounded batches
after the shared fold. Each batch commits historical rows and their field
cursor together. The worker keeps each field's target fixed until it can
certify that horizon, even while the business fold advances. After an
interrupted rebuild, the worker can resume from the last persisted cursor. A restarted worker also checks that the current registry
still declares the same incarnation before reusing local rows.

A query checkpoint keeps the registry from its primary checkpoint. Before
publishing the read-index directory, the builder aligns its audit fields to
that frozen primary copy. This covers a live drop or recreation that the shared
worker has already seen by the time the checkpoint is built. The builder
flushes the copy before publishing the directory's readiness marker. See the
[checkpoint capture limits](../read-path/query-checkpoints.md#creation-flow)
for how the builder handles an incomplete frozen field.

Backups capture the primary registry and audit history. A [paired backup](../backup/README.md#read-index-recovery) also captures the
local audit-search rows. The destination resumes the shared fold, completes
any missing backfills and issues fresh local certificates. Without a supported
read index it rebuilds all declared fields.
The offline `ledgerctl store rebuild-audit-index` command derives the same
set from the primary registry and flushes before it reports success.

For RC.7, recreate clusters on fresh volumes. Provision the audit indexes
needed by existing filtered queries before running them. The Operator recovers
ledger index ownership from the registry's `controller_id` field. See the
[upgrade guide](../../../../ops/upgrades.md#signing-schema-4-boundary-next-rc).
