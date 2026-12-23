# Feature Matrix

## Write Operations

| Feature | Status | Notes |
|---------|--------|-------|
| Create transaction (postings) | ✅ | |
| Create transaction (Numscript) | ✅ | |
| Revert transaction | ✅ | Standard, `force`, `atEffectiveDate` |
| Force transaction (bypass balance check) | ✅ | |
| Save/delete account metadata | ✅ | |
| Save/delete transaction metadata | ✅ | |
| Bulk operations | ✅ | CREATE_TRANSACTION, ADD_METADATA, REVERT_TRANSACTION, DELETE_METADATA |
| Bulk atomic mode | ✅ | Ledger-scoped for HTTP bulk; cross-ledger via gRPC `Apply` or HTTP `POST /v3/_/apply` |
| Bulk continueOnFailure | ✅ | |
| Create/delete/get/list ledgers | ✅ | |
| Idempotency key | ✅ | BLAKE3 hash-based conflict detection |
| Unique transaction reference | ✅ | Per-ledger uniqueness, HTTP 409 on conflict |

## Read Operations

| Feature | Status | Notes |
|---------|--------|-------|
| Get transaction by ID | ✅ | From any node |
| List transactions | ✅ | gRPC stream with pagination |
| Get account (with volumes) | ✅ | Input/output/balance per asset |
| List accounts | ✅ | Prefix filter, cursor pagination |
| Get/list ledgers | ✅ | |
| List logs | ✅ | System-wide and per-ledger listing |
| Balance aggregation | ✅ | Per-asset aggregation for filtered accounts |
| Ledger statistics | ✅ | Account and transaction counts |

## Numscript

Numscript supports scripted transfers, account routing, overdraft control, and
metadata access. Supported syntax and Ledger-specific restrictions are covered
in the [Numscript guide](../technical/contributing/numscript.md). Use that guide
when validating a script against the current runtime.

## Security

| Feature | Status | Notes |
|---------|--------|-------|
| Ed25519 request signing | ✅ | Envelope pattern with signed_payload |
| Dynamic key management | ✅ | Register/revoke keys via API |
| Mandatory signature enforcement | ✅ | Optional, toggled via API |
| Audit log | ✅ | Records committed proposals and their outcomes; requests rejected before proposal do not all enter Raft |

## Operations

| Feature | Status | Notes |
|---------|--------|-------|
| Maintenance mode | ✅ | Cluster-wide write blocking, dual enforcement |
| Store metrics (Pebble) | ✅ | |
| Store integrity check | ✅ | Hash chain + derived data verification |
| Point-in-time backup | ✅ | Flushed Pebble checkpoint in the supported backup archive |
| Restore pipeline | ✅ | Download, preview, finalize; run the store checker after normal startup when required |
| Cluster management | ✅ | Transfer leader, add/promote learner |
| Disk space monitoring | ✅ | Auto-reject writes when storage full |

## Event Sinks

HTTP is built in. Kafka, NATS, ClickHouse, and Databricks require their
corresponding build tags. See the [event sink contract](../technical/architecture/subsystems/events-mirror/).

| Sink | Status |
|------|--------|
| NATS | ✅ |
| Kafka | ✅ |
| ClickHouse | ✅ |
| HTTP webhook | ✅ |
| Databricks | ✅ |

## Intentionally Removed from v2

| Feature | Reason |
|---------|--------|
| `preCommitVolumes` in responses | Use the dedicated volume read endpoints |

`postCommitVolumes` is part of every transaction and is returned on all transaction responses (create, revert, get, list, prepared-query) as an immutable per-transaction snapshot.

---

For the full technical comparison, see [api-comparison.md](../technical/contributing/api-comparison.md).
