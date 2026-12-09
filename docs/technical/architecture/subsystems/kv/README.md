# Ledger KV

Ledger KV stores opaque byte values under UTF-8 keys scoped to one live ledger. It is separate from typed ledger metadata. The only operations are Get, Put and Delete. Put replaces the value, including with an empty byte sequence. Delete records an audited no-op when the key is already absent. Get returns NotFound for an absent key or ledger.

## Contract

- Keys contain 1–256 UTF-8 bytes. Put defaults to a 4 KiB value limit. The committed cluster policy can lower the key limit or change the value limit up to 1 MiB. A Put above either policy limit returns a validation error. Get and Delete use the absolute key bound. There is no value schema, listing, compare-and-swap, or expiration.
- gRPC `BucketService.GetKV` and HTTP `GET /v3/{ledgerName}/kv/{key}` read a stable primary-store view. The existing consistency router supplies the ReadIndex barrier by default and permits stale reads through the usual consistency metadata/header. gRPC also supports a query checkpoint through `read.checkpoint_id`.
- gRPC `BucketService.Apply` accepts `PutKVRequest` and `DeleteKVRequest` within the existing atomic, signed or unsigned, idempotent batch. HTTP PUT and DELETE use the same Apply path and accept `Idempotency-Key`. HTTP values are raw `application/octet-stream` bodies and responses.
- Get requires `ledger:ReadKV`; Put and Delete require `ledger:WriteKV` on both HTTP and gRPC, including each KV request inside `Apply`. The default `ledger:read` and `ledger:write` mappings include these scopes. Custom scope mappings and restricted Ed25519 key allowlists must grant them explicitly; `ledger:ReadLedger` and `ledger:WriteLedger` alone do not authorize the KV endpoints. Put values are visible through global GetLog and detailed audit entries under the respective log and audit read scopes.
- `ledgerctl kv get`, `put` and `delete` use the gRPC endpoints. The CLI reads Put bytes from a file or stdin and writes Get bytes to a file or stdout without text encoding or a trailing newline; Apply-based writes support request signing, response verification and idempotency keys.
- KV is ledger-local configuration and is allowed on mirror-mode ledgers. Mirror ingestion does not import KV from the source ledger.

## Apply, audit and storage

Admission validates key and value sizes and declares the ledger attribute needed by `loadLiveLedgerReader`. The FSM reads that ledger only through the coverage gate. KV mutation itself has no read dependency: it stages a copied value or deletion in `WriteSet`; Merge writes the last mutation for each key into the same Pebble batch as the log, audit entry and idempotency outcome. An order rejected before Merge leaves no KV projection. The ordered audit item binds the caller's key and value, and the emitted PutKV/DeleteKV log is the replay projection.

Primary keys are `[default bucket prefix][BucketZonePerLedger][SubPLKV = 0x06][ledger name padded to 64 bytes][UTF-8 key]`. Sub-prefix `0x05` remains reserved for retired mirror-cursor rows. The new prefix isolates ledgers and allows `DeleteLedgerData` to purge the entire KV namespace without touching those historical rows. The checker folds successful chain-verified orders and compares every stored KV row against that expectation. Each backup publishes a complete Pebble checkpoint that includes the KV projection, including updates and deletions committed after an earlier checkpoint. Cross-cluster restore retains this per-ledger business state. The namespace is a primary-store projection of audit-bound business truth.

## Upgrade and cost

The new order variants require every RC.6 voter to stop before KV writes are enabled. Follow the [RC.7 rollout](../../../../ops/upgrades.md#ledger-kv-rollout) for the cutover and recovery boundaries. Add the new KV scopes to custom mappings and restricted Ed25519 key allowlists used by KV clients before enabling access.

One Put carries up to 1 MiB in the Raft proposal, audited order, emitted log and Pebble value, so the value limit bounds per-order memory, WAL and backup amplification. Delete carries only the key. Get is one point lookup after the consistency barrier. The checker scans the KV keyspace once per full integrity check. There is no KV preload or cache footprint.
