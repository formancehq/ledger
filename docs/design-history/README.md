# Design History

This archive preserves the technical content of the former proposal directory.
It is non-authoritative: historical API shapes, implementation plans, and open
questions below are not promises of supported behavior. Use the current
contracts linked below for implementation and operation.

## Current contracts and preserved material

| Historical document | Current documentation | Material retained only as history |
|---|---|---|
| [Advanced concepts](advanced-concepts.md) | [Consensus](../technical/architecture/subsystems/consensus/raft-consensus.md), [follower sync](../technical/architecture/subsystems/storage/follower-sync.md), [idempotency](../technical/architecture/subsystems/admission/idempotency.md) | POC mechanisms, examples, and tuning assumptions |
| [Advanced reads](advanced-read-queries.md) | [Read path](../technical/architecture/subsystems/read-path/) | Early storage comparisons, query APIs, and phased rollout proposals |
| [Prepared queries](prepared-queries.md) | [Prepared query contract](../technical/architecture/subsystems/read-path/prepared-queries.md), [filters](../technical/architecture/subsystems/read-path/query-filter.md) | Alternative engines, rejected PIT options, examples, and design decisions |
| [Chart of accounts](chart-of-accounts.md) | [CLI](../ops/cli.md), [API comparison](../technical/contributing/api-comparison.md) | Proposed data model, enforcement alternatives, and default-metadata rationale |
| [Apply reuse](apply-simulation-rfc.md) | [Deterministic FSM](../technical/architecture/subsystems/fsm/deterministic-fsm.md), [Numscript preloading](../technical/contributing/numscript.md#volume-preloading-dependency-resolution) | Rejected universal simulator, bounded alternatives, and investigation gates |
| [Numscript typed metadata](numscript/numscript-typed-metadata-rfc.md) | [Typed metadata](../technical/architecture/subsystems/read-path/typed-metadata.md), [Numscript](../technical/contributing/numscript.md) | Proposed native typed values at the scripting boundary |
| [Numscript WASM](numscript/numscript-wasm-compilation-rfc.md) | [Numscript](../technical/contributing/numscript.md) | Proposed WASM distribution, memory ABI, and host integration |

All seven source documents are retained in full; only their location and trailing whitespace change.
This avoids presenting unimplemented or superseded details as current contracts.

## Documents

### [Problems Solved from v2](../sales/v2-vs-v3.md)
Summary of key problems and limitations from Ledger v2 that have been addressed in Ledger v3.

### [System Limitations](../sales/limitations.md)
Current system limitations based on ID types: maximum ledgers, transactions, and logs.

### [Numscript RFCs](./numscript/)
Draft RFCs for Numscript evolution:
- [WASM Compilation RFC](./numscript/numscript-wasm-compilation-rfc.md) — WASM compilation pipeline
- [Typed Metadata RFC](./numscript/numscript-typed-metadata-rfc.md) — Typed metadata integration

Dependency resolution (formerly the "Static Inputs RFC") is now implemented — see
[Numscript → Volume Preloading (Dependency Resolution)](../technical/contributing/numscript.md#volume-preloading-dependency-resolution).

### [Advanced Concepts](./advanced-concepts.md)
Exploratory documentation on advanced features and concepts.

### [Advanced Read Queries](./advanced-read-queries.md)
Design draft for advanced read capabilities: ListAccounts with prefix filtering, AggregateBalances, ListLogs per ledger, ledger stats, point-in-time reads, and transactions-by-account index. Leverages Pebble's sorted key layout for efficient range scans.

### [Safe Reuse Between Admission Planning and FSM Apply (RFC)](./apply-simulation-rfc.md)
Historical investigation of ways to share typed logic between admission planning
and FSM apply. The recorded decision rejects a universal simulator and leaves
bounded alternatives for further investigation. This is not an implementation
guide.

### [Chart of Accounts](./chart-of-accounts.md)
RFC for declarative account address validation. Explores account segments, constraints, and enforcement modes. For the implemented API, use the [API comparison](../technical/contributing/api-comparison.md); the proposal is not the current contract.

## Graduated to Documentation

- **Typed Metadata** — moved to [architecture/typed-metadata.md](../technical/architecture/subsystems/read-path/typed-metadata.md)
- **Data Retention & Cold Storage** — implemented as chapters/cold storage, then removed before release; history is now permanent in the primary store
- **Numscript Library** — moved to [architecture/numscript-library.md](../technical/architecture/subsystems/scripting/numscript-library.md)

---

**Note**: Documents in this directory are work-in-progress or exploratory. They may not reflect the current implementation.
