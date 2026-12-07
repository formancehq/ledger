# Consensus

The replication and ordering layer (`internal/infra/node`, `internal/infra/transport`). A single Raft group orders every mutation across the cluster; the global log enables system-level atomic bulk operations over multiple ledgers; the hybrid logical clock provides monotonic timestamps across leader changes. Membership retries retain their operation's committed waiter through WAL persistence and durable FSM application. Committed peer routing retains its endpoint and Raft retry owner even when an initial optional-TLS probe precedes the joining listener. Initial peer rows are synced before the WAL ConfState snapshot so an early startup failure cannot strand a restarted learner without peer addresses. WAL compaction follows the acknowledged Raft apply cursor as well as durable FSM state, preserving entries still needed by election scans.

Joining members without a durable cluster config synchronize a donor checkpoint before retained-log apply, even if Raft has already promoted them or a nonzero Raft snapshot was installed before restart, so cache epoch recovery does not depend on their startup threshold.

## Documents

| Document | Description |
|----------|-------------|
| [raft-consensus.md](raft-consensus.md) | Raft consensus implementation, tick validation and effective Ready polling cadence, CP failure model, quorum sizing, leader election, generation-fenced readiness and the capability-specific leader-readiness contract, restart-safe ReadIndex request correlation, retained-log catch-up, snapshot transfer and received-snapshot suffix durability, stalled-stream detection and reconnection, failed-start cleanup, signal cancellation of learner preflight and startup/finalization deadlines, deadline-independent shutdown requests, hook joins, commit drain and terminal readiness callback cancellation and joins, transport shutdown and cleanup, and fail-stop on force-removal persistence failure. |
| [proposal-payloads.md](proposal-payloads.md) | Execution and policy oneof, full-stop upgrade, replay, audit parity, and cutover boundary. |
| [global-log.md](global-log.md) | Two-level log architecture enabling system-level atomic bulk operations. |
| [log-integrity.md](log-integrity.md) | Continuous cross-replica comparison of persisted global log results at a shared durable Raft horizon. |
| [hybrid-logical-clock.md](hybrid-logical-clock.md) | Monotonic HLC timestamps across leader changes and clock skew. |
| [removed-member-registry.md](removed-member-registry.md) | Universal member-identity invariant, committed-only peer routing, and replicated `(nodeID, instanceID)` set that prevents a removed member from silently rejoining and being auto-promoted; replay-safe per-event admission barriers, Pebble force-removal recovery intent, lookup costs, removal write ordering and durable restart states. |
| [controlled-shutdown.md](controlled-shutdown.md) | Raft-ordered admission cutoff, local persistence confirmation, restart behavior, rolling-upgrade capability gate, and operator completion contract. |
| [capabilities.md](capabilities.md) | Stable capability declarations, single-commit automatic activation and creation fence, persisted policy, membership evidence, mixed-version rollout boundaries, `StrictAccountTypes` for STRICT transaction account metadata, `StrictSigningKeyCreate` for signing-key creation, `RevertReversePostingOrder` for reverse-order reverts, `UnifiedClusterConfig` for unified cluster-configuration fencing, `SignedAuditAlgorithm` for algorithm-bound audit proofs, and ID allocation. |
| [operator-suspension.md](operator-suspension.md) | Reversible Ledger v3 stop/start without Raft membership or identity changes, safety gates, and rollout constraints. |

## Related

- [Apply batch completion](raft-consensus.md#apply-batch-completion) — commit, Raft acknowledgment handoff, client results, and draining pending work.
- [FSM](../fsm/) — what every committed log entry feeds into.
- [Storage](../storage/) — WAL, snapshots, and spool that back the Raft layer.
