# Proposal payloads

## RC.7 format

RC.7 starts an incompatible Raft epoch on fresh WAL and data volumes. Every
new execution command uses `Proposal.payload.batch`. Operational policy
controls use `Proposal.payload.set_cluster_policy`. A payload-free proposal
remains a consensus barrier. RC.7 reuses the former top-level `orders` and
`technical_updates` tags 2 and 9 for `date` and `batch`, respectively.

```text
Proposal
  header:
    id (1), date (2), execution_plan (3), predicted_index (4),
    caller_snapshot (5), idempotency (6), signature (7),
    required_capabilities (8)
  payload:
    batch (9): ExecutionBatch { orders (1), technical_updates (2) }
    set_cluster_policy (10): SetClusterPolicyProposal { policy (1) }
    capability_activation (11): retained generic control, no RC.7 producer
```

Current policy proposals include technical configuration in the same revision
as TTL, checkpoint capacity, and metadata limits. They do not wait for an
automatic capability activation. A policy applied at a higher revision writes
one `AuditClusterPolicy` audit entry and no logs; admission waits for the
committed audit key before proposing it, and the FSM stops apply if the key is
absent or the audit sequence is exhausted. A same-revision no-op or a rejected
policy writes no entry. Technical updates remain inside the
execution batch and carry their own preload coverage bits.

## Apply and recovery

The leader serializes the final proposal before index reservation. The
predicted index is appended under the proposal lock and checked by the FSM
against the actual Raft index. A mismatch fails before business mutation or
audit capture. The FSM reads only the batch or control payload, applies
technical updates and orders deterministically, and records the relevant
business result in the audit chain. Its read horizon is the declared
`ExecutionPlan` coverage; it does not fetch Pebble rows on the apply path.

Replay after a same-version restart and follower snapshot installation must
decode the same payload and produce the same state and audit hashes. The
checkpoint contains the current policy and applied index; source-cluster
identity is removed only during cross-cluster restore. No RC.1–RC.6 Raft,
snapshot, or audit history can be mounted into the RC.7 epoch. See
[the upgrade boundary](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception)
and [cluster control state](../storage/control-state.md).

## Validation

Unit tests cover payload immutability,
technical-only apply, audit integrity, checkpoint boundaries, and current
backup restore. The same-version multi-node scenario must include writes,
leadership transfer, restart, snapshot catch-up, and checker verification.
The separate Operator cutover scenario checks refusal to deploy RC.7 over
populated RC.6 WAL and data PVCs, then exercises fresh-volume startup.
