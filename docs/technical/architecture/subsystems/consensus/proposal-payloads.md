# Proposal payloads

## RC.7 format

RC.7 starts an incompatible Raft epoch on fresh WAL and data volumes. Every
new execution command uses `Proposal.payload.batch`; current operational
policy controls use `Proposal.payload.set_cluster_policy`. The decoder rejects
entries that carry only the former top-level `orders` or `technical_updates`
fields. Those deprecated fields remain in the generated message for now, but
they are neither produced nor replayed. A payload-free proposal remains a
consensus barrier. The old two-binary replay probe has been removed because
there is no RC.5→RC.7 in-place upgrade.

```text
Proposal
  header: ID, HLC date, execution plan, predicted index, caller,
          idempotency, signature
  payload:
    batch (11): ExecutionBatch { orders (1), technical_updates (2) }
    set_cluster_policy (12): SetClusterPolicyProposal { policy (1), configuration_only (2) }
    capability_activation (13): retained generic control, no RC.7 producer
```

Current policy proposals include technical configuration in the same revision
as TTL, checkpoint capacity, and metadata limits. They do not wait for an
automatic capability activation. A policy control changes operational state
without business audit entries or logs. Technical updates remain inside the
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
identity is removed only during cross-cluster restore. No RC.1–RC.5 Raft,
snapshot, or audit history can be mounted into the RC.7 epoch. See
[the upgrade boundary](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception)
and [cluster control state](../storage/control-state.md).

## Validation

Unit tests cover payload immutability, rejection of old top-level commands,
technical-only apply, audit integrity, checkpoint boundaries, and current
backup restore. The same-version multi-node scenario must include writes,
leadership transfer, restart, snapshot catch-up, and checker verification.
