# Removed-Member Registry

## Introduction

The removed-member registry prevents a removed process from silently rejoining
under the same `(nodeID, instanceID)` identity. Without this guard, a still-live
Pod could re-register and be auto-promoted before scale-down removed it. A fresh
replacement has a new instance ID and can join without clearing the old
identity's tombstone.

## Peer identity

A member's identity is extended from `nodeID uint64` to the tuple `(nodeID, instanceID)`:

- **`nodeID`** — the operator uses `pod-ordinal + 1`; other deployments configure a nonzero uint64. This stays ergonomic for `ledgerctl`, logs, and dashboards.
- **`instanceID`** — a 16-byte random UUID **generated once at the very first boot** of a node and persisted alongside the WAL. It is stable across restarts of the same pod (same WAL, same PVC) and different across pods that have been reprovisioned (fresh WAL, fresh PVC).

The `instanceID` discriminates the removed-process versus replacement distinction:

| Scenario | Same `nodeID`? | Same `instanceID`? | Should rejoin? |
|---|---|---|---|
| Retired pod reconnecting while its tombstone is present | Yes | Yes | **No** |
| Accepted Raft snapshot restores the exact incarnation before a forced removal is confirmed | Yes | Yes | Membership is restored |
| Fresh pod at reused ordinal after scale-up | Yes | No | **Yes** |
| Fresh pod after PVC reprovision (chaos, GitOps drift) | Yes | No | Yes (surfaces the WAL-loss to the operator via [EN-1436](https://formance-team.atlassian.net/browse/EN-1436)'s fail-fast path — orthogonal to this design) |

## Registry durability

The Raft WAL owns the current configuration, peer routes, capability evidence,
and removed identities. A retired incarnation is keyed by `(nodeID,
instanceID)`. The WAL rebuilds an in-memory lookup index on open. The
registry retains confirmed retirements for the cluster's lifetime. An
unconfirmed forced retirement can be superseded as described below. The
registry is technical consensus state outside the business audit and checker. A cross-cluster
restore starts a fresh WAL and discards the source cluster's routes and
retirement history. Membership records and Raft snapshots encode the full
registry, so their serialized size grows with the number of retired incarnations.

### Ordinary removal

The leader captures the target's current instance ID in
`ConfChangeV2.Context`. When a Ready advances the durable commit across that
entry, a single checksummed WAL membership record publishes the HardState,
configuration, routes and retirement fence. Each member derives the same
ordinary retirement from the committed entry. The local process can enforce
the fence as soon as its WAL synchronizes, including when the client has
cancelled and before the FSM applies the entry. The running Raft tracker
applies the committed ConfChange and the node unwires the route. The waiting
RPC still observes local FSM progress and covering snapshot publication.

### Force removal

The leader checks for pending changes that could re-add or promote the target,
validates the target's instance ID and applies the removal to its live Raft
tracker. It synchronizes the reduced configuration, filtered routes and
retirement fence in a single local WAL record at the existing covered index.
The record has no HardState and creates no Raft log entry. The node unwires
the peer after successful persistence.

A crash before the complete record becomes durable recovers the old
configuration and retirement set. A crash after that point recovers both
effects of the removal, independent of the Pebble checkpoint. A persistence
error after the live transition makes the node terminal. At that point the
durable record may or may not have reached disk, and restart resolves the
outcome from the WAL. The live tracker has no safe rollback.

The retirement is initially local to the node that executed the forced
removal. After the local record is durable and emergency admission is
released, the node wakes the confirmation reconciler. Leader readiness also
wakes it to pick up pending removals from the WAL. The reconciler retries
every second. After obtaining a quorum read and observing local apply, the
leader rechecks its term and the target's absence within membership admission. It
proposes a regular `ConfChangeRemoveNode` naming the retired incarnation.
Committing that entry publishes the tombstone and configuration on survivors
that catch up through the Raft log. The WAL clears the pending confirmation
at the same durable boundary and preserves the original retirement fence. A
covering snapshot carries the same history, and installing a snapshot cannot
reopen a confirmation that this member already persisted.

An accepted Raft snapshot can supersede an unconfirmed forced removal. If
the snapshot and its committed Ready suffix configure the same node ID and
instance ID, the replacement WAL drops that pending tombstone from both its
snapshot and membership records. The old WAL still governs recovery until
the replacement becomes active. Once active, restart uses the replacement's
configuration and retirement history. A confirmed tombstone, an absent member,
a different incarnation, or a member with no known identity leaves the
retirement fence in place. After supersession, the restored incarnation is
eligible for refresh and promotion under the usual membership checks.
Restoring a Pebble checkpoint leaves WAL membership unchanged.

An absent ID with a pending confirmation temporarily rejects a fresh
incarnation with `Unavailable`. If a different leader already admitted a
replacement, the reconciler skips the ID while it is configured. A leader
elected before learning of the forced removal may still use the previous
configuration. Operators must follow the
[force-removal preconditions](raft-consensus.md#force-removal-during-consensus-based-membership-changes)
and keep the retired process stopped.

## Admission

`JoinAsLearner`, administrative registration, restart refresh, and automatic
promotion consult the exact tuple. The leader rechecks the fence during
serialized membership admission. A matching identity is refused, while a
fresh instance can reuse the same node ID. The FSM validates the committed
identity and capability payloads and advances its applied index without
persisting a second topology projection.

### Peer-Side Behavior

The peer stores its `instanceID` next to the WAL, in a small file `INSTANCE_ID` (16 raw bytes). Lifecycle:

- **First boot** (no WAL, no marker): `bootstrap/module.go` generates a random UUID and writes `INSTANCE_ID` **before** calling `JoinAsLearner`. The join RPC carries the freshly written value.
- **Subsequent boot** (WAL present, `INSTANCE_ID` present): value is read from disk and used for any RPC that identifies the peer (including `JoinAsLearner`, discovery and restart membership refresh).
- **Subsequent boot** (WAL present, `INSTANCE_ID` missing): impossible under normal operation and fatal. `EnsureInstanceID` detects `CLUSTER_JOINED`, the WAL creation marker, or an existing WAL/snapshot directory and refuses to generate a replacement identity. Rotating the identity while retaining local consensus state would split this peer's identity from the value already replicated in the other members' WALs; recovery requires restoring the original marker or reprovisioning the WAL/PVC as a genuinely fresh instance.

Persistence uses the same directory as the existing `CLUSTER_JOINED` marker (`cfg.RaftConfig.WalDir`), colocated because the two markers share the same lifetime property: they identify a specific `(pod, PVC)` incarnation. Reprovisioning the PVC drops both markers together, which is the correct behavior — a wiped PVC is a genuinely new instance.

### Identity propagation

Peers supply their own `instanceID` through `JoinAsLearner` or the
administrative `AddLearner` request. Each replica persists the identity
of a committed registration in its WAL membership record. `GetPeers`
reads each configured member with its registered addresses and identity in
the same orchestrate command. A joining node seeds its initial WAL snapshot
with the discovered voter routes and the initial ConfState. Those routes
describe the other members. The joining node uses its own `INSTANCE_ID`
marker for its identity.

Committed registrations require both endpoints and a valid identity. Runtime
endpoint changes keep the Raft send loop and retry owner active even if an
optional-TLS probe fails; service clients learn their endpoint through the
service pool. Local self-address overrides on restart or snapshot install
only retain supported capability evidence already committed for that
incarnation. A committed registration is required to add support evidence.

## Recovery after removal

A retained tombstone blocks readmission of the exact removed
`(nodeID, instanceID)` tuple. Snapshot supersession of a pending forced
removal restores membership directly from Raft. A node with its old WAL retains the
`CLUSTER_JOINED` marker and uses `RefreshMembership` on restart; that path
requires the node ID to remain in the committed Raft membership. Deleting a
tombstone alone would not make this restart a supported join.

To reuse a nonzero Kubernetes ordinal after removal, stop the removed process
and provision a new WAL/PVC. The replacement receives a new `instanceID` and
joins through normal learner registration while ordinal 0 remains the seed.
Confirm that the old node ID is absent from `cluster status` before starting
the replacement. Do not reuse the removed member's WAL or clear its tombstone
as a recovery step. A fresh ordinal 0 takes the operator's `--bootstrap` path;
if other members survive, replacing it requires an explicit join to a
surviving peer. The operator does not select that path automatically.

## Regression evidence

- `internal/storage/wal/confstate_commit_test.go` covers torn records,
  recovery, segment rotation, and committed membership in a replacement suffix.
- `internal/storage/wal/snapshot_routes_test.go` covers restart from a WAL snapshot and combines donor history with local
  forced retirement.
- `internal/infra/node/learner_admission_test.go` and
  `remove_node_post_commit_test.go` cover admission and cancelled callers.
- `internal/infra/node/force_remove_durability_test.go` covers publication
  failure, terminal behavior, and recovery after restoring an older business
  checkpoint.

## Alternatives Considered

### Blacklist by `nodeID` Only

Rejected. Pod ordinals (and therefore `nodeID`s) are reused on scale-down/scale-up cycles, so a pure `nodeID` blacklist would permanently block a legitimately-fresh pod after a single scale-down. `instanceID` is the discriminator that makes reuse safe.

### TTL-Based Blacklist

Rejected. No sensible TTL exists: too short → the removed pod is still alive and rejoins (bug re-surfaces); too long → next scale-up is blocked. The value depends on kubelet timing, operator reconcile cadence, and StatefulSet shrink speed, none of which the ledger knows.

### Operator-Coordinated Explicit Unblacklist

An alternative where the operator, on scale-up, clears the tombstone before letting new pods boot. Rejected because:

- Adds a new coordination step on every scale-up.
- Clearing the tombstone before the removed process is fenced could admit that old identity again.
- The `instanceID` mechanism admits a fresh replacement without changing the removed member's tombstone.

### Change the Identity Model Entirely (etcd-style random `memberID`)

Rejected as too invasive. etcd derives `memberID` from a hash of `(cluster-name, peer URLs, timestamp)`, making IDs globally unique across time. This is the mathematically cleanest solution but would require rewriting `nodeID` derivation, `ledgerctl` commands, dashboards, log tooling, and the operator's ordinal-based reasoning. The `(nodeID, instanceID)` tuple achieves the same discrimination property at the identity check, without touching any of the ergonomic layers.

## Related

- [EN-1045](https://formance-team.atlassian.net/browse/EN-1045) — the ticket this design closes.
- [EN-1436 / PR #1478](https://github.com/formancehq/ledger/pull/1478) — orthogonal fail-fast path for `JoinAsLearner` when the leader's Progress carries a stale nodeID after WAL reprovisioning. This design and EN-1436 both extend `JoinAsLearner` admission; the two checks compose (blacklist check first, stale-Progress check second).
- [EN-1413](https://formance-team.atlassian.net/browse/EN-1413) — Pebble-persisted membership, whose ordering guarantees this design relies on (`ForceRemoveNode` persisting ConfState before peer delete).
- [`raft-consensus.md`](raft-consensus.md) — the surrounding consensus mechanics.
