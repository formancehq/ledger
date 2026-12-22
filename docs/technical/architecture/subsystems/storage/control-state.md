# Cluster control state

## RC.7 storage boundary

Schema 5 starts a fresh storage epoch. Bootstrap refuses earlier schema anchors
before it opens Raft state or starts workers. The operator also refuses an image
upgrade that would reuse an older StatefulSet's claims. Neither path removes
volumes or remote backup objects. RC.7 backup manifests use version 2; restore
refuses older manifests. See [the upgrade procedure](../../../../ops/upgrades.md#rc7-incompatible-epoch-exception).

On a new store, bootstrap writes the schema anchor and an empty cluster policy
in one Pebble batch, then synchronizes the WAL before recovery. The policy's
operator revision is initially zero. The first leader reconciliation proposes
the desired policy with technical configuration present. A failed batch or WAL
sync stops startup; the next start must resolve the durable anchor before
serving. No old-schema migration or data backfill runs.

Schema 5 also uses length-framed signing-key rows and an algorithm-bound
signed audit preimage. Versions 0–4 fail closed before configuration changes
or recovery; their signing rows and audit history cannot be replayed under the
RC.7 contract.

## Current policy

`ClusterPolicy` is the replicated authority for idempotency TTL, query
checkpoint limit, metadata ceilings, cache rotation, Bloom settings, and hash
algorithm. The last group travels in the same revision as the other fields.
The leader resolves local defaults, clones the shared Bloom configuration, and
proposes the complete desired policy. The FSM applies a higher revision,
accepts an identical revision as a no-op, and rejects a conflicting or older
revision. The apply path reads no node-local flags.

The policy row stays at `ZoneClusterRetained/SubGlobClusterPolicy`. Capability
activations live only in `ZoneClusterRetained/SubGlobCapabilityState`, outside the
policy revision. RC.7 starts with an empty capability row and does not run the
old automatic activation worker or business-proposal readiness barrier.
Configuration proposals cannot change activations: the FSM stages only the
policy row; a capability transition stages only the capability row. The next
configuration revision therefore preserves an activation committed after its
proposal was prepared. Recovery reads both rows and rejects a missing or
invalid capability row in an initialized schema-5 store. Both rows ride in
checkpoints and backups. The remaining generic capability fields are not an
RC.5 rolling-upgrade mechanism.

Each configuration apply writes one policy row; each activation apply writes
one capability row. Admission and membership read the capability row when
selecting or enforcing active IDs, so their work remains linear in the number
of activations and no policy row is decoded for that decision.

The `PersistedClusterState` row carries cache epochs and a derived copy of
technical settings. Applying a policy stages the policy and derived state in
one durable batch. Cache reset and Bloom rebuild can precede commit; a write
failure is therefore fail-stop rather than an in-memory rollback. Recovery
checks a committed unified policy against the derived row before installing
the recovered FSM state.

Same-version Raft replay, audit verification, snapshots, follower sync, and
backup restore must preserve this state. RC.1–RC.5 WAL, audit chains, and
backup artifacts are outside this epoch and cannot be loaded by RC.7.
