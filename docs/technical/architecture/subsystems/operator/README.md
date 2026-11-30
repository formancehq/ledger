# Ledger Operator

The Ledger v3 Operator owns the Kubernetes lifecycle of a Raft cluster: the
`Cluster` contract, StatefulSet, Services, credentials, PVC lifecycle,
deletion protection, and operational controllers that must remain outside the
deterministic Ledger FSM.

The Cluster configuration validation rejects duplicate `spec.extraEnv` names
and names already emitted by the Operator's environment builder. It checks
every TLS reconciliation phase before changing the workload and surfaces a
collision through `ConfigValid=False`. Optional typed settings are reserved
only when they emit a variable; credential key and cluster-secret injection are
reserved for later registration or TLS rollout. See [deployment configuration](../../../../ops/deployment.md).

Explicit `whenScaled: Delete` cleanup records the previous replica count and
an inventory of authorized PVC/PV identities on the StatefulSet before Raft
membership removal and replica reduction. Each retry uses that inventory,
revalidates ownership and binding, and sends UID/resourceVersion-preconditioned
PVC deletes. A replacement with the same name is never adopted as a target.
Both markers remain until accepted deletion requests complete; `Retain` cancels
remaining Operator cleanup. See the
[operator scale-down contract](../../../../../misc/operator/README.md#overview).

Ledger CR target identity is fixed at creation by API-server CEL transition
rules on `spec.name` and `spec.clusterRef`. This prevents a Pending creation,
promotion, index update or finalization from being redirected by a spec edit.
The controller continues to use the admitted target and keeps best-effort
external deletion semantics. Existing drift must be recovered with reconcilers
stopped before installing the rules; the applied-spec hash does not retain the
original target. See [Ledger target identity](../../../../../misc/operator/README.md#ledger-target-identity)
for the upgrade procedure and same-name Cluster replacement boundary.

Mirror-to-normal promotion explicitly reads live, linearizable Ledger mode
before proposing the transition, overriding pod consistency and checkpoint
environment settings. Normal mode repairs stale mirror CR status after a lost promotion response or
status write, including after controller replacement. See
[mirror promotion recovery](../../../../../misc/operator/README.md#mirror-promotion-recovery)
for mutation order, retry conditions and the index-reconciliation handoff.

Objects derived from a Cluster name are owned only through a controller
reference carrying the Cluster UID. The operator never adopts, mutates,
deletes or execs into a same-name object it does not control, and reports the
conflict as `ResourceNamesAvailable=False`.

Credentials seed Secrets and replicas carry a controller reference to the
Credentials UID, while Credentials status records each Secret UID. The
reference alone is not proof of authorship. Legacy Secrets without recorded
UIDs are accepted only when prior status identifies their key and, for
replicas, their exact namespace and name. See [Credentials Secret ownership](../../../../../misc/operator/README.md#credentials-secret-ownership).

## Documents

- [Declarative storage reconciliation](storage-reconciliation.md) — configured
  PVC minima/profiles, actual CSI status, durable claim-template recovery,
  scale-down retention and guarded layout deletion.
- [Derived object ownership](derived-object-ownership.md) — ownership checks on
  writes, prunes, status and execs, conflict reporting, and accepted races.
- [Automatic PVC expansion](volume-auto-expansion.md) — opt-in capacity policy,
  measurement path, convergence, cooldown, failure modes, and observability.

The Cluster CRD fixes the WAL and data PVC/hostPath choice at creation. Its
transition rules normalize omitted persistence fields to PVC, so removing and
readding those fields cannot bypass the check. The reconciler compares desired
backends with the existing StatefulSet before any recovery or workload mutation.
If an older operator already removed the StatefulSet, surviving Pod volumes
must agree with the desired backend; a previously running Cluster without a
trustworthy storage source fails closed. An initial ClusterID/status update
before first workload creation does not count as evidence of prior storage.
This protects a rolling operator/CRD upgrade.
An existing authenticated size/profile recovery journal continues its saved
replacement before evaluating later desired changes. Neither admission nor the
reconciler treats a drain as permission to change storage. Existing PVC and
hostPath Clusters retain their current backend. Utilization-based automatic PVC
expansion changes live claims without replacing claim templates. An explicit
increase to `wal.size` or `data.size` may align claim templates through the
durable StatefulSet replacement path described in
[declarative storage reconciliation](storage-reconciliation.md).
