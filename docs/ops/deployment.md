# Deployment

## Overview

This document describes the different deployment methods for Ledger v3, from local configuration to production deployment on Kubernetes.

### Service protocol compatibility

Deploy the server and `ledgerctl` from the same delivery, and update other gRPC
service clients to declare the protocol they implement. Servers implementing
EN-1851 reject business RPCs with a missing or different protocol revision.
Servers predating EN-1851 do not enforce this gate: the new CLI sends a protocol
declaration without a preflight, so it cannot protect calls to an older, ungated
server. Through RC.6, the service protocol revision is 40. For RC.7, check the
release changelog for any revision change and API breaks. From RC.8 onward,
the remaining RCs keep the revision shipped with RC.7. Data-preserving RC
upgrades normally roll. A data-preserving upgrade that crosses a boundary
listed by the operator follows the stopped procedure in
[server upgrades](upgrades.md#operator-required-stopped-restart), which lists
each boundary. RC.7 requires the
[fresh-storage cutover](upgrades.md#one-time-compatibility-break-in-rc7).
The protocol match alone
does not prove that Raft apply and persisted data remain compatible. See the
[service protocol contract](../technical/architecture/subsystems/api/protocol-compatibility.md)
and [server upgrades](upgrades.md) for the required validation.

## Local Deployment

### Prerequisites

- Go 1.27+
- Just (command runner)
- Optional: Nix with Flakes

### Starting a Single Node (Bootstrap)

```bash
just run

# or manually
go run . run \
  --node-id 1 \
  --cluster-id local-dev \
  --bind-addr 127.0.0.1:7777 \
  --grpc-port 8888 \
  --wal-dir ./wal/node-1 \
  --data-dir ./data/node-1 \
  --http-port 9000 \
  --bootstrap
```

The `--cluster-id` value identifies the cluster and is persisted in the data directory. The `--bootstrap` flag initializes a new single-node cluster. It must be used only on the first node and only on the first start.

### Command Structure

The CLI uses a subcommand structure:

```bash
ledger run [flags]
```

Capability activation is automatic, not deployment configuration. For the
stopped RC.4 to RC.5 upgrade, keep the existing flags. The independent worker
activates capabilities after all voters and learners commit support evidence.
Business admission waits from that readiness point until activation commits,
including after drain release; ordinary configuration updates can still proceed.
This mechanism does not register any business capability by itself. See
[activation and rollback limits](upgrades.md#configuration-and-capability-state).

Available flags for `run`:
- `--node-id`: Numeric node ID for this instance (must be non-zero)
- `--cluster-id`: Cluster ID for inter-node communication and persisted configuration validation (required)
- `--bind-addr`: Address to bind to for Raft transport (internal inter-node communication, default: `0.0.0.0:7777`)
- `--grpc-port`: Port for gRPC service API (external client-facing, default: `8888`)
- `--grpc-peer-port`: Port for authenticated inter-node service forwarding (defaults to `--grpc-port + 1`, or `8889` with the default public port)
- `--advertise-addr`: Address to advertise to other nodes (defaults to bind-addr)
- `--wal-dir`: WAL directory for Raft (default: `./wal`)
- `--data-dir`: Data directory for application storage (default: `./data`)
- `--bootstrap`: Initialize a new single-node cluster (mutually exclusive with `--join`)
- `--join`: Raft transport address of an existing cluster member to join as a learner (e.g., `--join node-1:7777`; mutually exclusive with `--bootstrap`). Discovery and learner registration go through the inter-node `ClusterBootstrapService` on the RaftServer — no user JWT is required. Over TLS, if the target cluster enforces a `--cluster-secret` and this node's secret is missing or wrong, startup **fails fast** with an actionable error rather than retrying forever (EN-1080). An `optional` listener also accepts legacy plaintext peers without the secret during migration. A `--cluster-id` the target does not accept fails fast in either transport mode (EN-2738). See the [`--cluster-secret`](cli.md#server-cluster-secret-flag) section.
- `--learner-promotion-threshold`: Max log entry lag before auto-promoting a caught-up learner to voter (default: `100`, `0` = disable auto-promotion)
- `--http-port`: HTTP server port (default: `9000`)
- `--health-check-interval`: Interval between disk usage health checks; must be greater than zero (default: `30s`)
- `--health-wal-threshold`: WAL volume usage threshold, 0.0-1.0 (default: `0.8`)
- `--health-data-threshold`: Data volume usage threshold, 0.0-1.0 (default: `0.8`)

The public service address uses the host from `--advertise-addr` and the port
from `--grpc-port`. Inter-node service forwarding uses the same host with
`--grpc-peer-port`; Raft continues to use the port from `--bind-addr`.
IPv6 hosts retain their brackets.

At the rc.4 → rc.5 boundary, the first rc.5 startup rewrites legacy membership
rows that still contain the public service port to `--grpc-peer-port`. The
migration runs after WAL replay and snapshot recovery, commits the converted
rows atomically, and records a store-level format revision. This RC upgrade
path is supported for Operator-managed Clusters, which give every Pod the same
public and peer gRPC ports; manually managed multi-node upgrades are not
covered. Subsequent writes use the peer port directly; rc.4 and rc.5 are not
mixed during this migration.
Once the StatefulSet has recorded `GRPC_PEER_PORT`, the operator rejects changes
to `grpcPeerPort`; changing it requires a dedicated membership migration.

### Configuration

Options can be provided via:
- Command line arguments
- Environment variables (without prefix, with underscores)

Configuration precedence is explicit command-line flag, then environment
variable, then the flag's default. An environment value selected by that
precedence is parsed as the flag's declared type before service startup. A
malformed selected value fails startup with the environment variable and flag
named in the diagnostic; Ledger does not open its service listeners or report
readiness. When the same flag is explicitly supplied on the command line, that
higher-precedence value is used and the lower-precedence environment value is
ignored.
For comma-separated slice flags such as `--auth-issuers` and the Raft transport
queue flags, the first explicit flag replaces the whole environment slice;
additional occurrences of that flag append to the explicit value.

Byte-size flags accept non-negative integer bytes or an integer with a binary
suffix (`Ki`, `Mi`, `Gi`, `Ti`, `Pi`, `Ei`) or decimal suffix (`k`, `M`, `G`,
`T`, `P`, `E`). The expanded byte count must not exceed 9223372036854775807
(`MaxInt64`); negative values and overflow fail parsing before configuration
conversion or defaulting. For example, `--raft-max-size-per-msg=16Ei` is rejected.
Explicit zero retains each flag's documented sentinel meaning, including the
1 MiB default for `--raft-max-size-per-msg=0`. Individual consumers may impose
smaller limits.

Enabled bloom filters require a finite false-positive rate strictly between
`0` and `1`. Direct server flags normalize rate `0` to `0.01`; setting expected
keys to `0` disables that filter and ignores its rate. Invalid enabled rates
fail startup validation before filter construction. The operator rejects
non-finite or out-of-range supplied rates; an omitted operator rate retains its
default. See [bloom filter flags](cli.md#server-bloom-filter-flags).

Example with environment variables:
```bash
export NODE_ID=1
export CLUSTER_ID=local-dev
export BIND_ADDR=127.0.0.1:7777
export GRPC_PORT=8888
export DATA_DIR=./data/node-1
export HTTP_PORT=9000
export BOOTSTRAP=true

go run . run
```

## Kubernetes Deployment with Operator

Ledger v3 `Cluster.spec.disabled` performs a reversible stop for PVC-backed
clusters. It retains the Cluster identity, Raft membership, StatefulSet and
volumes while setting workload replicas to zero after replicated maintenance
and a persistence barrier. `status.phase=Suspended` confirms all Pods have
stopped; `SuspensionBlocked` means a safety gate failed. Check the StatefulSet
replica count and `status.suspension.error`: a pre-stop failure leaves Pods
running, while a resume failure can leave the cluster stopped. Clear
`spec.disabled` to restart the original
members, then apply deferred image or replica changes. hostPath and PVC
deletion retention policies are unsupported. Install the new CRD and Ledger
operator before enabling this behavior in the Stack operator; rollback to an
operator that ignores suspension is unsafe until the cluster is Running again.

> **WARNING: This Ledger operator is intended for development and testing purposes only.**
> **The official method for deploying Formance in production is the [Formance Stack Operator](https://github.com/formancehq/operator).**

### Prerequisites

- Kubernetes 1.32 or later with `StatefulSetAutoDeletePVC` enabled.
  PVC/PV deletion protection needs the `ValidatingAdmissionPolicy` API
  (stable since 1.30). BackupRun queries require the updated CRDs with
  `.spec.backupRef` in `selectableFields`; install them before starting the
  operator. See
  [Deployment Profiles](./deployment-profiles.md#kubernetes-operator-specifics).
- Helm 3.0+ (for deploying the operator)
- PersistentVolume support

### Operator Installation

The Ledger operator manages the full lifecycle of Ledger clusters via a `Ledger` custom resource.

```bash
# The chart installs the CRDs through its ledger-operator-crds dependency
helm dependency build misc/operator/helm/operator
helm install ledger-operator misc/operator/helm/operator \
  --namespace ledger \
  --create-namespace \
  --set image.tag=v3.0.0-rc.1 \
  --set ledgerImage.tag=v3.0.0-rc.1 \
  --set watchNamespace=ledger
```

### Creating a Ledger Cluster

Create a `Ledger` custom resource:

```yaml
apiVersion: ledger.formance.com/v1alpha1
kind: Ledger
metadata:
  name: my-ledger
  namespace: ledger
spec:
  replicas: 3  # Must be odd for Raft
  grpcPeerPort: 8889
  image:
    repository: ghcr.io/formancehq/ledger
    tag: v3.0.0-rc.1
  bindAddr: "0.0.0.0:7777"
  grpcPort: 8888
  httpPort: 9000
  dataDir: "/data/app"
  walDir: "/data/raft"
  raft:
    maintenanceInterval: "30s"
    compactionMargin: 1000
    electionTick: 10
    heartbeatTick: 1
    maxSizePerMsg: 1048576
    maxInflightMsgs: 256
    tickInterval: "100ms"
```

The operator creates and manages all sub-resources: StatefulSet, Services, Ingresses, ServiceAccount, PDB, etc.

The WAL and data storage backends are fixed when a `Cluster` is created. Each
volume can normally start with a PVC or `hostPath`. **RC.7 requires PVCs
for a fresh operator-managed Cluster.** Without a StatefulSet or a Pod already
running the requested image, the operator cannot determine whether the
`hostPath` directories contain earlier state. Follow the
[RC.7 backup cutover procedure](upgrades.md#rc7-backup-cutover).

The Cluster CRD rejects switching backends or changing an existing `hostPath.path`,
including while a drain is active or alongside an image update. The operator
also refuses to rewire an existing StatefulSet if an older CRD admitted such an
update during rollout.
The runtime check requires the existing StatefulSet as evidence of its
installed backend. If the StatefulSet has already been removed, the operator
cannot reconstruct a former hostPath backend or path from the Cluster status
alone.
Inspect the previous storage configuration before manually recreating an
existing workload during a CRD/operator rollout.
Recreating the StatefulSet with a different backend does not migrate its WAL or
data and can leave committed data inaccessible. Use a separately planned data
migration and a new Cluster for a backend change. PVC capacity expansion and
ordinary configuration updates remain supported; a drain does not authorize a
backend change.

Each sub-resource is named after the Cluster (`ledger-<name>`,
`ledger-<name>-headless`, `ledger-<name>-grpc`, ...) and owned through a
controller reference to the Cluster UID. The operator never adopts, modifies,
deletes or execs into an existing object under one of these names that the
Cluster does not control. It reports the conflict as
`ResourceNamesAvailable=False` (reason `NameConflict`), phase `Error` and a
`ResourceNameConflict` event, and retries every minute. Remove the conflicting
object, or restore its controller reference to the Cluster, to resume. In
particular, a Cluster recreated after `kubectl delete --cascade=orphan` does not
re-adopt the orphaned objects: delete them (keep the PVCs) or restore their
owner references first. See
[derived object ownership](../technical/architecture/subsystems/operator/derived-object-ownership.md).

Release charts default both image tags to the chart's published application
version. When installing from a source checkout, set both tags to a matching
release as in the example above. The Ledger Operator checks `spec.image.tag`
against the version embedded
in its own release binary before it creates or changes a Ledger workload. A
newer Ledger release is blocked with
`status.conditions[type=VersionCompatible]` set to `False`, reason
`LedgerVersionAheadOfOperator`, and `status.phase=Error`. Upgrade the Ledger
Operator first, then reconcile the Cluster again. Existing StatefulSets and
volumes are left in place when the check fails. If a development or PR Operator
build has no semantic release version, a semantic Ledger tag is blocked with
reason `OperatorVersionUnknown`.

For CI development image tags of the form `vX.Y.Z-P.dev.B.gSHA` or
`vX.Y.Z-dev.B.gSHA`, the version check compares the base release with the
Operator version.
This permits a development image built on the Operator's release while still
blocking one built on a newer release. It does not establish binary or storage
compatibility. Sequential RC checks use the base RC for these tags; mandatory
stopped-upgrade checks compare the full tag against their boundary versions.

An opaque Ledger tag such as `latest`, `e2e`, or a commit SHA cannot be ordered.
A release Operator blocks it with reason `LedgerVersionUnknown`. Development
Operator builds accept opaque Ledger tags and report `VersionCompatible=Unknown`
with reason `DevelopmentVersions`. Before upgrading an existing Cluster using
`latest`, follow the [source-version preflight](upgrades.md#preflight-for-clusters-using-latest).
Changing only the Cluster tag after the Operator upgrade can leave the
StatefulSet's `latest` source blocked by the RC upgrade check. The check compares
the declared image tag; custom registries may serve different contents under
that tag, so verify image provenance before relying on the check.

When an operator-managed Cluster omits `spec.clusterID`, the operator commits a
random UUID to the Cluster spec before creating any workload. All replicas use
that value. It remains stable across reconciliations, operator and pod restarts,
and scaling. An explicitly configured ID is honored. Reusing existing storage
with a different ID fails the normal persisted-configuration check; set the
original ID when reattaching data. A new Cluster with fresh storage gets a new
ID even if its name is reused. Direct `ledger run` still requires `--cluster-id`.

### Main Configuration

#### Number of Replicas

```yaml
spec:
  replicas: 3  # Must be odd for Raft
```

#### Storage

```yaml
spec:
  persistence:
    wal:
      storageClass: ""
      accessMode: ReadWriteOnce
      size: 10Gi
    data:
      storageClass: ""
      accessMode: ReadWriteOnce
      size: 50Gi
    retentionPolicy:
      whenScaled: Retain
      whenDeleted: Retain
```

Scale-down honors `retentionPolicy.whenScaled` independently of `whenDeleted`.
The default `Retain` keeps claims for removed ordinals. Only explicit `Delete`
authorizes manual cleanup after membership removal and the replica update;
the update requests Pod termination, and PVC protection still governs removal
of claims that remain in use. WAL/data PVC-to-hostPath and hostPath-to-PVC edits
are rejected after Cluster creation, including during a drain. Supported claim
template replacement for size/profile alignment verifies the current
Cluster-owned StatefulSet and preserves existing claim identities.

For PVC-backed WAL and data volumes, `size` is a minimum for existing PVCs as
well as future claims. Increasing it requests in-place capacity growth even
when `autoExpansion` is disabled. Larger live requests/capacities, including
automatic growth, are retained. Lowering `size` does not shrink storage or
lower an existing, larger claim-template minimum. New claims start from that
template minimum. An enabled automatic policy can later grow them as part of
group convergence, without changing the template.

To change an existing volume's IOPS/throughput profile, set a supported,
nonempty `volumeAttributesClassName` under `persistence.wal` or
`persistence.data`. The operator patches existing PVCs through CSI and updates
templates for future claims. It does not replace volumes or call AWS APIs.
Clearing a previously configured class is unsupported and is reported instead
of silently clearing it. Existing StorageClass/access-mode migrations are not
supported, and hostPath paths/layout are unchanged.

Size/profile template alignment preserves the existing StorageClass and access
modes even when the desired declaration differs. If a template omitted the
StorageClass and its PVCs received a default class, retaining the omitted/empty
declaration or explicitly selecting that same effective PVC class is accepted;
neither rewrites the template class. Live PVC validation separately reports a
genuine migration as `StorageUnsupported` on the affected storage condition
without changing PVC class/access modes. Mutable workload updates and
independently safe growth of owned PVCs continue under their normal gates.
Unsupported profile clearing and incompatible claim layouts remain separate
limits.

WAL/data size, profile, StorageClass and access-mode declarations are excluded
from the Pod restart hash. HostPath wiring and ServiceAccount configuration
remain rollout inputs. Adding, replacing or removing ServiceAccount annotations
therefore still requests the normal Pod rollout, including when combined with
a storage edit. Admission-time inputs in existing Pods do not change merely
because the ServiceAccount was updated; verify the completed rollout and
effective runtime access separately.

Capacity growth requires the existing StorageClass to set
`allowVolumeExpansion: true` and the driver/resizer/filesystem to support
expansion. Profile changes additionally require enabled Kubernetes
`VolumeAttributesClass` support, a class for the same CSI driver and driver
support for volume modification. Confirm the exact Kubernetes distribution,
driver and sidecar versions in the target environment. A successful API patch
does not prove the underlying capacity or profile was applied.

Admission webhooks must accept dry-run desired-Pod-template normalization,
replacement creation and any legacy-hash comparison update, and preserve the
requested replacement spec. The normalization uses an Update of the existing
StatefulSet with the desired Pod template before comparing admitted templates;
defaulted probes must not leave a settled workload waiting for rollout. For
dry-run errors, inspect the API/webhook diagnostics, restore availability and
dry-run support, and correct conflicting mutations or missing API features.
A rejected preview can block the reconcile pass; the operator does not bypass
this check or trigger a Pod rollout as a fallback.
Normalization and legacy-hash preview errors set
`ClaimTemplatesReady=False/AdmissionCheckFailed` on the Cluster.

Upgrade the CRD and Operator alone with the Cluster declaration unchanged,
then wait for a valid hash association on the current owned StatefulSet before
storage or ServiceAccount edits. Its metadata
`ledger.formance.com/pod-config-hash` and installed Pod-template
`ledger.formance.com/spec-hash` must both be nonempty, and its metadata
`ledger.formance.com/pod-config-spec-hash` must equal that installed Pod hash.
Marker presence alone is insufficient. The association records the actual
retained hash, including historical hashes, and survives StatefulSet recreation
without depending on UID or generation. If combined edits report
`HashMigrationRequired`, restore only their authentic previous declared inputs,
wait for the valid association and reapply. This requires known history; do not
infer it from live claim templates or the current ServiceAccount. PVC
reconciliation is independent and may already have accepted growth; never shrink PVCs or reverse
live growth. If reconstruction still fails or the previous declaration is
unavailable, recover the evidence and keep the ambiguous migration blocked.
Strict historical proof remains an alternative when retaining the edits.
ServiceAccount reconciliation can already have updated that resource before a
hash migration error blocks the Pod-template update. The error does not undo
those annotations or refresh existing Pods' admission inputs.

Missing or broken association uses verified legacy migration; it does not alone
request a storage-only rollout. For this migration without explicit proof, the
operator first normalizes the desired Pod template using the installed hash
through a dry-run Update of the existing StatefulSet and compares it with the
live template.
An equal admitted template preserves the installed hash automatically only when
exact released full-spec reconstruction succeeds.
A difference requests the normal canonical-hash rollout for image,
configuration or TLS changes, including an image tag inherited from the
operator's `LEDGER_IMAGE_TAG`. Sequential RC and TLS gates still apply.
Dry-run errors report `ClaimTemplatesReady=False/AdmissionCheckFailed` before
canonical metadata or recovery intent/journal writes. This StatefulSet Update
preview does not execute Pod Create admission or certify actual IAM/runtime
access. Equal templates without exact reconstruction leave external admission
inputs ambiguous and report
`ClaimTemplatesReady=False/HashMigrationRequired` without advancing either
workload hash or starting storage replacement. For this case, supply the Cluster
annotation
`ledger.formance.com/legacy-spec-hash-proof` with one JSON object containing
`version: 1`, the current StatefulSet `sourceUID`, its installed Pod-template
`oldSpecHash`, and `spec`, the complete historical effective `ClusterSpec`
after the released operator's `applyDefaults`. Reconstruct image defaults using
that deployment's historical `LEDGER_IMAGE_REPOSITORY` and `LEDGER_IMAGE_TAG`
values. Preserve other omitted fields as hashed, including storage quantities
and access modes; rendered claim defaults are not historical spec values.
Recover these inputs from trusted historical records; the current CR,
ServiceAccount and defaults cannot establish unknown history. The operator
recomputes the released hash and reports `HashMigrationInvalid` for malformed,
foreign, stale or inconsistent proof, including when the desired template
differs. It does not accept a caller's canonical hash assertion or change the
public CRD schema. Correct invalid supplied proof or deliberately remove it
before retrying the no-proof path; a rollout does not bypass its validation.

Matching recomputed historical/current canonical hashes still require an equal
admission-normalized template before preserving the old Pod hash. Changed
nonstorage inputs request the normal rollout. Only a valid hash association
gives canonical metadata precedence over leftover proof; a trusted canonical
mismatch requests new Pods. Remove the proof annotation from GitOps after
success; verify any recovery, rollout and runtime access independently.
Normal and preparatory Raft scale-down writes save both metadata hashes
atomically after final Pod-template resolution, associating the actual retained
Pod hash. The preparatory write retains the previous replica count before Raft
exec. A later exec failure leaves that valid pair in place for retry; the
controller does not reject its original proof against its own changed Pod hash.
Raft membership removal still precedes replica reduction. Do not reset the
StatefulSet hash annotations to bypass migration. Follow the
[proof construction procedure](../../misc/operator/README.md#released-workload-hash-migration).

##### Applying a storage edit

When upgrading from an Operator that only managed initial PVC settings, first
disable external storage reconciliation Jobs and review the configured minima
and profiles. The new controller applies them to existing claims on upgrade;
no additional spec edit is required to trigger a larger configured minimum.
Install the updated CRD, finish the Operator rollout and wait for the canonical
workload hash's valid association before new storage or ServiceAccount edits.

1. Keep the original StorageClass declaration, access mode, retention and
   deletion protection settings when editing the WAL/data minimum or profile in
   Git. An omitted/defaulted class differs from the effective live PVC class;
   retaining the declaration does not request a class migration.
2. Inspect `WALStorageReady` / `DataStorageReady` for existing PVC convergence
   and `ClaimTemplatesReady` for future-claim template recovery.
3. Compare each PVC request with `status.capacity`; inspect resize conditions,
   `status.currentVolumeAttributesClassName`, `status.modifyVolumeStatus` and
   CSI events/errors.
4. Verify mounted capacity and retained Ledger data in the target storage
   environment before declaring the change complete.

Claim templates are immutable on an existing StatefulSet. The operator first
finishes the current workload rollout, then prepares new claim templates while
preserving the existing Pod template, replica count and selector. It prepares
independent copies of the source, replacement and retained identities under
stable source/Pod/binding/admission checks. It records the canonical hash and
association to the actual retained Pod hash on the replacement before encoding
the complete payload once. A domain-separated SHA-256 covers Cluster UID, namespace, fixed journal
base and exact JSON bytes. Its first 32 hex characters produce the journal name
`<StatefulSet-name>-storage-recovery-<digest-prefix>`; status retains the full
lowercase digest.
The saved replacement already contains both hashes; the operator never edits
an existing immutable journal to add them.

Before any ConfigMap create, the operator compares-and-swaps nil
`status.claimTemplateRecovery` to Preparing with required `sourceUID`,
`payloadSHA256` and `configMapName`, without `configMapUID`. The same
nonterminating Cluster UID, prepared generation and absence of another operation
are required. The API must preserve that whole intent; an older CRD that prunes
it blocks the operation before orphan deletion. Only then does the operator
create the immutable Cluster-owned journal with the exact encoded bytes.
`AlreadyExists` never overwrites it: reuse requires fresh preparation, durable
matching intent and direct owner/nontermination/immutability/full-digest checks.
Only then does it decode the authenticated payload and validate its version,
source UID and workload/claim structure. The decoded source UID must match
protected status before binding. It compares-and-swaps that exact Preparing
pointer to Active by binding the observed UID and verifies persistence, then
directly rereads and reauthenticates the journal against that bound UID before
any dependencies, deletion or creation. A missing or changed journal stops
that pass.

Every active resume authenticates status and ConfigMap name/UID/owner,
nontermination, immutability and full digest before decoding or using any
dependencies or workload effects. The decoded source UID must match status.
Protected Cluster status is the authority; ConfigMap ownerReference, structure
or a self-declared digest cannot supply it. All pointer transitions compare the
whole expected previous pointer plus optimistic resourceVersion; conflicts
require new observations rather than overwriting a newer operation. A nil
pointer never adopts a standalone ConfigMap or blocks normal work because of
its presence. Late unbound journals have no workload authority and may remain
for Cluster garbage collection. Different payloads derive different names;
identical-payload reuse still requires fresh preparation and durable intent.
The feature is unpublished: missing required authentication fields fail closed,
without retroactive migration. Journal version `1`, Ledger data, Raft, audit and
service protocol versions stay unchanged.

The operator then orphan-deletes the source with UID/resourceVersion
preconditions and recreates from the authenticated snapshot. It retains Active
until the exact owned replacement has its generation observed, all expected
nonterminating Pods are adopted, and saved
PVC/PV identities and bindings are verified. It compares-and-swaps that Active
pointer to Completed before deleting the journal and clearing only the expected
Completed pointer. Completed requires a bound UID; cleanup checks owner/UID and
uses UID/resourceVersion delete preconditions without payload, immutability or
dependency checks. Corrupt payload cannot strand cleanup; a foreign UID still
fails. A lost delete response can resume from `NotFound`. After source deletion,
neither `ReadyReplicas` nor `UpdatedReplicas` is required for cleanup: this gate proves
controller continuity, not workload availability. The source rollout must still
be ready before deletion starts. A size/profile-only edit does not request a
Pod rollout; filesystem completion still depends on the storage driver.
Combined image/configuration changes finish their rollout with the previous
storage wiring before template recreation.

After a restart, the operator resumes the saved recovery before other workload
mutations. Scale, image and TLS changes wait while recovery is active. A failed
snapshot write leaves the StatefulSet in place. After orphan deletion, failed
creation leaves the snapshot, Pods and claims for retry; after creation, failed
generation observation/adoption or cleanup leaves the snapshot for retry.
If preparation fails before any durable status-intent write attempt, safe
mutable-workload and volume-protection work can continue with the old templates
only after the direct APIReader establishes the same nonterminating Cluster UID
has no pointer. The attempt sets the preparation failure condition and returns
the error for retry; concurrent status writers can race condition observation.
From the first attempted durable intent write, any error ends the pass without
normal mutable-workload continuation, including rejection/no commit or later
journal `NotFound`: the write may still commit. Typed errors retain the phase
and original cause. An existing pointer, changed identity or uncertain fence
read blocks continuation; standalone ConfigMaps alone do not.

Failed attempted durable intent/journal preparation, including response loss,
starts a mutex-protected memory retry hold with one entry per Cluster
namespace/name, retaining only its latest UID and full prepared payload digest.
The delay starts at two seconds and increases exponentially to 30 seconds.
Preparation checks the hold before writing a Preparing condition or attempting
a new intent CAS. Watch
events during the hold cannot write that intent, churn preparation conditions,
increment the attempt or slide its deadline. Normal status can still reflect
workload availability.

While waiting, safe mutable-workload/protection work with old templates requires
the same direct APIReader same-UID/nonterminating/nil-pointer fence and no
durable intent/journal attempt in that pass. The controller requests a positive
`RequeueAfter`, retaining an earlier positive requeue from normal work, with no
preparation error unless another actual error occurs. Scheduling is advisory.
New UID/digest resets the hold; successful start or Completed-pointer clear
removes matching state. Safe Preparing absence-abort retains the hold;
`NotFound` or deletion removes the entry. Ten minutes without a failed attempt
expires it after its retry deadline. There is no cardinality cap or active-entry
eviction; cleanup scans scale with recently failed Cluster count. Restart loses
this rate-control memory; it never authorizes a journal or weakens Preparing
absence-abort.

Preparing with no bound UID and a directly absent named journal can be cleared
only by exact-pointer compare-and-swap after direct observations prove the same
nonterminating Cluster UID and expected Cluster-controlled, nonterminating
StatefulSet with saved source UID. Readiness, source generation and current CR
validity do not matter. This pass reads no dependencies or old claims, writes
no workload and deletes no journal; a successful clear returns handled with a
requested two-second requeue, not a guaranteed execution cadence. Missing,
terminating, replaced or foreign sources and uncertain reads fail closed. Bind and abort race on the same Preparing pointer;
only one wins. A late journal after abort remains unbound. A missing Active
journal remains a hard error and blocks initial creation.
An expected Pod missing after recreation reports
`ClaimTemplatesReady=False/AwaitingAdoption` with its name and a short requeue.
Recovery retains its journal until every expected Pod exists, is
nonterminating and is controlled by the replacement. Other Pod-read errors
remain recovery errors.
PVC patches are independent: some claims can already have grown or requested
a new profile even when template recovery or another claim fails. Preserve
these partial effects and inspect their current state. If the same original
StatefulSet UID changes
generation or becomes unready before deletion, with no deletion timestamp, the
operator marks the obsolete journal completed and cleans it up before normal
workload repair and replanning. Once deletion starts, a terminating/absent
source or a replacement UID must recover from the committed snapshot.

Do not downgrade the Operator during active journal recovery. After completion,
a released Operator can preserve unknown metadata while changing the installed
Pod hash, breaking the association detected by the new Operator. In an
A-to-released-B-to-A ServiceAccount transition, an opaque equal template without
proof reports `HashMigrationRequired`; authentic B history instead requests
the rollout to A. The old binary can itself request a storage-hash rollout;
the new controller adds none when exact legacy reconstruction succeeds and the
StatefulSet Update preview admits an equal template.

After authenticating active status and exact journal bytes, auth-key projection,
required cluster-secret maintenance and volume protection use the saved
workload's auth/TLS wiring, replicas and claim names. Current Credentials can
refresh the mounted ConfigMap without deleting
it; an empty match removes stale entries through an explicit empty key set,
and unresolved matching keys keep their fail-safe handling. The existing
inter-node token is retained. Protection uses the current toggle with the saved
workload geometry. Dependency errors are reported while StatefulSet restoration
can still proceed. Services, NetworkPolicy and other normal resource updates
wait for recovery to finish.
Independent auth-key ConfigMap and cluster-secret writes preserve the live
Cluster's `spec.additionalLabels`.

For saved workloads that mount auth keys,
`AuthKeysRolloutDeferred=True/StorageRecovery` reports deferred application to
running Pods. The current key loader rejects an empty key set on new starts;
removing all matching Credentials can therefore prevent a restarted Pod with
the saved key-file wiring from starting. It does not disable authentication.
The condition clears after the recovery pointer is gone and a normal
StatefulSet pass succeeds; verify the actual Pod rollout separately. Recovery
reads current Credentials and their referenced Secrets directly from the API.

Ed25519 keys and authorization metadata are loaded once at Pod boot. ConfigMap
refresh alone does not revoke keys or reduce scopes in running Pods. The
required normal rollout waits for recovery and cleanup. An adopted but unready
Pod, including after an OOM or empty-key startup failure, does not block that
cleanup or the return to normal repair. Missing/unadopted Pods, an unobserved
generation or identity failures still block recovery. Resolve those failures,
complete the normal rollout and verify authorization on the serving Pods.
Do not treat a refreshed ConfigMap as proof of effective runtime revocation.

For a replacement mismatch, inspect the protected source UID/full digest and
journal name/UID, live StatefulSet ownership/UID/operation annotation/spec,
and retained Pod/PVC/PV
identities and bindings. Correct admission or restore the exact trusted
replacement specification where Kubernetes permits it. Identity and immutable
mismatches require an operator-led recovery that preserves the snapshot and
storage; the controller does not force adoption. Aggregate `Pending`,
`Ready=False` or `0/N` can reflect StatefulSet absence while retained Pods still
run, so inspect those Pods directly.

Do not delete or edit the recovery ConfigMap to unblock reconciliation. It is
recovery intent, not a data backup. Do not delete PVCs/PVs or disable deletion
protection to apply a storage edit. A Git revert cannot shrink accepted
capacity or undo an accepted CSI operation. Revert a profile only to a supported
nonempty class, and let snapshot recovery finish before subsequent workload
changes. See the [operator recovery sequence](../../misc/operator/README.md#claim-template-recovery-sequence)
for failure boundaries and residual state.

Do not clear the recovery pointer or delete the Cluster to unblock recovery.
Cluster deletion during the orphan window can leave surviving Pods outside
normal owner-based garbage collection. An intentional deletion requires an
inventory of surviving Pods/claims and the configured retention/protection
policy; envtest does not prove real garbage collection in this window.

Automatic expansion remains an independent opt-in policy. Its `maximumSize`
caps automatic growth only, not an explicit minimum. If live requests exceed
the cap, raise it before expecting further automatic growth. Automatic growth
does not rewrite the Cluster or claim templates. See
[Automatic Volume Expansion](../../misc/operator/README.md#automatic-volume-expansion)
for thresholds, cooldown, conditions, events and metrics.

#### Service Configuration

```yaml
spec:
  grpcPeerPort: 8889
  service:
    type: ClusterIP
    httpPort: 9000
    grpcPort: 8888
    raftPort: 7777
    annotations: {}
```

#### Headless Service

The headless Service is always created for Raft peer discovery and stable
StatefulSet pod DNS names:

```yaml
spec:
  headlessService:
    annotations: {}
```

The headless Service also carries the internal peer gRPC port. This port is not
published by the public gRPC Ingress and should be restricted with a
`NetworkPolicy` so only Ledger pods can reach it. Peer requests authenticate
the node transport with the cluster secret in the dedicated
`x-ledger-peer-auth` metadata. This metadata is distinct from the user
`authorization` header: when a request is forwarded, the original JWT remains
the caller credential and is evaluated at the terminal node. The cluster
secret is not a public API credential.

#### Custom Labels

`spec.additionalLabels` is merged on top of the default selector labels
(`app.kubernetes.io/name=ledger`, `app.kubernetes.io/instance=<cr>`) on every
owned resource AND on the pod template / Service selectors. Use it to escape
an unrelated Service whose broad selector accidentally targets the ledger
pods — override `app.kubernetes.io/name` for a discriminating value, or add
custom keys:

```yaml
spec:
  additionalLabels:
    app.formance.com/service: ledger-v3
```

Notes:

- Colliding keys override the defaults (typical fix: rewrite
  `app.kubernetes.io/name=ledger` to `app.kubernetes.io/name=ledger-v3`).
- `app.kubernetes.io/managed-by` is operator-owned and dropped from the merge
  on both top-level object labels and pod-template labels.
- Selector fields on `Service` and `StatefulSet` are immutable. Changing
  `additionalLabels` on an existing cluster surfaces a
  `SelectorImmutable=False` condition listing the drifting objects; the
  reconcile pauses (no requeue) until the spec is reverted or the affected
  objects are deleted so they can be recreated with the new selector.

#### Security Configuration

```yaml
spec:
  serviceAccount:
    create: true
    annotations: {}
    name: ""
```

With `create: true` (the default) the operator owns the ServiceAccount and
refuses an existing one it did not create. To run the pods under a
ServiceAccount you manage, set `create: false` and `name`.

#### Resource Limits

```yaml
spec:
  resources:
    limits:
      cpu: 1000m
      memory: 512Mi
    requests:
      cpu: 100m
      memory: 128Mi
```

#### Pod Scheduling

```yaml
spec:
  nodeSelector: {}
  tolerations: []
  affinity: {}

  podAntiAffinity:
    enabled: true
    type: "soft"
    weight: 100
    topologyKey: "kubernetes.io/hostname"

  podAnnotations: {}
```

##### Pod Anti-Affinity

By default, the operator configures **soft pod anti-affinity** to prefer scheduling pods on different Kubernetes nodes. This improves high availability by reducing the risk of multiple replicas failing simultaneously if a node goes down.

**Configuration options**:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `podAntiAffinity.enabled` | Enable pod anti-affinity | `true` |
| `podAntiAffinity.type` | `"soft"` (preferred) or `"hard"` (required) | `"soft"` |
| `podAntiAffinity.weight` | Weight for soft anti-affinity (1-100) | `100` |
| `podAntiAffinity.topologyKey` | Topology key for spreading pods | `"kubernetes.io/hostname"` |

**Types**:
- **soft** (`preferredDuringSchedulingIgnoredDuringExecution`): Kubernetes will try to schedule pods on different nodes, but will still schedule on the same node if necessary (e.g., not enough nodes available)
- **hard** (`requiredDuringSchedulingIgnoredDuringExecution`): Kubernetes will refuse to schedule a pod if it would be placed on a node with another pod from the same StatefulSet

**Recommendations**:
- Use `soft` (default) for development or clusters with limited nodes
- Use `hard` for production clusters where each pod MUST run on a different node

#### Pod Disruption Budget

```yaml
spec:
  podDisruptionBudget:
    enabled: false
    minAvailable: 1
```

### Kubernetes Architecture

```mermaid
graph TB
    subgraph "Kubernetes Cluster"
        subgraph "StatefulSet"
            Pod1[Pod 0<br/>Node ID: 1]
            Pod2[Pod 1<br/>Node ID: 2]
            Pod3[Pod 2<br/>Node ID: 3]
        end
        
        subgraph "Services"
            SVC[Service<br/>Load Balancer]
            Headless[Headless Service<br/>DNS Discovery]
        end
        
        subgraph "Storage"
            PV1[PV 1]
            PV2[PV 2]
            PV3[PV 3]
        end
    end
    
    Pod1 --> Headless
    Pod2 --> Headless
    Pod3 --> Headless
    
    SVC --> Pod1
    SVC --> Pod2
    SVC --> Pod3
    
    Pod1 --> PV1
    Pod2 --> PV2
    Pod3 --> PV3
```

### Peer Discovery

The operator creates a StatefulSet with a headless service for automatic discovery:

1. Each pod calculates its Node ID from its index: `POD_INDEX + 1`
2. The advertise address is generated: `{POD_NAME}.{HEADLESS_SVC}.{NAMESPACE}.svc.cluster.local:{RAFT_PORT}`
3. Pod 0 starts with `--bootstrap` to initialize a single-node cluster
4. Pods 1..N-1 start with `--join` pointing to pod-0's RaftServer address to join as learners
5. Learner nodes are automatically promoted to voters once they catch up (controlled by `--learner-promotion-threshold`)

### Automatic Cluster Initialization

Pod 0 uses the `--bootstrap` flag to create a new single-node cluster. All subsequent pods use `--join` to contact pod-0's RaftServer address and join the cluster as learner (non-voting) nodes. The `--join` flag triggers peer discovery (`ClusterBootstrapService.GetPeers`) from the existing cluster member with retry and exponential backoff, with no deadline of its own. Transient failures (peer not yet up, no leader) are retried; authentication, cluster-ID, and malformed identity errors fail immediately. This allows the bootstrap node time to start while still surfacing configuration errors quickly.

Once a learner has caught up with the leader's log (within the threshold configured by `--learner-promotion-threshold`, default: 100 entries), it is automatically promoted to a full voting member.

### Using ledgerctl inside a cluster pod

The operator configures the `ledgerctl` binary shipped in every Ledger pod with
the pod's own headless DNS address and the transport settings matching the
current TLS mode. In an unauthenticated cluster, an interactive shell can use
`ledgerctl` directly without connection flags when the operator-managed
headless Service:

```bash
ledgerctl cluster status
ledgerctl ledgers list
```

The injected `LEDGERCTL_SERVER` uses the pod DNS name covered by the TLS
certificate rather than `localhost` or `127.0.0.1`. For authenticated clusters,
the operator creates a scoped, operator-owned `Credentials` resource and uses
its private signing key to mint short-lived tokens for maintenance commands.
The cluster secret is never used as a `ledgerctl` user token. When
`tls.caSecretKey` is configured, the operator also injects
`LEDGERCTL_TLS_CA_CERT`; for a plaintext cluster it injects
`LEDGERCTL_INSECURE=true`. These values follow TLS mode transitions through
StatefulSet rollouts. The `headlessService.enabled` field has been removed;
remove it from existing Cluster manifests before upgrading the operator.

When `spec.auth.enabled` is omitted or `false`, the Cluster remains
unauthenticated even if a cluster-scoped `Credentials` selector matches it.
Credentials only provide user keys when authentication is explicitly enabled.

### Disk Space Limiting

The cluster monitors disk usage across all nodes and rejects write operations when usage exceeds configurable thresholds. See [Disk Space Limiting](./disk-space.md) for detailed architecture documentation.

```yaml
spec:
  health:
    interval: "30s"       # Health check interval
    walThreshold: 0.8     # WAL volume threshold (80%)
    dataThreshold: 0.8    # Data volume threshold (80%)
```

When a threshold is exceeded, all write operations (create ledger, create transaction, metadata updates) are rejected. Read operations remain available.

### Health Checks

The server exposes four HTTP probes on the management port:

| Endpoint    | 200 when…                                                                                  | Use it for                                                       |
|-------------|--------------------------------------------------------------------------------------------|------------------------------------------------------------------|
| `/livez`    | the process is running                                                                     | Kubernetes liveness probe                                        |
| `/readyz`   | the local Raft loop has started (any role: PreCandidate, Candidate, Follower, Leader)      | Kubernetes readiness probe / StatefulSet `OrderedReady` gate     |
| `/clusterz` | the local Raft state is healthy and a leader has been elected                      | Monitoring; clients that need cluster-availability semantics     |
| `/health`   | the local Raft node is a Leader or Follower (connected to the cluster)                     | Legacy compatibility check                                       |

`/readyz` is intentionally permissive: it must report Ready even before quorum
exists, so that the StatefulSet's `OrderedReady` policy can bring up peer pods
during a cold start. The stricter "cluster is actually serving" signal lives
on `/clusterz`.

These probes do not wait for the leader's FSM catch-up or for leader-only
workers to initialize. `/clusterz` does not test the disk and clock write gate:
admission checks that gate separately and requires a current-leadership-epoch
verdict. See the [capability-specific leader-readiness contract](../technical/architecture/subsystems/consensus/raft-consensus.md#leader-readiness-generations).

None of these probes covers a gRPC listener that dies after startup: `/readyz`
only reflects the local Raft loop. So a Raft or service gRPC server whose `Serve`
returns unexpectedly logs the failure at error level and shuts the application
down, which surfaces as a pod restart rather than as a Ready pod with a dead
endpoint. A bind failure at startup is reported the same way — through a failed
startup, not a panic.

#### Liveness Probe

```yaml
livenessProbe:
  httpGet:
    path: /livez
    port: http
  initialDelaySeconds: 30
  periodSeconds: 10
  timeoutSeconds: 5
  failureThreshold: 3
```

#### Readiness Probe

```yaml
readinessProbe:
  httpGet:
    path: /readyz
    port: http
  initialDelaySeconds: 5
  periodSeconds: 5
  timeoutSeconds: 3
  failureThreshold: 3
```

### Observability

#### OpenTelemetry Configuration

The operator supports comprehensive OpenTelemetry integration via the CR spec:

```yaml
spec:
  monitoring:
    serviceName: "ledger"
    
    # Traces configuration
    traces:
      enabled: true
      exporter: "otlp"
      endpoint: ""  # OTLP endpoint (e.g., "otel-collector")
      port: ""      # OTLP port (e.g., "4317")
      insecure: "false"  # Set to "true" for insecure connections
      mode: "grpc"  # or "http"
      batch: "false"

    
    # Metrics configuration
    metrics:
      enabled: false
      exporter: "otlp"
      endpoint: ""
      port: ""
      insecure: "false"
      mode: "grpc"
      keepInMemory: true
      exporterPushInterval: "15s"
      runtime: true
      runtimeMinimumReadMemStatsInterval: "15s"
    
    # Logs configuration
    logs:
      enabled: true
      level: "info"
      exporter: "otlp"
      endpoint: ""
      port: ""
      insecure: "false"
      mode: "grpc"
      # format: "json"  # Optional
    
    # Additional resource attributes
    attributes: ""
    
    # Pyroscope continuous profiling
    pyroscope:
      enabled: false
      serverAddress: "http://pyroscope:4040"
      applicationName: ""  # Defaults to serviceName
      # authTokenFrom: {name: pyroscope-auth, key: token}
      tenantId: ""         # For multi-tenant Pyroscope
      uploadRate: "15s"
      tags: ""             # Format: key=value,key2=value2
      profileTypes: "cpu,alloc_objects,alloc_space,inuse_objects,inuse_space"
      mutexProfileFraction: 5
      blockProfileRate: 5
      disableGCRuns: false
```

#### Pyroscope Continuous Profiling

Configure profiling under `spec.monitoring.pyroscope` on a `Cluster`. The
Ledger image must include the `pyroscope` build tag. For Grafana Cloud, create
a Kubernetes Secret named `pyroscope-auth` in the Cluster namespace with a
`token` key, then reference it:

```yaml
apiVersion: ledger.formance.com/v1alpha1
kind: Cluster
metadata:
  name: my-ledger
  namespace: ledger
spec:
  monitoring:
    pyroscope:
      enabled: true
      serverAddress: "https://profiles-prod-001.grafana.net"
      authTokenFrom:
        name: pyroscope-auth
        key: token
      tenantId: "your-tenant-id"
      profileTypes: "cpu,alloc_objects,alloc_space,inuse_objects,inuse_space"
```

For basic authentication, set `basicAuthUser` and `basicAuthPasswordFrom`:

```yaml
spec:
  monitoring:
    pyroscope:
      enabled: true
      serverAddress: "https://pyroscope.example.com"
      basicAuthUser: "ledger"
      basicAuthPasswordFrom:
        name: pyroscope-auth
        key: password
```

Both references are optional; each supplied reference requires a non-empty
Secret name and key. The plaintext `authToken` and `basicAuthPassword` fields
are removed (EN-2061). Provision credential values only in Secrets, never in
Cluster manifests. The operator writes `valueFrom.secretKeyRef` into the Pod
template without reading or copying the credential bytes. It emits no Pyroscope
environment entries when profiling is disabled. With profiling enabled, an
omitted reference leaves its credential environment variable unset; a missing
referenced Secret or key prevents the container from starting.

Changing a reference changes the Pod template and triggers a rolling update.
Changing bytes in an existing Secret does not trigger an operator rollout;
restart the Pods after rotation with `kubectl ledger restart my-ledger -n ledger`.
Non-secret settings retain their behavior: `applicationName` defaults to
`monitoring.serviceName`, and tenant, username, upload rate, tags, profile types,
mutex/block sampling rates and GC options pass through unchanged.

Available profile types:

- `cpu` — CPU usage
- `alloc_objects` / `alloc_space` — allocation counts / bytes
- `inuse_objects` / `inuse_space` — live object counts / bytes
- `goroutines` — goroutine stacks
- `mutex_count` / `mutex_duration` — mutex contention
- `block_count` / `block_duration` — blocking operations

#### Collector-Side Trace Sampling

Ledger exports traces through the standard OpenTelemetry SDK. It does not retain
spans for local tail sampling or decide which error/success traces to keep.
To give the collector the complete Ledger span stream, keep the OTLP exporter
and endpoint enabled and configure:

```bash
export OTEL_TRACES_SAMPLER=always_on
```

This records Ledger spans even under an incoming parent marked unsampled. Without
this explicit setting, the SDK defaults to parent-based sampling. It cannot
recover spans already dropped by another service or lost in transport.

Ledger still records error status, attributes, and exception events. The
collector must route all spans of a trace to the same tail-sampling instance,
retain error traces and approximately 10% of successful traces, and compute span
metrics from the exhaustive stream **before** sampling. Size its decision window
and queues from measured trace duration and arrival skew. An error arriving after
a drop decision cannot recover earlier spans.

**Kubernetes (Cluster CR) configuration**:

```yaml
spec:
  monitoring:
    traces:
      enabled: true
      exporter: otlp
      endpoint: otel-collector
      port: "4317"
      mode: grpc
      insecure: "false"
      batch: "true"
      sampler: always_on
```

The typed fields are `monitoring.traces.sampler` and
`monitoring.traces.samplerArg`. To bound SDK recording/export volume instead,
use `sampler: parentbased_traceidratio` and `samplerArg: "0.1"` (or
`traceidratio` to ignore parent sampling decisions). The six supported policies
are `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`,
`parentbased_always_off`, and `parentbased_traceidratio`.

Typed ratio policies require a finite argument in `[0,1]`; other policies reject
it, and an argument requires a policy. The CRD validates the policy and argument;
controller validation also protects resources admitted under older schemas.
Typed sampling combined with `OTEL_TRACES_SAMPLER`,
`OTEL_TRACES_SAMPLER_ARG`, `TRACE_SAMPLER`, or `TRACE_SAMPLER_ARG` in `extraEnv`
is rejected, including `valueFrom` entries.
The controller reports `ConfigValid=False`, reason `ValidationFailed`, phase
`Error` before workload changes. Existing workloads retain their previous
configuration until the spec is corrected. Cluster identity defaults may already
have been persisted before validation.

With typed fields omitted, existing raw sampler entries in `extraEnv` pass
through unchanged and retain SDK parsing/fallback semantics. With neither source
configured, the default remains `parentbased_always_on`; no CRD sampler default
is injected. SDK/head sampling can discard spans needed for later error-based
retention and biases downstream span-derived metrics. Use `always_on` for
collector tail sampling or complete span-derived metrics.

`spec.extraEnv` names must be unique. They cannot duplicate an environment
variable generated by the Operator for the current typed Cluster configuration,
including variables emitted only during a TLS transition. For example, set
`spec.idempotencyTTL` and `spec.clusterPolicyRevision` instead of defining
`IDEMPOTENCY_TTL` or `CLUSTER_POLICY_REVISION` in `extraEnv`. Optional typed
fields that are unset leave their environment names available for raw settings;
unrelated custom variables remain supported. A collision on an existing Cluster
is reported as `ConfigValid=False` with reason `ValidationFailed`, and the
Operator leaves the existing workload in place until the spec is corrected.

Set the endpoint and TLS settings for the actual collector. Install matching
Cluster CRDs and Operator. The main Formance Operator's `LedgerConfiguration`
uses fields under `spec.cluster`; it must update its shared API dependency and
regenerate its own CRD/schema before accepting these new typed fields. Those
cross-repository artifacts are not shipped here. Raw `extraEnv` remains usable
on older integrations. Verify support in the deployed Operator version.

Remove the former `--trace-sampling-enabled` and `--trace-sampling-success-ratio`
flags, `TRACE_SAMPLING_ENABLED` / `TRACE_SAMPLING_SUCCESS_RATIO` environment
variables, and `monitoring.traces.sampling` configuration from deployments. These
custom controls and the in-process sampler have been removed. Kubernetes CRDs
must be updated with the matching Operator release. Collector-side sampling must
be configured before relying on selective trace retention; Ledger does not
install a collector pipeline automatically.

See the [sampling contract and EN-1588 acceptance experiment](../technical/architecture/subsystems/monitoring/trace-sampling.md)
for delivery limits and the required end-to-end performance/completeness checks.

#### ServiceMonitor (Prometheus)

If Prometheus Operator is installed:

```yaml
serviceMonitor:
  enabled: false
  interval: 30s
  scrapeTimeout: 10s
  labels: {}
  relabelings: []
  metricRelabelings: []
```

The ServiceMonitor scrapes metrics from the `/metrics` endpoint on the HTTP port.

## Advanced Configuration

### Raft Parameters

#### Timeouts

```yaml
spec:
  raft:
    electionTick: 10      # Election timeout (10 * tickInterval)
    heartbeatTick: 1       # Heartbeat interval (1 * tickInterval)
    tickInterval: "100ms"  # Interval between ticks
```

**Recommendations**:
- **Development**: `electionTick: 10`, `heartbeatTick: 1`, `tickInterval: "100ms"`
- **Production**: `electionTick: 20`, `heartbeatTick: 2`, `tickInterval: "50ms"`

`--raft-tick-interval=0` (or `RAFT_TICK_INTERVAL=0`) retains the `100ms`
default. Zero `--raft-processing-tick-interval` derives one tenth of that
effective tick, so a positive tick below `10ns` requires an explicit positive
processing interval. Negative intervals and invalid combinations fail server
configuration validation after loading/printing and possible join discovery,
before Fx bootstrap. Direct `NewNode` callers run the same interval guard
before that constructor reads the WAL; their callers may already have opened
stores or persisted identity.

On upgrade, replace a `1ns`–`9ns` tick with at least `10ns` or supply a positive
processing interval. Explicit processing intervals now remain in effect after
Ready drains, rather than reverting to tick/10. This changes local idle polling
cadence only; normal `100ms` / `10ms` defaults remain unchanged. There is no
persisted-format migration or service protocol revision change. Operator
duration strings and `extraEnv` values reach this final server validation;
this does not add operator admission validation.

#### Performance

```yaml
spec:
  raft:
    maxSizePerMsg: 1048576    # 1MB - Max size per message
    maxInflightMsgs: 256      # Max number of messages in flight
```

### Maintenance (Snapshots, Compaction, Checkpoints)

#### Global Configuration

```yaml
spec:
  raft:
    maintenanceInterval: "30s"  # Periodic maintenance interval (default: 30s)
    compactionMargin: 1000      # Minimum WAL entries retained after compaction (default: 1000)
```

> **Tuning maintenance interval**: The `maintenanceInterval` controls how often the background maintenance cycle runs. Each cycle creates a WAL snapshot (if new entries were applied), compacts old WAL entries, and creates a Pebble checkpoint. Shorter intervals reduce recovery time but increase I/O overhead. The default of 30s is suitable for most workloads.
>
> **Tuning compaction margin**: The `compactionMargin` controls how many WAL entries are retained after compaction, allowing followers that are slightly behind to catch up without needing a full snapshot transfer. Increase this value if followers frequently fall behind.

### Configuration Safety Checks at Startup

Before opening the WAL, startup validates the persisted `INSTANCE_ID`. If any durable WAL marker exists but `INSTANCE_ID` is missing, startup fails rather than generating a replacement identity. This check is not bypassed by `--unsafe-skip-config-validation`; see [membership recovery](../technical/architecture/subsystems/consensus/removed-member-registry.md).

The server persists critical configuration parameters in Pebble under `ZoneClusterPersistent` at key `{0x08, 0x0C}` (`ZoneClusterPersistent`, `SubGlobPersistedConfig`; see the [storage key definitions](../../internal/storage/dal/store.go)) on first boot and validates them on every subsequent boot. This prevents silent data corruption from accidentally changing critical parameters between restarts.

RC.7 writes `storage-schema-version: 4` on fresh volumes. It refuses the
schema 2 and 3 volumes used by earlier RCs, even when a mutable image tag
such as `latest` hides the binary change or the operator is bypassed. The
check cannot be overridden with `--unsafe-skip-config-validation`.

The old Global-zone anchor at `{0x06, 0x0C}` belongs to a prior storage layout. Startup checks for it before reading the current anchor and rejects that layout before persisting first-boot configuration, even with `--unsafe-skip-config-validation`. It is not treated as a missing current configuration.

#### Persisted Parameters

| Parameter | Risk if changed | Behavior on mismatch |
|-----------|----------------|---------------------|
| `node-id` | Cluster confusion -- node becomes invisible | **Fatal error** |
| `cluster-id` | Breaks inter-node communication | **Fatal error** |
| `storage-schema-version` | Data layout incompatibility | **Fatal error** (never bypassable, even with `--unsafe-skip-config-validation`) |
| metadata size limits in the committed cluster policy | Metadata protection silently disabled | **Fatal error** (never bypassable) when `--cluster-policy-revision` cannot supersede the applied policy |

The idempotency TTL is **not** a persisted-config parameter: it lives in the Raft-replicated cluster policy and is changed by a policy revision bump, not a restart. See [Idempotency Keys](../technical/architecture/subsystems/admission/idempotency.md).

The audit key is also separate from `cluster-id`: the leader generates 32
random bytes and commits them once through Raft before any audited write.
Replicas recover the committed key from Pebble; a malformed key or audit
history without its key stops recovery. A restore preserves this key with the
history while the destination uses its own `cluster-id` for membership and
backup naming. `--unsafe-skip-config-validation` cannot regenerate or bypass
the audit key. Its rotation is not an implicit configuration change.

#### Edge Cases

- **First boot**: No persisted config exists -- current config is saved (no error)
- **Restore flow**: Validation is skipped in restore mode (`--restore`)
- **Prior-layout persisted config**: The old `{0x06, 0x0C}` anchor is always rejected; upgrading such a store is not treated as first boot
- **Schema version mismatch**: Always fatal regardless of `--unsafe-skip-config-validation`, because data corruption is certain
- **Cluster policy without metadata limits**: The committed policy carries the metadata size ceilings the server enforces on every write path. A leader's reconciler proposes a new policy only when `--cluster-policy-revision` exceeds the applied revision, so a policy committed without the ceilings cannot be repaired at the same revision. The node refuses to start and names the remedy — raise `--cluster-policy-revision`. Zero is never treated as "unlimited". See the [metadata size limits contract](../technical/architecture/subsystems/admission/metadata-limits.md)

#### Override

Use `--unsafe-skip-config-validation` to bypass safety checks for `node-id` and `cluster-id` mismatches and overwrite the persisted config. **Use only for intentional migrations.** Note that `storage-schema-version` mismatches and a cluster policy missing its metadata size limits are never bypassable. See [CLI Reference](./cli.md) for flag documentation.

### Upgrading from pre-#400 clusters

This refactor changes two things that are not backward-compatible with persisted state from older binaries:

- The **attribute hash scheme** moves from seeded XXH3 (`DefaultSeeds`) to unseeded XXH3. Persisted cache U128 keys (zone `0xFF`) and persisted bloom blocks were computed under the old hash, so they no longer match the IDs the new binary computes for the same canonical inputs.
- The **audit hash chain** moves from an unkeyed hash to one keyed by a value derived from the immutable `cluster-id` (`processing.HashGenerator`). Audit entries written by the old binary become unverifiable under the new scheme.

This change predates `v3.0.0-rc.1`. No migration was provided for clusters from
that development period. **Their only supported upgrade path was a full data wipe**:

1. Drain the cluster.
2. Delete the Pebble data directory on every node.
3. Redeploy with the new binary and restore from your source-of-truth state (e.g. replay logs from a trusted upstream).

Trying to keep existing Pebble data and upgrade in-place is **unsafe**:

- The cache zone `0xFF` produces no correctness issue on its own (zombies miss → fall through to zone `0xF1` keyed by canonical bytes), but stays bloated with unreachable entries until gen0 → gen1 rotation evicts them.
- Persisted bloom blocks are loaded as-is by `cache_snapshotter.restoreBloomFilters` with no scheme-change detection. Lookups under the new hash produce systematic false negatives → `preload/resolve.go` injects a zero balance for accounts that actually have one → silent corruption replicated via Raft.
- The audit checker will report `HASH_MISMATCH` on every pre-upgrade entry.

Mixed-binary rolling upgrades are **not supported** across this change. Stop all nodes before deploying the new binary.

### Upgrading across an FSM error-identity change

`buildAuditFailurePayload` folds the reason and code derived from a failure's selected `FailureDetails` arm, plus sorted fact keys and values, into the audit hash pre-image. A wording change to a rendered error message does not change the hash. A change to the arm's reason annotation, code, or facts can make two binaries compute different `AuditEntry.Hash` values for the same Raft entry. `HashVersion` identifies the hash algorithm only; it does not identify failure-projection semantics. Before revision 30 the hash also included the diagnostic message and context.

This is a standing rule rather than a per-change note. Whenever a release changes an FSM-emitted error's identity:

- **Mixed-binary rolling upgrades are not supported across that change.** Restart every node onto the new binary. Note that the Kubernetes operator performs a *rolling* update by default (a pod-template spec-hash annotation drives it), so this constraint has to be applied deliberately — it is not the default behaviour. A failure of the affected class applied while the cluster straddles two builds diverges the audit chain at that index. `ledgerctl check` does not surface that: `Checker.verifyAuditHashChain` recomputes each hash from the entries the replica itself stored, so a chain that diverged from its peers at apply time is still internally consistent and still verifies clean. Detecting the divergence means comparing audit entries across replicas.
- **No data wipe is required for identity-only changes that preserve the persisted representation**, unlike the pre-#400 upgrade above. Existing entries then stay verifiable byte-for-byte. This guarantee does not apply to revisions 30 or 32, which change the encoded failure and skipped-order fields. For revision 32, drain the cluster, wipe each node's Pebble data, and rebuild from a trusted source using the revision-32 format; a revision-31 backup cannot be restored into revision 32.

Changes in this release line that fall under the rule:

| Change | What shifts in the hash pre-image | Exposure |
|--------|-----------------------------------|----------|
| EN-1558 (`e43016439`) | `marshalOrdersForAudit` hashes business-intent bytes instead of the whole order | every order |
| EN-1536 (`8b24ee535`) | `buildAuditFailure` resolves the outermost `Describable` instead of `errors.As`-unwrapping, and takes `Message` from `d.Error()` — reason, message and context can all shift for a wrapped failure | any wrapped FSM failure |
| EN-1379 | a preload coverage miss stops being flattened into `ERROR_REASON_STORAGE_OPERATION_FAILED` and surfaces as `ERROR_REASON_COVERAGE_MISS`, with `attribute`, `canonicalHex`, `idHex`, `raftIndex` intact | coverage misses only — themselves admission-contract violations that must never fire (invariant #7), so in a healthy cluster the window is empty |

**Revision 30 required a state replacement for any development cluster with pre-30 data.** It replaced persisted audit failure `message/context`, idempotency failure `message/metadata`, and skipped-order `context` with `reason/code/facts`. The protocol revision changed, but `storage-schema-version` did not reject the old records at startup. A coordinated restart alone could not convert those records or make their old audit hashes verifiable under the new pre-image. Before the first RC, there was no in-place migration: drain and stop every node, discard the old Pebble and Raft state (including pre-30 snapshots), bootstrap a fresh revision-30 cluster, and rebuild business state from a trusted external source through the new binary. Do not restore a pre-30 Ledger backup into it. If the state cannot be rebuilt, keep the pre-30 deployment until a migration path exists. For upgrades from `v3.0.0-rc.1` onward, follow the [release migration requirement](upgrades.md#release-requirement-from-v300-rc1).

Mixed binaries that disagree on the failure-facts schema still require a coordinated restart after the replacement. Revision 30 removes presentation wording from that schema, reducing the changes that can affect future entries in the chain. See [coverage-gate.md](../technical/architecture/subsystems/fsm/coverage-gate.md#upgrade-note-the-reason-is-hash-bound) for the mechanism in detail.

### Upgrading across an FSM outcome change

A related but heavier case: a release that makes the FSM *reject* an order it used to accept. For representation-preserving identity changes, the rule above assumes both binaries fail the order and only disagree on how they label the failure. An outcome change breaks that assumption — the two binaries disagree on whether anything happened at all.

An accepted order writes its rows, returns a log payload, and consumes a global log sequence; a rejected one does none of the three (`processing.RequestProcessor.ProcessOrders` skips the whole block on a nil payload). So for one and the same committed Raft entry inside a mixed-binary window, the old binary appends a log and mutates state while the new binary records only an audit failure. Every later log on the old node then carries a sequence number one higher than on the new node, and the rows the old node wrote exist nowhere else.

- **Mixed-binary rolling upgrades are not supported across that change**, for the reason above and one further one.
- **A replica that straddled the window cannot be repaired by restarting it onto the new binary.** Its divergence is in the state store and the log stream, not only in the audit hash, so it has to be resynchronised from the leader (`state.Synchronizer.SynchronizeWithLeader` installs a leader checkpoint).
- **`ledgerctl check` does not detect this.** `Checker.verifyAuditHashChain` recomputes each hash from the entries that replica itself stored; it never re-executes a handler and never compares one replica against another. Both sides of an outcome divergence therefore hold an internally consistent chain and both report clean. A passing `check` is not evidence that no divergence occurred — finding one means comparing log sequences and audit entries across replicas.

Changes in this release line that fall under this rule:

| Change | Outcome that flips | Exposure |
|--------|--------------------|----------|
| EN-2045 | `SaveLedgerMetadata`, `DeleteLedgerMetadata`, `SaveNumscript`, the prepared-query create/update/delete and `PromoteLedger` applied to a soft-deleted ledger stop succeeding and become an `ERROR_REASON_LEDGER_DELETED` failure | writes aimed at a tombstoned ledger, which a healthy client does not issue |

### Numscript library upgrades

Scripted Raft orders carry the inline script and business variables, or a
versioned library reference and business variables. They carry no compiled
bytecode. Admission compiles the resolved script to validate and predict its
effects; each replica compiles it again in FSM apply with its bundled Numscript
library. The store checker does the same when replaying audited history.

A rolling upgrade is safe only if both Numscript library versions execute every
script that can be applied during the mixed-binary window with identical
outcome, postings, metadata, error classification, and audit bytes. A change
to the bytecode encoding alone no longer affects the Raft wire format. A
change to script semantics still changes the FSM transition. No node-local
flag or version-dependent default may choose an alternative apply path for the
same committed order.

The window includes orders already accepted into Raft but not yet applied or
persisted in Pebble by every replica. Restarting a lagging replica on the new
binary makes it compile those entries under the new library, while another
replica may have applied them under the old library. WAL replay above a
checkpoint has the same exposure, including after a simultaneous stop/start;
a rollback reverses the versions. A store checker can replay an affected audit
entry differently from the stored outcome, and a locally consistent audit
chain does not by itself prove that replicas agree with each other.

For a library change that can alter script outcomes, design a staged rollout
that keeps old and new voters deterministic while they coexist and preserves
replay of existing audited entries. Before `v3.0.0-rc.1`, state was wiped on
pushes to `release/v3.0`; a clean cluster restart with reset state was the
supported boundary for such a change. For data-preserving RC upgrades, a
replicated semantic version boundary must cover in-flight Raft entries and
audit replay. A full stop alone leaves those replay requirements in place.
For [RC.7](upgrades.md#one-time-compatibility-break-in-rc7), stop every source
node before starting the new cluster on fresh volumes. The new cluster starts
without source state and has no source WAL or audit replay requirement.

### Audit hash keying — threat model

The audit hash chain (`processing.HashGenerator`) is keyed by a value derived from the immutable `cluster-id`. This is **defense in depth against offline grinding from outside the cluster boundary**, not a tamper-evidence guarantee against an attacker with persisted-store access.

What the keying protects against:

- An external actor with public-API access (or read access to canonical inputs like account names, metadata keys, references) cannot grind XXH3 collisions to fabricate audit entries that hash identically to legitimate ones — they would first need to learn the `cluster-id`, which is not exposed on public surfaces.

What the keying does **not** protect against:

- An attacker who has obtained the persisted Pebble store (a leaked backup, a compromised node, a malicious operator) can read the `cluster-id` directly from `PersistedConfig` and recompute the entire chain after modifying orders. The keying buys nothing in that scenario.

If true tamper-evidence is required (e.g., regulated audit log integrity, third-party verification of leaked backups), configure the cluster's `HashAlgorithm` to `BLAKE3` instead of `XXH3`. BLAKE3 is collision-resistant by construction, so an attacker cannot replace orders with crafted inputs that hash to the same value — but the chain itself can still be replayed from any tampered point onward unless the key is moved to an out-of-store trust anchor (HSM, environment variable, external secret). That move is out of scope for this PoC.

## Scaling

### Horizontal Scaling

To add nodes to the cluster, update the `replicas` field in the Ledger CR:

```bash
kubectl patch ledgers.ledger.formance.com my-ledger --type=merge -p '{"spec":{"replicas":5}}'
```

**Important** : The number of nodes must remain odd to avoid ties during votes.

### Vertical Scaling

To increase resources for a node:

```yaml
resources:
  requests:
    cpu: 500m
    memory: 1Gi
  limits:
    cpu: 2000m
    memory: 4Gi
```

**Default resources**:
- Requests: `cpu: 100m`, `memory: 128Mi`
- Limits: `cpu: 1000m`, `memory: 512Mi`

## Maintenance

### Maintenance Mode

Use maintenance mode to block client business writes cluster-wide before performing planned maintenance (upgrades, migrations, etc.). Read operations and leader-internal cluster-policy reconciliation continue to work. An active drain blocks policy reconciliation too.

```bash
# Enable maintenance mode (blocks client business writes)
ledgerctl cluster maintenance enable

# Verify maintenance mode is active
ledgerctl cluster status

# Perform maintenance tasks...

# Disable maintenance mode (resumes writes)
ledgerctl cluster maintenance disable
```

The maintenance mode flag is replicated through Raft consensus and enforced at both the admission layer and the FSM level. Clients receive gRPC `UNAVAILABLE` errors during maintenance.

The operator also has a controlled drain for checking the cluster-wide write
barrier while Pods keep running. Apply the annotation after every Ledger
member has been upgraded to a drain-capable binary:

```bash
kubectl annotate cluster my-cluster ledger.formance.com/drain=true
kubectl get cluster my-cluster -o jsonpath='{.status.drain.phase}'
# Wait for Drained, then remove the annotation to resume writes.
kubectl annotate cluster my-cluster ledger.formance.com/drain-
```

The operator persists the epoch in `status.drain`, waits for each member's
local Pebble persistence cursor, and reports `Drained` only when all members
have applied the marker durably. Removing the annotation commits a Raft
release and clears `status.drain` after every member acknowledges it. The
annotation does not scale down Pods or trigger an upgrade. See
[controlled shutdown](../technical/architecture/subsystems/consensus/controlled-shutdown.md)
for the failure and recovery contract.

### Cluster State Verification

```bash
curl http://localhost:9000/cluster/state
```

### Backup

#### Backup node affinity

Backup affinity is available from the first Start on a fresh RC.7 cluster.
Use the same ambient AWS credential chain on all nodes
(for example, a pod identity) for follower execution without request credentials.
Explicit S3 or Azure credentials are encrypted before the Raft Start order and active
job are written. The operator creates a dedicated per-cluster Secret holding a
random 32-byte key and injects `BACKUP_CREDENTIALS_KEY` into every Ledger pod,
including TLS-disabled clusters. Outside the operator, set the same
`--backup-credentials-key` (64 hex characters) on every node. The server
rejects credential-bearing backups when the key is missing or malformed.
Preserve the operator Secret across upgrades and recovery. If the Secret is
lost while the StatefulSet, its Pods, or its PVCs remain,
restore the original Secret before reconciling; the operator refuses to
generate a replacement key for retained cluster state.
For PVC and hostPath storage, the operator records the key fingerprint on the
Cluster before creating or updating the workload. An existing Cluster without
an annotation adopts its current Secret; confirm that this is the original key
before upgrading, because the operator cannot verify an unrecorded old key.
Keep that annotation when recovering
the Cluster. If the workload and Secret disappear, restore the original Secret
before starting nodes on retained storage. Replacing the Secret with another
valid key is rejected until the original key is restored; key rotation is not
supported.
Older plaintext credential envelopes are unsupported. Azure backups can run on a
follower. Without an explicit Azure account key, configure working ambient
Azure authentication on every eligible executor node. The first backup for an
existing destination runs on the leader and records its node ID; later backups
prefer that node while it remains available.
If Raft removes the preferred node, the next backup runs on the leader and
records it as the new executor. A member that is only unreachable remains the
preferred node; its backup fails and records the error without a local retry.
If a remote worker does not report progress for 45 seconds, the leader fails
that Raft job and returns the error. The next scheduled run can try again.
Monitor `backup executor selected`, `Backup diff computed`,
`remote backup prepared`, and `backup completed` logs with
`executorNodeID`, `filesUploaded`, and `totalFiles` to measure reuse.
`--backup-history-limit` defaults to 100 terminal jobs. With the Kubernetes
Operator, set `Cluster.spec.backupHistoryLimit` (minimum 1) and increase
`Cluster.spec.clusterPolicyRevision` in the same update. When running the server
directly, change the flag with a higher `--cluster-policy-revision`; the
committed policy controls deterministic
pruning on all nodes. Read the bounded summaries through
`ClusterService.ListBackupHistory` with cluster read access.
For a cluster that already committed a limit of 1000, increase the policy
revision when switching to 100. To retain 1000, set that value explicitly in
the CRD or server flag; keep its desired policy consistent across nodes.

S3 and Azure backup objects are not pruned. Budget object storage for
superseded checkpoints and orphaned uploads. After the RC.7 fresh-storage
cutover, rollback to a binary without this backup protocol is unsupported;
a forward fix is required if the new path fails. Manifests without
`formatVersion: 1` are rejected by
the new reader; use a new destination namespace after the storage break.

#### Raft Data Backup

```bash
# Kubernetes
kubectl exec -it ledger-0 -- tar czf /tmp/backup.tar.gz /data/raft
kubectl cp ledger-0:/tmp/backup.tar.gz ./backup.tar.gz
```

### Restoration

1. Stop the cluster
2. Restore data from backup
3. Restart the cluster
4. Verify the state with `/cluster/state`

## Security

### Production Recommendations

1. **TLS/HTTPS**: Configure TLS for all communications. To enable or disable TLS on a running cluster without downtime, see [TLS migration](tls-migration.md).
2. **Authentication**: Add API authentication (JWT, OAuth2). `--auth-enabled` requires `--tls-mode=required` and the server refuses to start with `--tls-mode=disabled` or `--tls-mode=optional` — bearer tokens would otherwise be exposed to plaintext interception (`optional` still accepts plaintext client connections). This is intentionally stricter than the `--cluster-secret` rule, which permits `optional` for zero-downtime migration. See [Authentication](authentication.md#configuration-invariants).
3. **Network Policies**: Restrict network communications
4. **Secrets Management**: Use Kubernetes Secrets or Vault
5. **RBAC**: Configure appropriate Kubernetes permissions

### Storage Recommendations

1. **Fast disk for WAL**: The Raft WAL directory (`data/raft/`) should be on a fast SSD/NVMe disk. WAL writes are synchronous and on the critical path of every write operation.
2. **Separate disks**: For high-throughput workloads, consider using separate disks for WAL and data directories to avoid I/O contention.
3. **Persistent volumes**: In Kubernetes, use fast storage classes (e.g., `gp3` on AWS, `pd-ssd` on GCP) for persistent volume claims.
4. **IOPS provisioning**: For cloud deployments, provision sufficient IOPS for the storage volumes based on expected write throughput.

### Ingress Configuration

```yaml
spec:
  ingress:
    enabled: false
    className: ""
    annotations: {}
    hosts:
      - host: ledger.example.com
        paths:
          - path: /
            pathType: Prefix
    tls: []

  ingressGrpc:
    enabled: false
    className: ""
    hosts:
      - host: grpc.ledger.example.com
        paths:
          - path: /
            pathType: Prefix
```

## Monitoring and Alerting

### Key Metrics

- Cluster state (leader, followers)
- Number of ledgers
- Number of transactions per second
- Request latency
- Storage usage

### Recommended Alerts

- No leader available
- Desynchronized follower
- Low disk space
- High latency
- High error rate

## Troubleshooting

### Common Problems

#### No Leader

**Symptom**: Errors `503 Service Unavailable` with `NO_LEADER`

**Solutions**:
1. Verify that the majority of nodes are online
2. Verify network connectivity between nodes
3. Check logs for election errors

#### Desynchronized Follower

**Symptom**: Follower cannot synchronize

**Solutions**:
1. Check available disk space
2. Check logs for replication errors
3. Restart the follower to force resynchronization

#### Node Stops With "WAL directory is missing"

**Symptom**: The node exits with `WAL directory is missing`, naming the WAL
directory configured by `--wal-dir`

**Cause**: That directory disappeared while the node was running, was moved
elsewhere, or another directory was put back in its place. It holds the etcd WAL segments,
`WAL_CREATION_COMPLETED` and `INSTANCE_ID`, so everything the node acknowledged
as persisted after the removal is unrecoverable and restarting in place would
rejoin the cluster as a new member. A directory present at the path is not
evidence the node is healthy: what the node reports missing is the directory it
opened at startup.

**Solutions**:
1. Check whether the volume is still mounted and what unmounted or wiped it
2. Restore the node from a backup, or drop it with `ledgerctl cluster remove-node`
   and re-join it as a fresh member (see [cluster-operations.md](cluster-operations.md))
3. A missing `<wal-dir>/snap` alone is not this case — the node recreates it and
   logs `Snapshot directory was missing, recreated it`

#### Degraded Performance

**Symptom**: High latency, low throughput

**Solutions**:
1. Check CPU/memory load
2. Optimize Raft parameters (tickInterval, etc.)
3. Check storage performance
4. Consider horizontal scaling

## Development Environment (Pulumi)

The project includes a Pulumi-based development environment in `misc/devenv/` that deploys a complete observability stack and development tools to a Kubernetes cluster.

### Components Deployed

| Component | Purpose | Namespace |
|-----------|---------|-----------|
| **VictoriaMetrics** | Metrics storage and querying (Prometheus-compatible) | `monitoring` |
| **Grafana** | Dashboards and visualization | `monitoring` |
| **Loki** | Log aggregation | `monitoring` |
| **Tempo** | Distributed tracing backend | `monitoring` |
| **Pyroscope** | Continuous profiling (CPU, memory, goroutines) | `monitoring` |
| **OpenTelemetry Collector** | Metrics, traces, and logs collection | `monitoring` |
| **k6-operator** | Kubernetes operator for running k6 load tests | `bench` |
| **Benchmark Operator** | Automated test reporting and Grafana snapshots | `bench` |
| **Ledger Operator** | Kubernetes operator managing Ledger clusters | `ledger` |
| **Ledger v3** | The application itself (deployed via operator CR) | `ledger` |

### Quick Start

```bash
cd misc/devenv

# Install dependencies
go mod download

# Configure Pulumi stack
pulumi stack init dev
pulumi config set formance-dev-registry-username <username>
pulumi config set formance-dev-registry-password <password> --secret

# Deploy
pulumi up
```

### Pre-configured Dashboards

The environment includes pre-configured Grafana dashboards:

- **Ledger Metrics Dashboard**: Shows Raft metrics, transaction
  rates, latencies. Ships in **eight variants** — one per
  combination of *(server `--otel-metrics-prefix`, OTel→Prom collector
  normalisation, histogram representation)*. The most common pick on
  a default modern stack is `ledger-metrics-prom-normalized.json`
  (default `formance.ledger` prefix + collector with normalisation
  enabled + classic histograms) or
  `ledger-metrics-prom-normalized-native.json` if you use
  Prometheus 3.x native histograms. See
  [`misc/devenv/monitoring-dashboards/README.md`](../../misc/devenv/monitoring-dashboards/README.md)
  for the full matrix.
- **k6 Dashboard**: Displays load test results in real-time

All eight ledger variants are generated from the same Jsonnet source.
Dashboards are automatically provisioned via ConfigMaps with the `grafana_dashboard: "1"` label.

### Accessing Services

After deployment:

```bash
# Grafana (default credentials: admin/admin)
kubectl port-forward -n monitoring svc/grafana 3000:80

# VictoriaMetrics
kubectl port-forward -n monitoring svc/vm-victoria-metrics-single-server 8428:8428

# Ledger HTTP API
kubectl port-forward -n ledger svc/ledger-exp 9000:9000

# OpenTelemetry Collector (OTLP gRPC)
kubectl port-forward -n monitoring svc/otel-opentelemetry-collector 4317:4317

# Pyroscope (continuous profiling)
kubectl port-forward -n monitoring svc/pyroscope 4040:4040
```

### k6 Operator

The k6 operator allows running load tests as Kubernetes-native resources:

```yaml
apiVersion: k6.io/v1alpha1
kind: TestRun
metadata:
  name: my-test
  namespace: bench
spec:
  parallelism: 4
  script:
    configMap:
      name: test-script
      file: script.js
```

Pre-built k6 test scripts are available in `misc/k6/scripts/`.

### Benchmark Operator

The benchmark operator automates post-test reporting:

1. Watches for `TestRun` completions
2. Creates Grafana dashboard snapshots
3. Generates Markdown reports with metrics

Enable it in the Pulumi configuration:

```yaml
# Pulumi.dev.yaml
config:
  devenv:benchmarkOperator:
    file: values/benchmark-operator.yaml
```

Configure in `values/benchmark-operator.yaml`:
```yaml
enabled: true
grafana:
  url: http://grafana.monitoring:80
  username: admin
  password: admin
```

### Configuration Files

| File | Description |
|------|-------------|
| `values/ledger.yaml` | Ledger CR spec values |
| `values/victoriametrics.yaml` | VictoriaMetrics configuration |
| `values/grafana.yaml` | Grafana configuration |
| `values/loki.yaml` | Loki configuration |
| `values/tempo.yaml` | Tempo configuration |
| `values/otlp.yaml` | OpenTelemetry Collector configuration |
| `values/pyroscope.yaml` | Pyroscope continuous profiling configuration |
| `values/k6operator.yaml` | k6 operator configuration |
| `values/benchmark-operator.yaml` | Benchmark operator configuration |
| `config/grafana/provisioning/dashboards/` | Grafana dashboard JSON files |
| `config/grafana/provisioning/datasources/` | Grafana datasource configurations |

### Destroying the Environment

```bash
pulumi destroy
```

## Next Steps

To deepen your understanding:

1. [General Architecture](../technical/architecture/overview.md) - Understand the architecture
2. [Consensus Raft](../technical/architecture/subsystems/consensus/raft-consensus.md) - Optimize Raft parameters
3. [Storage and Persistence](../technical/architecture/subsystems/storage/storage.md) - Configure storage
4. [Metrics](./monitoring.md) - Available application metrics

## Audit secondary indexes

A new bucket starts without audit secondary indexes. Create each field that
clients need with `ledgerctl indexes create --type audit:<field>`. A single
creation applies to the whole bucket. Replicas backfill locally. Deployments
using the current managed ledger index reconciliation need
a ready `audit:idempotency_key` index. See the [audit index contract](../technical/architecture/subsystems/indexer/audit-indexes.md).
