# Runtime health and admission contracts audit

This domain follows a changing runtime signal into an existing admission
protection and its release. It complements static configuration validation,
worker lifecycle and consensus audits: a correctly configured, live worker can
still publish or consume the wrong runtime verdict. The native JSON manifest is
the scope; this companion defines evidence and ownership, not new product policy.

## Evidence chain

For each candidate establish:

1. The current authoritative promise for the specific signal and operation.
2. The production measurement or progress source, eligibility, sampling cadence,
   retained state and treatment of missing/error observations.
3. The transition from those observations to the published verdict or waiter.
4. The actual route, leader forwarding, admission consumer and gate ordering.
5. A reachable incorrect rejection, admission or release, its external result,
   and a falsifiable reproduction that distinguishes it from earlier guards.

Record the initial state, input sequence, each observable verdict and proposal
count. Recovery needs a real blocked/failed step followed by success, not an
always-failing fixture. A guard unit test, a conversion test and a full routed
request prove different links; do not present one as evidence for the others.
Paths are entry points, not permission to audit every mechanism in a directory.
Follow extra callees only to complete this chain and load their owning contract.

## Current anchors and limits

`internal/bootstrap/module.go` owns the Fx composition. Follow `module_api.go`
for admission and HTTP/backend construction, `module_background.go` for disk
sampling, health-checker and service-gRPC health construction/lifecycle, and
`module_consensus.go` for Raft health registration and leadership notifications
to the health checker. The separate files retain the same gates and probe
contracts below.

| Signal / surface | Current anchor and evidence boundary |
| --- | --- |
| WAL/data pressure | `diskusage.Collector.collect`, `VolumeSample.Usable`, `HealthChecker.check`, `Thresholds.NextDiskBlocked`; CLI Server Health Check Flags. Fractions measure filesystem usage including reserved space, not just Ledger directory bytes. Hysteresis uses fresh, valid samples, with block equality and strict below-resume release. |
| Clock skew | `HealthChecker.exceedsClockSkew`: midpoint estimate, excessive-RTT discard, disabled check and failed call are distinct from an observed skew violation. Do not impose disk hysteresis on clock skew. |
| Missing or stale observations | `diskusage.SampleUsable` requires successful, nonzero-capacity, timestamped WAL/data samples no older than one minute when the verdict is decided; a sample that expires while peers are polled cannot clear a block. A failed Statfs retains cached bytes but invalidates the sample. Committed members missing from the service pool or failing disk RPC contribute invalid samples: they cannot clear an existing disk block. A nil or previous-epoch gate rejects writes until the new leader polls fresh local WAL and data. An unavailable remote member alone does not impose a permanent initial block on a healthy quorum. Nonleaders do not publish a fresh verdict. |
| Combined reasons | `gateState` is atomically published and loaded once; disk error wins over skew, while either blocks. `TestHealthChecker_LeadershipChangeInvalidatesWriteGate` and `TestCheckWritesAllowed_NoTornStateBetweenReasons` are current protections to challenge against, not new findings. |
| Admission routes | `Admission.Admit` and `Barrier` call `CheckWritesAllowed` before proposing. Resolve actual HTTP/gRPC/controller forwarding and internal callers. A technical proposal outside these methods is not automatically a bypass defect; establish the promise for that operation. No global revocation of in-flight work is implied. |
| Controlled drain | `ledger.formance.com/drain` requests a Raft-ordered cutoff. The leader's local proposal gate closes at marker enqueue; every member's applied gate and FSM reject later ordered writes. A request started earlier but not yet proposed may be rejected; one ordered before the marker retains its ordinary outcome. `Drained=True` certifies durable application by all captured members, not the annotation alone. Release reopens admission only when its entry applies. |
| Progress prerequisites | `Admission.Admit`, `Node.WaitLeaderReady`, `waitClusterPolicyReady` and `plan.resolve` expose distinct wait/reject conditions. This domain owns signal consumption and release; the computation of consensus progress, projection correctness and cache coverage belong to their neighbors. No universal lag threshold is promised. |
| HTTP probes | `DefaultBackend` and health handlers: `/livez` is process liveness, `/readyz` local Raft-loop start, `/health` local Leader/Follower health and `/clusterz` connectivity plus elected leader. Disk/skew do not feed these readiness predicates. |
| gRPC probes | `GRPCHealthUpdater.update` combines node health, elected leader and committed policy readiness for the service endpoint. Bootstrap registers a separate Raft-server health service. These are not interchangeable with HTTP readiness. |
| Error propagation | CLI health error table, `grpc/errors.go`, `grpcerr` and HTTP error handling: disk ResourceExhausted/429, skew Unavailable/503. Cache horizon is operational Unavailable. Trace the actual reason and wire status, not just a non-nil error. |

`/clusterz` reports local Raft health and elected-leader availability. It does
not evaluate the disk/clock write-admission gate; that gate is checked separately
by admission. Keep this probe contract distinct from `/livez`, `/readyz`, `/health`
and both gRPC health services. Historical incident references, tests and old
threshold examples are context, not current findings or authority to tune
thresholds.

## Ownership and exclusions

| Domain | Owns the root cause / required correction |
| --- | --- |
| `runtime-health-admission-contracts` | Runtime measurement-to-verdict propagation, combined reasons, consumption by promised admission routes and release after actual prerequisite recovery. |
| `configuration-startup-contracts` | Parsing, defaults, threshold validation and static constructor wiring. A wrong validated value delivered to the checker belongs there; a correctly delivered value misused during a transition belongs here. |
| `concurrency-lifecycle-shutdown` | Goroutine ownership, cancellation/join and shutdown ordering, including stale workers. This domain can inspect atomic verdict consistency; worker lifetime defects remain with the lifecycle audit. |
| `raft-membership-leadership` | Quorum, elections, membership, transport and correctness of leader-ready progress/forwarding. This domain consumes those signals without re-auditing how consensus establishes them. |
| `operator-reconciliation-durability` | Owns annotation intent, persisted phase and all-member completion status. This domain owns the write-admission verdict and error seen by a client at each applied cutoff or release. |
| `read-consistency-projections` | Read horizons, query results, projection/certificate correctness and reconstruction. This domain checks that projection availability cannot gate admission. |
| `fsm-determinism-cache-coverage` | FSM/cache coverage and deterministic apply. This domain traces the operational cache-horizon refusal and retry release; it does not re-prove coverage. |
| `persistence-restore-replay` | Durable persistence and recovery correctness. This domain consumes readiness signals without re-proving replay or restore. |
| `api-boundary-contracts` | General request validation and error classification/wire conversion. This domain follows health errors to prove a consumer outcome; a generic mapper defect belongs to the API domain. |
| `process-boundary-recovery` | Real process startup/exit, listener sequencing and durable reopen. This domain checks steady-runtime probe predicates and transitions, not OS lifecycle proof. |
| `idempotency-retries-partial-failures` / `test-reachability-enforcement` | Generic retry outcomes and test discovery/gates respectively. Recovery probes and missing tests are supporting evidence here, not duplicate findings about those mechanisms. |

Deduplicate by root cause and required correction, including across these broad
path overlaps. Route a wholly neighboring defect to inspected areas/residual
risk rather than issuing a second finding. Use stable ids
`runtime-health-admission-contracts/<root-cause-name>`. Compare available prior
reports and active PRs; state which were inspected and do not claim Jira/backlog
deduplication without reading it. Historical fixed defects require a new,
currently reachable counterexample before becoming candidates.

Exclude performance tuning, freshness SLAs beyond the established one-minute disk-sample limit, arbitrary thresholds,
universal blocking requirements, new product semantics and a generic monitoring
or security audit. Unspecified behavior and conflicting authority remain audit
questions. Local health can gate admission, never reinterpret committed business
intent or deterministic FSM apply.

## Execution and manifest validation

The dynamic checklist distinguishes existing tests from proposed probes. Record
exact commands, HEAD, assertions reached, results, skipped prerequisites and
remaining evidence limits. Use the repository-managed shared cache wrapper and
pinned Nix environment; do not purge shared caches, alter host clocks, fill real
disks or mutate a live cluster. Temporary diagnostics remain within the native
read-only audit contract; tracked reproducers and fixes belong to later work.

For manifest-only validation, apply the exact `jq -e --arg id` predicate in
`scripts/ai-audit` to this JSON without executing the launcher. Check that path
globs match current files and related document paths exist. Then run
`bash scripts/agent-check` and
`AI_REVIEW_BASE_SHA=<exact-base-sha> bash scripts/agent-check-pr` for this diff.
These checks validate the artifact and repository baseline, not runtime health
correctness. No new runner or schema extension is required.

After review and merge, a separately authorized outer task may run
`bash scripts/ai-audit runtime-health-admission-contracts` and then
`bash scripts/ai-audit-challenge <audit-result.json>` at the same clean HEAD.
Provider workers remain leaves. Manifest creation launches no product audit;
first-pass findings remain hypotheses, and Jira publication and product fixes
are separately authorized downstream actions.

## Controlled drain admission oracle

Exercise a write ordered before the marker, one whose pre-read began before
but whose proposal reaches the queue after it, and a new write while drained.
Assert the exact proposal index or absence of a proposal and the client error;
the wall-clock start of an HTTP request is not the cutoff. Keep reads and
process health available while Pods remain running. After a durable release,
verify admission resumes; after an unresolved marker timeout or member restart,
verify it does not reopen early. Consensus ordering and local persistence are
owned by the Raft and persistence audits respectively.

## EN-2479 write-readiness gate

`Admission.waitAuditKeyReady` applies to every audited execution batch. It polls only until a committed key is seen,
then latches. Cancellation and malformed-row errors must return to the caller.
The periodic leader reconciler proposes initialization and retries on transient
failure, so an early audited request cannot wedge the FSM or wait
forever after a one-shot failure. The FSM domain owns deterministic first-wins
apply semantics; this domain owns gate reachability and liveness.

Native policy reconciliation is operational and does not write business audit.
It remains subject to its admission gates, while the business audit-key gate
protects audited execution batches. Policy readiness and audit-key readiness
remain distinct prerequisites.

## Metadata-policy retry gate oracle

Metadata-policy retries use ordinary admission and FSM replay. Earlier readiness,
authentication, signatures and shape checks retain precedence. Safely prepared
proposals retain existing maintenance, drain and audit-capacity apply guards.
Exercise transitions before proposal and before apply with explicit
synchronization, identifying the exact refusal and absence of new business
effects. A replay writes no new audit entry; fresh policy refusals use the
existing audited failure path. This domain owns gate consumption/precedence;
`idempotency-retries-partial-failures` owns key expiry, content identity,
historical outcomes and fresh policy-refusal evidence. No snapshot replay helper
or general admission-error bypass is implied.
