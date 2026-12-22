# Agent Context Routing

This document maps code areas and task types to the **minimum authoritative documentation** an AI agent should load before making changes. The goal is to keep the always-loaded prompt small while preserving access to deep subsystem knowledge.

## Documentation authority

Use documentation according to this order:

1. `AGENTS.md` — repository-wide guardrails and workflow.
2. `docs/technical/**` — authoritative engineering architecture and contributor documentation.
3. `docs/ops/**` — authoritative operational behavior and CLI/deployment documentation.
4. `docs/sales/**` — product-facing material; useful for product context, **not** an engineering specification.

When current code and authoritative documentation disagree, inspect the implementation and apply the [documentation repair procedure](contributing/documentation.md#repair-existing-drift).

## Routing by code area

Read every file and section named in each matching row. A directory in a row
means: read its `README.md`, then only the files that README links for the
contract you change. A file path means that file; a `#section` link means that
section. Subsystem folders hold 25–270 KB each, so
reading a whole folder is the exception and needs a reason specific to the task.

| Code / change area | Read before editing |
|---|---|
| `internal/application/admission/**` | `docs/technical/architecture/subsystems/admission/`, `docs/technical/architecture/subsystems/fsm/` when proposal coverage/order semantics are involved; `docs/technical/architecture/subsystems/admission/admission-terminal-verdicts.md` before adding, moving or reordering any check that returns an error before propose |
| `internal/domain/processing/**` | `docs/technical/architecture/subsystems/fsm/`; this package executes business orders on the FSM path, so determinism, coverage/preload, cache, rollback/skip, and order-immutability rules apply; run `just test-formal` when changing Gobra-annotated `*_rules.go` files |
| `internal/domain/seqcheck/**` | `tests/formal/README.md`; Gobra-verified sequence allocation rules called from `internal/domain/sequence.go` |
| `internal/infra/state/**` | `docs/technical/architecture/subsystems/fsm/`, especially deterministic FSM / coverage / preload docs; `docs/technical/architecture/subsystems/attributes/`; run `just test-formal` when changing Gobra-annotated `*_rules.go` files |
| `internal/infra/plan/**`, `internal/infra/preload/**` | `docs/technical/architecture/subsystems/fsm/`, `docs/technical/architecture/subsystems/attributes/` (preload trusts Bloom negatives and cache readiness) |
| `internal/infra/cache/**`, `internal/infra/attributes/**`, `internal/infra/bloom/**` | `docs/technical/architecture/subsystems/attributes/` and relevant FSM docs |
| `internal/application/check/**`, `internal/domain/replay/**` | `docs/technical/architecture/subsystems/checker/`, `docs/technical/architecture/audit-vs-technical-state.md` |
| `internal/domain/crypto/signing/**`, response signing and CLI verification | `docs/technical/architecture/subsystems/admission/signing.md`, `docs/ops/signing.md`; `docs/technical/audits/signed-response-integrity.md` for response authenticity |
| `internal/domain/analysis/**`, transaction analysis | `docs/technical/architecture/subsystems/read-path/`, `docs/technical/audits/transaction-analysis-equivalence.md` |
| `internal/storage/dal/**`, `internal/storage/wal/**`, `internal/storage/spool/**`, `internal/storage/pebblecfg/**` | `docs/technical/architecture/subsystems/storage/` |
| `internal/storage/readstore/**`, `internal/application/indexbuilder/**` | `docs/technical/architecture/subsystems/indexer/`, `docs/technical/architecture/subsystems/read-path/` |
| `internal/storage/usagestore/**` | relevant usage-builder/subsystem docs plus `docs/technical/architecture/audit-vs-technical-state.md` when integrity/rebuild semantics change |
| `internal/application/ctrl/**`, `internal/query/**` | `docs/technical/architecture/subsystems/read-path/` |
| `internal/adapter/grpc/**` | `docs/technical/architecture/subsystems/api/` and [API documentation ownership](#api-changes) |
| `internal/adapter/apierr/**`, `internal/adapter/grpcerr/**` | `docs/technical/architecture/subsystems/api/http-api.md` (the error boundary contract, the two classification axes, and the reason/wire-code mismatch policy) |
| Snapshot transfer (`internal/adapter/grpc/file_streaming.go`, `internal/adapter/grpc/server_snapshot.go`, `internal/application/ctrl/file_fetcher.go`, `internal/application/ctrl/file_receiver.go`, `internal/application/ctrl/snapshot_fetcher.go`) | `docs/technical/architecture/subsystems/storage/follower-sync.md`, `docs/technical/contributing/testing.md`; also read `docs/technical/architecture/subsystems/api/auth.md` when changing the RPC trust boundary |
| `internal/adapter/http/**`, `openapi.yml` | `docs/technical/architecture/subsystems/api/` and [API documentation ownership](#api-changes) |
| `internal/infra/node/**`, `internal/infra/transport/**`, `internal/infra/membership/**` | `docs/technical/architecture/subsystems/consensus/` |
| `internal/infra/capabilities/**`, adding a `CapabilityID` | `docs/technical/architecture/subsystems/consensus/capabilities.md`; allocate a new ID by its [Allocating an ID](architecture/subsystems/consensus/capabilities.md#allocating-an-id) rule |
| `internal/infra/backup/**`, `internal/application/backup/**` | `docs/technical/architecture/subsystems/backup/`, `docs/ops/backup-restore.md` |
| `internal/application/events/**`, `internal/application/mirror/**` | `docs/technical/architecture/subsystems/events-mirror/` |
| Numscript runtime/library | `docs/technical/architecture/subsystems/scripting/`, `docs/technical/contributing/numscript.md` |
| `misc/proto/**`, generated protobuf code | `docs/technical/contributing/protobuf.md` |
| `cmd/ledgerctl/**` | [CLI documentation ownership](#cli-changes), `docs/technical/contributing/conventions.md` |
| `internal/bootstrap/**` | `docs/technical/architecture/overview.md`, relevant subsystem docs, and `docs/ops/deployment.md` for persisted/config behavior |
| tests only | `docs/technical/contributing/testing.md` plus the subsystem documentation for the behavior under test |
| `tests/formal/**` | `tests/formal/README.md`, `docs/technical/contributing/testing.md` |
| contributor/build tooling | `docs/technical/contributing/getting-started.md`, `docs/technical/contributing/development.md`, `docs/technical/contributing/conventions.md`, `docs/technical/contributing/local-validation.md` as relevant |
| `.goreleaser*.yml`, release/nightly workflows, cutting a `release/*` branch, version tags | `docs/technical/contributing/release-versioning.md` |
| `misc/operator/**` | `misc/operator/README.md`, `docs/ops/deployment.md`; `docs/ops/tls-migration.md` for TLS/auth transitions; `docs/ops/backup-restore.md` for backup/restore orchestration |

If a touched production area has no matching row, do not assume that no subsystem rules apply. Identify its callers/callees or owning subsystem first, then load that subsystem's documentation before editing.

## Routing by task type

### Architecture exploration

Start with:

- `docs/technical/architecture/overview.md`
- the matching subsystem README
- `docs/technical/architecture/data-flows.md` only for cross-subsystem request/read/sync flows

Do not load every architecture document up front.

### Significant technical decisions

Before choosing or materially changing an API semantic, persistence/cache/consistency strategy, retry/idempotency mechanism, dependency, distributed-system mechanism, compatibility strategy, major abstraction, subsystem boundary, or other meaningful complexity, read:

- `docs/technical/contributing/product-technical-traceability.md`;
- the owning subsystem documentation;
- the authoritative product/operational evidence referenced by the task, when available.

Establish the chain from product/operational need to observable requirement before selecting the implementation mechanism. Do not infer undocumented product intent from the implementation you would prefer. If the need or requirement cannot be established from accessible evidence, surface the missing decision instead of inventing it.

Mechanical maintenance, generated refreshes, narrow test-helper changes, and behavior-preserving renames do not require artificial product rationale.

### Persistence or integrity changes

Always determine which class the state belongs to before implementation:

- audit-bound business truth;
- primary-store projection;
- peer secondary/rebuildable state;
- operational/informational state.

Read:

- `docs/technical/architecture/audit-vs-technical-state.md`
- `docs/technical/architecture/subsystems/checker/`
- the storage/FSM subsystem docs touched by the change

A new primary-store projection requires checker coverage or an explicitly justified documented exemption.

If a persisted value can change after a backup, also read
`docs/technical/architecture/subsystems/backup/incremental-restore-contract.md`.
Classify it as preserved, rebuilt, or deliberately discarded during a
cross-cluster restore, then exercise the classification with a meaningful
mutation followed by a second complete checkpoint. This applies to updates
and deletion cascades as well as new projections.

### FSM / proposal changes

Read the FSM subsystem documentation before coding. Explicitly check:

- determinism;
- proposal coverage/preload completeness;
- coverage-gate usage;
- order business-payload immutability;
- cache generation/eviction rules;
- hot-path storage capabilities.

### Configuration affecting writes or Raft apply

Before adding a flag, environment variable, startup setting, or version-dependent default that can influence a write, read:

- `docs/technical/architecture/subsystems/admission/`;
- `docs/technical/architecture/subsystems/fsm/deterministic-fsm.md`, especially the node-local configuration boundary;
- `docs/ops/deployment.md` when deployment or upgrade behavior changes.

Decide explicitly whether the value only gates proposal admission or changes the outcome of a committed entry. Node-local configuration may do the former; it must never do the latter. If concurrent admissions can exceed a local operational limit, document whether that soft-limit behavior is intentional rather than silently presenting it as a strict FSM invariant.

### Deep correctness audits

Use the native deep-audit workflow when the request seeks latent correctness defects across an immutable repository state in a reusable domain, such as persistence/restore/replay, Raft membership/leadership, accounting invariants, idempotency/partial failures, read consistency, or concurrency/lifecycle.

1. Check `docs/technical/audits/` for a matching domain manifest.
2. If a manifest exists, read `docs/technical/contributing/ai-audit.md` and run `bash scripts/ai-audit <domain>`. Keep the manifest as the audit scope instead of replacing it with an ad-hoc audit prompt.
3. Qualify the structured result with `bash scripts/ai-audit-challenge <audit-result>` after reading `docs/technical/contributing/ai-audit-challenge.md`. The challenge pass independently tries to disprove every finding; a first-pass finding is not a confirmed engineering defect.
4. Treat Jira publication as a separate, later step. `scripts/ai-audit-jira` consumes a qualified report, and publication requires explicit authorization; neither the audit nor challenge pass creates issues.
5. For a confirmed finding, use Jira as the durable backlog and assignment
   mechanism. Before starting work, check its Jira assignment and existing Git
   branches or pull requests, then use the ordinary branch/worktree/PR workflow.
   Do not create a parallel coordination record.

If no manifest matches, first decide whether the requested correctness scope is durable and reusable. If it is, create and review a manifest before running the native audit. If it is not, keep the work as a task-specific investigation rather than mechanically creating a new audit domain.

For signed returned logs, use
[`signed-response-integrity`](audits/signed-response-integrity.json) and its
[evidence contract](audits/signed-response-integrity.md). For transaction flow
discovery, use
[`transaction-analysis-equivalence`](audits/transaction-analysis-equivalence.json)
and its [evidence contract](audits/transaction-analysis-equivalence.md).

For Kubernetes control-plane correctness across repeated reconciliation, partial
effects and controller restart, use
[`operator-reconciliation-durability`](audits/operator-reconciliation-durability.json)
and its [evidence and domain-boundary contract](audits/operator-reconciliation-durability.md).
This includes ownership/finalizers/status, backup/restore handoffs, scale-down,
TLS/secrets and PVC transitions; it does not replace the service-side Raft or
persistence domains.

Do not use `ai-audit` for:

- pull-request review, which follows the AI final-review workflow below;
- diagnosis or implementation of one concrete known bug;
- routine performance analysis, benchmark work, CI timing analysis, or diagnosis of one tooling failure, unless the work is intentionally being promoted into a reusable correctness domain.

`ai-audit` runs a read-only, manifest-scoped provider pass and binds its structured report to an exact clean `HEAD`; `ai-audit-challenge` independently qualifies that report at the same clean `HEAD`. Their contracts prohibit code fixes, commits, pushes, comments, issue creation, and GitHub metadata changes; structured reports are their only intended writes.

### Code quality audits

For maintainability, architecture, readability and reuse, use the separate
[code quality audit](contributing/code-quality-audit.md). Its first bounded
scope is [checker and admission](quality-audits/checker-admission.md). Quality
proposals need a concrete maintenance scenario and are not native correctness
findings. Review and merge the quality contract before its first pilot pass.

### Audit contract maintenance

A manifest under `docs/technical/audits/` is a candidate when the change:

- touches a path matched by its `paths` globs;
- touches a document or directory listed in its `related_docs`; or
- changes an invariant, evidence rule, or ownership boundary the domain owns,
  even outside both lists.

For each candidate, read its manifest and companion document, then apply the
trigger list in
[`ai-audit.md`](contributing/ai-audit.md#maintaining-audit-contracts). When a
trigger fires, the same PR updates both the manifest and its companion,
creating the companion if it is missing. A match alone is not a trigger:
record no edit when the domain's contract is unaffected. A change with no
candidate skips this check.

When a change reveals a new durable, reusable correctness domain, create the manifest and companion for review and merge first; run the audit only in a separate follow-up task against the resulting clean commit.

### AI final review

Read `docs/technical/contributing/ai-review.md` before reviewing a pull request or fixes to previous findings. Its [review context](contributing/ai-review.md#review-context) section bounds what a review loads and how follow-up rounds are scoped.

### API changes

Read the API subsystem docs and apply the HTTP, gRPC, and migration rows in the
[documentation ownership table](contributing/documentation.md#choose-the-owning-source).

### CLI changes

Read the relevant part of `docs/ops/cli.md` and apply the CLI rows in the
[documentation ownership table](contributing/documentation.md#choose-the-owning-source).

### Protocol Buffers

Read `docs/technical/contributing/protobuf.md`, then run `just generate-proto` immediately after modifying proto definitions.

### Refactors and shared-symbol changes

Use GitNexus impact analysis when available before changing shared/high-fan-in symbols or cross-subsystem contracts. Local helpers inside an already-understood component do not require independent blast-radius analysis unless the scope grows.

## Context budget rule

Prefer **progressive disclosure**:

1. repository guardrails;
2. one subsystem's docs;
3. targeted code/context;
4. additional cross-cutting docs only when impact analysis or implementation requires them.

If an agent has loaded unrelated sales material, drafts, or multiple subsystem deep-dives without a task-specific reason, it is carrying too much context.
