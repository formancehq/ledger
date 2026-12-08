# AI Agent Instructions

This file is the always-loaded entry point for AI agents working on Ledger v3. Keep it short. Detailed technical knowledge belongs in `docs/`; load only the documentation relevant to the task.

## Release status — v3 release candidate

**CRITICAL:** `v3.0.0-rc.1` is the first supported v3 persisted-state baseline,
with a one-time compatibility exception for `v3.0.0-rc.7`. RC.7 may break the
persisted storage format and discard business data, audit history, and cluster
state from RC.1 through RC.6. It need not read or migrate those formats. RC.7
may also break the published API contract, including gRPC and HTTP. The author
of an RC.7 API change decides whether to change the protocol revision. List
breaking API changes and any revision change in the RC.7 changelog.
From RC.7 onward, preserve released persisted state and the new API contract.
Outside this exception, changes to behavior or configuration can ship when
client impact and upgrade steps are documented. Follow
[the upgrade policy](docs/ops/upgrades.md#release-requirement-from-v300-rc1).

Each RC update is upgraded sequentially from the immediately preceding RC in
the same release line. The operator rejects skipped RCs by comparing the
current StatefulSet image tag with the requested Cluster image tag. Data-preserving
RC upgrades are rolling unless the embedded operator lists a mandatory stopped-upgrade
boundary. Such a boundary must preserve committed data and prove non-empty
replay. Old and new voters must apply entries identically whenever they coexist.
The operator's `mandatoryStopVersions` lists those boundaries; the
[upgrade guide](docs/ops/upgrades.md#release-requirement-from-v300-rc1) gives
each one's reason and procedure.

RC.6 to RC.7 is an exception to the data-preserving RC upgrade contract. Do
not treat the existing stopped-upgrade flow as a storage reset: it retains
volumes. RC.7 requires an explicit, documented, tested destructive cutover.
Before release, define the affected volumes and backup formats, operator
behavior, data-loss scope, and rollback boundary. Never erase data implicitly
on startup. Deploy RC.7 with fresh WAL and data volumes. The operator refuses
to reuse earlier RC volumes. Restore accepts only RC.7 version-2 checkpoint
manifests. Never mix RC.7 voters with voters from earlier RCs.

- Classify persisted, Raft, snapshot, backup, and audit changes against the RC
  baseline. RC.7 may explicitly drop RC.1–RC.6 storage compatibility under the
  destructive cutover. Otherwise include a tested migration or prove existing
  data remains valid.
- The checkpoint-only backup change in PR #2600 is a maintainer-approved,
  narrow exception for previously published RC incremental backup artifacts.
  The target restore paths reject manifests with exports or a policy sidecar.
  This does not permit loss of live persisted Ledger, Raft, or audit state
  during an upgrade; see the explicit recovery window and risk in
  `docs/ops/backup-restore.md`.
- Compatibility with beta or development revisions before `v3.0.0-rc.1` is
  not required.
- Preserve published gRPC services, methods, request and response types, field
  numbers, wire types, field identity, and enum numbers during the RC, except
  for an RC.7 API break.
- Preserve field and enum numbers stored in released Raft, snapshots, backups,
  and audit records on supported upgrade paths. RC.7 may drop internal-only
  RC.1–RC.6 persisted formats under the destructive cutover. Other internal-only
  format changes require a safe migration and a rollout design that accounts
  for any mandatory stopped boundary. Reserve removed numbers and names when
  they must not be reused; a reservation does not migrate data.
- Read `docs/technical/contributing/protobuf.md` before changing `.proto` files.

### Service protocol revision — RC.7 exception

`pkg/grpcprotocol.Version` stays at `"40"` through RC.6. For RC.7, the author
may keep that revision or change it, based on the actual API change. From
RC.8 through the remaining release candidates, keep the revision shipped
with RC.7 and follow the normal wire exception procedure. The
current protocol CI gate rejects revision changes and unlisted wire breaks;
update it if the chosen RC.7 change requires that. Read the
[protocol maintenance rules](docs/technical/architecture/subsystems/api/protocol-compatibility.md#maintaining-the-revision)
before modifying this contract.

### Cutting a release branch — version-line marker

When cutting a `release/vX.Y` branch, or when `main` starts v3.1 work, follow
[release versioning](docs/technical/contributing/release-versioning.md#cutting-a-release-branch).
`main` may need the RFC-0013 marker tag `vX.(Y+1).0-0`; `v3.1.0-0` is still
pending. Create it only through the mark-version-line CI workflow, never by
pushing the tag by hand: a hand-pushed marker is published as a release.

## Configuration safety checks

Critical persisted configuration such as node/cluster identity and storage schema is validated on boot. Do not weaken or bypass those checks without an explicit task requiring it. Read `docs/ops/deployment.md` and the relevant `internal/bootstrap/**` code before changing persisted/config-validation behavior.

## How to load context

1. Start with this file only.
2. Identify the code areas the task will touch.
3. Read the matching documentation from `docs/technical/agent-context.md`.
4. Read additional docs only when the task, code, or impact analysis shows they are relevant.
5. Treat `docs/drafts/**` as non-authoritative unless the task explicitly asks to implement a draft/RFC.
6. Treat `docs/sales/**` as product material, not an engineering specification.

Do not preload the whole documentation tree. Prefer the smallest authoritative context that covers the change.

## Deep correctness audits

Before a repository-wide/deep correctness audit for latent defects in a reusable domain, check `docs/technical/audits/` for an existing manifest. When one matches, read the native audit contracts and use `bash scripts/ai-audit <domain>` followed by `bash scripts/ai-audit-challenge <audit-result>`; do not replace that domain with an ad-hoc prompt or treat first-pass findings as confirmed defects. If no manifest matches, first decide whether the scope deserves a reusable manifest and review it before running the audit. PR reviews use the PR review workflow; one-off diagnostics, single known bug fixes, and performance/tooling investigations may remain task-specific unless intentionally promoted into a reusable audit domain. Audits and challenges are read-only, and Jira publication is a separate, explicitly authorized downstream step.

Audit manifests are living correctness contracts. When a canonical maintenance trigger in `docs/technical/contributing/ai-audit.md` fires, update the manifest and its companion document in the same PR; create the companion if it is missing, but do not force churn when the contract is unaffected. Authors and reviewers must use the audit-contract routing in `docs/technical/agent-context.md`. A new reusable domain follows manifest review and merge first, then audit execution in a separate task.

<a id="invariants"></a>
## Non-negotiable architecture invariants

These are guardrails, not complete explanations. Before changing the affected subsystem, read the linked documentation.

1. **Cache consistency:** the in-memory cache must not diverge between nodes for the same applied index.
2. **Deterministic FSM:** Raft apply must produce identical results on every node. No randomness, wall-clock-dependent behavior, or node-local state in the FSM apply path. Node-local configuration — including flags, environment variables, startup configuration, and version-dependent defaults — may gate admission, but must never affect how a committed entry is applied. See [the configuration boundary](docs/technical/architecture/subsystems/fsm/deterministic-fsm.md#34-node-local-configuration-and-rolling-upgrades).
3. **No Pebble reads in the FSM hot path:** apply reads through the cache/command contract; do not introduce storage-read capabilities into the hot path.
4. **Main-store writes are capability-restricted:** new `OpenWriteSession` call sites require an explicitly justified lifecycle path and must satisfy `.golangci.yaml` enforcement.
5. **Cache entries are not individually evicted:** eviction happens through generation rotation; do not delete individual cache entries outside that mechanism.
6. **FSM reads require declared coverage/preload:** every cache-keyed FSM read must be authorized by the proposal's declared `plan.Coverage`; never widen the read horizon inside apply.
7. **Impossible states fail loudly:** a branch that is unreachable by contract must surface an invariant failure rather than silently `return nil` or `continue`.
8. **Audit is business truth:** the audit chain is authoritative. New persisted primary-store projections must be checker-verified or have an explicitly documented valid exemption.
9. **Never bypass the coverage gate:** use the scoped/gated cache APIs in order/TU handlers; never read the parent registry/key store directly from the FSM path.
10. **Accepted orders are immutable until audit capture:** do not mutate business payloads, including indirectly through aliased maps/slices/messages. Only the explicitly technical order fields are outside business-intent hashing.
11. **Checkpoint restore parity:** every committed effect before the backup capture point that must survive cross-cluster restore must be present in the flushed Pebble checkpoint. Changes to persisted state, audited orders, or deletion cascades must prove parity with a second checkpoint taken after a meaningful mutation. See [the checkpoint restore contract](docs/technical/architecture/subsystems/backup/incremental-restore-contract.md).

Required reading for FSM/cache/preload work:
- `docs/technical/architecture/subsystems/fsm/`
- `docs/technical/architecture/subsystems/attributes/`

Required reading for persisted projections/checker work:
- `docs/technical/architecture/subsystems/checker/`
- `docs/technical/architecture/audit-vs-technical-state.md`
- `docs/technical/architecture/subsystems/backup/incremental-restore-contract.md` when the projection changes during audited apply or another lifecycle path covered by checkpoint backup

The pre-refactor, fully expanded instruction set is retained temporarily at `docs/technical/agent-reference-legacy.md` for migration safety. It is **reference material, not automatically loaded context**. If a rule in this file or current subsystem documentation conflicts with that legacy snapshot, the current file/subsystem documentation wins.

## Engineering conventions

Use `docs/technical/contributing/` as the canonical source for development conventions.

Key rules that apply broadly:

- Keep one file per command and one file per HTTP handler.
- Do not introduce global variables for flags; use structs.
- Do not ignore errors. Handle them explicitly, or use `_ = ...` with a justification comment when intentional.
- Keep a struct's methods colocated with the struct; extract composed sub-types rather than scattering methods across files.
- Prefer existing repository patterns and DRY solutions over parallel abstractions.
- Every CLI invoked by repository scripts or documented as a contributor prerequisite must be provided by the Nix development environment and pinned through `flake.lock`; do not add host-only CLI dependencies.
- Build artifacts belong under `build/`, never the repository root.
- JSON properties use camelCase.
- In tests, do not use `time.Sleep` outside a `testing/synctest` bubble. Run in-process timing tests (retry delays, tickers, deadlines) in `synctest.Test`; otherwise use deterministic synchronization or `require.Eventually`. See `docs/technical/contributing/testing.md`.
- Unit tests should use `t.Parallel()` where supported by existing test conventions.
- Do not hand-roll mocks for mockgen-managed interfaces; regenerate generated mocks after interface changes.
- Treat every path received through an API, RPC, manifest, archive, or peer as untrusted. Validate lexical locality and enforce containment with a root-scoped filesystem capability at the final `open`/`create`/`remove`/`rename`; `filepath.Join`, `Clean`, or `Rel` string equality is not a containment boundary. See the follower-sync storage documentation for the canonical `filepath.IsLocal` + `os.Root` pattern.
- Regression tests are additive across production triggers: adding coverage for a new caller or failure path must not replace the existing regression trigger. Assertions must uniquely identify the intended branch, and retry tests must execute a real fail-then-success sequence and verify final bytes, attempt count, and temporary-file cleanup. See `docs/technical/contributing/testing.md`.

Before changing Protocol Buffers, tests, Numscript, or contributor workflow, read the matching document listed in `docs/technical/agent-context.md`.

## Documentation maintenance

Update documentation in the same PR when the change adds or changes a contract:
API, CLI, configuration, observable behavior, an operator procedure, migration,
durability or restore guarantees, or a durable architectural invariant.
Maintain each contract in its canonical source under `docs/technical/` or
`docs/ops/`. README files and neighboring pages should link to that source
instead of repeating it. Update a README only when its navigation or its own
content becomes inaccurate.

No documentation edit is required for an internal refactor, test-only change,
transparent optimization, or fix that restores already documented behavior,
provided none of the contracts above changes. A new internal helper or mechanism
alone does not require a new page. Check audit-contract maintenance separately:
when a trigger in `docs/technical/contributing/ai-audit.md` fires, keep the
manifest and companion synchronized in the same PR.

- New or changed durable architectural invariant: update the owning subsystem contract under `docs/technical/architecture/`.
- API endpoint change: update `docs/technical/contributing/api-comparison.md`; update `openapi.yml` for HTTP changes; update `docs/technical/contributing/v2-to-v3-endpoint-map.json` when a route it names changes.
- CLI behavior/flag/command change: update `docs/ops/cli.md`.
- Changed interface/behavior contract: update code comments that describe it.
- Preserve the RC compatibility, migration and changelog obligations in the release-status section above.
- Durability and recovery documentation must state the actual in-memory mutation order, durable-write order, and residual state after failure; do not describe the intended end state as if it were the execution sequence.
- Documentation is written in English.

Do not use `docs/drafts/**` as evidence of current behavior unless the task explicitly references that design.

## Shared validation caches

Run ad hoc Go builds, tests, generation, and `golangci-lint` through the
repository's cache wrapper and pinned Nix environment:

```bash
bash scripts/agent-validation-env --ephemeral nix develop --command <command>
```

This shares the managed Go and lint caches under
`${LEDGER_AI_CACHE_ROOT:-$HOME/.cache/ledger-ai}` across worktrees. Never run a
bare `go` command, even inside a bare `nix develop` shell: it uses the host's
default Go cache. `bash scripts/agent-check` and `bash scripts/agent-check-pr`
already enter the wrapper and Nix; do not wrap them again. If the wrapper or
Nix is unavailable, report the blocker instead of using host tools. Report
the exact command and worktree path. See
`docs/technical/contributing/local-validation.md` for cache details.

## Definition of done

A task is not complete when the code merely looks correct. Before handing work to another agent or a human reviewer:

1. finish the requested implementation and documentation;
2. run the canonical baseline validation. A passing `agent-check-pr` includes
   this baseline for the same candidate. Use `bash scripts/agent-check` for
   standalone feedback;
3. run tests appropriate to the touched subsystem and risk level;
4. inspect the final diff for unrelated or generated changes;
5. perform a self-review against the task, loaded subsystem docs, and the invariants above;
6. report unresolved concerns instead of silently weakening or skipping a check.

For a PR candidate, use `agent-check-pr` with the exact base SHA so focused
race and subsystem gates are selected from the real diff. Run
`agent-check-full` only for an explicit broad/high-risk fallback or diagnosis;
CI owns broad clean validation before merge.

Before an ordinary agent push, use `scripts/agent-push` with the exact PR base
SHA. Use the same dedicated worktree for implementation, validation, and
publication. The push command runs `agent-check-pr` in the pinned Nix environment, then refuses to
push if validation failed or normalization changed the worktree. Do not replace
this gate with `gofmt`, package tests, or the faster `agent-check` baseline. If
Nix is unavailable, stop before pushing. A conflict rebase that requires a
force-with-lease push follows its separate guarded workflow.
For the first push of a branch without a PR, also set `AI_REVIEW_BASE_REF` to
the intended base branch. The script verifies the SHA against that branch on
the remote and requires the target branch to be absent there.

### Canonical validation commands

```bash
# Required baseline for code changes
bash scripts/agent-check

# Targeted PR validation
AI_REVIEW_BASE_SHA=<base-sha> bash scripts/agent-check-pr

# Validate and push an ordinary PR branch
AI_REVIEW_BASE_SHA=<base-sha> bash scripts/agent-push origin <branch>

# Validate and publish a new branch before creating its PR
AI_REVIEW_BASE_REF=<base-branch> AI_REVIEW_BASE_SHA=<remote-base-sha> bash scripts/agent-push origin <new-branch>

# Explicit/manual broad fallback
bash scripts/agent-check-full
```

`scripts/agent-check` verifies repository invariants, compiles root-module
packages, and checks diff whitespace. `agent-check-pr` adds applicable
normalization, focused race tests, and affected subsystem suites.

After modifying `.proto` files, run `just generate-proto` immediately.
After changing a `//go:generate mockgen` interface, run
`bash scripts/agent-validation-env --ephemeral nix develop --command go generate ./...`.
Run tests appropriate to the touched subsystem; see `docs/technical/contributing/testing.md` for tagged/full suites and Docker requirements.

## Impact and code intelligence

Use GitNexus when available to understand unfamiliar code and assess cross-component impact. The detailed GitNexus workflow and skill routing remain in `.claude/skills/gitnexus/`.

Use impact analysis before high-blast-radius changes such as:
- public/shared interfaces and domain types;
- FSM handlers and persistence formats;
- cross-subsystem contracts;
- renames/refactors of shared symbols;
- symbols known to have high fan-in.

For a local implementation change inside an already understood component, do not multiply context/tool calls solely to analyze every helper independently. Re-run change-impact analysis before committing when the affected scope is unclear or broader than planned.

## Human escalation

Do not ask for human input when the choice is local, reversible, covered by an existing pattern, or determined by tests/documentation.

Escalate when:
- product behavior or acceptance criteria are genuinely ambiguous;
- a non-negotiable invariant would need to change;
- authoritative sources conflict;
- a new external dependency or subsystem is required;
- persisted/audited semantics or security boundaries would materially change;
- completing the task would require weakening a validation/check.

When escalating, compress the decision:

```text
DECISION REQUIRED
Context: <why the repository cannot decide this>
Options: <A / B>
Recommendation: <preferred option and why>
Risk if wrong: <short consequence>
```

## Completion summary

Return a concise result rather than a transcript of the work:

```text
RESULT: PASS | PASS WITH CONCERNS | BLOCKED
Risk: LOW | MEDIUM | HIGH
Validation: <checks/tests run>
Blocking findings: <count + summary>
Non-blocking findings: <count + summary>
Human decision required: YES | NO
Docs updated: <paths or N/A>
```
