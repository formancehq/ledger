# Test reachability and enforcement evidence

The [native manifest](test-reachability-enforcement.json) audits whether the
repository's tests, models, scenarios, verifiers, and executable invariants are
actually collected, reach their intended assertions, propagate failures, and
run at an intentional validation layer. It does not grade assertion quality or
require every test family to block every pull request.

## Evidence contract

For each candidate, record the exact audited SHA and trace the complete path
from source to collection, execution, assertion, result propagation, validation
layer, and integration enforcement. Establish collection with the effective
module boundary, build constraints, package selectors, framework discovery,
runner configuration, and runtime prerequisites together. A source file,
compiled package, green wrapper, or uploaded coverage artifact is not by itself
evidence that the intended assertion ran.

Distinguish local, pull-request, merge, release, scheduled, and external/manual
layers. A test can be intentionally external without being unreachable, but its
documentation and enforcement claims must match that layer. Claims about branch
protection or merge queues require current repository policy evidence in
addition to a successful historical workflow.

Candidates remain hypotheses until independently challenged under the native
[audit workflow](../contributing/ai-audit.md). Keep one finding per broken
source-to-enforcement path and preserve the concrete missed protection and
integration event in severity decisions.

## Local validation gate selection

For a diff that selects both tooling and a root-module Go package, confirm
that `agent-check-pr --list` lists both race checks and that the targeted run
executes both. A tooling change must not suppress the selected package tests.
When the diff selects the full fallback, verify that it runs both the root-module and
`scripts` module race suites.

Run the focused selector with the completion builtin `compgen` unavailable.
Confirm that the selected package reaches `go test -race` and that a failing
test prevents a successful validation verdict.

Verify that an ordinary agent push runs PR validation in the publishing
worktree. Confirm that a failing validator or normalization that changes the
worktree blocks the push.

Fail `git diff` and `git ls-files` independently after each emits paths.
The selector must propagate the Git exit status and stop before it lists or
runs any gates. A partial path listing does not establish test reachability.

Run `agent-check-pr` on a clean worktree with a whitespace error introduced
by a candidate commit. The committed diff check must report that line and
stop validation. After a later commit fixes it, whitespace unchanged since
the merge base must not block validation. The baseline still checks tracked
changes relative to `HEAD` and untracked files.

## Staged Go formatting

Exercise the [Go formatting hook](../contributing/conventions.md#pre-commit-checks)
with staged files from the root module, a nested module, and a module inside
that nested module. Include a filename and directory containing spaces and an
unselected Go file. Each formatter invocation must run from the owning module
directory with only its selected files, and a formatter failure must block the
hook. Run the hook followed by CI normalization on the same candidate and
verify that their module-specific import grouping leaves the tree unchanged.

## Testify polling callbacks

`just lint` checks the callback invariant before golangci-lint. It scans
Git-visible `_test.go` paths that resolve to regular files. The Dirty job
reaches it through `just pre-commit`.
Verify failure propagation with an inline polling callback that calls
`require.NoError` on the enclosing test, then verify the same check passes
when the callback uses its own collector or registers the assertion in a
cleanup on the enclosing test. An assertion in a new polling callback started
by that cleanup must still fail validation.
Also verify that the callback check skips a link to a directory and reports
the failing assertion at the linked path when it points to a regular test file.

## Schemathesis execution errors

The Schemathesis wrapper runs the pinned public CLI and reads its NDJSON
report. Every execution error, including transport errors, fails the run. A
later successful execution, even for the same method and path, does not prove
that the failed request and its conformance checks were retried. Preserve
error diagnostics and operation identity; neither a later successful scenario
nor a zero CLI exit status may erase an observed error or check failure.

Exercise this boundary through the reporting regressions in
`tests/schemathesis/test_reporting.py`: an error followed by success on another
path, another method, or the same operation must still fail. Successful checks
without errors must pass. Require an `EngineFinished` event, at least one
successful check in a `ScenarioFinished` recorder, and a zero CLI exit status.
An absent or malformed report, an unfinished run, or scenarios without
successful checks must fail. `tests/schemathesis/run.sh` runs these regressions
before the API suite and preserves the wrapper's exit status through `pipefail`.

## Antithesis source and build boundary

The Antithesis workload is a nested Go module under
`tests/antithesis/workload`. Its `go.mod` replaces the Ledger root module with a
relative path. During instrumentation, the generated module lives under
`/instrumented/customer`, so the workload image reconstructs the root module at
`/` before the instrumentor runs `go mod tidy`.

That reconstructed module must contain every root package imported transitively
by the selected workload code and tests. Adding a root-module import therefore
changes the image-build closure even when driver discovery remains automatic.
Prove reachability by building the instrumented compiler target with the same
platform and driver filter used by the launch workflow. Successful source
discovery alone is insufficient: `go mod tidy`, instrumentation, and compilation
must all succeed before Antithesis can execute an assertion.

For a model-only launch, retain evidence for the selected
`model/singleton_driver_model` binary and for any server package used by its
real-server integration tests. For the unfiltered workload, verify that the
automatic `bin/cmds/<template>/<driver>` discovery and final Antithesis layout
still agree with the documented templates and scheduling prefixes.

## Operator API-server regression selection

The operator is a nested Go module. Its untagged `go test ./...` run does not
collect the `integration`-tagged envtest suite. The Tests-Operator CI job also
runs `just operator-test-admission` in the pinned `operator-tests` shell. Trace
that recipe's explicit selection to the Ledger and BackupRun target admission tests and both
`TestBackupRunCommittedCreateLostResponseIntegration` and
`TestBackupRunManualAssociationIntegration`, plus
`TestBackupRunParentSelectorIntegration` for direct API-server selection and
production cache-index registration. Confirm execution against the
selected Kubernetes assets with the race detector; merely compiling these
functions or running root-module tests does not establish this evidence.

## Dashboard validation layers

Run the installed Git hooks from outside direnv when checking local validation
reachability. Commit Go and YAML fixtures, then push to a local bare remote
with the hook tools absent from the outer `PATH`. The hooks must load the
pinned tools and preserve failures from the underlying commands.
Trace hook installation through `.envrc` and `scripts/install-git-hooks`, and
the pinned tools through `flake.nix` and `scripts/git-hook-tool`.
Verify that the Protobuf and dashboard hooks route Go commands through
`scripts/agent-validation-env`, even when the caller initially has unmanaged
Go cache paths.
Install the shared hooks in a primary checkout and verify that a linked
worktree without `.pre-commit-config.yaml` can still commit. In the configured
checkout, generate a new Protobuf output and verify that the commit fails
until the output is staged. The skip for a missing configuration must not
hide a failure from a configured hook.
For both generation hooks, start with a preexisting untracked output and
verify that the hook fails before generation and preserves the file's bytes.
A separate run that creates a new output must fail after generation until
the output is staged.

Staged Jsonnet inputs and rendered dashboards select `test-dashboards` in the
Git commit hook. Git hooks do not receive deleted paths; test the PR selector
with the exact base-to-worktree diff when evaluating deletions. For changes
limited to dashboard sources or outputs, the selector runs `test-dashboards`
directly. If another path requires `just pre-commit` or the full fallback, the
same recipe runs through full normalization. The `Dirty` job continues to
run `just pre-commit` on every applicable CI run.
Exercise `generate-dashboards` with a warm vendor directory and changes to
each dependency input. The output must use the newly installed dependency,
and a second run with unchanged inputs must reuse the vendor directory.

## Focused Go validation

For ordinary Go edits, the PR selector keeps the fuzz inventory check, Go
generation, root tidy/lint, and race tests for the affected packages (plus
direct reverse dependents for shared production packages under
`internal/domain/`, `internal/query/`, and `pkg/`). Domain-specific edits
(operator, scripts, dashboards, workload, perf) select their own normalization
and test gates. Trace the selector through `--normalize` and the normal run to
confirm they use the same normalization recipes. Check the HTTP and protocol
paths separately: the focused Go profile must not suppress production HTTP
Schemathesis or protocol/capability gates. The complete normalization recipe
remains reachable through the `Dirty` job and the broader local validation
paths.

## Ownership and deduplication

| Owner | Boundary |
| --- | --- |
| `test-reachability-enforcement` | Missing collection, build closure, assertion reachability, failure propagation, validation-layer coverage, or integration enforcement for an existing test or executable invariant. |
| Owning production subsystem | Incorrect runtime behavior exposed by a reachable test, model, scenario, or verifier. The test is evidence for that defect, not a second reachability finding. |
| Test implementation or PR review | Weak assertions, fixture correctness, flaky timing, maintainability, and ordinary review suggestions when collection and enforcement remain intact. |
| CI or Antithesis infrastructure | Registry, credentials, runner capacity, or service outages that temporarily prevent execution without a repository-owned collection or propagation defect. |

When one mechanism affects several runners, keep a single root cause and list
the affected validation layers. Before reporting a new gap, check current
workflow definitions, required checks, recent executions, and existing work so
an intentional external campaign or already owned fix is not duplicated.

## Falsifiable diagnostics and proof limits

Use native dry discovery where available, then execute the narrowest command
that crosses the suspected boundary. Compare the expected test, driver, or
assertion inventory with observed collection and record skips, filters, tags,
module roots, prerequisites, and exit-status propagation. Pair a failing probe
with a control that demonstrates the runner can reach a known assertion in the
same environment.

For Antithesis image construction, use Docker with the workflow's target
platform, instrumentation stage, and driver filter. A local uninstrumented Go
test does not disprove a missing Docker build input. Conversely, an image build
does not prove that an external campaign selected the template, ran the driver,
or reported its assertions; retain launch and report evidence for those later
links.

The manifest suggests diagnostics for a separately authorized, read-only
audit. Updating this contract does not launch an audit, change CI policy, or
authorize external publication.

## Operator trace sampling admission

`Tests-Operator` invokes `just operator-test-admission` in the `operator-tests`
Nix shell. Its integration-tagged selector includes both `TestLedgerAdmission`
and `TestTraceSampling`. Preserve the existing Ledger target tests while
collecting `TestTraceSamplingAdmission` and
`TestTraceSamplingReconcileConflictThenFix`: they prove generated CRD admission
and corrected sampler conflicts through the actual controller/StatefulSet path.
Those name prefixes are part of the recipe's broader admission and recovery
selector, not its complete expression.
The nested module's untagged unit suite cannot execute these tests. Envtest
assets and a running API server are prerequisites; a build-only pass or the
presence of generated schemas does not prove admission assertions ran.
