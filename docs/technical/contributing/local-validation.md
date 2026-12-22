# Local validation

## Authority and trust model

Local validation is fast engineering feedback and targeted evidence. GitHub CI
is the authoritative broad, clean validation boundary before merge.

Local agents are cooperative. The validation scripts protect against accidental
stale cache entries, the wrong toolchain, flaky focused tests, and generated
drift. `agent-check-pr` checks that the supplied base is a local commit and
checks the worktree and HEAD only when all `EXPECTED_*` binding variables are
provided. It does not fetch the target branch, check that the base is current,
review the candidate, or publish it.

Before publishing a PR update, establish the current target and remote head
separately, review the exact candidate, and use a push that cannot overwrite a
newer remote head. Required GitHub checks and human review remain merge gates.

## Shared external caches

`scripts/agent-validation-env` provisions stable caches under
`${LEDGER_AI_CACHE_ROOT}`. The default is `$HOME/.cache/ledger-ai`:

| Variable | Shared location |
| --- | --- |
| `GOCACHE` | managed generation under `go-build-generations/` |
| `GOMODCACHE` | `go-mod/` |
| `GOPATH` | `go-path/` |
| `GOLANGCI_LINT_CACHE` | `golangci-lint/` |
| `XDG_CACHE_HOME` | `xdg/` |
| `TMPDIR` | not shared: inherited unchanged (see [Inherited TMPDIR](#inherited-tmpdir)) |

`just generate-dashboards` also caches `jsonnet/vendor/` by manifest+lock hash under
`${LEDGER_AI_CACHE_ROOT}/jsonnet-vendor/`, `tests/schemathesis/run.sh` reuses a
requirements-stamped venv under `${LEDGER_AI_CACHE_ROOT}/schemathesis-venv/`.

The wrapper also appends `-trimpath` to `GOFLAGS`, keeping any flags the caller
already set. Without it, Go hashes each workspace package's absolute directory
into its compile action ID, so a new worktree path recompiles every root-module
package and golangci-lint reloads its export data cold. With `-trimpath`,
identical packages hit across worktrees. On 2026-10-14 a fresh worktree took
199s for the root lint and 13.5s to recompile 125 packages; a copy at a second
path reused the trimmed entries, recompiled nothing, and linted in 3.4s. Under
`-trimpath`, `runtime.Caller` returns module-relative file names, so tests
locate fixtures from their working directory (the package directory) instead.

The cache root must be absolute and outside the worktree and disposable
validation directory. Run cleanup never removes it. `HOME` is inherited for
validation; it is not synthesized per run.

### Inherited TMPDIR

`agent-validation-env` exports the caller's `TMPDIR` unchanged (`/tmp` when
unset). It only rejects a value that is relative, missing, or resolves inside
the candidate worktree. `agent-check-pr` repeats that check in its
`SHARED_CACHE_GATE`. The ephemeral run directory is created inside `TMPDIR`
only after the check.

Earlier revisions exported a fresh `$VALIDATION_RUN_DIR/tmp` per run. Go keys a
cached test result on the environment variables the test read, and `t.TempDir`
reads `TMPDIR`, so every `TempDir`-using package re-ran on every run. On
2026-10-14 only 47 of 105 root-module packages hit the test cache on a warm
`agent-check-full`, which took 8m13s. The heaviest race suites re-ran each time.
A per-run directory was not needed for isolation: `t.TempDir`, `os.MkdirTemp`
and Go's build work directories create uniquely named entries, so concurrent
runs can share one `TMPDIR`. The only thing given up is the guaranteed removal
of temporary files leaked by a crashed or careless test. Those now stay in the
inherited `TMPDIR`. Whether anything removes them depends on that directory's
own retention policy: the OS may clean `/tmp`, but nothing cleans a custom
`TMPDIR` automatically.

One tool did rely on a private `TMPDIR`. By default golangci-lint locks
`$TMPDIR/golangci-lint.lock` and gives up after 5s with `parallel golangci-lint
is running` when another run holds it. The `justfile` lint recipe therefore
passes `--allow-parallel-runners`, so concurrent validations in different
worktrees lint in parallel, as they did with per-run directories. See
[golangci-lint cross-worktree safety](#golangci-lint-cross-worktree-safety).

Test results still re-run in a fresh worktree whenever a package's tests open
files from the checkout (fixtures, `testdata/`, or Go sources they parse). Go
records each opened file's absolute path and modification time in the cache
key, so a different worktree path always misses.

### Bounded Go build-cache generations

Go build entries have high cardinality across candidate SHAs, race builds,
coverage and build tags. `agent-validation-env` therefore binds each run to a
managed `GOCACHE` generation. Runs that start together reuse the same current
generation. When its measured size exceeds the soft budget, a later run
atomically selects a fresh generation; processes already running keep using the
retired generation through a PID lease. A retired generation is removed only
after none of its lease processes exists. A lease counts as live when
`kill -0` fails with `EPERM`: the process exists but the caller may not signal
it. That happens for another user's process, or when a sandboxed validator
probes a run started outside its sandbox. Only `ESRCH` proves a lease process
is gone: a probe that fails without reporting it, for example because the
probe itself crashed, also leaves the lease live. The probe runs as
`env LC_ALL=C kill -0`, so the shell never switches its own locale; Nix bash on
macOS can crash in `setlocale` inside a forked subshell.

Lease checks read the PID and process identity from one published owner snapshot.
If an owner file disappears during lock handoff, the waiting initializer defers
recovery to its next acquisition attempt rather than treating the missing file
as a stale successor. Owner publication uses a hard link that cannot replace an
existing owner. Publication and cleanup operate relative to an opened lock
directory, so recovery of an older directory cannot remove a successor's owner
at the same public path. A creator that cannot publish its claim retries
acquisition without replacing the owner that won the handoff.

Cache size measurement happens before acquiring the selection lock and is used
only if the current generation has not changed. Retirement detaches idle
generations under the lock; recursive deletion runs after unlocking. A marked
retirement directory retains its cleaner's process identity outside the payload
so a later run can resume deletion if that cleaner dies. Ephemeral supervisors
launch an exec-based wrapper: the workload has its own lease and remains
protected if the supervisor receives SIGKILL. Future check timestamps (for
example after clock rollback) trigger a fresh measurement rather than delaying
rotation until the clock catches up.

The defaults are a 32 GiB soft budget and a five-minute size-check interval.
Set `LEDGER_AI_GOCACHE_MAX_MIB` or
`LEDGER_AI_GOCACHE_CHECK_INTERVAL_SECONDS` to tune them for a workstation.
The budget is intentionally soft: a single run may grow beyond it, and leased
retired generations temporarily count in addition to the current generation.
This preserves concurrent validation and never deletes a cache used by a live
cooperative run.

`GOMODCACHE`, `GOPATH`, `GOLANGCI_LINT_CACHE`, and `XDG_CACHE_HOME` remain
stable shared directories. Legacy `go-build/` data created by older workflow
versions is not adopted or deleted automatically because older live processes
cannot hold generation leases; remove it only during an explicitly coordinated
cache cleanup.

### golangci-lint cross-worktree safety

`just lint` runs `gosec` through the shared golangci-lint configuration for the
root module, the `scripts` module, the operator, and the Antithesis model workload.
The module lint runs execute sequentially so each linter can use the runner's
CPUs without competing with other module lint processes. Parallel execution
repeatedly hit the five-minute operator and workload limits on the four-vCPU
Dirty runner. Every module still runs after an earlier failure, and the recipe
fails if any module fails. Independent worktrees can still lint concurrently
through `--allow-parallel-runners`.

For a proven false positive, use a rule-specific `#nosec` annotation and explain
the relevant bound or source of the data. The root module exempts selected
rules for fixture permissions, paths, subprocesses, conversions, and random
data. Checks for embedded credentials, array bounds, and tainted inputs still run on tests.

The development shell provides golangci-lint `v2.16.0+sylr.1`, pinned in
`flake.nix` to the `sylr/golangci-lint` release archive checksums. Identical packages
share cache entries across worktrees; current-module issue positions are stored
relative to the module and rebased to the consuming checkout on load. A
payload-format salt excludes the unsafe v2.12.2 entries, which stored absolute
producer paths ([upstream #6695](https://github.com/golangci/golangci-lint/issues/6695)).

Concurrent runs share the lint cache: the `justfile` recipe passes
`--allow-parallel-runners`, and
`TestConcurrentLintRunsSafelyShareCacheAcrossWorktrees` exercises two
simultaneous runs against one cache.

Cached diagnostics must not reopen the producer's files after it is removed.
Suggested fixes use the rebased issue filename and retain byte offsets; the
content-derived package key ensures those offsets describe the consuming file.

Go's normal content, build-option, race, tag, toolchain, and module checksum
keys remain authoritative. There is no verified seed/copy layer and no
run-local extracted module tree. If lint-cache corruption or suspicious lint
behavior occurs, perform one explicit clean retry:

```bash
bash scripts/agent-validation-env --clean-cache --ephemeral true
```

Despite its historical name, `--clean-cache` now removes only
`GOLANGCI_LINT_CACHE`. It preserves `GOCACHE`, `GOMODCACHE`, `GOPATH`, and
`XDG_CACHE_HOME`. Clearing is exceptional recovery, not a cost imposed on every
run. Coordinate it with other local agents: do not clear the shared lint cache
while another validation is using it.

### Alternatives considered

| Design | Safety | Warm behavior | Decision |
| --- | --- | --- | --- |
| Stable cache directory per canonical worktree | Safe across worktrees, including symlink aliases after canonicalization | Warm only within one physical path; duplicates entries and leaves namespaces after removed worktrees | Not selected once the upstream value fix became available |
| Absolute worktree path in the cache key | Safe because different paths cannot hit the same entry | Same hit topology as per-worktree directories, with no cross-worktree reuse | Upstream temporarily used this fallback in #6697 |
| Relative positions rebased on load | Safe when every path-bearing cached value is normalized and old payloads are salted out | Preserves global cross-worktree hits | Provided by the pinned upstream package (since v2.13.2) |
| Per-execution lint cache | Safe | No lint-cache warm path; repeats analysis on every validation | Rejected on performance grounds |
| v2.12.2 global cache plus routine cleaning | Unsafe between cleans | Fast only until another checkout supplies a location-bound value | Rejected; cleaning is recovery, not isolation |

## Cost map and design evidence

Reference measurements on 2026-09-03 used the pinned development shell on an
Apple workstation. They are comparative evidence, not performance budgets:

| Stage | Observed wall time | Repeated by CI | In-scope local value | Decision |
| --- | ---: | --- | --- | --- |
| Environment/cache setup | 0.08s | No | Exact paths and tool inputs | `SIMPLIFY`: one shared wrapper |
| Isolated cold pre-commit | >10m31s; operator lint timed out | `Dirty` | Generated drift, but not hostile-cache defense | `REMOVE`: no per-run caches |
| Shared warm full pre-commit | 64.83s | `Dirty` | Relevant generation/lint drift | `TARGET_LOCAL`: affected changes only |
| Fast baseline | 22.44s | Build/`Dirty` overlap | Compile, invariants, diff hygiene | `KEEP_LOCAL` |
| Focused race tests | 2.7-28.4s in representative packages | `Tests` overlap | Regression and affected behavior | `KEEP_LOCAL` when affected |
| Full root race fallback | 7m32s warm end to end | `Tests` and coverage overlap | Useful only for unknown/high-risk changes | `MOVE_TO_CI` by default |

This table covers validation cost. Review, target freshness, and publication
are separate steps; `agent-check-pr` does not perform them.

The earlier 35.97s concurrent-worktree measurement used the unsafe original
v2.12.2 value format and is no longer correctness evidence. The cache
regression creates two identical worktrees, caches a positioned diagnostic in
A, removes A, and proves that B obtains a cross-worktree hit while reporting
and reopening only B's file. Companion cases cover simultaneous writers,
same-worktree warm reuse, content changes, deterministic cold/warm diagnostics,
preservation of the shared Go caches, and lint-only cleanup.

A 2026-09-07 comparison on a one-package positioned-diagnostic fixture measured
the selected global/rebased cache at 31.9ms cold in worktree A and 27.2ms for a
cross-worktree hit in B. A stable per-worktree namespace measured 45.0ms cold
and 27.3ms warm in A, then paid another 32.3ms cold in B; a per-execution cache
paid the cold analysis on both runs (32.7ms and 31.0ms). These targeted timings
demonstrate cache reuse, not a full-module performance budget.

The alternative input-sensitive pre-commit proposal added roughly 1,500 lines
of selector and dependency machinery. A straightforward warm pre-commit at
about 65 seconds was preferable: the exact-diff selector remains small and
only decides whether that recipe is relevant. Likewise, verified module-cache
seeding and per-run copying are not part of this threat model; ordinary shared
`GOMODCACHE` plus Go checksum verification is the selected design.

## Optional CodeGraph index

Run these commands from the worktree you want to explore:

```sh
# Build the index once. Close stdin so CodeGraph cannot offer to install hooks.
nix develop .#codegraph --command codegraph init . </dev/null

# After switching commits or editing files, refresh and check the index.
nix develop .#codegraph --command just codegraph-refresh
nix develop .#codegraph --command codegraph status . --strict
```

The shell pins CodeGraph and uses the Node runtime from Nix. The CLI disables
telemetry and automatic update checks. Git ignores the worktree's `.codegraph/`
directory (or `.codegraph-wsl/` in WSL on a Windows drive). The refresh recipe
requires an index in the current worktree. These commands do not configure agents
or install Git hooks. CodeGraph is outside the default development shell,
publication checks, and CI.

To look up a symbol, run `nix develop .#codegraph --command codegraph explore <symbol>`.
If the index is incomplete or was built by a different version, rebuild it with
`nix develop .#codegraph --command codegraph index .` and check its status again.

## Command hierarchy

`bash scripts/agent-check` is the fast baseline. It checks repository
invariants, compiles the root module, and checks whitespace in tracked changes
relative to `HEAD` and in untracked files. Compilation uses
`go list -export ./...`, which compiles and
type-checks every package through `GOCACHE` without linking. `go build ./...`
re-linked the eight main packages on every run (about 10s warm versus 1.1s);
the CI `Build` job still links the binaries. It does not run the full pre-commit recipe or unit suite.

`AI_REVIEW_BASE_SHA=<sha> bash scripts/agent-check-pr` is the normal PR path.
It classifies the exact base-to-worktree diff, runs the baseline, and adds
domain-scoped normalization and focused tests based on the paths that changed:

- Ordinary Go additions and edits under `cmd/`, `internal/`, and `pkg/` run
  `just fuzz-inventory-check generate tidy-root lint-root` (with parallel
  mtime-preserving `mockgen` and native `golangci-lint` concurrency) plus race
  tests for the changed packages. Production changes under shared packages
  (`internal/domain/`, `internal/query/`, `pkg/`) also expand direct reverse
  dependents via `go list` instead of falling back to the full root test suite;
  test-only edits and test deletions stay package-scoped.
- Operator, scripts, performance, and dashboard paths each select only their own
  normalization and test recipes rather than the monolithic `just pre-commit`
  recipe (with `tests/perf/*` running in `nix develop .#perf` for `node` and
  `k6`); Antithesis workload edits run workload tidy/lint locally (workload
  tests run in CI). Tooling tests scope to the affected `scripts/` sub-package
  when isolated (including `./agentvalidationenv` when `scripts/agent-check-pr`
  changes).
- Production HTTP/JSON/v2 and OpenAPI changes select Schemathesis (defaulting to
  10 examples, matching CI's `Tests-Schemathesis` job); unit-test-only edits
  under HTTP adapters skip Schemathesis.
- E2E changes under `tests/e2e/business/` run the light Business suite;
  changes under `tests/e2e/cluster/` run `just test-e2e-cluster-local` (Cluster
  Ginkgo specs in two processes plus ordinary Cluster Go tests once); shared
  E2E helpers (`pkg/testserver/`, `tests/e2e/testutil/`) run
  `just test-e2e-local` (both suites). Set `LEDGER_E2E_PROCESSES=1` for serial
  Cluster execution and `LEDGER_E2E_SEED=<seed>` to reproduce its order;
  failures are retained without automatic retries. Protocol edits rely on CI's
  parallel E2E jobs.
- Dependency/toolchain/linter/protobuf/justfile/tools changes, production Go
  deletions, and unclassified paths still fall back to full normalization and/or
  `agent-check-full`. The `Dirty` CI job continues to run the full
  `just pre-commit` recipe on every pull request.

When the caller is already inside a Nix devShell whose
`LEDGER_NIX_DEV_SHELL_NIX_SHA` and `LEDGER_NIX_DEV_SHELL_LOCK_SHA` match both
`flake.nix` and `flake.lock` and whose core tools resolve from `/nix/store`, the
validation wrappers reuse that shell directly instead of re-entering
`nix develop`.

In run mode it also checks committed whitespace from the merge base of the
review base and `HEAD` to `HEAD`, including when the worktree is clean.
If Git fails to list tracked changes or untracked paths, the selector exits
with Git's exit status before it lists or runs any gates.
When a diff selects both tooling tests and focused Go package tests, the
targeted path runs both with the race detector. The full fallback runs the
root, public protobuf, public client, and `scripts` module race suites.
Changes under `tools/` select pre-commit. That recipe runs tests for the
`protoc-gen-reader`, `protoc-gen-rpcauth`, and `buf-plugin-ledger` nested Go
modules in the pinned Nix environment. The baseline inventory gate checks that
every nested `tools/` module containing Go tests is represented in pre-commit,
so adding a tested module cannot silently leave its tests unreachable.
Changes in `pkg/client/v3`, `pkg/proto/v3`, the public generation scripts, or
the Protobuf plugins invoked by public generation select
pre-commit and `test-public-modules`. This recipe runs each public Go module's
race suite in its module directory and is also used by the unit coverage job.

When tooling checks are selected, the focused path runs the affected `scripts/`
Go test packages (or all `scripts/` packages when shared tooling changes) with
`-race -p 2 -parallel 4`. This limits the shell, compiler and linter load from
each local validation run while keeping each test's assertions, deadlines and
explicit concurrent subprocess scenarios intact.

Agents implement, validate, and publish from the same dedicated worktree.
For an ordinary PR push, run
`AI_REVIEW_BASE_SHA=<sha> bash scripts/agent-push origin <branch>`.
The command runs `agent-check-pr` with the pinned Nix tools on every invocation.
It checks that HEAD is unchanged and that normalization left the worktree clean
before pushing. Use `agent-check-pr` directly for validation without publishing.
The `Dirty` job also runs `golangci-lint run --fix`, which can apply lint fixes
beyond formatting.

Before a PR exists, supply `AI_REVIEW_BASE_REF=<base-branch>` as well. The
script requires the target branch to be absent on the remote and compares
`AI_REVIEW_BASE_SHA` with the remote base branch before running the same gate.
For an existing PR, it compares the SHA with the PR base. After validation and
before publication, it checks the selected base again. It refuses to push if
the remote base advanced or the PR base branch or SHA changed.

`bash scripts/agent-check-full` is the explicit broad fallback. It runs full
normalization, the baseline, the complete root-module race suite, the `scripts`
module race suite (`just test-scripts`), and the tagged Antithesis unit suite
(`just test-antithesis-unit`). It is not the default validation path.

The selector intentionally stays small. Unknown inputs, dependency/toolchain
changes, protobuf/generated surfaces, and production Go deletions fall back to
`agent-check-full`; shared production packages (`internal/domain/`,
`internal/query/`, `pkg/`) expand direct reverse dependents via `go list` rather
than maintaining a custom dependency graph.

## Check placement

Run `just check-markdown-links` in the pinned Nix shell after editing Markdown
or moving a linked file. It uses Lychee offline to check local targets and
heading anchors in Markdown under `docs/` and in `README.md`, `AGENTS.md`,
and `CLAUDE.md` throughout the checkout. A link starting with `/` resolves
from the repository root, as it does on GitHub. The check includes tracked
and new non-ignored source files. It does not check remote URLs. The full
`just pre-commit` recipe runs it first, including in the CI `Dirty` job.

| Check | Default placement |
| --- | --- |
| Repository invariants, compile, diff whitespace | `LOCAL_ALWAYS` |
| Focused package race/regression tests | `LOCAL_WHEN_AFFECTED` |
| Generation, tidy, lint normalization | `LOCAL_WHEN_AFFECTED`; full in CI `Dirty` |
| E2E | `LOCAL_WHEN_AFFECTED` when E2E/testserver paths change; otherwise CI |
| Scenarios | `LOCAL_WHEN_AFFECTED` for scenario/Numscript paths; otherwise CI |
| Schemathesis | `LOCAL_WHEN_AFFECTED` for HTTP/OpenAPI paths; otherwise CI |
| Operator tests | `LOCAL_WHEN_AFFECTED` for operator paths; otherwise CI |
| Scripts module tests (`just test-scripts`) | `LOCAL_WHEN_AFFECTED` for tooling/script paths; otherwise CI (`Tests-Scripts`) |
| Antithesis unit tests (`just test-antithesis-unit`) | `LOCAL_WHEN_AFFECTED` for oracle/numscriptgen/harness paths; otherwise CI (`Tests-Antithesis-Unit`) |
| Full root race suite and coverage | `CI_ONLY`, except explicit high-risk fallback |
| Three-node model run and Antithesis workload | `CI_ONLY` or explicit diagnosis |
| Active fuzzing and broad optional-tag suites | `CI_ONLY` or explicit diagnosis |

The focused regression that demonstrates a real bug remains local evidence.
The selector supplements that evidence; it does not invent or replace it.

The `Tests-Internal` and `Tests-Store` CI jobs run broad optional-feature
coverage in parallel with the light unit `Tests-Unit` job. Their recipes select
all internal packages and `cmd/ledgerctl/store` respectively with `all_tags`
and the race detector. The internal suite requires Docker. They produce the
required `internal.out` and `store.out` profiles. Full-tag E2E coverage and
full-tag linting do not execute these assertions.

## CI boundary

The default workflow runs clean normalization, unit coverage, operator, E2E,
scenario, model, Antithesis workload, Schemathesis, build, and coverage jobs.
The organization ruleset requires the `Dirty` and `Tests` checks on the default
branch, and the protected-branch ruleset requires an approved pull request,
code-owner review, resolved threads, linear history, and squash merge. Local
success never substitutes for those controls.

## Future tooling changes

Correctness or safety machinery requires a reproduced recurring problem and an
expected return on its ongoing cost. Performance, simplification, and UX work
requires measured cost or friction, a measurable expected gain, and no net
complexity increase unless a small increase has overwhelming measured value.
Prefer deletion, batching, reuse, and fewer processes or network calls over new
state, schemas, protocols, or orchestration. Hypothetical same-user sabotage is
outside the local cooperative boundary.
