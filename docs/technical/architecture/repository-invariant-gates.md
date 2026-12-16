# Repository invariant gates

Some repository rules are precise enough to enforce mechanically. The
`scripts/check-repo-invariants` entry point turns that narrow set into a shared
local and CI gate. It runs from `scripts/agent-check` and from the dedicated
`Repository Invariants` workflow.

The checker deliberately covers tracked files and non-ignored untracked files.
This keeps a local agent handoff equivalent to the committed tree that CI will
inspect and prevents a newly created file from escaping validation merely
because it has not been staged yet.

## Enforced rules

The enforced rules include:

1. Go test files must not call `time.Sleep` outside a `testing/synctest`
   bubble. Tests should synchronize on the state they need, run in a bubble,
   or use `require.Eventually` / `require.Never` with a bounded deadline. A
   call is exempt only when it is lexically inside the function literal passed
   directly to `synctest.Test`, where it advances the bubble's fake clock. A
   helper function called from a bubble is still flagged, because the checker
   cannot prove that the helper runs inside a bubble. A nested function literal
   is exempt only when it is invoked in place (directly or through `go` or
   `defer`) or registered with `Cleanup` on the bubble's own `t`, whose
   cleanups run before the bubble ends. A literal that is assigned, returned,
   or passed to any other function is flagged, because it may run after the
   bubble returns.
2. Production Go files under the deterministic FSM boundary must not call
   `os.Getenv`, `os.LookupEnv`, or `os.Environ`. Node-local configuration may
   gate admission but cannot affect how a committed entry is applied.
3. The nested monitoring-dashboard Go tests must remain reachable from the
   Default CI workflow. The dashboard test recipe regenerates the committed
   dashboards before testing them, and `pre-commit` must continue to invoke
   that recipe.
4. The `Default` GitHub Actions workflow must retain an unconditional
   `Tests-Operator` job that runs the full default-tag `misc/operator` unit
   suite through the pinned Nix toolchain. The command is kept explicit so
   the nested Go module cannot silently fall outside root-module `./...` tests.
5. Every nested `tools/` Go module with tracked or non-ignored Go tests must
   have a `go test ./...` command in the resolved `pre-commit` recipe. The
   `scripts/check-tools-test-reachability` gate enforces this inventory so
   adding a tested generator cannot leave its tests outside validation.
6. In a test binary that opens etcd WALs, a test function that starts a
   subprocess through `exec.Command`, `exec.CommandContext`,
   `os.StartProcess`, `syscall.ForkExec` or `syscall.StartProcess` must not
   call `t.Parallel()` on its own `t`. The forked child holds the WAL segment
   locks until it execs, which fails a concurrent close-then-reopen. Its
   subtests may be parallel. A binary opens WALs when a `TestMain` in its
   directory calls `waltest.UseSmallSegments`, which the
   [testing guide](../contributing/testing.md) requires of every such binary
   in the untagged root-module suite. Only calls lexically inside the test
   function count: a helper that starts a process is not followed.
7. Text files under `docs/` must not introduce ticket keys for the configured
   trackers. Historical allowances are bounded by path, key, and count and
   cannot be used in ATX or Setext Markdown headings in the architecture and
   decision records. Raw HTML is scanned as text; its tags do not count as
   Markdown headings. Changelogs may preserve ticket references for release
   history.
   The full invariant gate and `just doc-issue-keys-check` enforce this rule.
   `just pre-commit` runs the focused recipe before generation and lint.

The FSM boundary is recursive and consists of:

- `internal/infra/state/`
- `internal/infra/plan/`
- `internal/infra/preload/`
- `internal/domain/processing/`

## Why the checker parses source

The Go checks use `go/parser` rather than matching raw text. This ignores
comments and string literals, recognizes explicit and dot-import aliases, and
distinguishes an imported package name from a shadowing local variable. Files
are parsed independently, so build tags do not remove a file from the check.

Since `v3.0.0-rc.1`, `reserved` declarations protect published protobuf numbers
and names from reuse. The checker no longer rejects them. See the
[protobuf maintenance rules](../contributing/protobuf.md#modifying-protocol-definitions).

The dashboard reachability check inspects the tracked nested module, Just
recipe metadata, and the Default workflow. It fails if the module loses its
tracked tests, generation no longer precedes the tests, the nested
`go test ./...` command disappears, or CI stops invoking `pre-commit`.

The tools reachability check uses Git's tracked and non-ignored untracked file
inventory, so ignored scratch tests do not add validation requirements. It
compares tested nested modules with the resolved `pre-commit` plan.

The operator-test reachability check parses the workflow as YAML and requires
the exact argument-free unit-test command. It rejects job or step conditions,
allowed failures, non-Nix execution, and added build tags; integration/envtest
and Chainsaw coverage remain separate suites.

## Extending the gate

Only add rules with an unambiguous syntactic boundary and a low false-positive
rate. Add focused tests under `scripts/check-repo-invariants_test.go` for both
accepted and rejected forms. Semantic rules that require runtime or architectural
judgment remain review concerns rather than repository gates.

Run the focused gate with:

```bash
bash scripts/agent-validation-env --ephemeral nix develop --command bash scripts/check-repo-invariants
```

This focused command is not the full definition of done. Run the baseline and
change-specific checks from [local validation](../contributing/local-validation.md);
PR candidates use `agent-check-pr` with their exact base SHA.

## Model workload test reachability

Root-module `go test ./...` does not cross the nested module boundary at
`tests/antithesis/workload`. The default CI workflow must therefore run that
module's deterministic test suite with the race detector in the dedicated
`Tests-Antithesis-Workload` job. The existing runtime campaign remains in the
separate `Tests-Model` job.

The reachability check parses the workflow YAML and verifies both commands
structurally within their respective jobs; the same command elsewhere in the
workflow does not satisfy the invariant. Both jobs and commands must be
unconditional, neither command can ignore failures, and the runtime campaign
remains required alongside the deterministic suite.
