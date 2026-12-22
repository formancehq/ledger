package agentcheckpr

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestSelectorEnvironmentDropsParentReviewBinding(t *testing.T) {
	validationRunDirectory := t.TempDir()
	t.Setenv("VALIDATION_RUN_DIR", validationRunDirectory)

	binding := map[string]string{
		"EXPECTED_PR_NUMBER": "1852",
		"EXPECTED_WORKTREE":  "/parent/candidate",
		"EXPECTED_HEAD":      "deadbeef",
	}
	for name, value := range binding {
		t.Setenv(name, value)
	}

	environment := map[string]string{}
	for _, value := range testenv.Environment() {
		name, contents, _ := strings.Cut(value, "=")
		environment[name] = contents
	}

	for name := range binding {
		_, present := environment[name]
		require.False(t, present, "%s must not escape into the synthetic repository", name)
	}
}

func TestSelectsLocalValidationGatesFromCompleteDiff(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name           string
		basePaths      []string
		paths          []string
		deletedPath    string
		renames        [][2]string
		leaveUntracked bool
		expected       []string
	}{
		{
			name:     "documentation only",
			paths:    []string{"docs/example.md"},
			expected: []string{"agent-check"},
		},
		{
			name:     "public client edit uses its own module",
			paths:    []string{"pkg/client/v3/grpc/protocol.go"},
			expected: []string{"pre-commit", "agent-check", "test-public-modules"},
		},
		{
			name:     "public protobuf test uses its own module",
			paths:    []string{"pkg/proto/v3/ledgerpb/metadata_number_test.go"},
			expected: []string{"pre-commit", "agent-check", "test-public-modules"},
		},
		{
			name:     "public protocol generator edit regenerates and tests both modules",
			paths:    []string{"scripts/generate-client-protocol.py"},
			expected: []string{"pre-commit", "agent-check", "test-public-modules"},
		},
		{
			name:     "public protobuf plugin edit tests the tooling and both modules",
			paths:    []string{"tools/protoc-gen-ledger-json/main.go"},
			expected: []string{"pre-commit", "agent-check", "test-tooling", "test-public-modules"},
		},
		{
			name:     "dashboard source only",
			paths:    []string{"misc/devenv/monitoring-dashboards/jsonnet/main.jsonnet"},
			expected: []string{"test-dashboards", "agent-check"},
		},
		{
			name:     "dashboard Jsonnet dependency lock",
			paths:    []string{"misc/devenv/monitoring-dashboards/jsonnet/jsonnetfile.lock.json"},
			expected: []string{"test-dashboards", "agent-check"},
		},
		{
			name:     "dashboard module metadata keeps general tooling validation",
			paths:    []string{"misc/devenv/monitoring-dashboards/jsonnet/.gitignore"},
			expected: []string{"pre-commit", "agent-check", "test-tooling"},
		},
		{
			name:        "deleted dashboard source still requires dashboard validation",
			basePaths:   []string{"misc/devenv/monitoring-dashboards/jsonnet/sections/old.libsonnet"},
			deletedPath: "misc/devenv/monitoring-dashboards/jsonnet/sections/old.libsonnet",
			expected:    []string{"test-dashboards", "agent-check"},
		},
		{
			name:     "dashboard asset only",
			paths:    []string{"misc/devenv/monitoring-dashboards/config/dashboards/ledger-metrics-otel.json"},
			expected: []string{"test-dashboards", "agent-check"},
		},
		{
			name:     "dashboards and Go normalization compose without full pre-commit",
			paths:    []string{"misc/devenv/monitoring-dashboards/jsonnet/main.jsonnet", "internal/infra/cache/cache_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "test-dashboards", "tidy-root", "lint-root", "agent-check", "test-race:./internal/infra/cache"},
		},
		{
			name:     "unknown path still requires full validation",
			paths:    []string{"misc/unclassified.yml"},
			expected: []string{"agent-check-full"},
		},
		{
			name:           "untracked path with a newline",
			paths:          []string{"docs/example\nnotes.md"},
			leaveUntracked: true,
			expected:       []string{"agent-check"},
		},
		{
			name:           "uncommitted HTTP contract",
			paths:          []string{"openapi.yml", "internal/adapter/http/example.go"},
			leaveUntracked: true,
			expected:       []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/adapter/http", "test-schemathesis"},
		},
		{
			name:     "HTTP Go code still requires Schemathesis",
			paths:    []string{"internal/adapter/http/example.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/adapter/http", "test-schemathesis"},
		},
		{
			name:     "HTTP unit test skips Schemathesis",
			paths:    []string{"internal/adapter/http/example_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/adapter/http"},
		},
		{
			name:     "business E2E test runs business suite only",
			paths:    []string{"tests/e2e/business/accounts_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-e2e:./tests/e2e/business/..."},
		},
		{
			name:     "cluster E2E test runs cluster suite only",
			paths:    []string{"tests/e2e/cluster/raft_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-e2e-cluster-local"},
		},
		{
			name:     "testserver change runs full E2E suite",
			paths:    []string{"pkg/testserver/server.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-e2e-local"},
		},
		{
			name:     "E2E helper keeps both light suites through the local runner",
			paths:    []string{"tests/e2e/testutil/server.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-e2e-local"},
		},
		{
			name:     "production and scenario behavior",
			paths:    []string{"internal/domain/example.go", "tests/scenarios/example_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race-rdeps:./internal/domain", "test-scenarios"},
		},
		{
			name:     "shared domain test edit stays package-scoped",
			paths:    []string{"internal/domain/example_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/domain"},
		},
		{
			name:        "deleted test file stays package-scoped",
			basePaths:   []string{"internal/infra/cache/keep.go", "internal/infra/cache/old_test.go"},
			deletedPath: "internal/infra/cache/old_test.go",
			expected:    []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/infra/cache"},
		},
		{
			name:     "FSM and cluster persistence",
			paths:    []string{"internal/infra/state/example.go", "internal/storage/dal/example.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/infra/state", "test-race:./internal/storage/dal"},
		},
		{
			name:     "restore protocol",
			paths:    []string{"misc/proto/restore.proto"},
			expected: []string{"agent-check-full", "protocol-revision", "proto-lint"},
		},
		{
			name: "buf plugin",
			// Regression: tools/* are separate modules, so their Go files must
			// not be race-tested as root-module packages.
			paths:    []string{"tools/buf-plugin-ledger/main.go"},
			expected: []string{"pre-commit", "agent-check", "test-tooling", "proto-lint"},
		},
		{
			name:     "Raft protocol change requires capability contract",
			paths:    []string{"misc/proto/common.proto"},
			expected: []string{"agent-check-full", "protocol-revision", "proto-lint", "capability-contract"},
		},
		{
			name:     "FSM behavior change uses reverse deps and capability contract",
			paths:    []string{"internal/domain/processing/processor.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race-rdeps:./internal/domain/processing", "capability-contract"},
		},
		{
			name:     "admission behavior keeps root normalization and capability contract",
			paths:    []string{"internal/application/admission/example.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/application/admission", "capability-contract"},
		},
		{
			name:     "protocol revision only",
			paths:    []string{"pkg/grpcprotocol/protocol.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race-rdeps:./pkg/grpcprotocol", "protocol-revision"},
		},
		{
			name:     "Dockerfile and upgrade scripts stay on baseline",
			paths:    []string{"Dockerfile", "tests/upgrade/run.sh"},
			expected: []string{"agent-check"},
		},
		{
			name:     "pre-commit config tests githooks without full root suite",
			paths:    []string{".pre-commit-config.yaml"},
			expected: []string{"agent-check", "test-tooling:./githooks"},
		},
		{
			name:     "single script change scopes scripts tests",
			paths:    []string{"scripts/agent-push"},
			expected: []string{"test-go-test-results", "test-e2e-cluster-runner", "tidy-scripts", "lint-scripts", "agent-check", "test-tooling:./agentpush"},
		},
		{
			name:     "agent-check-pr change also runs agentvalidationenv tests",
			paths:    []string{"scripts/agent-check-pr"},
			expected: []string{"test-go-test-results", "test-e2e-cluster-runner", "tidy-scripts", "lint-scripts", "agent-check", "test-tooling:./agentcheckpr", "test-tooling:./agentvalidationenv"},
		},
		{
			name:     "perf module uses dedicated tidy and test gate",
			paths:    []string{"tests/perf/bench_test.go"},
			expected: []string{"tidy-perf", "agent-check", "test-perf"},
		},
		{
			// Regression for a classify_path branch that ended with a bare
			// `return` right after `[[ ... ]] && needs_e2e=true`: a
			// dependency-only path (not under misc/proto or internal/proto)
			// makes that conditional's left side false, so the bare return
			// propagated exit status 1 and set -e silently aborted the whole
			// script. go.mod exercises exactly that false branch.
			name:     "dependency-only toolchain change",
			paths:    []string{"go.mod"},
			expected: []string{"agent-check-full"},
		},
		{
			name:     "operator module",
			paths:    []string{"misc/operator/internal/example.go"},
			expected: []string{"operator-generate", "tidy-operator", "lint-operator", "agent-check", "test-operator"},
		},
		{
			name:     "operator mandatory stop list",
			paths:    []string{"misc/operator/internal/controller/required_upgrade.go"},
			expected: []string{"operator-generate", "tidy-operator", "lint-operator", "agent-check", "test-operator", "protocol-revision"},
		},
		{
			// Top-level Antithesis files are harness configuration, not a Go
			// package. Selecting their directory for go test fails with "no Go
			// files" before the actual workload validation can run.
			name:     "antithesis harness documentation",
			paths:    []string{"tests/antithesis/README.md"},
			expected: []string{"agent-check"},
		},
		{
			name:     "antithesis oracle test",
			paths:    []string{"tests/oracle/model_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-antithesis-unit"},
		},
		{
			name:     "antithesis launch workflow fixture",
			paths:    []string{".github/workflows/antithesis.yml"},
			expected: []string{"agent-check", "test-tooling", "test-antithesis-unit"},
		},
		{
			name:     "antithesis restore orchestrator fixture",
			paths:    []string{"tests/antithesis/workload/restore-orchestrator.sh"},
			expected: []string{"tidy-workload", "lint-workload", "agent-check", "test-antithesis-unit"},
		},
		{
			name:      "production file renamed outside gated paths",
			basePaths: []string{"internal/domain/example.go"},
			renames: [][2]string{
				{"internal/domain/example.go", "docs/example.md"},
			},
			expected: []string{"agent-check-full"},
		},
		{
			name:     "focused test only",
			paths:    []string{"internal/infra/cache/cache_test.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/infra/cache"},
		},
		{
			name:     "two files in one package",
			paths:    []string{"internal/infra/cache/a.go", "internal/infra/cache/b.go"},
			expected: []string{"fuzz-inventory-check", "generate", "tidy-root", "lint-root", "agent-check", "test-race:./internal/infra/cache"},
		},
		{
			name:     "AGENTS.md stays on baseline",
			paths:    []string{"AGENTS.md"},
			expected: []string{"agent-check"},
		},
		{
			name:     "AI tooling",
			paths:    []string{"scripts/agent-validation-env"},
			expected: []string{"test-go-test-results", "test-e2e-cluster-runner", "tidy-scripts", "lint-scripts", "agent-check", "test-tooling"},
		},
		{
			name:     "AI tooling and product Go",
			paths:    []string{"scripts/agent-validation-env", "internal/infra/cache/cache.go"},
			expected: []string{"test-go-test-results", "test-e2e-cluster-runner", "fuzz-inventory-check", "generate", "tidy-root", "lint-root", "tidy-scripts", "lint-scripts", "agent-check", "test-tooling", "test-race:./internal/infra/cache"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			repository := t.TempDir()
			runGit(t, repository, "init")
			require.NoError(t, os.WriteFile(filepath.Join(repository, "base.txt"), []byte("base\n"), 0o644))
			for _, path := range testCase.basePaths {
				writeTestFile(t, repository, path)
			}
			runGit(t, repository, "add", ".")
			runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-m", "base")
			baseSHA := runGitOutput(t, repository, "rev-parse", "HEAD")

			for _, path := range testCase.paths {
				writeTestFile(t, repository, path)
			}
			if testCase.deletedPath != "" {
				runGit(t, repository, "rm", "--", testCase.deletedPath)
			}
			for _, rename := range testCase.renames {
				destination := filepath.Join(repository, filepath.FromSlash(rename[1]))
				require.NoError(t, os.MkdirAll(filepath.Dir(destination), 0o755))
				runGit(t, repository, "mv", "--", rename[0], rename[1])
			}
			if !testCase.leaveUntracked {
				runGit(t, repository, "add", ".")
				runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-m", "changes")
			}

			for _, interpreter := range selectorInterpreters(t) {
				stdout, _ := runSelectorListWith(t, interpreter, repository, testenv.Environment("AI_REVIEW_BASE_SHA="+baseSHA))
				require.Equal(t, testCase.expected, strings.Fields(stdout), "interpreter %s", interpreter)
			}
		})
	}
}

// legacyBashCandidates are system shells that may predate bash 4.4. macOS
// ships bash 3.2 as /bin/bash, and `bash scripts/agent-check-pr` resolves to it
// outside the Nix shell: gate selection runs before the Nix re-exec, so it
// must work there too.
var legacyBashCandidates = []string{"/bin/bash"}

// selectorInterpreters returns the PATH bash plus any available bash older than
// 4.4. Before 4.4, expanding an empty array under set -u is an unbound-variable
// error, and BASH_COMPAT does not reproduce that on newer shells, so the
// regression is only observable with a real legacy interpreter.
func selectorInterpreters(t *testing.T) []string {
	t.Helper()

	interpreters := []string{"bash"}
	for _, candidate := range legacyBashCandidates {
		output, err := exec.Command(candidate, "-c", `echo "${BASH_VERSINFO[0]} ${BASH_VERSINFO[1]}"`).Output()
		if err != nil {
			continue
		}

		var major, minor int
		if _, err := fmt.Sscanf(string(output), "%d %d", &major, &minor); err != nil {
			continue
		}
		if major < 4 || (major == 4 && minor < 4) {
			interpreters = append(interpreters, candidate)
		}
	}

	return interpreters
}

func TestSelectorListKeepsDiagnosticsOutOfStructuredStdout(t *testing.T) {
	t.Parallel()

	repository := t.TempDir()
	runGit(t, repository, "init")
	require.NoError(t, os.WriteFile(filepath.Join(repository, "base.txt"), []byte("base\n"), 0o644))
	runGit(t, repository, "add", ".")
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-m", "base")
	baseSHA := runGitOutput(t, repository, "rev-parse", "HEAD")
	writeTestFile(t, repository, "misc/operator/internal/example.go")
	runGit(t, repository, "add", ".")
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-m", "changes")

	stdout, stderr := runSelectorList(t, repository, testenv.Environment("AI_REVIEW_BASE_SHA="+baseSHA))
	require.Equal(t, "operator-generate\ntidy-operator\nlint-operator\nagent-check\ntest-operator\n", stdout, "stdout must contain structured gates only")
	require.Empty(t, stderr)
}

func TestSelectorRejectsGitPathListingFailures(t *testing.T) {
	t.Parallel()

	repository := t.TempDir()
	runGit(t, repository, "init")
	writeTestFile(t, repository, "internal/infra/cache/cache.go")
	runGit(t, repository, "add", ".")
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-m", "base")
	baseSHA := runGitOutput(t, repository, "rev-parse", "HEAD")
	require.NoError(t, os.WriteFile(filepath.Join(repository, "internal/infra/cache/cache.go"), []byte("modified\n"), 0o644))
	writeTestFile(t, repository, "scripts/untracked-test.sh")

	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	originalPath := os.Getenv("PATH")
	shimDirectory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(shimDirectory, "git"), []byte(`#!/usr/bin/env bash
set -euo pipefail
if [[ "${SELECTOR_GIT_SHIM_ACTIVE:-}" == 1 ]]; then
    echo 'Git launcher re-entered the selector test shim' >&2
    exit 97
fi
# Apple's Git launcher resolves git again through PATH.
PATH="$SELECTOR_ORIGINAL_PATH" SELECTOR_GIT_SHIM_ACTIVE=1 "$SELECTOR_REAL_GIT" "$@"
if [[ "$1" == "$SELECTOR_FAIL_GIT_COMMAND" ]]; then
    printf 'injected git %s failure after output\n' "$1" >&2
    exit "$SELECTOR_GIT_EXIT_STATUS"
fi
`), 0o755))

	for _, testCase := range []struct {
		gitCommand string
		exitStatus int
	}{
		{gitCommand: "diff", exitStatus: 9},
		{gitCommand: "ls-files", exitStatus: 11},
	} {
		t.Run(testCase.gitCommand, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			command := exec.CommandContext(ctx, "bash", selectorPath(t), "--list")
			command.WaitDelay = time.Second
			command.Dir = repository
			command.Env = testenv.Environment(
				"AI_REVIEW_BASE_SHA="+baseSHA,
				"PATH="+shimDirectory+string(os.PathListSeparator)+originalPath,
				"SELECTOR_ORIGINAL_PATH="+originalPath,
				"SELECTOR_REAL_GIT="+realGit,
				"SELECTOR_GIT_SHIM_ACTIVE=",
				"SELECTOR_FAIL_GIT_COMMAND="+testCase.gitCommand,
				fmt.Sprintf("SELECTOR_GIT_EXIT_STATUS=%d", testCase.exitStatus),
			)
			var stderr bytes.Buffer
			command.Stderr = &stderr

			output, err := command.Output()
			require.NoError(t, ctx.Err(), "selector output: %s\n%s", output, stderr.String())
			require.Contains(t, stderr.String(), "injected git "+testCase.gitCommand+" failure after output")
			var exitError *exec.ExitError
			require.ErrorAs(t, err, &exitError, "selector stdout: %s", output)
			require.Equal(t, testCase.exitStatus, exitError.ExitCode())
			require.Empty(t, output, "a partial gate plan must not reach stdout")
			require.Contains(t, stderr.String(), fmt.Sprintf("agent-check-pr: git %s failed (exit %d)", testCase.gitCommand, testCase.exitStatus))
		})
	}
}

func TestPRValidationRejectsCommittedWhitespaceInCleanWorktree(t *testing.T) {
	t.Parallel()

	repository := t.TempDir()
	runGit(t, repository, "init")
	document := "docs/example.md"
	writeTestFile(t, repository, document)
	documentPath := filepath.Join(repository, document)
	require.NoError(t, os.WriteFile(documentPath, []byte("existing whitespace \nanchor\n"), 0o644))
	runGit(t, repository, "add", ".")
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-m", "base")
	baseSHA := runGitOutput(t, repository, "rev-parse", "HEAD")

	script, err := os.ReadFile(selectorPath(t))
	require.NoError(t, err)
	fixtureScripts := t.TempDir()
	selector := filepath.Join(fixtureScripts, "agent-check-pr")
	require.NoError(t, os.WriteFile(selector, script, 0o755)) // #nosec G703 -- The test copies the selector to its temporary directory.
	// Stop at the environment gate to keep the fixture independent of later Go checks.
	require.NoError(t, os.WriteFile(filepath.Join(fixtureScripts, "ai-bugfix-gate"), []byte("echo 'reached environment gate' >&2\nexit 23\n"), 0o644))
	runDirectory := t.TempDir()
	runValidation := func() (string, int) {
		t.Helper()
		command := exec.Command("bash", selector)
		command.Dir = repository
		command.Env = testenv.Environment("AI_REVIEW_BASE_SHA="+baseSHA, "VALIDATION_RUN_DIR="+runDirectory, "LEDGER_AGENT_CHECK_IN_NIX=1")
		output, err := command.CombinedOutput()
		var exitError *exec.ExitError
		require.ErrorAs(t, err, &exitError, "%s", output)

		return string(output), exitError.ExitCode()
	}

	require.NoError(t, os.WriteFile(documentPath, []byte("existing whitespace \nanchor\nnew whitespace \n"), 0o644))
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-am", "introduce whitespace")
	require.Empty(t, runGitOutput(t, repository, "status", "--porcelain"))

	output, exitStatus := runValidation()
	require.Contains(t, output, "docs/example.md:3: trailing whitespace.")
	require.NotContains(t, output, "reached environment gate")
	require.NotEqual(t, 0, exitStatus)

	require.NoError(t, os.WriteFile(documentPath, []byte("existing whitespace \nanchor\nfixed\n"), 0o644))
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "-am", "fix whitespace")
	output, exitStatus = runValidation()
	require.Contains(t, output, "reached environment gate")
	require.NotContains(t, output, "trailing whitespace")
	require.Equal(t, 23, exitStatus)
}

func TestPRValidationRunsSelectedRaceTestWithoutCompgen(t *testing.T) {
	t.Parallel()

	repository := t.TempDir()
	runGit(t, repository, "init")
	runGit(t, repository, "-c", "user.name=Agent Check PR Test", "-c", "user.email=agent-check-pr@example.com", "commit", "--allow-empty", "-m", "base")
	baseSHA := runGitOutput(t, repository, "rev-parse", "HEAD")
	writeTestFile(t, repository, "internal/infra/cache/cache_test.go")

	fixture := t.TempDir()
	script, err := os.ReadFile(selectorPath(t))
	require.NoError(t, err)
	selector := filepath.Join(fixture, "agent-check-pr")
	require.NoError(t, os.WriteFile(selector, script, 0o755)) // #nosec G703 -- The test copies the selector to its temporary directory.
	// Stub the gates outside the test's scope and record the actual Go dispatch.
	for _, name := range []string{"ai-bugfix-gate", "agent-check", "agent-just"} {
		require.NoError(t, os.WriteFile(filepath.Join(fixture, name), []byte("exit 0\n"), 0o644))
	}
	require.NoError(t, os.WriteFile(filepath.Join(fixture, "agent-cache-contract"), []byte("managed_go_cache_valid() { return 0; }\nvalidation_tmpdir_valid() { return 0; }\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(fixture, "go"), []byte("#!/usr/bin/env bash\nprintf 'go %s\\n' \"$*\"\nexit 23\n"), 0o755))
	cacheRoot, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	command := exec.Command("bash", "-c", `
		enable -n compgen 2>/dev/null || true
		if command -v compgen >/dev/null; then exit 24; fi
		selector=$1
		shift
		source "$selector"
	`, "_", selector)
	command.Dir = repository
	command.Env = testenv.Environment(
		"AI_REVIEW_BASE_SHA="+baseSHA,
		"VALIDATION_RUN_DIR="+fixture,
		"LEDGER_AGENT_CHECK_IN_NIX=1",
		"LEDGER_AI_CACHE_ROOT="+cacheRoot,
		"GOMODCACHE="+filepath.Join(cacheRoot, "go-mod"),
		"GOPATH="+filepath.Join(cacheRoot, "go-path"),
		"XDG_CACHE_HOME="+filepath.Join(cacheRoot, "xdg"),
		"GOLANGCI_LINT_CACHE="+filepath.Join(cacheRoot, "golangci-lint"),
		"PATH="+fixture+string(os.PathListSeparator)+os.Getenv("PATH"),
	)
	output, err := command.CombinedOutput()
	require.Contains(t, string(output), "go test -race ./internal/infra/cache -timeout 10m")
	var exitError *exec.ExitError
	require.ErrorAs(t, err, &exitError, "%s", output)
	require.Equal(t, 23, exitError.ExitCode())
	require.NotContains(t, string(output), "agent-check-pr: PASS")
}

func runSelectorList(t *testing.T, repository string, environment []string) (string, string) {
	t.Helper()

	return runSelectorListWith(t, "bash", repository, environment)
}

func runSelectorListWith(t *testing.T, interpreter, repository string, environment []string) (string, string) {
	t.Helper()

	command := exec.Command(interpreter, selectorPath(t), "--list")
	command.Dir = repository
	command.Env = environment
	var stderr bytes.Buffer
	command.Stderr = &stderr

	// --list stdout is a machine-readable protocol; stderr is reserved for
	// diagnostics. Never combine the streams before parsing stdout.
	output, err := command.Output()
	require.NoError(t, err, stderr.String())

	return string(output), stderr.String()
}

func writeTestFile(t *testing.T, repository, path string) {
	t.Helper()

	absolutePath := filepath.Join(repository, filepath.FromSlash(path))
	require.NoError(t, os.MkdirAll(filepath.Dir(absolutePath), 0o755))
	require.NoError(t, os.WriteFile(absolutePath, []byte("change\n"), 0o644))
}

func selectorPath(t *testing.T) string {
	t.Helper()

	path, err := filepath.Abs(filepath.Join("..", "agent-check-pr"))
	require.NoError(t, err)

	return path
}

func runGit(t *testing.T, directory string, arguments ...string) {
	t.Helper()
	_ = runGitOutput(t, directory, arguments...)
}

func runGitOutput(t *testing.T, directory string, arguments ...string) string {
	t.Helper()

	command := testenv.Command(t, "git", arguments...)
	command.Dir = directory
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	require.NoError(t, err, fmt.Sprintf("git %s:\n%s", strings.Join(arguments, " "), stderr.String()))

	return strings.TrimSpace(string(output))
}
