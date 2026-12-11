package githooks

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestInstalledGitHooks(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	repository := filepath.Join(root, "primary")
	release := filepath.Join(root, "release")
	bin := filepath.Join(root, "bin")
	for _, dir := range []string{repository, bin} {
		require.NoError(t, os.Mkdir(dir, 0o755))
	}
	fixture, err := os.OpenRoot(repository)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fixture.Close()) })
	environment := testenv.Environment(
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"LEDGER_GIT_HOOKS_IN_NIX=1",
		"LEDGER_AI_CACHE_ROOT="+filepath.Join(root, "managed-cache"),
		"GOCACHE="+filepath.Join(root, "unmanaged-build-cache"),
		"GOMODCACHE="+filepath.Join(root, "unmanaged-module-cache"),
		"PRE_COMMIT_HOME="+filepath.Join(root, "pre-commit-cache"),
		"PRE_COMMIT_ALLOW_NO_CONFIG=",
		"SKIP=",
	)
	run := func(name string, args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), name, args...)
		cmd.Dir = repository
		cmd.Env = environment
		output, err := cmd.CombinedOutput()

		return string(output), err
	}
	mustRun := func(name string, args ...string) string {
		t.Helper()
		output, err := run(name, args...)
		require.NoError(t, err, "%s", output)

		return output
	}
	writeFixture := func(path string, data []byte) {
		t.Helper()
		require.NoError(t, fixture.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, fixture.WriteFile(path, data, 0o644))
	}
	assertFixture := func(path string, want []byte) {
		t.Helper()
		data, err := fixture.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want, data)
	}
	mustRun("git", "init", "-q")
	mustRun("git", "config", "user.name", "Git Hook Test")
	mustRun("git", "config", "user.email", "git-hook@example.invalid")
	mustRun("git", "commit", "--allow-empty", "-qm", "base without config")
	mustRun("git", "worktree", "add", "--detach", release)
	writeFixture(".pre-commit-config.yaml", localHookConfig(t))
	for _, name := range []string{"install-git-hooks", "git-hook-tool", "git-hook-generate", "agent-validation-env", "agent-cache-contract"} {
		contents, err := os.ReadFile(filepath.Join("..", name))
		require.NoError(t, err)
		writeFixture(filepath.Join("scripts", name), contents)
	}
	require.NoError(t, os.WriteFile(filepath.Join(bin, "just"), []byte(`#!/bin/sh
set -eu
build_cache=$(go env GOCACHE)
case "$build_cache" in
    "$LEDGER_AI_CACHE_ROOT"/go-build-generations/generations/gen-*/cache) ;;
    *) printf 'Expected managed GOCACHE, got %s\n' "$build_cache" >&2; exit 1 ;;
esac
test "$(go env GOMODCACHE)" = "$LEDGER_AI_CACHE_ROOT/go-mod"
case "$1" in
    lint-proto) ;;
    generate-proto)
        test "$2" = generate-public-client
        rm -f internal/proto/fixture/*.pb.go
        mkdir -p internal/proto/fixture pkg/client/v3/proto pkg/proto/v3/ledgerpb
        printf 'package fixture\n' > internal/proto/fixture/new.pb.go
        printf 'syntax = "proto3";\n' > pkg/client/v3/proto/new.proto
        printf 'package ledgerpb\n' > pkg/proto/v3/ledgerpb/new.pb.go
        ;;
    test-dashboards)
        module=misc/devenv/monitoring-dashboards
        rm -f "$module"/config/dashboards/ledger-metrics*.json
        if [ -f "$module/jsonnet/main.jsonnet" ]; then
            mkdir -p "$module/config/dashboards"
            printf '{}\n' > "$module/config/dashboards/ledger-metrics-new.json"
        fi
        ;;
    *) exit 2 ;;
esac
`), 0o755)) // #nosec G703 -- This executable exists only in the temporary fixture.
	mustRun("git", "add", ".")
	mustRun("git", "commit", "-qm", "add hook config")
	mustRun("bash", "scripts/install-git-hooks")

	const proto = "misc/proto/fixture.proto"
	const generated = "internal/proto/fixture/new.pb.go"
	const publicSchema = "pkg/client/v3/proto/new.proto"
	const publicType = "pkg/proto/v3/ledgerpb/new.pb.go"
	const protoWork = "internal/proto/fixture/unfinished.pb.go"
	protoWorkContents := []byte("package fixture\n// Unstaged work.\n")
	writeFixture(protoWork, protoWorkContents)
	writeFixture(proto, []byte("syntax = \"proto3\";\n"))
	mustRun("git", "add", proto)
	output, err := run("git", "commit", "-m", "generate proto")
	assertFixture(protoWork, protoWorkContents)
	require.Error(t, err, "%s", output)
	require.Contains(t, output, "Refusing to overwrite untracked generated files before generate-proto")
	require.Contains(t, output, protoWork)
	_, err = fixture.Stat(generated)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, fixture.Remove(protoWork))

	writeFixture(publicSchema, []byte("// Unstaged public schema.\n"))
	output, err = run("git", "commit", "-m", "generate proto")
	require.Error(t, err, "%s", output)
	require.Contains(t, output, "Refusing to overwrite untracked generated files before generate-proto")
	require.Contains(t, output, publicSchema)
	assertFixture(publicSchema, []byte("// Unstaged public schema.\n"))
	require.NoError(t, fixture.Remove(publicSchema))

	output, err = run("git", "commit", "-m", "generate proto")
	require.Error(t, err, "%s", output)
	require.Contains(t, output, "Protobuf generation left untracked files")
	require.Contains(t, output, generated)
	require.Contains(t, output, publicSchema)
	require.Contains(t, output, publicType)
	mustRun("git", "add", generated, publicSchema, publicType)

	writeFixture(publicSchema, []byte("// Stale staged schema.\n"))
	mustRun("git", "add", publicSchema)
	output, err = run("git", "commit", "-m", "generate proto")
	require.Error(t, err, "%s", output)
	require.Contains(t, output, "files were modified by this hook")
	assertFixture(publicSchema, []byte("syntax = \"proto3\";\n"))
	mustRun("git", "add", publicSchema)
	mustRun("git", "commit", "-m", "generate proto")
	require.Equal(t, "package fixture\n", mustRun("git", "show", "HEAD:"+generated))

	output = mustRun("git", "-C", release, "commit", "--allow-empty", "-m", "release commit")
	require.Contains(t, output, "config file not found. Skipping `pre-commit`.")

	const jsonnet = "misc/devenv/monitoring-dashboards/jsonnet/"
	writeFixture(jsonnet+".gitignore", []byte("vendor/\n"))
	writeFixture(jsonnet+"jsonnetfile.lock.json", []byte("{}\n"))
	require.Contains(t, mustRun("pre-commit", "run", "test-dashboards", "--files", jsonnet+".gitignore"), "Skipped")
	require.Contains(t, mustRun("pre-commit", "run", "test-dashboards", "--files", jsonnet+"jsonnetfile.lock.json"), "Passed")

	const dashboardWork = "misc/devenv/monitoring-dashboards/config/dashboards/ledger-metrics-unfinished.json"
	dashboardWorkContents := []byte("{\"title\":\"Unstaged work\"}\n")
	writeFixture(dashboardWork, dashboardWorkContents)
	mustRun("git", "add", jsonnet+"jsonnetfile.lock.json")
	output, err = run("git", "commit", "-m", "generate dashboards")
	assertFixture(dashboardWork, dashboardWorkContents)
	require.Error(t, err, "%s", output)
	require.Contains(t, output, "Refusing to overwrite untracked generated files before test-dashboards")
	require.Contains(t, output, dashboardWork)
	require.NoError(t, fixture.Remove(dashboardWork))

	const newDashboard = "misc/devenv/monitoring-dashboards/config/dashboards/ledger-metrics-new.json"
	writeFixture(jsonnet+"main.jsonnet", []byte("{}\n"))
	mustRun("git", "add", jsonnet+"main.jsonnet")
	output, err = run("git", "commit", "-m", "generate dashboards")
	require.Error(t, err, "%s", output)
	require.Contains(t, output, "Dashboard generation left untracked files")
	require.Contains(t, output, newDashboard)
	mustRun("git", "add", newDashboard)
	mustRun("git", "commit", "-m", "generate dashboards")
	require.Equal(t, "{}\n", mustRun("git", "show", "HEAD:"+newDashboard))
}

// Keep the real entries and path filters for the Go-backed local hooks without
// installing remote repositories or running unrelated checks in this fixture.
func localHookConfig(t *testing.T) []byte {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join("..", "..", ".pre-commit-config.yaml"))
	require.NoError(t, err)
	type hookRepo struct {
		Repo  string           `yaml:"repo"`
		Hooks []map[string]any `yaml:"hooks"`
	}
	var config struct {
		HookTypes []string   `yaml:"default_install_hook_types"`
		Repos     []hookRepo `yaml:"repos"`
	}
	require.NoError(t, yaml.Unmarshal(contents, &config))
	config.Repos = slices.DeleteFunc(config.Repos, func(r hookRepo) bool { return r.Repo != "local" })
	require.Len(t, config.Repos, 1)
	config.Repos[0].Hooks = slices.DeleteFunc(config.Repos[0].Hooks, func(hook map[string]any) bool {
		return hook["id"] != "lint-proto" && hook["id"] != "generate-proto" && hook["id"] != "test-dashboards"
	})
	require.Len(t, config.Repos[0].Hooks, 3)
	data, err := yaml.Marshal(config)
	require.NoError(t, err)

	return data
}
