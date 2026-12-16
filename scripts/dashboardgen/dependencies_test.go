package dashboardgen

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestGenerateDashboardsRefreshesWarmDependencies(t *testing.T) {
	t.Parallel()

	justfile, err := filepath.Abs(filepath.Join("..", "..", "justfile"))
	require.NoError(t, err)
	root := t.TempDir()
	module := filepath.Join(root, "misc", "devenv", "monitoring-dashboards")
	jsonnet := filepath.Join(module, "jsonnet")
	output := filepath.Join(module, "config", "dashboards")
	bin := filepath.Join(root, "bin")
	for _, dir := range []string{jsonnet, output, bin} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	manifest := filepath.Join(jsonnet, "jsonnetfile.json")
	lock := filepath.Join(jsonnet, "jsonnetfile.lock.json")
	require.NoError(t, os.WriteFile(manifest, []byte("manifest-v1\n"), 0o644))
	require.NoError(t, os.WriteFile(lock, []byte("lock-v1\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "main.jsonnet"), []byte(`{
  'ledger-metrics-test.json': import 'fixture/value.libsonnet',
}`), 0o644))
	// Give Jsonnet a distinct import for each install, without fetching a Git repository.
	require.NoError(t, os.WriteFile(filepath.Join(bin, "jb"), []byte(`#!/bin/sh
set -eu
test "$1" = install
manifest=$(cat jsonnetfile.json)
lock=$(cat jsonnetfile.lock.json)
printf '%s %s\n' "$manifest" "$lock" >> install.log
mkdir -p vendor/fixture
printf '{ "manifest": "%s", "lock": "%s" }\n' "$manifest" "$lock" > vendor/fixture/value.libsonnet
`), 0o755)) // #nosec G703 -- The executable is a fixed fixture in a test-owned directory.

	generate := func(wantJSON string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "just", "--no-dotenv", "--justfile", justfile, "--working-directory", root, "generate-dashboards")
		cmd.Env = testenv.Environment(
			"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
			"LEDGER_AI_CACHE_ROOT=",
		)
		log, err := cmd.CombinedOutput()
		require.NoError(t, err, string(log))
		data, err := os.ReadFile(filepath.Join(output, "ledger-metrics-test.json"))
		require.NoError(t, err)
		require.JSONEq(t, wantJSON, string(data))
	}
	generate(`{"manifest":"manifest-v1","lock":"lock-v1"}`)
	generate(`{"manifest":"manifest-v1","lock":"lock-v1"}`)
	require.NoError(t, os.WriteFile(lock, []byte("lock-v2\n"), 0o644))
	generate(`{"manifest":"manifest-v1","lock":"lock-v2"}`)
	require.NoError(t, os.WriteFile(manifest, []byte("manifest-v2\n"), 0o644))
	generate(`{"manifest":"manifest-v2","lock":"lock-v2"}`)
	installs, err := os.ReadFile(filepath.Join(jsonnet, "install.log"))
	require.NoError(t, err)
	require.Equal(t, "manifest-v1 lock-v1\nmanifest-v1 lock-v2\nmanifest-v2 lock-v2\n", string(installs))
}

func TestGenerateDashboardsReusesSharedVendorCacheAcrossWorktrees(t *testing.T) {
	t.Parallel()

	justfile, err := filepath.Abs(filepath.Join("..", "..", "justfile"))
	require.NoError(t, err)
	root := t.TempDir()
	cacheRoot := filepath.Join(root, "shared-cache")
	bin := filepath.Join(root, "bin")
	installLog := filepath.Join(root, "install.log")
	require.NoError(t, os.MkdirAll(cacheRoot, 0o755))
	require.NoError(t, os.MkdirAll(bin, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "jb"), []byte(`#!/bin/sh
set -eu
test "$1" = install
printf 'install\n' >> "$INSTALL_LOG"
mkdir -p vendor/fixture
printf '{ "cached": true }\n' > vendor/fixture/value.libsonnet
`), 0o755)) // #nosec G703 -- Fixed fixture binary in test-owned temp directory.

	setupWorktree := func(name string) string {
		wt := filepath.Join(root, name)
		jsonnet := filepath.Join(wt, "misc", "devenv", "monitoring-dashboards", "jsonnet")
		output := filepath.Join(wt, "misc", "devenv", "monitoring-dashboards", "config", "dashboards")
		require.NoError(t, os.MkdirAll(jsonnet, 0o755))
		require.NoError(t, os.MkdirAll(output, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "jsonnetfile.json"), []byte("manifest-v1\n"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "jsonnetfile.lock.json"), []byte("lock-v1\n"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "main.jsonnet"), []byte(`{
  'ledger-metrics-test.json': import 'fixture/value.libsonnet',
}`), 0o644))

		return wt
	}

	runGenerate := func(wt string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "just", "--no-dotenv", "--justfile", justfile, "--working-directory", wt, "generate-dashboards")
		cmd.Env = testenv.Environment(
			"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
			"LEDGER_AI_CACHE_ROOT="+cacheRoot,
			"INSTALL_LOG="+installLog,
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		data, err := os.ReadFile(filepath.Join(wt, "misc", "devenv", "monitoring-dashboards", "config", "dashboards", "ledger-metrics-test.json"))
		require.NoError(t, err)
		require.JSONEq(t, `{"cached":true}`, string(data))
	}

	wtA := setupWorktree("wt-a")
	wtB := setupWorktree("wt-b")
	runGenerate(wtA)
	runGenerate(wtB)

	installs, err := os.ReadFile(installLog)
	require.NoError(t, err)
	require.Equal(t, "install\n", string(installs), "second worktree must restore vendor from shared cache without invoking jb install")
}

func TestGenerateDashboardsSkipsCacheWhenLockfileDrifts(t *testing.T) {
	t.Parallel()

	justfile, err := filepath.Abs(filepath.Join("..", "..", "justfile"))
	require.NoError(t, err)
	root := t.TempDir()
	cacheRoot := filepath.Join(root, "shared-cache")
	bin := filepath.Join(root, "bin")
	installLog := filepath.Join(root, "install.log")
	require.NoError(t, os.MkdirAll(cacheRoot, 0o755))
	require.NoError(t, os.MkdirAll(bin, 0o755))
	// Simulate jb install updating a stale jsonnetfile.lock.json.
	require.NoError(t, os.WriteFile(filepath.Join(bin, "jb"), []byte(`#!/bin/sh
set -eu
test "$1" = install
printf 'install\n' >> "$INSTALL_LOG"
printf 'lock-updated\n' > jsonnetfile.lock.json
mkdir -p vendor/fixture
printf '{ "updated": true }\n' > vendor/fixture/value.libsonnet
`), 0o755)) // #nosec G703 -- Fixed fixture binary in test-owned temp directory.

	setupWorktree := func(name string) string {
		wt := filepath.Join(root, name)
		jsonnet := filepath.Join(wt, "misc", "devenv", "monitoring-dashboards", "jsonnet")
		output := filepath.Join(wt, "misc", "devenv", "monitoring-dashboards", "config", "dashboards")
		require.NoError(t, os.MkdirAll(jsonnet, 0o755))
		require.NoError(t, os.MkdirAll(output, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "jsonnetfile.json"), []byte("manifest-v1\n"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "jsonnetfile.lock.json"), []byte("lock-stale\n"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(jsonnet, "main.jsonnet"), []byte(`{
  'ledger-metrics-test.json': import 'fixture/value.libsonnet',
}`), 0o644))

		return wt
	}

	runGenerate := func(wt string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "just", "--no-dotenv", "--justfile", justfile, "--working-directory", wt, "generate-dashboards")
		cmd.Env = testenv.Environment(
			"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
			"LEDGER_AI_CACHE_ROOT="+cacheRoot,
			"INSTALL_LOG="+installLog,
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		lockData, err := os.ReadFile(filepath.Join(wt, "misc", "devenv", "monitoring-dashboards", "jsonnet", "jsonnetfile.lock.json"))
		require.NoError(t, err)
		require.Equal(t, "lock-updated\n", string(lockData))
	}

	runGenerate(setupWorktree("wt-a"))
	runGenerate(setupWorktree("wt-b"))

	installs, err := os.ReadFile(installLog)
	require.NoError(t, err)
	require.Equal(t, 2, strings.Count(string(installs), "install\n"), "second worktree with stale lockfile must still run jb install so lockfile drift surfaces")
}
