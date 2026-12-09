package dashboardgen

import (
	"os"
	"os/exec"
	"path/filepath"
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
		cmd.Env = testenv.Environment("PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"))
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
