package githooks

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestGoFormatterHook(t *testing.T) {
	t.Parallel()

	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("formatterFailure=%t", fail), func(t *testing.T) {
			t.Parallel()

			repository, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)
			fixture, err := os.OpenRoot(repository)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, fixture.Close()) })
			bin := t.TempDir()
			record := filepath.Join(repository, "formatter.log")
			writeFixture := func(name string, data []byte) {
				t.Helper()
				require.NoError(t, fixture.MkdirAll(filepath.Dir(name), 0o755))
				require.NoError(t, fixture.WriteFile(name, data, 0o644))
			}
			writeFixture(".pre-commit-config.yaml", localHookConfig(t, "golangci-lint-fmt"))
			for _, name := range []string{"git-hook-tool", "git-hook-format-go"} {
				contents, err := os.ReadFile(filepath.Join("..", name))
				require.NoError(t, err)
				writeFixture(filepath.Join("scripts", name), contents)
			}
			for _, module := range []string{"", "nested module", "nested module/child"} {
				writeFixture(filepath.Join(module, "go.mod"), []byte("module fixture\n\ngo 1.27.0\n"))
			}
			for _, name := range []string{"root file.go", "untouched.go", "nested module/deep/file.go", "nested module/child/other.go"} {
				writeFixture(name, []byte("package fixture\n"))
			}
			shell, err := exec.LookPath("bash")
			require.NoError(t, err)
			formatter := fmt.Sprintf(`#!%s
set -eu
printf 'module=%%s\n' "$(pwd -P)" >> "$FORMAT_LOG"
printf 'arg=%%s\n' "$@" >> "$FORMAT_LOG"
if [ "$FORMAT_FAIL" = true ]; then exit 17; fi
`, shell)
			require.NoError(t, os.WriteFile(filepath.Join(bin, "golangci-lint"), []byte(formatter), 0o755)) // #nosec G703 -- This formatter exists only in the temporary fixture.
			environment := testenv.Environment(
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"LEDGER_GIT_HOOKS_IN_NIX=1",
				"PRE_COMMIT_HOME="+t.TempDir(),
				"SKIP=",
				"FORMAT_LOG="+record,
				fmt.Sprintf("FORMAT_FAIL=%t", fail),
			)
			run := func(name string, args ...string) (string, error) {
				t.Helper()
				command := exec.CommandContext(t.Context(), name, args...)
				command.Dir = repository
				command.Env = environment
				output, err := command.CombinedOutput()

				return string(output), err
			}
			output, err := run("git", "init", "-q")
			require.NoError(t, err, "%s", output)
			output, err = run("pre-commit", "run", "golangci-lint-fmt", "--files",
				"root file.go", "nested module/deep/file.go", "nested module/child/other.go")
			if fail {
				require.Error(t, err, "%s", output)
				require.Contains(t, output, "exit code: 17")

				return
			}
			require.NoError(t, err, "%s", output)
			contents, err := os.ReadFile(record)
			require.NoError(t, err)
			want := strings.Join([]string{
				"module=" + repository, "arg=fmt", "arg=./root file.go",
				"module=" + filepath.Join(repository, "nested module"), "arg=fmt", "arg=./deep/file.go",
				"module=" + filepath.Join(repository, "nested module/child"), "arg=fmt", "arg=./other.go", "",
			}, "\n")
			require.Equal(t, want, string(contents))
		})
	}
}
