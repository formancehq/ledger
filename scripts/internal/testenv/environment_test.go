package testenv

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnvironmentDropsCurrentAndFutureOuterIdentity(t *testing.T) {
	outerVariables := []string{
		"EXPECTED_PR_NUMBER",
		"EXPECTED_WORKTREE",
		"EXPECTED_HEAD",
		"EXPECTED_FUTURE_BINDING",
		"AI_REVIEW_HEAD",
		"AI_REVIEW_FUTURE_IDENTITY",
		"VALIDATION_RUN_DIR",
		"VALIDATION_RUN_ID",
		"VALIDATION_RUN_FUTURE_IDENTITY",
	}
	for _, name := range outerVariables {
		t.Setenv(name, "inherited-parent-value")
	}

	environment := environmentMap(Environment())
	for _, name := range outerVariables {
		if _, found := environment[name]; found {
			t.Errorf("%s escaped into the synthetic environment", name)
		}
	}
}

func TestEnvironmentOnlyRestoresExplicitSyntheticIdentity(t *testing.T) {
	t.Setenv("EXPECTED_HEAD", "outer-head")

	environment := environmentMap(Environment(
		"EXPECTED_HEAD=synthetic-head",
	))
	if got := environment["EXPECTED_HEAD"]; got != "synthetic-head" {
		t.Errorf("EXPECTED_HEAD = %q, want synthetic-head", got)
	}
}

func TestEnvironmentIgnoresDeveloperGitConfiguration(t *testing.T) {
	// Only tag signing is configured, so the commit succeeds either way and
	// the tag step alone identifies a leaked global configuration.
	signingConfig := filepath.Join(t.TempDir(), "gitconfig")
	require.NoError(t, os.WriteFile(signingConfig, []byte("[tag]\n\tgpgsign = true\n"), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", signingConfig)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "")

	// Without isolation, the inherited tag.gpgsign turns this lightweight tag
	// into a signed one and git fails with "no tag message?".
	repository := t.TempDir()
	for _, arguments := range [][]string{
		{"init", "--quiet"},
		{"-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "--quiet", "--allow-empty", "-m", "base"},
		{"tag", "v0.0.0"},
	} {
		command := Command(t, "git", arguments...)
		command.Dir = repository
		output, err := command.CombinedOutput()
		require.NoError(t, err, "git %s:\n%s", strings.Join(arguments, " "), output)
	}

	environment := environmentMap(Environment())
	require.Equal(t, os.DevNull, environment["GIT_CONFIG_GLOBAL"])
	require.Equal(t, "1", environment["GIT_CONFIG_NOSYSTEM"])
}

func TestEnvironmentLetsFixturesRestoreGitConfiguration(t *testing.T) {
	fixtureConfig := filepath.Join(t.TempDir(), "gitconfig")

	environment := environmentMap(Environment("GIT_CONFIG_GLOBAL=" + fixtureConfig))
	require.Equal(t, fixtureConfig, environment["GIT_CONFIG_GLOBAL"])
}

func environmentMap(environment []string) map[string]string {
	values := make(map[string]string, len(environment))
	for _, item := range environment {
		name, value, found := strings.Cut(item, "=")
		if found {
			values[name] = value
		}
	}

	return values
}
