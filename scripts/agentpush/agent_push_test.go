package agentpush

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestAgentPushRequiresPassingCleanValidation(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	remote := filepath.Join(dir, "remote.git")
	require.NoError(t, os.Mkdir(repo, 0o755))
	run(t, dir, nil, "git", "init", "--bare", remote)
	run(t, repo, nil, "git", "init", "-b", "chore/ci-local-format-parity")
	run(t, repo, nil, "git", "config", "user.name", "Agent Push Test")
	run(t, repo, nil, "git", "config", "user.email", "agent-push@example.com")
	run(t, repo, nil, "git", "remote", "add", "origin", remote)
	require.NoError(t, os.Mkdir(filepath.Join(repo, "scripts"), 0o755))
	pushScript, err := os.ReadFile(filepath.Join("..", "agent-push"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "scripts", "agent-push"), pushScript, 0o755)) // #nosec G703 -- The test copies the script to a fixed path in its temporary repository.
	require.NoError(t, os.WriteFile(filepath.Join(repo, "scripts", "agent-check-pr"), []byte(`#!/usr/bin/env bash
set -euo pipefail
case "${VALIDATOR_MODE:-pass}" in
    fail) exit 17 ;;
    dirty) printf 'normalized\n' >> tracked.txt ;;
    retarget) printf '%s\n' other-base > "$PR_BASE_REF_FILE" ;;
esac
`), 0o755))
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	ghScript := `#!/usr/bin/env bash
set -euo pipefail
if [[ ${1:-} == repo && ${2:-} == view ]]; then
    [[ $3 == "$EXPECTED_REMOTE_URL" ]]
    printf '%s\n' test/origin
elif [[ ${1:-} == pr && ${2:-} == list && $* == *'headRepository'* ]]; then
    printf '%s\t%s\t%s\t%s\n' "${GH_PR_REPO:-test/origin}" chore/ci-local-format-parity "$(cat "$PR_BASE_REF_FILE")" "$EXPECTED_PR_BASE"
else
    exit 1
fi
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "gh"), []byte(ghScript), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "tracked.txt"), []byte("initial\n"), 0o644))
	run(t, repo, nil, "git", "add", ".")
	run(t, repo, nil, "git", "commit", "-m", "initial")
	run(t, repo, nil, "git", "push", "origin", "HEAD:refs/heads/chore/ci-local-format-parity")
	initialRemote := run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "tracked.txt"), []byte("candidate\n"), 0o644))
	run(t, repo, nil, "git", "add", "tracked.txt")
	run(t, repo, nil, "git", "commit", "-m", "candidate")
	base := run(t, repo, nil, "git", "rev-parse", "HEAD^")
	baseRefFile := filepath.Join(dir, "pr-base-ref")
	require.NoError(t, os.WriteFile(baseRefFile, []byte("main\n"), 0o644))
	baseEnv := []string{"AI_REVIEW_BASE_SHA=" + base, "EXPECTED_PR_BASE=" + base, "EXPECTED_REMOTE_URL=" + remote, "PR_BASE_REF_FILE=" + baseRefFile, "PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH")}
	otherRemote := filepath.Join(dir, "other.git")
	run(t, dir, nil, "git", "init", "--bare", otherRemote)
	run(t, repo, nil, "git", "remote", "add", "other", otherRemote)
	run(t, repo, nil, "git", "push", "other", base+":refs/heads/chore/ci-local-format-parity")
	run(t, repo, nil, "git", "remote", "set-url", "--push", "origin", remote)
	run(t, repo, nil, "git", "remote", "set-url", "--push", "--add", "origin", otherRemote)
	output, err := runResult(repo, baseEnv, "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	require.Error(t, err)
	require.Contains(t, output, "multiple push URLs")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	require.Equal(t, base, run(t, otherRemote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	run(t, repo, nil, "git", "remote", "set-url", "--push", "--delete", "origin", otherRemote)
	output, err = runResult(repo, append(baseEnv, "GH_PR_REPO=test/other", "AI_REVIEW_BASE_REF=main"), "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	require.Error(t, err)
	require.Contains(t, output, "exists without an open PR")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	require.Equal(t, base, run(t, otherRemote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	output, err = runResult(repo, baseEnv, "bash", "scripts/agent-push", "origin", "chore/another-branch")
	require.Error(t, err)
	require.Contains(t, output, "does not match push target")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))

	output, err = runResult(repo, append(baseEnv, "AI_REVIEW_BASE_SHA="), "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	require.Error(t, err)
	require.Contains(t, output, "AI_REVIEW_BASE_SHA")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	output, err = runResult(repo, append(baseEnv, "AI_REVIEW_BASE_SHA="+run(t, repo, nil, "git", "rev-parse", "HEAD")), "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	require.Error(t, err)
	require.Contains(t, output, "does not match PR base")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))

	_, err = runResult(repo, append(baseEnv, "VALIDATOR_MODE=fail"), "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	var validationError *exec.ExitError
	require.ErrorAs(t, err, &validationError)
	require.Equal(t, 17, validationError.ExitCode())
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))

	output, err = runResult(repo, append(baseEnv, "VALIDATOR_MODE=dirty"), "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	require.Error(t, err)
	require.Contains(t, output, "validation changed the worktree")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	run(t, repo, nil, "git", "restore", "tracked.txt")
	output, err = runResult(repo, append(baseEnv, "VALIDATOR_MODE=retarget"), "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	require.Error(t, err)
	require.Contains(t, output, "PR base changed during validation")
	require.Equal(t, initialRemote, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
	require.NoError(t, os.WriteFile(baseRefFile, []byte("main\n"), 0o644))

	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	pushArgsLog := filepath.Join(dir, "push-args")
	gitShim := "#!/usr/bin/env bash\nset -euo pipefail\nif [[ ${1:-} == push ]]; then printf '%s' \"$3\" > \"$PUSH_ARGS_LOG\"; fi\nPATH=\"${PATH#\"$SHIM_BIN:\"}\" exec \"$REAL_GIT\" \"$@\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"), []byte(gitShim), 0o755))
	validatedHead := run(t, repo, nil, "git", "rev-parse", "HEAD")
	pushEnv := []string{
		"AI_REVIEW_BASE_SHA=" + base,
		"VALIDATOR_MODE=pass",
		"REAL_GIT=" + realGit,
		"PUSH_ARGS_LOG=" + pushArgsLog,
		"SHIM_BIN=" + bin,
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"EXPECTED_PR_BASE=" + base,
		"EXPECTED_REMOTE_URL=" + remote,
		"PR_BASE_REF_FILE=" + baseRefFile,
	}
	run(t, repo, pushEnv, "bash", "scripts/agent-push", "origin", "chore/ci-local-format-parity")
	refspec, err := os.ReadFile(pushArgsLog)
	require.NoError(t, err)
	require.Equal(t, validatedHead+":refs/heads/chore/ci-local-format-parity", string(refspec))
	require.Equal(t, validatedHead, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/ci-local-format-parity"))
}

func TestAgentPushFirstPublish(t *testing.T) {
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	remote := filepath.Join(dir, "remote.git")
	require.NoError(t, os.Mkdir(repo, 0o755))
	run(t, dir, nil, "git", "init", "--bare", remote)
	run(t, repo, nil, "git", "init", "-b", "main")
	run(t, repo, nil, "git", "config", "user.name", "Agent Push Test")
	run(t, repo, nil, "git", "config", "user.email", "agent-push@example.com")
	run(t, repo, nil, "git", "remote", "add", "origin", remote)
	require.NoError(t, os.Mkdir(filepath.Join(repo, "scripts"), 0o755))
	pushScript, err := os.ReadFile(filepath.Join("..", "agent-push"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "scripts", "agent-push"), pushScript, 0o755)) // #nosec G703 -- The test copies the script to a fixed path in its temporary repository.
	require.NoError(t, os.WriteFile(filepath.Join(repo, "scripts", "agent-check-pr"), []byte(`#!/usr/bin/env bash
set -euo pipefail
case "${VALIDATOR_MODE:-pass}" in
    pass) ;;
    race) git push "$RACE_REMOTE" "$RACE_BASE:refs/heads/chore/new-branch" ;;
    base-change) git push "$RACE_REMOTE" HEAD:refs/heads/main ;;
    *) exit 17 ;;
esac
`), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "tracked.txt"), []byte("base\n"), 0o644))
	run(t, repo, nil, "git", "add", ".")
	run(t, repo, nil, "git", "commit", "-m", "base")
	run(t, repo, nil, "git", "push", "origin", "HEAD:refs/heads/main")
	base := run(t, repo, nil, "git", "rev-parse", "HEAD")
	run(t, repo, nil, "git", "switch", "-c", "chore/new-branch")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "tracked.txt"), []byte("candidate\n"), 0o644))
	run(t, repo, nil, "git", "add", "tracked.txt")
	run(t, repo, nil, "git", "commit", "-m", "candidate")
	candidate := run(t, repo, nil, "git", "rev-parse", "HEAD")

	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	ghScript := `#!/usr/bin/env bash
set -euo pipefail
if [[ ${1:-} == repo && ${2:-} == view ]]; then
    [[ $3 == "$EXPECTED_REMOTE_URL" ]]
    printf '%s\n' test/origin
elif [[ ${1:-} == pr && ${2:-} == list && $* == *'headRepository'* ]]; then
    [[ ${GH_FAIL:-0} == 0 ]]
else
    exit 1
fi
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "gh"), []byte(ghScript), 0o755))
	baseEnv := []string{"AI_REVIEW_BASE_SHA=" + base, "AI_REVIEW_BASE_REF=main", "EXPECTED_REMOTE_URL=" + remote, "PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH")}
	push := func(env []string) (string, error) {
		return runResult(repo, env, "bash", "scripts/agent-push", "origin", "chore/new-branch")
	}
	remoteBranchExists := func() bool {
		_, err := runResult(remote, nil, "git", "rev-parse", "--verify", "refs/heads/chore/new-branch")

		return err == nil
	}
	pushRemote := filepath.Join(dir, "push.git")
	run(t, dir, nil, "git", "init", "--bare", pushRemote)
	run(t, repo, nil, "git", "push", pushRemote, candidate+":refs/heads/main")
	run(t, repo, nil, "git", "remote", "set-url", "--push", "origin", pushRemote)
	output, err := push(append(baseEnv, "EXPECTED_REMOTE_URL="+pushRemote))
	require.Error(t, err)
	require.Contains(t, output, "does not match remote base branch")
	require.False(t, remoteBranchExists())
	_, err = runResult(pushRemote, nil, "git", "rev-parse", "--verify", "refs/heads/chore/new-branch")
	require.Error(t, err)
	require.Equal(t, candidate, run(t, pushRemote, nil, "git", "rev-parse", "refs/heads/main"))
	run(t, repo, nil, "git", "remote", "set-url", "--push", "origin", remote)

	output, err = push(append(baseEnv, "AI_REVIEW_BASE_REF="))
	require.Error(t, err)
	require.Contains(t, output, "AI_REVIEW_BASE_REF must name")
	require.False(t, remoteBranchExists())

	output, err = push(append(baseEnv, "AI_REVIEW_BASE_SHA="+candidate))
	require.Error(t, err)
	require.Contains(t, output, "does not match remote base branch")
	require.False(t, remoteBranchExists())

	output, err = push(append(baseEnv, "GH_FAIL=1"))
	require.Error(t, err)
	require.Contains(t, output, "unable to list PRs")
	require.False(t, remoteBranchExists())

	_, err = push(append(baseEnv, "VALIDATOR_MODE=fail"))
	require.Error(t, err)
	require.False(t, remoteBranchExists())
	_, err = push(append(baseEnv, "VALIDATOR_MODE=race", "RACE_REMOTE="+remote, "RACE_BASE="+base))
	require.Error(t, err)
	require.Equal(t, base, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/new-branch"))
	run(t, repo, nil, "git", "push", "origin", ":refs/heads/chore/new-branch")
	output, err = push(append(baseEnv, "VALIDATOR_MODE=base-change", "RACE_REMOTE="+remote))
	require.Error(t, err)
	require.Contains(t, output, "remote base branch main changed during validation")
	require.False(t, remoteBranchExists())
	run(t, repo, nil, "git", "push", "--force", "origin", base+":refs/heads/main")

	run(t, repo, baseEnv, "bash", "scripts/agent-push", "origin", "chore/new-branch")
	require.Equal(t, candidate, run(t, remote, nil, "git", "rev-parse", "refs/heads/chore/new-branch"))

	output, err = push(baseEnv)
	require.Error(t, err)
	require.Contains(t, output, "exists without an open PR")
}

func TestCurrentNixShellMatchesRejectsFlakeNixDrift(t *testing.T) {
	t.Parallel()

	contract, err := filepath.Abs(filepath.Join("..", "agent-cache-contract"))
	require.NoError(t, err)
	repo := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(repo, "flake.lock"), []byte("lock-v1\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "flake.nix"), []byte("nix-v1\n"), 0o644))

	check := func(lockEnv, nixEnv string) error {
		t.Helper()
		_, err := runResult(repo, []string{
			"CONTRACT=" + contract,
			"REPO=" + repo,
			"LEDGER_NIX_DEV_SHELL_LOCK_SHA=" + lockEnv,
			"LEDGER_NIX_DEV_SHELL_NIX_SHA=" + nixEnv,
		}, "bash", "-c", `set -euo pipefail; source "$CONTRACT"; current_nix_shell_matches_lock "$REPO"`)

		return err
	}

	sha := func(file string) string {
		t.Helper()

		return strings.Fields(run(t, repo, nil, "bash", "-c", `set -euo pipefail; source "$1"; sha256_files "$2"`, "_", contract, filepath.Join(repo, file)))[0]
	}

	lockSHA := sha("flake.lock")
	nixSHA := sha("flake.nix")

	// Matching flake.nix + flake.lock in a Nix shell succeeds.
	require.NoError(t, check(lockSHA, nixSHA))

	// Editing flake.nix without touching flake.lock must invalidate the loaded shell.
	require.NoError(t, os.WriteFile(filepath.Join(repo, "flake.nix"), []byte("nix-v2\n"), 0o644))
	require.Error(t, check(lockSHA, nixSHA))

	// Matching the updated flake.nix succeeds again.
	require.NoError(t, check(lockSHA, sha("flake.nix")))
}

func run(t *testing.T, dir string, env []string, name string, args ...string) string {
	t.Helper()
	output, err := runResult(dir, env, name, args...)
	require.NoError(t, err, output)

	return strings.TrimSpace(output)
}

func runResult(dir string, env []string, name string, args ...string) (string, error) {
	command := exec.Command(name, args...)
	command.Dir = dir
	command.Env = testenv.Environment(env...)
	output, err := command.CombinedOutput()

	return string(output), err
}
