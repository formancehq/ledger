package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestPublicModulePublicationRetriesFailedClientPush(t *testing.T) {
	t.Parallel()

	const version = "v3.0.0"
	const protoRef = "refs/tags/pkg/proto/" + version
	const clientRef = "refs/tags/pkg/client/" + version
	publishScript := finalWorkflowScript(t, "../.github/workflows/publish-public-modules.yml", "publish")
	prepareScript := finalWorkflowScript(t, "../.github/workflows/release.yml", "PreparePublicModules")

	root := t.TempDir()
	remote := filepath.Join(root, "origin.git")
	repo := filepath.Join(root, "work")
	bash, err := exec.LookPath("bash")
	require.NoError(t, err)
	git := func(args ...string) string {
		t.Helper()
		cmd := testenv.Command(t, "git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)

		return strings.TrimSpace(string(output))
	}
	require.NoError(t, os.Mkdir(repo, 0o750))
	git("init")
	git("init", "--bare", remote)
	git("remote", "add", "origin", remote)
	git("config", "user.name", "Publication Test")
	git("config", "user.email", "publication@example.test")
	moduleDir := filepath.Join(repo, "pkg", "client", "v3")
	require.NoError(t, os.MkdirAll(moduleDir, 0o750))
	module := "module github.com/formancehq/ledger/pkg/client/v3\n\nrequire (\n github.com/formancehq/ledger/pkg/proto/v3 " + version + "\n)\n"
	require.NoError(t, os.WriteFile(filepath.Join(moduleDir, "go.mod"), []byte(module), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(moduleDir, "go.sum"), nil, 0o600))
	git("add", "pkg/client/v3")
	git("commit", "-m", "root release with matching dependency")
	git("tag", version)
	tagCommit := git("rev-parse", "HEAD")

	shims := t.TempDir()
	// Both Go commands are no-ops for the already aligned dependency.
	// Stub the Nix dispatcher too, so no remote API or shell is required.
	nixShim := "#!" + bash + "\n" + `case "$4 $5 $6" in
	"go -C pkg/client/v3") exit 0 ;;
	"gh pr list")
		if [[ " $* " == *" --state merged "* && -n "$FIXTURE_MERGED_COMMIT" ]]; then
			printf '%s\n' "$FIXTURE_MERGED_COMMIT"
		fi ;;
	"gh pr create") [[ -z "$FIXTURE_MERGED_COMMIT" ]] ;;
	*) echo "fixture: unexpected command" >&2; exit 1 ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(shims, "nix"), []byte(nixShim), 0o700))
	prepare := func(merged string) string {
		t.Helper()
		cmd := testenv.Command(t, bash, "-c", prepareScript)
		cmd.Dir = repo
		cmd.Env = append(cmd.Env,
			"PATH="+shims+string(os.PathListSeparator)+os.Getenv("PATH"),
			"GITHUB_REF_NAME="+version, "GITHUB_REF=refs/tags/"+version, "GITHUB_REPOSITORY=fixture/ledger",
			"FIXTURE_MERGED_COMMIT="+merged)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)

		return string(output)
	}
	prepare("")
	commit := git("rev-parse", "HEAD")
	require.Equal(t, "pkg/client/v3/go.mod", git("diff", "--name-only", tagCommit, commit))
	require.Contains(t, git("show", commit+":pkg/client/v3/go.mod"), "// Ledger release snapshot: "+version+" "+tagCommit)
	git("switch", "--detach", tagCommit)
	git("branch", "-D", "release/public-modules-"+version)
	const base = "release/public-modules-base-" + version
	baseRef := "refs/heads/" + base
	git("push", "origin", commit+":"+baseRef)
	git("push", "origin", commit+":refs/pull/1/head")
	git("push", "origin", "--delete", base, "release/public-modules-"+version)
	originalRefs := git("ls-remote", "origin")
	require.Contains(t, prepare(commit), "already merged at "+commit)
	require.Equal(t, originalRefs, git("ls-remote", "origin"))
	git("switch", "--detach", commit)

	hook := filepath.Join(remote, "hooks", "pre-receive")
	rejectClient := "#!" + bash + "\n" + `while read -r old new ref; do
	if [[ "$ref" == "` + clientRef + `" ]]; then
		echo "fixture: reject client tag"
		exit 1
	fi
done
`
	require.NoError(t, os.WriteFile(hook, []byte(rejectClient), 0o700))

	publish := func(base string) (string, error) {
		t.Helper()
		cmd := testenv.Command(t, bash, "-c", publishScript)
		cmd.Dir = repo
		cmd.Env = append(cmd.Env,
			"GITHUB_HEAD_REF=release/public-modules-"+version,
			"PUBLICATION_BASE="+base,
			"PUBLICATION_COMMIT="+commit)
		output, err := cmd.CombinedOutput()

		return string(output), err
	}
	output, err := publish("main")
	require.Error(t, err)
	require.Contains(t, output, "Unexpected publication base")
	require.Empty(t, git("ls-remote", "--tags", "origin"))

	output, err = publish(base)
	require.Error(t, err)
	require.Contains(t, output, "fixture: reject client tag")
	require.Equal(t, commit+"\t"+protoRef, git("ls-remote", "origin", protoRef))
	require.Empty(t, git("ls-remote", "origin", clientRef))

	originalRefs = git("ls-remote", "origin")
	require.Contains(t, prepare(""), "already merged at "+commit)
	require.Equal(t, originalRefs, git("ls-remote", "origin"))

	require.NoError(t, os.Remove(hook))
	output, err = publish(base)
	require.NoError(t, err, "%s", output)
	require.Equal(t, commit+"\t"+protoRef, git("ls-remote", "origin", protoRef))
	require.Equal(t, commit+"\t"+clientRef, git("ls-remote", "origin", clientRef))
	originalRefs = git("ls-remote", "origin")
	require.Contains(t, prepare(""), "already published at "+commit)
	require.Equal(t, originalRefs, git("ls-remote", "origin"))
}

func finalWorkflowScript(t *testing.T, path, job string) string {
	t.Helper()

	source, err := os.ReadFile(path) // #nosec G304 -- This test reads workflow files selected by the caller.
	require.NoError(t, err)
	var workflow workflowReachability
	require.NoError(t, yaml.Unmarshal(source, &workflow))
	steps := workflow.Jobs[job].Steps
	require.NotEmpty(t, steps)
	script := steps[len(steps)-1].Run
	require.NotEmpty(t, script)

	return script
}
