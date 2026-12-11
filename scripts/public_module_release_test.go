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

	const version = "v3.0.0-rc.7"
	const protoRef = "refs/tags/pkg/proto/" + version
	const clientRef = "refs/tags/pkg/client/" + version
	workflowSource, err := os.ReadFile("../.github/workflows/publish-public-modules.yml")
	require.NoError(t, err)
	var workflow workflowReachability
	require.NoError(t, yaml.Unmarshal(workflowSource, &workflow))
	steps := workflow.Jobs["publish"].Steps
	require.NotEmpty(t, steps)
	publishScript := steps[len(steps)-1].Run
	require.NotEmpty(t, publishScript)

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
	git("commit", "--allow-empty", "-m", "root release")
	git("tag", version)

	moduleDir := filepath.Join(repo, "pkg", "client", "v3")
	require.NoError(t, os.MkdirAll(moduleDir, 0o750))
	module := "module github.com/formancehq/ledger/pkg/client/v3\n\nrequire (\n github.com/formancehq/ledger/pkg/proto/v3 " + version + "\n)\n"
	require.NoError(t, os.WriteFile(filepath.Join(moduleDir, "go.mod"), []byte(module), 0o600))
	git("add", "pkg/client/v3/go.mod")
	git("commit", "-m", "select published proto")
	commit := git("rev-parse", "HEAD")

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
	const base = "release/public-modules-base-" + version
	output, err := publish("main")
	require.Error(t, err)
	require.Contains(t, output, "Unexpected publication base")
	require.Empty(t, git("ls-remote", "--tags", "origin"))

	output, err = publish(base)
	require.Error(t, err)
	require.Contains(t, output, "fixture: reject client tag")
	require.Equal(t, commit+"\t"+protoRef, git("ls-remote", "origin", protoRef))
	require.Empty(t, git("ls-remote", "origin", clientRef))

	require.NoError(t, os.Remove(hook))
	output, err = publish(base)
	require.NoError(t, err, "%s", output)
	require.Equal(t, commit+"\t"+protoRef, git("ls-remote", "origin", protoRef))
	require.Equal(t, commit+"\t"+clientRef, git("ls-remote", "origin", clientRef))
}
