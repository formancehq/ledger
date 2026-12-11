package githooks

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestProtoGenerationHookRejectsUntrackedOutput(t *testing.T) {
	t.Parallel()

	hook, err := filepath.Abs(filepath.Join("..", "git-hook-generate"))
	require.NoError(t, err)
	repository := t.TempDir()
	bin := t.TempDir()
	environment := testenv.Environment(
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"PROTO_HOOK="+hook,
	)
	git := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repository
		cmd.Env = environment
		output, err := cmd.CombinedOutput()

		return string(output), err
	}
	mustGit := func(args ...string) string {
		t.Helper()
		output, err := git(args...)
		require.NoError(t, err, "%s", output)

		return output
	}
	mustGit("init", "-q")
	mustGit("config", "user.name", "Git Hook Test")
	mustGit("config", "user.email", "git-hook@example.invalid")
	mustGit("commit", "--allow-empty", "-qm", "base")
	head := mustGit("rev-parse", "HEAD")
	require.NoError(t, os.WriteFile(filepath.Join(repository, ".git", "hooks", "pre-commit"), []byte("#!/bin/sh\nexec bash \"$PROTO_HOOK\" generate-proto\n"), 0o755)) // #nosec G703 -- This hook exists only in the temporary fixture.
	const generated = "internal/proto/fixture/new.pb.go"
	const sdkGenerated = "pkg/client/v3/grpc/new.pb.go"
	const sharedGenerated = "pkg/proto/v3/ledgerpb/new.pb.go"
	require.NoError(t, os.WriteFile(filepath.Join(bin, "just"), []byte(`#!/bin/sh
set -eu
test "$1" = generate-proto
test "$2" = generate-public-client
mkdir -p internal/proto/fixture pkg/client/v3/grpc pkg/proto/v3/ledgerpb
printf 'package fixture\n' > internal/proto/fixture/new.pb.go
printf 'package grpc\n' > pkg/client/v3/grpc/new.pb.go
printf 'package ledgerpb\n' > pkg/proto/v3/ledgerpb/new.pb.go
`), 0o755)) // #nosec G703 -- This generator exists only in the temporary fixture.
	require.NoError(t, os.WriteFile(filepath.Join(repository, "test.proto"), []byte("syntax = \"proto3\";\n"), 0o644))
	mustGit("add", "test.proto")
	output, err := git("commit", "-m", "generate proto")
	require.Error(t, err)
	require.Contains(t, output, "Protobuf generation left untracked files")
	require.Contains(t, output, generated)
	require.Contains(t, output, sdkGenerated)
	require.Contains(t, output, sharedGenerated)
	require.Equal(t, head, mustGit("rev-parse", "HEAD"))
	require.Contains(t, mustGit("ls-files", "--others"), generated)

	mustGit("add", generated, sdkGenerated, sharedGenerated)
	mustGit("commit", "-m", "generate proto")
	require.Equal(t, "package fixture", strings.TrimSpace(mustGit("show", "HEAD:"+generated)))
}
