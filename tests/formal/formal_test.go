//go:build formal

package formal_test

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const verifierTimeout = 3 * time.Minute

// formalSem bounds concurrent JVM+Z3 processes across BOTH Gobra and TLC so
// parallel subtests stay fast without exhausting memory on laptops or CI.
var formalSem = make(chan struct{}, min(max(runtime.GOMAXPROCS(0)/2, 2), 4))

type tlaNegative struct {
	name            string
	cfgReplacements [][2]string
	expectedFailure string
}

type tlaCase struct {
	name      string
	dir       string
	module    string
	cfgFile   string
	negatives []tlaNegative
}

type gobraMutation struct {
	name            string
	targetFunc      string
	oldText         string
	newText         string
	expectedPattern string
}

func repoRoot(t *testing.T) string {
	t.Helper()

	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)

	return root
}

func requireTool(t *testing.T, name string) string {
	t.Helper()

	path, err := exec.LookPath(name)
	require.NoError(t, err, "%s not found in PATH; run via `just test-formal` or `nix develop .#formal`", name)

	return path
}

func writeTempFile(t *testing.T, workDir, name string, data []byte) string {
	t.Helper()

	root, err := os.OpenRoot(workDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()

	require.NoError(t, root.WriteFile(name, data, 0o600))

	return filepath.Join(workDir, name)
}

func copyToTempDir(t *testing.T, src, workDir, name string) string {
	t.Helper()

	data, err := os.ReadFile(src) //nolint:gosec // Test helper reads repository-owned formal spec files.
	require.NoError(t, err)

	return writeTempFile(t, workDir, name, data)
}

// mutateFuncBody isolates the executable Go body so its contract stays intact.
func mutateFuncBody(t *testing.T, relPath, content string, mut gobraMutation) string {
	t.Helper()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, relPath, content, parser.ParseComments)
	require.NoError(t, err, "parsing %s for AST mutation", relPath)

	var targetBody *ast.BlockStmt
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Name.Name == mut.targetFunc {
			targetBody = fn.Body

			break
		}
	}
	require.NotNil(t, targetBody, "function %q not found in %s", mut.targetFunc, relPath)

	start := fset.Position(targetBody.Lbrace).Offset
	end := fset.Position(targetBody.Rbrace).Offset + 1
	require.True(t, start >= 0 && end <= len(content) && start < end, "invalid body bounds for %s in %s", mut.targetFunc, relPath)

	body := content[start:end]
	require.Equal(t, 1, strings.Count(body, mut.oldText),
		"mutation %q must match exactly once inside %s body in %s", mut.name, mut.targetFunc, relPath)

	mutatedBody := strings.Replace(body, mut.oldText, mut.newText, 1)
	mutated := content[:start] + mutatedBody + content[end:]

	// Verify annotations outside the function body are byte-identical.
	require.Equal(t, content[:start], mutated[:start])
	require.Equal(t, content[end:], mutated[start+len(mutatedBody):])

	return mutated
}

func runTLC(t *testing.T, tlcPath, workDir string, args ...string) (string, int) {
	t.Helper()

	formalSem <- struct{}{}
	defer func() { <-formalSem }()

	ctx, cancel := context.WithTimeout(t.Context(), verifierTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, tlcPath, args...) //nolint:gosec // Tool path comes from exec.LookPath("tlc").
	cmd.Dir = workDir
	// Isolate java.io.tmpdir per TLC process: TLC extracts standard modules
	// (Naturals.tla, Sequences.tla) into java.io.tmpdir and deletes them on
	// exit, which races under parallel subtests when sharing /tmp.
	cmd.Env = append(os.Environ(), "JAVA_TOOL_OPTIONS=-Djava.io.tmpdir="+workDir)
	out, err := cmd.CombinedOutput()

	require.NoError(t, ctx.Err(), "tlc timed out after %s:\n%s", verifierTimeout, string(out))

	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		require.ErrorAs(t, err, &exitErr, "unexpected error launching tlc: %v\n%s", err, string(out))
		exitCode = exitErr.ExitCode()
	}

	return string(out), exitCode
}

func runGobra(t *testing.T, gobraPath, workDir string, inputFiles []string) (string, int) {
	t.Helper()

	formalSem <- struct{}{}
	defer func() { <-formalSem }()

	gobraDir := filepath.Join(workDir, ".gobra")
	require.NoError(t, os.MkdirAll(gobraDir, 0o700))

	args := make([]string, 0, 4+len(inputFiles))
	args = append(args, "--overflow", "--gobraDirectory", gobraDir, "-i")
	args = append(args, inputFiles...)

	ctx, cancel := context.WithTimeout(t.Context(), verifierTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, gobraPath, args...) //nolint:gosec // Tool path comes from exec.LookPath("gobra").
	cmd.Dir = workDir
	cmd.Env = append(os.Environ(), "JAVA_TOOL_OPTIONS=-Djava.io.tmpdir="+workDir)
	out, err := cmd.CombinedOutput()

	require.NoError(t, ctx.Err(), "gobra timed out after %s:\n%s", verifierTimeout, string(out))

	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		require.ErrorAs(t, err, &exitErr, "unexpected error launching gobra: %v\n%s", err, string(out))
		exitCode = exitErr.ExitCode()
	}

	return string(out), exitCode
}

// TestTLA exhaustively model-checks all TLA+ design specifications and verifies
// each negative control detects its injected fault.
func TestTLA(t *testing.T) {
	t.Parallel()

	tlcPath := requireTool(t, "tlc")
	root := repoRoot(t)

	cases := []tlaCase{
		{
			name:    "Idempotency",
			dir:     filepath.Join("tests", "formal", "idempotency"),
			module:  "Idempotency",
			cfgFile: "Idempotency.cfg",
			negatives: []tlaNegative{
				{
					name: "AllowStale",
					cfgReplacements: [][2]string{
						{"AllowStale = FALSE", "AllowStale = TRUE"},
						{"CorrectDecision CurrentOutcome EvictedNeverResurrected", "CorrectDecision"},
					},
					expectedFailure: "Invariant CorrectDecision is violated",
				},
				{
					name: "FaultUseHLCForPreload",
					cfgReplacements: [][2]string{
						{"FaultUseHLCForPreload = FALSE", "FaultUseHLCForPreload = TRUE"},
						{"CorrectDecision CurrentOutcome EvictedNeverResurrected", "EvictedNeverResurrected"},
					},
					expectedFailure: "Invariant EvictedNeverResurrected is violated",
				},
			},
		},
		{
			name:    "FsmCacheRecovery",
			dir:     filepath.Join("tests", "formal", "fsm"),
			module:  "FsmCacheRecovery",
			cfgFile: "FsmCacheRecovery.cfg",
			negatives: []tlaNegative{
				{
					name: "FaultSkipMirror",
					cfgReplacements: [][2]string{
						{"FaultSkipMirror = FALSE", "FaultSkipMirror = TRUE"},
					},
					expectedFailure: "Invariant CacheConsistency is violated",
				},
				{
					name: "FaultIgnoreCache",
					cfgReplacements: [][2]string{
						{"FaultIgnoreCache = FALSE", "FaultIgnoreCache = TRUE"},
					},
					expectedFailure: "Invariant PebbleMatchesOracle is violated",
				},
			},
		},
		{
			name:    "FsmAtomicity",
			dir:     filepath.Join("tests", "formal", "fsm"),
			module:  "FsmAtomicity",
			cfgFile: "FsmAtomicity.cfg",
			negatives: []tlaNegative{
				{
					name: "FaultLeakSkipped",
					cfgReplacements: [][2]string{
						{"FaultLeakSkipped = FALSE", "FaultLeakSkipped = TRUE"},
					},
					expectedFailure: "Invariant CommittedMatchesOracle is violated",
				},
				{
					name: "FaultSkipValidOrder",
					cfgReplacements: [][2]string{
						{"FaultSkipValidOrder = FALSE", "FaultSkipValidOrder = TRUE"},
					},
					expectedFailure: "Invariant CommittedMatchesOracle is violated",
				},
				{
					name: "FaultReplayAudits",
					cfgReplacements: [][2]string{
						{"FaultReplayAudits = FALSE", "FaultReplayAudits = TRUE"},
					},
					expectedFailure: "Invariant AuditCountMatchesOracle is violated",
				},
				{
					name: "FaultConflictClearsIdem",
					cfgReplacements: [][2]string{
						{"FaultConflictClearsIdem = FALSE", "FaultConflictClearsIdem = TRUE"},
					},
					expectedFailure: "Invariant IdempotencyNeverOverwritten is violated",
				},
				{
					name: "FaultConflictOverwritesPayload",
					cfgReplacements: [][2]string{
						{"FaultConflictOverwritesPayload = FALSE", "FaultConflictOverwritesPayload = TRUE"},
					},
					expectedFailure: "Invariant IdempotencyNeverOverwritten is violated",
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			srcDir := filepath.Join(root, tc.dir)
			srcTLA := filepath.Join(srcDir, tc.module+".tla")
			srcCFG := filepath.Join(srcDir, tc.cfgFile)

			t.Run("Positive", func(t *testing.T) {
				t.Parallel()

				workDir := t.TempDir()
				copyToTempDir(t, srcTLA, workDir, tc.module+".tla")
				copyToTempDir(t, srcCFG, workDir, tc.cfgFile)

				out, code := runTLC(t, tlcPath, workDir, "-workers", "1", tc.module)
				require.Equal(t, 0, code, "TLC positive check failed:\n%s", out)
				require.Contains(t, out, "Model checking completed. No error has been found.", "unexpected TLC output:\n%s", out)
			})

			for _, neg := range tc.negatives {
				t.Run("Negative/"+neg.name, func(t *testing.T) {
					t.Parallel()

					workDir := t.TempDir()
					copyToTempDir(t, srcTLA, workDir, tc.module+".tla")

					cfgBytes, err := os.ReadFile(srcCFG) //nolint:gosec // Repository-owned TLA+ config file.
					require.NoError(t, err)

					mutated := string(cfgBytes)
					for _, rep := range neg.cfgReplacements {
						require.Equal(t, 1, strings.Count(mutated, rep[0]), "replacement %q must match once in %s", rep[0], srcCFG)
						mutated = strings.Replace(mutated, rep[0], rep[1], 1)
					}

					faultCFG := writeTempFile(t, workDir, "Fault.cfg", []byte(mutated))
					out, code := runTLC(t, tlcPath, workDir, "-workers", "1", "-config", faultCFG, tc.module)
					require.Equal(t, 12, code, "TLC negative control %s must report invariant violation (exit 12):\n%s", neg.name, out)
					require.Contains(t, out, neg.expectedFailure, "expected TLC failure message missing:\n%s", out)
				})
			}
		})
	}
}

func TestGobra(t *testing.T) {
	t.Parallel()

	gobraPath := requireTool(t, "gobra")
	root := repoRoot(t)

	versionDir := t.TempDir()
	versionCmd := exec.CommandContext(t.Context(), gobraPath, "--version") //nolint:gosec // Tool path from exec.LookPath.
	versionCmd.Dir = versionDir
	versionCmd.Env = append(os.Environ(), "JAVA_TOOL_OPTIONS=-Djava.io.tmpdir="+versionDir)
	verOut, verErr := versionCmd.CombinedOutput()
	require.NoError(t, verErr, "gobra --version failed:\n%s", string(verOut))
	t.Logf("Gobra toolchain:\n%s", strings.TrimSpace(string(verOut)))

	t.Run("Idempotency", func(t *testing.T) {
		rules := filepath.Join(root, "internal/infra/state/idempotency_rules.go")
		lemmas := filepath.Join(root, "tests/formal/gobra/lemmas.gobra")
		t.Run("Positive", func(t *testing.T) {
			t.Parallel()

			out, code := runGobra(t, gobraPath, t.TempDir(), []string{rules, lemmas})
			require.Equal(t, 0, code, "Gobra verification failed:\n%s", out)
			require.Contains(t, out, "Gobra found 0 errors.")
		})

		data, err := os.ReadFile(rules) //nolint:gosec // Repository-owned Go source.
		require.NoError(t, err)
		for _, mut := range []gobraMutation{
			{
				name:            "missing_overflow_guard",
				targetFunc:      "IdempotencyExpiresAt",
				oldText:         "if createdAt > maxIdempotencyUint64-ttlMicros {",
				newText:         "if false {",
				expectedPattern: "Expression may cause integer overflow.",
			},
			{
				name:            "off_by_one_expiry",
				targetFunc:      "IdempotencyExpired",
				oldText:         "return expiresAt != 0 && nowMicros >= expiresAt",
				newText:         "return expiresAt != 0 && nowMicros > expiresAt",
				expectedPattern: "Postcondition might not hold.",
			},
		} {
			t.Run("Negative/"+mut.name, func(t *testing.T) {
				t.Parallel()

				dir := t.TempDir()
				changed := mutateFuncBody(t, rules, string(data), mut)
				input := writeTempFile(t, dir, filepath.Base(rules), []byte(changed))
				out, code := runGobra(t, gobraPath, dir, []string{input, lemmas})
				require.NotEqual(t, 0, code, "Gobra accepted %s:\n%s", mut.name, out)
				require.Contains(t, out, mut.expectedPattern)
				require.Contains(t, out, filepath.Base(rules))
			})
		}
	})
}
