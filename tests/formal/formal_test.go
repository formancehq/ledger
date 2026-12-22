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
	"regexp"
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
	targetFile      string
	targetFunc      string // exact Go/Gobra function name whose executable body is mutated
	oldText         string
	newText         string
	expectedPattern string
}

type gobraCase struct {
	name      string
	files     []string // repo-relative paths passed together to Gobra
	mutations []gobraMutation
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

// mutateFuncBody applies mut.oldText -> mut.newText strictly inside the
// executable body of mut.targetFunc. For Go files, it parses the AST with
// go/parser so annotations and doc comments outside the function body are
// guaranteed byte-identical before and after mutation. For `.gobra` files, it
// locates the function body after `func <name>(` and enforces a unique match
// outside specification clauses.
func mutateFuncBody(t *testing.T, relPath, content string, mut gobraMutation) string {
	t.Helper()

	if strings.HasSuffix(relPath, ".go") {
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

	// `.gobra` file: locate `func [receiver] <targetFunc>(` at line start, then opening `{` and matching `}`.
	fnPattern := regexp.MustCompile(`(?m)^func\s+(?:\([^)]*\)\s+)?` + regexp.QuoteMeta(mut.targetFunc) + `\(`)
	loc := fnPattern.FindStringIndex(content)
	require.NotNil(t, loc, "function %q not found in %s", mut.targetFunc, relPath)
	fnIdx := loc[0]

	braceStart := strings.IndexByte(content[fnIdx:], '{')
	require.NotEqual(t, -1, braceStart, "opening brace not found for %q in %s", mut.targetFunc, relPath)
	start := fnIdx + braceStart

	depth := 0
	end := -1
	for i := start; i < len(content); i++ {
		switch content[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				end = i + 1
			}
		}
		if end != -1 {
			break
		}
	}
	require.NotEqual(t, -1, end, "closing brace not found for %q in %s", mut.targetFunc, relPath)

	body := content[start:end]
	require.Equal(t, 1, strings.Count(body, mut.oldText),
		"mutation %q must match exactly once inside %s body in %s", mut.name, mut.targetFunc, relPath)

	mutatedBody := strings.Replace(body, mut.oldText, mut.newText, 1)

	return content[:start] + mutatedBody + content[end:]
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
		{
			name:    "RevertLifecycle",
			dir:     filepath.Join("tests", "formal", "invariants"),
			module:  "RevertLifecycle",
			cfgFile: "RevertLifecycle.cfg",
			negatives: []tlaNegative{
				{
					name: "FaultAllowDoubleRevert",
					cfgReplacements: [][2]string{
						{"FaultAllowDoubleRevert = FALSE", "FaultAllowDoubleRevert = TRUE"},
					},
					expectedFailure: "Invariant NoDoubleRevert is violated",
				},
				{
					name: "FaultIgnoreStagedReverted",
					cfgReplacements: [][2]string{
						{"FaultIgnoreStagedReverted = FALSE", "FaultIgnoreStagedReverted = TRUE"},
					},
					expectedFailure: "Invariant NoDoubleRevert is violated",
				},
				{
					name: "FaultForwardRevert",
					cfgReplacements: [][2]string{
						{"FaultForwardRevert = FALSE", "FaultForwardRevert = TRUE"},
					},
					expectedFailure: "Invariant UnspentChainRevertAlwaysSucceeds is violated",
				},
			},
		},
		{
			name:    "BackupCheckpointParity",
			dir:     filepath.Join("tests", "formal", "invariants"),
			module:  "BackupCheckpointParity",
			cfgFile: "BackupCheckpointParity.cfg",
			negatives: []tlaNegative{
				{
					name: "FaultSkipFlush",
					cfgReplacements: [][2]string{
						{"FaultSkipFlush = FALSE", "FaultSkipFlush = TRUE"},
					},
					expectedFailure: "Invariant Checkpoint1Parity is violated",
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
					require.Equal(t, 12, code, "expected TLC invariant violation (exit 12):\n%s", out)
					require.Contains(t, out, neg.expectedFailure, "expected TLC failure message missing:\n%s", out)
				})
			}
		})
	}
}

// TestGobra verifies the annotated production Go rule files and Gobra
// composition models with Gobra --overflow, and confirms every AST-scoped
// negative mutation in executable function bodies is caught.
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

	cases := []gobraCase{
		{
			name: "Idempotency",
			files: []string{
				"internal/infra/state/idempotency_rules.go",
				"tests/formal/gobra/lemmas.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "missing_overflow_guard",
					targetFile:      "internal/infra/state/idempotency_rules.go",
					targetFunc:      "IdempotencyExpiresAt",
					oldText:         "if createdAt > maxIdempotencyUint64-ttlMicros {",
					newText:         "if false {",
					expectedPattern: "Expression may cause integer overflow.",
				},
				{
					name:            "stale_preload_overwrite",
					targetFile:      "internal/infra/state/idempotency_rules.go",
					targetFunc:      "IdempotencyShouldPreload",
					oldText:         "(!hasExisting || createdAt >= existingCreatedAt)",
					newText:         "true",
					expectedPattern: "Postcondition might not hold.",
				},
				{
					name:            "off_by_one_expiry",
					targetFile:      "internal/infra/state/idempotency_rules.go",
					targetFunc:      "IdempotencyExpired",
					oldText:         "return expiresAt != 0 && nowMicros >= expiresAt",
					newText:         "return expiresAt != 0 && nowMicros > expiresAt",
					expectedPattern: "Postcondition might not hold.",
				},
				{
					name:            "conflict_overwrites_idempotency",
					targetFile:      "internal/infra/state/idempotency_rules.go",
					targetFunc:      "ShouldFreezeIdempotencyFailure",
					oldText:         "(!hasExisting || IdempotencyExpired(existingExpiresAt, nowMicros))",
					newText:         "true",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
		{
			name: "Posting",
			files: []string{
				"internal/domain/processing/posting_rules.go",
				"tests/formal/gobra/posting/lemmas.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "missing_balance_check",
					targetFile:      "internal/domain/processing/posting_rules.go",
					targetFunc:      "EvaluateSourceDebit",
					oldText:         "if !skipBalanceCheck && !isWorld {",
					newText:         "if false {",
					expectedPattern: "Postcondition might not hold.",
				},
				{
					name:            "silent_dest_overflow",
					targetFile:      "internal/domain/processing/posting_rules.go",
					targetFunc:      "EvaluateDestCredit",
					oldText:         "if dstOverflow {",
					newText:         "if false {",
					expectedPattern: "Postcondition might not hold.",
				},
				{
					name:            "broken_carry_propagation",
					targetFile:      "internal/domain/processing/posting_rules.go",
					targetFunc:      "addUint256MultiLimb",
					oldText:         "addLimbWithCarry(a[1], b[1], c)",
					newText:         "addLimbWithCarry(a[1], b[1], 0)",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
		{
			name: "FSMSequences",
			files: []string{
				"internal/domain/seqcheck/sequence_rules.go",
				"tests/formal/gobra/fsm/sequence_lemmas.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "sequence_wraparound",
					targetFile:      "internal/domain/seqcheck/sequence_rules.go",
					targetFunc:      "CheckedNextSequenceValue",
					oldText:         "if current == MaxSequenceUint64 {",
					newText:         "if false {",
					expectedPattern: "Expression may cause integer overflow.",
				},
			},
		},
		{
			name: "BatchConservationModel",
			files: []string{
				"internal/domain/processing/posting_rules.go",
				"tests/formal/gobra/invariants/batch_lemmas.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "drop_dest_credit_write",
					targetFile:      "tests/formal/gobra/invariants/batch_lemmas.gobra",
					targetFunc:      "applyPostingBatchAtomic",
					oldText:         "\t\tstaged[dst].Input = limbsToWords(newDstInLimbs)\n",
					newText:         "",
					expectedPattern: "Assertion netBalance3(staged) == netBalance3(accounts) might not hold.",
				},
				{
					name:            "skip_midbatch_rollback",
					targetFile:      "tests/formal/gobra/invariants/batch_lemmas.gobra",
					targetFunc:      "applyPostingBatchAtomic",
					oldText:         "return accounts, failStatus, trace",
					newText:         "return staged, failStatus, trace",
					expectedPattern: "Postcondition might not hold.",
				},
				{
					name:            "mask_midbatch_failure_as_ok",
					targetFile:      "tests/formal/gobra/invariants/batch_lemmas.gobra",
					targetFunc:      "applyPostingBatchAtomic",
					oldText:         "return accounts, failStatus, trace",
					newText:         "return staged, PostingStatusOK, trace",
					expectedPattern: "Postcondition might not hold.",
				},
				{
					name:            "overdraft_limit_bypassed",
					targetFile:      "tests/formal/gobra/invariants/batch_lemmas.gobra",
					targetFunc:      "evaluateSourceDebitWithOverdraftModel",
					oldText:         "if !limitOverflow && LtUint256(maxSpend, candidateSrcOutput) {",
					newText:         "if false {",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
		{
			name: "Revert",
			files: []string{
				"internal/domain/processing/posting_rules.go",
				"internal/domain/processing/revert_rules.go",
				"tests/formal/gobra/invariants/revert_lemmas.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "double_revert_permitted",
					targetFile:      "internal/domain/processing/revert_rules.go",
					targetFunc:      "EvaluateRevertTargetBounds",
					oldText:         "if alreadyReverted {",
					newText:         "if false {",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
		{
			name: "DeterministicMin",
			files: []string{
				"internal/domain/processing/deterministic_min_rules.go",
				"tests/formal/gobra/invariants/deterministic_min_lemmas.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "nondeterministic_error_selection",
					targetFile:      "internal/domain/processing/deterministic_min_rules.go",
					targetFunc:      "ShouldReplaceMinOffender",
					oldText:         "return !hasCurrent || candidate < currentMin",
					newText:         "return !hasCurrent || candidate > currentMin",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
		{
			name: "CoverageGateModel",
			files: []string{
				"tests/formal/gobra/isolation/coverage_model.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "empty_coverage_admits_all",
					targetFile:      "tests/formal/gobra/isolation/coverage_model.gobra",
					targetFunc:      "coverageContainsID",
					oldText:         "return false",
					newText:         "return true",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
		{
			name: "OverlayIsolationModel",
			files: []string{
				"tests/formal/gobra/isolation/overlay_model.gobra",
			},
			mutations: []gobraMutation{
				{
					name:            "put_forgets_clear_tombstone",
					targetFile:      "tests/formal/gobra/isolation/overlay_model.gobra",
					targetFunc:      "Put",
					oldText:         "\to.deletes[key] = false\n",
					newText:         "",
					expectedPattern: "Fold might fail.",
				},
				{
					name:            "tombstone_ignored_in_read",
					targetFile:      "tests/formal/gobra/isolation/overlay_model.gobra",
					targetFunc:      "overlayReadSource",
					oldText:         "if inDeletes {",
					newText:         "if false {",
					expectedPattern: "Postcondition might not hold.",
				},
			},
		},
	}

	for _, gc := range cases {
		t.Run(gc.name, func(t *testing.T) {
			t.Parallel()

			absFiles := make([]string, len(gc.files))
			for i, rel := range gc.files {
				absFiles[i] = filepath.Join(root, rel)
			}

			t.Run("Positive", func(t *testing.T) {
				t.Parallel()

				out, code := runGobra(t, gobraPath, t.TempDir(), absFiles)
				require.Equal(t, 0, code, "Gobra verification failed:\n%s", out)
				require.Contains(t, out, "Gobra found 0 errors.", "unexpected Gobra output:\n%s", out)
			})

			for _, mut := range gc.mutations {
				t.Run("Negative/"+mut.name, func(t *testing.T) {
					t.Parallel()

					workDir := t.TempDir()
					mutInputs := make([]string, len(gc.files))
					applied := false

					for i, rel := range gc.files {
						src := filepath.Join(root, rel)
						data, err := os.ReadFile(src) //nolint:gosec // Repository-owned Go/Gobra source file.
						require.NoError(t, err)

						content := string(data)
						if rel == mut.targetFile {
							content = mutateFuncBody(t, rel, content, mut)
							applied = true
						}

						mutInputs[i] = writeTempFile(t, workDir, filepath.Base(rel), []byte(content))
					}

					require.True(t, applied, "mutation target %s not found in case files", mut.targetFile)

					out, code := runGobra(t, gobraPath, workDir, mutInputs)
					require.NotEqual(t, 0, code, "Gobra failed to reject injected bug %s:\n%s", mut.name, out)
					require.Contains(t, out, mut.expectedPattern, "expected Gobra diagnostic missing for %s:\n%s", mut.name, out)
					require.Contains(t, out, filepath.Base(mut.targetFile), "diagnostic must reference mutated file %s:\n%s", mut.targetFile, out)
				})
			}
		})
	}
}
