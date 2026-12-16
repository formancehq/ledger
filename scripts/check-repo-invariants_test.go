package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/scripts/internal/testenv"
)

func TestDocIssueKeys(t *testing.T) {
	t.Parallel()

	const arch = "docs/technical/architecture/overview.md"

	tests := []struct {
		name       string
		path       string
		source     string
		exceptions string
		want       [][2]int
	}{
		{
			name:   "prose links and multiple keys",
			path:   "docs/guide.md",
			source: "SHA-256, UTF-8, RFC-0013, XEN-1.\nUse EN-123 and SEC-45.\nhttps://tracker.example/browse/STRIX-67\n",
			want:   [][2]int{{2, 5}, {2, 16}, {3, 32}},
		},
		{
			name:       "legacy budget is per key and counts repetitions",
			path:       "docs/technical/audits/example.json",
			source:     `["EN-1","EN-1","EN-2"]`,
			exceptions: "EN-1",
			want:       [][2]int{{1, 10}, {1, 17}},
		},
		{
			name:       "headings cannot use a legacy allowance",
			path:       arch,
			source:     "# Retry (EN-1)\n\nDrain (EN-1)\n-----------\n\nHistorical reference EN-1.\n",
			exceptions: "EN-1",
			want:       [][2]int{{1, 10}, {3, 8}},
		},
		{
			name:       "multiline and quoted headings cannot use a legacy allowance",
			path:       arch,
			source:     "Trace EN-1\nfor every ledger\n================\n\n> ## Retry EN-1\n",
			exceptions: "EN-1",
			want:       [][2]int{{1, 7}, {5, 12}},
		},
		{
			name:       "headings in nested lists and quotes",
			path:       arch,
			source:     "- > ## Retry EN-1\n\n- - ## Drain EN-2\n\n> - Snapshot EN-3\n>   after a restart\n>   ===============\n",
			exceptions: "EN-1 EN-2 EN-3",
			want:       [][2]int{{1, 14}, {3, 14}, {5, 14}},
		},
		{
			name:       "quoted multiline heading with omitted quote marker",
			path:       arch,
			source:     "> Tracing\nretry EN-1\n> -----\n",
			exceptions: "EN-1",
			want:       [][2]int{{2, 7}},
		},
		{
			name:       "historical code samples keep their allowance",
			path:       arch,
			source:     "````bash\n```\n> # EN-1\n# EN-2\n````\n\n> ~~~sh\n> # EN-3\n> ~~~\n\n# EN-1\n",
			exceptions: "EN-1 EN-2 EN-3",
			want:       [][2]int{{11, 3}},
		},
		{
			name:       "closing fence needs a contiguous run of delimiters",
			path:       arch,
			source:     "~~~sh\n~~~ ~~~\n# Historical reference EN-1\n~~~\n",
			exceptions: "EN-1",
		},
		{
			name:       "a fence inside an HTML comment cannot hide the next heading",
			path:       arch,
			source:     "<!--\n```\n-->\n# Retry EN-1\n",
			exceptions: "EN-1",
			want:       [][2]int{{4, 9}},
		},
		{
			name:       "fences inside HTML blocks cannot hide subsequent headings",
			path:       arch,
			source:     "<Pre>\n```\n</pRE>\n# Retry EN-1\n\n<div>\n~~~\n</div>\n\n# Drain EN-2\n",
			exceptions: "EN-1 EN-2",
			want:       [][2]int{{4, 9}, {10, 9}},
		},
		{
			name:       "any raw HTML end marker closes the Markdown block",
			path:       arch,
			source:     "<script>\nconst template = \"</pre>\";\n# Retry EN-1\n",
			exceptions: "EN-1",
			want:       [][2]int{{3, 9}},
		},
		{
			name:   "descriptive headings and PR numbers",
			path:   arch,
			source: "# Retry behavior\n\nSee PR #123 and RFC-0013.\n",
		},
		{
			name:   "changelog preserves release traceability",
			path:   "docs/releases/changelog.md",
			source: "Fixed EN-123.\n",
		},
		{
			name:   "out of scope",
			path:   "README.md",
			source: "See JIRA-123.\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var positions [][2]int
			if isIssueKeyDoc(tt.path) {
				for _, item := range findDocIssueKeys(tt.path, []byte(tt.source), tt.exceptions) {
					require.Equal(t, tt.path, item.path)
					positions = append(positions, [2]int{item.line, item.column})
				}
			}
			require.Equal(t, tt.want, positions)
		})
	}
}

func TestDocIssueKeysCommand(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	binary := filepath.Join(root, "check-repo-invariants")
	output, err := exec.CommandContext(t.Context(), "go", "build", "-o", binary, ".").CombinedOutput()
	require.NoError(t, err, "%s", output)

	run := func(name string, args ...string) ([]byte, error) {
		cmd := testenv.Command(t, name, args...)
		cmd.Dir = root

		return cmd.CombinedOutput()
	}
	output, err = run("git", "init", "--quiet")
	require.NoError(t, err, "%s", output)

	fixture, err := os.OpenRoot(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fixture.Close()) })
	write := func(path string, contents []byte) {
		require.NoError(t, fixture.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, fixture.WriteFile(path, contents, 0o644))
	}
	// The full mode must pass its unrelated inventory checks on this fixture.
	for _, path := range []string{rootGoMod, workloadGoMod, rootDockerfile, workloadDocker} {
		source, err := os.ReadFile(filepath.Join("..", path))
		require.NoError(t, err)
		write(path, source)
	}
	write(strictSometimesScript, []byte("STRICT_SOMETIMES='[]'\n"))
	write(justfilePath, []byte(armedCoverageRecipe+":\n    go test ./internal/...\n\n"+
		modelWorkloadRecipe+":\n    "+modelWorkloadRecipeBody+"\n"))
	write(fuzzRunnerInventoryPath, []byte("./ FuzzFixture\n"))
	write("fixture_test.go", []byte("package fixture\nimport \"testing\"\nfunc FuzzFixture(f *testing.F) {}\n"))

	const doc = "docs/technical/architecture/subsystems/api/ledger-info.md"
	for _, mode := range [][]string{nil, {"--doc-issue-keys"}} {
		write(doc, []byte("> ## Retry EN-1635\n"))
		output, err = run(binary, mode...)
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		require.True(t, ok, "mode %v: got %v: %s", mode, err, output)
		require.Equal(t, 1, exitErr.ExitCode(), "%s", output)
		require.Contains(t, string(output), doc+":1:12: ERROR: remove issue key EN-1635")

		write(doc, []byte("> ## Retry behavior\n\n```sh\n# Historical reference EN-1635\n```\n"))
		output, err = run(binary, mode...)
		require.NoError(t, err, "mode %v: %s", mode, output)
		require.Contains(t, string(output), "check-repo-invariants: PASS")
	}
}

func TestCheckGoSourceDetectsImportedCallsWithoutTextFalsePositives(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import clock "time"

func TestExample() {
	clock.Sleep(1)
	_ = "time.Sleep(1)"
	// time.Sleep(1)
}
`)

	findings, err := checkGoSource("sample_test.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Equal(t, 6, findings[0].line)
}

func TestCheckGoSourceAllowsSleepOnlyInsideSynctestBubble(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import (
	"testing"
	bubble "testing/synctest"
	"time"
)

func sleepHelper() {
	time.Sleep(1)
}

func register(callback func()) {}

func TestExample(t *testing.T) {
	outer := t
	var escaped func()
	bubble.Test(t, func(t *testing.T) {
		time.Sleep(1)
		go func() { time.Sleep(1) }()
		defer func() { time.Sleep(1) }()
		t.Cleanup(func() { time.Sleep(1) })
		sleepHelper()
		escaped = func() { time.Sleep(1) }
		register(func() { time.Sleep(1) })
		outer.Cleanup(func() { time.Sleep(1) })
		{
			t := outer
			t.Cleanup(func() { time.Sleep(1) })
		}
	})
	escaped()
	time.Sleep(1)
}
`)

	findings, err := checkGoSource("sample_test.go", source)
	require.NoError(t, err)
	lines := make([]int, 0, len(findings))
	for _, finding := range findings {
		lines = append(lines, finding.line)
	}
	require.Equal(t, []int{
		10, // a helper is not provably inside a bubble
		24, // a stored closure may run after the bubble returns
		25, // a callee may retain its callback and run it after the bubble
		26, // the outer t runs its cleanups after the bubble returns
		29, // a t shadowed by the outer test is not the bubble's t
		33, // a sleep after the bubble returns uses the real clock
	}, lines)
}

func TestCheckGoSourceDetectsDotImportedEnvironmentReads(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import . "os"

func read() string {
	return Getenv("LOCAL_POLICY")
}
`)

	findings, err := checkGoSource("internal/infra/state/nested/sample.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Equal(t, 6, findings[0].line)
}

func TestCheckGoSourceIgnoresShadowedPackageNames(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import "time"

type sleeper struct{}

func (s sleeper) Sleep(int) {}

func TestExample() {
	time := sleeper{}
	time.Sleep(1)
}

var _ = time.Second
`)

	findings, err := checkGoSource("sample_test.go", source)
	require.NoError(t, err)
	require.Empty(t, findings)
}

func TestIsDeterministicFSMPathIncludesNestedPackages(t *testing.T) {
	t.Parallel()

	require.True(t, isDeterministicFSMPath("internal/domain/processing/numscript/example.go"))
	require.True(t, isDeterministicFSMPath("internal/infra/plan/planerr/example.go"))
	require.False(t, isDeterministicFSMPath("internal/application/admission/example.go"))
}

func TestCheckGoSourceDetectsBoundaryImportInTheBusinessCore(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import (
	"github.com/formancehq/ledger/v3/internal/adapter/apierr"
	"github.com/formancehq/ledger/v3/internal/domain"
)

var _ = apierr.Remote{}
var _ = domain.ErrNotFound
`)

	findings, err := checkGoSource("internal/application/admission/sample.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1, "only the apierr import may be reported")
	require.Equal(t, 4, findings[0].line)
	require.Contains(t, findings[0].message, "must not import")
}

func TestCheckGoSourceDetectsBoundaryImportInTests(t *testing.T) {
	t.Parallel()

	// A test inside the business core is covered too: constructing a decoded
	// remote failure there is exactly the confusion the rule prevents, and the
	// sleep check must not displace the import check.
	source := []byte(`package sample

import "github.com/formancehq/ledger/v3/internal/adapter/apierr"

var _ = apierr.Remote{}
`)

	findings, err := checkGoSource("internal/infra/state/sample_test.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Equal(t, 3, findings[0].line)
}

func TestCheckGoSourceAllowsBoundaryImportOutsideTheBusinessCore(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import "github.com/formancehq/ledger/v3/internal/adapter/apierr"

var _ = apierr.Remote{}
`)

	for _, path := range []string{
		"internal/adapter/http/sample.go",
		"internal/adapter/grpcerr/sample.go",
		"cmd/ledgerctl/cmdutil/sample.go",
	} {
		findings, err := checkGoSource(path, source)
		require.NoError(t, err)
		require.Empty(t, findings, "the boundary representation is legitimate at %s", path)
	}
}

func TestIsBusinessCorePathCoversRaiseFreezeAndAuditTrees(t *testing.T) {
	t.Parallel()

	require.True(t, isBusinessCorePath("internal/domain/errors.go"))
	require.True(t, isBusinessCorePath("internal/domain/processing/numscript/example.go"))
	require.True(t, isBusinessCorePath("internal/application/admission/example.go"))
	require.True(t, isBusinessCorePath("internal/infra/state/audit_failure.go"))
	require.True(t, isBusinessCorePath("internal/infra/plan/planerr/example.go"))
	require.True(t, isBusinessCorePath("internal/infra/preload/example.go"))

	require.False(t, isBusinessCorePath("internal/adapter/http/error_handler.go"))
	require.False(t, isBusinessCorePath("internal/adapter/apierr/apierr.go"))
	require.False(t, isBusinessCorePath("cmd/ledgerctl/cmdutil/errors.go"))
}

func TestCheckGoSourceRestrictsAttributionCapabilityMinting(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import "github.com/formancehq/ledger/v3/internal/domain/attribution"

func build() { _, _ = attribution.New(nil) }
`)

	findings, err := checkGoSource("internal/application/newproducer/worker.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].message, "capabilities may only be minted")
}

func TestCheckGoSourceRestrictsProposalAttributionSites(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import "github.com/formancehq/ledger/v3/internal/pkg/commands"

func build(cmd struct{ CallerSnapshot any }) {
	cmd.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentBackup)
	_ = commands.NewCommand()
}
`)

	findings, err := checkGoSource("internal/application/newproducer/worker.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 3)
}

func TestProposalReadersCannotAttachAttribution(t *testing.T) {
	t.Parallel()
	// The former execution view copied the header. Native execution no longer
	// needs that exception: readers cannot attach any caller, even a copied one.
	for _, value := range []string{"p.GetCallerSnapshot()", "nil", "other.GetCallerSnapshot()", "newCaller()"} {
		source := []byte("package sample\nimport \"github.com/formancehq/ledger/v3/internal/proto/commonpb\"\nfunc header(p any) any { return &Proposal{CallerSnapshot: " + value + "} }")
		findings, err := checkGoSource("internal/pkg/proposals/payload.go", source)
		require.NoError(t, err)
		require.Len(t, findings, 1)
		require.Contains(t, findings[0].message, "caller attribution")
	}
}

func TestCheckGoSourceRestrictsForwardedAttributionSetter(t *testing.T) {
	t.Parallel()

	source := []byte(`package sample

import auth "github.com/formancehq/ledger/v3/internal/adapter/auth"

func attach(ctx any, capability any) { _ = auth.WithForwardedAttribution(ctx, capability) }
`)

	findings, err := checkGoSource("internal/application/newproducer/worker.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].message, "cluster-peer authentication")
}

func TestCheckGoSourceAllowsOnlyNamedDrainProducer(t *testing.T) {
	t.Parallel()
	source := []byte(`package sample
import "github.com/formancehq/ledger/v3/internal/pkg/commands"
func build() {
    cmd := commands.NewCommand()
    cmd.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterPeer)
}`)
	allowed, err := checkGoSource("internal/infra/node/drain.go", source)
	require.NoError(t, err)
	require.Empty(t, allowed)
	rejected, err := checkGoSource("internal/infra/node/other.go", source)
	require.NoError(t, err)
	require.Len(t, rejected, 3)
}

func TestCheckGoSourceRestrictsDotImportedAttributionSites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		pkg     string
		call    string
		message string
	}{
		{"capability", "internal/domain/attribution", "New(nil)", "capabilities may only be minted"},
		{"system capability", "internal/domain/attribution", "NewSystem(ComponentBackup)", "capabilities may only be minted"},
		{"system snapshot", "internal/pkg/commands", "SystemCallerSnapshot(ComponentBackup)", "named producer allowlist"},
		{"proposal", "internal/pkg/commands", "NewCommand()", "write proposals may only be built"},
		{"system context", "internal/adapter/auth", "WithSystemActor(nil, nil)", "system actor contexts"},
		{"forwarded context", "internal/adapter/auth", "WithForwardedAttribution(nil, nil)", "cluster-peer authentication"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := []byte("package sample\nimport . \"github.com/formancehq/ledger/v3/" + tc.pkg + "\"\nfunc build() { " + tc.call + " }")
			findings, err := checkGoSource("internal/application/newproducer/worker.go", source)
			require.NoError(t, err)
			require.Len(t, findings, 1)
			require.Contains(t, findings[0].message, tc.message)
		})
	}
}

// TestCheckRepoInvariantsTargetsCandidateCheckout verifies that invoking the
// wrapper script from a separate candidate checkout validates that candidate
// checkout (both Go invariant checks and checkoperatorci), not the checkout
// hosting scripts/.
func TestCheckRepoInvariantsTargetsCandidateCheckout(t *testing.T) {
	t.Parallel()

	wrapper, err := filepath.Abs("check-repo-invariants")
	require.NoError(t, err)

	candidate := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := testenv.Command(t, "git", args...)
		cmd.Dir = candidate
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
	}
	writeFile := func(rel, content string) {
		t.Helper()
		dst := filepath.Join(candidate, filepath.FromSlash(rel))
		require.NoError(t, os.MkdirAll(filepath.Dir(dst), 0o755))
		require.NoError(t, os.WriteFile(dst, []byte(content), 0o644))
	}

	runGit("init")
	// Minimal files so the dashboard/tools shell checks pass and the Go checks
	// run against the candidate checkout rather than the scripts checkout.
	writeFile("misc/devenv/monitoring-dashboards/go.mod", "module example.com/dash\n\ngo 1.27.0\n")
	writeFile("misc/devenv/monitoring-dashboards/dash_test.go", "package dash\n")
	writeFile("justfile", "pre-commit: test-dashboards\ntest-dashboards: generate-dashboards\n    cd misc/devenv/monitoring-dashboards && go test ./...\ngenerate-dashboards:\n    true\n")
	writeFile(".github/workflows/main.yml", "jobs:\n  Dirty:\n    steps:\n      - run: >\n          nix develop .#ci --command just pre-commit\n")
	writeFile("scripts/fuzz-targets.txt", "")
	// Deliberate violation in the candidate checkout: time.Sleep in a test file.
	writeFile("candidate_sleep_test.go", "package candidate\n\nimport \"time\"\n\nfunc TestBad() { time.Sleep(1) }\n")
	runGit("add", ".")

	cmd := testenv.Command(t, "bash", wrapper)
	cmd.Dir = candidate
	out, err := cmd.CombinedOutput()
	require.Error(t, err, "expected candidate violation to fail check-repo-invariants: %s", out)
	output := string(out)
	require.Contains(t, output, "candidate_sleep_test.go:5:18: ERROR:")
	require.Contains(t, output, "check-repo-invariants: FAIL")

	// Also verify checkoperatorci inspects the candidate checkout when invoked
	// through the wrapper (here .github/workflows/main.yml lacks Tests-Operator).
	require.NoError(t, os.Remove(filepath.Join(candidate, "candidate_sleep_test.go")))
	runGit("rm", "-f", "candidate_sleep_test.go")
	writeFile("tests/antithesis/run_model_test.sh", "STRICT_SOMETIMES='[]'\n")
	writeFile("scripts/fuzz-targets.txt", "./internal/pkg/sample/ FuzzSample\n")
	writeFile("internal/pkg/sample/fuzz_test.go", "package sample\n\nimport \"testing\"\n\nfunc FuzzSample(f *testing.F) {}\n")
	writeFile("go.mod", "module example.com/candidate\n\nrequire (\n\tgithub.com/antithesishq/antithesis-sdk-go v0.8.0-default-no-op\n)\n\nreplace github.com/antithesishq/antithesis-sdk-go => github.com/formancehq/antithesis-sdk-go v0.0.0-20260915065804-1c9afdaf8204\n")
	writeFile("tests/antithesis/workload/go.mod", "module example.com/workload\n\nrequire (\n\tgithub.com/antithesishq/antithesis-sdk-go v0.8.0-default-no-op\n)\n\nreplace github.com/antithesishq/antithesis-sdk-go => github.com/formancehq/antithesis-sdk-go v0.0.0-20260915065804-1c9afdaf8204\n")
	writeFile("Dockerfile.antithesis", "git clone --quiet https://github.com/formancehq/antithesis-sdk-go /sdk\ngit -C /sdk checkout --quiet 1c9afdaf82040000000000000000000000000000\nantithesis-go-instrumentor -instrumentor_version v0.8.0-default-no-op\n")
	writeFile("tests/antithesis/workload/Dockerfile", "git clone --quiet https://github.com/formancehq/antithesis-sdk-go /sdk\ngit -C /sdk checkout --quiet 1c9afdaf82040000000000000000000000000000\nantithesis-go-instrumentor -instrumentor_version v0.8.0-default-no-op\n")
	writeFile("justfile", "pre-commit: test-dashboards\ntest-dashboards: generate-dashboards\n    cd misc/devenv/monitoring-dashboards && go test ./...\ngenerate-dashboards:\n    true\ntest-antithesis-assertions:\n    go test ./internal/...\ntest-antithesis-workload:\n    python3 scripts/go-test-results.py capture workload go -C tests/antithesis/workload test -race -tags enable_antithesis_sdk ./...\n")
	writeFile(".github/workflows/main.yml", "jobs:\n  Dirty:\n    steps:\n      - run: >\n          nix develop .#ci --command just pre-commit\n  Tests-Antithesis-Workload:\n    steps:\n      - run: nix develop .#ci --command just test-antithesis-workload\n  Tests-Model:\n    steps:\n      - run: nix develop .#ci --command just test-model-cluster 180\n")
	runGit("add", ".")

	cmd2 := testenv.Command(t, "bash", wrapper)
	cmd2.Dir = candidate
	out2, err2 := cmd2.CombinedOutput()
	require.Error(t, err2, "expected candidate checkoperatorci failure: %s", out2)
	output2 := string(out2)
	require.Contains(t, output2, "check-repo-invariants: PASS")
	require.Contains(t, output2, "check-operator-tests-reachability: FAIL")
}

func TestCheckGoSourceRejectsDerivedStoreImportInAdmission(t *testing.T) {
	t.Parallel()
	source := []byte(`package admission
import (
  derived "github.com/formancehq/ledger/v3/internal/storage/readstore"
  "github.com/formancehq/ledger/v3/internal/storage/dal"
)
`)
	findings, err := checkGoSource("internal/application/admission/example.go", source)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].message, "admission must not depend on derived stores")

	findings, err = checkGoSource("internal/application/indexbuilder/example.go", source)
	require.NoError(t, err)
	require.Empty(t, findings)
}
