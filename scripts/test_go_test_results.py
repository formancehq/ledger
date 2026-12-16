"""Regression tests for the Go test recorder and cross-attempt comparison."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("go-test-results.py")


class GoTestResultsTest(unittest.TestCase):
    def test_parallel_coverage_matches_serial_and_preserves_failed_spec(self):
        root = SCRIPT.resolve().parent.parent
        (root / "build").mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="parallel-coverage-", dir=root / "build") as directory:
            fixture = Path(directory)
            (fixture / "fixture.go").write_text("""package fixture
func Value(i int) int {
    switch i {
    case 0: return 10
    case 1: return 11
    case 2: return 12
    case 3: return 13
    default: return 14
    }
}
func RetryOnly() int { return 99 }
""", encoding="utf-8")
            (fixture / "fixture_test.go").write_text("""package fixture
import (
    "fmt"
    "os"
    "testing"
    . "github.com/onsi/ginkgo/v2"
)
func TestCluster(t *testing.T) { RunSpecs(t, "Coverage fixture") }
var _ = BeforeSuite(func() {
    config, _ := GinkgoConfiguration()
    if fmt.Sprint(config.ParallelTotal) != os.Getenv("EXPECT_PROCESSES") {
        Fail("wrong Ginkgo process count")
    }
})
var _ = Describe("worker coverage", func() {
    for i := range 4 {
        It(fmt.Sprintf("branch %d", i), func() {
            if Value(i) != 10+i { Fail("wrong result") }
            if marker := os.Getenv("FAIL_ONCE"); i == 0 && marker != "" {
                if _, err := os.Stat(marker); os.IsNotExist(err) {
                    if err := os.WriteFile(marker, []byte("failed"), 0600); err != nil { Fail(err.Error()) }
                    Fail("intentional first execution failure")
                }
                if RetryOnly() != 99 { Fail("wrong retry result") }
            }
        })
    }
})
func TestOrdinary(t *testing.T) {
    if Value(4) != 14 { t.Fatal("wrong ordinary result") }
    file, err := os.OpenFile(os.Getenv("ORDINARY_MARKER"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
    if err != nil { t.Fatal(err) }
    if _, err := file.WriteString("once\\n"); err != nil { t.Fatal(err) }
    if err := file.Close(); err != nil { t.Fatal(err) }
    if marker := os.Getenv("ORDINARY_FAIL_ONCE"); marker != "" {
        if _, err := os.Stat(marker); os.IsNotExist(err) {
            if err := os.WriteFile(marker, []byte("failed"), 0600); err != nil { t.Fatal(err) }
            t.Fatal("intentional ordinary failure")
        }
    }
}
""", encoding="utf-8")
            package = "./" + str(fixture.relative_to(root))
            profiles = []
            for name, parallel, fail in [("serial", False, False), ("parallel", True, False), ("failure", True, True), ("ordinary-failure", True, True)]:
                with self.subTest(name=name):
                    ordinary_failure = name == "ordinary-failure"
                    report_dir = fixture / name
                    profile = fixture / f"{name}.out"
                    ordinary = fixture / f"{name}.ordinary"
                    env = {**os.environ, "GO_TEST_REPORT_DIR": str(report_dir),
                           "GO_TEST_GINKGO": "TestCluster", "GO_TEST_RETRY": "1",
                           "ORDINARY_MARKER": str(ordinary), "EXPECT_PROCESSES": "4" if parallel else "1"}
                    env.pop("GO_TEST_GINKGO_PROCESSES", None)
                    if parallel:
                        env["GO_TEST_GINKGO_PROCESSES"] = "4"
                    if fail:
                        env["ORDINARY_FAIL_ONCE" if ordinary_failure else "FAIL_ONCE"] = str(fixture / f"{name}-once")
                    result = subprocess.run([
                        "bash", root / "scripts/go-test-coverage", profile,
                        "-race", f"-coverpkg={package}/...", "-timeout", "2m", package,
                    ], cwd=root, env=env, capture_output=True, text=True, check=False)
                    self.assertEqual(result.returncode, int(fail), result.stdout + result.stderr)
                    self.assertEqual(ordinary.read_text(), "once\n" * (2 if ordinary_failure else 1))
                    rows = [json.loads(line) for line in (report_dir / f"{name}.jsonl").read_text().splitlines()]
                    self.assertEqual(sum(test == "TestOrdinary" and state == "pass" for _, test, state in rows), int(not ordinary_failure))
                    specs = [(test, state) for _, test, state in rows if test.startswith("TestCluster/Ginkgo:")]
                    self.assertEqual(len(specs), 4, rows)
                    self.assertEqual(sum(state == "fail" for _, state in specs), int(fail and not ordinary_failure))
                    blocks = {line.rsplit(" ", 1)[0]: int(line.rsplit(" ", 1)[1]) > 0
                              for line in profile.read_text().splitlines()[1:]}
                    self.assertGreater(len(blocks), 5)
                    if not fail:
                        profiles.append(blocks)
                    elif ordinary_failure:
                        self.assertIn("Go test retry exited with 0; original exit status: 1", result.stdout)
                        self.assertNotIn("Retrying 1 failed Ginkgo", result.stdout)
                        retry_rows = [json.loads(line) for line in (report_dir / f"{name}.retry.jsonl").read_text().splitlines()]
                        self.assertEqual([test for _, test, state in retry_rows if state == "pass"], ["TestOrdinary"])
                    else:
                        self.assertIn("Ginkgo retry exited with 0; original exit status: 1", result.stdout)
                        retry_rows = [json.loads(line) for line in (report_dir / f"{name}.retry.jsonl").read_text().splitlines()]
                        self.assertTrue(any("branch 0" in test and state == "pass" for _, test, state in retry_rows))
                        # RetryOnly's last source line stays uncovered in the
                        # primary profile although the retry executed it.
                        retry_blocks = [covered for block, covered in blocks.items() if "fixture.go:11." in block]
                        self.assertEqual(len(retry_blocks), 1)
                        self.assertFalse(any(retry_blocks))
            self.assertEqual(profiles[0], profiles[1])

    def test_capture_preserves_failure_and_diagnostics(self):
        events = [
            {"Action": "build-output", "Output": "compiler diagnostic\n"},
            {"Action": "output", "Package": "ok/pkg", "Test": "TestOK", "Output": "verbose success\n"},
            {"Action": "pass", "Package": "ok/pkg", "Test": "TestOK"},
            {"Action": "output", "Package": "ok/pkg", "Output": "ok  \tok/pkg\n"},
            {"Action": "pass", "Package": "ok/pkg"},
            {"Action": "output", "Package": "bad/pkg", "Test": "TestBad", "Output": "assertion details\n"},
            {"Action": "fail", "Package": "bad/pkg", "Test": "TestBad"},
            {"Action": "fail", "Package": "bad/pkg"},
            {"Action": "fail", "Package": "build/pkg"},
        ]
        emitter = (
            "import json, sys; "
            "assert sys.argv[1:] == ['test', '-json', '-count=1']; "
            f"print({''.join(json.dumps(event) + chr(10) for event in events)!r}, end=''); "
            "sys.exit(1)"
        )
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, SCRIPT, "capture", "unit", sys.executable, "-c", emitter, "test"],
                env={**os.environ, "GO_TEST_REPORT_DIR": directory, "GO_TEST_RETRY": "0"},
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("compiler diagnostic", result.stdout)
            self.assertIn("assertion details", result.stdout)
            self.assertIn("ok  \tok/pkg", result.stdout)
            self.assertNotIn("verbose success", result.stdout)
            report = Path(directory, "unit.jsonl").read_text(encoding="utf-8")
            self.assertEqual(
                [json.loads(line) for line in report.splitlines()],
                [["ok/pkg", "TestOK", "pass"], ["bad/pkg", "TestBad", "fail"]],
            )

    def test_automatic_retry_keeps_original_failure(self):
        emitter = """
import json, os, sys
args = sys.argv[1:]
expected = ['test', '-json', '-count=1', '-timeout', '20m']
if args == expected + ['./...', '-args', '-test.gocoverdir=/primary']:
    assert os.environ['GO_TEST_COVERAGE_DIR'] == '/primary'
    print(json.dumps({'Package': 'example/pkg', 'Test': 'TestParent/sub', 'Action': 'fail'}))
    print(json.dumps({'Package': 'example/other', 'Test': 'TestOther', 'Action': 'fail'}))
    print(json.dumps({'Package': 'example/healthy', 'Test': 'TestParent/sub', 'Action': 'pass'}))
    sys.exit(1)
assert args[:len(expected)] == expected
pattern, package, marker, coverflag = args[len(expected):]
assert marker == '-args'
coverage = os.environ['GO_TEST_COVERAGE_DIR']
assert coverage != '/primary' and os.path.isdir(coverage)
assert coverflag == '-test.gocoverdir=' + coverage
pattern_expected, test = {
   'example/pkg': ('-run=^(TestParent)$', 'TestParent/sub'),
   'example/other': ('-run=^(TestOther)$', 'TestOther'),
}[package]
assert pattern == pattern_expected
print(json.dumps({'Package': package, 'Test': test, 'Action': 'pass'}))
"""
        with tempfile.TemporaryDirectory() as directory:
            artifact = Path(directory, "go-test-results-Tests-Unit-attempt-1")
            result = subprocess.run(
                [sys.executable, SCRIPT, "capture", "unit", sys.executable, "-c", emitter,
                 "test", "-timeout", "20m", "./...", "-args", "-test.gocoverdir=/primary"],
                env={**os.environ, "GO_TEST_REPORT_DIR": str(artifact),
                     "GO_TEST_RETRY": "1", "GO_TEST_COVERAGE_DIR": "/primary"},
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("Retrying failed Go test groups in 2 package(s)", result.stdout)
            self.assertEqual(result.stdout.count("Go test retry exited with 0; original exit status: 1"), 2)
            summary = subprocess.check_output(
                [sys.executable, SCRIPT, "report", directory, "1"], text=True
            )
            self.assertIn("example/pkg::TestParent/sub (attempt 1 → 1 (automatic retry))", summary)
            self.assertIn("example/other::TestOther (attempt 1 → 1 (automatic retry))", summary)

    def test_build_failure_without_named_test_does_not_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, SCRIPT, "capture", "unit", sys.executable, "-c",
                 "print('{\"Action\":\"fail\",\"Package\":\"build/pkg\"}'); raise SystemExit(1)", "test"],
                env={**os.environ, "GO_TEST_REPORT_DIR": directory, "GO_TEST_RETRY": "1"},
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertFalse(Path(directory, "unit.retry.jsonl").exists())

    def test_ginkgo_retry_selects_only_identified_failing_specs(self):
        emitter = r"""
import json, sys
from pathlib import Path
package = 'example/e2e'
retry = '-run=^(TestCluster)$' in sys.argv
assert (package if retry else './e2e') in sys.argv
focus = [arg for arg in sys.argv if arg.startswith('-ginkgo.focus=')]
assert focus == ([r'-ginkgo.focus=^(Cluster Suite Nested matches \[a\+b\])$'] if retry else [])
report, = [arg.split('=', 1)[1] for arg in sys.argv if arg.startswith('-ginkgo.json-report=')]
def spec(name, state, kind='It'):
    return {'ContainerHierarchyTexts': ['Nested'], 'LeafNodeText': name,
            'LeafNodeType': kind, 'State': state}
specs = [spec('matches [a+b]', 'passed' if retry else 'failed'),
         spec('healthy neighbor', 'skipped' if retry else 'passed')]
if sys.argv[1] == 'setup-failure':
    specs = [spec('', 'failed', 'BeforeSuite'), spec('matches [a+b]', 'skipped')]
    assert not retry
Path(report).write_text(json.dumps([{'SuiteDescription': 'Cluster Suite', 'SpecReports': specs}]))
print(json.dumps({'Package': package, 'Test': 'TestCluster', 'Action': 'pass' if retry else 'fail'}))
sys.exit(0 if retry else 1)
"""
        for scenario in ("spec-failure", "setup-failure"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                artifact = Path(directory, "go-test-results-Tests-E2E-Cluster-attempt-1")
                result = subprocess.run(
                    [sys.executable, SCRIPT, "capture", "cluster", sys.executable, "-c", emitter,
                     scenario, "test", "./e2e"],
                    env={**os.environ, "GO_TEST_REPORT_DIR": str(artifact),
                         "GO_TEST_RETRY": "1", "GO_TEST_GINKGO": "TestCluster"},
                    capture_output=True, text=True, check=False,
                )
                self.assertEqual(result.returncode, 1, result.stderr)
                retry_report = Path(artifact, "cluster.retry.jsonl")
                if scenario == "setup-failure":
                    self.assertFalse(retry_report.exists())
                    continue
                self.assertIn("Retrying 1 failed Ginkgo spec(s)", result.stdout)
                self.assertIn("Ginkgo retry exited with 0; original exit status: 1", result.stdout)
                summary = subprocess.check_output(
                    [sys.executable, SCRIPT, "report", directory, "1"], text=True
                )
                self.assertIn("1 test(s) failed and passed", summary)
                self.assertIn("TestCluster/Ginkgo: Nested matches [a+b]", summary)
                self.assertNotIn("healthy neighbor", summary)

    def test_report_requires_the_same_suite_package_and_subtest(self):
        with tempfile.TemporaryDirectory() as directory:
            def write(job, attempt, suite, outcomes):
                folder = Path(directory, f"go-test-results-{job}-attempt-{attempt}")
                folder.mkdir(exist_ok=True)
                Path(folder, f"{suite}.jsonl").write_text(
                    "".join(json.dumps(row) + "\n" for row in outcomes), encoding="utf-8"
                )

            write("Tests-Unit", 1, "unit", [
                ["example/pkg", name, "fail"]
                for name in ("TestParent/sub", "TestSkip", "TestOtherSuite", "TestOtherJob",
                             "TestFuture", "TestOtherPackage", "TestMissing", "TestFailure")
            ])
            write("Tests-Unit", 2, "unit", [
                ["example/pkg", "TestParent", "pass"],
                ["example/pkg", "TestSkip", "skip"],
                ["different/pkg", "TestOtherPackage", "pass"],
                ["example/pkg", "TestFailure", "fail"],
            ])
            write("Tests-Unit", 2, "other", [["example/pkg", "TestOtherSuite", "pass"]])
            write("Tests-Internal", 2, "unit", [["example/pkg", "TestOtherJob", "pass"]])
            write("Tests-Unit", 3, "unit", [["example/pkg", "TestParent/sub", "pass"]])
            write("Tests-Unit", 4, "unit", [["example/pkg", "TestFuture", "pass"]])

            summary = subprocess.check_output(
                [sys.executable, SCRIPT, "report", directory, "3"], text=True
            )
            self.assertIn("1 test(s) failed and passed", summary)
            self.assertIn("Tests-Unit / unit: example/pkg::TestParent/sub (attempt 1 → 3)", summary)


if __name__ == "__main__":
    unittest.main()
