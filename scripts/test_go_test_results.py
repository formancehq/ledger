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
