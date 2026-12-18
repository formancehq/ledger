"""Keep Ginkgo's timeout ahead of go test's in the coverage Cluster runner."""

import importlib.util
from pathlib import Path
import unittest


SPEC = importlib.util.spec_from_file_location(
    "ginkgo_coverage_exec", Path(__file__).with_name("ginkgo-coverage-exec.py"),
)
EXEC = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(EXEC)


class GinkgoTimingTest(unittest.TestCase):
    def test_ginkgo_stops_before_go_test(self):
        flags = EXEC.ginkgo_timing_flags([
            "-test.gocoverdir=/tmp/c", "-test.timeout=30m0s", "-test.v=true",
        ])
        self.assertIn("--timeout=1500000ms", flags)
        self.assertIn("--poll-progress-after=3m", flags)
        self.assertIn("--poll-progress-interval=1m", flags)

    def test_without_a_go_timeout_ginkgo_uses_the_ci_default(self):
        self.assertIn("--timeout=1500000ms", EXEC.ginkgo_timing_flags(["-test.v=true"]))

    def test_a_disabled_go_timeout_keeps_the_default(self):
        self.assertIn("--timeout=1500000ms", EXEC.ginkgo_timing_flags(["-test.timeout=0s"]))

    def test_a_short_go_timeout_never_becomes_zero(self):
        # Ginkgo drops a zero timeout and falls back to its one-hour default.
        self.assertIn("--timeout=833ms", EXEC.ginkgo_timing_flags(["-test.timeout=1s"]))

    def test_parses_go_durations(self):
        self.assertEqual(5400, EXEC.go_duration_seconds("1h30m0s"))
        self.assertEqual(1.5, EXEC.go_duration_seconds("1500ms"))
        with self.assertRaises(ValueError):
            EXEC.go_duration_seconds("30 minutes")


if __name__ == "__main__":
    unittest.main()
