"""Preserve complete selection and failures in the local Cluster runner."""

import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location(
    "cluster_runner", Path(__file__).with_name("test-e2e-cluster-local.py"),
)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class ClusterRunnerTest(unittest.TestCase):
    def test_runs_ordinary_tests_once_and_preserves_each_failure(self):
        for ginkgo_status, ordinary_status in [(0, 0), (1, 0), (0, 2), (1, 2)]:
            with self.subTest(ginkgo=ginkgo_status, ordinary=ordinary_status):
                commands = []

                def execute(command, *, cwd, check):
                    commands.append(command)
                    if len(commands) == 1:
                        Path(command[command.index("-o") + 1]).touch()
                    else:
                        wrapper = Path(command[command.index("--") - 1] if len(commands) == 2 else command[0])
                        self.assertTrue(wrapper.is_file())
                        self.assertIn("tests/e2e/cluster", wrapper.read_text())
                    return subprocess.CompletedProcess(
                        command, [0, ginkgo_status, ordinary_status][len(commands) - 1],
                    )

                with tempfile.TemporaryDirectory(prefix="cluster runner '") as directory:
                    root = Path(directory)
                    with patch.object(RUNNER.shutil, "which", side_effect=lambda name: f"/tools/{name}"), \
                         patch.object(RUNNER.subprocess, "run", side_effect=execute):
                        status = RUNNER.run(root, 2, "42")
                    self.assertEqual(status, ginkgo_status or ordinary_status)
                    self.assertEqual(len(commands), 3)
                    self.assertIn("--procs=2", commands[1])
                    self.assertIn("--seed=42", commands[1])
                    self.assertIn("-test.run=^TestCluster$", commands[1])
                    self.assertIn("-test.skip=^TestCluster$", commands[2])
                    self.assertFalse(list(root.rglob("*.test")))

    def test_compile_failure_stops_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(RUNNER.shutil, "which", return_value="/tools/tool"), \
                 patch.object(RUNNER.subprocess, "run", return_value=subprocess.CompletedProcess([], 3)) as execute:
                self.assertEqual(RUNNER.run(Path(directory), 1, ""), 3)
            execute.assert_called_once()

    def test_serial_mode_without_seed(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(RUNNER.shutil, "which", return_value="/tools/tool"), \
                 patch.object(RUNNER.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as execute:
                self.assertEqual(RUNNER.run(Path(directory), 1, ""), 0)
            command = execute.call_args_list[1].args[0]
            self.assertIn("--procs=1", command)
            self.assertFalse(any(arg.startswith("--seed=") for arg in command))

    def test_business_failure_still_runs_cluster_and_is_preserved(self):
        for business_status, ginkgo_status in [(1, 0), (0, 1), (0, 0)]:
            with self.subTest(business=business_status, ginkgo=ginkgo_status):
                with tempfile.TemporaryDirectory() as directory:
                    with patch.object(RUNNER.shutil, "which", return_value="/tools/tool"), \
                         patch.object(RUNNER.subprocess, "run", side_effect=[
                             subprocess.CompletedProcess([], status)
                             for status in [business_status, 0, ginkgo_status, 0]
                         ]) as execute:
                        self.assertEqual(
                            RUNNER.run(Path(directory), 2, "42", business=True),
                            business_status or ginkgo_status,
                        )
                    self.assertEqual(execute.call_count, 4)
                    self.assertIn("./tests/e2e/business/...", execute.call_args_list[0].args[0])
                    self.assertIn("-test.skip=^TestCluster$", execute.call_args_list[3].args[0])

    def test_missing_tool_fails_before_build(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(RUNNER.shutil, "which", return_value=None), \
                 patch.object(RUNNER.subprocess, "run") as execute:
                with self.assertRaisesRegex(RuntimeError, "default Nix"):
                    RUNNER.run(Path(directory), 2, "")
            execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
