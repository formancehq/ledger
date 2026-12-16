"""Run a coverage-instrumented Go test binary with isolated Ginkgo workers."""

import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile


def run(binary, arguments):
    processes = int(os.environ["GO_TEST_GINKGO_PROCESSES"])
    if processes < 1:
        raise ValueError("GO_TEST_GINKGO_PROCESSES must be positive")
    test = os.environ["GO_TEST_GINKGO"]
    pattern = f"^{re.escape(test)}$"
    # The outcome recorder targets ordinary Go test groups with an exact -run
    # expression. Preserve that selection rather than forcing TestCluster back
    # into a retry that deliberately excluded it. Like Go, match the parent
    # component of a slash-separated test selection.
    selection = next((arg.split("=", 1)[1] for arg in arguments if arg.startswith("-test.run=")), None)
    if selection is not None and not re.search(selection.split("/", 1)[0], test):
        return subprocess.run([binary, *arguments], check=False).returncode
    bash, ginkgo = shutil.which("bash"), shutil.which("ginkgo")
    if not bash or not ginkgo:
        raise RuntimeError("bash and ginkgo are required from the Nix development shell")
    counters = Path(os.environ["GO_TEST_COVERAGE_DIR"])
    report = counters / "ginkgo.json"
    forwarded = []
    for argument in arguments:
        if argument.startswith("-ginkgo.json-report="):
            report = Path(argument.split("=", 1)[1])
        else:
            forwarded.append(argument)
    # cmd/go already compiled the binary and prepared coverage metadata. Keep
    # its package working directory and shared -test.gocoverdir for every PID.
    with tempfile.TemporaryDirectory(prefix="ginkgo-exec-", dir=counters) as directory:
        launcher = Path(directory) / "cluster.test"
        launcher.write_text(
            f"#!{bash}\nset -euo pipefail\ncd {shlex.quote(str(Path.cwd()))}\n"
            f"exec {shlex.quote(binary)} \"$@\"\n", encoding="utf-8",
        )
        launcher.chmod(0o755)
        status = subprocess.run([
            ginkgo, f"--procs={processes}", "--timeout=30m", "--fail-on-empty",
            f"--json-report={report}", str(launcher), "--",
            *forwarded, f"-test.run={pattern}",
        ], check=False).returncode
        # A diagnostic -run targeting only TestCluster naturally excludes the
        # ordinary tests. In a full run they execute once, even if Ginkgo fails.
        ordinary = subprocess.run([
            binary, *forwarded, f"-test.skip={pattern}",
        ], check=False).returncode
    return status or ordinary


if __name__ == "__main__":
    sys.exit(run(sys.argv[1], sys.argv[2:]))
