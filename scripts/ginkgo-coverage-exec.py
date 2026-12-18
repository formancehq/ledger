"""Run a coverage-instrumented Go test binary with isolated Ginkgo workers."""

import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile


# Ginkgo stops this long before go test's -timeout. Equal timeouts fired
# together, and go test killed the workers before Ginkgo reported which spec
# hung (two Cluster runs ended with no diagnostics).
GINKGO_TIMEOUT_FRACTION = 5 / 6
DEFAULT_GO_TIMEOUT_SECONDS = 30 * 60
# Report a spec still running after this, then periodically: a hung spec names
# itself and shows where it is blocked before any timeout.
POLL_PROGRESS_AFTER = "3m"
POLL_PROGRESS_INTERVAL = "1m"

GO_DURATION = re.compile(r"(\d+(?:\.\d+)?)(h|ms|m|s)")
GO_DURATION_UNITS = {"h": 3600, "m": 60, "s": 1, "ms": 0.001}


def go_duration_seconds(text):
    """Parse a Go duration such as 30m0s, the form go test passes."""
    parts = GO_DURATION.findall(text)
    if not parts or "".join(value + unit for value, unit in parts) != text:
        raise ValueError(f"unsupported Go duration: {text!r}")
    return sum(float(value) * GO_DURATION_UNITS[unit] for value, unit in parts)


def ginkgo_timing(arguments):
    """Split go test's timeout from the worker arguments.

    Returns the Ginkgo timing flags and the arguments for Ginkgo workers. The
    workers lose -test.timeout so that their own Go timeout cannot preempt
    Ginkgo's, which reports the running specs.
    """
    timeout = DEFAULT_GO_TIMEOUT_SECONDS
    workers = []
    for argument in arguments:
        if argument.startswith("-test.timeout="):
            value = go_duration_seconds(argument.split("=", 1)[1])
            if value > 0:
                timeout = value
        else:
            workers.append(argument)
    flags = [
        f"--timeout={int(timeout * GINKGO_TIMEOUT_FRACTION)}s",
        f"--poll-progress-after={POLL_PROGRESS_AFTER}",
        f"--poll-progress-interval={POLL_PROGRESS_INTERVAL}",
    ]
    return flags, workers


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
        timing, workers = ginkgo_timing(forwarded)
        status = subprocess.run([
            ginkgo, f"--procs={processes}", *timing, "--fail-on-empty",
            f"--json-report={report}", str(launcher), "--",
            *workers, f"-test.run={pattern}",
        ], check=False).returncode
        # A diagnostic -run targeting only TestCluster naturally excludes the
        # ordinary tests. In a full run they execute once, even if Ginkgo fails.
        ordinary = subprocess.run([
            binary, *forwarded, f"-test.skip={pattern}",
        ], check=False).returncode
    return status or ordinary


if __name__ == "__main__":
    sys.exit(run(sys.argv[1], sys.argv[2:]))
