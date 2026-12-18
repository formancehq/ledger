"""Run light Cluster E2E with process isolation and all ordinary Go tests."""

import argparse
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def run(root, processes, seed, *, business=False):
    # Fail before compilation if the local Nix shell's tools are unavailable.
    bash = shutil.which("bash")
    ginkgo = shutil.which("ginkgo")
    if not bash or not ginkgo:
        raise RuntimeError("bash and ginkgo are required; use the default Nix development shell")
    build = root / "build"
    build.mkdir(exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix="e2e-cluster-local-", dir=build))
    binary = directory / "cluster-real.test"
    wrapper = directory / "cluster.test"
    print(f"Cluster run artifacts: {directory}", flush=True)
    try:
        business_status = 0
        if business:
            business_status = subprocess.run([
                "go", "test", "-race", "-tags", "e2e", "-p", "1",
                "./tests/e2e/business/...", "-timeout", "20m",
            ], cwd=root, check=False).returncode
        status = subprocess.run([
            "go", "test", "-c", "-race", "-tags", "e2e", "-p", "1",
            "-o", str(binary), "./tests/e2e/cluster",
        ], cwd=root, check=False).returncode
        if status:
            return business_status or status
        # Ginkgo runs a precompiled binary from its directory. Keep fixture
        # relative paths identical to go test, with artifacts under build/.
        wrapper.write_text(
            f"#!{bash}\nset -euo pipefail\n"
            f"cd {shlex.quote(str(root / 'tests/e2e/cluster'))}\n"
            f"exec {shlex.quote(str(binary))} \"$@\"\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o755)
        command = [
            # A spec still running after 3m reports where it is blocked.
            ginkgo, f"--procs={processes}", "--timeout=20m",
            "--poll-progress-after=3m", "--poll-progress-interval=1m", "--fail-on-empty",
            f"--json-report={directory / 'ginkgo.json'}",
        ]
        if seed:
            command.append(f"--seed={seed}")
        status = subprocess.run(command + [
            str(wrapper), "--", "-test.run=^TestCluster$", "-test.count=1",
        ], cwd=root, check=False).returncode
        # Ordinary tests run exactly once, including future additions. Preserve
        # an earlier Ginkgo failure even if these pass; never retry implicitly.
        ordinary_status = subprocess.run([
            str(wrapper), "-test.skip=^TestCluster$", "-test.count=1",
            "-test.v", "-test.timeout=20m",
        ], cwd=root, check=False).returncode
        return business_status or status or ordinary_status
    finally:
        wrapper.unlink(missing_ok=True)
        binary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--processes", type=positive_int, default=2)
    parser.add_argument("--seed", default="", help="Ginkgo seed; empty uses a generated seed")
    parser.add_argument("--business", action="store_true", help="also run the light Business suite")
    args = parser.parse_args()
    # agent-just may load this runner from a trusted tool worktree while tests
    # execute against another reviewed worktree.
    return run(Path.cwd().resolve(), args.processes, args.seed, business=args.business)


if __name__ == "__main__":
    raise SystemExit(main())
