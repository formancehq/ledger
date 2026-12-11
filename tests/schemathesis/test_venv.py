#!/usr/bin/env python3
"""Regression tests for ensure_venv.sh error propagation and stale lock recovery."""

import hashlib
import os
import stat
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

ENSURE_VENV = Path(__file__).resolve().parent / "ensure_venv.sh"


def write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class EnsureVenvTest(unittest.TestCase):
    def make_fake_toolchain(self, tmp: Path) -> tuple[Path, Path, Path, str]:
        fake_bin = tmp / "bin"
        fake_bin.mkdir()
        req = tmp / "requirements.txt"
        req.write_text("schemathesis==4.0.0\n", encoding="utf-8")
        pip_count = tmp / "pip-attempts"
        fail_once_marker = tmp / "pip-fail-once"

        # Fake python3 supports --version and `-m venv <dir>`, creating a minimal
        # venv whose activate prepends its own bin/ containing a controlled pip3.
        fake_python = fake_bin / "python3"
        write_executable(
            fake_python,
            f"""#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "--version" ]]; then
    echo "Python 3.14.0"
    exit 0
fi
if [[ "${{1:-}}" == "-m" && "${{2:-}}" == "venv" ]]; then
    target=$3
    mkdir -p "$target/bin"
    cat >"$target/bin/python3" <<'PY'
#!/usr/bin/env bash
echo "Python 3.14.0"
PY
    chmod +x "$target/bin/python3"
    cat >"$target/bin/pip3" <<'PIP'
#!/usr/bin/env bash
set -euo pipefail
echo attempt >> "{pip_count}"
if [[ -f "{fail_once_marker}" ]]; then
    rm -f "{fail_once_marker}"
    echo "simulated pip failure" >&2
    exit 31
fi
exit 0
PIP
    chmod +x "$target/bin/pip3"
    cat >"$target/bin/activate" <<ACT
export PATH="$target/bin:\\$PATH"
ACT
    exit 0
fi
echo "unexpected python3 invocation: $*" >&2
exit 2
""",
        )

        host_id = f"{fake_python} Python 3.14.0"
        venv_key = hashlib.sha256(
            f"{host_id}\n{req.read_text(encoding='utf-8')}".encode()
        ).hexdigest()
        return fake_bin, req, pip_count, venv_key

    def test_failed_install_does_not_publish_ready_and_retry_succeeds(self) -> None:
        with TemporaryDirectory(prefix="ledger-venv-retry-") as td:
            tmp = Path(td)
            fake_bin, req, pip_count, venv_key = self.make_fake_toolchain(tmp)
            cache_root = tmp / "cache"
            cache_root.mkdir()
            (tmp / "pip-fail-once").write_text("fail\n", encoding="utf-8")

            env = {
                **os.environ,
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "LEDGER_AI_CACHE_ROOT": str(cache_root),
                "SCHEMATHESIS_VENV_LOCK_ATTEMPTS": "20",
                "SCHEMATHESIS_VENV_LOCK_SLEEP": "0.05",
            }

            # Attempt 1: pip3 fails with 31 -> must propagate 31, not create
            # .ledger-ready, leave no temp stamp files, and release the lock.
            first = subprocess.run(
                ["bash", str(ENSURE_VENV), str(req)],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(31, first.returncode, first.stdout + first.stderr)
            venv_dir = cache_root / "schemathesis-venv" / venv_key
            ready_stamp = venv_dir / ".ledger-ready"
            lock_dir = cache_root / "schemathesis-venv" / f".{venv_key}.lock"
            self.assertFalse(ready_stamp.exists(), ".ledger-ready must not exist after failed pip3")
            self.assertEqual([], list(venv_dir.glob(".ledger-ready.*")))
            self.assertFalse(lock_dir.exists(), "lock directory must be released on failure")
            self.assertEqual(1, len(pip_count.read_text(encoding="utf-8").splitlines()))

            # Attempt 2: pip3 succeeds -> must exit 0 and publish exact venv_key.
            second = subprocess.run(
                ["bash", str(ENSURE_VENV), str(req)],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(0, second.returncode, second.stdout + second.stderr)
            self.assertEqual(str(venv_dir), second.stdout.strip())
            self.assertTrue(ready_stamp.is_file())
            self.assertEqual(venv_key, ready_stamp.read_text(encoding="utf-8").strip())
            self.assertEqual([], list(venv_dir.glob(".ledger-ready.*")))
            self.assertFalse(lock_dir.exists())
            self.assertEqual(2, len(pip_count.read_text(encoding="utf-8").splitlines()))

            # Attempt 3: warm cache hit -> does not invoke pip3 again.
            third = subprocess.run(
                ["bash", str(ENSURE_VENV), str(req)],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(0, third.returncode, third.stdout + third.stderr)
            self.assertEqual(str(venv_dir), third.stdout.strip())
            self.assertEqual(2, len(pip_count.read_text(encoding="utf-8").splitlines()))

    def test_stale_lock_with_dead_pid_is_reaped(self) -> None:
        with TemporaryDirectory(prefix="ledger-venv-stale-") as td:
            tmp = Path(td)
            fake_bin, req, _, venv_key = self.make_fake_toolchain(tmp)
            cache_root = tmp / "cache"
            venv_root = cache_root / "schemathesis-venv"
            lock_dir = venv_root / f".{venv_key}.lock"
            lock_dir.mkdir(parents=True)

            # Spawn and reap a short-lived process to get a guaranteed-dead PID.
            proc = subprocess.Popen(["true"])
            proc.wait()
            (lock_dir / "pid").write_text(f"{proc.pid}\n", encoding="utf-8")

            env = {
                **os.environ,
                "PATH": f"{fake_bin}:{os.environ['PATH']}",
                "LEDGER_AI_CACHE_ROOT": str(cache_root),
                "SCHEMATHESIS_VENV_LOCK_ATTEMPTS": "10",
                "SCHEMATHESIS_VENV_LOCK_SLEEP": "0.05",
            }
            result = subprocess.run(
                ["bash", str(ENSURE_VENV), str(req)],
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
            venv_dir = venv_root / venv_key
            self.assertEqual(str(venv_dir), result.stdout.strip())
            self.assertTrue((venv_dir / ".ledger-ready").is_file())
            self.assertFalse(lock_dir.exists())


if __name__ == "__main__":
    unittest.main()
