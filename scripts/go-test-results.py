"""Capture Go test outcomes and report failures that pass on a later CI attempt."""

import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def capture(suite, command):
    report_dir = os.environ.get("GO_TEST_REPORT_DIR")
    if not report_dir:
        os.execvp(command[0], command)

    report_path = Path(report_dir) / f"{suite}.jsonl"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    # Force a fresh execution so a cached pass cannot count as a recovery.
    test_index = command.index("test")
    command[test_index + 1:test_index + 1] = ["-json", "-count=1"]
    status, failed = record(report_path, command)
    if status == 1 and failed and os.environ.get("GO_TEST_RETRY") == "1":
        print(f"Retrying failed Go test groups in {len(failed)} package(s) for {suite}.", flush=True)
        try:
            retry_report = report_path.with_suffix(".retry.jsonl")
            retry_report.write_text("", encoding="utf-8")
            with tempfile.TemporaryDirectory() as retry_dir:
                for retry_command, retry_env in retry_invocations(command, failed, retry_dir):
                    retry_status, _ = record(retry_report, retry_command, retry_env, append=True)
                    print(f"Go test retry exited with {retry_status}; original exit status: {status}.", flush=True)
        except (OSError, ValueError) as err:
            print(f"Could not record Go test retry: {err}", file=sys.stderr)
    return status


def retry_invocations(command, failed, coverage_dir):
    start = command.index("test") + 1
    end = command.index("-args") if "-args" in command else len(command)
    # The recorded recipes pass repository-relative package targets. Keep
    # their Go flags (including the timeout) and replace only those targets.
    flags = [arg for arg in command[start:end] if arg != "." and not arg.startswith(("./", "../"))]
    if len(flags) == end - start:
        raise ValueError("the Go test command has no relative package targets")
    test_args = command[end:]
    env = os.environ.copy()
    if "GO_TEST_COVERAGE_DIR" in env:
        # Never merge counters from the diagnostic run into primary coverage.
        env["GO_TEST_COVERAGE_DIR"] = coverage_dir
        test_args = [
            f"-test.gocoverdir={coverage_dir}" if arg.startswith("-test.gocoverdir=") else arg
            for arg in test_args
        ]
    # Group packages only when they need exactly the same top-level tests.
    # Go's -run splits on slash; the parent must run to reach named subtests.
    package_groups = defaultdict(list)
    for package, names in sorted(failed.items()):
        package_groups[tuple(sorted(names))].append(package)
    for tests, packages in package_groups.items():
        names = "|".join(re.sub(r"([.\^$*+?{}\[\]\\|()])", r"\\\1", name) for name in tests)
        yield command[:start] + flags + [f"-run=^({names})$"] + packages + test_args, env


def record(report_path, command, env=None, *, append=False):
    failed = defaultdict(set)
    logs = {}
    with report_path.open("a" if append else "w", encoding="utf-8") as report, subprocess.Popen(
        command, env=env, stdout=subprocess.PIPE, text=True, encoding="utf-8", errors="replace"
    ) as process:
        try:
            for line in process.stdout:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    print(line, end="", flush=True)
                    continue
                package = event.get("Package")
                test = event.get("Test")
                action = event.get("Action")
                output = event.get("Output")
                if test and action in {"pass", "fail", "skip"}:
                    report.write(json.dumps([package, test, action]) + "\n")
                    report.flush()
                    if action == "fail" and package:
                        failed[package].add(test.split("/", 1)[0])
                if not package:
                    if output:
                        print(output, end="", flush=True)
                elif output:
                    # Keep diagnostic output for failing packages, without
                    # flooding successful jobs with verbose test logs.
                    if package not in logs:
                        logs[package] = tempfile.TemporaryFile(mode="w+t", encoding="utf-8")
                    logs[package].write(output)
                    if not test and output.startswith(("ok  \t", "?   \t")):
                        print(output, end="", flush=True)
                elif not test and action in {"fail", "pass", "skip"} and package in logs:
                    with logs.pop(package) as log:
                        if action == "fail":
                            print_log(log)
        finally:
            # Go may exit without a terminal package event if it is killed.
            for log in logs.values():
                with log:
                    print_log(log)
    status = process.returncode if process.returncode >= 0 else 128 - process.returncode
    return status, failed


def print_log(log):
    log.seek(0)
    for line in log:
        print(line, end="")
    sys.stdout.flush()


def compare(directory, current_attempt):
    results = defaultdict(lambda: defaultdict(set))
    for artifact in sorted(directory.glob("go-test-results-*")):
        name = re.fullmatch(r"go-test-results-([\w-]+)-attempt-(\d+)", artifact.name)
        if not name or not artifact.is_dir():
            continue
        job, attempt = name[1], int(name[2])
        if not 1 <= attempt <= current_attempt:
            continue
        for report in sorted(artifact.glob("*.jsonl")):
            retry = report.stem.endswith(".retry")
            suite = report.stem.removesuffix(".retry")
            with report.open(encoding="utf-8") as stream:
                for line in stream:
                    package, test, outcome = json.loads(line)
                    if package and test and outcome in {"fail", "pass", "skip"}:
                        results[job, suite, package, test][attempt, retry].add(outcome)

    recovered = []
    for identity, attempts in sorted(results.items()):
        failed_attempt = None
        for attempt, outcomes in sorted(attempts.items()):
            if outcomes == {"fail"} and failed_attempt is None:
                failed_attempt = attempt
            if outcomes == {"pass"} and failed_attempt is not None:
                recovered.append((*identity, failed_attempt, attempt))
                break
    return recovered, any(len(attempts) > 1 for attempts in results.values())


def markdown(directory, current_attempt):
    recovered, comparable = compare(directory, current_attempt)
    lines = ["## Flaky Go tests", ""]
    if not comparable:
        return "\n".join(lines + ["No matching test outcomes were available across executions."])
    if not recovered:
        return "\n".join(lines + ["No test failed and then passed on a later execution of this run."])
    lines += [f"{len(recovered)} test(s) failed and passed on a later execution.", "", "```text"]
    for job, suite, package, test, failed, passed in recovered[:100]:
        label = f"{job} / {suite}: {package}::{test}"
        # Treat artifact content as data, including Markdown fences and newlines.
        label = re.sub(r"[^ -~]|`", "?", label)[:500]
        lines.append(f"{label} (attempt {execution_label(failed)} → {execution_label(passed)})")
    lines.append("```")
    if len(recovered) > 100:
        lines += ["", "Showing the first 100 matches. See test result artifacts for the full data."]
    return "\n".join(lines)


def execution_label(execution):
    attempt, retry = execution
    return f"{attempt} (automatic retry)" if retry else str(attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    runner = modes.add_parser("capture")
    runner.add_argument("suite")
    runner.add_argument("command", nargs=argparse.REMAINDER)
    reporter = modes.add_parser("report")
    reporter.add_argument("directory", type=Path)
    reporter.add_argument("attempt", type=int)
    args = parser.parse_args()
    if args.mode == "capture":
        return capture(args.suite, args.command)
    print(markdown(args.directory, args.attempt))
    return 0


if __name__ == "__main__":
    sys.exit(main())
