#!/usr/bin/env python3
"""Run the acceptance cases for one phase and print a result table.

Needs Python 3.11 or newer and nothing else. Owner only: coding agents must not
change this file, because it decides whether a phase is finished.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CASES_FILE = ROOT / "docs" / "phases" / "cases.toml"
ENV_FILE = ROOT / ".env"
TAIL_LINES = 15


@dataclass
class Result:
    status: str  # PASS, FAIL, SKIP or MANUAL
    detail: str = ""


def read_env_file() -> dict[str, str]:
    values: dict[str, str] = {}
    if not ENV_FILE.exists():
        return values
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        values[name.removeprefix("export ").strip()] = value.strip().strip("'\"")
    return values


def mask(text: str, env: dict[str, str]) -> str:
    """Hide .env values so that a failing command cannot print a secret."""
    for value in sorted(env.values(), key=len, reverse=True):
        if len(value) >= 8:
            text = text.replace(value, "[hidden]")
    return text


def run_case(case: dict, env_file: dict[str, str], timeout: int) -> Result:
    if case.get("manual"):
        return Result("MANUAL", "You check this one yourself.")

    env = {**env_file, **os.environ}
    missing = [name for name in case.get("needs_env", []) if not env.get(name)]
    if missing:
        status = "FAIL" if case.get("blocking", True) else "SKIP"
        return Result(status, "Not set: " + ", ".join(missing))

    try:
        done = subprocess.run(
            case["command"],
            shell=True,
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return Result("FAIL", f"No result after {timeout} seconds.")

    problems = []
    expected_exit = case.get("expect_exit", 0)
    if done.returncode != expected_exit:
        problems.append(f"Exit code {done.returncode}, expected {expected_exit}.")
    for pattern in case.get("expect", []):
        if not re.search(pattern, done.stdout):
            problems.append(f"Not found in stdout: {pattern}")
    if not problems:
        return Result("PASS")

    output = (done.stdout.rstrip() + "\n" + done.stderr.rstrip()).strip()
    tail = "\n".join(output.splitlines()[-TAIL_LINES:])
    if tail:
        problems.append("Last output:\n" + mask(tail, env_file))
    return Result("FAIL", "\n".join(problems))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", type=int, required=True, choices=range(1, 6))
    parser.add_argument("--case", help="Run a single case, for example P1-2")
    parser.add_argument("--timeout", type=int, default=600, help="Seconds per case")
    args = parser.parse_args()

    cases = tomllib.loads(CASES_FILE.read_text(encoding="utf-8"))["case"]
    selected = [c for c in cases if c["phase"] == args.phase]
    if args.case:
        selected = [c for c in selected if c["id"].upper() == args.case.upper()]
        if not selected:
            print(f"No case {args.case} in phase {args.phase}.", file=sys.stderr)
            return 1

    env_file = read_env_file()
    failures: list[tuple[dict, Result]] = []
    blocking_total = blocking_passed = 0

    print(f"{'CASE':<7}{'RESULT':<8}{'BLOCKING':<10}NAME")
    for case in selected:
        blocking = case.get("blocking", True) and not case.get("manual", False)
        result = run_case(case, env_file, args.timeout)
        print(
            f"{case['id']:<7}{result.status:<8}{'yes' if blocking else 'no':<10}{case['name']}",
            flush=True,
        )
        if blocking:
            blocking_total += 1
            blocking_passed += result.status == "PASS"
        if result.status in ("FAIL", "SKIP"):
            failures.append((case, result))

    for case, result in failures:
        print(f"\n--- {case['id']} {result.status}: {case['name']}")
        if "command" in case:
            print(f"$ {case['command']}")
        print(result.detail)

    print()
    if args.case:
        return 0 if not any(r.status == "FAIL" for _, r in failures) else 1
    if blocking_passed == blocking_total:
        print(f"PHASE {args.phase}: ALL BLOCKING CASES PASS")
        return 0
    left = blocking_total - blocking_passed
    print(f"PHASE {args.phase}: NOT FINAL, {left} of {blocking_total} blocking cases left")
    return 1


if __name__ == "__main__":
    sys.exit(main())
