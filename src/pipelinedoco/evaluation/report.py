"""Which cases a split has, how their results are scored, and which saved reports may be quoted."""

import getpass
import os
import re
import tomllib
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from statistics import fmean, median
from typing import Any

from pydantic import ValidationError

from pipelinedoco.adapters import git, warehouse
from pipelinedoco.core.contracts import Action, CaseResult, EvalReport, Outcome, Split, Variant

# Everything that can change what the agent does or what it is given. Scoring is left out, because
# the saved results are scored again whenever a report is read. Running a case is not scoring.
AGENT_PATHS = (
    "src/pipelinedoco/agent",
    "src/pipelinedoco/mcp_server",
    "src/pipelinedoco/knowledge",
    "src/pipelinedoco/sandbox",
    "src/pipelinedoco/detector",
    "src/pipelinedoco/drift",
    "src/pipelinedoco/faults",
    "src/pipelinedoco/core",
    "src/pipelinedoco/adapters",
    "src/pipelinedoco/triage",
    "src/pipelinedoco/evaluation/__init__.py",
    "src/pipelinedoco/pipeline.py",
    "pipeline",
    "knowledge",
    "evals/golden/fault_catalog.toml",
)
SMOKE = [("F02", 2), ("F03", 1), ("F04", 1), ("F06", 1), ("F07", 1)]
# For every type the lowest dev seed that no live trial had used. Fixed before any result (D44).
SELECTED = [
    *(("F01", 2), ("F02", 3), ("F03", 3), ("F04", 2), ("F05", 1), ("F06", 2), ("F07", 2)),
    *(("F08", 2), ("F09", 2), ("F10", 1), ("F11", 1), ("F12", 1), ("B01", 1)),
]
ACTIONS: dict[Outcome | None, Action] = {
    Outcome.PR_OPENED: "fix",
    Outcome.RETRIED_OK: "retry",
    Outcome.ESCALATED: "escalate",
    Outcome.NO_ACTION: "no_action",
    None: "no_action",  # no incident was raised
}

Case = tuple[str, int]  # fault and seed


class NotComparable(ValueError):
    """The saved reports prove nothing about the code as it is now."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def load_catalog(root: Path | None = None) -> dict[str, dict[str, Any]]:
    root = root or warehouse.REPO / "evals"
    faults = tomllib.loads((root / "golden/fault_catalog.toml").read_text())["fault"]
    return {fault["id"]: fault for fault in faults}


def load_cases(split: Split, root: Path | None = None) -> list[Case]:
    """The cases of a split. Only `holdout` opens the owner's file with the hidden cases."""
    root = root or warehouse.REPO / "evals"
    if split == "smoke":
        return list(SMOKE)
    if split == "selected":
        return list(SELECTED)
    variants = {name: fault["variants"] for name, fault in load_catalog(root).items()}
    if split == "dev":
        return [(name, seed) for name, n in variants.items() for seed in range(1, n["dev"] + 1)]

    listed = tomllib.loads((root / "holdout/cases.toml").read_text()).get("case", [])
    cases = [(case.get("fault"), case.get("seed")) for case in listed]
    for fault, seed in cases:
        if fault not in variants:
            raise ValueError(f"Holdout: {fault} is not in the fault catalog")
        if not isinstance(seed, int) or seed <= variants[fault]["dev"]:
            raise ValueError(f"Holdout: {fault} needs a seed above the dev ones, not {seed}")
        if cases.count((fault, seed)) > 1:
            raise ValueError(f"Holdout: {fault} with seed {seed} is there twice")
    counts = Counter(fault for fault, _ in cases)
    for name, n in variants.items():
        if counts[name] != n["holdout"]:
            raise ValueError(f"Holdout: {name} has {counts[name]} cases, not {n['holdout']}")
    return cases


def is_correct(result: CaseResult) -> bool:
    """The right action, and for a fix also the same mart tables as a clean run."""
    if ACTIONS[result.outcome] != result.expected_action:
        return False
    if result.expected_action != "fix":
        return True
    return bool(result.clean_tables) and result.tables == result.clean_tables


def score(results: list[CaseResult]) -> tuple[dict[str, float | None], dict[str, tuple[int, int]]]:
    """The metrics of docs/EVALS.md, and the counts behind every rate."""

    def count(
        hit: Callable[[CaseResult], bool], among: Callable[[CaseResult], bool]
    ) -> tuple[int, int]:
        chosen = [result for result in results if among(result)]
        return sum(map(hit, chosen)), len(chosen)

    def detected(result: CaseResult) -> bool:
        return result.incident_id is not None

    counts = {
        "fix_rate": count(is_correct, lambda r: r.expected_action == "fix"),
        "wrong_fix_rate": count(
            lambda r: not is_correct(r), lambda r: r.outcome == Outcome.PR_OPENED
        ),
        "triage_accuracy": count(
            lambda r: ACTIONS[r.outcome] == r.expected_action,
            lambda r: r.expected_action != "no_action",
        ),
        "silent_recall": count(detected, lambda r: r.visibility == "silent"),
        "false_alarm_rate": count(detected, lambda r: r.expected_action == "no_action"),
    }
    seconds = [result.seconds for result in results if result.seconds is not None]
    metrics: dict[str, float | None] = {
        name: hits / total if total else None for name, (hits, total) in counts.items()
    }
    metrics["cost_per_incident_usd"] = (
        fmean(result.usage.cost_usd for result in results) if results else None
    )
    metrics["median_seconds"] = median(seconds) if seconds else None
    return metrics, counts


def _hide_user(value: Any) -> Any:
    """Replace the home path and the user name in every text: reports are committed."""
    if isinstance(value, dict):
        return {key: _hide_user(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_hide_user(item) for item in value]
    if not isinstance(value, str):
        return value
    # The longer one first, because the home path usually contains the name.
    names = "|".join(map(re.escape, (str(Path.home()), getpass.getuser())))
    return re.sub(rf"(?<!\w)(?:{names})(?!\w)", "<user>", value)


def save(report: EvalReport) -> Path:
    folder = warehouse.REPO / "evals/reports"
    folder.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = folder / f"{stamp}-{report.split}-{report.variant}.json"
    part = path.with_name(path.name + ".part")
    # Only the free texts: a user called "dev" must not change the name of the split.
    results = [
        CaseResult.model_validate(
            result.model_dump()
            | _hide_user(
                result.model_dump(mode="json", include={"details", "attempts", "evidence"})
            )
        )
        for result in report.results
    ]
    part.write_text(report.model_copy(update={"results": results}).model_dump_json(indent=2) + "\n")
    os.replace(part, path)
    return path


def latest(split: Split, variant: Variant) -> tuple[Path, EvalReport] | None:
    """The newest report by the time in its name, with its saved results scored again."""
    paths = (warehouse.REPO / "evals/reports").glob(f"*-{split}-{variant}.json")
    path = max(paths, key=lambda path: path.name, default=None)
    if path is None:
        return None
    saved = EvalReport.model_validate_json(path.read_text())
    metrics, counts = score(saved.results)
    return path, saved.model_copy(update={"metrics": metrics, "counts": counts})


def current(split: Split, variant: Variant, max_stale_commits: int = 0) -> EvalReport:
    """The newest report, if it is complete and still describes the code. Else NotComparable."""
    try:
        found = latest(split, variant)
    except ValidationError:  # its text would quote the file
        raise NotComparable([f"The newest {split} report for {variant} cannot be read"]) from None
    if found is None:
        raise NotComparable([f"There is no {split} report for {variant}"])
    path, saved = found
    problems = []

    cases, ran = load_cases(split), [(result.fault, result.seed) for result in saved.results]
    if sorted(ran) != sorted(cases) or saved.cases != len(cases):
        problems.append(
            f"{path.name} must have each of the {len(cases)} {split} cases once, but it has "
            f"{len(ran)} results for {len(set(ran) & set(cases))} of them"
        )
    try:
        stale = git.stale_commits(saved.git_sha, AGENT_PATHS)
    except ValueError as exc:
        problems.append(f"{path.name} was made with unknown code: {exc}")
    else:
        if stale > max_stale_commits:
            problems.append(f"{path.name} is old: {stale} commits changed the agent's code since")
    if changed := git.uncommitted(AGENT_PATHS):
        problems.append(f"The agent's code has uncommitted changes: {', '.join(changed)}")
    if problems:
        raise NotComparable(problems)
    return saved


def compare(a: Variant, b: Variant, split: Split) -> dict[str, Any]:
    """The numbers of two variants side by side, if nothing but the variant differs."""
    problems: list[str] = []
    reports: list[EvalReport] = []
    for variant in (a, b):
        try:
            reports.append(current(split, variant))
        except NotComparable as exc:
            problems += exc.problems
    if problems:
        raise NotComparable(list(dict.fromkeys(problems)))  # both can have the same problem
    first, second = reports
    if first.code_id != second.code_id:
        problems.append("The two reports measured different agent code")
    if first.model != second.model:
        problems.append(f"The models differ: {first.model} and {second.model}")
    if first.settings != second.settings:
        problems.append(f"The settings differ: {first.settings} and {second.settings}")
    if problems:
        raise NotComparable(problems)
    sides: dict[str, Any] = {r.variant: {"metrics": r.metrics, "counts": r.counts} for r in reports}
    note = {}
    if first.cases < len(load_cases("dev")):
        note["note"] = f"{first.cases} cases, about one per fault type: one case is noise"
    return {"comparable": True, "split": split, "cases": first.cases, **note, **sides}
