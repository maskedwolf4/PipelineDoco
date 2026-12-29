"""Tests a patch on a copy of the warehouse. Production and the checkout stay as they are."""

import math
import shutil
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from pipelinedoco.adapters import dbt, git, warehouse
from pipelinedoco.core.contracts import Metric, Patch, ValidationResult
from pipelinedoco.core.metrics import total_differences
from pipelinedoco.core.policies.patch import added_comments, violations

MAX_DIFFERENCES = 20


def validate(patch: Patch, baseline: list[Metric]) -> ValidationResult:
    """Apply, judge, build and measure the patch. `baseline` holds the last healthy metrics."""
    sha = git.head_sha()
    try:
        with git.patched_worktree(patch.diff, sha) as worktree:
            result = _check(worktree, sha, baseline)
    except git.PatchError as exc:
        result = ValidationResult(status="failed", stage="apply", errors=[str(exc)])
    return result.model_copy(update={"base_sha": sha})


def _check(worktree: Path, sha: str, baseline: list[Metric]) -> ValidationResult:
    changes = git.staged_changes(worktree)
    # Only ordinary files that existed before: a new link could point anywhere.
    after = {
        change.path: (worktree / change.path).read_text(encoding="utf-8")
        for change in changes
        if change.status == "M" and change.new_mode == "100644"
    }
    errors = violations(changes, after) or [
        f"{path}: {reason}"
        for path, text in after.items()
        for reason in added_comments(git.show(path, sha), text)
    ]
    if errors:
        return ValidationResult(status="failed", stage="policy", errors=errors)

    with TemporaryDirectory() as tmp:
        copy = Path(tmp) / "warehouse.duckdb"
        production = warehouse.doco_home() / "warehouse.duckdb"
        shutil.copy(production, copy)
        wal = production.with_name("warehouse.duckdb.wal")
        if wal.exists():  # it holds the newest data
            shutil.copy(wal, tmp)
        if failures := dbt.build(worktree / "pipeline", copy, Path(tmp) / "dbt"):
            errors = [f"{failure.node}: {failure.message}" for failure in failures]
            return ValidationResult(status="failed", stage="build", errors=errors)
        try:
            found = warehouse.collect_metrics(copy, "sandbox")
            tables = warehouse.mart_digests(copy)
            errors = total_differences(found)  # needs no healthy run
        # The patch dropped a column of a mart, emptied a table or invented the year 10000.
        except (duckdb.Error, TypeError, ValueError) as exc:
            errors = [f"The patched models cannot be measured: {exc}"]
            return ValidationResult(status="failed", stage="metrics", errors=errors)

    # The source may differ from the last healthy run, the models may not.
    expected = [metric for metric in baseline if not metric.model.startswith("raw.")]
    measured = [metric for metric in found if not metric.model.startswith("raw.")]
    # Every past day must match, and so must the number of days: stricter than "may not change".
    errors += _differences(expected, measured) if expected else []
    return ValidationResult(
        status="failed" if errors else "passed",
        stage="metrics" if errors else None,
        errors=errors[:MAX_DIFFERENCES],
        metrics_compared=len(expected),
        tables={} if errors else tables,
    )


def _differences(expected: list[Metric], found: list[Metric]) -> list[str]:
    """In both directions: a row that the patch invented is as wrong as one that is missing."""
    wanted = {(metric.model, metric.metric, metric.batch_date): metric.value for metric in expected}
    # Lists, because two rows for one day must not hide each other.
    got = defaultdict(list)
    for metric in found:
        got[metric.model, metric.metric, metric.batch_date].append(metric.value)
    errors = []
    for key in wanted | got:  # the expected ones first
        want, values = wanted.get(key, "nothing"), got.get(key, [])
        if (
            isinstance(want, float)
            and len(values) == 1
            and math.isclose(values[0], want, rel_tol=1e-9, abs_tol=1e-6)
        ):
            continue
        model, name, day = key
        label = f"{model}.{name} {day or ''}".strip()
        shown = f"{len(values)} values" if len(values) != 1 else str(values[0])
        if not values:
            shown = "nothing"
        errors.append(f"{label}: expected {want}, got {shown}")
    return errors
