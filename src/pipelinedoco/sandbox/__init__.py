"""Tests a patch on a copy of the warehouse. Production and the checkout stay as they are."""

import math
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from pipelinedoco.adapters import dbt, git, warehouse
from pipelinedoco.core.contracts import Metric, Patch, ValidationResult
from pipelinedoco.core.policies.patch import violations

MAX_DIFFERENCES = 20


def validate(patch: Patch, baseline: list[Metric]) -> ValidationResult:
    """Apply, judge, build and measure the patch. `baseline` holds the last healthy metrics."""
    sha = git.head_sha()
    try:
        with git.patched_worktree(patch.diff, sha) as worktree:
            result = _check(worktree, baseline)
    except git.PatchError as exc:
        result = ValidationResult(status="failed", stage="apply", errors=[str(exc)])
    return result.model_copy(update={"base_sha": sha})


def _check(worktree: Path, baseline: list[Metric]) -> ValidationResult:
    changes = git.staged_changes(worktree)
    # Only ordinary files that existed before: a new link could point anywhere.
    after = {
        change.path: (worktree / change.path).read_text(encoding="utf-8")
        for change in changes
        if change.status == "M" and change.new_mode == "100644"
    }
    if errors := violations(changes, after):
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
        except duckdb.Error as exc:  # for example, the patch dropped a column of a mart
            return ValidationResult(status="failed", stage="metrics", errors=[str(exc)])

    # The source may differ from the last healthy run, the models may not.
    expected = [metric for metric in baseline if not metric.model.startswith("raw.")]
    errors = _differences(expected, found)
    return ValidationResult(
        status="failed" if errors else "passed",
        stage="metrics" if errors else None,
        errors=errors[:MAX_DIFFERENCES],
        metrics_compared=len(expected),
    )


def _differences(expected: list[Metric], found: list[Metric]) -> list[str]:
    values = {(metric.model, metric.metric, metric.batch_date): metric.value for metric in found}
    errors = []
    for metric in expected:
        value = values.get((metric.model, metric.metric, metric.batch_date))
        if value is None or not math.isclose(value, metric.value, rel_tol=1e-9, abs_tol=1e-6):
            name = f"{metric.model}.{metric.metric} {metric.batch_date or ''}".strip()
            got = "nothing" if value is None else value
            errors.append(f"{name}: expected {metric.value}, got {got}")
    return errors
