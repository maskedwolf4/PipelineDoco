"""Decides whether a run is healthy."""

import re
from collections.abc import Mapping
from uuid import uuid4

from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    NodeResult,
    RelationDiff,
    RunOutput,
    SchemaSnapshot,
)

LOST_CONNECTION = re.compile(
    r"could not set lock|could not connect"
    r"|connection (error|refused|reset|closed|timed out)|timed out",
    re.IGNORECASE,
)
KINDS = {
    "load": FailureKind.SOURCE_MISSING,
    "model": FailureKind.MODEL_ERROR,
    "test": FailureKind.TEST_FAILURE,
}
REQUIRED = ("run_id", "failure_kind", "failed_node", "error_text", "schema_diff")


def diff_schemas(old: list[SchemaSnapshot], new: list[SchemaSnapshot]) -> dict[str, RelationDiff]:
    """Column changes per relation. Unchanged relations are left out."""
    before = {snapshot.relation: snapshot.columns for snapshot in old}
    diffs = {}
    # A relation only in `old` had no readable files, so its columns are unknown, not removed.
    for snapshot in new:
        was, now = before.get(snapshot.relation, {}), snapshot.columns
        diff = RelationDiff(
            added={name: kind for name, kind in now.items() if name not in was},
            removed={name: kind for name, kind in was.items() if name not in now},
            type_changed={
                name: (was[name], kind)
                for name, kind in now.items()
                if name in was and was[name] != kind
            },
        )
        if diff != RelationDiff():
            diffs[snapshot.relation] = diff
    return diffs


def _failure_kind(failure: NodeResult) -> FailureKind:
    # Row data is untrusted. DuckDB does not escape the values it quotes, so everything after the
    # first quote may be data. A dbt traceback has quotes too, but before the "... Error:" line.
    reason = re.split("['\"]", failure.message.split("Error:", 1)[-1], maxsplit=1)[0]
    if LOST_CONNECTION.search(reason):
        return FailureKind.INFRASTRUCTURE
    return KINDS[failure.kind]


def detect(out: RunOutput, baseline: list[SchemaSnapshot] | None) -> Incident | None:
    """One incident for a run with failures. `baseline` holds the last healthy run's schemas."""
    if not out.failures:
        return None
    main = next((f for f in out.failures if f.kind == "model"), out.failures[0])
    error_text = main.message
    if main.sample:
        error_text += f"\n\nFirst rows:\n{main.sample}"
    others = [f.node for f in out.failures if f is not main]
    if others:
        error_text += f"\n\nAlso failed: {', '.join(others)}"
    return Incident(
        id=str(uuid4()),
        run_id=out.run.id,
        failure_kind=_failure_kind(main),
        failed_node=main.node,
        error_text=error_text,
        schema_diff=None if baseline is None else diff_schemas(baseline, out.snapshots),
        created_at=out.run.finished_at,
    )


def missing_fields(row: Mapping[str, object]) -> list[str]:
    """Required incident fields that are null or blank. An empty schema_diff is an answer."""
    return [
        name
        for name in REQUIRED
        if (value := row.get(name)) is None or (isinstance(value, str) and not value.strip())
    ]
