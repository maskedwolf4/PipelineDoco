"""Decides whether a run is healthy."""

import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date
from statistics import fmean, median
from uuid import uuid4

from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    Metric,
    NodeResult,
    RelationDiff,
    RunOutput,
    SchemaSnapshot,
)
from pipelinedoco.core.metrics import number, total_differences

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

# Measured on the clean month, each day against the median day:
# fares 0.95 to 1.11 times as high, 0.69 to 1.15 times as many trips.
LOWEST, HIGHEST = 0.5, 2.0
# Clean: a week differs at most 0.042 from the month. A clock that is 5 hours off: at least 0.28.
# One day is too short: New Year's Day alone has 0.283.
SHAPE_LIMIT = 0.15
SHAPE_DAYS = 7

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


def _loud(failures: list[NodeResult]) -> tuple[FailureKind, str, str]:
    main = next((f for f in failures if f.kind == "model"), failures[0])
    error_text = main.message
    if main.sample:
        error_text += f"\n\nFirst rows:\n{main.sample}"
    others = [f.node for f in failures if f is not main]
    if others:
        error_text += f"\n\nAlso failed: {', '.join(others)}"
    return _failure_kind(main), main.node, error_text


def _by_day(metrics: Sequence[Metric]) -> dict[tuple[str, str], dict[date, float]]:
    """Daily values of the days with a file. A time shift creates a small extra day."""
    delivered = {
        m.batch_date for m in metrics if (m.model, m.metric) == ("raw.trips", "trip_count")
    }
    days: dict[tuple[str, str], dict[date, float]] = defaultdict(dict)
    for m in metrics:
        if m.batch_date and m.batch_date in delivered:
            days[m.model, m.metric][m.batch_date] = m.value
    return days


def _unusual_day(metrics: Sequence[Metric], history: Sequence[Metric]) -> str | None:
    now, before = _by_day(metrics), _by_day(history)
    for key in (("stg_trips", "median_fare"), ("raw.trips", "trip_count")):
        if not before[key]:
            continue
        usual = median(before[key].values())
        wrong = {
            day: value
            for day, value in sorted(now[key].items())
            if not LOWEST * usual <= value <= HIGHEST * usual
        }
        if wrong:
            day, value = next(iter(wrong.items()))
            return (
                f"{key[1]} of {key[0]} is {number(value)} on {day}, usually {number(usual)}. "
                f"{len(wrong)} of {len(now[key])} days are below half or above double that"
            )
    return None


def _hour_shares(metrics: Sequence[Metric]) -> list[list[float]]:
    """The share of trips in each hour, one list per day."""
    days = _by_day(metrics)
    hours = [days["stg_trips", f"hour_share_{hour:02}"] for hour in range(24)]
    return [[hour[day] for hour in hours] for day in sorted(hours[0])]


def _mean(days: list[list[float]]) -> list[float]:
    return [fmean(shares) for shares in zip(*days, strict=True)]


def _distance(one: list[float], other: list[float]) -> float:
    """The share of trips that would have to move to another hour to make both equal."""
    return sum(abs(a - b) for a, b in zip(one, other, strict=True)) / 2


def _changed_shape(metrics: Sequence[Metric], history: Sequence[Metric]) -> str | None:
    days, before = _hour_shares(metrics), _hour_shares(history)
    if len(days) < SHAPE_DAYS or not before:
        return None
    usual = _mean(before)
    weeks = [_mean(days[n : n + SHAPE_DAYS]) for n in range(len(days) - SHAPE_DAYS + 1)]
    # The first week over the limit may be only partly shifted, which gives a wrong offset.
    worst = max(weeks, key=lambda week: _distance(week, usual))
    if _distance(worst, usual) <= SHAPE_LIMIT:
        return None
    offset = min(range(-11, 13), key=lambda n: _distance(worst, usual[-n:] + usual[:-n]))
    return (
        f"hour_share of stg_trips has changed: in one week {_distance(worst, usual):.3f} of the "
        f"trips are in other hours than usual, the limit is {SHAPE_LIMIT}. "
        f"Pickup times moved by {offset:+} hours fit best"
    )


def _silent(
    metrics: list[Metric], history: Sequence[Metric]
) -> tuple[FailureKind, str, str] | None:
    """Wrong numbers in a run where every test passed. Our own fault comes before the source's."""
    if differences := total_differences(metrics):
        return FailureKind.SILENT_DRIFT, "fct_daily_revenue", "\n".join(differences)
    # raw.trips: the source changed, not our code. Triage relies on it.
    if text := _unusual_day(metrics, history) or _changed_shape(metrics, history):
        return FailureKind.SILENT_DRIFT, "raw.trips", text
    return None


def detect(
    out: RunOutput, baseline: list[SchemaSnapshot] | None, history: Sequence[Metric] = ()
) -> Incident | None:
    """One incident for a run with failures or wrong numbers.

    `baseline` and `history` hold the schemas and the metrics of the last healthy run.
    """
    found = _loud(out.failures) if out.failures else _silent(out.metrics, history)
    if not found:
        return None
    failure_kind, failed_node, error_text = found
    return Incident(
        id=str(uuid4()),
        run_id=out.run.id,
        failure_kind=failure_kind,
        failed_node=failed_node,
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
