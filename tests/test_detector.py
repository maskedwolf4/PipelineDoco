"""Turning a failed run into one incident. Everything here is plain data, with no I/O."""

from __future__ import annotations

import ast
import importlib
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from statistics import median
from typing import Literal

import duckdb
import pytest

from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    Metric,
    NodeResult,
    RelationDiff,
    Run,
    RunOutput,
    SchemaSnapshot,
)
from pipelinedoco.detector import detect, diff_schemas, missing_fields

START = datetime(2024, 2, 1, 6, 0, tzinfo=UTC)
TRIPS = {"trip_id": "VARCHAR", "fare_amount": "DOUBLE"}
LOCKED = (
    'IO Error: Could not set lock on file "/data/warehouse.duckdb": '
    "Conflicting lock is held in /usr/bin/python3.12 (PID 4242)"
)
MODEL_ERROR = NodeResult(
    node="stg_trips",
    kind="model",
    message='Binder Error: Table "t" does not have a column named "fare_amount"',
)
TEST_ERROR = NodeResult(
    node="unique_stg_trips_trip_id",
    kind="test",
    message="Got 5 results, configured to fail if != 0",
)


def snapshots(run_id: str, trips: dict[str, str]) -> list[SchemaSnapshot]:
    return [
        SchemaSnapshot(run_id=run_id, relation="raw.trips", columns=trips),
        SchemaSnapshot(run_id=run_id, relation="raw.zones", columns={"LocationID": "BIGINT"}),
    ]


BASELINE = snapshots("run-1", TRIPS)


def output(*failures: NodeResult, trips: dict[str, str] = TRIPS) -> RunOutput:
    run = Run(id="run-2", target="duckdb", started_at=START, finished_at=START, git_sha="abc123")
    return RunOutput(
        run=run, snapshots=snapshots(run.id, trips), metrics=[], failures=list(failures)
    )


def detected(out: RunOutput, baseline: list[SchemaSnapshot] | None = BASELINE) -> Incident:
    incident = detect(out, baseline)
    assert incident is not None
    return incident


@pytest.mark.parametrize("trips", [TRIPS, TRIPS | {"new_fee": "DOUBLE"}], ids=["same", "added"])
def test_healthy_run_has_no_incident(trips: dict[str, str]) -> None:
    assert detect(output(trips=trips), BASELINE) is None


def test_rename_gives_model_error_with_diff() -> None:
    incident = detected(output(MODEL_ERROR, trips={"trip_id": "VARCHAR", "fare_amt": "DOUBLE"}))

    assert incident.run_id == "run-2"
    assert incident.failure_kind == FailureKind.MODEL_ERROR
    assert incident.failed_node == "stg_trips"
    assert incident.error_text == MODEL_ERROR.message
    # raw.zones did not change, so it is not listed.
    assert incident.schema_diff == {
        "raw.trips": RelationDiff(added={"fare_amt": "DOUBLE"}, removed={"fare_amount": "DOUBLE"})
    }
    assert incident.status == "open"
    assert incident.id
    assert incident.created_at.tzinfo is not None


def test_type_change_is_in_diff() -> None:
    diff = diff_schemas(BASELINE, snapshots("run-2", TRIPS | {"fare_amount": "VARCHAR"}))

    assert diff == {
        "raw.trips": RelationDiff(type_changed={"fare_amount": ("DOUBLE", "VARCHAR")}),
    }


def test_failed_test_gives_test_failure() -> None:
    incident = detected(output(TEST_ERROR))

    assert incident.failure_kind == FailureKind.TEST_FAILURE
    assert incident.failed_node == TEST_ERROR.node
    assert incident.schema_diff == {}
    assert missing_fields(incident.model_dump(mode="json")) == []


@pytest.mark.parametrize(
    "sample",
    [
        "connection timed out",
        "Runtime Error: could not connect to the server",
        "Z146\nIO Error: Could not set lock on file",
    ],
    ids=["timeout", "error-prefix", "second-row"],
)
def test_sample_text_cannot_choose_the_kind(sample: str) -> None:
    """The sample is data from the source, and a retry instead of a fix would hide the problem."""
    failure = TEST_ERROR.model_copy(update={"sample": sample})
    second = NodeResult(node="not_null_stg_trips_trip_id", kind="test", message="Got 1 result")

    incident = detected(output(failure, second))

    assert (incident.failure_kind, incident.failed_node) == ("test_failure", TEST_ERROR.node)
    assert incident.error_text.startswith(TEST_ERROR.message)
    assert sample in incident.error_text
    assert f"Also failed: {second.node}" in incident.error_text


def test_missing_file_gives_source_missing() -> None:
    message = "Daily file 2024-01-17.parquet has not arrived"
    incident = detected(output(NodeResult(node="raw.trips", kind="load", message=message)))

    assert incident.failure_kind == FailureKind.SOURCE_MISSING
    assert (incident.failed_node, incident.error_text) == ("raw.trips", message)


@pytest.mark.parametrize("kind", ["load", "model"])
@pytest.mark.parametrize(
    "message",
    [
        LOCKED,
        "Runtime Error: could not connect to the server",
        "Connection refused",
        "The request timed out",
    ],
    ids=["lock", "connect", "refused", "timeout"],
)
def test_lock_error_gives_infrastructure(kind: Literal["load", "model"], message: str) -> None:
    incident = detected(output(NodeResult(node="warehouse", kind=kind, message=message)))

    assert incident.failure_kind == FailureKind.INFRASTRUCTURE
    assert incident.error_text == message


def test_data_text_does_not_look_like_infrastructure() -> None:
    message = "Conversion Error: Could not convert string 'connection fee' to DECIMAL(12,2)"
    incident = detected(output(NodeResult(node="stg_trips", kind="model", message=message)))

    assert incident.failure_kind == FailureKind.MODEL_ERROR


@pytest.mark.parametrize("sql_type", ["DOUBLE", "DECIMAL(12,2)"])
@pytest.mark.parametrize(
    "value",
    [
        "timed out",
        "connection error",
        "driver's timed out",
        'driver"s timed out',
        "' timed out '",
        "driver's\ntimed out",
        "Error: timed out",
    ],
)
def test_quoted_value_does_not_decide_the_kind(value: str, sql_type: str) -> None:
    """DuckDB quotes a value with ' or " depending on the type, and does not escape it."""
    with duckdb.connect() as con, pytest.raises(duckdb.ConversionException) as error:
        con.execute(f"select cast(v as {sql_type}) from (select ? as v)", [value]).fetchall()
    message = f"Runtime Error in model stg_trips (models/staging/stg_trips.sql)\n  {error.value}"
    assert value in message
    incident = detected(output(NodeResult(node="stg_trips", kind="model", message=message)))

    assert incident.failure_kind == FailureKind.MODEL_ERROR
    assert incident.error_text == message


def test_lock_error_in_a_dbt_traceback_gives_infrastructure() -> None:
    """dbt reports a locked warehouse as a traceback, which has quotes before the reason."""
    message = (
        '  File "/venv/dbt/adapters/duckdb/environments/__init__.py", line 173, in initialize_db\n'
        "    conn = duckdb.connect(creds.path, read_only=False, config=config)\n"
        f"_duckdb.IOException: {LOCKED}"
    )
    incident = detected(output(NodeResult(node="dbt", kind="model", message=message)))

    assert incident.failure_kind == FailureKind.INFRASTRUCTURE


def test_relation_without_a_new_snapshot_is_not_in_diff() -> None:
    """Its files are missing or unreadable, so its columns are unknown, not removed."""
    assert diff_schemas(BASELINE, BASELINE[1:]) == {}


def test_model_failure_wins_over_test_failure() -> None:
    second_model = NodeResult(node="dim_zones", kind="model", message="Catalog Error")
    incident = detected(output(TEST_ERROR, MODEL_ERROR, second_model))

    assert incident.failure_kind == FailureKind.MODEL_ERROR
    assert incident.failed_node == "stg_trips"
    assert incident.error_text.startswith(MODEL_ERROR.message)
    assert incident.error_text.endswith("Also failed: unique_stg_trips_trip_id, dim_zones")


def test_no_baseline_is_reported_as_missing() -> None:
    incident = detected(output(MODEL_ERROR), baseline=None)

    assert incident.schema_diff is None
    assert missing_fields(incident.model_dump(mode="json")) == ["schema_diff"]


@pytest.mark.parametrize("field", ["run_id", "failure_kind", "failed_node", "error_text"])
@pytest.mark.parametrize("value", [None, "", " \n"], ids=["null", "empty", "spaces"])
def test_missing_fields_finds_blank_text(field: str, value: str | None) -> None:
    row = detected(output(MODEL_ERROR)).model_dump(mode="json")

    assert missing_fields(row | {field: value}) == [field]


@pytest.mark.parametrize("name", ["detector", "core.metrics"])
def test_detector_does_not_import_faults(name: str) -> None:
    """It must work from what a run leaves behind, not from knowing which fault was injected."""
    module = importlib.import_module(f"pipelinedoco.{name}")
    assert module.__file__
    imported = set()
    for path in Path(module.__file__).parent.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import | ast.ImportFrom):
                parts = (getattr(node, "module", None) or "").split(".")
                imported.update(parts, *(alias.name.split(".") for alias in node.names))

    assert "contracts" in imported
    assert imported & {"faults", "adapters"} == set()


# Silent failures: every test of the models passes, and only the numbers are wrong.

# Trips per hour from midnight on. New Year's night alone looks like a changed clock.
WORKDAY = (3, 2, 1, 1, 1, 1, 2, 4, 5, 6, 6, 7, 7, 7, 8, 8, 8, 9, 10, 9, 8, 8, 7, 5)
WEEKEND = (7, 6, 4, 3, 1, 1, 1, 2, 3, 5, 6, 7, 8, 8, 8, 8, 8, 8, 8, 7, 6, 6, 6, 6)
NEW_YEAR = (9, 10, 9, 8, 6, 3, 1, 1, 1, 2, 3, 4, 5, 5, 5, 5, 5, 5, 5, 5, 4, 4, 4, 3)
SHAPES = [NEW_YEAR if n == 0 else WEEKEND if n % 7 in (5, 6) else WORKDAY for n in range(31)]
DAYS = [date(2024, 1, 1) + timedelta(days=n) for n in range(31)]
# The spread of the real month: fares 12.1 to 14.2, and 0.69 to 1.16 times the usual trips.
FARES = [(12.8, 12.1, 13.0, 12.5, 14.2, 12.8, 12.8)[n % 7] for n in range(31)]
TRIPS_A_DAY = [(3230, 2240, 3100, 3300, 3750, 3230, 3250)[n % 7] for n in range(31)]

RAW_TRIPS, RAW_FARES = ("raw.trips", "trip_count"), ("raw.trips", "fare_total")
MART_TRIPS, MART_FARES = ("fct_daily_revenue", "trip_count"), ("fct_daily_revenue", "fare_total")
MEDIAN_FARE = ("stg_trips", "median_fare")
Numbers = dict[tuple[str, str], dict[date, float]]


def hour_share(hour: int) -> tuple[str, str]:
    return "stg_trips", f"hour_share_{hour:02}"


def clean_month() -> Numbers:
    fares = [trips * 18.1 for trips in TRIPS_A_DAY]
    daily: dict[tuple[str, str], list[float]] = {
        RAW_TRIPS: list(TRIPS_A_DAY),
        MART_TRIPS: list(TRIPS_A_DAY),
        RAW_FARES: fares,
        MART_FARES: fares,
        MEDIAN_FARE: FARES,
    }
    for hour in range(24):
        daily[hour_share(hour)] = [shape[hour] / sum(shape) for shape in SHAPES]
    return {key: dict(zip(DAYS, values, strict=True)) for key, values in daily.items()}


def shift_hours(month: Numbers, offset: int, days: list[date]) -> None:
    for day in days:
        shares = [month[hour_share(hour)][day] for hour in range(24)]
        for hour in range(24):
            month[hour_share(hour)][day] = shares[(hour - offset) % 24]


def as_metrics(month: Numbers, run_id: str = "run-2") -> list[Metric]:
    return [
        Metric(run_id=run_id, model=model, metric=metric, value=value, batch_date=day)
        for (model, metric), values in month.items()
        for day, value in values.items()
    ]


HISTORY = as_metrics(clean_month(), "run-1")


def judged(
    month: Numbers,
    history: list[Metric] = HISTORY,
    failures: tuple[NodeResult, ...] = (),
    trips: dict[str, str] = TRIPS,
) -> Incident | None:
    out = output(*failures, trips=trips).model_copy(update={"metrics": as_metrics(month)})
    return detect(out, BASELINE, history)


def drift(
    month: Numbers, history: list[Metric] = HISTORY, trips: dict[str, str] = TRIPS
) -> Incident:
    incident = judged(month, history, trips=trips)
    assert incident is not None
    assert incident.failure_kind == FailureKind.SILENT_DRIFT
    assert missing_fields(incident.model_dump(mode="json")) == []
    return incident


def numbers(text: str) -> set[float]:
    """Every number in the text, also when it is written 100,000."""
    return {float(found.replace(",", "")) for found in re.findall(r"\d[\d,]*(?:\.\d+)?", text)}


def distance(one: list[float], other: list[float]) -> float:
    return sum(abs(a - b) for a, b in zip(one, other, strict=True)) / 2


def test_clean_month_is_healthy_against_itself() -> None:
    assert judged(clean_month()) is None


def test_first_of_january_is_no_alarm() -> None:
    """Its own shape is above the limit, so a check per day would raise an alarm every year."""
    month = clean_month()
    usual = [sum(month[hour_share(hour)].values()) / 31 for hour in range(24)]
    first = [month[hour_share(hour)][DAYS[0]] for hour in range(24)]
    assert distance(first, usual) > 0.25

    assert judged(month) is None
    later = {key: {d: v for d, v in days.items() if d != DAYS[0]} for key, days in month.items()}
    assert judged(month, as_metrics(later, "run-1")) is None


def test_silent_checks_need_a_run_without_failures() -> None:
    month = clean_month()
    month[MEDIAN_FARE][DAYS[9]] *= 100

    incident = judged(month, failures=(TEST_ERROR,))

    assert incident is not None
    assert (incident.failure_kind, incident.failed_node) == ("test_failure", TEST_ERROR.node)


def test_fanout_names_both_totals() -> None:
    """One extra zone row on one day is less than one trip in a thousand."""
    month = clean_month()
    raw = sum(month[RAW_TRIPS].values())
    month[MART_TRIPS][DAYS[19]] += 57
    month[MART_FARES][DAYS[19]] += 1031.7

    incident = drift(month)

    assert incident.failed_node == "fct_daily_revenue"
    assert "trip_count" in incident.error_text
    assert {raw, raw + 57} <= numbers(incident.error_text)


def test_wrong_fares_with_the_right_trips_are_detected() -> None:
    month = clean_month()
    month[MART_FARES][DAYS[30]] -= 5

    incident = drift(month)

    assert incident.failed_node == "fct_daily_revenue"
    assert "fare_total" in incident.error_text


def test_total_differences_compares_the_whole_month() -> None:
    from pipelinedoco.core.metrics import total_differences

    month = clean_month()
    # Another order of the same numbers has another rounding error.
    assert total_differences(as_metrics(month)[::-1]) == []
    # A time shift moves trips to the next day, which loses none.
    for key in (MART_TRIPS, MART_FARES):
        month[key][DAYS[3]] -= 100
        month[key][DAYS[4]] += 100
    assert total_differences(as_metrics(month)) == []

    month[MART_TRIPS][DAYS[4]] += 1
    month[MART_FARES][DAYS[4]] += 0.01
    trips, fares = total_differences(as_metrics(month))
    assert "trip_count" in trips
    assert "fare_total" in fares


def test_missing_raw_total_is_skipped() -> None:
    """After F01 and F02 the raw fare cannot be added up, and the models can still be right."""
    from pipelinedoco.core.metrics import total_differences

    month = clean_month()
    del month[RAW_FARES]
    assert total_differences(as_metrics(month)) == []
    assert judged(month) is None

    del month[MART_TRIPS]  # an empty mart has lost every trip
    [difference] = total_differences(as_metrics(month))
    assert "trip_count" in difference


def test_total_that_is_no_number_is_a_difference() -> None:
    """A mart with one NaN adds up to NaN, and every comparison with NaN is false."""
    from pipelinedoco.core.metrics import total_differences

    month = clean_month()
    month[MART_FARES][DAYS[4]] = float("nan")

    [difference] = total_differences(as_metrics(month))

    assert "fare_total" in difference
    assert drift(month).failed_node == "fct_daily_revenue"


def test_empty_history_still_checks_totals() -> None:
    month = clean_month()
    month[MEDIAN_FARE][DAYS[9]] *= 100
    assert judged(month, []) is None

    month[MART_TRIPS][DAYS[9]] *= 2
    assert drift(month, []).failed_node == "fct_daily_revenue"


def test_cents_are_detected_from_one_day() -> None:
    month = clean_month()
    month[MEDIAN_FARE][DAYS[30]] = 1310

    incident = drift(month, trips=TRIPS | {"new_fee": "DOUBLE"})

    assert incident.failed_node == "raw.trips"
    assert "median_fare" in incident.error_text
    assert str(DAYS[30]) in incident.error_text
    assert {median(FARES), 1310} <= numbers(incident.error_text)
    assert incident.schema_diff == {"raw.trips": RelationDiff(added={"new_fee": "DOUBLE"})}


@pytest.mark.parametrize("key", [MEDIAN_FARE, RAW_TRIPS], ids=["fare", "trips"])
@pytest.mark.parametrize(
    ("factor", "alarm"), [(0.45, True), (0.55, False), (1.9, False), (2.1, True)]
)
def test_history_allows_half_to_double(key: tuple[str, str], factor: float, alarm: bool) -> None:
    month = clean_month()
    usual = median(month[key].values())
    month[key][DAYS[12]] = usual * factor
    if key == RAW_TRIPS:  # so that the totals are equal
        month[MART_TRIPS][DAYS[12]] = usual * factor

    incident = judged(month)

    assert (incident is not None) == alarm
    if incident:
        assert (incident.failure_kind, incident.failed_node) == ("silent_drift", "raw.trips")
        assert key[1] in incident.error_text


@pytest.mark.parametrize("offset", [5, 8])
@pytest.mark.parametrize("days", [DAYS[17:], DAYS[10:17]], ids=["from-day-18", "one-week"])
def test_shift_is_detected_with_offset(offset: int, days: list[date]) -> None:
    month = clean_month()
    shift_hours(month, offset, days)

    incident = drift(month)

    assert incident.failed_node == "raw.trips"
    assert "hour_share" in incident.error_text
    assert re.search(rf"\+{offset}\b", incident.error_text), incident.error_text
    found = numbers(incident.error_text)
    assert 0.15 in found, "the limit is missing"
    assert any(0.15 < number < 1 for number in found), "the measured distance is missing"


def test_too_few_days_have_no_shape() -> None:
    month = clean_month()
    shift_hours(month, 5, DAYS)
    week = {key: {d: v for d, v in days.items() if d in DAYS[:6]} for key, days in month.items()}

    assert judged(week) is None


def test_our_own_fault_is_reported_before_the_source() -> None:
    """Both can be true. The totals come first, then the history, then the shape of the day."""
    month = clean_month()
    shift_hours(month, 5, DAYS)
    month[MEDIAN_FARE][DAYS[9]] *= 100
    assert "median_fare" in drift(month).error_text

    month[MART_TRIPS][DAYS[9]] += 1
    assert drift(month).failed_node == "fct_daily_revenue"
