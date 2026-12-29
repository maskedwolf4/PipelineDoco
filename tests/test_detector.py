"""Turning a failed run into one incident. Everything here is plain data, with no I/O."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import duckdb
import pytest

from pipelinedoco import detector
from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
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


def test_detector_does_not_import_faults() -> None:
    """It must work from what a run leaves behind, not from knowing which fault was injected."""
    assert detector.__file__
    imported = set()
    for path in Path(detector.__file__).parent.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import | ast.ImportFrom):
                module = (getattr(node, "module", None) or "").split(".")
                imported.update(module, *(alias.name.split(".") for alias in node.names))

    assert "contracts" in imported
    assert imported & {"faults", "adapters"} == set()
