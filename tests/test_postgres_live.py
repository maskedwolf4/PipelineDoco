"""The run store against the real Postgres from `make up`, in a schema of its own."""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from dotenv import dotenv_values

from pipelinedoco.adapters import postgres
from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    Metric,
    NodeResult,
    RelationDiff,
    Run,
    RunOutput,
    RunStatus,
    SchemaSnapshot,
)

pytestmark = pytest.mark.live

START = datetime(2024, 2, 1, 6, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def private_schema(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    example = dotenv_values(Path(__file__).parents[1] / ".env.example")
    url = os.environ.get("POSTGRES_URL") or example["POSTGRES_URL"]
    assert url
    schema = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(url, autocommit=True, connect_timeout=5) as con:
        con.execute(f"create schema {schema}")
        try:
            separator = "&" if "?" in url else "?"
            monkeypatch.setenv("POSTGRES_URL", f"{url}{separator}options=-csearch_path%3D{schema}")
            yield
        finally:
            con.execute("set lock_timeout = '10s'")
            con.execute(f"drop schema {schema} cascade")


def run_output(run_id: str, hour: int, status: RunStatus, fare_column: str) -> RunOutput:
    started = START + timedelta(hours=hour)
    return RunOutput(
        run=Run(
            id=run_id,
            target="duckdb",
            started_at=started,
            finished_at=started + timedelta(minutes=1),
            status=status,
            git_sha="abc123",
        ),
        snapshots=[
            SchemaSnapshot(
                run_id=run_id,
                relation="raw.trips",
                columns={"trip_id": "VARCHAR", fare_column: "DOUBLE"},
            ),
            SchemaSnapshot(run_id=run_id, relation="raw.zones", columns={"LocationID": "BIGINT"}),
        ],
        metrics=[
            Metric(
                run_id=run_id,
                model="raw.trips",
                metric="trip_count",
                value=24,
                batch_date=date(2024, 1, 1),
            )
        ],
        failures=[],
    )


def incident_output(run_id: str, hour: int) -> RunOutput:
    out = run_output(run_id, hour, RunStatus.INCIDENT, "fare_amt")
    failure = NodeResult(node="stg_trips", kind="model", message="Binder Error")
    return out.model_copy(update={"metrics": [], "failures": [failure]})


def incident_for(run_id: str) -> Incident:
    return Incident(
        id=f"incident-{run_id}",
        run_id=run_id,
        failure_kind=FailureKind.MODEL_ERROR,
        failed_node="stg_trips",
        error_text="Binder Error",
        schema_diff={
            "raw.trips": RelationDiff(
                added={"fare_amt": "DOUBLE"}, removed={"fare_amount": "DOUBLE"}
            )
        },
        created_at=START,
    )


def count(table: str) -> int:
    with postgres.connect() as con:
        row = con.execute(f"select count(*) as n from {table}").fetchone()
    assert row is not None
    return int(row[0])


def test_save_and_read_back_baseline() -> None:
    assert postgres.last_healthy_snapshots("duckdb") is None
    out = run_output("run-1", 0, RunStatus.HEALTHY, "fare_amount")

    postgres.save_run(out, None)

    baseline = postgres.last_healthy_snapshots("duckdb")
    assert baseline is not None
    assert sorted(baseline, key=lambda s: s.relation) == out.snapshots
    assert postgres.last_healthy_snapshots("databricks") is None
    assert (count("run_metrics"), count("incidents")) == (1, 0)


def test_baseline_ignores_incident_runs() -> None:
    postgres.save_run(run_output("run-1", 0, RunStatus.HEALTHY, "fare_old"), None)
    postgres.save_run(run_output("run-2", 1, RunStatus.HEALTHY, "fare_amount"), None)
    postgres.save_run(incident_output("run-3", 2), incident_for("run-3"))

    baseline = postgres.last_healthy_snapshots("duckdb")

    assert baseline is not None
    assert {s.run_id for s in baseline} == {"run-2"}
    assert count("incidents") == 1


def test_failed_save_leaves_no_partial_run() -> None:
    # The incident points at a run that does not exist, so its foreign key fails.
    with pytest.raises(psycopg.IntegrityError):
        postgres.save_run(incident_output("run-1", 0), incident_for("no-such-run"))

    assert [count(t) for t in ("pipeline_runs", "schema_snapshots", "incidents")] == [0, 0, 0]


def test_latest_incident_round_trip() -> None:
    assert postgres.latest_incident() is None
    older = incident_for("run-1")
    newer = incident_for("run-2").model_copy(update={"created_at": START + timedelta(hours=1)})
    # The newest is saved first, so returning the last row written would be wrong.
    postgres.save_run(incident_output("run-2", 1), newer)
    postgres.save_run(incident_output("run-1", 0), older)

    row = postgres.latest_incident()

    assert row is not None
    assert Incident.model_validate(row) == newer
