"""The run store against the real Postgres from `make up`, in a schema of its own."""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import psycopg
import pytest
from conftest import CleanBuild
from dotenv import dotenv_values

from pipelinedoco.adapters import dbt, postgres
from pipelinedoco.core.contracts import (
    Diagnosis,
    FailureKind,
    HealResult,
    Incident,
    LlmUsage,
    Metric,
    NodeResult,
    Outcome,
    RelationDiff,
    Run,
    RunOutput,
    RunStatus,
    SchemaSnapshot,
    ValidationResult,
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
            # The timeout makes a lock that is never released fail instead of hang.
            options = f"-csearch_path%3D{schema}%20-clock_timeout%3D5s"
            monkeypatch.setenv("POSTGRES_URL", f"{url}{separator}options={options}")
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


def save_open_incident(run_id: str) -> str:
    incident = incident_for(run_id)
    postgres.save_run(incident_output(run_id, 0), incident)
    return incident.id


def save_healthy(run_id: str, hour: int, values: dict[date | None, float]) -> list[Metric]:
    """A healthy run whose only metrics are these daily fares."""
    metrics = [
        Metric(run_id=run_id, model="fct", metric="fare_total", value=value, batch_date=day)
        for day, value in values.items()
    ]
    out = run_output(run_id, hour, RunStatus.HEALTHY, "fare_amount")
    postgres.save_run(out.model_copy(update={"metrics": metrics}), None)
    return metrics


def spend(incident_id: str | None, cost_usd: float) -> None:
    postgres.save_llm_call(
        incident_id=incident_id,
        step="diagnose",
        provider="groq",
        model="fake-model",
        input_tokens=100,
        output_tokens=20,
        cost_usd=cost_usd,
        latency_ms=350,
        trace_id=None,
    )


def test_incident_by_id() -> None:
    assert postgres.incident("no-such-incident") is None
    postgres.save_run(run_output("run-1", 0, RunStatus.HEALTHY, "fare_amount"), None)
    saved = incident_for("run-1")
    postgres.save_incident(saved)
    postgres.save_incident(saved.model_copy(update={"id": "other", "schema_diff": None}))

    row = postgres.incident(saved.id)

    assert row is not None
    assert Incident.model_validate(row) == saved
    other = postgres.incident("other")
    assert other is not None
    assert other["schema_diff"] is None


def test_baseline_metrics_come_from_the_healthy_run_before() -> None:
    first = save_healthy("run-1", 0, {date(2024, 1, 1): 1.5})
    second = save_healthy("run-2", 1, {date(2024, 1, 1): 2.5, None: 7})
    other_target = run_output("run-3", 2, RunStatus.HEALTHY, "fare_amount")
    databricks = other_target.run.model_copy(update={"target": "databricks"})
    postgres.save_run(other_target.model_copy(update={"run": databricks}), None)
    postgres.save_run(incident_output("run-4", 3), incident_for("run-4"))
    save_healthy("run-5", 4, {date(2024, 1, 1): 9})

    baseline = postgres.baseline_metrics("run-4")

    assert sorted(baseline, key=lambda m: m.value) == second
    assert postgres.baseline_metrics("run-2") == first
    assert postgres.baseline_metrics("run-1") == []


def test_last_healthy_metrics_are_from_the_newest_healthy_run() -> None:
    assert postgres.last_healthy_metrics("duckdb") == []
    # The newest is saved first, so returning the last run written would be wrong.
    newest = save_healthy("run-2", 1, {date(2024, 1, 1): 2.5, None: 7})
    save_healthy("run-1", 0, {date(2024, 1, 1): 1.5})
    other_target = run_output("run-3", 2, RunStatus.HEALTHY, "fare_amount")
    databricks = other_target.run.model_copy(update={"target": "databricks"})
    postgres.save_run(other_target.model_copy(update={"run": databricks}), None)
    # Wrong numbers without an error: this incident has metrics too.
    postgres.save_run(run_output("run-4", 3, RunStatus.INCIDENT, "fare_amount"), None)

    assert sorted(postgres.last_healthy_metrics("duckdb"), key=lambda m: m.value) == newest
    assert postgres.last_healthy_metrics("databricks") == other_target.metrics


def test_unrecorded_incident_is_not_saved(doco_home: Path) -> None:
    from pipelinedoco import pipeline

    # Without this file the load fails, so dbt never starts.
    (doco_home / "landing/trips/2024-01-17.parquet").unlink()

    run, incident = pipeline.run_once(record_incident=False)

    assert run.status == RunStatus.INCIDENT
    assert incident is not None
    assert (count("pipeline_runs"), count("incidents")) == (1, 0)
    assert postgres.incident(incident.id) is None

    _, recorded = pipeline.run_once()

    assert recorded is not None
    assert (count("pipeline_runs"), count("incidents")) == (2, 1)


def test_silent_run_is_never_the_baseline(
    doco_home: Path, clean_build: CleanBuild, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pipelinedoco import pipeline

    factor = 1

    def build(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        shutil.copy(clean_build.db_path, db_path)
        with duckdb.connect(str(db_path)) as con:
            con.execute(
                f"update main.stg_trips set fare_amount = fare_amount * {factor} "
                "where pickup_date = '2024-01-31'"
            )
        return []

    monkeypatch.setattr(dbt, "build", build)
    healthy, no_incident = pipeline.run_once()
    assert (healthy.status, no_incident) == (RunStatus.HEALTHY, None)

    factor = 100
    for _ in range(2):  # the second one must not be compared with the first
        drifted, incident = pipeline.run_once()
        assert incident is not None
        assert (drifted.status, incident.failure_kind) == ("incident", "silent_drift")
        assert {m.run_id for m in postgres.last_healthy_metrics("duckdb")} == {healthy.id}
        assert {m.run_id for m in postgres.baseline_metrics(drifted.id)} == {healthy.id}
    with postgres.connect() as con:
        assert con.execute(
            "select count(distinct run_id) from run_metrics where run_id != %s", [healthy.id]
        ).fetchone() == (2,)

    factor = 1
    again, no_incident = pipeline.run_once()
    assert (again.status, no_incident) == (RunStatus.HEALTHY, None)


def test_recent_metrics_are_totals_per_run() -> None:
    for hour in range(4):
        days = {date(2024, 1, 1): float(hour), date(2024, 1, 2): 10.0}
        save_healthy(f"run-{hour}", hour, days)

    totals = postgres.recent_metrics("run-2", runs=2)

    assert {(row["run_id"], row["model"], row["metric"], row["total"]) for row in totals} == {
        ("run-1", "fct", "fare_total", 11.0),
        ("run-2", "fct", "fare_total", 12.0),
    }
    assert len(totals) == 2
    assert {row["run_id"] for row in postgres.recent_metrics("run-3")} == {
        f"run-{hour}" for hour in range(4)
    }


def test_llm_spend_per_incident_and_per_utc_day(monkeypatch: pytest.MonkeyPatch) -> None:
    # A database clock 14 hours ahead, where the local day is never the UTC day.
    monkeypatch.setenv("PGTZ", "Pacific/Kiritimati")
    assert postgres.llm_spend(None) == (0, 0)
    first, second = save_open_incident("run-1"), save_open_incident("run-2")
    assert postgres.llm_spend(first) == (0, 0)
    midnight = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    for cost, created_at in ((0.01, midnight - timedelta(seconds=1)), (0.02, midnight)):
        spend(first, cost)
        with postgres.connect() as con:
            con.execute(
                "update llm_calls set created_at = %s where cost_usd = %s", [created_at, cost]
            )
    spend(first, 0.04)
    spend(second, 0.08)
    spend(None, 0.16)

    assert postgres.llm_spend(first) == pytest.approx((0.07, 0.30))
    assert postgres.llm_spend(second) == pytest.approx((0.08, 0.30))
    assert postgres.llm_spend(None) == pytest.approx((0, 0.30))


def test_llm_usage_counts_only_this_incident() -> None:
    first, second = save_open_incident("run-1"), save_open_incident("run-2")
    nothing = LlmUsage(requests=0, input_tokens=0, output_tokens=0, cost_usd=0)
    assert postgres.llm_usage(first) == nothing
    spend(first, 0.01)
    spend(first, 0.02)
    spend(second, 0.04)
    spend(None, 0.08)

    usage = postgres.llm_usage(first)

    assert (usage.requests, usage.input_tokens, usage.output_tokens) == (2, 200, 40)
    assert usage.cost_usd == pytest.approx(0.03)
    assert postgres.llm_usage("no-such-incident") == nothing


def test_saving_an_attempt_twice_keeps_one_row() -> None:
    incident_id = save_open_incident("run-1")
    other_id = save_open_incident("run-2")
    diagnosis = Diagnosis(
        cause="A column is gone", evidence_ids=["E1"], confidence=0.5, fix_in_code=True
    )
    failed = ValidationResult(status="failed", stage="build", errors=["Binder Error"])
    passed = ValidationResult(status="passed", metrics_compared=9, base_sha="abc123")

    def save(attempt_no: int, validation: ValidationResult, patch: str | None) -> None:
        postgres.save_attempt(
            incident_id=incident_id,
            attempt_no=attempt_no,
            diagnosis=diagnosis if patch else None,
            patch=patch,
            validation=validation,
            cost_usd=0.01 * attempt_no,
            trace_id="trace-1",
        )

    save(2, failed, None)
    save(1, failed, None)
    save(2, passed, "--- a/x\n+++ b/x\n")

    first, second = postgres.attempts(incident_id)
    assert (first["attempt_no"], first["diagnosis"], first["patch"]) == (1, None, None)
    assert ValidationResult.model_validate(first["validation"]) == failed
    assert (second["attempt_no"], second["patch"]) == (2, "--- a/x\n+++ b/x\n")
    assert Diagnosis.model_validate(second["diagnosis"]) == diagnosis
    assert ValidationResult.model_validate(second["validation"]) == passed
    assert (second["cost_usd"], second["trace_id"]) == (0.02, "trace-1")
    assert postgres.attempts(other_id) == []


@pytest.mark.parametrize(
    ("outcome", "status"),
    [
        (Outcome.PR_OPENED, "fix_proposed"),
        (Outcome.RETRIED_OK, "resolved"),
        (Outcome.ESCALATED, "escalated"),
    ],
)
def test_heal_result_round_trip(outcome: Outcome, status: str) -> None:
    incident_id = save_open_incident("run-1")
    other_id = save_open_incident("run-2")
    assert postgres.heal_result(incident_id) is None
    opened = outcome == Outcome.PR_OPENED
    result = HealResult(
        incident_id=incident_id,
        outcome=outcome,
        validation="passed" if opened else "failed",
        attempts=2,
        cost_usd=0.03,
        confidence=0.8 if opened else None,
        pr_url="/tmp/prs/1.md" if opened else None,
        pr_mode="local",
        llm_mode="mock",
    )

    postgres.save_heal_result(result)

    assert postgres.heal_result(incident_id) == result
    incident, other = postgres.incident(incident_id), postgres.incident(other_id)
    assert incident is not None
    assert other is not None
    assert (incident["status"], other["status"]) == (status, "open")


def test_heal_lock_is_held_per_incident_and_released() -> None:
    # Advisory locks ignore schemas, so these names must not meet a real incident.
    held, free = f"test-{uuid.uuid4()}", f"test-{uuid.uuid4()}"

    def is_locked(incident_id: str) -> bool:
        with postgres.connect() as con:
            row = con.execute(
                "select pg_try_advisory_xact_lock(hashtextextended(%s, 0))", [incident_id]
            ).fetchone()
        assert row is not None
        return not row[0]

    with postgres.heal_lock(held), postgres.heal_lock(free):
        assert (is_locked(held), is_locked(free)) == (True, True)
    assert not is_locked(held)

    with pytest.raises(RuntimeError, match="body failed"), postgres.heal_lock(held):
        assert (is_locked(held), is_locked(free)) == (True, False)
        raise RuntimeError("body failed")
    assert not is_locked(held)
