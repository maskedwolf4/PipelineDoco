"""`doco inject`, `scenario` and `incidents`, with the pipeline and the store replaced."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from test_cli_run import replace
from typer.testing import CliRunner

from pipelinedoco.core.contracts import FailureKind, FaultApplied, Incident, Run, RunStatus
from pipelinedoco.entrypoints.cli import app, data
from pipelinedoco.faults import FAULTS

START = datetime(2024, 2, 1, 6, 0, tzinfo=UTC)
INCIDENT = Incident(
    id="incident-1",
    run_id="run-2",
    failure_kind=FailureKind.MODEL_ERROR,
    failed_node="stg_trips",
    error_text="Binder Error",
    schema_diff={},
    created_at=START,
)


def run(status: RunStatus) -> Run:
    return Run(
        id="run-2",
        target="duckdb",
        started_at=START,
        finished_at=START,
        status=status,
        git_sha="abc123",
    )


class Recorder:
    """Stands in for the fault, the reset and the run, and keeps the order of the calls."""

    id = "F01"

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.incident: Incident | None = INCIDENT

    def apply(self, seed: int) -> FaultApplied:
        self.calls.append(f"apply {seed}")
        return FaultApplied(fault=self.id, seed=seed, details={"column": "fare_amount"})

    def revert(self) -> None:
        self.calls.append("revert")

    def reset_all(self) -> Run:
        self.calls.append("reset")
        return run(RunStatus.HEALTHY)

    def run_once(self, target: str = "duckdb") -> tuple[Run, Incident | None]:
        self.calls.append("run")
        return run(RunStatus.INCIDENT if self.incident else RunStatus.HEALTHY), self.incident


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    fake = Recorder()
    monkeypatch.setitem(FAULTS, "F01", fake)
    monkeypatch.setattr(data, "reset_all", fake.reset_all)
    monkeypatch.setattr(data, "run_once", fake.run_once)
    return fake


def test_inject_only_applies_the_fault(recorder: Recorder) -> None:
    result = CliRunner().invoke(app, ["inject", "F01", "--seed", "3", "--json"])

    assert result.exit_code == 0, result.stderr
    assert json.loads(result.stdout) == {
        "fault": "F01",
        "seed": 3,
        "applied": True,
        "details": {"column": "fare_amount"},
    }
    assert recorder.calls == ["apply 3"]


def test_scenario_order_is_reset_inject_run(recorder: Recorder) -> None:
    result = CliRunner().invoke(app, ["scenario", "F01", "--seed", "3", "--json"])

    assert result.exit_code == 0, result.stderr
    # No revert: a later heal needs the fault to be in place.
    assert recorder.calls == ["reset", "apply 3", "run"]


def test_scenario_stops_when_the_reset_is_not_healthy(
    recorder: Recorder, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(data, "reset_all", lambda: run(RunStatus.INCIDENT))

    result = CliRunner().invoke(app, ["scenario", "F01", "--seed", "3", "--json"])

    assert result.exit_code == 1
    assert result.stdout == ""
    [line] = result.stderr.splitlines()
    assert "healthy" in line
    assert recorder.calls == [], "a fault was injected on top of a broken baseline"


@pytest.mark.parametrize("incident", [INCIDENT, None], ids=["incident", "healthy"])
def test_scenario_exits_0_with_incident(recorder: Recorder, incident: Incident | None) -> None:
    recorder.incident = incident

    result = CliRunner().invoke(app, ["scenario", "F01", "--seed", "3", "--json"])

    assert result.exit_code == 0, result.stderr
    assert json.loads(result.stdout) == {
        "fault": "F01",
        "seed": 3,
        "incident_raised": incident is not None,
        "incident_id": incident and "incident-1",
        "failure_kind": incident and "model_error",
        "outcome": None,
        "validation": "not_run",
        "attempts": 0,
    }


@pytest.mark.parametrize("command", ["inject", "scenario"])
def test_unknown_fault_exits_1(recorder: Recorder, command: str) -> None:
    result = CliRunner().invoke(app, [command, "F99", "--seed", "1", "--json"])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "F99" in result.stderr
    assert recorder.calls == [], "the data was reset for a fault that does not exist"


@pytest.mark.parametrize(
    ("changes", "missing"),
    [({}, []), ({"error_text": " ", "schema_diff": None}, ["error_text", "schema_diff"])],
    ids=["complete", "incomplete"],
)
def test_incidents_validate_lists_missing_fields(
    monkeypatch: pytest.MonkeyPatch, changes: dict[str, object], missing: list[str]
) -> None:
    row = INCIDENT.model_dump() | {"failure_kind": "model_error"} | changes
    replace(monkeypatch, "adapters.postgres", "latest_incident", lambda: row)

    result = CliRunner().invoke(app, ["incidents", "--latest", "--validate", "--json"])

    assert result.exit_code == 0, result.stderr
    printed = json.loads(result.stdout)
    assert printed.keys() == {"incident_id", "missing_fields", "incident"}
    assert printed["incident_id"] == "incident-1"
    assert sorted(printed["missing_fields"]) == missing
    assert datetime.fromisoformat(printed["incident"].pop("created_at")) == row.pop("created_at")
    assert printed["incident"] == row


def test_incidents_without_any_incident_exits_1(monkeypatch: pytest.MonkeyPatch) -> None:
    replace(monkeypatch, "adapters.postgres", "latest_incident", lambda: None)

    result = CliRunner().invoke(app, ["incidents", "--latest", "--json"])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "incident" in result.stderr.lower()
