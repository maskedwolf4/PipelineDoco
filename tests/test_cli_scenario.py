"""`doco inject`, `scenario` and `incidents`, with the pipeline and the store replaced."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from test_cli_run import replace
from typer.testing import CliRunner

from pipelinedoco import agent
from pipelinedoco.adapters import kafka
from pipelinedoco.core.contracts import (
    FailureKind,
    FaultApplied,
    HealResult,
    Incident,
    Outcome,
    PrMode,
    Run,
    RunStatus,
)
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


def test_source_kafka_streams_between_inject_and_run(
    recorder: Recorder, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def through_stream(landing: Path) -> int:
        recorder.calls.append(f"stream {landing.relative_to(tmp_path)}")
        return 1

    monkeypatch.setenv("DOCO_HOME", str(tmp_path))
    monkeypatch.setattr(kafka, "through_stream", through_stream)
    plain = CliRunner().invoke(app, ["scenario", "F01", "--seed", "3", "--json"])
    recorder.calls.clear()

    result = CliRunner().invoke(
        app, ["scenario", "F01", "--seed", "3", "--source", "kafka", "--json"]
    )

    assert result.exit_code == 0, result.stderr
    assert recorder.calls == ["reset", "apply 3", "stream landing", "run"]
    assert result.stdout == plain.stdout


@pytest.mark.parametrize("error", [ConnectionError, ValueError])
def test_source_kafka_that_fails_is_one_line(
    recorder: Recorder, monkeypatch: pytest.MonkeyPatch, error: type[Exception]
) -> None:
    def through_stream(landing: Path) -> int:
        raise error("No Kafka\nbroker")

    monkeypatch.setattr(kafka, "through_stream", through_stream)

    result = CliRunner().invoke(
        app, ["scenario", "F01", "--seed", "3", "--source", "kafka", "--json"]
    )

    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr == "No Kafka broker\n"
    assert recorder.calls == ["reset", "apply 3"], "the files were not streamed, but the run began"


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


class Healer:
    """Stands in for heal(). Its signature allows nothing about the fault to reach the agent."""

    def __init__(self, recorder: Recorder) -> None:
        self.recorder = recorder
        self.result = HealResult(
            incident_id="incident-1",
            outcome=Outcome.ESCALATED,
            validation="failed",
            attempts=3,
            cost_usd=0.0123,
            confidence=0.8,
            pr_url=None,
            pr_mode="local",
            llm_mode="mock",
        )

    def heal(
        self,
        incident_id: str,
        *,
        pr_mode: PrMode = "local",
        force_bad_patch: bool = False,
        triage_down: bool = False,
    ) -> HealResult:
        assert type(incident_id) is str
        self.recorder.calls.append(f"heal {incident_id} {pr_mode} {force_bad_patch} {triage_down}")
        return self.result


@pytest.fixture
def healer(recorder: Recorder, monkeypatch: pytest.MonkeyPatch) -> Healer:
    fake = Healer(recorder)
    monkeypatch.setattr(agent, "heal", fake.heal)
    monkeypatch.setattr(agent, "triage", lambda incident_id: {"source": f"for {incident_id}"})
    return fake


SCENARIO = ["scenario", "F01", "--seed", "3", "--json"]


def test_scenario_heal_merges_the_result(healer: Healer) -> None:
    result = CliRunner().invoke(app, [*SCENARIO, "--heal"])

    assert result.exit_code == 0, result.stderr  # also when the healing gave up
    assert json.loads(result.stdout) == {
        "fault": "F01",
        "seed": 3,
        "incident_raised": True,
        "failure_kind": "model_error",
        "triage": {"source": "for incident-1"},
    } | healer.result.model_dump(mode="json")


@pytest.mark.parametrize(
    ("options", "passed_on"),
    [
        ([], "local False False"),
        (["--pr-mode", "github"], "github False False"),
        (["--pr-mode", "local", "--force-bad-patch"], "local True False"),
        (["--triage-down"], "local False True"),
    ],
    ids=["defaults", "github", "bad-patch", "triage-down"],
)
def test_heal_receives_only_the_incident_id(
    recorder: Recorder, healer: Healer, options: list[str], passed_on: str
) -> None:
    result = CliRunner().invoke(app, [*SCENARIO, "--heal", *options])

    assert result.exit_code == 0, result.stderr
    assert recorder.calls == ["reset", "apply 3", "run", f"heal incident-1 {passed_on}"]


def test_scenario_heal_without_an_incident_heals_nothing(
    recorder: Recorder, healer: Healer
) -> None:
    recorder.incident = None

    plain = CliRunner().invoke(app, SCENARIO)
    healed = CliRunner().invoke(app, [*SCENARIO, "--heal"])

    assert healed.exit_code == 0, healed.stderr
    assert healed.stdout == plain.stdout
    assert recorder.calls == ["reset", "apply 3", "run"] * 2


@pytest.mark.parametrize(
    "options",
    [["--force-bad-patch"], ["--triage-down"], ["--pr-mode", "github"], ["--pr-mode", "local"]],
    ids=["bad-patch", "triage-down", "github", "local"],
)
def test_heal_options_need_heal(recorder: Recorder, healer: Healer, options: list[str]) -> None:
    result = CliRunner().invoke(app, [*SCENARIO, *options])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "--heal" in result.stderr
    assert recorder.calls == [], "the data was reset for a command that makes no sense"


def test_unknown_pr_mode_exits_1(recorder: Recorder, healer: Healer) -> None:
    result = CliRunner().invoke(app, [*SCENARIO, "--heal", "--pr-mode", "gitlab"])

    assert result.exit_code == 1
    assert "gitlab" in result.stderr
    assert recorder.calls == []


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
