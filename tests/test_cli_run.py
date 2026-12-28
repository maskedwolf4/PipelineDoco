"""`doco run` and `doco reset`: exit codes and JSON, with the store and the detector replaced."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

import pytest
from conftest import CleanBuild
from typer.testing import CliRunner

from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    NodeResult,
    RunOutput,
    RunStatus,
    SchemaSnapshot,
)
from pipelinedoco.entrypoints.cli import app, data


def fake_detect(out: RunOutput, baseline: list[SchemaSnapshot] | None) -> Incident | None:
    if not out.failures:
        return None
    return Incident(
        id="incident-1",
        run_id=out.run.id,
        failure_kind=FailureKind.SOURCE_MISSING,
        failed_node=out.failures[0].node,
        error_text=out.failures[0].message,
        schema_diff=None,
        created_at=datetime.now(UTC),
    )


class Recorded(NamedTuple):
    saved: list[tuple[RunOutput, Incident | None]]
    builds: list[Path]


def replace(monkeypatch: pytest.MonkeyPatch, module: str, name: str, fake: object) -> None:
    """Set it on both modules, so it does not matter how data.py imports the name."""
    monkeypatch.setattr(f"pipelinedoco.{module}.{name}", fake)
    monkeypatch.setattr(data, name, fake, raising=False)


@pytest.fixture
def recorded(doco_home: Path, clean_build: CleanBuild, monkeypatch: pytest.MonkeyPatch) -> Recorded:
    """Commands run on doco_home without Postgres or a dbt start; this records what they did."""
    calls = Recorded([], [])

    def build_from_copy(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        """The shared build has the same data, so this saves a dbt start."""
        calls.builds.append(db_path)
        shutil.copy(clean_build.db_path, db_path)
        return []

    replace(monkeypatch, "adapters.postgres", "last_healthy_snapshots", lambda target: None)
    replace(
        monkeypatch,
        "adapters.postgres",
        "save_run",
        lambda out, inc: calls.saved.append((out, inc)),
    )
    replace(monkeypatch, "adapters.dbt", "build", build_from_copy)
    replace(monkeypatch, "detector", "detect", fake_detect)
    # Nothing listens here: a store call that escapes the patches fails instead of writing.
    monkeypatch.setenv("POSTGRES_URL", "postgresql://nobody@127.0.0.1:1/none")
    return calls


@pytest.mark.parametrize(
    ("missing_file", "exit_code", "status", "incident_id"),
    [(False, 0, "healthy", None), (True, 2, "incident", "incident-1")],
    ids=["healthy", "incident"],
)
def test_run_exit_codes(
    doco_home: Path,
    recorded: Recorded,
    missing_file: bool,
    exit_code: int,
    status: str,
    incident_id: str | None,
) -> None:
    if missing_file:
        (doco_home / "landing/trips/2024-01-17.parquet").unlink()

    result = CliRunner().invoke(app, ["run", "--json"])

    assert result.exit_code == exit_code, result.stderr
    [(out, incident)] = recorded.saved
    assert json.loads(result.stdout) == {
        "status": status,
        "run_id": out.run.id,
        "incident_id": incident_id,
    }
    assert out.run.status == RunStatus(status)
    assert (incident is None) == (incident_id is None)
    if missing_file:
        assert recorded.builds == [], "dbt ran although the load failed"
        assert out.metrics == []
    else:
        assert out.metrics


def test_reset_restores_landing_and_records_a_healthy_run(
    doco_home: Path, recorded: Recorded
) -> None:
    changed = doco_home / "landing/trips/2024-01-17.parquet"
    changed.write_bytes(b"changed")
    for name in ("warehouse.duckdb", "warehouse.duckdb.wal"):
        (doco_home / name).write_bytes(b"left over from a crash")

    result = CliRunner().invoke(app, ["reset", "--json"])

    assert result.exit_code == 0, result.stderr
    [(out, incident)] = recorded.saved
    assert json.loads(result.stdout) == {"status": "healthy", "run_id": out.run.id}
    assert incident is None
    assert changed.read_bytes() == (doco_home / "clean/trips" / changed.name).read_bytes()


def test_reset_exits_1_when_the_clean_run_fails(
    recorded: Recorded, monkeypatch: pytest.MonkeyPatch
) -> None:
    failure = NodeResult(node="stg_trips", kind="model", message="Binder Error")
    replace(monkeypatch, "adapters.dbt", "build", lambda *args: [failure])

    result = CliRunner().invoke(app, ["reset", "--json"])

    assert result.exit_code == 1
    assert len(recorded.saved) == 1, "the failed run was not recorded"


def test_run_without_postgres_names_the_fix(
    doco_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("POSTGRES_URL", "postgresql://nobody:fake-password@127.0.0.1:1/none")

    result = CliRunner().invoke(app, ["run", "--json"])

    assert result.exit_code == 1
    assert result.stdout == ""
    [line] = result.stderr.splitlines()
    assert "make up" in line
    assert "fake-password" not in line


def test_run_on_databricks_is_not_built_yet(doco_home: Path) -> None:
    result = CliRunner().invoke(app, ["run", "--target", "databricks", "--json"])

    assert result.exit_code == 1
    assert "not built yet" in result.stderr
