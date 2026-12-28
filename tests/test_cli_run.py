"""`doco run`: exit codes and the JSON object, with the store and the detector replaced."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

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


@pytest.mark.parametrize(
    ("missing_file", "exit_code", "status", "incident_id"),
    [(False, 0, "healthy", None), (True, 2, "incident", "incident-1")],
    ids=["healthy", "incident"],
)
def test_run_exit_codes(
    doco_home: Path,
    clean_build: CleanBuild,
    monkeypatch: pytest.MonkeyPatch,
    missing_file: bool,
    exit_code: int,
    status: str,
    incident_id: str | None,
) -> None:
    saved: list[tuple[RunOutput, Incident | None]] = []
    builds: list[Path] = []

    def build_from_copy(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        """The shared build has the same data, so this saves a dbt start."""
        builds.append(db_path)
        shutil.copy(clean_build.db_path, db_path)
        return []

    # Set on both modules, so it does not matter how data.py imports the names.
    for module, name, fake in (
        ("pipelinedoco.adapters.postgres", "last_healthy_snapshots", lambda target: None),
        ("pipelinedoco.adapters.postgres", "save_run", lambda out, inc: saved.append((out, inc))),
        ("pipelinedoco.adapters.dbt", "build", build_from_copy),
        ("pipelinedoco.detector", "detect", fake_detect),
    ):
        monkeypatch.setattr(f"{module}.{name}", fake)
        monkeypatch.setattr(data, name, fake, raising=False)
    # Nothing listens here: a store call that escapes the patches fails instead of writing.
    monkeypatch.setenv("POSTGRES_URL", "postgresql://nobody@127.0.0.1:1/none")
    if missing_file:
        (doco_home / "landing/trips/2024-01-17.parquet").unlink()

    result = CliRunner().invoke(app, ["run", "--json"])

    assert result.exit_code == exit_code, result.stderr
    [(out, incident)] = saved
    assert json.loads(result.stdout) == {
        "status": status,
        "run_id": out.run.id,
        "incident_id": incident_id,
    }
    assert out.run.status == RunStatus(status)
    assert (incident is None) == (incident_id is None)
    if missing_file:
        assert builds == [], "dbt ran although the load failed"
        assert out.metrics == []
    else:
        assert out.metrics
