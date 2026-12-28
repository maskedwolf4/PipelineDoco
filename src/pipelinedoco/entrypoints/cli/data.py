"""Commands for the pipeline, faults and incidents."""

import json
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Annotated
from uuid import uuid4

import psycopg
import typer

from pipelinedoco import detector
from pipelinedoco.adapters import dbt, postgres, warehouse
from pipelinedoco.core.contracts import Incident, Run, RunOutput, RunStatus, Target

JsonOption = Annotated[bool, typer.Option("--json", help="Print one JSON object.")]


def _git_sha() -> str:
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"],  # noqa: S607 - git is wherever the machine has it
        cwd=warehouse.REPO,
        capture_output=True,
        text=True,
        timeout=10,
    )
    return head.stdout.strip() or "unknown"


def run_once(target: Target = "duckdb") -> tuple[Run, Incident | None]:
    """Load, build, measure and judge the pipeline once, and store the result."""
    run_id = str(uuid4())
    started_at = datetime.now(UTC)
    home = warehouse.doco_home()
    db_path = home / "warehouse.duckdb"

    baseline = postgres.last_healthy_snapshots(target)
    snapshots = warehouse.landing_schemas(run_id)
    failures = warehouse.load_landing(db_path)
    if not failures:
        failures = dbt.build(warehouse.REPO / "pipeline", db_path, home / "dbt")
    metrics = [] if failures else warehouse.collect_metrics(db_path, run_id)

    run = Run(
        id=run_id,
        target=target,
        started_at=started_at,
        finished_at=datetime.now(UTC),
        git_sha=_git_sha(),
    )
    out = RunOutput(run=run, snapshots=snapshots, metrics=metrics, failures=failures)
    incident = detector.detect(out, baseline)
    status = RunStatus.INCIDENT if incident else RunStatus.HEALTHY
    run = run.model_copy(update={"status": status})
    postgres.save_run(out.model_copy(update={"run": run}), incident)
    return run, incident


def reset_all() -> Run:
    """Restore the clean landing files, rebuild the warehouse and record that run."""
    warehouse.prepare_clean()
    warehouse.restore_landing()
    for name in ("warehouse.duckdb", "warehouse.duckdb.wal"):
        (warehouse.doco_home() / name).unlink(missing_ok=True)
    run, _ = run_once()
    return run


@contextmanager
def _one_line_errors() -> Iterator[None]:
    """Turn the failures a user can fix into one line on stderr and exit code 1."""
    try:
        yield
    except (psycopg.OperationalError, OSError) as exc:
        message = " ".join(str(exc).split())
        if isinstance(exc, psycopg.OperationalError):
            message = f"Postgres is not available, run `make up`: {message}"
        typer.echo(message, err=True)
        raise typer.Exit(1) from None


def _show(result: dict[str, object], as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps(result))
    else:
        for name, value in result.items():
            typer.echo(f"{name}: {value}")


def reset(as_json: JsonOption = False) -> None:
    """Restore clean data and models."""
    with _one_line_errors():
        run = reset_all()
    _show({"status": run.status, "run_id": run.id}, as_json)
    if run.status != RunStatus.HEALTHY:
        typer.echo("The clean data did not give a healthy run", err=True)
        raise typer.Exit(1)


def run(target: Target = "duckdb", as_json: JsonOption = False) -> None:
    """Run the pipeline and the detector. Exit code 2 means an incident."""
    if target == "databricks":
        typer.echo("The databricks target is not built yet", err=True)
        raise typer.Exit(1)
    with _one_line_errors():
        result, incident = run_once(target)
    incident_id = incident.id if incident else None
    _show(
        {"status": result.status, "run_id": result.id, "incident_id": incident_id},
        as_json,
    )
    if incident:
        raise typer.Exit(2)


def register(app: typer.Typer) -> None:
    """Add this area's commands to the doco app."""
    app.command()(reset)
    app.command()(run)
