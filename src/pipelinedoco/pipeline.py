"""One pipeline run from landing files to a stored verdict. The CLI, the eval and a retry use it."""

import subprocess
from datetime import UTC, datetime
from uuid import uuid4

from pipelinedoco import detector
from pipelinedoco.adapters import dbt, postgres, warehouse
from pipelinedoco.core.contracts import Incident, Run, RunOutput, RunStatus, Target


def _git_sha() -> str:
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"],  # noqa: S607 - git is wherever the machine has it
        cwd=warehouse.REPO,
        capture_output=True,
        text=True,
        timeout=10,
    )
    return head.stdout.strip() or "unknown"


def run_once(
    target: Target = "duckdb", *, record_incident: bool = True
) -> tuple[Run, Incident | None]:
    """Load, build, measure and judge the pipeline once, and store the result.

    Without `record_incident` a new incident is only returned: a retry is no second incident.
    """
    run_id = str(uuid4())
    started_at = datetime.now(UTC)
    home = warehouse.doco_home()
    db_path = home / "warehouse.duckdb"

    baseline = postgres.last_healthy_snapshots(target)
    history = postgres.last_healthy_metrics(target)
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
    incident = detector.detect(out, baseline, history)
    status = RunStatus.INCIDENT if incident else RunStatus.HEALTHY
    run = run.model_copy(update={"status": status})
    postgres.save_run(out.model_copy(update={"run": run}), incident if record_incident else None)
    return run, incident


def reset_all() -> Run:
    """Restore the clean landing files, rebuild the warehouse and record that run."""
    warehouse.prepare_clean()
    warehouse.restore_landing()
    for name in ("warehouse.duckdb", "warehouse.duckdb.wal"):
        (warehouse.doco_home() / name).unlink(missing_ok=True)
    run, _ = run_once()
    return run
