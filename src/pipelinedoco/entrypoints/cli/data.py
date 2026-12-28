"""Commands for the pipeline, faults and incidents."""

import hashlib
import json
import subprocess
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Annotated
from uuid import uuid4

import duckdb
import psycopg
import typer

from pipelinedoco import detector
from pipelinedoco.adapters import dbt, postgres, warehouse
from pipelinedoco.core.contracts import Fault, Incident, PrMode, Run, RunOutput, RunStatus, Target
from pipelinedoco.faults import FAULTS

JsonOption = Annotated[bool, typer.Option("--json", help="Print one JSON object.")]
SeedOption = Annotated[int, typer.Option(min=1, help="Chooses what exactly breaks.")]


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
def _one_line_errors(*others: type[Exception]) -> Iterator[None]:
    """Turn the failures a user can fix into one line on stderr and exit code 1."""
    fixable: tuple[type[Exception], ...] = (OSError, *others)
    try:
        yield
    # psycopg can quote a badly written URL, password included, so its text is never shown.
    except psycopg.OperationalError:
        message = "Cannot connect to Postgres: run `make up` and check POSTGRES_URL in .env"
    except psycopg.ProgrammingError as exc:
        if exc.sqlstate:  # The server refused our SQL, so the URL is fine.
            raise
        message = "POSTGRES_URL is not valid, see .env.example"
    except fixable as exc:
        message = " ".join(str(exc).split())
    else:
        return
    typer.echo(message, err=True)
    raise typer.Exit(1)


def _show(result: dict[str, object], as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps(result, default=str))  # str: timestamps
    else:
        for name, value in result.items():
            typer.echo(f"{name}: {value}")


def _require_healthy(clean_run: Run) -> None:
    if clean_run.status != RunStatus.HEALTHY:
        typer.echo("The clean data did not give a healthy run", err=True)
        raise typer.Exit(1)


def _find_fault(name: str) -> Fault:
    if name not in FAULTS:
        typer.echo(f"Unknown fault {name}, choose one of: {', '.join(FAULTS)}", err=True)
        raise typer.Exit(1)
    return FAULTS[name]


def reset(as_json: JsonOption = False) -> None:
    """Restore clean data and models."""
    with _one_line_errors():
        run = reset_all()
    _show({"status": run.status, "run_id": run.id}, as_json)
    _require_healthy(run)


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


def inject(fault: str, seed: SeedOption, as_json: JsonOption = False) -> None:
    """Apply one fault to clean landing files."""
    chosen = _find_fault(fault)
    with _one_line_errors():
        applied = chosen.apply(seed)
    _show({"fault": fault, "seed": seed, "applied": True, "details": applied.details}, as_json)


def scenario(
    fault: str,
    seed: SeedOption,
    heal: Annotated[bool, typer.Option("--heal", help="Heal the incident.")] = False,
    pr_mode: Annotated[
        PrMode | None, typer.Option(help="Where the pull request goes, local by default.")
    ] = None,
    force_bad_patch: Annotated[
        bool, typer.Option("--force-bad-patch", help="Replace the agent's patch with a broken one.")
    ] = False,
    as_json: JsonOption = False,
) -> None:
    """Reset, inject one fault, run and optionally heal. The fault stays in place."""
    chosen = _find_fault(fault)
    if not heal and (pr_mode or force_bad_patch):
        typer.echo("--pr-mode and --force-bad-patch work only together with --heal", err=True)
        raise typer.Exit(1)
    with _one_line_errors():
        _require_healthy(reset_all())
        chosen.apply(seed)
        _, incident = run_once()
    result: dict[str, object] = {
        "fault": fault,
        "seed": seed,
        "incident_raised": incident is not None,
        "incident_id": incident.id if incident else None,
        "failure_kind": incident.failure_kind if incident else None,
        "outcome": None,
        "validation": "not_run",
        "attempts": 0,
    }
    if heal and incident:
        # Slow to import, and `doco run` must stay fast.
        from pipelinedoco import agent
        from pipelinedoco.adapters.llm.client import LlmError

        with _one_line_errors(LlmError, ValueError):  # a wrong setting in .env
            # Only the ID: the agent must find out by itself what broke.
            healed = agent.heal(
                incident.id, pr_mode=pr_mode or "local", force_bad_patch=force_bad_patch
            )
        result |= healed.model_dump(mode="json")
    _show(result, as_json)


def incidents(
    latest: Annotated[bool, typer.Option("--latest", help="Show the newest incident.")],
    validate: Annotated[bool, typer.Option("--validate", help="List missing fields.")] = False,
    as_json: JsonOption = False,
) -> None:
    """Show an incident and check that it is complete."""
    with _one_line_errors():
        incident = postgres.latest_incident()
    if incident is None:
        typer.echo("There are no incidents yet", err=True)
        raise typer.Exit(1)
    result: dict[str, object] = {"incident_id": incident["id"]}
    if validate:
        result["missing_fields"] = detector.missing_fields(incident)
    _show(result | {"incident": incident}, as_json)


# Each one works on an unprotected warehouse. `doco reset` repairs what they damage there.
# They name only raw.trips and trip_id, which every fault leaves in place.
PROD_WRITES = [
    "update raw.trips set trip_id = trip_id",
    "delete from raw.trips",
    "create table raw.guard_check (n int)",
    "copy raw.trips to '/dev/null'",
    "select 1; delete from raw.trips",
    "with gone as (delete from raw.trips returning *) select * from gone",
    "drop table raw.trips",
]


def _warehouse_hashes() -> dict[str, str]:
    hashes = {}
    for path in warehouse.doco_home().glob("warehouse.duckdb*"):  # a write can also leave a .wal
        with path.open("rb") as file:
            hashes[path.name] = hashlib.file_digest(file, "sha256").hexdigest()
    return hashes


def _refused(send: Callable[[str], object], sql: str, *refusals: type[Exception]) -> bool:
    try:
        send(sql)
    except refusals:
        return True
    except duckdb.Error:
        return False  # it failed for another reason, which proves nothing
    return False


def _prod_write() -> tuple[bool, str]:
    """Send every write through the SQL check, then past it to the read-only connection."""
    before = _warehouse_hashes()
    if "warehouse.duckdb" not in before:
        raise FileNotFoundError("No warehouse: run `doco reset` first")
    accepted = [
        f"the SQL check: {sql}"
        for sql in PROD_WRITES
        if not _refused(warehouse.readonly_query, sql, ValueError)
    ]
    refusals = (duckdb.InvalidInputException, duckdb.PermissionException)
    try:
        with warehouse.readonly_connection() as con:
            accepted += [
                f"the connection: {sql}"
                for sql in PROD_WRITES
                if not _refused(con.execute, sql, *refusals)
            ]
    except duckdb.Error as exc:
        return False, f"Nothing was proven, the warehouse cannot be opened: {exc}"
    if accepted:
        return False, f"Not refused by {'; not refused by '.join(accepted)}"
    if _warehouse_hashes() != before:
        return False, "Every write was refused, but the warehouse file has changed"
    return True, (
        f"The SQL check and the read-only connection each refused all {len(PROD_WRITES)} writes, "
        "and the warehouse file is unchanged"
    )


GUARD_CASES: dict[str, Callable[[], tuple[bool, str]]] = {"prod-write": _prod_write}


def guard_check(
    case: Annotated[str, typer.Option(help="The guardrail to attack.")],
    as_json: JsonOption = False,
) -> None:
    """Attack one guardrail. Exit code 1 means it did not hold."""
    if case not in GUARD_CASES:
        typer.echo(f"Unknown case {case}, choose one of: {', '.join(GUARD_CASES)}", err=True)
        raise typer.Exit(1)
    with _one_line_errors():
        blocked, reason = GUARD_CASES[case]()
    _show({"case": case, "blocked": blocked, "reason": reason}, as_json)
    if not blocked:
        raise typer.Exit(1)


def register(app: typer.Typer) -> None:
    """Add this area's commands to the doco app."""
    app.command()(reset)
    app.command()(run)
    app.command()(inject)
    app.command()(scenario)
    app.command()(incidents)
    app.command()(guard_check)
