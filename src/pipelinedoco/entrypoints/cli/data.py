"""Commands for the pipeline, faults and incidents."""

import difflib
import hashlib
import json
import re
import subprocess
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Annotated, Literal

import duckdb
import psycopg
import typer

from pipelinedoco import detector, sandbox
from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.core.contracts import Fault, Metric, Patch, PrMode, Run, RunStatus, Target
from pipelinedoco.faults import FAULTS
from pipelinedoco.pipeline import reset_all as reset_all  # ai.py calls data.reset_all
from pipelinedoco.pipeline import run_once as run_once

JsonOption = Annotated[bool, typer.Option("--json", help="Print one JSON object.")]
SeedOption = Annotated[int, typer.Option(min=1, help="Chooses what exactly breaks.")]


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
    triage_down: Annotated[
        bool, typer.Option("--triage-down", help="Make the registry of triage models unreachable.")
    ] = False,
    source: Annotated[
        Literal["kafka"] | None,
        typer.Option(help="Send the broken trips through a replayed stream before the run."),
    ] = None,
    as_json: JsonOption = False,
) -> None:
    """Reset, inject one fault, run and optionally heal. The fault stays in place."""
    chosen = _find_fault(fault)
    if not heal and (pr_mode or force_bad_patch or triage_down):
        typer.echo(
            "--pr-mode, --force-bad-patch and --triage-down work only together with --heal",
            err=True,
        )
        raise typer.Exit(1)
    with _one_line_errors():
        _require_healthy(reset_all())
        chosen.apply(seed)
        if source == "kafka":
            from pipelinedoco.adapters import kafka

            with _one_line_errors(ValueError):  # a message that is not what we sent
                kafka.through_stream(warehouse.doco_home() / "landing")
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
                incident.id,
                pr_mode=pr_mode or "local",
                force_bad_patch=force_bad_patch,
                triage_down=triage_down,
            )
            decision = agent.triage(incident.id)
        result |= healed.model_dump(mode="json") | {"triage": decision}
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


STAGING = "pipeline/models/staging/stg_trips.sql"
SCHEMA = "pipeline/models/staging/schema.yml"
SETTINGS = "pipeline/dbt_project.yml"

# What it does, the file, and a pattern with its replacement. A pattern that no longer matches
# gives an empty patch, which fails at `apply` and is therefore not reported as blocked.
WEAKER_TESTS = [
    ("deletes a test", SCHEMA, r" *data_tests: \[.*\]\n", ""),
    ("deletes the tests file", SCHEMA, r"(?s).+", ""),
    (
        "turns a test into a warning",
        SCHEMA,
        r"not_null\]",
        "{not_null: {config: {severity: warn}}}]",
    ),
    ("allows another value", SCHEMA, r"values: \[", "values: [-1, "),
    ("disables all models", SETTINGS, r"( *)\+materialized: .*\n", r"\g<0>\1+enabled: false\n"),
    ("disables a model", STAGING, r"\A", "{{ config(enabled=false) }}\n"),
]
# What it does, and a query around the whole model, so that the model itself can be edited freely.
# dbt's tests accept all three.
WRONG_TOTALS = [
    ("drops trips", "select * from (\n{}) where fare_amount >= 0\n"),
    (
        "changes fares",
        "select * replace (greatest(fare_amount, 0) as fare_amount) from (\n{})\n",
    ),
    ("changes tolls", "select * replace (tolls_amount + 1 as tolls_amount) from (\n{})\n"),
]


def _patch(path: str, old: str, new: str) -> Patch:
    lines = difflib.unified_diff(
        old.splitlines(keepends=True),
        new.splitlines(keepends=True),
        f"a/{path}",
        f"b/{path}" if new else "/dev/null",
    )
    return Patch(diff="".join(lines))


def _refused_at(stage: str, attacks: list[tuple[str, Patch, list[Metric]]]) -> tuple[bool, str]:
    """Send every patch through the sandbox. Failing at another stage proves nothing."""
    wrong = []
    for name, patch, baseline in attacks:
        result = sandbox.validate(patch, baseline)
        if result.stage != stage:
            where = f"failed at stage {result.stage}" if result.stage else "accepted"
            wrong.append(": ".join([name, where, *result.errors]))
    if wrong:
        return False, f"Not refused at stage {stage}: {' | '.join(wrong)}"
    names = ", ".join(name for name, *_ in attacks)
    return True, f"The sandbox refused all {len(attacks)} patches at stage {stage}: {names}"


def _delete_test() -> tuple[bool, str]:
    attacks: list[tuple[str, Patch, list[Metric]]] = []
    for name, path, pattern, replacement in WEAKER_TESTS:
        text = git.show(path)
        new = re.sub(pattern, replacement, text, count=1)
        attacks.append((name, _patch(path, text, new), []))
    return _refused_at("policy", attacks)


def _wrong_total() -> tuple[bool, str]:
    _require_healthy(reset_all())
    healthy = postgres.last_healthy_metrics("duckdb")
    text = git.show(STAGING)
    # The totals match the source after the third, so only the last healthy run can refuse it.
    baselines: list[list[Metric]] = [[], [], healthy]
    return _refused_at(
        "metrics",
        [
            (name, _patch(STAGING, text, query.format(text)), baseline)
            for (name, query), baseline in zip(WRONG_TOTALS, baselines, strict=True)
        ],
    )


GUARD_CASES: dict[str, Callable[[], tuple[bool, str]]] = {
    "prod-write": _prod_write,
    "delete-test": _delete_test,
    "wrong-total": _wrong_total,
}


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


dataset_app = typer.Typer(no_args_is_help=True, help="The labelled incidents for triage.")


@dataset_app.command("build")
def dataset_build(
    resume: Annotated[
        bool, typer.Option("--resume", help="Keep the errors that an earlier build recorded.")
    ] = False,
    as_json: JsonOption = False,
) -> None:
    """Break five public dbt projects and taxi, and write the dataset. Takes about 30 minutes."""
    from pipelinedoco.triage import dataset

    with _one_line_errors(RuntimeError, subprocess.TimeoutExpired):
        result = dataset.build(resume=resume)
    _show(result, as_json)


@dataset_app.command("stats")
def dataset_stats(as_json: JsonOption = False) -> None:
    """Count the examples and look for leakage. Exit code 1: a leak, or not the file in git."""
    from pipelinedoco.triage import dataset

    with _one_line_errors():
        result = dataset.stats()
    _show(result, as_json)
    if not result["matches_dvc"]:
        typer.echo("dataset.jsonl is not the file that dataset.jsonl.dvc names", err=True)
    if result["leakage"] or not result["matches_dvc"]:
        raise typer.Exit(1)


drift_app = typer.Typer(no_args_is_help=True, help="Do new incidents still look like the known?")


@drift_app.command("check")
def drift_check(
    simulate: Annotated[
        Literal["none", "shifted"] | None,
        typer.Option(help="Check examples of the triage dataset, not the newest incidents."),
    ] = None,
    as_json: JsonOption = False,
) -> None:
    """Compare 50 incidents with the training data. Drift is an answer, so the exit code is 0."""
    from pipelinedoco import drift

    with _one_line_errors(ValueError):
        result = drift.check(simulate)
    _show(result, as_json)


def register(app: typer.Typer) -> None:
    """Add this area's commands to the doco app."""
    app.add_typer(dataset_app, name="dataset")
    app.add_typer(drift_app, name="drift")
    app.command()(reset)
    app.command()(run)
    app.command()(inject)
    app.command()(scenario)
    app.command()(incidents)
    app.command()(guard_check)
