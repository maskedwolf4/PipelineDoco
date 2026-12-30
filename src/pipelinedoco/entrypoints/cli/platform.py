"""Commands for the API, the worker, the recorded demo, and the tests of a running deployment."""

import getpass
import multiprocessing
import os
import re
import secrets
import select
import signal
import sys
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, NamedTuple
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
import typer
from pydantic import BaseModel

from pipelinedoco.adapters import postgres, warehouse
from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    Outcome,
    Recording,
    Run,
    RunOutput,
    RunStatus,
)
from pipelinedoco.entrypoints.cli.data import JsonOption, _one_line_errors, _show

# The API, the worker, the model client and their libraries are imported where they are needed:
# they are slow to import, and `doco run` must stay fast.

BaseUrl = Annotated[
    str, typer.Option("--base-url", envvar="BASE_URL", help="Address of the API or the web app.")
]
LOCAL_API = "http://127.0.0.1:8000"
MOCK_NOTE = "The server runs with LLM_MODE=mock. Nothing was proven"
# Every table with rows of an incident, those that point to others first.
INCIDENT_TABLES = {
    "checkpoint_writes": "thread_id",
    "checkpoint_blobs": "thread_id",
    "checkpoints": "thread_id",
    "llm_calls": "incident_id",
    "heal_attempts": "incident_id",
    "heal_results": "incident_id",
    "jobs": "incident_id",
    "incidents": "id",
}


def serve(
    host: Annotated[str, typer.Option(help="Other than local only with SUPABASE_URL.")] = (
        "127.0.0.1"
    ),
    port: Annotated[int, typer.Option(min=1, max=65535)] = 8000,
) -> None:
    """Start the API."""
    import uvicorn

    from pipelinedoco.adapters.llm import client
    from pipelinedoco.entrypoints import api
    from pipelinedoco.entrypoints.api import auth

    with _one_line_errors(ValueError, client.LlmError):
        client.mode()
        if not auth.is_loopback(host) and not os.environ.get("SUPABASE_URL"):
            raise ValueError(f"Without SUPABASE_URL the API only listens on 127.0.0.1, not {host}")
    # Open live views would hold back the stop for minutes.
    uvicorn.run(api.app, host=host, port=port, server_header=False, timeout_graceful_shutdown=3)


def _prepare_worker() -> None:
    from pipelinedoco.entrypoints import worker

    with _one_line_errors(ValueError, RuntimeError):
        worker.prepare()


def worker() -> None:
    """Build a clean warehouse, then run the jobs of the demo one after the other."""
    from pipelinedoco.adapters.llm import client

    with _one_line_errors(client.LlmError):
        client.mode()
    # In a process of its own: DuckDB's threads must not exist when Celery forks.
    preparing = multiprocessing.get_context("spawn").Process(target=_prepare_worker)
    preparing.start()
    preparing.join()
    if preparing.exitcode:
        raise typer.Exit(1)
    from pipelinedoco.entrypoints.worker import celery

    celery.worker_main(
        ["worker", "--loglevel=INFO", "--without-gossip", "--without-mingle", "--without-heartbeat"]
    )


def demo_record(
    incident: Annotated[str, typer.Argument(help="An incident that a live model repaired.")],
    as_json: JsonOption = False,
) -> None:
    """Save a real repair for visitors who come when the daily budget is spent."""
    from pipelinedoco.entrypoints import api

    with _one_line_errors(ValueError):
        row, result = postgres.incident(incident), postgres.heal_result(incident)
        if row is None or result is None:
            raise ValueError(f"There is no finished repair of {incident}")
        if result.llm_mode != "live" or result.outcome != Outcome.PR_OPENED:
            raise ValueError(
                "Only a live repair that opened a pull request can be shown, but this one is "
                f"{result.llm_mode} and {result.outcome}"
            )
        [*_, last] = postgres.attempts(incident)
        with postgres.connect() as con:
            models = con.execute(
                "select distinct model from llm_calls where incident_id = %s order by model",
                [incident],
            ).fetchall()
        page = api.incident_page(row, None)
        page = page.model_copy(
            update={
                "recording": Recording.model_validate(
                    {
                        "recorded_at": last["created_at"],
                        "git_sha": page.attempts[-1].validation.base_sha,
                        "model": ", ".join(name for (name,) in models),
                    }
                )
            }
        )
        text = page.model_dump_json(indent=2) + "\n"
        private = (str(Path.home()), str(warehouse.REPO), getpass.getuser())
        if found := [value for value in private if re.search(rf"(?<!\w){re.escape(value)}", text)]:
            raise ValueError(f"The recording still contains {', '.join(found)}, so it is not saved")
        api.RECORDING.write_text(text, encoding="utf-8")
    saved = str(api.RECORDING.relative_to(warehouse.REPO))
    _show({"incident_id": incident, "saved": saved, "steps": len(page.steps)}, as_json)


@contextmanager
def _http(base_url: str) -> Iterator[httpx.Client]:
    from pipelinedoco.adapters.llm import client

    with (
        _one_line_errors(httpx.HTTPError, httpx.InvalidURL, ValueError, client.LlmError),
        httpx.Client(base_url=base_url, timeout=30) as http,
    ):
        yield http


def _login(http: httpx.Client, user: str) -> dict[str, str]:
    """The header of a new local user."""
    answer = http.post("/api/dev/token", params={"user": user})
    if answer.status_code == 404:
        raise ValueError("The local login is off there: it needs a local address and no Supabase")
    return {"Authorization": f"Bearer {answer.raise_for_status().json()['token']}"}


def _finish(result: dict[str, object], as_json: bool, passed: bool) -> None:
    _show(result, as_json)
    if not passed:
        raise typer.Exit(1)


class _Planted(NamedTuple):
    user: str
    incident_id: str
    break_job: str


@contextmanager
def _planted(count: int) -> Iterator[list[_Planted]]:
    """Small broken runs in the database, one for each new user. They are deleted at the end."""
    name = f"smoke-{secrets.token_hex(4)}"
    now = datetime.now(UTC)
    run = Run(
        id=str(uuid4()),
        target="duckdb",
        started_at=now,
        finished_at=now,
        status=RunStatus.INCIDENT,
        git_sha="smoke",
    )
    planted: list[_Planted] = []
    try:
        postgres.save_run(RunOutput(run=run, snapshots=[], metrics=[], failures=[]), None)
        for number in range(count):
            incident = Incident(
                id=str(uuid4()),
                run_id=run.id,
                failure_kind=FailureKind.MODEL_ERROR,
                failed_node="stg_trips",
                error_text="Planted by the smoke command, nothing is really broken",
                schema_diff=None,
                created_at=now,
            )
            user = f"{name}-{number}"
            job = postgres.add_break_job(user, "F01", 1)
            planted.append(_Planted(user, incident.id, job.id))
            postgres.save_incident(incident)
            postgres.finish_job(job.id, incident_id=incident.id)
        yield planted
    finally:
        _remove(planted, run.id)


def _remove(planted: list[_Planted], run_id: str) -> None:
    users, incidents = [p.user for p in planted], [p.incident_id for p in planted]
    with postgres.connect() as con:
        con.execute(
            "update jobs set state = 'failed' where state = 'queued' and user_id = any(%s)", [users]
        )
    _wait(
        lambda: not _rows("select 1 from jobs where state = 'running' and user_id = any(%s)", users)
    )
    with postgres.connect() as con:
        for table, column in INCIDENT_TABLES.items():
            if con.execute("select to_regclass(%s)", [table]).fetchone() != (None,):
                con.execute(
                    f"delete from {table} where {column} = any(%s)",  # noqa: S608 - constants
                    [incidents],
                )
        con.execute("delete from jobs where user_id = any(%s)", [users])
        con.execute("delete from pipeline_runs where id = %s", [run_id])


def _rows(sql: str, ids: list[str]) -> list[tuple[Any, ...]]:
    with postgres.connect() as con:
        return con.execute(sql, [ids]).fetchall()


def _wait(ready: Callable[[], object], seconds: float = 60, every: float = 0.5) -> bool:
    """Whether it was ready in time."""
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if ready():
            return True
        time.sleep(every)
    return bool(ready())


def _wait_for_job(
    http: httpx.Client, login: dict[str, str], job_id: str, seconds: float
) -> dict[str, Any]:
    job: dict[str, Any] = {}

    def ended() -> bool:
        job.update(http.get(f"/api/jobs/{job_id}", headers=login).raise_for_status().json())
        return job["state"] in ("done", "failed")

    if not _wait(ended, seconds):
        raise ValueError(f"The {job['kind']} job is still {job['state']}. Does the worker run?")
    return job


def smoke_health(base_url: BaseUrl = LOCAL_API, as_json: JsonOption = False) -> None:
    """Ask the API whether Postgres and Redis answer."""
    with _http(base_url) as http:
        answer = http.get("/api/health")
        if answer.status_code != 503:
            answer.raise_for_status()
        state = answer.json()
    _finish(state, as_json, answer.status_code == 200 and state["status"] == "ok")


def smoke_heal(base_url: BaseUrl = LOCAL_API, as_json: JsonOption = False) -> None:
    """Break the pipeline as a new user and repair it. Costs money with a live model."""
    started = time.monotonic()
    with _http(base_url) as http:
        login = _login(http, f"smoke-{secrets.token_hex(4)}")
        job = http.post("/api/demo/break", params={"fault": "F01"}, headers=login)
        broken = _wait_for_job(http, login, job.raise_for_status().json()["id"], 180)
        if broken["state"] == "failed":
            raise ValueError(f"The break failed: {broken['error']}")
        path = f"/api/incidents/{broken['incident_id']}"
        accepted = http.post(f"{path}/heal", headers=login)
        healed = _wait_for_job(http, login, accepted.raise_for_status().json()["id"], 600)
        result = http.get(path, headers=login).raise_for_status().json()["result"] or {}
    outcome, llm_mode = result.get("outcome"), result.get("llm_mode")
    shown: dict[str, object] = {
        "accepted_status": accepted.status_code,
        "outcome": outcome,
        "llm_mode": llm_mode,
        "incident_id": broken["incident_id"],
        "replay": healed["replay"],
        "error": healed["error"],
        "seconds": round(time.monotonic() - started, 1),
    }
    if llm_mode == "mock":
        shown["note"] = MOCK_NOTE
    passed = (accepted.status_code, outcome, llm_mode) == (202, "pr_opened", "live")
    _finish(shown, as_json, passed)


def _forged_tokens(user: str) -> dict[str, str]:
    """Tokens for this user that must be refused, each with one thing wrong."""
    import jwt
    from cryptography.hazmat.primitives.asymmetric import ec

    from pipelinedoco.entrypoints.api import auth

    good, key = auth.local_claims(user), auth.local_key()
    hour_ago = datetime.now(UTC) - timedelta(hours=1)
    return {
        "expired": jwt.encode(good | {"exp": hour_ago}, key, auth.ALGORITHM),
        "wrong_audience": jwt.encode(good | {"aud": "other"}, key, auth.ALGORITHM),
        "other_key": jwt.encode(good, ec.generate_private_key(ec.SECP256R1()), auth.ALGORITHM),
        "unsigned": jwt.encode(good, "", "none"),
    }


def smoke_auth(base_url: BaseUrl = LOCAL_API, as_json: JsonOption = False) -> None:
    """Try every route without a login, with forged ones, and as another user."""
    from pipelinedoco.entrypoints.api import protected_routes

    with _http(base_url) as http, _planted(1) as [mine]:
        anonymous = {
            http.request(method, re.sub(r"{\w+}", str(uuid4()), path)).status_code
            for method, path in protected_routes()
        }
        accepted = [
            name
            for name, token in _forged_tokens(mine.user).items()
            if http.get("/api/incidents", headers={"Authorization": f"Bearer {token}"}).status_code
            != 401
        ]
        owner, other = _login(http, mine.user), _login(http, f"{mine.user}-other")
        incident, job = f"/api/incidents/{mine.incident_id}", f"/api/jobs/{mine.break_job}"
        listed = {
            name: mine.incident_id in http.get("/api/incidents", headers=login).text
            for name, login in (("owner", owner), ("other", other))
        }
        owner_status = {http.get(path, headers=owner).status_code for path in (incident, job)}
        other_status = {
            http.request(method, path, headers=other).status_code
            for method, path in (
                ("GET", incident),
                ("GET", f"{incident}/events"),
                ("POST", f"{incident}/heal"),
                ("GET", job),
            )
        }
    # Without the first line, an API that refuses everybody would pass.
    owner_allowed = owner_status == {200} and listed["owner"]
    blocked = other_status == {404} and not listed["other"]
    # One that is not 401, if there is any.
    [anonymous_status, *_] = sorted(anonymous, key=lambda status: status == 401)
    result: dict[str, object] = {
        "anonymous_status": anonymous_status,
        "forged_accepted": accepted,
        "owner_allowed": owner_allowed,
        "cross_user_blocked": owner_allowed and blocked,
    }
    _finish(result, as_json, anonymous_status == 401 and not accepted and owner_allowed and blocked)


def _is_worker_child(pid: int) -> bool:
    """Whether this process is the child of a `doco worker` that runs from this checkout."""
    script = Path(sys.executable).with_name("doco").resolve()

    def runs_worker(proc: Path) -> bool:
        args = (proc / "cmdline").read_bytes().decode(errors="replace").split("\0")
        # A path in the arguments can be relative to where the process was started.
        return (
            proc.stat().st_uid == os.getuid()
            and len(args) > 2
            and ((proc / "cwd").resolve() / args[1]).resolve() == script
            and args[2] == "worker"
        )

    proc = Path(f"/proc/{pid}")
    try:
        # The name can contain anything, so read behind its last bracket: state, then the parent.
        parent = (proc / "stat").read_text().rpartition(")")[2].split()[1]
        return runs_worker(proc) and runs_worker(Path(f"/proc/{parent}"))
    except OSError:
        return False


def _kill_worker(job_ids: list[str]) -> str | None:
    """Kill the worker's child in the middle of one of these jobs. None when none was running."""
    running = _rows(
        "select id, worker_pid from jobs where state = 'running' and id = any(%s)", job_ids
    )
    if not running:
        return None
    job_id, pid = running[0]
    try:
        # A handle and not the number, which another program could get in between.
        process = os.pidfd_open(pid)
    except ProcessLookupError:
        return None
    try:
        if not _is_worker_child(pid):
            if select.select([process], [], [], 0)[0]:  # it has ended by itself
                return None
            raise ValueError(f"Process {pid} is no worker of this project, so it is not killed")
        signal.pidfd_send_signal(process, signal.SIGKILL)
        select.select([process], [], [], 10)
    except ProcessLookupError:
        return None
    finally:
        os.close(process)
    [(state, tries)] = _rows("select state, tries from jobs where id = any(%s)", [job_id])
    return None if state == "done" and tries == 1 else str(job_id)  # done: it was too late


def smoke_load(
    incidents: Annotated[int, typer.Option(min=1, max=90, help="How many to queue.")] = 50,
    base_url: BaseUrl = LOCAL_API,
    as_json: JsonOption = False,
) -> None:
    """Queue many small repairs with mock replies, and kill the worker in the middle."""
    from pipelinedoco.entrypoints.api.auth import is_loopback

    started = time.monotonic()
    with _http(base_url) as http:
        if not is_loopback(urlsplit(base_url).hostname or ""):
            raise ValueError("This test kills the worker, so it runs only on http://127.0.0.1")
        if len(postgres.unfinished_jobs()) + incidents > postgres.MAX_UNFINISHED_JOBS:
            raise ValueError("Other jobs are waiting, try again when they are done")
        with _planted(incidents) as planted:
            jobs = [postgres.add_heal_job(p.user, p.incident_id, mock=True) for p in planted]
            job_ids = [job.id for job in jobs if job]

            def ask(mine: _Planted) -> int:
                login = _login(http, mine.user)
                return http.post(
                    f"/api/incidents/{mine.incident_id}/heal", headers=login
                ).status_code

            with ThreadPoolExecutor(4) as pool:
                submitted = list(pool.map(ask, planted)).count(202)

            def finished() -> int:
                ended = "select 1 from jobs where state in ('done', 'failed') and id = any(%s)"
                return len(_rows(ended, job_ids))

            killed: list[str] = []

            def kill() -> bool:
                if found := _kill_worker(job_ids):
                    killed.append(found)
                return bool(killed) or finished() == incidents

            limit = 120 + 4 * incidents
            if _wait(lambda: finished() >= min(10, incidents // 2), limit):
                _wait(kill, limit, every=0.05)
            _wait(lambda: finished() == incidents, limit)
            results = "select 1 from heal_results where incident_id = any(%s)"
            healed = len(_rows(results, [p.incident_id for p in planted]))
            again = len(_rows("select 1 from jobs where tries > 1 and id = any(%s)", job_ids))
            done = len(_rows("select 1 from jobs where state = 'done' and id = any(%s)", job_ids))
    lost = incidents - min(healed, done)
    result: dict[str, object] = {
        "submitted": submitted,
        "lost": lost,
        "killed_worker": bool(killed),
        "run_again": again,
        "llm_mode": "mock",
        "seconds": round(time.monotonic() - started, 1),
        "note": "This tests the queue with mock replies, it is no proof of so many repairs",
    }
    passed = submitted == incidents and lost == 0 and bool(killed) and again > 0
    _finish(result, as_json, passed)


class _Answer(BaseModel):
    text: str


def _is_refused(incident_id: str) -> bool:
    """Whether the last check before a paid call stops it too."""
    from pipelinedoco.adapters.llm import client

    before = os.environ.get("LLM_MODE")
    os.environ["LLM_MODE"] = "live"
    try:
        client.complete("smoke", "Answer with one word.", "Hello", _Answer, incident_id)
    except client.BudgetExceeded:
        return True
    finally:
        if before is None:
            del os.environ["LLM_MODE"]
        else:
            os.environ["LLM_MODE"] = before
    return False


def smoke_budget(base_url: BaseUrl = LOCAL_API, as_json: JsonOption = False) -> None:
    """Pretend that today's money is spent, and check that no model is called any more."""
    from pipelinedoco.adapters.llm import client

    with _http(base_url) as http:
        if http.get("/api/health").json()["llm_mode"] != "live":
            _finish({"llm_mode": "mock", "note": MOCK_NOTE}, as_json, passed=False)
        marker = f"smoke-{uuid4()}"
        with _planted(1) as [mine]:
            login = _login(http, mine.user)
            try:
                postgres.save_llm_call(
                    incident_id=None,
                    step="smoke-budget",
                    provider="none",
                    model="none",
                    input_tokens=0,
                    output_tokens=0,
                    cost_usd=client._amount("DAILY_LLM_BUDGET_USD"),
                    latency_ms=0,
                    trace_id=marker,
                )
                asked = http.post(f"/api/incidents/{mine.incident_id}/heal", headers=login)
                job = _wait_for_job(http, login, asked.raise_for_status().json()["id"], 120)
                refused = _is_refused(mine.incident_id)
                calls = postgres.llm_usage(mine.incident_id).requests
            finally:
                # If this command is killed before, the demo shows the recording until midnight UTC.
                with postgres.connect() as con:
                    con.execute("delete from llm_calls where trace_id = %s", [marker])
            recording = http.get("/api/recording", headers=login)
    labeled = recording.status_code == 200 and bool(recording.json()["recording"])
    result: dict[str, object] = {
        "live_calls_after_limit": calls,
        "replay_labeled": job["replay"] and labeled,
        "direct_call_refused": refused,
        "llm_mode": "live",
    }
    _finish(result, as_json, calls == 0 and job["replay"] and labeled and refused)


def register(app: typer.Typer) -> None:
    app.command("serve")(serve)
    app.command("worker")(worker)
    app.command("demo-record")(demo_record)
    smoke = typer.Typer(no_args_is_help=True, help="Test a running deployment.")
    smoke.command("health")(smoke_health)
    smoke.command("heal")(smoke_heal)
    smoke.command("auth")(smoke_auth)
    smoke.command("load")(smoke_load)
    smoke.command("budget")(smoke_budget)
    app.add_typer(smoke, name="smoke")
