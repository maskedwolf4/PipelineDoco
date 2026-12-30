"""The HTTP interface. It stores jobs and reads results, and never heals anything itself."""

import json
import logging
import re
import secrets
from collections import Counter
from collections.abc import AsyncIterator
from functools import cache
from pathlib import Path
from time import monotonic
from typing import Annotated, Any, Literal, get_args
from uuid import UUID

import anyio
import psycopg
import redis
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from kombu.exceptions import OperationalError as QueueError
from pydantic import ValidationError
from starlette.types import Receive, Scope, Send

from pipelinedoco import agent
from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import (
    AttemptView,
    EvalSummary,
    HealStep,
    Health,
    IncidentPage,
    IncidentRow,
    Job,
    Split,
    Variant,
)
from pipelinedoco.core.policies.text import mask
from pipelinedoco.entrypoints import worker
from pipelinedoco.entrypoints.api import auth, metrics
from pipelinedoco.entrypoints.api.auth import User
from pipelinedoco.evaluation import report

RECORDING = Path(__file__).with_name("recording.json")
STREAMS_PER_USER = 2
STREAMS = 20
STREAM_SECONDS = 600  # the browser then connects again
POLL_SECONDS = 1.0
QUIET_SECONDS = 10.0  # after that a comment shows that the connection still lives

logger = logging.getLogger("uvicorn.error")
app = FastAPI(title="PipelineDoco", openapi_url=None)
app.add_middleware(metrics.Latency)
app.include_router(metrics.router)


def clean(value: Any) -> Any:
    """Plain JSON without secrets and without the folders of this machine."""
    if isinstance(value, dict):
        return {clean(key): clean(item) for key, item in value.items()}
    if isinstance(value, list):
        return [clean(item) for item in value]
    if not isinstance(value, str):
        return value
    text = mask(value)
    # The longest first, because one folder is usually inside the other.
    for folder, name in (
        (warehouse.doco_home().absolute(), "<data>"),
        (warehouse.REPO, "<project>"),
        (Path.home(), "~"),
    ):
        text = re.sub(rf"{re.escape(str(folder))}(?![\w-])", name, text)
    return text


@app.exception_handler(postgres.JobRefused)
def _refuse(_: Request, exc: postgres.JobRefused) -> JSONResponse:
    return JSONResponse({"detail": exc.reason}, 429, {"Retry-After": str(exc.retry_after)})


@app.exception_handler(psycopg.Error)
@app.exception_handler(QueueError)
def _unavailable(_: Request, exc: Exception) -> JSONResponse:
    logger.error("%s: %s", type(exc).__name__, mask(str(exc)))
    return JSONResponse({"detail": "The service is not available, try again soon"}, 503)


@cache
def _redis(url: str) -> redis.Redis:
    return redis.Redis.from_url(url, socket_timeout=3, socket_connect_timeout=3)


@app.get("/api/health")
def health() -> JSONResponse:
    failed = []
    try:
        with postgres.connect() as con:
            con.execute("select 1")
    except psycopg.Error:
        failed.append("postgres")
    try:
        _redis(worker.redis_url()).ping()
    except (redis.RedisError, OSError):
        failed.append("redis")
    state = Health(status="down" if failed else "ok", llm_mode=client.mode(), failed=failed)
    return JSONResponse(state.model_dump(), 503 if failed else 200)


@app.post("/api/dev/token")
def dev_token(
    request: Request, user: Annotated[str, Query(pattern=r"^[A-Za-z0-9_-]{1,64}$")]
) -> dict[str, str]:
    """A login for tests and for the owner's own machine."""
    if not auth.is_local(request):
        raise HTTPException(404)
    return {"token": auth.local_token(user)}


@app.post("/api/demo/break", status_code=202)
def break_pipeline(user: User, fault: Literal["F01", "F03", "F05", "F07"]) -> Job:
    job = postgres.add_break_job(user, fault, secrets.randbelow(1000) + 1)
    worker.send(job.id)
    return job


@app.get("/api/jobs/{job_id}")
def job(user: User, job_id: UUID) -> Job:
    return _found(postgres.job(user, str(job_id)))


@app.get("/api/incidents")
def incidents(user: User) -> list[IncidentRow]:
    rows = postgres.user_incidents(user)
    return [IncidentRow.model_validate(clean(row.model_dump(mode="json"))) for row in rows]


@app.get("/api/incidents/{incident_id}")
def incident(user: User, incident_id: UUID) -> IncidentPage:
    row = _found(postgres.user_incident(user, str(incident_id)))
    return incident_page(row, postgres.heal_job(user, str(incident_id)))


@app.post("/api/incidents/{incident_id}/heal", status_code=202)
def heal(user: User, incident_id: UUID) -> Job:
    job = _found(postgres.add_heal_job(user, str(incident_id)))
    if job.state in ("queued", "running"):
        # Again for one that exists: its first message may be lost, and a second one does no harm.
        worker.send(job.id)
    return job


def _found[T](thing: T | None) -> T:
    """The same answer for something unknown and for something of another user."""
    if thing is None:
        raise HTTPException(404)
    return thing


def incident_page(row: dict[str, object], job: Job | None) -> IncidentPage:
    incident_id = str(row["id"])
    steps, evidence = agent.progress(incident_id)
    result = postgres.heal_result(incident_id)
    # In local mode it is the path of a file.
    if result and not (result.pr_url or "").startswith("https://github.com/"):
        result = result.model_copy(update={"pr_url": None})
    page = IncidentPage.model_validate(
        {
            "incident": row,
            "attempts": [
                {name: attempt[name] for name in AttemptView.model_fields}
                for attempt in postgres.attempts(incident_id)
            ],
            "evidence": evidence,
            "steps": steps,
            "result": result,
            "job": job,
            "recording": None,
        }
    )
    return IncidentPage.model_validate(clean(page.model_dump(mode="json")))


_streams: Counter[str] = Counter()  # open ones for each user, only touched by the event loop


class _Stream(StreamingResponse):
    """Live events. It gives its place back however it ends."""

    def __init__(self, user: str, events: AsyncIterator[str]) -> None:
        # no-transform, or a proxy may compress it and hold it back.
        headers = {"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"}
        super().__init__(events, media_type="text/event-stream", headers=headers)
        self.user = user
        _streams[user] += 1

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            _streams[self.user] -= 1
            if not _streams[self.user]:
                del _streams[self.user]


@app.get("/api/incidents/{incident_id}/events")
async def events(
    user: User, incident_id: UUID, last_event_id: Annotated[str, Header()] = ""
) -> StreamingResponse:
    """The steps of a repair as they start. 404 when nobody has asked for a repair yet."""
    _found(await run_in_threadpool(postgres.heal_job, user, str(incident_id)))
    if _streams[user] >= STREAMS_PER_USER or _streams.total() >= STREAMS:
        raise HTTPException(429, "Too many live views are open", {"Retry-After": "10"})
    seen = int(last_event_id) if re.fullmatch(r"[0-9]{1,9}", last_event_id) else -1
    return _Stream(user, _events(user, str(incident_id), seen))


def _progress(user: str, incident_id: str) -> tuple[Job | None, list[HealStep]]:
    # The job first: when it has ended, the steps that are read after it are complete.
    job = postgres.heal_job(user, incident_id)
    return job, agent.progress(incident_id)[0]


async def _events(user: str, incident_id: str, seen: int) -> AsyncIterator[str]:
    started = last_sent = monotonic()
    while monotonic() - started < STREAM_SECONDS:
        try:
            job, steps = await run_in_threadpool(_progress, user, incident_id)
        except psycopg.Error as exc:  # the browser connects again and goes on where it was
            logger.error("%s: %s", type(exc).__name__, mask(str(exc)))
            return
        if job is None:
            return
        for step in steps:
            if step.seq > seen:
                yield f"id: {step.seq}\nevent: step\ndata: {step.model_dump_json()}\n\n"
                seen, last_sent = step.seq, monotonic()
        if job.state in ("done", "failed"):
            end = json.dumps({"state": job.state, "replay": job.replay})
            yield f"event: end\ndata: {end}\n\n"
            return
        if monotonic() - last_sent >= QUIET_SECONDS:
            yield ": still here\n\n"
            last_sent = monotonic()
        await anyio.sleep(POLL_SECONDS)


@app.get("/api/recording")
def recording(user: User) -> IncidentPage:
    """A real repair from before, for visitors who come when the money of the day is spent."""
    if not RECORDING.exists():
        raise HTTPException(404)
    return IncidentPage.model_validate_json(RECORDING.read_bytes())


@app.get("/api/metrics/summary")
def metrics_summary(user: User) -> list[EvalSummary]:
    """The newest eval report of each kind, without the single cases."""
    summaries = []
    for split in get_args(Split):
        for variant in get_args(Variant):
            try:
                found = report.latest(split, variant)
                if found is None:
                    continue
                stale = git.stale_commits(found[1].git_sha, report.AGENT_PATHS)
            except (ValidationError, ValueError, RuntimeError):
                logger.warning("The newest %s report for %s cannot be shown", split, variant)
                continue
            fields = found[1].model_dump(include=set(EvalSummary.model_fields))
            summaries.append(EvalSummary(**fields, stale_commits=stale))
    return summaries


def protected_routes() -> list[tuple[str, str]]:
    """Method and path of everything that needs a login: all but these three."""
    public = ("/api/health", "/api/dev/token", "/metrics")
    return [
        (method, route.path)
        for route in app.routes
        if isinstance(route, APIRoute) and route.path not in public
        for method in route.methods or ()
    ]
