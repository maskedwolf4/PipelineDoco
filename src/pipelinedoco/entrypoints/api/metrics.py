"""Numbers for Prometheus. All but the latency come from Postgres, so the worker needs no port."""

import time
from collections.abc import Iterator
from typing import NamedTuple, get_args

from fastapi import APIRouter, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Histogram, generate_latest
from prometheus_client.core import (
    CounterMetricFamily,
    GaugeMetricFamily,
    HistogramMetricFamily,
    Metric,
)
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from pipelinedoco.adapters import postgres
from pipelinedoco.core.contracts import JobState
from pipelinedoco.entrypoints.api import auth

SECONDS_BUCKETS = (15.0, 30.0, 60.0, 120.0, 300.0, 600.0)
METHODS = {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}

REQUESTS = CollectorRegistry()
LATENCY = Histogram(
    "doco_request_seconds",
    "Time until an answer starts",
    ["method", "route", "status"],
    registry=REQUESTS,
)
router = APIRouter()


class Latency:
    """Measures until the answer starts, because a live view stays open for minutes."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = time.perf_counter()

        async def measured(message: Message) -> None:
            if message["type"] == "http.response.start":
                method = scope["method"] if scope["method"] in METHODS else "other"
                # The pattern, never the address: that would make a series for every ID.
                route = getattr(scope.get("route"), "path", "unknown")
                LATENCY.labels(method, route, message["status"]).observe(
                    time.perf_counter() - started
                )
            await send(message)

        await self.app(scope, receive, measured)


class Numbers(NamedTuple):
    jobs: dict[str, int]
    heals: dict[tuple[str, str], int]  # by outcome and mode
    cost_today: float
    seconds: list[float]  # from each incident to its pull request, live ones only


def read() -> Numbers:
    with postgres.connect() as con:
        jobs = con.execute("select state, count(*) from jobs group by state").fetchall()
        heals = con.execute(
            "select outcome, llm_mode, count(*) from heal_results group by outcome, llm_mode"
        ).fetchall()
        seconds = con.execute(
            """
            select extract(epoch from r.finished_at - i.created_at)::float8
            from heal_results r join incidents i on i.id = r.incident_id
            where r.outcome = 'pr_opened' and r.llm_mode = 'live'
            """
        ).fetchall()
    return Numbers(
        jobs=dict(jobs),
        heals={(outcome, mode): count for outcome, mode, count in heals},
        cost_today=postgres.llm_spend(None)[1],
        seconds=[value for (value,) in seconds],
    )


class _Database:
    def __init__(self, numbers: Numbers) -> None:
        self.numbers = numbers

    def collect(self) -> Iterator[Metric]:
        jobs = GaugeMetricFamily("doco_jobs", "Jobs of the demo", labels=["state"])
        for state in get_args(JobState):  # also those without a job, or a graph has holes
            jobs.add_metric([state], self.numbers.jobs.get(state, 0))
        yield jobs
        heals = CounterMetricFamily(
            "doco_heals", "Finished healings", labels=["outcome", "llm_mode"]
        )
        for labels, count in self.numbers.heals.items():
            heals.add_metric(labels, count)
        yield heals
        yield GaugeMetricFamily(
            "doco_llm_cost_usd_today", "Model cost since 00:00 UTC", self.numbers.cost_today
        )
        seconds = self.numbers.seconds
        buckets = [
            (str(limit), float(sum(value <= limit for value in seconds)))
            for limit in SECONDS_BUCKETS
        ]
        yield HistogramMetricFamily(
            "doco_seconds_to_pull_request",
            "From the incident to its pull request, live model only",
            [*buckets, ("+Inf", float(len(seconds)))],
            sum(seconds),
        )


@router.get("/metrics", include_in_schema=False)
def show(request: Request) -> Response:
    """Outside /api, so no proxy forwards it. For this machine only, like the local login."""
    hosts = [end[0] if end else "" for end in (request.client, request.scope.get("server"))]
    # A website could point its own name at 127.0.0.1, but not one of these.
    name = request.url.hostname or ""
    named = name in ("localhost", "host.docker.internal") or auth.is_loopback(name)
    if not named or not all(map(auth.is_loopback, hosts)):
        raise HTTPException(404)
    database = CollectorRegistry()
    database.register(_Database(read()))
    return Response(
        generate_latest(REQUESTS) + generate_latest(database), media_type=CONTENT_TYPE_LATEST
    )
