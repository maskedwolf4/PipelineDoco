"""What Prometheus reads, who may read it, and whether the dashboard asks for the right names."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from test_postgres_live import private_schema

from pipelinedoco.adapters import postgres
from pipelinedoco.entrypoints import api
from pipelinedoco.entrypoints.api import metrics

LOCAL = "http://127.0.0.1:8000"
ME = ("127.0.0.1", 50000)
MONITORING = Path(__file__).parents[1] / "infra/monitoring"
NOTHING = metrics.Numbers(jobs={}, heals={}, cost_today=0.0, seconds=[])

# Only for the test that needs a real database.
private_database = pytest.fixture(private_schema.__wrapped__)  # type: ignore[attr-defined]


@pytest.fixture
def client() -> TestClient:
    return TestClient(api.app, LOCAL, client=ME, raise_server_exceptions=False)


def scrape(client: TestClient) -> dict[str, float]:
    answer = client.get("/metrics")
    assert answer.status_code == 200
    lines = [line for line in answer.text.splitlines() if not line.startswith("#")]
    return {name: float(value) for name, value in (line.rsplit(" ", 1) for line in lines)}


@pytest.mark.live
@pytest.mark.usefixtures("private_database")
def test_metrics_match_the_database(client: TestClient) -> None:
    now = datetime.now(UTC)
    with postgres.connect() as con:
        con.execute(
            "insert into pipeline_runs values ('run', 'duckdb', %s, %s, 'incident', 'sha')",
            [now, now],
        )
        # 20 and 40 seconds to a pull request. The mock one does not count as time.
        for outcome, mode, seconds in (
            ("pr_opened", "live", 20),
            ("pr_opened", "live", 40),
            ("pr_opened", "mock", 1),
            ("escalated", "live", 5),
        ):
            id_ = str(uuid4())
            con.execute(
                "insert into incidents values (%s, 'run', 'k', 'n', 'e', null, 'open', %s)",
                [id_, now - timedelta(seconds=seconds)],
            )
            con.execute(
                """
                insert into heal_results
                values (%s, %s, 'passed', 1, 0, null, null, 'local', %s, %s)
                """,
                [id_, outcome, mode, now],
            )
        for age, cost in ((timedelta(0), 0.25), (timedelta(days=2), 5.0)):
            con.execute(
                """
                insert into llm_calls (id, step, provider, model, input_tokens, output_tokens,
                  cost_usd, latency_ms, created_at) values (%s, 's', 'p', 'm', 1, 1, %s, 1, %s)
                """,
                [str(uuid4()), cost, now - age],
            )
        for state in ("queued", "queued", "done"):
            con.execute(
                "insert into jobs (id, user_id, kind, state, created_at) "
                "values (%s, 'alice', 'break', %s, %s)",
                [str(uuid4()), state, now],
            )

    found = scrape(client)

    assert found['doco_jobs{state="queued"}'] == 2
    assert found['doco_jobs{state="running"}'] == 0
    assert found['doco_jobs{state="done"}'] == 1
    assert found['doco_heals_total{llm_mode="live",outcome="pr_opened"}'] == 2
    assert found['doco_heals_total{llm_mode="mock",outcome="pr_opened"}'] == 1
    assert found['doco_heals_total{llm_mode="live",outcome="escalated"}'] == 1
    assert found["doco_llm_cost_usd_today"] == 0.25
    assert found['doco_seconds_to_pull_request_bucket{le="15.0"}'] == 0
    assert found['doco_seconds_to_pull_request_bucket{le="30.0"}'] == 1
    assert found['doco_seconds_to_pull_request_bucket{le="+Inf"}'] == 2
    assert found["doco_seconds_to_pull_request_count"] == 2
    assert found["doco_seconds_to_pull_request_sum"] == pytest.approx(60)


def test_metrics_are_refused_from_outside(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "read", lambda: pytest.fail("nobody may cause a query"))

    outside = TestClient(api.app, LOCAL, client=("203.0.113.7", 50000))
    other_name = TestClient(api.app, LOCAL, client=ME, headers={"Host": "evil.example:8000"})
    other_address = TestClient(api.app, "http://192.168.1.5:8000", client=ME)

    for refused in (outside, other_name, other_address):
        assert refused.get("/metrics").status_code == 404


def test_metrics_for_prometheus_in_a_container(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "read", lambda: NOTHING)

    client = TestClient(api.app, LOCAL, client=ME)

    answer = client.get("/metrics", headers={"Host": "host.docker.internal:8000"})

    assert answer.status_code == 200


def test_metrics_without_a_database(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    def down() -> metrics.Numbers:
        raise psycopg.OperationalError("no route")

    monkeypatch.setattr(metrics, "read", down)

    assert client.get("/metrics").status_code == 503


def test_latency_is_counted_by_route(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "read", lambda: NOTHING)
    name = "doco_request_seconds_count"
    route = f'{name}{{method="GET",route="/api/jobs/{{job_id}}",status="401"}}'
    unknown = f'{name}{{method="GET",route="unknown",status="404"}}'
    odd = f'{name}{{method="other",route="unknown",status="404"}}'
    before = scrape(client)

    for _ in range(2):
        client.get(f"/api/jobs/{uuid4()}")
        client.get(f"/{uuid4()}")
        client.request("MADEUP", f"/{uuid4()}")
    after = scrape(client)

    # An address or method that a visitor invents never becomes a series of its own.
    for series in (route, unknown, odd):
        assert after[series] - before.get(series, 0) == 2


def test_dashboard_uses_only_metrics_that_exist(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(metrics, "read", lambda: NOTHING)
    client.get("/api/incidents")
    exist = {name.split("{")[0] for name in scrape(client)}
    # These have no series while there is no healing.
    exist |= {"doco_heals_total"}
    dashboard = json.loads((MONITORING / "dashboard.json").read_text())

    asked = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]

    assert asked
    for expression in asked:
        names = set(re.findall(r"\bdoco_\w+", expression))
        assert names, expression
        assert names <= exist, expression
