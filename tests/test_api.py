"""The API without its services: who gets in, what leaves it, and what it answers when one is down.

The job store is replaced. tests/test_worker_live.py uses the real one.
"""

from __future__ import annotations

import json
import re
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import jwt
import psycopg
import pytest
import uvicorn
from conftest import FAKE_SECRET
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from fastapi.testclient import TestClient
from kombu.exceptions import OperationalError as QueueError
from typer.testing import CliRunner

from pipelinedoco import agent
from pipelinedoco.adapters import git, postgres
from pipelinedoco.core.contracts import (
    EvalReport,
    HealResult,
    HealStep,
    IncidentPage,
    Job,
    Outcome,
)
from pipelinedoco.entrypoints import api, worker
from pipelinedoco.entrypoints.api import auth
from pipelinedoco.entrypoints.cli import app as cli
from pipelinedoco.entrypoints.cli import platform
from pipelinedoco.evaluation import report

LOCAL = "http://127.0.0.1:8000"
ME = ("127.0.0.1", 50000)
INCIDENT_ID = "0f8fad5b-d9cb-469f-a165-70867728950e"
JOB = Job(
    id="7c9e6679-7425-40de-944b-e07fc1f90ae7",
    kind="heal",
    incident_id=INCIDENT_ID,
    state="queued",
    replay=False,
    error=None,
)
SUPABASE = "https://project.supabase.co"


@pytest.fixture(autouse=True)
def private_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DOCO_HOME", str(tmp_path))
    monkeypatch.setenv("LLM_MODE", "mock")
    monkeypatch.delenv("SUPABASE_URL", raising=False)


@pytest.fixture
def client() -> TestClient:
    return TestClient(api.app, LOCAL, client=ME, raise_server_exceptions=False)


@pytest.fixture
def alice() -> dict[str, str]:
    return bearer(auth.local_token("alice"))


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_every_route_but_health_needs_a_token(client: TestClient) -> None:
    routes = api.protected_routes()

    assert len(routes) == 8
    for method, path in routes:
        answer = client.request(method, re.sub(r"{\w+}", str(uuid4()), path))
        assert answer.status_code == 401, path
        assert answer.headers["WWW-Authenticate"] == "Bearer"
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(path).status_code == 404


def test_forged_tokens_are_refused(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(postgres, "user_incidents", lambda user: [])
    good, key = auth.local_claims("alice"), auth.local_key()
    pem = key.public_key().public_bytes(
        auth.serialization.Encoding.PEM, auth.serialization.PublicFormat.SubjectPublicKeyInfo
    )
    header = jwt.utils.base64url_encode(b'{"alg":"HS256","typ":"JWT"}')
    body = jwt.utils.base64url_encode(
        json.dumps(good | {name: int(good[name].timestamp()) for name in ("iat", "exp")}).encode()
    )
    signed = jwt.algorithms.HMACAlgorithm(jwt.algorithms.HMACAlgorithm.SHA256).sign(
        header + b"." + body, pem
    )
    forged = {
        **platform._forged_tokens("alice"),
        "wrong issuer": jwt.encode(good | {"iss": "other"}, key, "ES256"),
        "HS256": b".".join([header, body, jwt.utils.base64url_encode(signed)]).decode(),
        "no user": jwt.encode(good | {"sub": ""}, key, "ES256"),
        "garbage": "x",
    }
    for claim in ("exp", "iss", "aud", "sub"):
        without = {name: value for name, value in good.items() if name != claim}
        forged[f"without {claim}"] = jwt.encode(without, key, "ES256")

    assert client.get("/api/incidents", headers=bearer(auth.local_token("a"))).status_code == 200
    for name, token in forged.items():
        assert client.get("/api/incidents", headers=bearer(token)).status_code == 401, name


def test_local_login(client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    asked: list[str] = []
    monkeypatch.setattr(postgres, "user_incidents", lambda user: asked.append(user) or [])

    token = client.post("/api/dev/token", params={"user": "alice"}).json()["token"]

    assert client.get("/api/incidents", headers=bearer(token)).json() == []
    assert asked == ["alice"]
    assert (tmp_path / "dev-issuer.pem").stat().st_mode & 0o777 == 0o600
    assert [path.name for path in tmp_path.iterdir()] == ["dev-issuer.pem"]
    assert client.post("/api/dev/token", params={"user": "a b"}).status_code == 422


@pytest.mark.parametrize(
    ("base_url", "visitor", "headers"),
    [
        ("http://10.0.0.5:8000", "127.0.0.1", {"host": "localhost"}),  # listens on a network
        (LOCAL, "10.0.0.9", {}),  # a visitor who came through a proxy
        (LOCAL, "localhost", {}),  # a name in a forwarding header is no address
        (LOCAL, "127.0.0.1", {"host": "evil.example:8000"}),  # a website with our address
        (LOCAL, "127.0.0.1", {"x-forwarded-host": "evil.example:3000"}),  # the same, by the web app
        (LOCAL, "127.0.0.1", {"x-forwarded-host": "localhost, evil.example"}),
        (LOCAL, "127.0.0.1", {"host": "["}),
    ],
)
def test_local_issuer_is_off_for_an_outside_address(
    base_url: str, visitor: str, headers: dict[str, str], alice: dict[str, str]
) -> None:
    outside = TestClient(api.app, base_url, client=(visitor, 1), headers=headers)

    assert outside.post("/api/dev/token", params={"user": "alice"}).status_code == 404
    assert outside.get("/api/incidents", headers=alice).status_code == 401


@pytest.mark.parametrize("visitor", ["127.0.0.1", "::1", "::ffff:127.0.0.1"])
def test_local_issuer_works_through_the_web_app(visitor: str) -> None:
    web = TestClient(
        api.app, LOCAL, client=(visitor, 1), headers={"x-forwarded-host": "localhost:3000"}
    )

    assert web.post("/api/dev/token", params={"user": "alice"}).status_code == 200


def supabase_token(key: Any, algorithm: str = "ES256", **changes: object) -> str:
    claims = {
        "sub": "user-1",
        "iss": f"{SUPABASE}/auth/v1",
        "aud": "authenticated",
        "exp": datetime.now(UTC) + timedelta(hours=1),
    }
    return jwt.encode(claims | changes, key, algorithm, headers={"kid": algorithm})


@pytest.fixture
def supabase(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A project with an ES256 key and an old RS256 one. Returns the private keys."""
    keys = {
        "ES256": ec.generate_private_key(ec.SECP256R1()),
        "RS256": rsa.generate_private_key(65537, 2048),
    }
    public = [
        jwt.get_algorithm_by_name(name).to_jwk(key.public_key(), as_dict=True)
        | {"kid": name, "alg": name, "use": "sig"}
        for name, key in keys.items()
    ]
    monkeypatch.setenv("SUPABASE_URL", f"{SUPABASE}/")
    monkeypatch.setattr(jwt.PyJWKClient, "fetch_data", lambda self: {"keys": public})
    auth._supabase_keys.cache_clear()
    return keys


def test_local_issuer_is_off_with_supabase(
    client: TestClient, supabase: dict[str, Any], alice: dict[str, str]
) -> None:
    assert client.post("/api/dev/token", params={"user": "alice"}).status_code == 404
    assert client.get("/api/incidents", headers=alice).status_code == 401


def test_supabase_token_with_a_fake_key_set(
    supabase: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []
    monkeypatch.setattr(postgres, "user_incidents", lambda user: asked.append(user) or [])
    outside = TestClient(api.app, "https://doco.example", client=("203.0.113.7", 1))
    key = supabase["ES256"]

    def status(token: str) -> int:
        return outside.get("/api/incidents", headers=bearer(token)).status_code

    assert status(supabase_token(key)) == 200
    assert asked == ["user-1"]
    for wrong in (
        supabase_token(key, iss=SUPABASE),
        supabase_token(key, aud="anon"),
        supabase_token(ec.generate_private_key(ec.SECP256R1())),
        supabase_token(supabase["RS256"], "RS256"),
    ):
        assert status(wrong) == 401

    def fail(self: object) -> None:
        raise jwt.PyJWKClientConnectionError("no route to host")

    monkeypatch.setattr(jwt.PyJWKClient, "fetch_data", fail)
    auth._supabase_keys.cache_clear()
    assert status(supabase_token(key)) == 503


def test_redis_down_gives_503_and_keeps_the_job(
    client: TestClient, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    added: list[tuple[object, ...]] = []
    monkeypatch.setattr(postgres, "add_break_job", lambda *args: added.append(args) or JOB)

    with worker.celery.connection_for_write("redis://127.0.0.1:1/0") as down:
        real = worker.run_job.apply_async
        monkeypatch.setattr(
            worker.run_job, "apply_async", lambda *a, **k: real(*a, **k, connection=down)
        )
        answer = client.post("/api/demo/break?fault=F01", headers=alice)

    assert (answer.status_code, len(added)) == (503, 1)
    assert "127.0.0.1" not in answer.text
    user, fault, seed = added[0]
    assert (user, fault) == ("alice", "F01")
    assert 1 <= int(str(seed)) <= 1000


def test_health_names_what_is_down(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_URL", "postgresql://doco:pw@127.0.0.1:1/none")
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:1/0")

    answer = client.get("/api/health")

    assert answer.status_code == 503
    assert answer.json() == {
        "status": "down",
        "llm_mode": "mock",
        "failed": ["postgres", "redis"],
    }


def test_refusals_and_database_errors_have_no_details(
    client: TestClient, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def busy(*args: object) -> None:
        raise postgres.JobRefused("Your last job is still running", 10)

    def down(*args: object) -> None:
        raise psycopg.OperationalError("connection to 10.1.2.3 failed")

    monkeypatch.setattr(postgres, "add_break_job", busy)
    refused = client.post("/api/demo/break?fault=F03", headers=alice)
    monkeypatch.setattr(postgres, "add_break_job", down)
    broken = client.post("/api/demo/break?fault=F03", headers=alice)

    assert (refused.status_code, refused.headers["Retry-After"]) == (429, "10")
    assert broken.status_code == 503
    assert "10.1.2.3" not in broken.text
    assert client.post("/api/demo/break?fault=F12", headers=alice).status_code == 422


def test_heal_sends_only_an_unfinished_job_again(
    client: TestClient, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[str] = []
    monkeypatch.setattr(worker, "send", sent.append)
    path = f"/api/incidents/{INCIDENT_ID}/heal"

    for state, times in (("queued", 1), ("running", 2), ("done", 2)):
        found = JOB.model_copy(update={"state": state})
        monkeypatch.setattr(postgres, "add_heal_job", lambda user, incident_id, job=found: job)
        answer = client.post(f"{path}?mock=true", headers=alice)
        assert (answer.status_code, answer.json()["state"]) == (202, state)
        assert sent == [JOB.id] * times

    monkeypatch.setattr(postgres, "add_heal_job", lambda user, incident_id: None)
    assert client.post(path, headers=alice).status_code == 404


def test_page_hides_secrets_and_local_paths(
    client: TestClient, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_API_KEY", FAKE_SECRET)
    text = f"{FAKE_SECRET} in {api.warehouse.REPO}/a.sql, {Path.home()}/b and {tmp_path}/c"
    row = {
        "id": INCIDENT_ID,
        "run_id": "run-1",
        "failure_kind": "model_error",
        "failed_node": "stg_trips",
        "error_text": text,
        "schema_diff": None,
        "status": "fix_proposed",
        "created_at": datetime.now(UTC),
    }
    result = HealResult(
        incident_id=INCIDENT_ID,
        outcome=Outcome.PR_OPENED,
        validation="passed",
        attempts=1,
        cost_usd=0,
        confidence=0.9,
        pr_url=f"{tmp_path}/prs/x.md",
        pr_mode="local",
        llm_mode="mock",
    )
    attempt = {
        "id": "a",
        "attempt_no": 1,
        "diagnosis": None,
        "patch": text,
        "validation": {"status": "failed", "errors": [text]},
        "cost_usd": 0.0,
    }
    monkeypatch.setattr(postgres, "user_incident", lambda user, incident_id: row)
    monkeypatch.setattr(postgres, "heal_job", lambda user, incident_id: JOB)
    monkeypatch.setattr(postgres, "heal_result", lambda incident_id: result)
    monkeypatch.setattr(postgres, "attempts", lambda incident_id: [attempt])
    evidence = [{"id": "E1", "tool": "get_run_log", "content": text}]
    monkeypatch.setattr(agent, "progress", lambda incident_id: ([], evidence))

    answer = client.get(f"/api/incidents/{INCIDENT_ID}", headers=alice)

    page = IncidentPage.model_validate(answer.json())
    assert page.incident.error_text == "*** in <project>/a.sql, ~/b and <data>/c"
    assert page.result
    assert page.result.pr_url is None
    for private in (FAKE_SECRET, str(Path.home()), str(tmp_path)):
        assert private not in answer.text


# Live events, on a real server: the test client cannot read an answer that has not ended.


class Repair:
    """A repair that has started some steps."""

    def __init__(self) -> None:
        self.steps = 2
        self.job = JOB.model_copy(update={"state": "running"})

    def progress(self, incident_id: str) -> tuple[list[HealStep], list[object]]:
        at = datetime.now(UTC)
        names = ("gather", "decide", "diagnose", "propose")
        return [
            HealStep(seq=seq, node=node, attempt=0, at=at)
            for seq, node in enumerate(names[: self.steps])
        ], []


@pytest.fixture
def repair(monkeypatch: pytest.MonkeyPatch) -> Repair:
    found = Repair()
    monkeypatch.setattr(postgres, "heal_job", lambda user, incident_id: found.job)
    monkeypatch.setattr(agent, "progress", found.progress)
    monkeypatch.setattr(postgres, "user_incidents", lambda user: [])
    monkeypatch.setattr(api, "POLL_SECONDS", 0.05)
    return found


@pytest.fixture
def server(repair: Repair) -> Iterator[httpx.Client]:
    config = uvicorn.Config(api.app, port=0, log_level="warning", timeout_graceful_shutdown=1)
    running = uvicorn.Server(config)
    thread = threading.Thread(target=running.run)
    thread.start()
    try:
        while not running.started:
            time.sleep(0.01)
        [port] = {s.getsockname()[1] for one in running.servers for s in one.sockets}
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=5) as http:
            yield http
    finally:
        running.should_exit = True
        thread.join(10)


EVENTS = f"/api/incidents/{INCIDENT_ID}/events"


def ids(text: str) -> list[str]:
    return re.findall(r"^id: (\d+)$", text, re.MULTILINE)


def test_events_resume_after_last_event_id(
    server: httpx.Client, repair: Repair, alice: dict[str, str]
) -> None:
    with server.stream("GET", EVENTS, headers=alice) as stream:
        assert stream.headers["content-type"].startswith("text/event-stream")
        assert stream.headers["cache-control"] == "no-cache, no-transform"
        lines = stream.iter_lines()
        first = [next(lines) for _ in range(8)]
        assert ids("\n".join(first)) == ["0", "1"]
        repair.steps = 4
        repair.job = JOB.model_copy(update={"state": "done", "replay": True})
        rest = "\n".join(lines)
    assert ids(rest) == ["2", "3"]
    assert rest.strip().endswith('event: end\ndata: {"state": "done", "replay": true}')

    again = server.get(EVENTS, headers=alice | {"Last-Event-ID": "2"})
    assert ids(again.text) == ["3"]
    assert ids(server.get(EVENTS, headers=alice | {"Last-Event-ID": "x"}).text) == [*"0123"]


def test_open_streams_do_not_block_other_requests(
    server: httpx.Client, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(api, "STREAMS", 3)
    bob, carol = (bearer(auth.local_token(name)) for name in ("bob", "carol"))
    with (
        server.stream("GET", EVENTS, headers=alice) as one,
        server.stream("GET", EVENTS, headers=alice) as two,
    ):
        assert (one.status_code, two.status_code) == (200, 200)
        assert server.get(EVENTS, headers=alice).status_code == 429  # her third
        with server.stream("GET", EVENTS, headers=bob) as three:
            assert three.status_code == 200
            assert server.get(EVENTS, headers=carol).status_code == 429  # the fourth of all
            assert server.get("/api/incidents", headers=alice).status_code == 200

    until = time.monotonic() + 5
    while api._streams and time.monotonic() < until:
        time.sleep(0.05)
    assert not api._streams


def test_events_without_a_repair(
    client: TestClient, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(postgres, "heal_job", lambda user, incident_id: None)

    assert client.get(EVENTS, headers=alice).status_code == 404


@pytest.mark.parametrize(
    ("mode", "spent", "healed"), [("live", 0.95, False), ("live", 0.5, True), ("mock", 0.95, True)]
)
def test_no_budget_means_replay_and_no_agent_call(
    mode: str, spent: float, healed: bool, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("LLM_MODE", mode)
    monkeypatch.setenv("MAX_COST_PER_INCIDENT_USD", "0.10")
    monkeypatch.setenv("DAILY_LLM_BUDGET_USD", "1.00")
    calls: list[tuple[str, dict[str, object]]] = []
    ended: list[dict[str, object]] = []
    monkeypatch.setattr(agent, "heal", lambda *args, **options: calls.append((args[0], options)))
    monkeypatch.setattr(git, "delete_heal_branch", lambda incident_id: None)
    monkeypatch.setattr(worker, "_home_of", lambda incident_id: tmp_path)
    monkeypatch.setattr(postgres, "heal_result", lambda incident_id: None)
    monkeypatch.setattr(postgres, "llm_spend", lambda incident_id: (0.0, spent))
    monkeypatch.setattr(postgres, "finish_job", lambda job_id, **end: ended.append(end))

    worker._heal({"id": "job", "incident_id": INCIDENT_ID, "mock": False})

    assert calls == ([(INCIDENT_ID, {"pr_mode": "local"})] if healed else [])
    assert ended == [{} if healed else {"replay": True}]


def test_queue_error_is_what_a_dead_redis_raises() -> None:
    with (
        worker.celery.connection_for_write("redis://127.0.0.1:1/0") as down,
        pytest.raises(QueueError),
    ):
        worker.run_job.apply_async(("x",), retry=False, connection=down)


def test_recording_is_live_and_has_no_local_paths(
    client: TestClient, alice: dict[str, str]
) -> None:
    answer = client.get("/api/recording", headers=alice)

    page = IncidentPage.model_validate(answer.json())
    assert page.recording
    assert page.result
    assert (page.result.llm_mode, page.result.outcome) == ("live", "pr_opened")
    assert page.steps
    assert page.attempts[-1].validation.status == "passed"
    assert page.attempts[-1].patch
    for private in ("/home/", "/tmp/", Path.home().name):
        assert private not in answer.text


def test_summary_hides_case_results(
    client: TestClient, alice: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    saved = EvalReport(
        git_sha="abc",
        code_id="code",
        split="dev",
        variant="rag",
        model="m",
        settings={"SECRET_SETTING": "1"},
        cases=1,
        metrics={"fix_rate": 1.0},
        counts={"fix_rate": (1, 1)},
        results=[],
    )

    def latest(split: str, variant: str) -> tuple[Path, EvalReport] | None:
        if (split, variant) == ("smoke", "rag"):
            raise ValueError("cannot be read")
        return (Path("x"), saved) if (split, variant) == ("dev", "rag") else None

    monkeypatch.setattr(report, "latest", latest)
    monkeypatch.setattr(git, "stale_commits", lambda sha, paths: 2)

    assert client.get("/api/metrics/summary", headers=alice).json() == [
        {
            "split": "dev",
            "variant": "rag",
            "model": "m",
            "git_sha": "abc",
            "cases": 1,
            "metrics": {"fix_rate": 1.0},
            "counts": {"fix_rate": [1, 1]},
            "stale_commits": 2,
        }
    ]


def test_serve_refuses_an_outside_address(monkeypatch: pytest.MonkeyPatch) -> None:
    started: list[str] = []
    monkeypatch.setattr(uvicorn, "run", lambda app, host, **options: started.append(host))

    refused = CliRunner().invoke(cli, ["serve", "--host", "0.0.0.0"])
    assert (refused.exit_code, started) == (1, [])
    assert CliRunner().invoke(cli, ["serve"]).exit_code == 0
    monkeypatch.setenv("SUPABASE_URL", SUPABASE)
    assert CliRunner().invoke(cli, ["serve", "--host", "0.0.0.0"]).exit_code == 0
    assert started == ["127.0.0.1", "0.0.0.0"]


def test_only_a_worker_of_this_project_is_killed(
    secret_pid: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(platform, "_rows", lambda sql, ids: [("job", secret_pid)])

    with pytest.raises(ValueError, match="no worker of this project"):
        platform._kill_worker(["job"])

    assert " Z " not in Path(f"/proc/{secret_pid}/stat").read_text()
