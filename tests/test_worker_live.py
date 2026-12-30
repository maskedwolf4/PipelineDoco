"""Real jobs through the real Redis, Postgres and dbt, with a worker that gets killed.

Every test has a database schema, a data folder and a Redis database of its own. No model is called.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import redis
from conftest import PIPELINE_DIR
from pydantic import BaseModel
from test_agent_graph import FIX
from test_git_adapter import run_git
from test_jobs_live import broken, heal
from test_postgres_live import private_schema  # noqa: F401 - used by every test here

from pipelinedoco import knowledge, triage
from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import Outcome
from pipelinedoco.entrypoints import worker
from pipelinedoco.entrypoints.cli import platform

pytestmark = pytest.mark.live

REDIS_URL = "redis://localhost:6379/9"
STAGING = "pipeline/models/staging/stg_trips.sql"
DOCO = str(Path(sys.executable).with_name("doco"))


@pytest.fixture(autouse=True)
def private_queue(doco_home: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("REDIS_URL", REDIS_URL)
    monkeypatch.setenv("LLM_MODE", "mock")
    with redis.Redis.from_url(REDIS_URL, socket_timeout=5) as queue:
        queue.flushdb()
        yield
        queue.flushdb()


@pytest.fixture
def start_worker(tmp_path: Path) -> Iterator[Callable[[], subprocess.Popen[bytes]]]:
    started: list[subprocess.Popen[bytes]] = []
    log = (tmp_path / "worker.log").open("wb")

    def start() -> subprocess.Popen[bytes]:
        # A group of its own, so that the child dies with it.
        started.append(
            subprocess.Popen(
                [sys.executable, DOCO, "worker"], stdout=log, stderr=log, start_new_session=True
            )
        )
        return started[-1]

    try:
        yield start
    finally:
        for process in started:
            stop(process)
        log.close()
        print((tmp_path / "worker.log").read_text()[-3000:])  # pytest shows it after a failure


def stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(10)


def planted(count: int) -> tuple[list[str], list[str]]:
    """Queued repairs with mock replies: the IDs of their incidents and of their jobs."""
    incidents = [broken(f"user-{number}") for number in range(count)]
    jobs = [heal(f"user-{number}", id_, mock=True).id for number, id_ in enumerate(incidents)]
    return incidents, jobs


def kill_child(jobs: list[str]) -> None:
    assert platform._wait(lambda: platform._kill_worker(jobs), 90, every=0.02)


def job_rows(jobs: list[str]) -> list[tuple[object, ...]]:
    return platform._rows("select state, tries, error from jobs where id = any(%s)", jobs)


def all_done(jobs: list[str]) -> bool:
    return {state for state, _, _ in job_rows(jobs)} == {"done"}


def test_killed_child_job_is_finished_once(
    start_worker: Callable[[], subprocess.Popen[bytes]],
) -> None:
    incidents, jobs = planted(3)
    start_worker()  # finds the jobs in Postgres, because no message was ever sent

    kill_child(jobs)

    assert platform._wait(lambda: all_done(jobs), 90)
    assert sorted(tries for _, tries, _ in job_rows(jobs)) == [1, 1, 2]
    for incident_id in incidents:
        result = postgres.heal_result(incident_id)
        assert result
        assert (result.outcome, result.llm_mode) == (Outcome.ESCALATED, "mock")
        assert len(postgres.attempts(incident_id)) == 3


def test_killed_worker_job_is_finished_after_restart(
    start_worker: Callable[[], subprocess.Popen[bytes]],
) -> None:
    _, jobs = planted(2)
    first = start_worker()
    running = "select 1 from jobs where state = 'running' and id = any(%s)"
    assert platform._wait(lambda: platform._rows(running, jobs), 90, every=0.02)
    stop(first)
    assert not all_done(jobs)
    with redis.Redis.from_url(REDIS_URL, socket_timeout=5) as queue:
        queue.flushdb()  # and Redis has lost everything too

    start_worker()

    assert platform._wait(lambda: all_done(jobs), 90)


def test_job_that_always_kills_its_worker_fails_after_3_tries(
    start_worker: Callable[[], subprocess.Popen[bytes]],
) -> None:
    [incident_id], jobs = planted(1)
    start_worker()

    for _ in range(worker.MAX_TRIES):
        kill_child(jobs)

    assert platform._wait(lambda: job_rows(jobs)[0][0] == "failed", 90)
    assert job_rows(jobs) == [("failed", worker.MAX_TRIES + 1, worker.GAVE_UP)]
    assert postgres.heal_result(incident_id) is None


# In this process, with a real dbt.


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The committed dbt project in a repository of its own, because a repair makes a branch."""
    root = tmp_path / "project"
    shutil.copytree(
        PIPELINE_DIR, root / "pipeline", ignore=shutil.ignore_patterns("target", "logs")
    )
    run_git(root, "init", "--quiet")
    run_git(root, "add", ".")
    run_git(root, "commit", "--quiet", "-m", "start")
    monkeypatch.setattr(warehouse, "REPO", root)

    def no_search(*args: object, **options: object) -> None:
        raise RuntimeError("no knowledge base in this test")

    monkeypatch.setattr(knowledge, "search", no_search)
    return root


def run_break(user: str, fault: str, seed: int) -> str:
    job = postgres.add_break_job(user, fault, seed)
    worker.run_job(job.id)
    done = postgres.job(user, job.id)
    assert done
    assert (done.state, done.error) == ("done", None)
    assert done.incident_id
    return done.incident_id


def test_break_then_heal_opens_a_pull_request(
    project: Path, doco_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def reply(step: str, system: str, user: str, schema: type[BaseModel], _: str) -> BaseModel:
        fixed = git.show(STAGING).replace("t.tpep_pickup_datetime", "t.pickup_datetime")
        replies: dict[str, object] = {
            "diagnose": {
                "cause": "The source renamed a column",
                "evidence_ids": ["E1"],
                "confidence": 0.9,
                "fix_in_code": True,
            },
            "propose": {"edits": [{"path": STAGING, "new_text": fixed}]},
        }
        return schema.model_validate(replies[step])

    monkeypatch.setattr(client, "complete", reply)
    monkeypatch.setattr(triage, "choose", lambda text, incident_id: FIX)
    worker.prepare()
    incident_id = run_break("alice", "F01", 2)

    job = heal("alice", incident_id)
    worker.run_job(job.id)
    worker.run_job(job.id)  # a repeated message

    result = postgres.heal_result(incident_id)
    assert result
    assert (result.outcome, result.pr_mode, result.attempts) == (Outcome.PR_OPENED, "local", 1)
    assert postgres.heal_job("alice", incident_id) == job.model_copy(update={"state": "done"})
    assert postgres.heal_job("bob", incident_id) is None
    assert run_git(project, "branch", "--list", "doco/*") == ""
    assert "DOCO_HOME" in os.environ and warehouse.doco_home() == doco_home


def test_two_breaks_do_not_share_a_warehouse(project: Path, doco_home: Path) -> None:
    worker.prepare()
    old = doco_home / "demo/old"
    old.mkdir()
    os.utime(old, (time.time() - worker.KEEP_SECONDS - 60,) * 2)

    first, second = run_break("alice", "F01", 2), run_break("bob", "F03", 1)

    homes = [worker._home_of(incident_id) for incident_id in (first, second)]
    columns = []
    for home in (*homes, doco_home / "demo/template"):
        with worker._environment(DOCO_HOME=str(home)):
            columns.append("pickup_datetime" in warehouse.landing_schemas("x")[0].columns)
    assert columns == [True, False, False]
    assert not old.exists()

    shutil.rmtree(homes[0])
    job = heal("alice", first)
    worker.run_job(job.id)
    failed = postgres.job("alice", job.id)
    assert failed
    assert (failed.state, failed.error) == ("failed", worker.NO_FOLDER)
