"""The job store and the locks against the real Postgres, in a schema of its own."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest
from test_postgres_live import (  # noqa: F401 - private_schema is used by every test here
    count,
    private_schema,
    save_open_incident,
    spend,
)

from pipelinedoco.adapters import postgres
from pipelinedoco.core.contracts import HealResult, Job, Outcome

pytestmark = pytest.mark.live


def broken(user: str) -> str:
    """The incident of a break job that this user finished."""
    incident_id = save_open_incident(f"run-{uuid4()}")
    postgres.finish_job(postgres.add_break_job(user, "F01", 1).id, incident_id=incident_id)
    return incident_id


def heal(user: str, incident_id: str, **options: bool) -> Job:
    job = postgres.add_heal_job(user, incident_id, **options)
    assert job
    return job


def test_two_users_never_see_each_other() -> None:
    incident_id = broken("alice")
    job = heal("alice", incident_id)

    assert postgres.job("alice", job.id) == job
    [row] = postgres.user_incidents("alice")
    assert (row.id, row.status, row.outcome) == (incident_id, "open", None)
    assert postgres.user_incident("alice", incident_id) == postgres.incident(incident_id)

    assert postgres.job("bob", job.id) is None
    assert postgres.user_incidents("bob") == []
    assert postgres.user_incident("bob", incident_id) is None
    assert postgres.add_heal_job("bob", incident_id) is None
    assert postgres.add_heal_job("alice", "no-such-incident") is None
    # An incident of the owner belongs to no visitor.
    assert postgres.add_heal_job("alice", save_open_incident("cli")) is None
    assert count("jobs") == 2


def test_incident_row_shows_the_outcome() -> None:
    incident_id = broken("alice")
    result = HealResult(
        incident_id=incident_id,
        outcome=Outcome.ESCALATED,
        validation="failed",
        attempts=3,
        cost_usd=0,
        confidence=None,
        pr_url=None,
        pr_mode="local",
        llm_mode="mock",
    )
    postgres.save_heal_result(result)

    [row] = postgres.user_incidents("alice")

    assert (row.status, row.outcome) == ("escalated", Outcome.ESCALATED)


def test_job_from_start_to_finish() -> None:
    job = postgres.add_break_job("alice", "F03", 7)
    assert (job.kind, job.state, job.incident_id, job.replay) == ("break", "queued", None, False)
    assert postgres.unfinished_jobs() == [job.id]

    first, second = postgres.start_job(job.id, 11), postgres.start_job(job.id, 12)

    assert first and second
    assert (first["fault"], first["seed"], first["mock"]) == ("F03", 7, False)
    assert (first["tries"], second["tries"], second["worker_pid"]) == (1, 2, 12)
    assert (second["state"], postgres.unfinished_jobs()) == ("running", [job.id])

    postgres.finish_job(job.id, error="dbt is missing")
    postgres.finish_job(job.id)  # a job has one end

    done = postgres.job("alice", job.id)
    assert done
    assert (done.state, done.error) == ("failed", "dbt is missing")
    assert postgres.unfinished_jobs() == []
    assert postgres.start_job(job.id, 13) is None
    assert postgres.start_job("no-such-job", 13) is None


def test_second_heal_returns_the_same_job() -> None:
    incident_id = broken("alice")
    job = heal("alice", incident_id)

    assert heal("alice", incident_id) == job
    postgres.finish_job(job.id)
    assert heal("alice", incident_id).id == job.id

    # These two repaired nothing, so the next click is a new try.
    postgres.finish_job(heal("bob", other := broken("bob")).id, error="no answer")
    retry = heal("bob", other)
    assert retry.state == "queued"
    postgres.finish_job(retry.id, replay=True)
    assert postgres.job("bob", retry.id) == retry.model_copy(
        update={"state": "done", "replay": True}
    )
    assert heal("bob", other).id != retry.id


def test_mock_is_only_set_by_its_option() -> None:
    planted, clicked = broken("smoke"), broken("alice")

    job = heal("smoke", planted, mock=True)

    assert heal("smoke", planted).id == job.id  # a request for it changes nothing
    started = [postgres.start_job(found.id, 1) for found in (job, heal("alice", clicked))]
    assert [row and row["mock"] for row in started] == [True, False]


def test_one_unfinished_job_per_user() -> None:
    first, second = broken("alice"), broken("alice")
    heal("alice", first)

    with pytest.raises(postgres.JobRefused) as refused:
        postgres.add_heal_job("alice", second)
    with pytest.raises(postgres.JobRefused):
        postgres.add_break_job("alice", "F01", 1)

    assert refused.value.reason
    assert refused.value.retry_after > 0
    postgres.add_break_job("bob", "F01", 1)


def test_seventh_job_in_an_hour_is_refused() -> None:
    now = datetime.now(UTC)
    jobs = []
    for _ in range(6):
        jobs.append(postgres.add_break_job("alice", "F01", 1).id)
        postgres.finish_job(jobs[-1], error="failed jobs count too")
    with postgres.connect() as con:
        for age, job_id in zip((59, 50, 40, 30, 20, 10), jobs, strict=True):
            con.execute(
                "update jobs set created_at = %s where id = %s",
                [now - timedelta(minutes=age), job_id],
            )

    with pytest.raises(postgres.JobRefused) as refused:
        postgres.add_break_job("alice", "F01", 1)

    assert 0 < refused.value.retry_after <= 60  # when the oldest one is an hour old
    assert count("jobs") == 6
    postgres.add_break_job("bob", "F01", 1)
    with postgres.connect() as con:
        con.execute(
            "update jobs set created_at = %s where id = %s", [now - timedelta(minutes=61), jobs[0]]
        )
    postgres.add_break_job("alice", "F01", 1)


def test_full_queue_refuses_everyone(monkeypatch: pytest.MonkeyPatch) -> None:
    assert postgres.MAX_UNFINISHED_JOBS == 100
    monkeypatch.setattr(postgres, "MAX_UNFINISHED_JOBS", 2)
    first = postgres.add_break_job("alice", "F01", 1)
    postgres.add_break_job("bob", "F01", 1)

    with pytest.raises(postgres.JobRefused):
        postgres.add_break_job("carol", "F01", 1)

    postgres.finish_job(first.id)
    postgres.add_break_job("carol", "F01", 1)


def test_parallel_requests_add_one_job() -> None:
    """The first connections also create the tables at the same time."""

    def add(_: int) -> bool:
        try:
            postgres.add_break_job("alice", "F01", 1)
        except postgres.JobRefused:
            return False
        return True

    with ThreadPoolExecutor(8) as pool:
        added = list(pool.map(add, range(8)))

    assert (sum(added), count("jobs")) == (1, 1)


def test_latest_incident_skips_demo_incidents() -> None:
    mine = save_open_incident("cli")
    demo = broken("alice")
    with postgres.connect() as con:
        con.execute(
            "update incidents set created_at = created_at + interval '1 day' where id = %s", [demo]
        )

    latest = postgres.latest_incident()

    assert latest
    assert latest["id"] == mine


def test_tables_are_created_once(monkeypatch: pytest.MonkeyPatch) -> None:
    postgres.connect().close()
    monkeypatch.setattr(postgres, "TABLES", "this is not SQL")

    postgres.connect().close()

    monkeypatch.setenv("POSTGRES_URL", os.environ["POSTGRES_URL"] + "&application_name=other")
    with pytest.raises(psycopg.errors.SyntaxError):  # another database has no tables yet
        postgres.connect()


def test_try_lock_does_not_wait() -> None:
    key = f"test-{uuid4()}"

    with postgres.try_lock(key) as mine, postgres.try_lock(key) as theirs:
        assert (mine, theirs) == (True, False)
    with postgres.lock(key), postgres.try_lock(key) as theirs:
        assert theirs is False
    with pytest.raises(RuntimeError, match="body failed"), postgres.try_lock(key):
        raise RuntimeError("body failed")
    with postgres.try_lock(key) as mine:
        assert mine is True


HOLDER = """
import sys
from pipelinedoco.adapters import postgres

with postgres.lock(sys.argv[1]):
    print("locked", flush=True)
    sys.stdin.read()
"""


def test_killed_process_frees_its_lock() -> None:
    key = f"test-{uuid4()}"
    with subprocess.Popen(
        [sys.executable, "-c", HOLDER, key],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as holder:
        try:
            assert holder.stdout
            assert holder.stdout.readline() == "locked\n"
            with postgres.try_lock(key) as mine:
                assert mine is False
        finally:
            holder.kill()
    with postgres.lock(key):  # waits at most the 5 seconds of the private schema
        pass


CALLER = """
import sys, time
from pydantic import BaseModel
from pipelinedoco.adapters.llm import client

class Answer(BaseModel):
    text: str

def answer(*args):
    print("called", flush=True)
    time.sleep(1)  # long enough for the other process to check the budget too
    return client._Reply(text='{"text": "hi"}', tokens=None, cut_off=False)

client.PROVIDERS = {"groq": answer}
print("ready", flush=True)
sys.stdin.readline()
try:
    client.complete("diagnose", "s", "u", Answer, None)
except client.BudgetExceeded:
    print("refused", flush=True)
"""


@pytest.fixture
def one_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """Live mode with a fake provider, and money left for one call."""
    for name, value in {
        "LLM_MODE": "live",
        "LLM_PRIMARY_PROVIDER": "groq",
        "LLM_PRIMARY_MODEL": "fake",
        "LLM_PRIMARY_INPUT_USD_PER_MTOK": "1",
        "LLM_PRIMARY_OUTPUT_USD_PER_MTOK": "10",  # so a call can cost $0.03
        "LLM_FALLBACK_MODEL": "",
        "MAX_COST_PER_INCIDENT_USD": "1",
        "DAILY_LLM_BUDGET_USD": "0.05",
        "LANGFUSE_PUBLIC_KEY": "",
        "LANGFUSE_SECRET_KEY": "",
    }.items():
        monkeypatch.setenv(name, value)


def test_two_processes_cannot_both_pass_the_budget(one_call: None) -> None:
    spend(None, 0.0)  # creates the tables, so that both only wait for the budget
    callers = [
        subprocess.Popen(
            [sys.executable, "-c", CALLER],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        for _ in range(2)
    ]
    try:
        for caller in callers:
            assert caller.stdout
            assert caller.stdout.readline() == "ready\n"
        for caller in callers:
            assert caller.stdin
            caller.stdin.write("go\n")
            caller.stdin.flush()
        said = sorted(caller.communicate(timeout=30)[0] for caller in callers)
    finally:
        for caller in callers:
            caller.kill()

    assert said == ["called\n", "refused\n"]
    assert count("llm_calls") == 2


def test_lock_is_free_after_a_provider_error(
    one_call: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pipelinedoco.adapters.llm import client

    def fail(*args: object) -> None:
        with postgres.try_lock("llm-budget") as mine:
            assert mine is False
        raise client.LlmError("groq: 400")

    monkeypatch.setattr(client, "PROVIDERS", {"groq": fail})

    with pytest.raises(client.LlmError, match="400"):
        client.complete("diagnose", "s", "u", Job, None)

    started = time.monotonic()
    with postgres.lock("llm-budget"):
        assert time.monotonic() - started < 4
