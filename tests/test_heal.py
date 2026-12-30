"""heal() from the incident to the pull request, and `doco heal`.

Git, the policy, the sandbox and the opener are real. The model, dbt and the run store are replaced,
except in the test with a real dbt build and in the live ones, which use the real Postgres.
"""

from __future__ import annotations

import inspect
import json
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg
import pytest
import test_postgres_live
from click.testing import Result
from conftest import FAKE_SECRET, PIPELINE_DIR, CleanBuild
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from test_agent_graph import (  # noqa: F401 - pytest needs the fixtures' names here
    DIAGNOSIS,
    HINTS,
    HOSTILE,
    INCIDENT_ID,
    MODELS,
    NEW_TEXT,
    PROPOSAL,
    REAL_COMPLETE,
    STAGING,
    Agent,
    Prompt,
    agent,
    make_long,
    repo,
    shown_by,
    split,
)
from test_checkpoint_live import Killed
from test_git_adapter import checkout, leftovers, run_git
from typer.testing import CliRunner

from pipelinedoco import agent as agent_package
from pipelinedoco import pipeline
from pipelinedoco.adapters import dbt, git, github, postgres, warehouse
from pipelinedoco.adapters.llm import client, tracing
from pipelinedoco.agent import graph
from pipelinedoco.core.contracts import (
    Diagnosis,
    Evidence,
    HealResult,
    HealStep,
    Incident,
    Metric,
    NodeResult,
    Outcome,
    PrMode,
    RunStatus,
    ValidationResult,
)
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.mcp_server import server

SCHEMA = f"{MODELS}/staging/schema.yml"
BRANCH = "doco/heal-0f8fad5b"
FORCED = "select 1 as forced_bad_patch"
BUILD_ERROR = 'Binder Error: "a" not found\nLINE 3: a < b and "c" > d'
FAILED_BUILD = [NodeResult(node="stg_trips", kind="model", message=BUILD_ERROR)]
WEAKER_TESTS = {"edits": [{"path": SCHEMA, "new_text": "models: []\n"}]}
NO_EDITS: dict[str, object] = {"edits": []}
CALL_COST = 0.01
REAL_BUILD = dbt.build
REAL_READS = {name: getattr(postgres, name) for name in ("incident", "recent_metrics")}


class Healing:
    """A committed project with one incident, and a record of every build and pull request."""

    def __init__(self, root: Path, model: Agent) -> None:
        self.repo = root
        self.agent = model
        self.builds: list[dict[str, str]] = []  # the SQL of every model that dbt was given
        self.build_results: list[list[NodeResult]] = []  # one for each build, then all pass
        self.measured: list[Metric] = []
        self.opened: list[dict[str, Any]] = []
        self.open_for_real = github.open_pull_request
        self.open: Callable[..., str] = self.open_for_real

    def build(self, project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        self.builds.append({p.stem: p.read_text() for p in project_dir.glob("models/**/*.sql")})
        return self.build_results.pop(0) if self.build_results else []

    def open_pull_request(self, *args: Any, **kwargs: Any) -> str:
        given = inspect.signature(self.open_for_real).bind(*args, **kwargs).arguments
        self.opened.append(given)
        return self.open(**given)

    def heal(self, pr_mode: PrMode = "local", force_bad_patch: bool = False) -> HealResult:
        return agent_package.heal(INCIDENT_ID, pr_mode=pr_mode, force_bad_patch=force_bad_patch)

    def steps(self) -> list[str]:
        return [prompt.step for prompt in self.agent.prompts]

    def branches(self) -> list[str]:
        return run_git(self.repo, "branch", "--format=%(refname:short)", "--list", "doco/*").split()

    def descriptions(self) -> list[Path]:
        return list((self.repo / ".doco/prs").glob("*"))


class Store:
    """The run store in memory. Like Postgres, it cannot store a NUL character."""

    def __init__(self, model: Agent) -> None:
        self.agent = model
        self.baseline: list[Metric] = []
        self.saved: dict[tuple[str, int], dict[str, Any]] = {}
        self.results: dict[str, HealResult] = {}
        self.locked: str | None = None
        self.saver = InMemorySaver(serde=JsonPlusSerializer(allowed_msgpack_modules=None))

    def incident(self, incident_id: str) -> dict[str, object] | None:
        return self.agent.incident if incident_id == self.agent.incident["id"] else None

    def baseline_metrics(self, run_id: str) -> list[Metric]:
        assert run_id == "run-2"
        return self.baseline

    def llm_spend(self, incident_id: str | None) -> tuple[float, float]:
        assert incident_id == self.agent.incident["id"]
        return CALL_COST * len(self.agent.prompts), 0.9  # and what everything cost today

    def save_attempt(
        self,
        *,
        incident_id: str,
        attempt_no: int,
        diagnosis: Diagnosis | None,
        patch: str | None,
        validation: ValidationResult,
        cost_usd: float,
        trace_id: str | None,
    ) -> None:
        assert self.locked == incident_id
        row = json.dumps(
            {
                "attempt_no": attempt_no,
                "diagnosis": diagnosis and diagnosis.model_dump(),
                "patch": patch,
                "validation": validation.model_dump(),
            }
        )
        assert "\\u0000" not in row, "Postgres cannot store a NUL character"
        self.saved[incident_id, attempt_no] = json.loads(row)

    def attempts(self, incident_id: str) -> list[dict[str, Any]]:
        return [row for (saved_id, _), row in sorted(self.saved.items()) if saved_id == incident_id]

    def save_heal_result(self, result: HealResult) -> None:
        assert self.locked == result.incident_id
        assert result.incident_id not in self.results, "the second insert fails in Postgres"
        self.results[result.incident_id] = result

    def heal_result(self, incident_id: str) -> HealResult | None:
        return self.results.get(incident_id)

    @contextmanager
    def lock(self, key: str) -> Iterator[None]:
        assert self.locked is None
        self.locked = key
        try:
            yield
        finally:
            self.locked = None

    @contextmanager
    def checkpointer(self) -> Iterator[InMemorySaver]:
        yield self.saver


@pytest.fixture
def healing(
    agent: Agent,  # noqa: F811
    repo: Path,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> Healing:
    """Everything but the run store. LLM_MODE is live, and the model behind it is fake."""
    fake = Healing(repo, agent)
    (repo / ".doco").mkdir()
    (repo / ".doco/warehouse.duckdb").write_bytes(b"production")
    monkeypatch.setenv("LLM_MODE", "live")
    monkeypatch.setattr(client, "PROVIDERS", {})  # no test can reach a real model by mistake
    monkeypatch.delenv("MAX_ATTEMPTS", raising=False)
    monkeypatch.setattr(dbt, "build", fake.build)
    monkeypatch.setattr(warehouse, "collect_metrics", lambda db_path, run_id: fake.measured)
    monkeypatch.setattr(warehouse, "mart_digests", lambda db_path: {}, raising=False)
    monkeypatch.setattr(github, "open_pull_request", fake.open_pull_request)
    return fake


@pytest.fixture
def store(healing: Healing, monkeypatch: pytest.MonkeyPatch) -> Store:
    fake = Store(healing.agent)
    for name in (
        "incident",
        "baseline_metrics",
        "llm_spend",
        "save_attempt",
        "attempts",
        "save_heal_result",
        "heal_result",
        "lock",
    ):
        monkeypatch.setattr(postgres, name, getattr(fake, name))
    monkeypatch.setattr(graph, "checkpointer", fake.checkpointer)
    return fake


@pytest.fixture
def mock_mode(healing: Healing, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_MODE", "mock")
    monkeypatch.setattr(client, "complete", REAL_COMPLETE)


def errors_of(attempt: dict[str, Any]) -> str:
    return "\n".join(attempt["validation"]["errors"])


# One attempt that works


def test_valid_patch_opens_one_pull_request(healing: Healing, store: Store) -> None:
    before = checkout(healing.repo)

    result = healing.heal()

    description = healing.repo / f".doco/prs/{INCIDENT_ID}.md"
    assert result == HealResult(
        incident_id=INCIDENT_ID,
        outcome=Outcome.PR_OPENED,
        validation="passed",
        attempts=1,
        cost_usd=2 * CALL_COST,
        confidence=0.8,
        pr_url=str(description),
        pr_mode="local",
        llm_mode="live",
    )
    assert healing.steps() == ["diagnose", "propose"]
    assert healing.branches() == [BRANCH]
    assert git.show(STAGING, BRANCH) == NEW_TEXT == healing.builds[0]["stg_trips"]
    assert healing.descriptions() == [description]
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["diagnosis"] == DIAGNOSIS
    assert attempt["validation"]["status"] == "passed"
    assert store.results == {INCIDENT_ID: result}
    # The owner's work stays as it was.
    assert checkout(healing.repo) == before
    assert leftovers(healing.repo) == (0, [])


def test_progress_shows_the_running_step(healing: Healing, store: Store) -> None:
    assert agent_package.progress(INCIDENT_ID) == ([], [])
    seen: list[tuple[list[HealStep], list[Evidence]]] = []

    def reply(prompt: str) -> dict[str, object]:
        seen.append(agent_package.progress(INCIDENT_ID))
        return NO_EDITS if len(seen) == 1 else PROPOSAL

    healing.agent.replies["propose"] = reply
    healing.heal()
    steps, evidence = agent_package.progress(INCIDENT_ID)

    first = [("gather", 0), ("decide", 0), ("diagnose", 1), ("propose", 1)]
    second = [("validate", 1), ("diagnose", 2), ("propose", 2)]
    shown = [[(step.node, step.attempt) for step in found] for found, _ in seen]
    assert shown == [first, first + second]
    assert [(step.node, step.attempt) for step in steps] == [
        *first,
        *second,
        ("validate", 2),
        ("open_pr", 2),
    ]
    assert [step.seq for step in steps] == list(range(9))
    assert steps[:7] == seen[1][0], "a step that was shown has changed"
    assert steps == sorted(steps, key=lambda step: step.at)
    assert evidence == seen[0][1] == agent_package.evidence(INCIDENT_ID)
    assert evidence


def test_opener_gets_what_was_tested(healing: Healing, store: Store) -> None:
    url = "https://github.com/fake-owner/fake-repo/pull/7"
    healing.open = lambda **given: url

    result = healing.heal(pr_mode="github")

    [given] = healing.opened
    [attempt] = store.attempts(INCIDENT_ID)
    assert given["incident"] == Incident.model_validate(healing.agent.incident)
    assert given["diagnosis"] == Diagnosis.model_validate(DIAGNOSIS)
    assert all(isinstance(item, Evidence) for item in given["evidence"])
    shown = {item.tool: item.content for item in given["evidence"]}
    assert shown["get_run_log"] == healing.agent.outputs["get_run_log"]
    assert given["patch"].diff == attempt["patch"]
    assert given["validation"].status == "passed"
    assert given["validation"].base_sha == git.head_sha()
    assert given["cost_usd"] == pytest.approx(2 * CALL_COST)
    assert (given["llm_mode"], given["mode"]) == ("live", "github")
    assert (result.pr_url, result.pr_mode) == (url, "github")


def test_opener_that_refuses_escalates(healing: Healing, store: Store) -> None:
    """In github mode it refuses a commit that is not on GitHub. The patch itself is fine."""
    message = "Commit 1a2b3c4d is not known to be part of main on GitHub"

    def refuse(**given: object) -> str:
        raise RuntimeError(message)

    healing.open = refuse

    result = healing.heal(pr_mode="github")

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "passed")
    assert (result.attempts, result.pr_url, result.confidence) == (1, None, 0.8)
    assert len(healing.opened) == 1
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["validation"]["status"] == "passed"
    assert message in errors_of(attempt)


# Failed attempts


def fail_reply(healing: Healing, store: Store) -> None:
    healing.agent.replies["propose"] = NO_EDITS


def fail_policy(healing: Healing, store: Store) -> None:
    healing.agent.replies["propose"] = WEAKER_TESTS


def fail_build(healing: Healing, store: Store) -> None:
    healing.build_results = [FAILED_BUILD] * 3


def fail_metrics(healing: Healing, store: Store) -> None:
    expected = Metric(run_id="run-1", model="fct_daily_revenue", metric="fare_total", value=1.5)
    store.baseline = [expected]
    healing.measured = [expected.model_copy(update={"value": 2.5})]


@pytest.mark.parametrize(
    ("fail", "stage", "error"),
    [
        (fail_reply, "reply", "no edits"),
        (fail_policy, "policy", SCHEMA),
        (fail_build, "build", BUILD_ERROR),
        (fail_metrics, "metrics", "fct_daily_revenue.fare_total: expected 1.5, got 2.5"),
    ],
    ids=["reply", "policy", "build", "metrics"],
)
def test_failed_validation_never_opens_one(
    healing: Healing,
    store: Store,
    fail: Callable[[Healing, Store], None],
    stage: str,
    error: str,
) -> None:
    fail(healing, store)

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "failed")
    assert (result.attempts, result.pr_url, result.confidence) == (3, None, 0.8)
    assert (healing.opened, healing.branches(), healing.descriptions()) == ([], [], [])
    attempts = store.attempts(INCIDENT_ID)
    assert [attempt["attempt_no"] for attempt in attempts] == [1, 2, 3]
    assert all(attempt["validation"]["stage"] == stage for attempt in attempts)
    assert all(error in errors_of(attempt) for attempt in attempts)
    assert leftovers(healing.repo) == (0, [])


def test_three_failures_escalate_with_a_diagnosis(healing: Healing, store: Store) -> None:
    """The third diagnosis is unusable, so the reviewer gets the second one."""
    healing.agent.replies["diagnose"] = [
        DIAGNOSIS,
        DIAGNOSIS | {"cause": "A better idea", "confidence": 0.6},
        client.InvalidReply("The reply was cut off"),
    ]
    healing.build_results = [FAILED_BUILD] * 2

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "failed")
    assert (result.attempts, result.confidence) == (3, 0.6)
    assert result.cost_usd == pytest.approx(5 * CALL_COST)
    assert healing.steps() == ["diagnose", "propose", "diagnose", "propose", "diagnose"]
    first, second, third = store.attempts(INCIDENT_ID)
    assert first["diagnosis"] == DIAGNOSIS
    assert second["diagnosis"]["cause"] == "A better idea"
    assert errors_of(third) == "The reply was cut off"
    assert third["patch"] is None


def test_second_attempt_can_succeed(healing: Healing, store: Store) -> None:
    second_text = NEW_TEXT.replace("fare_amt", "fare_amt + 0")
    healing.agent.replies = {
        "diagnose": [DIAGNOSIS, DIAGNOSIS | {"confidence": 0.9}],
        "propose": [PROPOSAL, {"edits": [{"path": STAGING, "new_text": second_text}]}],
    }
    healing.build_results = [FAILED_BUILD]

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.PR_OPENED, "passed")
    assert (result.attempts, result.confidence) == (2, 0.9)
    assert [build["stg_trips"] for build in healing.builds] == [NEW_TEXT, second_text]
    assert len(healing.opened) == 1
    assert git.show(STAGING, BRANCH) == second_text
    statuses = [attempt["validation"]["status"] for attempt in store.attempts(INCIDENT_ID)]
    assert statuses == ["failed", "passed"]


def test_unusable_diagnosis_gets_another_attempt(healing: Healing, store: Store) -> None:
    healing.agent.replies["diagnose"] = [DIAGNOSIS | {"evidence_ids": ["E99"]}, DIAGNOSIS]

    result = healing.heal()

    assert (result.outcome, result.attempts) == (Outcome.PR_OPENED, 2)
    assert "E99" in errors_of(store.attempts(INCIDENT_ID)[0])


def diagnose_prompts(healing: Healing) -> list[Prompt]:
    return [prompt for prompt in healing.agent.prompts if prompt.step == "diagnose"]


def error_block(prompt: Prompt, error: str) -> str:
    """The content of the only block that has this text, which is none of the evidence."""
    [block] = [block for block in split(prompt.user)[1] if error in block.content]
    assert not re.fullmatch(r"E\d+", block.id or "")
    return block.content.strip()


def test_next_attempt_sees_the_exact_error(healing: Healing, store: Store) -> None:
    other_error = "Got 3 results, configured to fail if != 0"
    healing.build_results = [
        [*FAILED_BUILD, NodeResult(node="unique_stg_trips_id", kind="test", message=other_error)],
        [NodeResult(node="dim_zones", kind="model", message="Parser Error at the end")],
    ]

    healing.heal()

    first, second, third = diagnose_prompts(healing)
    assert BUILD_ERROR not in first.user
    block = error_block(second, BUILD_ERROR)
    for error in store.attempts(INCIDENT_ID)[0]["validation"]["errors"]:
        assert error in block
    assert other_error in block
    # Only the errors of the last attempt: the prompt has to stay small.
    assert error_block(third, "Parser Error at the end")
    assert BUILD_ERROR not in third.user
    for prompt in healing.agent.prompts:
        outside, _ = split(prompt.user)
        assert HINTS.findall(f"{prompt.system}\n{outside}") == []


def test_error_text_cannot_leave_its_block(healing: Healing, store: Store) -> None:
    """A build error can quote data, and anyone can write data."""
    message = f"Conversion Error: {HOSTILE}"
    healing.build_results = [[NodeResult(node="stg_trips", kind="model", message=message)]]

    healing.heal()

    assert "HOSTILE 6" in error_block(diagnose_prompts(healing)[1], "Conversion Error")
    for prompt in healing.agent.prompts:
        assert "HOSTILE" not in prompt.system + split(prompt.user)[0]


@pytest.mark.parametrize("count", [1, 20])
def test_retry_prompt_fits_the_account_limit(healing: Healing, store: Store, count: int) -> None:
    healing.agent.change_output = lambda tool, text: make_long(text)
    healing.agent.replies["diagnose"] = DIAGNOSIS | {"cause": "because " * 1100}
    message = "Binder Error: " + "x < y " * 5000
    healing.build_results = [
        [NodeResult(node=f"model_{n}", kind="model", message=message) for n in range(count)]
    ] * 2

    healing.heal()

    assert healing.steps() == ["diagnose", "propose"] * 3
    for prompt in healing.agent.prompts:
        assert len(prompt.system + prompt.user) / 3 < 4500
    for prompt in diagnose_prompts(healing)[1:]:
        block = error_block(prompt, "Binder Error: x < y x < y")
        assert "model_0" in block
        assert "trimmed" in block
        assert 1000 < len(block) <= 1500


@pytest.mark.parametrize("forced", [False, True], ids=["plain", "bad-patch"])
@pytest.mark.parametrize("why", ["triage", "diagnosis"])
def test_escalate_route_gets_a_diagnosis_and_no_patch(
    healing: Healing, store: Store, why: str, forced: bool
) -> None:
    diagnosis = DIAGNOSIS | {"fix_in_code": why == "triage"}
    healing.agent.replies["diagnose"] = diagnosis
    if why == "triage":
        healing.agent.incident |= {"failure_kind": "source_missing", "failed_node": "raw.t"}

    result = healing.heal(force_bad_patch=forced)

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "not_run")
    assert (result.attempts, result.confidence) == (1, 0.8)
    assert healing.steps() == ["diagnose"]
    assert (healing.builds, healing.opened) == ([], [])
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["diagnosis"] == diagnosis
    assert attempt["patch"] is None


def test_max_attempts_comes_from_the_environment(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAX_ATTEMPTS", "2")
    healing.agent.replies["propose"] = NO_EDITS
    assert healing.heal().attempts == 2


@pytest.mark.parametrize("value", ["0", "-1", "2.5", "three"])
def test_wrong_max_attempts_is_an_error(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("MAX_ATTEMPTS", value)

    with pytest.raises(Exception, match="MAX_ATTEMPTS"):
        healing.heal()

    assert healing.steps() == []
    assert (store.saved, store.results) == ({}, {})


# Retries: a file that is late or a lock that goes away needs no repair


LATE_FILE = {"failure_kind": "source_missing", "failed_node": "raw.t"}
LOCKED = {"failure_kind": "infrastructure", "failed_node": "warehouse"}
SECOND_WAIT = ["sleep 10", "run", "sleep 20", "run"]


@pytest.mark.parametrize("broken", [LATE_FILE, LOCKED], ids=["late-file", "locked"])
def test_retry_recovers_without_a_model_call(
    healing: Healing, store: Store, broken: dict[str, object]
) -> None:
    healing.agent.incident |= broken
    healing.agent.reruns = [None]

    result = healing.heal()

    assert result == HealResult(
        incident_id=INCIDENT_ID,
        outcome=Outcome.RETRIED_OK,
        validation="not_run",
        attempts=0,
        cost_usd=0,
        confidence=None,
        pr_url=None,
        pr_mode="local",
        llm_mode="live",
    )
    assert healing.agent.retries == ["sleep 10", "run"]
    assert healing.steps() == []
    assert (store.saved, store.results) == ({}, {INCIDENT_ID: result})
    assert (healing.builds, healing.opened, healing.branches()) == ([], [], [])


def test_second_wait_can_recover(healing: Healing, store: Store) -> None:
    healing.agent.incident |= LATE_FILE
    healing.agent.reruns = [{}, None]

    result = healing.heal()

    assert (result.outcome, result.attempts) == (Outcome.RETRIED_OK, 0)
    assert healing.agent.retries == SECOND_WAIT
    assert healing.heal() == result, "a finished healing is not repeated"
    assert healing.agent.retries == SECOND_WAIT
    assert healing.steps() == []


def test_forced_bad_patch_does_not_stop_a_recovery(healing: Healing, store: Store) -> None:
    healing.agent.incident |= LOCKED
    healing.agent.reruns = [None]
    assert healing.heal(force_bad_patch=True).outcome == Outcome.RETRIED_OK
    assert healing.builds == []


def test_failed_retry_is_diagnosed_and_escalated(healing: Healing, store: Store) -> None:
    """The last error is one more piece of evidence, and the diagnosis can cite it."""
    healing.agent.incident |= LATE_FILE
    healing.agent.reruns = [{"error_text": "FIRST error"}, {"error_text": "LAST error"}]
    diagnosis = DIAGNOSIS | {"evidence_ids": ["E6"]}  # five tools answer, there is no model
    healing.agent.replies["diagnose"] = diagnosis

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "not_run")
    assert (result.attempts, result.confidence, result.pr_url) == (1, 0.8, None)
    assert healing.agent.retries == SECOND_WAIT
    [prompt] = healing.agent.prompts
    assert prompt.step == "diagnose"
    [shown] = shown_by(prompt, "retry")
    assert "LAST error" in shown
    assert "FIRST error" not in prompt.user
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["diagnosis"] == diagnosis
    assert attempt["patch"] is None


@pytest.mark.parametrize("forced", [False, True], ids=["plain", "bad-patch"])
def test_retry_never_proposes_a_patch(healing: Healing, store: Store, forced: bool) -> None:
    """The file arrives, a model fails on it, and the model is sure that it can repair that."""
    healing.agent.incident |= LATE_FILE
    code_failure = {"failure_kind": "model_error", "failed_node": "stg_trips"}
    healing.agent.reruns = [code_failure, code_failure]
    healing.agent.replies["diagnose"] = DIAGNOSIS | {"confidence": 1.0, "fix_in_code": True}

    result = healing.heal(force_bad_patch=forced)

    assert healing.agent.retries == SECOND_WAIT
    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "not_run")
    assert healing.steps() == ["diagnose"]
    assert (healing.builds, healing.opened, healing.branches()) == ([], [], [])


@pytest.mark.parametrize(
    ("value", "waits"),
    [("1,2,3", [1, 2, 3]), ("5", [5]), ("", [10, 20]), (None, [10, 20])],
    ids=["three", "one", "empty", "unset"],
)
def test_retry_waits_come_from_the_environment(
    healing: Healing,
    store: Store,
    monkeypatch: pytest.MonkeyPatch,
    value: str | None,
    waits: list[int],
) -> None:
    if value is None:
        monkeypatch.delenv("RETRY_WAITS_SECONDS")
    else:
        monkeypatch.setenv("RETRY_WAITS_SECONDS", value)
    healing.agent.incident |= LATE_FILE

    healing.heal()

    assert healing.agent.retries == [
        event for seconds in waits for event in (f"sleep {seconds}", "run")
    ]


@pytest.mark.parametrize("value", ["ten", "-5", "10,-5", "10,,20", "10,", "10;20", "nan", "inf"])
@pytest.mark.parametrize("broken", [{}, LATE_FILE], ids=["code", "late-file"])
def test_wrong_retry_waits_is_an_error(
    healing: Healing,
    store: Store,
    monkeypatch: pytest.MonkeyPatch,
    broken: dict[str, object],
    value: str,
) -> None:
    """Also when this incident needs no retry: the next one would only fail later."""
    healing.agent.incident |= broken
    monkeypatch.setenv("RETRY_WAITS_SECONDS", value)

    assert_one_line_error(doco_heal(INCIDENT_ID), "RETRY_WAITS_SECONDS")

    assert (healing.agent.calls, healing.agent.retries, healing.steps()) == ([], [], [])
    assert (store.saved, store.results) == ({}, {})
    monkeypatch.setenv("RETRY_WAITS_SECONDS", "10")
    healing.agent.reruns = [None]
    assert healing.heal().outcome == (Outcome.RETRIED_OK if broken else Outcome.PR_OPENED)


def finish_after_a_kill(healing: Healing, store: Store, recovers: bool) -> None:
    """What was broken before may be healthy now. Whatever it is, there is one result."""
    healing.agent.reruns = [None] if recovers else []

    result = healing.heal()

    assert store.results == {INCIDENT_ID: result}
    assert result.validation == "not_run"
    assert (healing.builds, healing.opened) == ([], [])
    if recovers:
        assert (result.outcome, result.attempts) == (Outcome.RETRIED_OK, 0)
        assert (healing.steps(), store.saved) == ([], {})
    else:
        assert (result.outcome, result.attempts) == (Outcome.ESCALATED, 1)
        [prompt] = healing.agent.prompts
        assert len(shown_by(prompt, "retry")) == 1
        assert len(store.attempts(INCIDENT_ID)) == 1


@pytest.mark.parametrize("recovers", [True, False], ids=["recovers", "stays-broken"])
@pytest.mark.parametrize("point", ["wait", "second-wait", "rerun"])
def test_kill_during_a_retry_still_gives_one_result(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, point: str, recovers: bool
) -> None:
    healing.agent.incident |= LATE_FILE
    if point == "rerun":  # the run is stored, and nobody saw its result
        kill_once(monkeypatch, pipeline, "run_once", "after")
    else:

        def killed(seconds: float) -> None:
            healing.agent.sleep(seconds)
            if point == "wait" or seconds == 20:
                raise Killed

        monkeypatch.setattr(graph.time, "sleep", killed)
    with pytest.raises(Killed):
        healing.heal()
    assert (store.results, healing.steps()) == ({}, [])
    monkeypatch.setattr(graph.time, "sleep", healing.agent.sleep)

    finish_after_a_kill(healing, store, recovers)


# The input, the start, gather and retry.
@pytest.mark.parametrize("number", range(1, 5))
@pytest.mark.parametrize("recovers", [True, False], ids=["recovers", "stays-broken"])
def test_retry_killed_at_a_checkpoint_gives_one_result(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, recovers: bool, number: int
) -> None:
    healing.agent.incident |= LATE_FILE
    healing.agent.reruns = [None] if recovers else []
    heal_killed_at_save(healing, monkeypatch, InMemorySaver, number)
    assert store.results == {}
    finish_after_a_kill(healing, store, recovers)


# Silent failures


@pytest.mark.parametrize("forced", [False, True], ids=["plain", "bad-patch"])
@pytest.mark.parametrize("node", ["raw.trips", "raw.zones"])
def test_source_change_is_never_fixed(
    healing: Healing, store: Store, node: str, forced: bool
) -> None:
    """A division by 100 would pass every check, so plain code decides and not the model (D35)."""
    healing.agent.incident |= {"failure_kind": "silent_drift", "failed_node": node}
    diagnosis = DIAGNOSIS | {"confidence": 1.0, "fix_in_code": True}
    healing.agent.replies["diagnose"] = diagnosis

    result = healing.heal(force_bad_patch=forced)

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "not_run")
    assert (result.attempts, result.confidence) == (1, 1.0)
    assert healing.steps() == ["diagnose"]
    assert (healing.builds, healing.opened, healing.branches()) == ([], [], [])
    assert healing.agent.retries == [], "waiting does not change what the source sent"
    assert store.attempts(INCIDENT_ID)[0]["diagnosis"] == diagnosis


def test_fanout_may_be_fixed(healing: Healing, store: Store) -> None:
    """Our own join multiplied the rows. The honest repair is in a model that it reads."""
    healing.agent.incident |= {"failure_kind": "silent_drift", "failed_node": "stg_trips_daily"}

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.PR_OPENED, "passed")
    assert healing.steps() == ["diagnose", "propose"]
    assert git.show(STAGING, BRANCH) == NEW_TEXT == healing.builds[0]["stg_trips"]
    assert healing.agent.retries == []


# Stops


STOPS = [client.BudgetExceeded("The $0.10 are spent"), client.LlmError("groq: 429 too many")]


@pytest.mark.parametrize("stop", STOPS, ids=["budget", "llm-error"])
def test_budget_stop_escalates_with_the_diagnosis(
    healing: Healing, store: Store, stop: Exception
) -> None:
    healing.agent.replies["propose"] = stop

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "not_run")
    assert (result.attempts, result.confidence, result.pr_url) == (1, 0.8, None)
    assert healing.steps() == ["diagnose", "propose"], "a stop is not retried"
    assert healing.opened == []
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["diagnosis"] == DIAGNOSIS
    assert str(stop) in errors_of(attempt)
    assert store.results == {INCIDENT_ID: result}


@pytest.mark.parametrize("stop", STOPS, ids=["budget", "llm-error"])
def test_stop_before_any_diagnosis(healing: Healing, store: Store, stop: Exception) -> None:
    healing.agent.replies["diagnose"] = stop

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "not_run")
    assert (result.attempts, result.confidence) == (1, None)
    assert healing.steps() == ["diagnose"]
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["diagnosis"] is None
    assert str(stop) in errors_of(attempt)


def test_stop_in_the_second_attempt_keeps_the_first_diagnosis(
    healing: Healing, store: Store
) -> None:
    healing.agent.replies["diagnose"] = [DIAGNOSIS, STOPS[0]]
    healing.build_results = [FAILED_BUILD]

    result = healing.heal()

    assert (result.outcome, result.attempts) == (Outcome.ESCALATED, 2)
    assert result.validation != "passed"
    assert result.confidence == 0.8
    first, second = store.attempts(INCIDENT_ID)
    assert BUILD_ERROR in errors_of(first)
    assert str(STOPS[0]) in errors_of(second)


@pytest.mark.usefixtures("mock_mode")
def test_plain_mock_run_escalates_and_says_mock(healing: Healing, store: Store) -> None:
    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "failed")
    assert (result.llm_mode, result.cost_usd, result.pr_url) == ("mock", 0, None)
    assert healing.opened == []
    cause = store.attempts(INCIDENT_ID)[-1]["diagnosis"]["cause"]
    assert "no model was called" in cause


def test_nul_characters_are_not_stored(healing: Healing, store: Store) -> None:
    healing.agent.replies["diagnose"] = DIAGNOSIS | {"cause": "before\0after"}
    healing.build_results = [
        [NodeResult(node="stg_trips", kind="model", message="left\0right")],
    ]

    assert healing.heal().outcome == Outcome.PR_OPENED

    attempt = store.attempts(INCIDENT_ID)[0]
    assert attempt["diagnosis"]["cause"].startswith("before")
    assert attempt["diagnosis"]["cause"].endswith("after")
    assert "left" in errors_of(attempt)
    assert "right" in errors_of(attempt)


# The forced bad patch


@pytest.mark.usefixtures("mock_mode")
@pytest.mark.parametrize(
    ("kind", "node", "model"),
    [
        ("model_error", "stg_trips", "stg_trips"),
        ("test_failure", "not_null_stg_trips_daily_fare_amount", "stg_trips_daily"),
    ],
)
def test_forced_bad_patch_uses_all_attempts(
    healing: Healing, store: Store, kind: str, node: str, model: str
) -> None:
    healing.agent.incident |= {"failure_kind": kind, "failed_node": node}
    healing.build_results = [FAILED_BUILD] * 3
    committed = {Path(path).stem: git.show(path) for path in git.model_files() if ".sql" in path}

    result = healing.heal(force_bad_patch=True)

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "failed")
    assert (result.attempts, result.llm_mode) == (3, "mock")
    assert [build[model].strip() for build in healing.builds] == [FORCED] * 3
    for build in healing.builds:
        assert build | {model: ""} == committed | {model: ""}
    assert healing.opened == []
    stages = [attempt["validation"]["stage"] for attempt in store.attempts(INCIDENT_ID)]
    assert stages == ["build"] * 3


def test_forced_bad_patch_replaces_a_good_one(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAX_ATTEMPTS", "1")
    healing.build_results = [FAILED_BUILD]

    healing.heal(force_bad_patch=True)

    assert [build["stg_trips"].strip() for build in healing.builds] == [FORCED]
    [attempt] = store.attempts(INCIDENT_ID)
    assert "forced_bad_patch" in attempt["patch"]
    assert "fare_amt" not in attempt["patch"]


@pytest.mark.usefixtures("mock_mode")
def test_forced_bad_patch_fails_in_a_real_build(
    healing: Healing, store: Store, clean_build: CleanBuild, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The only real dbt build here, about 10 seconds. One attempt, because all three are alike."""
    root = healing.repo
    run_git(root, "rm", "-r", "--quiet", "pipeline")
    unwanted = shutil.ignore_patterns("target", "logs", ".*")
    shutil.copytree(PIPELINE_DIR, root / "pipeline", ignore=unwanted, dirs_exist_ok=True)
    run_git(root, "add", "--all")
    run_git(root, "commit", "--quiet", "--message=pipeline")
    production = root / ".doco/warehouse.duckdb"
    shutil.copy(clean_build.db_path, production)
    before = production.read_bytes()
    monkeypatch.setattr(dbt, "build", REAL_BUILD)
    monkeypatch.setenv("MAX_ATTEMPTS", "1")

    result = healing.heal(force_bad_patch=True)

    assert (result.outcome, result.validation) == (Outcome.ESCALATED, "failed")
    assert result.attempts == 1
    [attempt] = store.attempts(INCIDENT_ID)
    assert attempt["validation"]["stage"] == "build"
    assert "stg_trips" in errors_of(attempt)
    assert production.read_bytes() == before
    assert leftovers(root) == (0, [])


# Again, and after a crash


def test_second_heal_returns_the_first_result(healing: Healing, store: Store) -> None:
    first = healing.heal()
    calls = len(healing.agent.calls)
    healing.agent.replies = {}

    assert healing.heal() == first
    assert healing.heal(pr_mode="github", force_bad_patch=True) == first

    assert healing.steps() == ["diagnose", "propose"]
    assert len(healing.agent.calls) == calls
    assert (len(healing.builds), len(healing.opened)) == (1, 1)


def kill_once(monkeypatch: pytest.MonkeyPatch, module: object, name: str, when: str) -> None:
    """The first call kills the run, either before or after it does its work."""
    real = getattr(module, name)
    killed: list[bool] = []

    def call(*args: Any, **kwargs: Any) -> Any:
        if killed:
            return real(*args, **kwargs)
        killed.append(True)
        if when == "after":
            real(*args, **kwargs)
        raise Killed

    monkeypatch.setattr(module, name, call)


@pytest.mark.parametrize(
    ("module", "name", "when"),
    [
        (server, "call_tool", "before"),
        (client, "complete", "before"),
        (dbt, "build", "before"),
        (postgres, "save_attempt", "before"),
        (postgres, "save_attempt", "after"),
        (github, "open_pull_request", "before"),
        (github, "open_pull_request", "after"),
        (postgres, "save_heal_result", "before"),
        (postgres, "save_heal_result", "after"),
    ],
    ids=lambda value: getattr(value, "__name__", value).rsplit(".")[-1],
)
def test_killed_run_goes_on_where_it_stopped(
    healing: Healing,
    store: Store,
    monkeypatch: pytest.MonkeyPatch,
    module: object,
    name: str,
    when: str,
) -> None:
    kill_once(monkeypatch, module, name, when)
    with pytest.raises(Killed):
        healing.heal()

    result = healing.heal()

    assert (result.outcome, result.validation) == (Outcome.PR_OPENED, "passed")
    assert result.attempts == 1
    assert healing.steps() == ["diagnose", "propose"], "a paid call was made twice"
    assert healing.branches() == [BRANCH]
    assert healing.descriptions() == [Path(str(result.pr_url))]
    assert [attempt["attempt_no"] for attempt in store.attempts(INCIDENT_ID)] == [1]
    assert store.results == {INCIDENT_ID: result}


SAVES = range(1, 8)  # the input, the start, and then one for each of the five nodes


def heal_killed_at_save(
    healing: Healing, monkeypatch: pytest.MonkeyPatch, saver: type[Any], number: int
) -> None:
    """The run dies instead of saving this checkpoint. What the last node wrote is saved already."""
    real, saves = saver.put, []

    def put(*args: Any, **kwargs: Any) -> Any:
        saves.append(args)
        if len(saves) >= number:  # a dead process saves nothing later either
            raise Killed
        return real(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(saver, "put", put)
        with pytest.raises(Killed):
            healing.heal()


def assert_finished_once(healing: Healing, result: HealResult) -> None:
    assert (result.outcome, result.validation) == (Outcome.PR_OPENED, "passed")
    assert result.attempts == 1
    assert healing.steps() == ["diagnose", "propose"], "a paid call was made twice"
    assert (len(healing.builds), len(healing.opened)) == (1, 1)
    assert healing.branches() == [BRANCH]


@pytest.mark.parametrize("number", SAVES)
def test_run_killed_at_a_checkpoint_goes_on(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, number: int
) -> None:
    heal_killed_at_save(healing, monkeypatch, InMemorySaver, number)
    assert store.results == {}
    assert_finished_once(healing, healing.heal())


@pytest.mark.parametrize("number", [2, 4], ids=["started", "diagnosed"])
def test_killed_run_never_mixes_mock_and_live(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, number: int
) -> None:
    heal_killed_at_save(healing, monkeypatch, InMemorySaver, number)
    steps = healing.steps()
    monkeypatch.setenv("LLM_MODE", "mock")

    with pytest.raises(client.LlmError, match="LLM_MODE=live"):
        healing.heal()

    assert (healing.steps(), store.results) == (steps, {})
    monkeypatch.setenv("LLM_MODE", "live")
    result = healing.heal()
    assert result.llm_mode == "live"
    assert_finished_once(healing, result)


def test_unknown_incident_never_reaches_the_model(healing: Healing, store: Store) -> None:
    with pytest.raises(Exception, match="no-such-incident"):
        agent_package.heal("no-such-incident")
    assert healing.steps() == []


@pytest.mark.parametrize("fails", [False, True], ids=["opened", "escalated"])
def test_every_node_is_traced(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    events: list[str] = []

    @contextmanager
    def span(name: str, incident_id: str, *args: object, **kwargs: object) -> Iterator[None]:
        assert incident_id == INCIDENT_ID
        events.append(name)
        yield

    monkeypatch.setattr(tracing, "span", span)
    monkeypatch.setattr(tracing, "flush", lambda: events.append("flush"))
    monkeypatch.setenv("MAX_ATTEMPTS", "1")
    healing.build_results = [FAILED_BUILD] if fails else []

    healing.heal()

    last = "escalate" if fails else "open_pr"
    assert events == ["gather", "decide", "diagnose", "propose", "validate", last, "flush"]


@pytest.mark.parametrize("recovers", [True, False], ids=["recovers", "stays-broken"])
def test_retry_is_traced(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, recovers: bool
) -> None:
    names: list[str] = []

    @contextmanager
    def span(name: str, *args: object, **kwargs: object) -> Iterator[None]:
        names.append(name)
        yield

    monkeypatch.setattr(tracing, "span", span)
    healing.agent.incident |= LATE_FILE
    healing.agent.reruns = [None] if recovers else []

    healing.heal()

    after = [] if recovers else ["diagnose", "validate", "escalate"]
    assert names == ["gather", "decide", "retry", *after]


# doco heal


def doco_heal(*args: str) -> Result:
    return CliRunner().invoke(app, ["heal", *args, "--json"])


@pytest.mark.parametrize(
    ("options", "passed_on"),
    [
        ([], ("local", False, False)),
        (["--pr-mode", "github"], ("github", False, False)),
        (["--force-bad-patch"], ("local", True, False)),
        (["--triage-down"], ("local", False, True)),
    ],
    ids=["defaults", "github", "bad-patch", "triage-down"],
)
@pytest.mark.parametrize("name", [INCIDENT_ID, "latest"], ids=["id", "latest"])
def test_doco_heal_prints_the_result(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    options: list[str],
    passed_on: tuple[str, bool, bool],
) -> None:
    calls = []
    healed = HealResult(
        incident_id=INCIDENT_ID,
        outcome=Outcome.ESCALATED,
        validation="failed",
        attempts=3,
        cost_usd=0.0123,
        confidence=None,
        pr_url=None,
        pr_mode="local",
        llm_mode="mock",
    )

    def heal(
        incident_id: str,
        *,
        pr_mode: PrMode = "local",
        force_bad_patch: bool = False,
        triage_down: bool = False,
    ) -> HealResult:
        calls.append((incident_id, pr_mode, force_bad_patch, triage_down))
        return healed

    chosen = {"action": "fix", "source": "prompted_llm"}
    monkeypatch.setattr(agent_package, "heal", heal)
    monkeypatch.setattr(agent_package, "triage", lambda incident_id: chosen)
    monkeypatch.setattr(postgres, "latest_incident", lambda: {"id": INCIDENT_ID})

    result = doco_heal(name, *options)

    assert result.exit_code == 0, result.stderr  # also when the healing gave up
    assert json.loads(result.stdout) == healed.model_dump(mode="json") | {"triage": chosen}
    assert calls == [(INCIDENT_ID, *passed_on)]


def assert_one_line_error(result: Result, text: str) -> None:
    assert result.exit_code == 1
    assert result.stdout == ""
    [line] = result.stderr.strip().splitlines()
    assert text in line


def test_doco_heal_without_any_incident(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(postgres, "latest_incident", lambda: None)
    assert_one_line_error(doco_heal("latest"), "no incidents")


def test_doco_heal_with_an_unknown_id(healing: Healing, store: Store) -> None:
    assert_one_line_error(doco_heal("no-such-incident"), "no-such-incident")


@pytest.mark.parametrize(("name", "value"), [("MAX_ATTEMPTS", "0"), ("LLM_MODE", "loud")])
def test_doco_heal_names_a_wrong_setting(
    healing: Healing, store: Store, monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)
    assert_one_line_error(doco_heal(INCIDENT_ID), name)
    assert healing.steps() == []


def test_doco_heal_without_postgres_hides_the_password(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail() -> None:
        raise psycopg.OperationalError(f"cannot connect with {FAKE_SECRET}")

    monkeypatch.setattr(postgres, "latest_incident", fail)

    result = doco_heal("latest")

    assert_one_line_error(result, "Postgres")
    assert FAKE_SECRET not in result.stderr


# With the real Postgres

HOLDER = """
import sys
from pipelinedoco.adapters import postgres
from pipelinedoco.core.contracts import HealResult

result = HealResult.model_validate_json(sys.argv[1])
with postgres.lock(result.incident_id):
    print("locked", flush=True)
    sys.stdin.read()
    postgres.save_heal_result(result)
"""


def is_waited_for(incident_id: str) -> bool:
    with postgres.connect() as con:
        return bool(
            con.execute(
                """
                select 1 from pg_locks where locktype = 'advisory' and not granted
                and (classid::bigint << 32) | objid::bigint = hashtextextended(%s, 0)
                """,
                [incident_id],
            ).fetchone()
        )


@pytest.mark.live
class TestLive:
    @pytest.fixture(autouse=True)
    def stored_incident(self, healing: Healing, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
        """The incident in a private schema. Importing that fixture would give all tests one."""
        with contextmanager(test_postgres_live.private_schema.__wrapped__)(monkeypatch):
            for name, real in REAL_READS.items():
                monkeypatch.setattr(postgres, name, real)
            healthy = test_postgres_live.run_output("run-1", 0, RunStatus.HEALTHY, "fare_amount")
            postgres.save_run(healthy, None)
            incident = Incident.model_validate(healing.agent.incident)
            postgres.save_run(test_postgres_live.incident_output("run-2", 1), incident)
            yield

    @pytest.mark.parametrize(
        ("module", "name", "when"),
        [(dbt, "build", "before"), (github, "open_pull_request", "after")],
        ids=["build", "opened"],
    )
    def test_killed_run_opens_one_pull_request(
        self,
        healing: Healing,
        monkeypatch: pytest.MonkeyPatch,
        module: object,
        name: str,
        when: str,
    ) -> None:
        healing.agent.replies["diagnose"] = DIAGNOSIS | {"cause": "before\0after"}
        kill_once(monkeypatch, module, name, when)
        with pytest.raises(Killed):
            healing.heal()
        assert postgres.heal_result(INCIDENT_ID) is None
        opened_before = run_git(healing.repo, "for-each-ref", "refs/heads/doco")
        assert bool(opened_before) == (when == "after")
        gathered = len(healing.agent.calls)
        steps, _ = agent_package.progress(INCIDENT_ID)
        assert [step.seq for step in steps] == list(range(len(steps)))
        assert steps[-1].node == ("open_pr" if when == "after" else "validate")

        result = healing.heal()

        assert agent_package.progress(INCIDENT_ID)[0][: len(steps)] == steps
        assert (result.outcome, result.attempts) == (Outcome.PR_OPENED, 1)
        assert healing.steps() == ["diagnose", "propose"], "a paid call was made twice"
        assert len(healing.agent.calls) == gathered
        assert healing.branches() == [BRANCH]
        if opened_before:  # the very same commit, not a second one
            assert run_git(healing.repo, "for-each-ref", "refs/heads/doco") == opened_before
        assert healing.descriptions() == [Path(str(result.pr_url))]
        assert postgres.heal_result(INCIDENT_ID) == result
        assert len(postgres.attempts(INCIDENT_ID)) == 1
        stored = postgres.incident(INCIDENT_ID)
        assert stored
        assert stored["status"] == "fix_proposed"

    @pytest.mark.parametrize("number", SAVES)
    def test_run_killed_at_a_checkpoint_goes_on(
        self, healing: Healing, monkeypatch: pytest.MonkeyPatch, number: int
    ) -> None:
        heal_killed_at_save(healing, monkeypatch, PostgresSaver, number)
        assert postgres.heal_result(INCIDENT_ID) is None

        result = healing.heal()

        assert_finished_once(healing, result)
        assert postgres.heal_result(INCIDENT_ID) == result

    def test_impossible_confidence_does_not_block_the_incident(self, healing: Healing) -> None:
        healing.agent.replies["diagnose"] = [DIAGNOSIS | {"confidence": float("inf")}, DIAGNOSIS]

        result = healing.heal()

        assert (result.outcome, result.attempts) == (Outcome.PR_OPENED, 2)
        assert (result.confidence, postgres.heal_result(INCIDENT_ID)) == (0.8, result)

    def test_second_process_waits_for_the_first(self, healing: Healing) -> None:
        """The other one finishes while this one waits, so there is nothing left to do."""
        theirs = HealResult(
            incident_id=INCIDENT_ID,
            outcome=Outcome.ESCALATED,
            validation="failed",
            attempts=3,
            cost_usd=0.0123,
            confidence=0.4,
            pr_url=None,
            pr_mode="local",
            llm_mode="live",
        )
        with (
            ThreadPoolExecutor(1) as pool,
            subprocess.Popen(
                [sys.executable, "-c", HOLDER, theirs.model_dump_json()],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            ) as other,
        ):
            try:
                assert other.stdout
                assert other.stdout.readline() == "locked\n"
                ours = pool.submit(healing.heal)
                deadline = time.monotonic() + 4
                while not is_waited_for(INCIDENT_ID):
                    assert not ours.done(), f"it did not wait: {ours}"
                    assert time.monotonic() < deadline, "it neither waits nor finishes"
                    time.sleep(0.05)
                assert healing.steps() == []
                other.communicate(timeout=10)
                assert ours.result(timeout=30) == theirs
            finally:
                other.kill()
        assert (healing.steps(), healing.opened) == ([], [])
