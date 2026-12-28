"""A healing run that is killed and resumed, with its checkpoints in the real Postgres."""

from __future__ import annotations

from typing import Any

import pytest
from test_agent_graph import (  # noqa: F401 - pytest needs the fixtures' names here
    DIAGNOSIS,
    INCIDENT_ID,
    START,
    Agent,
    agent,
    repo,
)
from test_postgres_live import private_schema  # noqa: F401 - used by every test here

from pipelinedoco.agent import graph
from pipelinedoco.core.contracts import Evidence

pytestmark = pytest.mark.live

CONFIG: Any = {"configurable": {"thread_id": INCIDENT_ID}}


class Killed(BaseException):
    """Not an Exception, so that no error handling can catch it."""


def test_run_resumes_after_a_crash(agent: Agent) -> None:  # noqa: F811
    agent.replies["diagnose"] = Killed()
    with pytest.raises(Killed), graph.checkpointer() as saver:
        graph.build_graph(saver).invoke(
            START, CONFIG, durability="sync", interrupt_after=["propose"]
        )
    gathered = list(agent.calls)
    assert gathered

    agent.replies["diagnose"] = DIAGNOSIS
    with graph.checkpointer() as saver:  # a new connection, as in a new process
        resumed = graph.build_graph(saver)
        assert resumed.get_state(CONFIG).next == ("diagnose",)
        resumed.invoke(None, CONFIG, durability="sync", interrupt_after=["propose"])
        values = resumed.get_state(CONFIG).values

    assert agent.calls == gathered
    assert [prompt.step for prompt in agent.prompts] == ["diagnose", "diagnose", "propose"]
    assert agent.prompts[1].user.count(agent.outputs["get_run_log"]) >= 1
    assert values["diagnosis"] == DIAGNOSIS
    assert values["patch"]


def test_checkpoint_brings_back_only_plain_values() -> None:
    """Otherwise a row in the database could choose which class is created."""
    with graph.checkpointer() as saver:
        stored = saver.serde.dumps_typed(Evidence(id="E1", tool="get_run_log", content="text"))
        assert not isinstance(saver.serde.loads_typed(stored), Evidence)
