"""The healing agent. `heal` is its only entry point."""

import os
from typing import Any, cast

from langchain_core.runnables import RunnableConfig
from langgraph.graph import START

from pipelinedoco.adapters import postgres
from pipelinedoco.adapters.llm import client, tracing
from pipelinedoco.agent import graph
from pipelinedoco.core.contracts import Evidence, HealResult, HealStep, Outcome, PrMode
from pipelinedoco.triage import min_confidence


def heal(
    incident_id: str,
    *,
    pr_mode: PrMode = "local",
    force_bad_patch: bool = False,
    rag: bool = True,
    triage_down: bool = False,
) -> HealResult:
    """Take an incident to a tested pull request or to an escalation.

    A finished healing is never repeated, and a killed one goes on with the options it started with.
    Raises ValueError or LlmError when the incident or a setting is wrong.
    """
    if postgres.incident(incident_id) is None:
        raise ValueError(f"There is no incident {incident_id}")
    with postgres.lock(incident_id):
        if done := postgres.heal_result(incident_id):
            return done
        min_confidence()  # a wrong setting stops here, and not after the first steps
        start: graph.State = {
            "incident_id": incident_id,
            "pr_mode": pr_mode,
            "llm_mode": client.mode(),
            "force_bad_patch": force_bad_patch,
            "rag": rag,
            "triage_down": triage_down,
            "max_attempts": _max_attempts(),
            "retry_waits": _retry_waits(),
        }
        try:
            state = _run(start)
        finally:
            tracing.flush()
        result = HealResult(
            incident_id=incident_id,
            outcome=Outcome(state["outcome"]),
            validation=(state["validation"] or {})["status"],
            attempts=state["attempt"],
            cost_usd=postgres.llm_spend(incident_id)[0],
            confidence=state.get("confidence"),
            pr_url=state.get("pr_url"),
            pr_mode=state["pr_mode"],
            llm_mode=state["llm_mode"],
        )
        postgres.save_heal_result(result)
        return result


def evidence(incident_id: str) -> list[Evidence]:
    """What the agent was shown about an incident that it has healed."""
    return [Evidence.model_validate(item) for item in _saved(incident_id)["evidence"]]


def triage(incident_id: str) -> dict[str, Any] | None:
    """Who chose the first route of a healing, and why. None for one from before Phase 4."""
    return _saved(incident_id).get("triage")


def progress(incident_id: str) -> tuple[list[HealStep], list[Evidence]]:
    """Every step that a healing has started, and its evidence so far. Works while it runs."""
    with graph.checkpointer() as saver:
        history = list(graph.build_graph(saver).get_state_history(_config(incident_id)))
    # A checkpoint is saved when a step ends, and names the one that starts then.
    started = [saved for saved in reversed(history) if saved.next and saved.next != (START,)]
    steps = [
        HealStep.model_validate(
            {
                "seq": seq,
                "node": saved.next[0],
                # The diagnosis raises the number, but only when it ends.
                "attempt": saved.values.get("attempt", 0) + (saved.next[0] == "diagnose"),
                "at": saved.created_at,
            }
        )
        for seq, saved in enumerate(started)
    ]
    found = history[0].values.get("evidence", []) if history else []
    return steps, [Evidence.model_validate(item) for item in found]


def _saved(incident_id: str) -> dict[str, Any]:
    with graph.checkpointer() as saver:
        return graph.build_graph(saver).get_state(_config(incident_id)).values


def _config(incident_id: str) -> RunnableConfig:
    return {"configurable": {"thread_id": incident_id}}


def _max_attempts() -> int:
    value = os.environ.get("MAX_ATTEMPTS") or "3"
    if not value.isdecimal() or int(value) < 1:
        raise ValueError(f"MAX_ATTEMPTS must be a whole number above 0, not {value}")
    return int(value)


def _retry_waits() -> list[int]:
    value = os.environ.get("RETRY_WAITS_SECONDS") or "10,20"
    waits = [wait.strip() for wait in value.split(",")]
    if not all(wait.isdecimal() for wait in waits):
        raise ValueError(f"RETRY_WAITS_SECONDS must be whole numbers like 10,20, not {value}")
    return [int(wait) for wait in waits]


def _run(start: graph.State) -> graph.State:
    """Run the graph to its end, from the last checkpoint if there is one."""
    config = _config(start["incident_id"])
    with graph.checkpointer() as saver:
        healing = graph.build_graph(saver)
        saved = healing.get_state(config).values
        # Otherwise a result could say live although a part of it is mock data.
        if saved and saved["llm_mode"] != start["llm_mode"]:
            raise client.LlmError(
                f"This healing started with LLM_MODE={saved['llm_mode']}, finish it that way"
            )
        # Not by the state's `next`: it is also empty after a crash between two steps.
        if "outcome" not in saved:
            healing.invoke(None if saved else start, config, durability="sync")
        return cast(graph.State, healing.get_state(config).values)
