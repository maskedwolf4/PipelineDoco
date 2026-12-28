"""The healing graph: gather evidence, diagnose the cause, propose a patch."""

import difflib
import io
import re
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import PurePath
from typing import Any, Literal, TypedDict

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict

from pipelinedoco.adapters import git, postgres
from pipelinedoco.adapters.llm import client
from pipelinedoco.agent import prompts
from pipelinedoco.core.contracts import Diagnosis, Evidence, FailureKind, ValidationResult
from pipelinedoco.mcp_server import server

MAX_EVIDENCE_CHARACTERS = 10_000  # all results together, so that the prompt fits the account limit

Route = Literal["fix", "escalate"]


class State(TypedDict, total=False):
    """Plain JSON values only: the checkpointer brings back nothing else."""

    incident_id: str
    pr_mode: str
    force_bad_patch: bool
    evidence: list[dict[str, Any]]
    route: Route
    attempt: int
    diagnosis: dict[str, Any] | None
    patch: str | None
    validation: dict[str, Any] | None
    outcome: str | None
    pr_url: str | None


class FileEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str
    new_text: str


class ProposedEdits(BaseModel):
    model_config = ConfigDict(extra="forbid")
    edits: list[FileEdit]


def triage(failure_kind: str) -> Route:
    fixable = failure_kind in (FailureKind.MODEL_ERROR, FailureKind.TEST_FAILURE)
    return "fix" if fixable else "escalate"


def _field(record: str, name: str) -> str:
    # The first match: the record is sorted by length, so the error text comes after the short
    # fields, and it can contain lines that look like them.
    match = re.search(rf"^{name}: (.*)$", record, re.MULTILINE)
    return match[1] if match else ""


def gather(state: State) -> State:
    """Collect evidence through the read-only tools. A tool that fails is left out."""
    results: dict[str, str] = {}

    def call(tool: str, **args: object) -> None:
        with suppress(ToolError):
            results[tool] = server.call_tool(tool, {"incident_id": state["incident_id"], **args})

    call("get_incident")
    record = results.get("get_incident", "")
    call("get_run_log")
    call("get_schema_diff")
    call("get_lineage")
    # dbt puts the model's name inside the name of its test.
    node = _field(record, "failed_node")
    models = [PurePath(path).stem for path in git.model_files() if path.endswith(".sql")]
    if model := max((name for name in models if name in node), key=len, default=None):
        call("get_model_sql", model=model)
    call("get_recent_metrics")

    # The highest limit that fits, so only the longest results lose text.
    limit = next(
        limit
        for limit in range(MAX_EVIDENCE_CHARACTERS, 0, -1)
        if sum(min(len(text), limit) for text in results.values()) <= MAX_EVIDENCE_CHARACTERS
    )
    evidence = [
        Evidence(id=f"E{number}", tool=tool, content=prompts.trim(text, limit))
        for number, (tool, text) in enumerate(results.items(), start=1)
    ]
    return {
        "evidence": [item.model_dump() for item in evidence],
        "route": triage(_field(record, "failure_kind")),
    }


def _failed_reply(errors: list[str]) -> State:
    result = ValidationResult(status="failed", stage="reply", errors=errors)
    return {"patch": None, "validation": result.model_dump()}


def _evidence(state: State) -> list[Evidence]:
    return [Evidence.model_validate(item) for item in state["evidence"]]


def diagnose(state: State) -> State:
    """Start an attempt: ask for the cause and check that it cites real evidence."""
    evidence = _evidence(state)
    attempt = state.get("attempt", 0) + 1
    try:
        diagnosis = client.complete(
            "diagnose", *prompts.diagnose(evidence), Diagnosis, state["incident_id"]
        )
    except client.InvalidReply as exc:
        return {"attempt": attempt, "diagnosis": None, **_failed_reply([str(exc)])}
    cited, known = diagnosis.evidence_ids, [item.id for item in evidence]
    if not cited or not set(cited) <= set(known):
        error = f"evidence_ids is {cited}, cite at least one of {known} and no other"
        return {"attempt": attempt, "diagnosis": None, **_failed_reply([error])}
    return {
        "attempt": attempt,
        "diagnosis": diagnosis.model_dump(),
        # Only ever from fix to escalate, never back.
        "route": state["route"] if diagnosis.fix_in_code else "escalate",
        "patch": None,
        "validation": None,
    }


def _after_diagnose(state: State) -> str:
    return "propose" if state["route"] == "fix" and not state["validation"] else END


def _edit_error(edit: FileEdit, old_text: str, model_sql: str) -> str | None:
    """Why this edit of an existing file is useless, or None when it is not."""
    if "\0" in edit.new_text:  # Postgres cannot store it in a checkpoint
        return "new_text contains a NUL character"
    if edit.new_text.rstrip("\n") == old_text.rstrip("\n"):
        return "new_text is the same as the old text"
    if model_sql.startswith(f"{edit.path}\n") and old_text not in model_sql:
        return "it was only shown in part, so new_text would delete the rest"
    return None


def _diff(path: str, old_text: str, new_text: str) -> str:
    # StringIO splits only at \n, like git. str.splitlines() also splits at form feeds and others.
    old, new = (list(io.StringIO(text)) for text in (old_text, new_text.rstrip("\n") + "\n"))
    lines = difflib.unified_diff(old, new, f"a/{path}", f"b/{path}")
    return "".join(
        line if line.endswith("\n") else f"{line}\n\\ No newline at end of file\n" for line in lines
    )


def propose(state: State) -> State:
    """Ask for the new text of the files, and build the patch from it."""
    evidence = _evidence(state)
    diagnosis = Diagnosis.model_validate(state["diagnosis"])
    try:
        proposal = client.complete(
            "propose",
            *prompts.propose(evidence, diagnosis.cause),
            ProposedEdits,
            state["incident_id"],
        )
    except client.InvalidReply as exc:
        return _failed_reply([str(exc)])

    files = git.model_files()
    model_sql = next((item.content for item in evidence if item.tool == "get_model_sql"), "")
    diffs: dict[str, str] = {}
    errors = [] if proposal.edits else ["The reply contains no edits"]
    for edit in proposal.edits:
        # !r, because Postgres cannot store a NUL character that a path may contain.
        if edit.path not in files:
            errors.append(f"{edit.path!r}: there is no such file under pipeline/models/")
        elif edit.path in diffs:
            errors.append(f"{edit.path!r}: there is more than one edit of this file")
        else:
            old_text = git.show(edit.path)
            if error := _edit_error(edit, old_text, model_sql):
                errors.append(f"{edit.path!r}: {error}")
            diffs[edit.path] = _diff(edit.path, old_text, edit.new_text)
    if errors:
        return _failed_reply(errors)
    return {"patch": "".join(diffs.values()), "validation": None}


def build_graph(
    checkpointer: BaseCheckpointSaver[Any],
) -> CompiledStateGraph[State, None, State, State]:
    graph = StateGraph(State)
    graph.add_node("gather", gather)
    graph.add_node("diagnose", diagnose)
    graph.add_node("propose", propose)
    graph.add_edge(START, "gather")
    graph.add_edge("gather", "diagnose")
    graph.add_conditional_edges("diagnose", _after_diagnose, ["propose", END])
    graph.add_edge("propose", END)
    return graph.compile(checkpointer)


@contextmanager
def checkpointer() -> Iterator[PostgresSaver]:
    """Saves every step in the run store, so that a killed run can go on."""
    with postgres.connect() as con:
        con.autocommit = True
        saver = PostgresSaver(
            con,  # type: ignore[arg-type]  # it wants dict rows, but asks for them in every cursor
            # Strict: a row in the database must not choose which class is created.
            serde=JsonPlusSerializer(allowed_msgpack_modules=None),
        )
        saver.setup()
        yield saver
