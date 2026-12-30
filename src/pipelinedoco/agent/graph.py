"""The healing graph: gather evidence, choose a route, diagnose, propose a patch, test it, then open
or escalate.
A failure that can go away by itself is run again before the diagnosis.

Every node may run again after a crash, so repeating one must do no harm.
"""

import difflib
import io
import re
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext, suppress
from pathlib import PurePath
from typing import Any, TypedDict

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, ConfigDict

from pipelinedoco import pipeline, sandbox, triage
from pipelinedoco.adapters import git, github, postgres
from pipelinedoco.adapters import mlflow as registry
from pipelinedoco.adapters.llm import client, tracing
from pipelinedoco.agent import prompts
from pipelinedoco.core.contracts import (
    Diagnosis,
    Evidence,
    FailureKind,
    Incident,
    LlmMode,
    Outcome,
    Patch,
    PrMode,
    RelationDiff,
    TriageAction,
    ValidationResult,
)
from pipelinedoco.core.policies.text import mask
from pipelinedoco.mcp_server import server
from pipelinedoco.triage import text

MAX_EVIDENCE_CHARACTERS = 9_500  # all results together, so that the prompt fits the account limit
MIN_DOCUMENT_CHARACTERS = 1_000  # what the retrieved documents keep when space is short
SEARCH = "search_knowledge"
MAX_NODE_CHARACTERS = 120  # in a search: the name of a test can hold a long list of values
BAD_SQL = "select 1 as forced_bad_patch"  # the policy accepts it, the build does not


class State(TypedDict, total=False):
    """Plain JSON values only: the checkpointer brings back nothing else."""

    incident_id: str
    pr_mode: PrMode
    llm_mode: LlmMode
    force_bad_patch: bool
    rag: bool  # whether it may search the knowledge base
    triage_down: bool  # whether the model registry has to be out of reach, for a test
    max_attempts: int
    retry_waits: list[int]  # seconds before each new run
    evidence: list[dict[str, Any]]
    rule: TriageAction | None  # what plain code decided
    failure_text: str  # all that the triage model reads
    triage: dict[str, Any]  # who chose the first route, and why
    route: TriageAction
    attempt: int
    diagnosis: dict[str, Any] | None  # of this attempt
    confidence: float  # of the last good diagnosis
    patch: str | None
    refusal: str  # why the last patch or its reply was refused, in our own words
    last_patch: str  # the last one that was tested
    validation: dict[str, Any] | None
    costs: list[float]  # USD, one for each finished attempt
    outcome: str
    pr_url: str


class FileEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str
    new_text: str


class ProposedEdits(BaseModel):
    model_config = ConfigDict(extra="forbid")
    edits: list[FileEdit]


def _schema_diff(shown: str, record: str) -> dict[str, RelationDiff] | None:
    """The changes in the source. None: not known, or it cannot be read."""
    with suppress(ValueError):
        return prompts.SCHEMA_DIFF.validate_json(shown)
    return {} if _field(record, "schema_diff") == "{}" else None


def _field(record: str, name: str) -> str:
    # The first match: the record is sorted by length, so the error text comes after the short
    # fields, and it can contain lines that look like them.
    match = re.search(rf"^{name}: (.*)$", record, re.MULTILINE)
    return match[1] if match else ""


def _numbered(results: list[tuple[str, str]]) -> list[dict[str, Any]]:
    """The evidence from (tool, text) pairs, trimmed so that all of it fits."""
    facts = [len(text) for tool, text in results if tool != SEARCH]
    documents = sum(len(text) for tool, text in results if tool == SEARCH)
    room = MAX_EVIDENCE_CHARACTERS - min(documents, MIN_DOCUMENT_CHARACTERS)
    # The highest limit that fits, so only the longest results lose text.
    limit = next(
        limit for limit in range(room, 0, -1) if sum(min(size, limit) for size in facts) <= room
    )
    # The documents get what the facts leave.
    rest = MAX_EVIDENCE_CHARACTERS - sum(min(size, limit) for size in facts)
    return [
        Evidence(
            id=f"E{number}",
            tool=tool,
            content=server.trim(text, rest if tool == SEARCH else limit),
        ).model_dump()
        for number, (tool, text) in enumerate(results, start=1)
    ]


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
    kind = _field(record, "failure_kind")
    if state["rag"]:
        # The error of a failed test can be a bare count. Its name says what was tested.
        error = results.get("get_run_log", "")[:500]
        call(SEARCH, query=f"{kind} in {node[:MAX_NODE_CHARACTERS]}\n{error}")
    # Both from the whole results: the evidence is trimmed.
    diff = _schema_diff(results.get("get_schema_diff", ""), record)
    rule = triage.hard_rule(kind, node, diff)
    log = results.get("get_run_log", "")
    return {
        "evidence": _numbered(list(results.items())),
        "rule": rule,
        "failure_text": "" if rule else text.clean(FailureKind(kind), node, log, diff),
    }


def decide(state: State) -> State:
    """Choose the route: a hard rule if there is one, otherwise the triage model."""
    if rule := state["rule"]:
        decision = triage.Decision(
            action=rule,
            confidence=None,
            source="rule",
            version=None,
            reason="Plain code decides this kind of failure",
        )
    else:
        with registry.outage() if state["triage_down"] else nullcontext():
            decision = triage.choose(state["failure_text"], state["incident_id"])
    saved = decision.model_dump() | {"reason": _clean(decision.reason)}
    return {"triage": saved, "route": decision.action}


def _after_decide(state: State) -> str:
    return "retry" if state["route"] == "retry" else "diagnose"


def retry(state: State) -> State:
    """Wait and run the pipeline again. If it stays broken, a person has to look at it."""
    error = ""
    for wait in state["retry_waits"]:
        time.sleep(wait)
        _, incident = pipeline.run_once(record_incident=False)
        if incident is None:
            return {
                "outcome": Outcome.RETRIED_OK.value,
                "attempt": 0,
                "validation": ValidationResult(status="not_run").model_dump(),
            }
        error = f"{incident.failure_kind} in {incident.failed_node}\n{incident.error_text}"
    results = [(item.tool, item.content) for item in _evidence(state)]
    last_error = f"The last of {len(state['retry_waits'])} new runs failed too: {error}"
    return {"evidence": _numbered([*results, ("retry", _clean(last_error))]), "route": "escalate"}


def _after_retry(state: State) -> str:
    return END if "outcome" in state else "diagnose"


def _failed_reply(errors: list[str]) -> State:
    result = ValidationResult(status="failed", stage="reply", errors=errors)
    return {"patch": None, "validation": result.model_dump()}


def _no_reply(exc: Exception) -> State:
    """An unusable reply can be better next time. No money or no provider ends the healing."""
    if isinstance(exc, client.InvalidReply):
        return _failed_reply([str(exc)])
    result = ValidationResult(status="not_run", errors=[str(exc)])
    return {"patch": None, "validation": result.model_dump()}


def _evidence(state: State) -> list[Evidence]:
    return [Evidence.model_validate(item) for item in state["evidence"]]


def _refused(state: State) -> State:
    """What the next patch step may know of the attempt before. Without a diagnosis it had none."""
    if not state.get("diagnosis") or not state.get("validation"):
        return {}
    result = ValidationResult.model_validate(state["validation"])
    update: State = {"refusal": prompts.refusal(result)}
    if patch := state.get("patch"):
        update["last_patch"] = patch
    return update


def diagnose(state: State) -> State:
    """Start an attempt: ask for the cause and check that it cites real evidence."""
    evidence = _evidence(state)
    # In every update, because the fields that it is made from are replaced.
    start: State = {"attempt": state.get("attempt", 0) + 1, **_refused(state)}
    last_errors = (state.get("validation") or {}).get("errors", [])
    try:
        diagnosis = client.complete(
            "diagnose", *prompts.diagnose(evidence, last_errors), Diagnosis, state["incident_id"]
        )
    except (client.InvalidReply, client.BudgetExceeded, client.LlmError) as exc:
        return {**start, "diagnosis": None, **_no_reply(exc)}
    cited, known = diagnosis.evidence_ids, [item.id for item in evidence]
    # A document knows nothing about this incident, so it proves nothing alone.
    facts = [item.id for item in evidence if item.tool != SEARCH]
    errors = []
    if not set(cited) <= set(known) or not set(cited) & set(facts):
        errors.append(
            f"evidence_ids is {cited}, cite at least one of {facts} and only ids of {known}"
        )
    # Not in the type, because the provider may refuse a schema with a range. Also false for nan.
    if not 0 <= diagnosis.confidence <= 1:
        errors.append(f"confidence is {diagnosis.confidence}, it must be from 0 to 1")
    if errors:
        return {**start, "diagnosis": None, **_failed_reply(errors)}
    return {
        **start,
        # Postgres cannot store a NUL character.
        "diagnosis": diagnosis.model_dump() | {"cause": diagnosis.cause.replace("\0", "")},
        "confidence": diagnosis.confidence,
        # Only ever from fix to escalate, never back.
        "route": state["route"] if diagnosis.fix_in_code else "escalate",
        "patch": None,
        "validation": None,
    }


def _after_diagnose(state: State) -> str:
    return "propose" if state["route"] == "fix" and not state["validation"] else "validate"


def _edit_error(edit: FileEdit, old_text: str, model_sql: str) -> str | None:
    """Why this edit of an existing file is useless, or None when it is not."""
    if "\0" in edit.new_text:  # Postgres cannot store it in a checkpoint
        return "new_text contains a NUL character"
    if edit.new_text.rstrip("\n") == old_text.rstrip("\n"):
        return "new_text is the same as the old text"
    # Of a trimmed text even the path may be gone.
    expected = f"\n{edit.path}\n" in f"\n{model_sql}" or model_sql.endswith(server.TRIMMED)
    if expected and f"{edit.path}\n{old_text}" not in model_sql:
        return "it was at most shown in part, so new_text would delete the rest"
    return None


def _diff(path: str, old_text: str, new_text: str) -> str:
    # StringIO splits only at \n, like git. str.splitlines() also splits at form feeds and others.
    old, new = (list(io.StringIO(text)) for text in (old_text, new_text.rstrip("\n") + "\n"))
    lines = difflib.unified_diff(old, new, f"a/{path}", f"b/{path}")
    return "".join(
        line if line.endswith("\n") else f"{line}\n\\ No newline at end of file\n" for line in lines
    )


def propose(state: State) -> State:
    """Get a patch, or replace it with a broken one when the attempt limit is being tested."""
    update = _ask_for_patch(state)
    stopped = (update["validation"] or {}).get("status") == "not_run"
    if not state["force_bad_patch"] or stopped:
        return update
    # The failed model, or any other when a source failed: a good patch must never get through.
    paths = [path for path in git.model_files() if path.endswith(".sql")]
    path = next((path for path in paths if _model_sql(state).startswith(f"{path}\n")), paths[0])
    return {"patch": _diff(path, git.show(path), BAD_SQL), "validation": None}


def _model_sql(state: State) -> str:
    """What the model was shown: the failed model, the models before it, and their tests."""
    return next((e.content for e in _evidence(state) if e.tool == "get_model_sql"), "")


def _ask_for_patch(state: State) -> State:
    """Ask for the new text of the files, and build the patch from it."""
    evidence = _evidence(state)
    diagnosis = Diagnosis.model_validate(state["diagnosis"])
    try:
        proposal = client.complete(
            "propose",
            *prompts.propose(
                evidence,
                diagnosis.cause,
                state.get("refusal", ""),
                state.get("last_patch", ""),
            ),
            ProposedEdits,
            state["incident_id"],
        )
    except (client.InvalidReply, client.BudgetExceeded, client.LlmError) as exc:
        return _no_reply(exc)

    files = git.model_files()
    model_sql = _model_sql(state)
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


def _incident(state: State) -> Incident:
    return Incident.model_validate(postgres.incident(state["incident_id"]))


def _save_attempt(state: State) -> None:
    diagnosis = state["diagnosis"]
    postgres.save_attempt(
        incident_id=state["incident_id"],
        attempt_no=state["attempt"],
        diagnosis=Diagnosis.model_validate(diagnosis) if diagnosis else None,
        patch=state["patch"],
        validation=ValidationResult.model_validate(state["validation"]),
        cost_usd=state["costs"][-1],
        trace_id=tracing.trace_id(state["incident_id"]),
    )


def _clean(error: str) -> str:
    """It is stored and shown to the model. Postgres cannot store a NUL character."""
    return mask(error).replace("\0", "")


def validate(state: State) -> State:
    """End an attempt: test its patch if it has one, and store the attempt."""
    if state["validation"]:  # there was no usable reply
        result = ValidationResult.model_validate(state["validation"])
    elif state["patch"]:
        baseline = postgres.baseline_metrics(_incident(state).run_id)
        result = sandbox.validate(Patch(diff=state["patch"]), baseline)
    else:
        result = ValidationResult(status="not_run")
    result = result.model_copy(update={"errors": [_clean(error) for error in result.errors]})
    earlier = state.get("costs", [])
    cost = postgres.llm_spend(state["incident_id"])[0] - sum(earlier)
    update: State = {"validation": result.model_dump(), "costs": [*earlier, cost]}
    _save_attempt({**state, **update})
    return update


def _after_validate(state: State) -> str:
    """The only way to `open_pr`."""
    status = (state["validation"] or {})["status"]
    if status == "passed":
        return "open_pr"
    if status == "failed" and state["attempt"] < state["max_attempts"]:
        return "diagnose"
    return "escalate"


def open_pr(state: State) -> State:
    validation = ValidationResult.model_validate(state["validation"])
    try:
        url = github.open_pull_request(
            incident=_incident(state),
            diagnosis=Diagnosis.model_validate(state["diagnosis"]),
            evidence=_evidence(state),
            patch=Patch(diff=state["patch"] or ""),
            validation=validation,
            cost_usd=sum(state["costs"]),
            llm_mode=state["llm_mode"],
            mode=state["pr_mode"],
        )
    except RuntimeError as exc:
        # The patch is still fine, so the status stays `passed`.
        errors = [*validation.errors, _clean(str(exc))]
        update: State = {
            "validation": validation.model_copy(update={"errors": errors}).model_dump()
        }
        _save_attempt({**state, **update})
        return update
    return {"outcome": Outcome.PR_OPENED.value, "pr_url": url}


def _after_open_pr(state: State) -> str:
    return END if state.get("pr_url") else "escalate"


def escalate(state: State) -> State:
    return {"outcome": Outcome.ESCALATED.value}


def _traced(node: Callable[[State], State]) -> Callable[[State], State]:
    def run(state: State) -> State:
        with tracing.span(node.__name__, state["incident_id"]):
            return node(state)

    return run


def build_graph(
    checkpointer: BaseCheckpointSaver[Any],
) -> CompiledStateGraph[State, None, State, State]:
    graph = StateGraph(State)
    for node in (gather, decide, retry, diagnose, propose, validate, open_pr, escalate):
        graph.add_node(node.__name__, _traced(node))  # type: ignore[call-overload]  # a Callable has no parameter names
    graph.add_edge(START, "gather")
    graph.add_edge("gather", "decide")
    graph.add_conditional_edges("decide", _after_decide, ["retry", "diagnose"])
    graph.add_conditional_edges("retry", _after_retry, ["diagnose", END])
    graph.add_conditional_edges("diagnose", _after_diagnose, ["propose", "validate"])
    graph.add_edge("propose", "validate")
    graph.add_conditional_edges("validate", _after_validate, ["open_pr", "diagnose", "escalate"])
    graph.add_conditional_edges("open_pr", _after_open_pr, ["escalate", END])
    graph.add_edge("escalate", END)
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
