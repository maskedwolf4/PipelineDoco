"""Types that cross a folder boundary. Only the lead changes this file."""

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field
from pydantic.dataclasses import dataclass

Target = Literal["duckdb", "databricks"]
PrMode = Literal["local", "github"]
LlmMode = Literal["mock", "live"]
Validation = Literal["passed", "failed", "not_run"]
Variant = Literal["rag", "no-rag"]
Action = Literal["fix", "retry", "escalate", "no_action"]
Split = Literal["dev", "smoke", "holdout", "selected"]
TriageAction = Literal["retry", "fix", "escalate"]
JobKind = Literal["break", "heal"]
JobState = Literal["queued", "running", "done", "failed"]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class FailureKind(StrEnum):
    MODEL_ERROR = "model_error"
    TEST_FAILURE = "test_failure"
    SOURCE_MISSING = "source_missing"
    INFRASTRUCTURE = "infrastructure"
    SILENT_DRIFT = "silent_drift"


class RunStatus(StrEnum):
    HEALTHY = "healthy"
    INCIDENT = "incident"


class Run(Contract):
    id: str
    target: Target
    started_at: datetime
    finished_at: datetime
    status: RunStatus | None = None  # None until the detector has judged the run
    git_sha: str


class SchemaSnapshot(Contract):
    """Columns of one raw relation as they were when the run started."""

    run_id: str
    relation: str
    columns: dict[str, str]  # column name -> warehouse type


class Metric(Contract):
    run_id: str
    model: str
    metric: str
    value: float
    batch_date: date | None = None


class RelationDiff(Contract):
    added: dict[str, str] = Field(default_factory=dict)
    removed: dict[str, str] = Field(default_factory=dict)
    type_changed: dict[str, tuple[str, str]] = Field(default_factory=dict)  # name -> (old, new)


class NodeResult(Contract):
    """One failed step: a dbt node, or the load step before dbt."""

    node: str  # dbt node name, "raw.<relation>", "warehouse" or "dbt"
    kind: Literal["model", "test", "load"]
    message: str
    # The first rows of a failed test. Untrusted text that never decides the failure kind.
    sample: str = ""


class RunOutput(Contract):
    """What a pipeline run leaves behind. This is all the detector may see."""

    run: Run
    snapshots: list[SchemaSnapshot]
    metrics: list[Metric]
    failures: list[NodeResult]


class Incident(Contract):
    id: str
    run_id: str
    failure_kind: FailureKind
    failed_node: str
    error_text: str
    # relation -> changes since the last healthy run. Empty: compared, nothing changed.
    # None: there was no healthy run to compare with.
    schema_diff: dict[str, RelationDiff] | None
    # fix_proposed: a pull request is open, but the pipeline stays broken until a person merges it.
    status: Literal["open", "healing", "fix_proposed", "resolved", "escalated"] = "open"
    created_at: datetime


class FaultApplied(Contract):
    fault: str
    seed: int
    details: dict[str, str]  # what this seed changed, for people and tests, never the agent


class Fault(Protocol):
    id: str

    def apply(self, seed: int) -> FaultApplied: ...

    def revert(self) -> None: ...


class Outcome(StrEnum):
    PR_OPENED = "pr_opened"
    RETRIED_OK = "retried_ok"
    ESCALATED = "escalated"
    NO_ACTION = "no_action"


class Evidence(Contract):
    id: str  # "E1", "E2"... what a diagnosis cites
    tool: str
    content: str  # untrusted text, already masked and trimmed


class Diagnosis(Contract):
    """Also the model's output schema: no defaults, because strict mode needs every field."""

    cause: str
    evidence_ids: list[str]
    confidence: float
    fix_in_code: bool


class Patch(Contract):
    diff: str  # unified diff against the commit in ValidationResult.base_sha


@dataclass(frozen=True)
class FileChange:
    """One file a patch changes, as git reports it."""

    status: str  # git's letter: A, D, M or T (another file type). A rename is a D and an A.
    old_mode: str
    new_mode: str
    path: str
    added: int
    removed: int


class ValidationResult(Contract):
    status: Validation
    # Where it failed. None when it passed or did not run.
    stage: Literal["reply", "policy", "apply", "build", "metrics"] | None = None
    errors: list[str] = Field(default_factory=list)  # exact messages, sent back to the agent
    metrics_compared: int = 0  # 0: there was no healthy run to compare with
    base_sha: str | None = None
    # Mart -> digest of its contents, for the eval. Never shown to the model.
    tables: dict[str, str] = Field(default_factory=dict)


class HealResult(Contract):
    incident_id: str
    outcome: Outcome
    validation: Validation
    attempts: int
    cost_usd: float
    confidence: float | None
    pr_url: str | None  # local mode: path of the description file
    pr_mode: PrMode
    llm_mode: LlmMode  # a mock run is never mistaken for a real one


class LlmUsage(Contract):
    requests: int
    input_tokens: int
    output_tokens: int
    cost_usd: float


class CaseResult(Contract):
    """Everything about one eval case, so that it can be scored and studied again for free."""

    fault: str
    seed: int
    details: dict[str, str]
    visibility: Literal["loud", "silent", "none"]
    expected_action: Action
    incident_id: str | None
    failure_kind: FailureKind | None
    failed_node: str | None
    outcome: Outcome | None  # None: no incident was raised
    tables: dict[str, str]  # mart -> digest after the patch
    clean_tables: dict[str, str]
    attempts: list[dict[str, Any]]  # diagnosis, patch, validation and cost of each attempt
    evidence: list[Evidence]  # with the retrieved documents
    usage: LlmUsage
    seconds: float | None
    finished_at: datetime


class EvalReport(Contract):
    git_sha: str
    code_id: str  # of the agent code that was measured
    split: Split
    variant: Variant
    model: str
    settings: dict[str, str]
    cases: int
    metrics: dict[str, float | None]
    counts: dict[str, tuple[int, int]]  # metric -> (hits, out of)
    results: list[CaseResult]


class TriageExample(Contract):
    id: str
    project: str
    fault: str
    variant: int
    split: Literal["train", "seen", "unseen_project", "unseen_fault_types"]
    label: TriageAction
    failure_kind: FailureKind
    failed_node: str
    error_text: str
    schema_diff: dict[str, RelationDiff] | None
    text: str  # all that a model reads
    group: str  # near-duplicates share it
    rewritten: bool  # wording changed by our code, not a real log


class TriagePrediction(Contract):
    """Also the model's output schema: no defaults."""

    action: TriageAction
    confidence: float


class Health(Contract):
    status: Literal["ok", "down"]
    llm_mode: LlmMode
    failed: list[str]


class Job(Contract):
    id: str
    kind: JobKind
    incident_id: str | None
    state: JobState
    replay: bool  # no budget was left, so the recording is shown
    error: str | None


class IncidentRow(Contract):
    id: str
    failure_kind: FailureKind
    failed_node: str
    status: str
    created_at: datetime
    outcome: Outcome | None


class HealStep(Contract):
    seq: int
    node: str
    attempt: int
    at: datetime  # when the step started


class AttemptView(Contract):
    attempt_no: int
    diagnosis: Diagnosis | None
    patch: str | None
    validation: ValidationResult
    cost_usd: float


class Recording(Contract):
    recorded_at: datetime
    git_sha: str
    model: str


class IncidentPage(Contract):
    incident: Incident
    attempts: list[AttemptView]
    evidence: list[Evidence]
    steps: list[HealStep]
    result: HealResult | None
    job: Job | None
    recording: Recording | None  # set only for the saved run that is shown as a recording


class EvalSummary(Contract):
    split: Split
    variant: Variant
    model: str
    git_sha: str
    cases: int
    metrics: dict[str, float | None]
    counts: dict[str, tuple[int, int]]
    stale_commits: int
