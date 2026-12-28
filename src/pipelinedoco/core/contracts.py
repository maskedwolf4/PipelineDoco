"""Types that cross a folder boundary. Only the lead changes this file."""

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field
from pydantic.dataclasses import dataclass

Target = Literal["duckdb", "databricks"]
PrMode = Literal["local", "github"]
LlmMode = Literal["mock", "live"]
Validation = Literal["passed", "failed", "not_run"]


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
