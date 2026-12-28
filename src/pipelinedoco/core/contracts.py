"""Types that cross a folder boundary. Only the lead changes this file."""

from __future__ import annotations

from datetime import date, datetime
from enum import StrEnum
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field

Target = Literal["duckdb", "databricks"]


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
    status: Literal["open", "healing", "resolved", "escalated"] = "open"
    created_at: datetime


class FaultApplied(Contract):
    fault: str
    seed: int
    details: dict[str, str]  # what this seed changed, for people and tests, never the agent


class Fault(Protocol):
    id: str

    def apply(self, seed: int) -> FaultApplied: ...

    def revert(self) -> None: ...
