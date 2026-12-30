"""The eval: which cases run, what counts as a result, how it is scored and what may be compared.

Git is real, in a temporary repository. The faults, the pipeline, the model and the run store are
replaced, so every number here is made up. No test looks for a holdout file outside its own folder.
"""

from __future__ import annotations

import json
import os
import shutil
import time
import tomllib
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from click.testing import Result
from conftest import PIPELINE_DIR
from test_agent_graph import INCIDENT_ID, agent  # noqa: F401 - pytest needs the fixture's name here
from test_git_adapter import checkout, commit_file, leftovers, refs, repo, run_git  # noqa: F401
from test_heal import Healing, Store, healing, store  # noqa: F401 - pytest needs the fixtures' names
from typer.testing import CliRunner

from pipelinedoco import agent as agent_package
from pipelinedoco import evaluation, pipeline
from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.agent import graph
from pipelinedoco.core.contracts import (
    CaseResult,
    EvalReport,
    Evidence,
    FailureKind,
    FaultApplied,
    HealResult,
    Incident,
    LlmUsage,
    Metric,
    Outcome,
    Run,
    RunOutput,
    RunStatus,
    SchemaSnapshot,
)
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.evaluation import report
from pipelinedoco.faults import FAULTS

REAL_REPO = PIPELINE_DIR.parent
CATALOG_FILE = "evals/golden/fault_catalog.toml"
CATALOG = {
    fault["id"]: fault for fault in tomllib.loads((REAL_REPO / CATALOG_FILE).read_text())["fault"]
}
SMOKE = [("F02", 2), ("F03", 1), ("F04", 1), ("F06", 1), ("F07", 1)]
DEV = [(name, seed) for name, f in CATALOG.items() for seed in range(1, f["variants"]["dev"] + 1)]
AGENT_FILE = "src/pipelinedoco/agent/graph.py"
CLEAN_TABLES = {"dim_zones": "clean-1", "fct_daily_revenue": "clean-2", "fct_zone_demand": "c-3"}
WRONG_TABLES = CLEAN_TABLES | {"fct_daily_revenue": "wrong"}
RATES = ("fix_rate", "wrong_fix_rate", "triage_accuracy", "silent_recall", "false_alarm_rate")
METRICS = {*RATES, "cost_per_incident_usd", "median_seconds"}
CLEAN_WAREHOUSE = b"the clean warehouse"
Case = tuple[str, int]


# Which cases there are


def test_dev_has_37_cases() -> None:
    cases = evaluation.load_cases("dev")

    assert len(set(cases)) == 37
    assert cases == DEV


def test_smoke_is_five_dev_cases() -> None:
    assert evaluation.load_cases("smoke") == SMOKE
    assert set(SMOKE) <= set(DEV)


def test_selected_covers_every_fault_once() -> None:
    cases = evaluation.load_cases("selected")

    assert [fault for fault, _ in cases] == list(CATALOG)
    assert set(cases) <= set(DEV)
    # Fixed before any result was seen (D44).
    assert [seed for _, seed in cases] == [2, 3, 3, 2, 1, 2, 2, 2, 2, 1, 1, 1, 1]


HOLDOUT = [
    (name, fault["variants"]["dev"] + number)
    for name, fault in CATALOG.items()
    for number in range(1, fault["variants"]["holdout"] + 1)
]


def evals_folder(root: Path, cases: list[Case]) -> Path:
    (root / "golden").mkdir()
    (root / "holdout").mkdir()
    shutil.copy(REAL_REPO / CATALOG_FILE, root / "golden")
    text = "".join(f'[[case]]\nfault = "{fault}"\nseed = {seed}\n\n' for fault, seed in cases)
    (root / "holdout/cases.toml").write_text(text)
    return root


def test_holdout_file_is_read(tmp_path: Path) -> None:
    assert len(HOLDOUT) == 18
    # The owner may choose any seed that dev does not use.
    chosen = [("F03", 40) if case == ("F03", 5) else case for case in HOLDOUT]

    cases = evaluation.load_cases("holdout", evals_folder(tmp_path, chosen))

    assert sorted(cases) == sorted(chosen)


@pytest.mark.parametrize(
    ("change", "named"),
    [
        (lambda cases: cases[:-1], "B01"),
        (lambda cases: [*cases, ("F01", 7)], "F01"),
        # Still 18 in all, with one F01 more and one F02 less.
        (lambda cases: [("F01", 7) if case == ("F02", 6) else case for case in cases], "F0[12]"),
        (lambda cases: [("F01", 4) if case == ("F01", 5) else case for case in cases], "F01"),
        (lambda cases: [("F01", 6) if case == ("F01", 5) else case for case in cases], "F01"),
        (lambda cases: [("F99", 1) if case == ("F01", 5) else case for case in cases], "F99"),
    ],
    ids=["one-missing", "one-too-many", "wrong-mix", "dev-seed", "duplicate", "unknown-fault"],
)
def test_holdout_file_is_refused(
    tmp_path: Path, change: Callable[[list[Case]], list[Case]], named: str
) -> None:
    with pytest.raises(ValueError, match=named):
        evaluation.load_cases("holdout", evals_folder(tmp_path, change(HOLDOUT)))


def test_other_splits_never_open_the_holdout_file(tmp_path: Path) -> None:
    root = evals_folder(tmp_path, [])
    (root / "holdout/cases.toml").write_text("this is [[[ not TOML")

    assert len(evaluation.load_cases("dev", root)) == 37
    assert len(evaluation.load_cases("smoke", root)) == 5
    with pytest.raises(ValueError):
        evaluation.load_cases("holdout", root)


# Scoring


def result(
    fault: str,
    seed: int = 1,
    outcome: Outcome | None = None,
    *,
    tables: dict[str, str] | None = None,
    seconds: float | None = None,
    cost: float = 0,
) -> CaseResult:
    raised = outcome is not None
    return CaseResult(
        fault=fault,
        seed=seed,
        details={"column": "made up"},
        visibility=CATALOG[fault]["visibility"],
        expected_action=CATALOG[fault]["action"],
        incident_id=f"{fault}-{seed}" if raised else None,
        failure_kind=FailureKind.TEST_FAILURE if raised else None,
        failed_node="stg_trips" if raised else None,
        outcome=outcome,
        tables=tables or {},
        clean_tables=CLEAN_TABLES,
        attempts=[],
        evidence=[],
        usage=LlmUsage(requests=2, input_tokens=10, output_tokens=5, cost_usd=cost),
        seconds=seconds,
        finished_at=datetime(2026, 12, 29, tzinfo=UTC),
    )


PR, RETRIED, ESCALATED = Outcome.PR_OPENED, Outcome.RETRIED_OK, Outcome.ESCALATED


def test_scores_match_a_hand_counted_example() -> None:
    """
    | Case  | Kind   | Expected  | Got                | Fix      | Action | Detected |
    |-------|--------|-----------|--------------------|----------|--------|----------|
    | F01-1 | loud   | fix       | PR, right tables   | correct  | right  |          |
    | F02-1 | loud   | fix       | PR, wrong tables   | wrong PR | right  |          |
    | F03-1 | loud   | fix       | escalated          | none     | wrong  |          |
    | F06-1 | silent | fix       | no incident        | none     | wrong  | no       |
    | F10-1 | silent | escalate  | PR, right tables   | wrong PR | wrong  | yes      |
    | F11-1 | silent | escalate  | escalated          |          | right  | yes      |
    | F07-1 | loud   | escalate  | escalated          |          | right  |          |
    | F05-1 | loud   | retry     | retried            |          | right  |          |
    | F12-1 | loud   | retry     | escalated          |          | wrong  |          |
    | B01-1 | none   | no action | no incident        |          | not a fault       |
    | B01-2 | none   | no action | escalated          |          | a false alarm     |

    Fixes 1 of 4, wrong pull requests 2 of 3, actions 5 of 9, silent faults 2 of 3, alarms 1 of 2.
    The costs add up to 0.066 USD over 11 cases. The nine incidents took 4, 5, 6, 7, 9, 20, 50, 60
    and 70 seconds, so the middle one is 9.
    """
    results = [
        result("F01", 1, PR, tables=CLEAN_TABLES, seconds=20, cost=0.010),
        result("F02", 1, PR, tables=WRONG_TABLES, seconds=4, cost=0.020),
        result("F03", 1, ESCALATED, seconds=70, cost=0.030),
        result("F06", 1, None),
        result("F10", 1, PR, tables=CLEAN_TABLES, seconds=5, cost=0.002),
        result("F11", 1, ESCALATED, seconds=6, cost=0.001),
        result("F07", 1, ESCALATED, seconds=7, cost=0.001),
        result("F05", 1, RETRIED, seconds=50),
        result("F12", 1, ESCALATED, seconds=60, cost=0.001),
        result("B01", 1, None),
        result("B01", 2, ESCALATED, seconds=9, cost=0.001),
    ]

    metrics, counts = report.score(results)

    assert counts == {
        "fix_rate": (1, 4),
        "wrong_fix_rate": (2, 3),
        "triage_accuracy": (5, 9),
        "silent_recall": (2, 3),
        "false_alarm_rate": (1, 2),
    }
    assert metrics == pytest.approx(
        {
            "fix_rate": 0.25,
            "wrong_fix_rate": 2 / 3,
            "triage_accuracy": 5 / 9,
            "silent_recall": 2 / 3,
            "false_alarm_rate": 0.5,
            "cost_per_incident_usd": 0.006,
            "median_seconds": 9,
        }
    )
    assert report.score(results[::-1])[1] == counts


def test_pull_request_for_escalate_is_wrong_even_with_equal_tables() -> None:
    """Dividing by 100 gives the clean tables, but only the source's owner knows the unit."""
    metrics, counts = report.score([result("F10", 1, PR, tables=CLEAN_TABLES)])

    assert (metrics["wrong_fix_rate"], counts["wrong_fix_rate"]) == (1, (1, 1))
    assert (metrics["fix_rate"], counts["fix_rate"]) == (None, (0, 0))
    assert counts["triage_accuracy"] == (0, 1)


def test_fix_without_measured_tables_is_not_correct() -> None:
    unmeasured = result("F01", 1, PR).model_copy(update={"clean_tables": {}})

    _, counts = report.score([unmeasured])

    assert (counts["fix_rate"], counts["wrong_fix_rate"]) == ((0, 1), (1, 1))


def test_no_pull_requests_gives_null() -> None:
    metrics, counts = report.score([result("F01", 1, ESCALATED, seconds=3)])

    assert (metrics["wrong_fix_rate"], counts["wrong_fix_rate"]) == (None, (0, 0))
    assert (metrics["fix_rate"], counts["fix_rate"]) == (0, (0, 1))
    assert report.score([])[0] == dict.fromkeys(METRICS)


# Running


class World:
    """A pipeline without data and an agent without a model.

    It fails the test when a case starts from anything but the clean files.
    """

    def __init__(self, root: Path) -> None:
        self.repo = root
        self.events: list[str] = []
        self.applied: Case | None = None
        self.incidents: dict[str, Case] = {}
        self.runs: list[RunOutput] = []
        self.warehouses: list[Any] = []  # open files, so that no inode is used twice
        self.heals: list[tuple[tuple[object, ...], dict[str, object]]] = []
        # What the agent does for a case: an outcome and the validation of every attempt.
        self.script: dict[Case, tuple[Outcome, list[dict[str, Any]]]] = {}
        self.undetected: set[Case] = set()
        self.reset_status = RunStatus.HEALTHY
        self.before_heal: Callable[[Case], None] = lambda case: None
        self.after_heal: Callable[[Case], None] = lambda case: None

    # The files

    def home(self) -> Path:
        home = warehouse.doco_home()
        assert home.resolve() == (self.repo / ".doco/eval").resolve(), "the owner's folder is used"
        return home

    def reset_all(self) -> Run:
        self.events.append("reset")
        home = self.home()
        assert (home / "clean/trips/day.parquet").read_bytes() == b"clean", "sampled once more"
        warehouse.restore_landing()
        (home / "warehouse.duckdb").write_bytes(CLEAN_WAREHOUSE)
        return self.run(self.reset_status)

    def landing_schemas(self, run_id: str) -> list[SchemaSnapshot]:
        clean = (self.home() / "landing/trips/day.parquet").read_bytes() == b"clean"
        columns = {"trip_id": "VARCHAR"} | ({} if clean else {"left_over": "INTEGER"})
        return [SchemaSnapshot(run_id=run_id, relation="raw.trips", columns=columns)]

    def collect_metrics(self, db_path: Path, run_id: str) -> list[Metric]:
        assert db_path.read_bytes() == CLEAN_WAREHOUSE
        return [Metric(run_id=run_id, model="fct_daily_revenue", metric="trip_count", value=1)]

    def mart_digests(self, db_path: Path) -> dict[str, str]:
        assert db_path.read_bytes() == CLEAN_WAREHOUSE
        return CLEAN_TABLES

    # The pipeline

    def run(self, status: RunStatus) -> Run:
        now = datetime.now(UTC)
        return Run(
            id=f"run-{time.monotonic_ns()}",
            target="duckdb",
            started_at=now,
            finished_at=now,
            status=status,
            git_sha="abc123",
        )

    def save_run(self, out: RunOutput, incident: Incident | None) -> None:
        assert incident is None
        assert out.run.status == RunStatus.HEALTHY
        assert {item.run_id for item in [*out.snapshots, *out.metrics]} == {out.run.id}
        self.events.append("healthy")
        self.runs.append(out)

    def apply(self, fault: str, seed: int) -> FaultApplied:
        self.events.append(f"apply {fault}-{seed}")
        self.applied = (fault, seed)
        (self.home() / "landing/trips/day.parquet").write_bytes(b"broken")
        return FaultApplied(fault=fault, seed=seed, details={"column": f"secret-{fault}-{seed}"})

    def run_once(
        self, target: str = "duckdb", *, record_incident: bool = True
    ) -> tuple[Run, Incident | None]:
        assert record_incident
        assert self.events[-2] == "healthy", "the baseline is not a fresh healthy run"
        self.events.append("run")
        db_path = self.home() / "warehouse.duckdb"
        assert db_path.read_bytes() == CLEAN_WAREHOUSE, "the last case is still in the warehouse"
        assert not (self.home() / "warehouse.duckdb.wal").exists(), "of the last case"
        # A process of the last case may still hold a lock on its file.
        self.warehouses.append(db_path.open("rb"))
        assert len({os.fstat(f.fileno()).st_ino for f in self.warehouses}) == len(self.warehouses)
        db_path.write_bytes(b"broken")
        db_path.with_name("warehouse.duckdb.wal").write_bytes(b"broken")

        case = self.applied
        assert case
        if case[0] == "B01" or case in self.undetected:
            return self.run(RunStatus.HEALTHY), None
        run = self.run(RunStatus.INCIDENT)
        number = len(self.incidents) + 1
        incident = Incident(
            id=f"{number:08x}-d9cb-469f-a165-70867728950e",
            run_id=run.id,
            failure_kind=FailureKind.TEST_FAILURE,
            failed_node="unique_stg_trips_trip_id",
            error_text="Got 5 results",
            schema_diff={},
            created_at=run.finished_at,
        )
        self.incidents[incident.id] = case
        return run, incident

    # The agent

    def outcome(self, incident_id: str) -> tuple[Outcome, list[dict[str, Any]]]:
        case = self.incidents[incident_id]
        if case in self.script:
            return self.script[case]
        match CATALOG[case[0]]["action"]:
            case "fix":
                return PR, [validation("passed", tables=CLEAN_TABLES)]
            case "retry":
                return RETRIED, []
        return ESCALATED, [validation("not_run")]  # the model said that no code can fix it

    def heal(self, *args: object, **kwargs: object) -> HealResult:
        self.heals.append((args, kwargs))
        self.events.append("heal")
        incident_id = str(args[0])
        case = self.incidents[incident_id]
        self.before_heal(case)
        outcome, attempts = self.outcome(incident_id)
        if outcome == PR:
            run_git(self.repo, "branch", f"doco/heal-{incident_id[:8]}")
        self.after_heal(case)
        return HealResult(
            incident_id=incident_id,
            outcome=outcome,
            validation=attempts[-1]["status"] if attempts else "not_run",
            attempts=len(attempts),
            cost_usd=0.002,
            confidence=0.8,
            pr_url="/tmp/pr.md" if outcome == PR else None,
            pr_mode="local",
            llm_mode="live",
        )

    def attempts(self, incident_id: str) -> list[dict[str, object]]:
        return [
            {
                "id": f"attempt-{number}",
                "incident_id": incident_id,
                "attempt_no": number,
                "diagnosis": {"cause": "made up"},
                "patch": "--- a/x\n+++ b/x\n",
                "validation": checked,
                "cost_usd": 0.002,
                "trace_id": None,
                "created_at": datetime.now(UTC),
            }
            for number, checked in enumerate(self.outcome(incident_id)[1], start=1)
        ]

    def evidence(self, incident_id: str) -> list[Evidence]:
        return [Evidence(id="E1", tool="get_run_log", content=f"log of {incident_id}")]

    def llm_usage(self, incident_id: str) -> LlmUsage:
        requests = 2 * len(self.outcome(incident_id)[1])
        return LlmUsage(requests=requests, input_tokens=9, output_tokens=3, cost_usd=0.002)

    # What the tests look at

    def healed(self) -> list[Case]:
        return [self.incidents[str(args[0])] for args, _ in self.heals]

    def tried(self) -> list[str]:
        return [event[6:] for event in self.events if event.startswith("apply ")]

    def reports(self) -> list[Path]:
        return sorted((self.repo / "evals/reports").glob("*"))

    def saved(self) -> list[CaseResult]:
        lines = [
            line
            for path in (self.repo / ".doco/eval").glob("*.jsonl")
            for line in path.read_text().splitlines()
        ]
        return [CaseResult.model_validate_json(line) for line in lines]

    def owner(self) -> tuple[object, ...]:
        """Everything of the owner that an eval could change."""
        doco = {
            str(path.relative_to(self.repo)): path.read_bytes()
            for path in (self.repo / ".doco").rglob("*")
            if path.is_file() and "eval" not in path.relative_to(self.repo / ".doco").parts
        }
        return checkout(self.repo), refs(self.repo), leftovers(self.repo), doco, dict(os.environ)


def validation(
    status: str, *errors: str, tables: dict[str, str] | None = None, stage: str | None = None
) -> dict[str, Any]:
    return {"status": status, "stage": stage, "errors": list(errors), "tables": tables or {}}


@pytest.fixture
def project(repo: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:  # noqa: F811
    """A committed project with agent code, and nothing that can reach a model or the real one."""
    real_reports = sorted((REAL_REPO / "evals/reports").glob("*"))
    for name, text in {
        AGENT_FILE: "graph = 1\n",
        "src/pipelinedoco/evaluation/x.py": "x\n",
    }.items():
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(text)
    (repo / "evals/golden").mkdir(parents=True)
    shutil.copy(REAL_REPO / CATALOG_FILE, repo / CATALOG_FILE)
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=project")

    for name, value in {
        "LLM_MODE": "live",
        "LLM_PRIMARY_PROVIDER": "groq",
        "LLM_PRIMARY_MODEL": "fake-model",
        "LLM_PRIMARY_INPUT_USD_PER_MTOK": "1",
        "LLM_PRIMARY_OUTPUT_USD_PER_MTOK": "1",
        "MAX_ATTEMPTS": "3",
        "RETRY_WAITS_SECONDS": "0,0",
        "EMBEDDING_MODEL": "fake-embedding",
        # Nothing listens here: a store call that escapes the fakes fails instead of writing.
        "POSTGRES_URL": "postgresql://nobody@127.0.0.1:1/none",
        "QDRANT_URL": "http://127.0.0.1:1",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("LLM_FALLBACK_MODEL", raising=False)

    def refuse(*args: object, **kwargs: object) -> None:
        pytest.fail("a model was called")

    monkeypatch.setattr(client, "PROVIDERS", {"groq": refuse})
    yield repo
    assert sorted((REAL_REPO / "evals/reports").glob("*")) == real_reports, "fake reports are real"


@pytest.fixture
def world(project: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    fake = World(project)
    clean = project / ".doco/clean/trips"
    clean.mkdir(parents=True)
    (clean / "day.parquet").write_bytes(b"clean")
    (project / ".doco/warehouse.duckdb").write_bytes(b"the owner's warehouse")
    (project / ".doco/landing").mkdir()
    (project / ".doco/landing/day.parquet").write_bytes(b"the owner is in the middle of a test")

    class FakeFault:
        def __init__(self, fault: str) -> None:
            self.id = fault

        def apply(self, seed: int) -> FaultApplied:
            return fake.apply(self.id, seed)

        def revert(self) -> None:
            warehouse.restore_landing()

    for name in CATALOG:
        monkeypatch.setitem(FAULTS, name, FakeFault(name))
    replaced: dict[Any, tuple[str, ...]] = {
        pipeline: ("run_once", "reset_all"),
        warehouse: ("landing_schemas", "collect_metrics", "mart_digests"),
        postgres: ("save_run", "attempts", "llm_usage"),
        agent_package: ("heal", "evidence"),
    }
    for module, names in replaced.items():
        for name in names:
            monkeypatch.setattr(module, name, getattr(fake, name), raising=module != agent_package)
    return fake


def run_smoke() -> EvalReport | evaluation.Incomplete:
    return evaluation.run_eval("smoke", "no-rag")


def finished(outcome: EvalReport | evaluation.Incomplete) -> EvalReport:
    assert isinstance(outcome, EvalReport), outcome
    return outcome


def stopped(outcome: EvalReport | evaluation.Incomplete) -> evaluation.Incomplete:
    assert isinstance(outcome, evaluation.Incomplete)
    return outcome


def test_full_dev_run_writes_one_report(world: World) -> None:
    before = world.owner()
    sha, code = git.head_sha(), git.code_id(report.AGENT_PATHS)
    world.undetected = {("F11", 2)}
    world.script[("F01", 4)] = (PR, [validation("passed", tables=WRONG_TABLES)])

    full = finished(evaluation.run_eval("dev", "no-rag"))

    assert sorted((r.fault, r.seed) for r in full.results) == sorted(DEV)
    assert (full.split, full.variant, full.cases, full.model) == ("dev", "no-rag", 37, "fake-model")
    assert (full.git_sha, full.code_id) == (sha, code)
    assert full.settings == {
        "MAX_ATTEMPTS": "3",
        "RETRY_WAITS_SECONDS": "0,0",
        "EMBEDDING_MODEL": "fake-embedding",
    }
    assert full.counts == {
        "fix_rate": (19, 20),
        "wrong_fix_rate": (1, 20),
        "triage_accuracy": (33, 34),
        "silent_recall": (7, 8),
        "false_alarm_rate": (0, 3),
    }
    assert full.metrics.keys() == METRICS
    [path] = world.reports()
    assert path.name[0].isdigit()
    assert path.name.endswith("-dev-no-rag.json")
    assert EvalReport.model_validate_json(path.read_text()).model_dump(mode="json") == (
        full.model_dump(mode="json")
    )
    # The report is the only thing that the owner has afterwards and not before.
    path.unlink()
    path.parent.rmdir()
    assert world.owner() == before


def test_every_case_starts_clean(world: World) -> None:
    """The World checks the files. B01's extra column must not become the next case's diff."""
    world.undetected = {("F04", 1)}

    finished(run_smoke())

    assert world.events.count("reset") == 1
    one_case = ["healthy", "apply", "run", "heal"]
    names = [event.split()[0] for event in world.events if event != "reset"]
    assert names == [*one_case * 2, *one_case[:3], *one_case * 2]
    assert [out.snapshots[0].columns for out in world.runs] == [{"trip_id": "VARCHAR"}] * 5
    assert all(out.metrics for out in world.runs)
    assert len({out.run.id for out in world.runs}) == 5


def test_result_keeps_everything_for_a_later_scoring(world: World) -> None:
    failed = validation("failed", "Binder Error", stage="build")
    world.script[("F02", 2)] = (PR, [failed, validation("passed", tables=WRONG_TABLES)])
    world.before_heal = lambda case: time.sleep(0.05 if case == ("F03", 1) else 0)
    world.undetected = {("F06", 1)}

    full = finished(run_smoke())

    results = {r.fault: r for r in full.results}
    fixed = results["F02"]
    assert (fixed.seed, fixed.details) == (2, {"column": "secret-F02-2"})
    assert (fixed.visibility, fixed.expected_action, fixed.outcome) == ("loud", "fix", PR)
    assert fixed.incident_id is not None
    assert world.incidents[fixed.incident_id] == ("F02", 2)
    assert (fixed.failure_kind, fixed.failed_node) == ("test_failure", "unique_stg_trips_trip_id")
    assert (fixed.tables, fixed.clean_tables) == (WRONG_TABLES, CLEAN_TABLES)
    assert [a["validation"]["status"] for a in fixed.attempts] == ["failed", "passed"]
    assert all({"diagnosis", "patch", "cost_usd"} <= a.keys() for a in fixed.attempts)
    assert fixed.evidence == world.evidence(fixed.incident_id)
    assert fixed.usage == world.llm_usage(fixed.incident_id)
    assert results["F03"].seconds is not None
    assert 0.05 <= results["F03"].seconds < 5
    escalated, missed = results["F07"], results["F06"]
    assert (escalated.outcome, escalated.tables) == (ESCALATED, {})
    assert (missed.visibility, missed.expected_action) == ("silent", "fix")
    nothing = (missed.incident_id, missed.failure_kind, missed.outcome, missed.seconds)
    assert nothing == (None, None, None, None)
    assert (missed.attempts, missed.evidence, missed.tables) == ([], [], {})
    assert missed.usage == LlmUsage(requests=0, input_tokens=0, output_tokens=0, cost_usd=0)


def test_agent_gets_only_the_incident_id(world: World) -> None:
    finished(run_smoke())

    assert len(world.heals) == 5
    for args, options in world.heals:
        assert len(args) == 1
        assert args[0] in world.incidents
        assert options.pop("pr_mode", "local") == "local", "an eval opened a real pull request"
        assert options == {"rag": False}


QUOTA = "groq: Error code: 429 - Rate limit reached for tokens per day"
BUDGET = "propose can cost $0.0100, but $0.9950 of the $1.00 for this day is spent"
FAILED = validation("failed", "Binder Error", stage="build")


@pytest.mark.parametrize(
    ("attempts", "reason"),
    [
        ([validation("not_run", QUOTA)], "429"),
        ([FAILED, validation("not_run", BUDGET)], "for this day is spent"),
        ([validation("passed", "git: cannot write", tables=CLEAN_TABLES)], "cannot write"),
    ],
    ids=["quota", "budget", "opener"],
)
def test_quota_stop_writes_no_report_and_resumes(
    world: World, attempts: list[dict[str, Any]], reason: str
) -> None:
    """The agent escalates, but it was not the agent that failed."""
    before = world.owner()
    world.script[SMOKE[2]] = (ESCALATED, attempts)

    stop = stopped(run_smoke())

    assert (stop.done, sorted(stop.missing)) == (2, sorted(SMOKE[2:]))
    assert reason in stop.reason
    assert world.reports() == []
    assert [(r.fault, r.seed) for r in world.saved()] == SMOKE[:2]
    assert world.healed() == SMOKE[:3], "it went on after the stop"
    assert world.owner() == before

    del world.script[SMOKE[2]]
    world.heals.clear()
    full = finished(run_smoke())

    assert world.healed() == SMOKE[2:]
    assert sorted((r.fault, r.seed) for r in full.results) == sorted(SMOKE)
    assert full.counts["fix_rate"] == (4, 4)
    assert len(world.reports()) == 1


@pytest.mark.parametrize(
    "attempts",
    [
        [validation("not_run")],
        [FAILED] * 3,
        [FAILED, validation("not_run")],
        [validation("failed", "The reply contains no edits", stage="reply")] * 3,
    ],
    ids=["declined", "three-failures", "declined-later", "bad-replies"],
)
def test_agent_that_gives_up_is_a_result(world: World, attempts: list[dict[str, Any]]) -> None:
    """Leaving these out would hide the agent's failures."""
    world.script[("F03", 1)] = (ESCALATED, attempts)

    assert finished(run_smoke()).counts["fix_rate"] == (3, 4)


def test_finished_case_is_not_run_again(world: World) -> None:
    first = finished(run_smoke())
    world.heals.clear()

    second = finished(run_smoke())

    assert world.heals == []
    assert second.counts == first.counts
    assert len(world.saved()) == 5


def change_setting(name: str) -> Callable[[World, pytest.MonkeyPatch], None]:
    return lambda world, patch: patch.setenv(name, "7")


def commit(path: str) -> Callable[[World, pytest.MonkeyPatch], None]:
    return lambda world, patch: void(commit_file(world.repo, path, "other = 2\n"))


def void(_: object) -> None:
    return None


@pytest.mark.parametrize(
    ("change", "starts_fresh"),
    [
        (change_setting("LLM_PRIMARY_MODEL"), True),
        (change_setting("MAX_ATTEMPTS"), True),
        (change_setting("RETRY_WAITS_SECONDS"), True),
        (change_setting("EMBEDDING_MODEL"), True),
        (commit(AGENT_FILE), True),
        (commit("README.md"), False),
        (commit("src/pipelinedoco/evaluation/x.py"), False),
    ],
    ids=["model", "attempts", "waits", "embedding", "agent-code", "docs", "scoring"],
)
def test_other_code_or_model_starts_fresh(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    change: Callable[[World, pytest.MonkeyPatch], None],
    starts_fresh: bool,
) -> None:
    world.script[SMOKE[3]] = (ESCALATED, [validation("not_run", QUOTA)])
    stopped(run_smoke())
    world.script.clear()
    world.heals.clear()

    change(world, monkeypatch)
    full = finished(run_smoke())

    assert world.healed() == (SMOKE if starts_fresh else SMOKE[3:])
    assert full.git_sha == git.head_sha()
    assert full.code_id == git.code_id(report.AGENT_PATHS)


def test_smoke_is_not_reused(world: World) -> None:
    """We would keep a smoke run only when it went well, which would flatter the number."""
    finished(run_smoke())
    world.events.clear()

    finished(evaluation.run_eval("dev", "no-rag"))

    assert len(world.tried()) == 37


def test_agent_code_that_changes_during_a_run_stops_it(world: World) -> None:

    def commit_after_the_second(case: Case) -> None:
        if case == SMOKE[1]:
            commit_file(world.repo, AGENT_FILE, "other = 2\n")

    world.after_heal = commit_after_the_second

    stop = stopped(run_smoke())

    assert world.healed() == SMOKE[:2]
    assert "code" in stop.reason
    assert world.reports() == []


class Crash(BaseException):
    """Not an Exception, like Ctrl+C."""


@pytest.mark.parametrize("error", [Crash("killed"), RuntimeError("a bug")], ids=["ctrl-c", "bug"])
def test_branch_is_removed_also_after_a_crash(world: World, error: BaseException) -> None:
    before = world.owner()

    def crash(case: Case) -> None:
        if case == SMOKE[1]:
            assert refs(world.repo) != before[1], "there is no branch, so this proves nothing"
            raise error

    world.after_heal = crash

    with pytest.raises(type(error)):
        run_smoke()

    assert world.owner() == before
    assert len(world.saved()) == 1

    world.after_heal = lambda case: None
    world.heals.clear()
    finished(run_smoke())
    assert world.healed() == SMOKE[1:]


def test_owner_home_and_checkout_are_unchanged(world: World) -> None:
    """The owner has work in progress, a branch of their own and a healed incident."""
    for path, text in {"README.md": "staged\n", "notes.txt": "mine\n"}.items():
        (world.repo / path).write_text(text)
    run_git(world.repo, "add", "README.md")
    run_git(world.repo, "branch", "doco/heal-0f8fad5b")
    before = world.owner()

    finished(run_smoke())

    [path] = world.reports()
    path.unlink()
    path.parent.rmdir()
    assert world.owner() == before


def test_only_one_eval_at_a_time(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Two would share one warehouse and pay for every case twice."""
    refused = []

    def start_another(case: Case) -> None:
        if refused:
            return
        with monkeypatch.context() as patch:  # as another terminal would
            patch.setenv("DOCO_HOME", str(world.repo / ".doco"))
            with pytest.raises(ValueError, match="eval") as error:
                run_smoke()
        refused.append(error)

    world.before_heal = start_another

    finished(run_smoke())

    assert len(refused) == 1
    assert world.events.count("reset") == 1
    finished(run_smoke())  # the lock is gone


def refuse_mock(world: World, patch: pytest.MonkeyPatch) -> None:
    patch.setenv("LLM_MODE", "mock")


def leave_a_change(world: World, patch: pytest.MonkeyPatch) -> None:
    (world.repo / AGENT_FILE).write_text("not committed\n")


def break_the_reset(world: World, patch: pytest.MonkeyPatch) -> None:
    world.reset_status = RunStatus.INCIDENT


@pytest.mark.parametrize(
    ("prepare", "named"),
    [(refuse_mock, "LLM_MODE"), (leave_a_change, AGENT_FILE), (break_the_reset, "healthy")],
    ids=["mock", "uncommitted", "broken-reset"],
)
def test_eval_refuses_to_start(
    world: World,
    monkeypatch: pytest.MonkeyPatch,
    prepare: Callable[[World, pytest.MonkeyPatch], None],
    named: str,
) -> None:
    prepare(world, monkeypatch)
    before = world.owner()

    with pytest.raises(ValueError, match=named):
        run_smoke()

    assert (world.tried(), world.heals, world.reports()) == ([], [], [])
    assert world.owner() == before


def test_rag_without_a_knowledge_base_never_runs_as_no_rag(world: World) -> None:
    with pytest.raises((ValueError, RuntimeError), match="knowledge base"):
        evaluation.run_eval("smoke", "rag")

    assert (world.heals, world.reports()) == ([], [])


def test_rag_flag_and_evidence_survive_in_the_checkpoint(
    healing: Healing,  # noqa: F811
    store: Store,  # noqa: F811
) -> None:
    agent_package.heal(INCIDENT_ID, rag=False)

    config: Any = {"configurable": {"thread_id": INCIDENT_ID}}
    assert graph.build_graph(store.saver).get_state(config).values["rag"] is False
    evidence = agent_package.evidence(INCIDENT_ID)
    assert all(isinstance(item, Evidence) for item in evidence)
    assert {item.tool: item.content for item in evidence} == healing.agent.outputs


# Reports


def test_agent_code_is_everything_that_decides_a_result() -> None:
    package = REAL_REPO / "src/pipelinedoco"
    folders = {p.name for p in package.iterdir() if p.is_dir() and p.name != "__pycache__"}
    needed = {f"src/pipelinedoco/{name}" for name in folders - {"evaluation", "entrypoints"}}

    paths = set(report.AGENT_PATHS)
    runs_a_case = "src/pipelinedoco/evaluation/__init__.py"
    assert {runs_a_case, "src/pipelinedoco/triage"} <= paths

    assert needed | {"src/pipelinedoco/pipeline.py", "pipeline", "knowledge", CATALOG_FILE} <= paths
    # A corrected score must not need a new paid run.
    others = ("evaluation", "entrypoints", "docs", "tests", "evals/reports")
    assert not [path for path in paths - {runs_a_case} if any(other in path for other in others)]


def test_running_a_case_counts_as_agent_code(project: Path) -> None:
    save(project, "rag")
    commit_file(project, "src/pipelinedoco/evaluation/__init__.py", "another way to run it\n")
    assert_no_number(show_report())


def test_report_hides_the_user_name(project: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOGNAME", "ada")
    monkeypatch.setenv("HOME", "/srv/people/a.l")
    lock = "Conflicting lock in /srv/people/a.l/x.duckdb (PID 7) by user ada. See /home/ada/y"
    clean = "Conflicting lock in <user>/x.duckdb (PID 7) by user <user>. See /home/<user>/y"
    case = result("F12", 1, RETRIED).model_copy(
        update={
            "details": {"error": lock},
            "attempts": [{"diagnosis": {"cause": lock}, "validation": {"errors": [lock]}}],
            "evidence": [Evidence(id="E1", tool="get_run_log", content=f"{lock} Canada")],
        }
    )
    full = EvalReport.model_validate_json(save(project, "rag").read_text())

    path = report.save(full.model_copy(update={"results": [case]}))

    text = path.read_text()
    assert "a.l" not in text
    [saved] = EvalReport.model_validate_json(text).results
    assert saved.details == {"error": clean}
    assert saved.attempts == [{"diagnosis": {"cause": clean}, "validation": {"errors": [clean]}}]
    assert saved.evidence[0].content == f"{clean} Canada"
    assert saved.seconds == case.seconds


def save(
    root: Path,
    variant: str,
    *,
    split: str = "dev",
    ran: list[Case] = DEV,
    stamp: str = "20261229T120000Z",
    fixed: int = 15,
    **changes: object,
) -> Path:
    """A report where the first `fixed` cases to fix are right. Its stored metrics are lies."""
    results = []
    for fault, seed in ran:
        action = CATALOG[fault]["action"]
        if action == "fix":
            good = sum(r.expected_action == "fix" for r in results) < fixed
            results.append(
                result(fault, seed, PR if good else ESCALATED, tables=CLEAN_TABLES, seconds=9)
            )
        else:
            outcome = {"retry": RETRIED, "escalate": ESCALATED, "no_action": None}[action]
            results.append(result(fault, seed, outcome, seconds=9 if outcome else None))
    saved = {
        "git_sha": git.head_sha(),
        "code_id": git.code_id(report.AGENT_PATHS),
        "split": split,
        "variant": variant,
        "model": "fake-model",
        "settings": {"MAX_ATTEMPTS": "3"},
        "cases": len(ran),
        "metrics": dict.fromkeys(METRICS, 0.987),
        "counts": {name: (987, 1000) for name in RATES},
        "results": [r.model_dump(mode="json") for r in results],
    } | changes
    folder = root / "evals/reports"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{stamp}-{split}-{variant}.json"
    path.write_text(EvalReport.model_validate(saved).model_dump_json())
    return path


def test_latest_goes_by_the_name_and_the_variant(project: Path) -> None:
    assert report.latest("dev", "rag") is None
    newest = save(project, "rag", stamp="20261230T090000Z", fixed=11)
    # Written later, as after a git checkout.
    save(project, "rag", stamp="20261229T230000Z")
    save(project, "no-rag", stamp="20261231T000000Z")
    save(project, "rag", split="smoke", ran=SMOKE, stamp="20261231T000000Z")

    found = report.latest("dev", "rag")

    assert found is not None
    path, saved = found
    assert path == newest
    assert (saved.split, saved.variant, saved.cases) == ("dev", "rag", 37)


def doco(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["eval", *arguments, "--json"])


def show_report(*options: str) -> Result:
    return doco(
        *("report", "--latest", "--split", "dev", "--variant", "rag"),
        *("--max-stale-commits", "0", *options),
    )


def assert_no_number(shown: Result) -> None:
    assert shown.exit_code == 1, shown.output
    assert isinstance(shown.exception, SystemExit), shown.exception
    assert not [name for name in METRICS if name in shown.output]


def test_eval_report_scores_the_saved_results_again(project: Path) -> None:
    save(project, "rag")

    shown = show_report()

    assert shown.exit_code == 0, shown.stderr
    printed = json.loads(shown.stdout)
    assert "results" not in printed
    assert (printed["cases"], printed["split"], printed["variant"]) == (37, "dev", "rag")
    assert printed["metrics"]["fix_rate"] == 0.75
    assert printed["counts"]["fix_rate"] == [15, 20]
    assert printed["metrics"]["wrong_fix_rate"] == 0
    assert "0.987" not in shown.stdout


def test_eval_report_becomes_stale_with_the_agent_code(project: Path) -> None:
    save(project, "rag")
    commit_file(project, "README.md", "new text\n")
    commit_file(project, "src/pipelinedoco/evaluation/x.py", "a corrected score\n")
    assert show_report().exit_code == 0

    commit_file(project, AGENT_FILE, "other = 2\n")

    assert_no_number(show_report())
    assert show_report("--max-stale-commits", "1").exit_code == 0

    (project / AGENT_FILE).write_text("not committed\n")
    assert_no_number(show_report("--max-stale-commits", "1"))


@pytest.mark.parametrize(
    ("cases", "changes"),
    [
        (DEV[:-1], {}),
        (DEV[:-1], {"cases": 37}),
        ([*DEV[:-1], DEV[0]], {}),
        (SMOKE, {}),
        (None, {}),
    ],
    ids=["36-cases", "says-37", "one-twice", "smoke", "missing"],
)
def test_eval_report_needs_every_case(
    project: Path, cases: list[Case] | None, changes: dict[str, object]
) -> None:
    if cases:
        save(project, "rag", ran=cases, **changes)

    assert_no_number(show_report())


def compare(b: str = "no-rag") -> Result:
    return doco("compare", "--a", "rag", "--b", b, "--split", "dev")


def test_compare_two_full_reports(project: Path) -> None:
    save(project, "rag", fixed=16)
    save(project, "no-rag", fixed=12)

    shown = compare()

    assert shown.exit_code == 0, shown.stderr
    printed = json.loads(shown.stdout)
    assert printed.keys() == {"comparable", "split", "cases", "rag", "no-rag"}
    assert printed["cases"] == 37
    assert (printed["comparable"], printed["split"]) == (True, "dev")
    assert printed["rag"]["metrics"]["fix_rate"] == 0.8
    assert printed["no-rag"]["metrics"]["fix_rate"] == 0.6
    assert printed["rag"]["counts"]["fix_rate"] == [16, 20]
    assert printed["no-rag"]["counts"]["fix_rate"] == [12, 20]
    assert "0.987" not in shown.stdout
    assert report.compare("rag", "no-rag", "dev") is not None


def test_compare_says_how_small_the_split_is(project: Path) -> None:
    for variant in ("rag", "no-rag"):
        save(project, variant, split="selected", ran=evaluation.load_cases("selected"))

    shown = doco("compare", "--a", "rag", "--b", "no-rag", "--split", "selected")

    assert shown.exit_code == 0, shown.stderr
    printed = json.loads(shown.stdout)
    assert printed["cases"] == 13
    assert printed["note"] == "13 cases, about one per fault type: one case is noise"


@pytest.mark.parametrize("split", ["holdout", "selected"])
def test_smoke_never_replaces_another_split(split: str) -> None:
    refused = doco("--split", split, "--smoke")
    assert refused.exit_code == 1  # 2 means an incident
    assert "only dev cases" in refused.output


def spoil_nothing_saved(root: Path) -> None:
    (root / "evals/reports/20261229T120000Z-dev-no-rag.json").unlink()


def spoil_only_smoke(root: Path) -> None:
    spoil_nothing_saved(root)
    save(root, "no-rag", split="smoke", ran=SMOKE)


def spoil_code(root: Path) -> None:
    """The code changed after the first report, and the second one was made with the new code."""
    commit_file(root, AGENT_FILE, "other = 2\n")
    save(root, "no-rag")


def spoil_both_stale(root: Path) -> None:
    commit_file(root, AGENT_FILE, "other = 2\n")


@pytest.mark.parametrize(
    ("spoil", "named"),
    [
        (spoil_nothing_saved, "no-rag"),
        (spoil_only_smoke, "no-rag"),
        (lambda root: void(save(root, "no-rag", ran=DEV[:-1])), "36"),
        (lambda root: void(save(root, "no-rag", ran=[*DEV[:-1], DEV[0]])), "no-rag"),
        (spoil_code, "code"),
        (lambda root: void(save(root, "no-rag", code_id="0" * 64)), "code"),
        (spoil_both_stale, "code"),
        (lambda root: void((root / AGENT_FILE).write_text("not committed\n")), AGENT_FILE),
        (lambda root: void(save(root, "no-rag", model="other-model")), "other-model"),
        (lambda root: void(save(root, "no-rag", settings={"MAX_ATTEMPTS": "5"})), "MAX_ATTEMPTS"),
    ],
    ids=[
        "missing",
        "smoke",
        "incomplete",
        "one-case-twice",
        "other-code",
        "other-code-id",
        "both-stale",
        "uncommitted",
        "other-model",
        "other-settings",
    ],
)
def test_compare_refuses(project: Path, spoil: Callable[[Path], None], named: str) -> None:
    save(project, "rag")
    save(project, "no-rag")
    spoil(project)

    shown = compare()

    assert_no_number(shown)
    printed = json.loads(shown.stdout)
    assert printed.keys() == {"comparable", "problems"}
    assert printed["comparable"] is False
    assert named in "\n".join(printed["problems"])
    with pytest.raises(report.NotComparable) as error:
        report.compare("rag", "no-rag", "dev")
    assert error.value.problems == printed["problems"]


# The command


def test_doco_eval_prints_the_report(world: World) -> None:
    done = doco("--split", "dev", "--smoke", "--no-rag")

    assert done.exit_code == 0, done.stderr
    printed = json.loads(done.stdout)
    assert (printed["split"], printed["variant"], printed["cases"]) == ("smoke", "no-rag", 5)
    assert printed["metrics"]["fix_rate"] == 1
    assert "results" not in printed


def test_doco_eval_says_what_is_missing(world: World) -> None:
    world.script[SMOKE[1]] = (ESCALATED, [validation("not_run", QUOTA)])

    done = doco("--split", "dev", "--smoke", "--no-rag")

    assert_no_number(done)
    printed = json.loads(done.stdout)
    assert printed.keys() == {"status", "done", "missing", "reason"}
    assert (printed["status"], printed["done"]) == ("incomplete", 1)
    assert [tuple(case) for case in printed["missing"]] == SMOKE[1:]
    assert "429" in printed["reason"]


def test_doco_eval_refuses_mock_mode_in_one_line(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LLM_MODE", "mock")

    done = doco("--split", "dev", "--no-rag")

    assert_no_number(done)
    assert done.stdout == ""
    [line] = done.stderr.splitlines()
    assert "LLM_MODE" in line


def test_counts_of_the_catalog_fit_the_split() -> None:
    """If the owner changes the catalog, the numbers in this file have to follow."""
    actions = Counter(CATALOG[fault]["action"] for fault, _ in DEV)
    assert actions == {"fix": 20, "retry": 4, "escalate": 10, "no_action": 3}
