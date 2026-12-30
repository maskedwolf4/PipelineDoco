"""Runs the agent on every case of a split, one after another, in a home of its own."""

import fcntl
import hashlib
import json
import os
import shutil
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

from pipelinedoco import agent, knowledge, pipeline, triage
from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import (
    CaseResult,
    EvalReport,
    Evidence,
    LlmUsage,
    Outcome,
    Run,
    RunOutput,
    RunStatus,
    Split,
    ValidationResult,
    Variant,
)
from pipelinedoco.evaluation import report
from pipelinedoco.evaluation.report import AGENT_PATHS, Case
from pipelinedoco.evaluation.report import load_cases as load_cases
from pipelinedoco.faults import FAULTS

SETTINGS = ("MAX_ATTEMPTS", "RETRY_WAITS_SECONDS", "EMBEDDING_MODEL", "LLM_FALLBACK_MODEL")


class Incomplete(NamedTuple):
    """The eval stopped early. The finished cases are kept for the next run."""

    done: int
    missing: list[Case]
    reason: str


def run_eval(split: Split, variant: Variant) -> EvalReport | Incomplete:
    """Run the cases that have no result yet. Writes a report only when every case has one.

    Raises ValueError or LlmError when it cannot start.
    """
    _require_ready(variant)
    cases = load_cases(split)
    sha, code = git.head_sha(), git.code_id(AGENT_PATHS)
    model = os.environ.get("LLM_PRIMARY_MODEL", "")
    settings = {name: os.environ[name] for name in SETTINGS if os.environ.get(name)}
    settings |= triage.settings()
    # Results that were measured in another way are never mixed.
    key = hashlib.sha256(json.dumps([code, variant, split, model, settings]).encode()).hexdigest()

    with _eval_home() as home:
        path = home / f"{key}.jsonl"
        done = _finished(path)
        clean = _clean_warehouse(home)
        for case in cases:
            if case in done:
                continue
            reason = _search_problem(variant)
            if not reason:
                result = _run_case(case, variant, clean)
                # Checked after the case, so that no result of two code versions is ever kept.
                reason = (
                    _not_measured(result)
                    or _without_documents(result, variant)
                    or _code_change(code)
                )
            if reason:
                return Incomplete(len(done), [c for c in cases if c not in done], reason)
            _append(path, result)
            done[case] = result
            _print_progress(f"{len(done)}/{len(cases)}", result)

    results = [done[case] for case in cases]
    metrics, counts = report.score(results)
    full = EvalReport(
        git_sha=sha,
        code_id=code,
        split=split,
        variant=variant,
        model=model,
        settings=settings,
        cases=len(results),
        metrics=metrics,
        counts=counts,
        results=results,
    )
    print(f"Saved {report.save(full)}", file=sys.stderr)
    return full


def _require_ready(variant: Variant) -> None:
    if client.mode() != "live":
        raise ValueError("An eval needs LLM_MODE=live, because mock replies measure nothing")
    if changed := git.uncommitted(AGENT_PATHS):
        raise ValueError(f"Commit the agent's code before an eval: {', '.join(changed)}")
    if problem := _search_problem(variant):
        raise ValueError(problem)


@contextmanager
def _eval_home() -> Iterator[Path]:
    """Use .doco/eval instead of the owner's work folder, for one eval at a time."""
    owner = warehouse.doco_home().absolute()
    home = owner / "eval"
    home.mkdir(parents=True, exist_ok=True)
    with (home / "lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("Another eval is running, wait until it ends") from None
        if (owner / "clean").is_dir():  # saves the download and the sampling
            shutil.copytree(owner / "clean", home / "clean", dirs_exist_ok=True)
        before = os.environ.get("DOCO_HOME")
        os.environ["DOCO_HOME"] = str(home)
        try:
            yield home
        finally:
            if before is None:
                del os.environ["DOCO_HOME"]
            else:
                os.environ["DOCO_HOME"] = before


def _finished(path: Path) -> dict[Case, CaseResult]:
    """The saved results. A last line that a power cut left half-written is removed."""
    if not path.exists():
        return {}
    text = path.read_bytes()
    whole = text[: text.rfind(b"\n") + 1]
    os.truncate(path, len(whole))
    results = map(CaseResult.model_validate_json, whole.splitlines())
    return {(result.fault, result.seed): result for result in results}


def _append(path: Path, result: CaseResult) -> None:
    with path.open("a") as file:
        file.write(result.model_dump_json() + "\n")
        file.flush()
        os.fsync(file.fileno())


def _clean_warehouse(home: Path) -> Path:
    """Build the clean warehouse once. Every case starts from a copy of it."""
    if pipeline.reset_all().status != RunStatus.HEALTHY:
        raise ValueError("The clean data did not give a healthy run")
    return Path(shutil.copyfile(home / "warehouse.duckdb", home / "clean.duckdb"))


def _run_case(case: Case, variant: Variant, clean: Path) -> CaseResult:
    fault, seed = case
    db_path = warehouse.doco_home() / "warehouse.duckdb"
    warehouse.restore_landing()
    # Deleted, not overwritten: a process of the last case may still hold a lock on the old file.
    for path in (db_path, db_path.with_name("warehouse.duckdb.wal")):
        path.unlink(missing_ok=True)
    shutil.copyfile(clean, db_path)
    _save_healthy_run(clean)

    applied = FAULTS[fault].apply(seed)
    _, incident = pipeline.run_once()
    outcome, seconds = None, None
    attempts: list[dict[str, object]] = []
    evidence: list[Evidence] = []
    usage = LlmUsage(requests=0, input_tokens=0, output_tokens=0, cost_usd=0)
    if incident:
        started = time.monotonic()
        try:
            # Only the ID: the agent must find out by itself what broke.
            outcome = agent.heal(incident.id, rag=variant == "rag").outcome
        finally:
            git.delete_heal_branch(incident.id)
        seconds = time.monotonic() - started
        attempts = postgres.attempts(incident.id)
        evidence = agent.evidence(incident.id)
        usage = postgres.llm_usage(incident.id)

    expected = report.load_catalog()[fault]
    opened = outcome == Outcome.PR_OPENED
    return CaseResult(
        fault=fault,
        seed=seed,
        details=applied.details,
        visibility=expected["visibility"],
        expected_action=expected["action"],
        incident_id=incident.id if incident else None,
        failure_kind=incident.failure_kind if incident else None,
        failed_node=incident.failed_node if incident else None,
        outcome=outcome,
        tables=_validation(attempts[-1]).tables if opened else {},
        clean_tables=warehouse.mart_digests(clean),
        attempts=attempts,
        evidence=evidence,
        usage=usage,
        seconds=seconds,
        finished_at=datetime.now(UTC),
    )


def _save_healthy_run(clean: Path) -> None:
    """A fresh baseline, so that nothing of the last case shows up as a change in this one."""
    now = datetime.now(UTC)
    run = Run(
        id=str(uuid4()),
        target="duckdb",
        started_at=now,
        finished_at=now,
        status=RunStatus.HEALTHY,
        git_sha=git.head_sha(),
    )
    snapshots = warehouse.landing_schemas(run.id)
    metrics = warehouse.collect_metrics(clean, run.id)
    postgres.save_run(RunOutput(run=run, snapshots=snapshots, metrics=metrics, failures=[]), None)


def _validation(attempt: dict[str, object]) -> ValidationResult:
    return ValidationResult.model_validate(attempt["validation"])


def _not_measured(result: CaseResult) -> str | None:
    """Why something else than the agent ended the healing: the budget, a provider or git."""
    if not result.attempts:
        return None
    last = _validation(result.attempts[-1])
    return "; ".join(last.errors) if last.status != "failed" and last.errors else None


def _search_problem(variant: Variant) -> str | None:
    """The agent goes on without documents, and its result would count as one with them."""
    if variant == "rag":
        try:
            knowledge.search("a test failed")
        except (ValueError, RuntimeError, OSError) as exc:
            return f"The knowledge base cannot be searched: {exc}"
    return None


def _without_documents(result: CaseResult, variant: Variant) -> str | None:
    if variant == "no-rag" or not result.incident_id:
        return None
    if any(item.tool == "search_knowledge" for item in result.evidence):
        return None
    return "The search in the knowledge base failed during the case"


def _code_change(code: str) -> str | None:
    if git.code_id(AGENT_PATHS) == code and not git.uncommitted(AGENT_PATHS):
        return None
    return "The agent's code changed during the eval"


def _print_progress(number: str, result: CaseResult) -> None:
    print(
        f"{number} {result.fault} seed {result.seed}: {result.outcome or 'no incident'}, "
        f"{'correct' if report.is_correct(result) else 'not correct'}, "
        f"{result.usage.requests} requests, {result.seconds or 0:.0f} s",
        file=sys.stderr,
        flush=True,
    )
