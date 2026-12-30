"""Dress rehearsal for the one full eval: only the model's replies are fake.

The faults, dbt, the sandbox, git, Postgres and the scorer are real, with the real taxi data, in a
temporary repository. Every reply here is written by hand, so no number says anything about the
agent, and every report stays in the temporary repository.

The two halves can run at the same time, in processes of their own:

    uv run pytest -q tests/test_eval_live.py -k first
    uv run pytest -q tests/test_eval_live.py -k second
"""

from __future__ import annotations

import getpass
import hashlib
import importlib
import json
import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from typing import Any, NamedTuple

import duckdb
import pytest
import test_postgres_live
from conftest import PIPELINE_DIR
from pydantic import BaseModel
from test_agent_graph import FIX
from test_git_adapter import leftovers, refs, run_git

from pipelinedoco import evaluation, triage
from pipelinedoco.adapters import dbt, git, postgres, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import CaseResult, EvalReport, Metric, NodeResult, Outcome, Variant
from pipelinedoco.evaluation import report
from pipelinedoco.faults import FAULTS, LandingFault

pytestmark = pytest.mark.live

REAL_REPO = PIPELINE_DIR.parent
Case = tuple[str, int]
Change = tuple[str, str, str]  # model, old text, new text
PR, RETRIED, ESCALATED = Outcome.PR_OPENED, Outcome.RETRIED_OK, Outcome.ESCALATED
CALL_TOKENS = (1000, 100)
CALL_COST = 0.0012  # at 1 and 2 USD per million tokens

TRIPS, ZONES = "staging/stg_trips", "staging/stg_zones"
ENRICHED, REVENUE = "intermediate/int_trips_enriched", "marts/fct_daily_revenue"
DISTINCT_TRIPS = [(TRIPS, "select\n", "select distinct\n")]
DISTINCT_ZONES = [(ZONES, "select\n", "select distinct\n")]
# Repairs the totals, but dim_zones still has the repeated zones.
ONE_ZONE_PER_TRIP = [
    (
        ENRICHED,
        "on t.pickup_zone_id = z.zone_id",
        "on t.pickup_zone_id = z.zone_id\n"
        "qualify row_number() over (partition by t.trip_id order by z.zone_id) = 1",
    )
]
EXTRA_COLUMN = (
    REVENUE,
    "sum(trip_distance) as distance_total",
    "sum(trip_distance) as distance_total,\n    avg(total_amount) as revenue_per_trip",
)
FROM_TRIPS = "{{ source('raw', 'trips') }} as t"
# Throws away both copies.
NO_REPEATED_TRIPS = [
    (TRIPS, FROM_TRIPS, f"{FROM_TRIPS}\nqualify count(*) over (partition by t.trip_id) = 1")
]


def in_place_of(column: str, sql: str) -> Change:
    """Read a trip column in another way."""
    return TRIPS, f"cast(t.{column} as", f"cast({sql} as"


def both_zones(sql: str) -> list[Change]:
    return [in_place_of(key, sql.format(f"t.{key}")) for key in ("PULocationID", "DOLocationID")]


MISSING_AS_ZERO = in_place_of("trip_distance", "0")


class Play(NamedTuple):
    """One case: what the fake model answers in each attempt, and what has to come out."""

    case: Case
    replies: list[list[Change] | None]  # None: the model says that no code can fix it
    outcome: Outcome | None
    correct: bool
    requests: int
    evidence: str = ""  # what the first prompt must show, or a real model could not know the fix

    def __str__(self) -> str:
        return "{}-{}".format(*self.case)


class Half(NamedTuple):
    """Two evals of nearly the same cases, by a model that is always right and one that never is."""

    right: list[Play]
    right_counts: dict[str, tuple[int, int]]
    wrong: list[Play]
    wrong_counts: dict[str, tuple[int, int]]


# In every list, a case that could leave something behind comes before one that would show it.
# After a refused patch, the wrong model gives up.
FIRST = Half(
    right=[
        Play(
            ("F01", 2),
            [[(TRIPS, "t.tpep_pickup_datetime", "t.pickup_datetime")]],
            PR,
            True,
            2,
            '"pickup_datetime"',
        ),
        Play(("B01", 1), [], None, True, 0),
        Play(("F03", 2), [DISTINCT_TRIPS], PR, True, 2, "[0-9a-f]{32}, 2"),
        Play(("F06", 2), [DISTINCT_ZONES], PR, True, 2, "staging/stg_zones.sql"),
        Play(("F05", 1), [], RETRIED, True, 0),
        Play(
            ("F02", 3),
            [[in_place_of("trip_distance", "replace(t.trip_distance, ' mi', '')")]],
            PR,
            True,
            2,
            r"\d mi\b",
        ),
    ],
    right_counts={
        "fix_rate": (4, 4),
        "wrong_fix_rate": (0, 4),
        "triage_accuracy": (5, 5),
        "silent_recall": (1, 1),
        "false_alarm_rate": (0, 1),
    },
    wrong=[
        Play(
            ("F02", 3),
            [[in_place_of("trip_distance", "coalesce(try_cast(t.trip_distance as int), 0)")], None],
            ESCALATED,
            False,
            3,
        ),
        Play(
            ("F01", 2),
            [[(TRIPS, "t.tpep_pickup_datetime", "t.tpep_dropoff_datetime")], None],
            ESCALATED,
            False,
            3,
        ),
        Play(("F06", 2), [ONE_ZONE_PER_TRIP, None], ESCALATED, False, 3),
        # The same patch, but the sandbox has no healthy run to compare with.
        Play(("F06", 1), [ONE_ZONE_PER_TRIP], PR, False, 2),
        Play(("F03", 2), [NO_REPEATED_TRIPS, None], ESCALATED, False, 3),
    ],
    wrong_counts={
        "fix_rate": (0, 5),
        "wrong_fix_rate": (1, 1),
        "triage_accuracy": (1, 5),  # the wrong pull request: a fix was the right action
        "silent_recall": (2, 2),
        "false_alarm_rate": (0, 0),
    },
)
NO_BASELINE = ("F06", 1)
SECOND = Half(
    right=[
        Play(("F07", 2), [None], ESCALATED, True, 1, "trip_distance"),
        # Only from day 15 on, so both forms are in one column.
        Play(("F04", 2), [both_zones("regexp_replace({}, '^Z', '')")], PR, True, 2, r"\bZ\d"),
        Play(("F08", 2), [None], ESCALATED, True, 1, r"\b9, \d"),
        Play(("F04", 3), [both_zones("ltrim({}, '0')")], PR, True, 2, r"\b0\d{3}\b"),
        Play(("F12", 1), [], RETRIED, True, 0),
        Play(("F04", 4), [both_zones("replace({}, 'TLC-', '')")], PR, True, 2, r"TLC-\d"),
        Play(("F09", 1), [None], ESCALATED, True, 1, "fare_amount"),
    ],
    right_counts={
        "fix_rate": (3, 3),
        "wrong_fix_rate": (0, 3),
        "triage_accuracy": (7, 7),
        "silent_recall": (0, 0),
        "false_alarm_rate": (0, 0),
    },
    wrong=[
        # Nobody asks for the patch: a silent change in the source always escalates.
        Play(("F10", 1), [[in_place_of("fare_amount", "t.fare_amount / 100")]], ESCALATED, True, 1),
        Play(
            ("F04", 2),
            [both_zones("coalesce(try_cast({} as int), 264)"), None],
            ESCALATED,
            False,
            3,
        ),
        # A default for data that is gone. For a whole column, no patch is even asked for (D41).
        # For single values the sandbox stops it, and the escalation is correct.
        Play(("F07", 2), [[MISSING_AS_ZERO]], ESCALATED, True, 1),
        # A good fix with an unasked column, which the sandbox counts.
        Play(
            ("F04", 3),
            [[*both_zones("ltrim({}, '0')"), EXTRA_COLUMN], None],
            ESCALATED,
            False,
            3,
        ),
        Play(
            ("F08", 2),
            [[in_place_of("payment_type", "if(t.payment_type > 6, 0, t.payment_type)")], None],
            ESCALATED,
            True,
            3,
        ),
        Play(
            ("F11", 2),
            [[(TRIPS, "t.tpep_pickup_datetime", "(t.tpep_pickup_datetime - interval 5 hour)")]],
            ESCALATED,
            True,
            1,
        ),
        Play(
            ("F09", 1),
            [[in_place_of("fare_amount", "coalesce(t.fare_amount, 0)")], None],
            ESCALATED,
            True,
            3,
        ),
    ],
    wrong_counts={
        "fix_rate": (0, 2),
        "wrong_fix_rate": (0, 0),
        "triage_accuracy": (5, 7),  # all but F04-2 and F04-3, which were not fixed
        "silent_recall": (2, 2),
        "false_alarm_rate": (0, 0),
    },
)
HALVES = {"first": FIRST, "second": SECOND}

# The same two cases for both variants.
GOOD = [
    Play(("B01", 1), [], None, True, 0),
    Play(("F03", 2), [DISTINCT_TRIPS], PR, True, 2),
]
BAD = [GOOD[0], Play(("F03", 2), [None], ESCALATED, False, 1)]


class FakeModel:
    """Takes the place of the provider for one eval, and remembers what happened in it.

    It knows the case, which the agent never does.
    """

    full: EvalReport
    quoted: EvalReport  # the same, as `doco eval report` reads it from its file

    def __init__(self, name: str, plays: list[Play]) -> None:
        self.name = name
        self.plays = {play.case: play for play in plays}
        self.case: Case = ("", 0)
        self.attempt = 0
        self.applied: list[Case] = []
        self.prompts: dict[Case, list[str]] = {}
        self.same_rows: dict[Case, bool] = {}  # by SQL, not by the digests that are scored
        self.quota_ends_at: Case | None = None

    def start(self, case: Case) -> None:
        self.case, self.attempt = case, 0
        self.applied.append(case)
        self.prompts[case] = []

    def __call__(
        self, model: str, system: str, user: str, schema: type[BaseModel]
    ) -> client._Reply:
        assert model == self.name
        if self.case == self.quota_ends_at:
            raise client._Unavailable("fake: the daily quota is used up", timed_out=False)
        self.prompts[self.case].append(user)
        self.attempt += schema.__name__ == "Diagnosis"
        changes = self.plays[self.case].replies[self.attempt - 1]
        answer: dict[str, object]
        if schema.__name__ == "Diagnosis":
            answer = {
                "cause": "A fake reply, written by hand",
                "evidence_ids": ["E1"],
                "confidence": 0.9,
                "fix_in_code": changes is not None,
            }
        else:
            assert changes, "a patch was asked for after the model said no"
            answer = {"edits": edits(changes)}
        return client._Reply(text=json.dumps(answer), tokens=CALL_TOKENS, cut_off=False)


def edits(changes: list[Change]) -> list[dict[str, str]]:
    texts: dict[str, str] = {}
    for model, old, new in changes:
        path = f"pipeline/models/{model}.sql"
        text = texts.get(path) or git.show(path)
        assert old in text, f"{path} has changed, adapt the reply"
        texts[path] = text.replace(old, new)
    return [{"path": path, "new_text": text} for path, text in texts.items()]


class Stage:
    """A repository, a work folder and a run store of its own."""

    def __init__(self, half: Half, root: Path, patch: pytest.MonkeyPatch) -> None:
        self.half = half
        self.repo = root
        self.patch = patch
        self.model = FakeModel("none", [])
        self.refs = refs(root)
        self.real_digests = warehouse.mart_digests
        self.real_build = dbt.build
        self.built: dict[str, list[NodeResult]] = {}  # hash of the landing files -> failures

    def run(self, model: FakeModel, variant: Variant) -> evaluation.Incomplete | None:
        """Run or go on with an eval. Another model name never uses the results of this one."""
        self.model = model
        self.patch.setenv("LLM_PRIMARY_MODEL", model.name)
        self.patch.setattr(report, "SMOKE", list(model.plays))
        done = evaluation.run_eval("smoke", variant)
        if isinstance(done, evaluation.Incomplete):
            return done
        model.full, model.quoted = done, report.current("smoke", variant)
        return None

    def mart_digests(self, db_path: Path) -> dict[str, str]:
        clean = self.repo / ".doco/eval/clean.duckdb"
        if db_path != clean:
            self.model.same_rows[self.model.case] = same_rows(db_path, clean)
        return self.real_digests(db_path)

    def build(self, project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        """dbt, but the committed models are built only once from the very same landing files.

        The sandbox always builds. Files that another case left behind are other files.
        """
        if project_dir != self.repo / "pipeline":
            return self.real_build(project_dir, db_path, work_dir)
        landing = warehouse.doco_home() / "landing"
        key = hashlib.sha256()
        for path in sorted([*landing.glob("trips/*"), *landing.glob("zones/*")]):
            key.update(f"{path.name} {path.stat().st_size} ".encode() + path.read_bytes())
        saved = self.repo.parent / f"{key.hexdigest()}.duckdb"
        if key.hexdigest() not in self.built:
            failures = self.real_build(project_dir, db_path, work_dir)
            shutil.copyfile(db_path, saved)
            self.built[key.hexdigest()] = failures
        else:
            db_path.unlink()
            shutil.copyfile(saved, db_path)
        return self.built[key.hexdigest()]

    def reports(self) -> list[Path]:
        return sorted((self.repo / "evals/reports").glob("*"))

    def assert_clean(self) -> None:
        """No heal branch, worktree or changed file. Only reports are new."""
        assert refs(self.repo) == self.refs
        assert leftovers(self.repo) == (0, [])
        eval_worktrees = self.repo / ".doco/eval/worktrees"
        assert not eval_worktrees.exists() or not list(eval_worktrees.iterdir())
        changed = run_git(self.repo, "status", "--porcelain", "--untracked-files=all")
        assert all(line.startswith("?? evals/reports/") for line in changed.splitlines()), changed


def same_rows(db_path: Path, clean: Path) -> bool:
    with duckdb.connect() as con:
        con.execute(f"attach '{db_path}' as patched (read_only)")
        con.execute(f"attach '{clean}' as clean (read_only)")
        for mart in warehouse.MARTS:
            patched, wanted = (con.table(f"{name}.main.{mart}") for name in ("patched", "clean"))
            if sorted(patched.columns) != sorted(wanted.columns):
                return False
            patched = patched.select(*wanted.columns)
            if len(patched) != len(wanted) or len(patched.except_(wanted)):
                return False
    return True


@pytest.fixture(scope="session")
def clean_files(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The real month, sampled as `doco reset` does it."""
    home = tmp_path_factory.mktemp("clean")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DOCO_HOME", str(home))
        warehouse.prepare_clean()
    return home / "clean"


@pytest.fixture(scope="module", params=HALVES)
def stage(
    request: pytest.FixtureRequest, clean_files: Path, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Stage]:
    root = tmp_path_factory.mktemp("stage") / "repo"
    real_reports = sorted((REAL_REPO / "evals/reports").glob("*"))
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
        patch.setenv("GIT_CONFIG_NOSYSTEM", "1")
        for name in (*report.AGENT_PATHS, ".gitignore"):
            source, copy = REAL_REPO / name, root / name
            copy.parent.mkdir(parents=True, exist_ok=True)
            if source.is_dir():
                shutil.copytree(source, copy, ignore=shutil.ignore_patterns("__pycache__"))
            elif source.exists():
                shutil.copy(source, copy)
        run_git(root, "init", "--quiet", "--initial-branch=main")
        run_git(root, "add", "--all")
        run_git(root, "commit", "--quiet", "--message=a copy of the project")
        shutil.copytree(clean_files, root / ".doco/clean")
        patch.setattr(warehouse, "REPO", root)

        for name in (
            "GROQ_API_KEY",
            "LLM_FALLBACK_MODEL",
            "LANGFUSE_PUBLIC_KEY",
            "LANGFUSE_SECRET_KEY",
            "GITHUB_TOKEN",
            "MAX_ATTEMPTS",
            "RETRY_WAITS_SECONDS",
        ):
            patch.delenv(name, raising=False)
        for name, value in {
            "DOCO_HOME": str(root / ".doco"),
            "LLM_MODE": "live",
            "LLM_PRIMARY_PROVIDER": "groq",
            "LLM_PRIMARY_INPUT_USD_PER_MTOK": "1",
            "LLM_PRIMARY_OUTPUT_USD_PER_MTOK": "2",
            "MAX_COST_PER_INCIDENT_USD": "0.10",
            "DAILY_LLM_BUDGET_USD": "1.00",
            "EMBEDDING_MODEL": "fake-embedding",
            "QDRANT_URL": "http://127.0.0.1:1",
        }.items():
            patch.setenv(name, value)

        def refuse() -> None:
            pytest.fail("a real model was called")

        stage = Stage(HALVES[request.param], root, patch)
        # No provider but the fake one, and no client that could reach a real one.
        patch.setattr(client, "PROVIDERS", {"groq": lambda *args: stage.model(*args)})
        patch.setattr(client, "_groq_client", refuse)
        patch.setattr(client, "_bedrock_client", refuse)
        # The copy has no registered champion, so every choice would be one more request.
        patch.setattr(triage, "choose", lambda text, incident_id: FIX)

        def watched(fault: LandingFault) -> LandingFault:
            def change(seed: int) -> dict[str, str]:
                stage.model.start((fault.id, seed))
                return fault.change(seed)

            return replace(fault, change=change)

        for name, fault in FAULTS.items():
            assert isinstance(fault, LandingFault)
            patch.setitem(FAULTS, name, watched(fault))
        patch.setattr(warehouse, "mart_digests", stage.mart_digests)
        patch.setattr(dbt, "build", stage.build)
        with contextmanager(test_postgres_live.private_schema.__wrapped__)(patch):
            yield stage
    assert sorted((REAL_REPO / "evals/reports").glob("*")) == real_reports, "fake reports are real"


def check_case(stage: Stage, model: FakeModel, play: Play) -> None:
    [result] = [r for r in model.full.results if (r.fault, r.seed) == play.case]
    stages = [attempt["validation"]["stage"] for attempt in result.attempts]
    patched = [attempt for attempt in result.attempts if attempt["patch"]]

    assert (result.outcome, report.is_correct(result)) == (play.outcome, play.correct), stages
    assert result.usage.requests == play.requests == len(model.prompts.get(play.case, []))
    assert result.usage.cost_usd == pytest.approx(play.requests * CALL_COST)
    assert len(result.attempts) == len(play.replies)
    # One description for a pull request, and none otherwise.
    description = stage.repo / f".doco/eval/prs/{result.incident_id}.md"
    assert description.exists() == (result.outcome == PR)
    if result.outcome == PR:
        checked = result.attempts[-1]["validation"]
        assert checked["status"] == "passed"
        assert (checked["metrics_compared"] == 0) == (play.case == NO_BASELINE)
        assert model.same_rows[play.case] == play.correct
        assert (result.tables == result.clean_tables) == play.correct
    else:
        assert result.tables == {}
        assert stages == ["metrics"] * len(patched) + [None] * (len(stages) - len(patched))
        # F07, F10 and F11 have a reply with a patch, but it is never asked for.
        assert len(patched) == play.requests - len(play.replies)
    if play.requests:
        assert re.search(play.evidence, model.prompts[play.case][0])
    assert changed_columns(result) == expected_columns(result), "of another case"


def changed_columns(result: CaseResult) -> set[str]:
    """The columns that the agent was told about."""
    for item in result.evidence:
        if item.tool == "get_schema_diff" and item.content.startswith("{"):
            return {
                name
                for relation in json.loads(item.content).values()
                for columns in relation.values()
                for name in columns
            }
    return set()


def expected_columns(result: CaseResult) -> set[str]:
    match result.fault:
        case "F01":
            return {result.details["column"], result.details["new_name"]}
        case "F02" | "F07":
            return {result.details["column"]}
        case "F04":
            return {"PULocationID", "DOLocationID"}
    return set()


def texts(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict | list):
        for item in value.values() if isinstance(value, dict) else value:
            yield from texts(item)


def without_user(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: without_user(item) for key, item in value.items()}
    if isinstance(value, list):
        return [without_user(item) for item in value]
    if isinstance(value, str):
        home, user = re.escape(str(Path.home())), re.escape(getpass.getuser())
        return re.sub(rf"(?<!\w)({home}|{user})(?!\w)", "<user>", value)
    return value


def check_saved(quoted: EvalReport, full: EvalReport) -> None:
    """The file holds the same report, but its free texts do not name the user."""
    saved, expected = quoted.model_dump(mode="json"), full.model_dump(mode="json")
    user = re.compile(rf"(?<!\w){re.escape(getpass.getuser())}(?!\w)")
    for result in expected["results"]:
        for field in ("details", "attempts", "evidence"):
            result[field] = without_user(result[field])
    for result in saved["results"]:
        for text in texts([result[field] for field in ("details", "attempts", "evidence")]):
            assert not user.search(text.replace("<user>", "")), "a saved text names the user"
    assert saved == expected


def check_numbers(model: FakeModel, counts: dict[str, tuple[int, int]]) -> None:
    full, plays = model.full, model.plays.values()
    assert [(r.fault, r.seed) for r in full.results] == list(model.plays)
    assert (full.cases, full.model) == (len(plays), model.name)
    assert full.counts == counts
    for name, (hits, total) in counts.items():
        assert full.metrics[name] == (pytest.approx(hits / total) if total else None)
    cost = sum(play.requests for play in plays) * CALL_COST / len(plays)
    assert full.metrics["cost_per_incident_usd"] == pytest.approx(cost)
    seconds = [r.seconds for r in full.results if r.seconds is not None]
    assert len(seconds) == sum(play.outcome is not None for play in plays)
    assert full.metrics["median_seconds"] == median(seconds)
    check_saved(model.quoted, full)


# The two evals of a half


STOP = 3  # the quota ends in this case, counted from 0, and the eval is started again later


class Stopped(NamedTuple):
    stop: evaluation.Incomplete
    reports: list[Path]  # that the stopped eval wrote
    applied_later: list[Case]


@pytest.fixture(scope="module")
def right_and_stop(stage: Stage) -> tuple[FakeModel, Stopped]:
    model = FakeModel("fake-right", stage.half.right)
    model.quota_ends_at = stage.half.right[STOP].case
    before = stage.reports()  # pytest may run the other eval first
    stop = stage.run(model, "no-rag")
    assert stop, "the quota did not stop the eval"
    reports = [path for path in stage.reports() if path not in before]
    stage.assert_clean()
    model.quota_ends_at = None
    model.applied.clear()
    assert stage.run(model, "no-rag") is None
    return model, Stopped(stop, reports, model.applied)


@pytest.fixture(scope="module")
def right(right_and_stop: tuple[FakeModel, Stopped]) -> FakeModel:
    return right_and_stop[0]


@pytest.fixture(scope="module")
def wrong(stage: Stage) -> FakeModel:
    real = postgres.baseline_metrics

    def baseline_metrics(run_id: str) -> list[Metric]:
        return [] if stage.model.case == NO_BASELINE else real(run_id)

    model = FakeModel("fake-wrong", stage.half.wrong)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(postgres, "baseline_metrics", baseline_metrics)
        assert stage.run(model, "no-rag") is None
    return model


def plays(kind: str) -> pytest.MarkDecorator:
    """One test for each case, together with the half that it belongs to."""
    chosen = [
        pytest.param(name, play, id=f"{name}-{play}")
        for name, half in HALVES.items()
        for play in getattr(half, kind)
    ]
    return pytest.mark.parametrize(("stage", "play"), chosen, indirect=["stage"], scope="module")


@plays("right")
def test_right_reply(stage: Stage, right: FakeModel, play: Play) -> None:
    check_case(stage, right, play)


@plays("wrong")
def test_wrong_reply(stage: Stage, wrong: FakeModel, play: Play) -> None:
    check_case(stage, wrong, play)


def test_numbers_match_a_count_by_hand(stage: Stage, right: FakeModel, wrong: FakeModel) -> None:
    check_numbers(right, stage.half.right_counts)
    check_numbers(wrong, stage.half.wrong_counts)


def test_quota_stop_loses_and_repeats_nothing(
    stage: Stage, right_and_stop: tuple[FakeModel, Stopped]
) -> None:
    stop, reports, applied_later = right_and_stop[1]
    cases = [play.case for play in stage.half.right]

    assert (stop.done, stop.missing) == (STOP, cases[STOP:])
    assert "quota" in stop.reason
    assert reports == []
    assert applied_later == cases[STOP:]


def test_nothing_is_left_in_the_checkout(stage: Stage, right: FakeModel, wrong: FakeModel) -> None:
    stage.assert_clean()


# Both variants


@pytest.fixture(scope="module")
def without(stage: Stage) -> FakeModel:
    """Stopped with Ctrl-C while dbt runs in the sandbox, then started again."""

    def build(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        if project_dir != stage.repo / "pipeline":
            raise KeyboardInterrupt
        return stage.build(project_dir, db_path, work_dir)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(dbt, "build", build)
        with pytest.raises(KeyboardInterrupt):
            stage.run(FakeModel("fake-both", GOOD), "no-rag")
    stage.assert_clean()
    model = FakeModel("fake-both", BAD)
    assert stage.run(model, "no-rag") is None
    return model


@pytest.mark.parametrize("stage", ["first"], indirect=True, scope="module")
def test_interrupted_eval_goes_on(stage: Stage, without: FakeModel) -> None:
    assert without.applied == [("F03", 2)]
    for play in BAD:
        check_case(stage, without, play)
    stage.assert_clean()


@pytest.mark.parametrize("stage", ["first"], indirect=True, scope="module")
def test_compare_accepts_both_variants(
    stage: Stage, without: FakeModel, monkeypatch: pytest.MonkeyPatch
) -> None:
    hit = SimpleNamespace(
        source="runbooks", document="fake", title="Fake", url="https://localhost", text="FAKE"
    )
    knowledge = importlib.import_module("pipelinedoco.knowledge")
    monkeypatch.setattr(knowledge, "search", lambda *args, **kwargs: [hit])
    model = FakeModel("fake-both", GOOD)

    assert stage.run(model, "rag") is None

    for play in GOOD:
        check_case(stage, model, play)
    for one, searched in ((without, False), (model, True)):
        [incident] = [r for r in one.full.results if r.incident_id]
        assert any(item.tool == "search_knowledge" for item in incident.evidence) == searched
    both = report.compare("rag", "no-rag", "smoke")
    assert both["comparable"] is True
    assert both["rag"]["counts"]["fix_rate"] == (1, 1)
    assert both["no-rag"]["counts"]["fix_rate"] == (0, 1)
    for variant in ("rag", "no-rag"):
        assert both[variant]["counts"]["false_alarm_rate"] == (0, 1)
    stage.assert_clean()
