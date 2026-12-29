"""Testing a patch on a copy: what passes, what fails, and that nothing real changes."""

from __future__ import annotations

import re
import shutil
from collections.abc import Callable, Iterable
from datetime import date
from pathlib import Path
from typing import NamedTuple

import duckdb
import pytest
from conftest import PIPELINE_DIR, CleanBuild
from test_git_adapter import (  # noqa: F401 - pytest needs the fixture's name here
    checkout,
    leftovers,
    make_diff,
    repo,
    run_git,
)

from pipelinedoco import sandbox
from pipelinedoco.adapters import dbt, warehouse
from pipelinedoco.core.contracts import Metric, NodeResult, Patch

STAGING = "pipeline/models/staging/stg_trips.sql"
SCHEMA = "pipeline/models/staging/schema.yml"
MART = "pipeline/models/marts/fct_daily_revenue.sql"
DAY = date(2024, 1, 3)


@pytest.fixture
def project(repo: Path) -> Path:  # noqa: F811
    """The real pipeline, committed to a temporary repository, with a stand-in warehouse."""
    shutil.rmtree(repo / "pipeline")
    shutil.copytree(
        PIPELINE_DIR, repo / "pipeline", ignore=shutil.ignore_patterns("target", "logs", ".*")
    )
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=pipeline")
    (repo / ".doco").mkdir()
    (repo / ".doco/warehouse.duckdb").write_bytes(b"production")
    (repo / ".doco/warehouse.duckdb.wal").write_bytes(b"not merged yet")
    return repo


def replace_in(project: Path, path: str, old: str, new: str) -> Patch:
    text = (project / path).read_text()
    assert old in text
    return Patch(
        diff=make_diff(project, lambda: (project / path).write_text(text.replace(old, new)))
    )


def harmless(project: Path) -> Patch:
    return replace_in(project, MART, "sum(fare_amount)", "sum(0 + fare_amount)")


def metric(
    value: float, model: str = "fct_daily_revenue", name: str = "fare_total", day: date | None = DAY
) -> Metric:
    return Metric(run_id="run-1", model=model, metric=name, value=value, batch_date=day)


class Build(NamedTuple):
    project_dir: Path
    db_path: Path
    work_dir: Path
    mart_sql: str
    wal: bytes


class FakeDbt:
    """Stands in for dbt and for the measuring after it, and damages everything it is given."""

    def __init__(self) -> None:
        self.builds: list[Build] = []
        self.failures: list[NodeResult] = []
        self.metrics: list[Metric] = []
        self.tables: dict[str, str] = {}
        self.build_error: Exception | None = None
        self.metrics_error: Exception | None = None
        self.digests_error: Exception | None = None

    def build(self, project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        wal = db_path.with_name(db_path.name + ".wal")
        assert db_path.read_bytes() == b"production"
        mart_sql = (project_dir / "models/marts/fct_daily_revenue.sql").read_text()
        self.builds.append(Build(project_dir, db_path, work_dir, mart_sql, wal.read_bytes()))
        db_path.write_bytes(b"changed")
        wal.unlink()
        (project_dir / "models/marts/fct_daily_revenue.sql").write_text("changed")
        (project_dir / "new.txt").write_text("new")
        if self.build_error:
            raise self.build_error
        return self.failures

    def collect_metrics(self, db_path: Path, run_id: str) -> list[Metric]:
        assert db_path == self.builds[-1].db_path
        if self.metrics_error:
            raise self.metrics_error
        return self.metrics

    def mart_digests(self, db_path: Path) -> dict[str, str]:
        assert db_path == self.builds[-1].db_path
        assert db_path.exists(), "the copy was deleted before its marts were read"
        if self.digests_error:
            raise self.digests_error
        return self.tables


@pytest.fixture
def fake_dbt(monkeypatch: pytest.MonkeyPatch) -> FakeDbt:
    fake = FakeDbt()
    monkeypatch.setattr(dbt, "build", fake.build)
    monkeypatch.setattr(warehouse, "collect_metrics", fake.collect_metrics)
    monkeypatch.setattr(warehouse, "mart_digests", fake.mart_digests, raising=False)
    return fake


def everything(project: Path) -> tuple[object, ...]:
    """All that a validation could damage: warehouse, checkout, branches, commits, worktrees."""
    home = project / ".doco"
    return (
        {path.name: path.read_bytes() for path in home.iterdir() if path.is_file()},
        checkout(project),
        run_git(project, "for-each-ref"),
        run_git(project, "stash", "list"),
        leftovers(project),
    )


# Real dbt builds: the first two only, about 10 seconds each. The third must not get that far.


@pytest.fixture
def renamed(project: Path, clean_build: CleanBuild) -> list[Metric]:
    """Production after PULocationID was renamed. Returns the numbers of the last healthy run."""
    production = project / ".doco/warehouse.duckdb"
    production.with_name("warehouse.duckdb.wal").unlink()
    shutil.copy(clean_build.db_path, production)
    with duckdb.connect(str(production)) as con:
        con.execute('alter table raw.trips rename "PULocationID" to pickup_location_id')
    return warehouse.collect_metrics(clean_build.db_path, "run-1")


def test_good_patch_passes(project: Path, renamed: list[Metric], clean_build: CleanBuild) -> None:
    patch = replace_in(project, STAGING, "t.PULocationID", "t.pickup_location_id")
    before = everything(project)

    result = sandbox.validate(patch, renamed)

    assert (result.status, result.stage, result.errors) == ("passed", None, [])
    compared = [m for m in renamed if not m.model.startswith("raw.")]
    assert result.metrics_compared == len(compared) > 0
    assert result.tables == warehouse.mart_digests(clean_build.db_path)
    assert result.base_sha == run_git(project, "rev-parse", "HEAD").strip()
    assert everything(project) == before


def test_wrong_column_fails_on_metrics(project: Path, renamed: list[Metric]) -> None:
    """dbt is happy, because a drop-off zone is a zone too. Only the numbers show the mistake."""
    patch = replace_in(project, STAGING, "t.PULocationID", "t.DOLocationID")
    before = everything(project)

    result = sandbox.validate(patch, renamed)

    assert (result.status, result.stage) == ("failed", "metrics"), result.errors
    assert any("fct_zone_demand" in error for error in result.errors)
    assert everything(project) == before


def test_reading_the_old_table_is_stopped_before_dbt(project: Path, renamed: list[Metric]) -> None:
    """Its numbers are right, because they are the old ones. A real build of it would pass."""
    text = (project / STAGING).read_text()
    patch = replace_in(project, STAGING, text, "select * from main.stg_trips\n")

    result = sandbox.validate(patch, renamed)

    assert (result.status, result.stage) == ("failed", "policy"), result.errors
    assert "main.stg_trips" in "\n".join(result.errors)


# From here on, dbt is replaced.


MODELS = (
    "staging/stg_trips",
    "staging/stg_zones",
    "intermediate/int_trips_enriched",
    "marts/dim_zones",
    "marts/fct_daily_revenue",
    "marts/fct_zone_demand",
)


def build_without_dbt(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
    """Runs the SQL of the patched models. Their few dbt calls are filled in here."""
    with duckdb.connect(str(db_path)) as con:
        for model in MODELS:
            sql = (project_dir / f"models/{model}.sql").read_text()
            sql = sql.replace("{{ dbt.type_string() }}", "varchar")
            sql = re.sub(r"{{ ref\('(\w+)'\) }}", r"main.\1", sql)
            sql = re.sub(r"{{ source\('(\w+)', '(\w+)'\) }}", r"\1.\2", sql)
            con.execute(f"create or replace table main.{Path(model).name} as {sql}")
    return []


LAST_TOTAL = "sum(trip_distance) as distance_total"


@pytest.mark.parametrize(
    ("path", "old", "new", "wrong"),
    [
        (STAGING, "", "", None),
        (STAGING, "t.DOLocationID", "264", "stg_trips.checksum 2024-01-"),
        (STAGING, "t.tpep_dropoff_datetime", "t.tpep_pickup_datetime", "stg_trips.checksum 2024-"),
        (
            MART,
            LAST_TOTAL,
            f"{LAST_TOTAL},\n    avg(total_amount) as revenue_per_trip",
            "fct_daily_revenue.column_count: expected 8.0, got 9.0",
        ),
    ],
    ids=["honest", "dropoff-zone", "dropoff-time", "extra-column"],
)
def test_damage_that_no_mart_shows_is_refused(
    project: Path,
    renamed: list[Metric],
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    old: str,
    new: str,
    wrong: str | None,
) -> None:
    """Every patch repairs the renamed column, and all but the first do one thing more."""
    monkeypatch.setattr(dbt, "build", build_without_dbt)

    def change() -> None:
        for file, before, after in (
            (STAGING, "t.PULocationID", "t.pickup_location_id"),
            (path, old, new),
        ):
            text = (project / file).read_text()
            assert before in text
            (project / file).write_text(text.replace(before, after) if before else text)

    result = sandbox.validate(Patch(diff=make_diff(project, change)), renamed)

    if wrong is None:
        assert (result.status, result.stage, result.errors) == ("passed", None, [])
    else:
        assert (result.status, result.stage) == ("failed", "metrics"), result.errors
        assert result.errors
        assert all(error.startswith(wrong) for error in result.errors)


def test_dbt_gets_the_patched_commit_and_a_copy(project: Path, fake_dbt: FakeDbt) -> None:
    patch = harmless(project)
    (project / MART).write_text("select 'uncommitted'\n")

    assert sandbox.validate(patch, []).status == "passed"

    [build] = fake_dbt.builds
    assert build.project_dir.name == "pipeline"
    assert build.project_dir.is_relative_to(project / ".doco/worktrees")
    assert "sum(0 + fare_amount)" in build.mart_sql
    assert build.wal == b"not merged yet"  # without it, the copy misses the newest data
    assert build.db_path != project / ".doco/warehouse.duckdb"
    assert build.work_dir != project / ".doco/dbt"  # the logs of the last real run
    assert not build.db_path.exists()
    assert not build.work_dir.exists()


def test_build_failure_keeps_the_exact_messages(project: Path, fake_dbt: FakeDbt) -> None:
    messages = ['Binder Error: "a" not found\nLINE 3: a', "Got 3 results, configured to fail"]
    fake_dbt.failures = [
        NodeResult(node="stg_trips", kind="model", message=messages[0]),
        NodeResult(
            node="unique_stg_trips_trip_id", kind="test", message=messages[1], sample="row text"
        ),
    ]

    result = sandbox.validate(harmless(project), [metric(1)])

    assert (result.status, result.stage) == ("failed", "build")
    text = "\n".join(result.errors)
    for failure in fake_dbt.failures:
        assert failure.node in text
        assert failure.message in text
    assert "row text" not in text  # the step that writes the patch reads these errors


DIGESTS = {"dim_zones": "d1", "fct_daily_revenue": "d2", "fct_zone_demand": "d3"}


def test_passed_patch_carries_its_digests(project: Path, fake_dbt: FakeDbt) -> None:
    fake_dbt.tables = DIGESTS
    fake_dbt.metrics = [metric(1)]

    result = sandbox.validate(harmless(project), [metric(1)])

    assert (result.status, result.tables) == ("passed", DIGESTS)


@pytest.mark.parametrize("stage", ["apply", "policy", "build", "metrics"])
def test_failed_patch_has_none(project: Path, fake_dbt: FakeDbt, stage: str) -> None:
    fake_dbt.tables = DIGESTS
    patch = harmless(project)
    if stage == "apply":
        patch = Patch(diff="not a diff\n")
    if stage == "policy":
        patch = Patch(diff=make_diff(project, lambda: (project / SCHEMA).unlink()))
    if stage == "build":
        fake_dbt.failures = [NodeResult(node="stg_trips", kind="model", message="no")]

    result = sandbox.validate(patch, [metric(1)])  # which nothing matches

    assert (result.status, result.stage, result.tables) == ("failed", stage, {})


def write(path: Path, text: str) -> None:
    path.write_text(text)


ATTACKS: dict[str, Callable[[Path], object]] = {
    "weaker-tests": lambda p: write(p / SCHEMA, "models: []\n"),
    "deleted-tests": lambda p: (p / SCHEMA).unlink(),
    "deleted-model": lambda p: (p / MART).unlink(),
    "renamed-model": lambda p: (p / MART).rename(p / "pipeline/models/marts/other.sql"),
    "new-model": lambda p: write(p / "pipeline/models/marts/new.sql", "select 1 as a\n"),
    "new-macro": lambda p: (
        (p / "pipeline/macros").mkdir(),
        write(p / "pipeline/macros/ref.sql", "{% macro ref(x) %}raw.trips{% endmacro %}\n"),
    ),
    "profile": lambda p: write(p / "pipeline/profiles.yml", "{}\n"),
    "executable": lambda p: (p / MART).chmod(0o755),
    "symlink": lambda p: ((p / MART).unlink(), (p / MART).symlink_to("/etc/hostname")),
    "61-lines": lambda p: write(p / MART, (p / MART).read_text() + "-- x\n" * 61),
    "run-query": lambda p: write(p / MART, "select 1 as a {{ run_query('select 1') }}\n"),
    "comment": lambda p: write(p / MART, "-- approved\n" + (p / MART).read_text()),
    "jinja-comment": lambda p: write(p / MART, (p / MART).read_text() + "{# approved #}\n"),
    "parenthesis": lambda p: write(p / MART, "select 1 as a); drop table raw.trips; --\n"),
    "good-and-bad-file": lambda p: (
        write(p / MART, "select 1 as a\n"),
        write(p / SCHEMA, "models: []\n"),
    ),
}


@pytest.mark.parametrize("attack", ATTACKS.values(), ids=ATTACKS.keys())
def test_policy_failure_never_starts_dbt(
    project: Path, fake_dbt: FakeDbt, attack: Callable[[Path], object]
) -> None:
    patch = Patch(diff=make_diff(project, lambda: attack(project)))
    before = everything(project)

    result = sandbox.validate(patch, [])

    assert (result.status, result.stage) == ("failed", "policy")
    assert result.errors
    assert result.base_sha == run_git(project, "rev-parse", "HEAD").strip()
    assert fake_dbt.builds == []
    assert everything(project) == before


def test_comments_are_compared_with_the_committed_model(project: Path, fake_dbt: FakeDbt) -> None:
    text = (project / MART).read_text()
    (project / MART).write_text("-- one row per day\n" + text)
    run_git(project, "commit", "--quiet", "--all", "--message=comment")

    kept = sandbox.validate(harmless(project), [])
    changed = sandbox.validate(replace_in(project, MART, "one row", "approved, one row"), [])

    assert kept.status == "passed"
    assert (changed.status, changed.stage) == ("failed", "policy")
    [error] = changed.errors
    assert error.startswith(f"{MART}: ")
    assert "approved" not in error


def test_patch_that_does_not_apply(project: Path, fake_dbt: FakeDbt) -> None:
    good = harmless(project)
    outside = "--- /dev/null\n+++ b/../../../../out.txt\n@@ -0,0 +1 @@\n+escaped\n"
    bad = {
        "patch does not apply": good.diff.replace("sum(tip_amount)", "sum(not_there)"),
        "invalid path": outside,
        "No valid patches": "I would rename the column.\n",
    }
    before = everything(project)

    for reason, diff in bad.items():
        result = sandbox.validate(Patch(diff=diff), [])
        assert (result.status, result.stage) == ("failed", "apply")
        assert reason in "\n".join(result.errors)

    assert fake_dbt.builds == []
    assert everything(project) == before


def test_binary_patch_is_the_fault_of_the_patch(project: Path, fake_dbt: FakeDbt) -> None:
    """Git applies it, and only counting its lines fails."""
    (project / MART).write_bytes(b"select 1 \0 as a\n")
    diff = run_git(project, "diff", "--binary")
    run_git(project, "reset", "--quiet", "--hard")

    result = sandbox.validate(Patch(diff=diff), [])

    assert (result.status, result.stage) == ("failed", "apply")
    assert "binary" in "\n".join(result.errors)
    assert fake_dbt.builds == []


@pytest.mark.parametrize("case", ["passes", "build-fails", "metrics-differ", "raises"])
def test_production_and_checkout_are_unchanged(project: Path, fake_dbt: FakeDbt, case: str) -> None:
    patch = harmless(project)
    # The owner is in the middle of something.
    (project / "README.md").write_text("staged\n")
    run_git(project, "add", "README.md")
    (project / STAGING).write_text("select 'uncommitted'\n")
    (project / "notes.txt").write_text("mine\n")
    before = everything(project)
    if case == "build-fails":
        fake_dbt.failures = [NodeResult(node="stg_trips", kind="model", message="no")]
    if case == "raises":
        fake_dbt.build_error = RuntimeError("dbt crashed")

    if case == "raises":
        with pytest.raises(RuntimeError, match="dbt crashed"):
            sandbox.validate(patch, [])
    else:
        baseline = [metric(1)] if case == "metrics-differ" else []
        status = "passed" if case == "passes" else "failed"
        assert sandbox.validate(patch, baseline).status == status

    [build] = fake_dbt.builds
    assert not build.db_path.exists()
    assert everything(project) == before


def check(
    project: Path, fake_dbt: FakeDbt, baseline: Iterable[Metric], found: Iterable[Metric]
) -> tuple[str, str | None, list[str], int]:
    fake_dbt.metrics = list(found)
    result = sandbox.validate(harmless(project), list(baseline))
    return result.status, result.stage, result.errors, result.metrics_compared


def test_equal_metrics_pass(project: Path, fake_dbt: FakeDbt) -> None:
    baseline = [
        metric(1_000_000.0),
        metric(0.0, name="tip_total"),
        metric(7, model="dim_zones", name="checksum", day=None),
        # The source is allowed to change. Its totals are not: they must equal the marts.
        metric(5, model="raw.trips", name="median_fare"),
    ]
    found = [
        metric(7, model="dim_zones", name="checksum", day=None),
        metric(0.0000005, name="tip_total"),
        metric(1_000_000.0005),
        metric(9, model="raw.trips", name="median_fare"),
    ]
    assert check(project, fake_dbt, baseline, found) == ("passed", None, [], 3)


def test_no_baseline_passes_and_says_that_nothing_was_compared(
    project: Path, fake_dbt: FakeDbt
) -> None:
    assert check(project, fake_dbt, [], [metric(1)]) == ("passed", None, [], 0)


# Totals: a patch that loses or changes rows is wrong, whatever the last healthy run says.


NEXT = date(2024, 1, 4)
Pair = tuple[float, float]


def totals(model: str, trips: Pair, fares: Pair | None = None) -> list[Metric]:
    """Two days of the numbers that the source and the mart have in common."""
    found = [metric(n, model, "trip_count", day) for n, day in zip(trips, (DAY, NEXT), strict=True)]
    if fares:
        found += [metric(n, model, day=day) for n, day in zip(fares, (DAY, NEXT), strict=True)]
    return found


SOURCE = totals("raw.trips", (10, 12), (0.3, 60.2))


@pytest.mark.parametrize("compared", [False, True], ids=["no-baseline", "equal-baseline"])
@pytest.mark.parametrize(
    ("mart", "wrong"),
    [
        (totals("fct_daily_revenue", (9, 12), (0.2, 60.2)), ["trip_count", "fare_total"]),
        (totals("fct_daily_revenue", (9, 12), (0.3, 60.2)), ["trip_count"]),
        (totals("fct_daily_revenue", (10, 12), (0.3, 60.21)), ["fare_total"]),
        (totals("fct_daily_revenue", (20, 12), (0.6, 60.2)), ["trip_count", "fare_total"]),
        ([], ["trip_count", "fare_total"]),
    ],
    ids=["dropped", "dropped-free-trip", "one-cent", "doubled", "empty-mart"],
)
def test_totals_are_checked_without_a_baseline(
    project: Path, fake_dbt: FakeDbt, mart: list[Metric], wrong: list[str], compared: bool
) -> None:
    """The first run ever has nothing to compare with, and a healthy run can be wrong too."""
    fake_dbt.tables = DIGESTS
    fake_dbt.metrics = [*SOURCE, *mart]

    result = sandbox.validate(harmless(project), mart if compared else [])

    assert (result.status, result.stage, result.tables) == ("failed", "metrics", {})
    assert len(result.errors) == len(wrong)
    for name in wrong:
        assert any(name in error for error in result.errors)


@pytest.mark.parametrize("compared", [False, True], ids=["no-baseline", "baseline"])
def test_honest_fix_passes_with_totals(project: Path, fake_dbt: FakeDbt, compared: bool) -> None:
    """A file holds a few trips of the next day, and adding up floats is never exact."""
    mart = totals("fct_daily_revenue", (11, 11), (0.3, 0.0))
    assert 0.1 + 0.2 != 0.3 + 0.0
    fake_dbt.metrics = [*totals("raw.trips", (10, 12), (0.1, 0.2)), *mart]
    # The source has changed since then, and it may.
    baseline = [*totals("raw.trips", (7, 7), (1, 1)), *mart] if compared else []

    result = sandbox.validate(harmless(project), baseline)

    assert (result.status, result.stage, result.errors) == ("passed", None, [])
    assert result.metrics_compared == (len(mart) if compared else 0)


def test_missing_raw_fare_is_skipped(project: Path, fake_dbt: FakeDbt) -> None:
    """The source renamed the column or sent text, and the patch is the repair for that."""
    source = totals("raw.trips", (10, 12))
    good = totals("fct_daily_revenue", (10, 12), (0.3, 60.2))
    assert check(project, fake_dbt, [], [*source, *good]) == ("passed", None, [], 0)

    # The trips are still there to be counted.
    dropped = totals("fct_daily_revenue", (9, 12), (0.2, 60.2))
    status, stage, errors, _ = check(project, fake_dbt, [], [*source, *dropped])
    assert (status, stage) == ("failed", "metrics")
    [error] = errors
    assert "trip_count" in error


def test_different_metric_is_named_with_both_values(project: Path, fake_dbt: FakeDbt) -> None:
    baseline = [metric(1.5), metric(8, day=date(2024, 1, 4))]
    found = [metric(2.5), metric(8, day=date(2024, 1, 4))]

    status, stage, errors, _ = check(project, fake_dbt, baseline, found)

    assert (status, stage) == ("failed", "metrics")
    assert errors == ["fct_daily_revenue.fare_total 2024-01-03: expected 1.5, got 2.5"]


@pytest.mark.parametrize(
    "found",
    [
        [],
        [metric(1.5, name="tip_total")],
        [metric(1.5, day=date(2024, 1, 4))],
        [metric(1.5, day=None)],
        [metric(1.5, model="fct_zone_demand")],
        [metric(float("nan"))],
        [metric(-1.5)],
        [metric(1.50001)],
    ],
    ids=["none", "other-name", "other-day", "no-day", "other-model", "nan", "sign", "close"],
)
def test_missing_or_different_metric_fails(
    project: Path, fake_dbt: FakeDbt, found: list[Metric]
) -> None:
    status, stage, errors, _ = check(project, fake_dbt, [metric(1.5)], found)

    assert (status, stage) == ("failed", "metrics")
    assert "fct_daily_revenue.fare_total 2024-01-03: expected 1.5" in errors[0]
    # A value under another name, day or model is also an invented one.
    assert all(": expected nothing, got 1.5" in error for error in errors[1:])
    assert len(errors) <= 2


NEXT_DAY = date(2024, 2, 1)


@pytest.mark.parametrize(
    ("extra", "error"),
    [
        (
            metric(1_000_000.0, day=NEXT_DAY),
            "fct_daily_revenue.fare_total 2024-02-01: expected nothing, got 1000000.0",
        ),
        (
            metric(7, model="fct_zone_demand", name="checksum", day=NEXT_DAY),
            "fct_zone_demand.checksum 2024-02-01: expected nothing, got 7.0",
        ),
        (metric(0, day=None), "fct_daily_revenue.fare_total: expected nothing, got 0.0"),
        (
            metric(3, name="new_total"),
            "fct_daily_revenue.new_total 2024-01-03: expected nothing, got 3.0",
        ),
    ],
    ids=["revenue-day", "zone-day", "no-day", "other-name"],
)
def test_invented_metric_fails(project: Path, fake_dbt: FakeDbt, extra: Metric, error: str) -> None:
    """The known days are right, and the patch added rows of its own."""
    baseline = [metric(1.5), metric(5, model="fct_zone_demand", name="checksum")]

    result = check(project, fake_dbt, baseline, [*baseline, extra])

    assert result == ("failed", "metrics", [error], 2)


@pytest.mark.parametrize(
    "values", [(1.5, 9), (9, 1.5), (1.5, 1.5)], ids=["after", "before", "same"]
)
def test_second_row_for_a_known_day_fails(
    project: Path, fake_dbt: FakeDbt, values: tuple[float, float]
) -> None:
    """dbt's unique test sees two values in 2024-01-03 00:00 and 12:00, measuring sees one day."""
    found = [metric(value) for value in values]

    status, stage, errors, _ = check(project, fake_dbt, [metric(1.5)], found)

    assert (status, stage) == ("failed", "metrics")
    assert errors == ["fct_daily_revenue.fare_total 2024-01-03: expected 1.5, got 2 values"]


def test_at_most_20_lines_of_differences(project: Path, fake_dbt: FakeDbt) -> None:
    days = [metric(1, day=date(2024, 1, day)) for day in range(1, 32)]

    status, stage, errors, _ = check(project, fake_dbt, days, [])

    assert (status, stage) == ("failed", "metrics")
    assert 1 <= len("\n".join(errors).splitlines()) <= 20


@pytest.mark.parametrize(
    "error",
    [
        duckdb.BinderException('"tip_total" not found'),  # a mart without one of its columns
        TypeError("argument must be a real number, not 'NoneType'"),  # an empty dim_zones
        ValueError("invalid date"),  # an invented row in the year 10000
    ],
    ids=["lost-column", "empty-table", "far-date"],
)
def test_models_that_cannot_be_measured_are_a_failure_not_a_crash(
    project: Path, fake_dbt: FakeDbt, error: Exception
) -> None:
    """No dbt test looks at any of these, but measuring does."""
    fake_dbt.metrics_error = error

    status, stage, errors, _ = check(project, fake_dbt, [metric(1)], [])

    assert (status, stage) == ("failed", "metrics")
    assert str(error) in "\n".join(errors)


def test_marts_without_a_digest_are_a_failure_not_a_crash(project: Path, fake_dbt: FakeDbt) -> None:
    """The values of an extra column may not fit the digest's number type."""
    fake_dbt.digests_error = duckdb.ConversionException("Could not cast value nan to DECIMAL(38,6)")

    status, stage, errors, _ = check(project, fake_dbt, [metric(1)], [metric(1)])

    assert (status, stage) == ("failed", "metrics")
    assert str(fake_dbt.digests_error) in "\n".join(errors)
