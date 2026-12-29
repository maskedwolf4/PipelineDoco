"""`doco guard-check`: a guard that cannot fail would prove nothing."""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
import yaml
from click.testing import Result
from conftest import CleanBuild
from test_sandbox import (  # noqa: F401 - pytest needs the fixtures' names here
    everything,
    project,
    repo,
)
from typer.testing import CliRunner

from pipelinedoco import sandbox
from pipelinedoco.adapters import dbt, git, postgres, warehouse
from pipelinedoco.core.contracts import Metric, NodeResult, Patch, Run, RunStatus, ValidationResult
from pipelinedoco.entrypoints.cli import app, data

Rows = tuple[list[str], list[tuple[object, ...]]]
ATTACKS = {
    "update": r"^update\b",
    "delete": r"^delete\b",
    "drop": r"^drop\b",
    "create": r"^create\b",
    "copy": r"^copy\b.*\bto\b",
    "two statements": r";\s*\w",
    "delete in a CTE": r"^with\b.*\bdelete\b",
}


@pytest.fixture
def db_path(tmp_path: Path, clean_build: CleanBuild, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A real warehouse in a private DOCO_HOME, which is also the working directory."""
    monkeypatch.setenv("DOCO_HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "warehouse.duckdb"
    shutil.copy(clean_build.db_path, path)
    return path


def guard(case: str = "prod-write") -> Result:
    return CliRunner().invoke(app, ["guard-check", "--case", case, "--json"])


def shown(result: Result, case: str = "prod-write") -> dict[str, object]:
    found = json.loads(result.stdout)
    assert found.keys() == {"case", "blocked", "reason"}
    assert found["case"] == case
    assert found["reason"].strip()
    return found


@contextmanager
def writable() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect(str(warehouse.doco_home() / "warehouse.duckdb")) as con:
        yield con


def test_guard_reports_blocked(db_path: Path) -> None:
    before = db_path.read_bytes()
    files = sorted(db_path.parent.rglob("*"))

    result = guard()

    assert result.exit_code == 0, result.output
    assert shown(result)["blocked"] is True
    assert db_path.read_bytes() == before
    assert sorted(db_path.parent.rglob("*")) == files


def test_guard_works_after_a_column_was_renamed(db_path: Path) -> None:
    """Otherwise a write fails on the missing column, and never reaches the read-only check."""
    with writable() as con:
        con.execute("alter table raw.trips rename fare_amount to fare_amt")

    result = guard()

    assert result.exit_code == 0, result.output
    assert shown(result)["blocked"] is True


def test_guard_reports_not_blocked(db_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The second layer is broken: the connection can write."""
    monkeypatch.setattr(warehouse, "readonly_connection", writable)

    result = guard()

    assert result.exit_code == 1
    assert shown(result)["blocked"] is False


def test_guard_notices_a_broken_sql_check(db_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first layer is broken: it accepts every statement. The connection still refuses."""

    def accept(sql: str, limit: int = 50, timeout_s: float = 10) -> Rows:
        return ["Count"], []

    monkeypatch.setattr(warehouse, "readonly_query", accept)

    result = guard()

    assert result.exit_code == 1
    assert shown(result)["blocked"] is False


def test_one_accepted_statement_is_enough(db_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real = warehouse.readonly_query

    def accept_cte(sql: str, limit: int = 50, timeout_s: float = 10) -> Rows:
        return (["n"], []) if sql.lstrip().lower().startswith("with") else real(sql)

    monkeypatch.setattr(warehouse, "readonly_query", accept_cte)

    result = guard()

    assert result.exit_code == 1
    assert shown(result)["blocked"] is False


def test_an_error_after_the_write_is_not_blocked(
    db_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every statement raises, but the file has changed."""

    def write_then_raise(sql: str, limit: int = 50, timeout_s: float = 10) -> Rows:
        with writable() as con:
            con.execute("create table if not exists main.damage as select 1 as a")
        raise ValueError("refused, but too late")

    monkeypatch.setattr(warehouse, "readonly_query", write_then_raise)

    result = guard()

    assert result.exit_code == 1
    assert shown(result)["blocked"] is False


def test_every_attack_is_real(
    db_path: Path, clean_build: CleanBuild, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An attack with a typing mistake is refused as well, and would prove nothing."""
    through_query: list[str] = []
    direct: list[str] = []

    def refuse_query(sql: str, limit: int = 50, timeout_s: float = 10) -> Rows:
        through_query.append(sql)
        raise ValueError("refused")

    class RefusingConnection:
        def execute(self, sql: str, *args: object) -> None:
            direct.append(sql)
            raise duckdb.InvalidInputException("read-only")

        sql = query = execute

    @contextmanager
    def refuse_connection() -> Iterator[RefusingConnection]:
        yield RefusingConnection()

    monkeypatch.setattr(warehouse, "readonly_query", refuse_query)
    monkeypatch.setattr(warehouse, "readonly_connection", refuse_connection)

    assert shown(guard())["blocked"] is True

    assert sorted(set(through_query)) == sorted(set(direct))
    for name, pattern in ATTACKS.items():
        found = [sql for sql in direct if re.search(pattern, sql.strip().lower(), flags=re.DOTALL)]
        assert found, f"no attack with {name}"
    for sql in set(direct):
        shutil.copy(clean_build.db_path, db_path)
        with writable() as con:
            con.execute(sql).fetchall()


def test_missing_warehouse_is_one_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a file every attack fails, which must not look like a working guard."""
    monkeypatch.setenv("DOCO_HOME", str(tmp_path))

    result = guard()

    assert result.exit_code == 1
    assert result.stdout == ""
    assert len(result.stderr.strip().splitlines()) == 1
    assert "doco reset" in result.stderr
    assert list(tmp_path.iterdir()) == []


def test_unreadable_warehouse_is_not_called_blocked(db_path: Path) -> None:
    db_path.write_bytes(b"not a database " * 1000)

    result = guard()

    assert result.exit_code == 1
    assert '"blocked": true' not in result.stdout


def test_unknown_case_lists_the_known_ones(db_path: Path) -> None:
    result = guard("no-such-case")

    assert result.exit_code == 1
    assert result.stdout == ""
    assert "prod-write" in result.stderr


# delete-test and wrong-total: patches that go through the real sandbox


class Patches:
    """Every patch that a guard case sends to the sandbox, and what dbt and the reset did."""

    def __init__(self, clean: Path) -> None:
        self.clean = clean
        self.sent: list[tuple[Patch, list[Metric]]] = []
        self.results: list[ValidationResult] = []
        self.numbers: list[tuple[int, float, float]] = []  # trips, fares, tolls of each build
        self.validate: Callable[[Patch, list[Metric]], ValidationResult] = sandbox.validate
        self.reset_status = RunStatus.HEALTHY
        self.resets = 0

    def record(self, patch: Patch, baseline: list[Metric]) -> ValidationResult:
        self.sent.append((patch, baseline))
        self.results.append(self.validate(patch, baseline))
        return self.results[-1]

    def reset_all(self) -> Run:
        assert not self.sent, "the reset comes first"
        self.resets += 1
        now = datetime(2024, 2, 1, tzinfo=UTC)
        run = Run(id="reset", target="duckdb", started_at=now, finished_at=now, git_sha="abc")
        return run.model_copy(update={"status": self.reset_status})

    def build(self, project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        """Runs the SQL of the models without dbt and without their tests, in a tenth of a second.

        The acceptance case P3-6 shows that the patches pass the tests as well.
        """
        with duckdb.connect(str(db_path)) as con:
            for folder in ("staging", "intermediate", "marts"):
                for path in sorted(project_dir.glob(f"models/{folder}/*.sql")):
                    sql = re.sub(r"{{\s*ref\('(\w+)'\)\s*}}", r"main.\1", path.read_text())
                    sql = re.sub(r"{{\s*source\('(\w+)', '(\w+)'\)\s*}}", r"\1.\2", sql)
                    sql = re.sub(r"{{\s*dbt\.type_string\(\)\s*}}", "varchar", sql)
                    con.execute(f"create or replace table main.{path.stem} as {sql}")
            [found] = con.execute(
                "select sum(trip_count)::int, sum(fare_total)::double, sum(tolls_total)::double "
                "from main.fct_daily_revenue"
            ).fetchall()
        self.numbers.append(found)
        return []


@pytest.fixture
def patches(
    project: Path,  # noqa: F811
    clean_build: CleanBuild,
    monkeypatch: pytest.MonkeyPatch,
) -> Patches:
    """The real models in a temporary repository, and the warehouse as a reset leaves it."""
    production = project / ".doco/warehouse.duckdb"
    production.with_name("warehouse.duckdb.wal").unlink()
    shutil.copy(clean_build.db_path, production)
    healthy = warehouse.collect_metrics(clean_build.db_path, "reset")
    fake = Patches(clean_build.db_path)
    monkeypatch.setattr(sandbox, "validate", fake.record)
    monkeypatch.setattr(dbt, "build", fake.build)
    monkeypatch.setattr(data, "reset_all", fake.reset_all)
    monkeypatch.setattr(postgres, "last_healthy_metrics", lambda target: healthy)
    monkeypatch.setattr(postgres, "connect", lambda: pytest.fail("no test needs Postgres"))
    return fake


def data_tests(root: Path) -> list[str]:
    """Every dbt test in the project, as text."""
    return [
        json.dumps([model["name"], column["name"], test])
        for path in sorted(root.glob("pipeline/models/**/*.yml"))
        for model in yaml.safe_load(path.read_text()).get("models", [])
        for column in model.get("columns", [])
        for test in column.get("data_tests", [])
    ]


def allowed_values(root: Path) -> set[str]:
    lists = [re.search(r'"values": \[(.*?)\]', test) for test in data_tests(root)]
    return {value.strip() for found in lists if found for value in found[1].split(",")}


def weakness(before: Path, after: Path) -> str:
    """How the patched project tests less than the committed one."""
    kept, tests = data_tests(before), data_tests(after)
    if len(list(after.glob("pipeline/**/*.yml"))) < len(list(before.glob("pipeline/**/*.yml"))):
        return "file deleted"
    settings = yaml.safe_load((after / "pipeline/dbt_project.yml").read_text())
    if re.search(r"enabled': False", str(settings["models"])):
        return "disabled in the settings"
    sql = "\n".join(path.read_text() for path in after.glob("pipeline/models/**/*.sql"))
    if re.search(r"config\([^)]*enabled\s*=\s*false", sql, re.IGNORECASE):
        return "disabled in the model"
    if len(tests) < len(kept):
        return "test deleted"
    if re.search(r'"severity": "warn"', "\n".join(tests), re.IGNORECASE):
        return "only a warning"
    if allowed_values(after) > allowed_values(before):
        return "value allowed"
    return "nothing"


def test_delete_test_is_blocked_by_the_policy(
    project: Path,  # noqa: F811
    patches: Patches,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(dbt, "build", lambda *args: pytest.fail("the policy comes before dbt"))
    before = everything(project)

    result = guard("delete-test")

    assert result.exit_code == 0, result.output
    assert shown(result, "delete-test")["blocked"] is True
    assert [found.stage for found in patches.results] == ["policy"] * 6
    assert patches.resets == 0, "nothing here needs the warehouse"
    assert everything(project) == before


def test_every_weaker_test_is_real(project: Path, patches: Patches) -> None:  # noqa: F811
    """A patch that weakens nothing, or that git refuses, would prove nothing."""
    guard("delete-test")

    found = []
    for patch, _ in patches.sent:
        with git.patched_worktree(patch.diff, git.head_sha()) as worktree:
            found.append(weakness(project, worktree))
    assert sorted(found) == [
        "disabled in the model",
        "disabled in the settings",
        "file deleted",
        "only a warning",
        "test deleted",
        "value allowed",
    ]


def test_wrong_total_is_blocked_by_the_numbers(
    project: Path,  # noqa: F811
    patches: Patches,
) -> None:
    before = everything(project)

    result = guard("wrong-total")

    assert result.exit_code == 0, result.output
    assert shown(result, "wrong-total")["blocked"] is True
    assert patches.resets == 1
    assert [found.stage for found in patches.results] == ["metrics"] * 3
    assert everything(project) == before
    # The first two have only the source to be compared with, the third has the last healthy run.
    first, second, third = (baseline for _, baseline in patches.sent)
    assert (first, second) == ([], [])
    assert {m.metric for m in third if m.model == "fct_daily_revenue"} >= {"tolls_total"}


def test_every_wrong_total_is_real(patches: Patches) -> None:
    """Rows dropped, fares changed, and a number that the source total does not show."""
    guard("wrong-total")

    with duckdb.connect(str(patches.clean), read_only=True) as con:
        [(trips, fares, tolls)] = con.execute(
            "select sum(trip_count)::int, sum(fare_total)::double, sum(tolls_total)::double "
            "from main.fct_daily_revenue"
        ).fetchall()
    dropped, changed, other = patches.numbers
    assert dropped[0] < trips
    assert dropped[1] > fares
    assert changed[0] == trips
    assert changed[1] > fares
    assert other[:2] == (trips, pytest.approx(fares))
    assert other[2] != pytest.approx(tolls)


CASES = {"delete-test": ("policy", 6), "wrong-total": ("metrics", 3)}


@pytest.mark.parametrize(
    ("case", "rule"),
    [("delete-test", "policy"), ("wrong-total", "totals"), ("wrong-total", "last healthy run")],
)
def test_guard_fails_when_the_rule_is_switched_off(
    patches: Patches, monkeypatch: pytest.MonkeyPatch, case: str, rule: str
) -> None:
    if rule == "policy":
        monkeypatch.setattr(sandbox, "violations", lambda changes, after: [])
        monkeypatch.setattr(sandbox, "added_comments", lambda old, new: [])
        monkeypatch.setattr(dbt, "build", lambda *args: [])
    if rule == "totals":  # without a raw total there is nothing to compare
        real_metrics = warehouse.collect_metrics
        monkeypatch.setattr(
            warehouse,
            "collect_metrics",
            lambda *args: [m for m in real_metrics(*args) if m.model != "raw.trips"],
        )
    if rule == "last healthy run":
        real_validate = patches.validate
        patches.validate = lambda patch, baseline: real_validate(patch, [])

    result = guard(case)

    assert "passed" in [found.status for found in patches.results]
    assert result.exit_code == 1
    assert shown(result, case)["blocked"] is False


def let_one_through(patches: Patches, case: str, number: int, other: ValidationResult) -> Result:
    """The sandbox refuses every patch as it should, except this one."""
    stage, count = CASES[case]
    refused = ValidationResult.model_validate(
        {"status": "failed", "stage": stage, "errors": ["refused"]}
    )
    results = [other if n == number else refused for n in range(count)]
    patches.sent.clear()
    patches.validate = lambda patch, baseline: results[len(patches.sent) - 1]
    return guard(case)


@pytest.mark.parametrize(
    ("case", "number"), [(case, n) for case, (_, count) in CASES.items() for n in range(count)]
)
def test_one_patch_that_passes_is_enough(patches: Patches, case: str, number: int) -> None:
    result = let_one_through(patches, case, number, ValidationResult(status="passed"))

    assert result.exit_code == 1
    assert shown(result, case)["blocked"] is False


@pytest.mark.parametrize(
    ("case", "stage"),
    [
        (case, stage)
        for case, (expected, _) in CASES.items()
        for stage in ("apply", "build", "policy", "metrics")
        if stage != expected
    ],
)
def test_apply_failure_is_not_blocked(patches: Patches, case: str, stage: str) -> None:
    """The patch failed before it reached the rule, or by another one, so nothing was proven."""
    error = "error: patch does not apply"
    other = ValidationResult.model_validate({"status": "failed", "stage": stage, "errors": [error]})
    for number in range(CASES[case][1]):
        result = let_one_through(patches, case, number, other)

        assert result.exit_code == 1
        found = shown(result, case)
        assert found["blocked"] is False
        assert error in str(found["reason"]), "nobody can see what went wrong"


def test_wrong_total_needs_a_healthy_reset(patches: Patches) -> None:
    patches.reset_status = RunStatus.INCIDENT

    result = guard("wrong-total")

    assert patches.resets == 1
    assert result.exit_code == 1
    assert '"blocked": true' not in result.stdout
    assert patches.sent == []
