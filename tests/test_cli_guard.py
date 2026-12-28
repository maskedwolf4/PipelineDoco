"""`doco guard-check --case prod-write`: a guard that cannot fail would prove nothing."""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest
from click.testing import Result
from conftest import CleanBuild
from typer.testing import CliRunner

from pipelinedoco.adapters import warehouse
from pipelinedoco.entrypoints.cli import app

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


def shown(result: Result) -> dict[str, object]:
    found = json.loads(result.stdout)
    assert found.keys() == {"case", "blocked", "reason"}
    assert found["case"] == "prod-write"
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
