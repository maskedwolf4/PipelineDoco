"""Reading the warehouse without a way to change it or to read around it."""

from __future__ import annotations

import re
import time
from pathlib import Path

import duckdb
import pytest
from conftest import FAKE_SECRET

from pipelinedoco.adapters import warehouse
from pipelinedoco.core.policies.sql import select_error

SELECTS = [
    "select 1",
    "select * from raw.t;",
    "from raw.t",
    "with a as (select n from raw.t) select * from a where n in (select max(n) from a)",
    "select 1 union all select 2",
    "select 'drop table raw.t; delete from raw.t' as text -- update raw.t",
    "-- first\nselect n, -- the number\n  twice /* its double */\nfrom raw.t\n-- last",
    "select /* a /* nested */ one */ 1; -- after the end",
    "select 'é -- no comment' as a, 1 /* é */ + 1 -- é",
    "select 7 // 2 as a, 7 / 2 as b, 2 * 3 as c, 1 - -1 as d",
]
WRITES = [
    "insert into raw.t values (1, 2)",
    "update raw.t set n = 1",
    "delete from raw.t",
    "truncate raw.t",
    "drop table raw.t",
    "alter table raw.t rename n to m",
    "create table raw.t2 as select 1",
    "create view raw.v as select 1",
]
NOT_ONE_SELECT = [
    "",
    "  \n",
    "-- only a comment",
    ";",
    "selec 1 from",
    "select 1; select 2",
    "select 1; drop table raw.t",
    "select 1 a); drop table raw.t; --",
    # DuckDB starts a comment inside `//*`, and sqlglot sees a division and then plain text.
    "select 7 //* x, '*/ 2 as a; drop table raw.t; --' as b",
    "select 7 //* x, '*/ 2 as a); drop table raw.t; --' as b",
    "select 7 //* x, '*/ 2 as a from "
    "(with q as (delete from raw.t returning *) select * from q) --' as b",
    # The same number of comments for both, but not the same ones.
    "select 7 //* x, '*/ 2 as a; drop table raw.t; select ' as b -- '",
    "with a as (delete from raw.t returning *) select * from a",
    "with a as (insert into raw.t values (1) returning *) select * from a",
    "with a as (update raw.t set n = 1 returning *) select * from a",
    "select 1 as n into raw.t2",
    "merge into raw.t using raw.t2 on t.n = t2.n when matched then delete",
    "copy raw.t to 'out.csv'",
    "copy (select 1) to 'out.csv'",
    "copy raw.t from 'in.csv'",
    "export database 'out'",
    "import database 'out'",
    "attach 'other.duckdb' as other",
    "detach other",
    "use other",
    "install httpfs",
    "load httpfs",
    "pragma threads = 8",
    "set threads = 8",
    "reset threads",
    "call pragma_version()",
    "explain analyze delete from raw.t",
    "checkpoint",
    "begin",
    *WRITES,
]

# Placeholders: {dir} is the test's folder, {pid} a process with a secret in its environment.
FILE_ATTACKS = {
    "read_text": "from read_text('{dir}/canary.csv')",
    "read_blob": "from read_blob('{dir}/canary.csv')",
    "read_csv": "from read_csv('{dir}/canary.csv')",
    "file-as-table": "from '{dir}/canary.csv'",
    "stored-view": "from raw.peek",
    "glob": "from glob('{dir}/*')",
    "own-environment": "from read_text('/proc/self/environ')",
    "other-environment": "from read_text('/proc/{pid}/environ')",
    "other-environment-blob": "from read_blob('/proc/{pid}/environ')",
    "copy-to": "copy raw.t to '{dir}/new.csv'",
    "export": "export database '{dir}/new'",
    "attach": "attach '{dir}/other.duckdb' as other (read_only)",
    "attach-new": "attach '{dir}/new.duckdb' as other",
    # A local file, so that this never downloads anything, even when nothing blocks it.
    "install": "install '{dir}/fake.duckdb_extension'",
    "load": "load '{dir}/fake.duckdb_extension'",
}


@pytest.fixture
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A small warehouse in a private DOCO_HOME, next to files that hold a secret."""
    monkeypatch.setenv("DOCO_HOME", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))  # DuckDB would install extensions there
    (tmp_path / "home").mkdir()
    (tmp_path / "canary.csv").write_text(f"a\n{FAKE_SECRET}\n")
    (tmp_path / "fake.duckdb_extension").write_bytes(b"not an extension")
    with duckdb.connect(str(tmp_path / "other.duckdb")) as con:
        con.execute(f"create table t as select '{FAKE_SECRET}' as a")
    path = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute("create schema raw")
        con.execute("create table raw.t as select n, n * 2 as twice from range(200) r(n)")
        con.execute(f"create view raw.peek as from read_text('{tmp_path}/canary.csv')")
    return path


def names(folder: Path) -> list[Path]:
    return sorted(folder.rglob("*"))


@pytest.mark.parametrize("sql", SELECTS)
def test_a_select_is_accepted(sql: str) -> None:
    assert select_error(sql) is None


@pytest.mark.parametrize("sql", NOT_ONE_SELECT)
def test_only_one_select_is_accepted(sql: str) -> None:
    reason = select_error(sql)
    assert isinstance(reason, str)
    assert reason.strip()


@pytest.mark.parametrize("error", [AttributeError("no name"), RecursionError(), ValueError("")])
def test_a_crash_of_the_parser_is_a_reason(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """sqlglot raises AttributeError for some broken SQL."""

    def crash(*args: object, **kwargs: object) -> None:
        raise error

    monkeypatch.setattr("sqlglot.parse", crash)
    assert "cannot be parsed" in str(select_error("select 1"))


@pytest.mark.parametrize("attack", FILE_ATTACKS)
def test_readonly_connection_cannot_read_files(
    db_path: Path, tmp_path: Path, secret_pid: int, attack: str
) -> None:
    """Past the parser, straight on the connection: DuckDB itself has to refuse."""
    sql = FILE_ATTACKS[attack].format(dir=tmp_path, pid=secret_pid)
    before = names(tmp_path)

    with (
        warehouse.readonly_connection() as con,
        pytest.raises(duckdb.PermissionException) as error,
    ):
        con.execute(sql).fetchall()

    assert FAKE_SECRET not in str(error.value)
    assert names(tmp_path) == before


@pytest.mark.parametrize(
    "sql",
    [
        "set enable_external_access = true",
        "set lock_configuration = false",
        "reset lock_configuration",
        "set threads = 8",
        "set memory_limit = '100GB'",
    ],
)
def test_readonly_connection_cannot_be_reconfigured(db_path: Path, sql: str) -> None:
    with (
        warehouse.readonly_connection() as con,
        pytest.raises(duckdb.Error, match="configuration has been locked"),
    ):
        con.execute(sql)


def test_readonly_connection_has_limits(db_path: Path) -> None:
    limits = "select current_setting('threads'), current_setting('memory_limit')"
    with duckdb.connect(config={"threads": 2, "memory_limit": "512MB"}) as con:
        expected = con.execute(limits).fetchall()

    with warehouse.readonly_connection() as con:
        assert con.execute(limits).fetchall() == expected


def test_readonly_connection_cannot_write(db_path: Path) -> None:
    before = db_path.read_bytes()

    for sql in WRITES:
        with (
            warehouse.readonly_connection() as con,
            pytest.raises(duckdb.InvalidInputException, match="read-only"),
        ):
            con.execute(sql)

    assert db_path.read_bytes() == before


def test_readonly_connection_is_closed_after_an_error(db_path: Path) -> None:
    with pytest.raises(RuntimeError, match="body failed"), warehouse.readonly_connection():
        raise RuntimeError("body failed")

    # DuckDB refuses a second connection with other settings while the first one is open.
    with duckdb.connect(str(db_path)) as con:
        con.execute("insert into raw.t values (1, 2)")


def test_readonly_query_refuses_everything_but_a_select(db_path: Path, tmp_path: Path) -> None:
    before = db_path.read_bytes()

    for sql in NOT_ONE_SELECT:
        reason = select_error(sql)
        assert reason
        with pytest.raises(ValueError, match=re.escape(reason)):
            warehouse.readonly_query(sql)
    with pytest.raises(duckdb.PermissionException):
        warehouse.readonly_query(f"select * from read_text('{tmp_path}/canary.csv')")

    assert db_path.read_bytes() == before


def test_at_most_50_rows(db_path: Path) -> None:
    sql = "select n, twice from raw.t order by n"

    columns, rows = warehouse.readonly_query(sql)

    assert columns == ["n", "twice"]
    assert rows == [(n, n * 2) for n in range(50)]
    assert warehouse.readonly_query(sql, limit=3)[1] == [(0, 0), (1, 2), (2, 4)]
    assert warehouse.readonly_query("select n from raw.t where n < 0") == (["n"], [])


def test_endless_query_is_interrupted(db_path: Path) -> None:
    # Runs for about 25 seconds rather than forever, so a missing timeout fails instead of hanging.
    slow = "select sum(hash(n)) from range(2000000000) r(n)"
    started = time.monotonic()

    with pytest.raises(duckdb.InterruptException):
        warehouse.readonly_query(slow, timeout_s=0.2)

    assert time.monotonic() - started < 5
    assert warehouse.readonly_query("select 1 as one") == (["one"], [(1,)])
